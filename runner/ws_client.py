"""Independent Runner WebSocket client with local JSONL Spool replay and claim handshake."""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import random
from functools import partial
from pathlib import Path
from typing import Any, Callable

import websockets

from .adapters.base import HarnessAdapter
from .config import RunnerSettings
from .executor import execute_dispatch_node
from .logging_utils import configure_logging
from .spool import DispatchSpool


class RunnerClient:
    """Connects to Hub /ws/runners, maintains local Spool WAL, and runs dispatches offline-safe."""

    def __init__(
        self,
        settings: RunnerSettings,
        *,
        adapter_factory: Callable[[str], HarnessAdapter] | None = None,
        executor_fn: Callable[[dict[str, Any], DispatchSpool, asyncio.Event], Any] | None = None,
    ) -> None:
        self.settings = settings
        self.log = configure_logging("runner", level=settings.runner_log_level)
        self.spool = DispatchSpool(settings.resolved_data_dir)
        self.adapter_factory = adapter_factory
        self.executor_fn = executor_fn or partial(
            execute_dispatch_node,
            settings=self.settings,
            adapter_factory=self.adapter_factory,
        )

        self._ws: Any = None
        self._ws_lock = asyncio.Lock()
        self._closed = False
        self._connected_event = asyncio.Event()
        self._running_tasks: dict[str, asyncio.Task[None]] = {}
        self._abort_events: dict[str, asyncio.Event] = {}
        self.execution_counts: dict[str, int] = {}

        # Fault-injection hooks for automated Phase 2 / Phase 5 testing
        self.drop_next_ack: bool = False
        self.drop_next_result_ack: bool = False
        self.on_event_sent: Callable[[str, int], None] | None = None
        self.on_result_sent: Callable[[str], None] | None = None
        self.reconnect_gate = asyncio.Event()
        self.reconnect_gate.set()

    async def start_forever(self) -> None:
        self._closed = False
        backoff = 0.2
        first_connect = True
        while not self._closed:
            await self.reconnect_gate.wait()
            if self._closed:
                break
            try:
                async with websockets.connect(self.settings.runner_hub_url, ping_interval=None) as ws:
                    self._ws = ws
                    backoff = 0.2
                    await self._run_connection(ws, reconnect=not first_connect)
                    first_connect = False
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                first_connect = False
                self._connected_event.clear()
                self._ws = None
                if self._closed:
                    break
                self.log.warning(
                    "Runner WS disconnected; reconnecting with backoff",
                    runner_id=self.settings.runner_id,
                    extra={"err": str(exc), "backoff_sec": round(backoff, 2)},
                )
                await asyncio.sleep(backoff + random.uniform(0, 0.1))
                backoff = min(5.0, backoff * 2.0)
            finally:
                self._ws = None
                self._connected_event.clear()

    async def close(self) -> None:
        self._closed = True
        for ev in list(self._abort_events.values()):
            ev.set()
        for task in list(self._running_tasks.values()):
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        if self._ws is not None:
            with contextlib.suppress(Exception):
                await self._ws.close()

    async def wait_connected(self, timeout: float = 10.0) -> None:
        await asyncio.wait_for(self._connected_event.wait(), timeout=timeout)

    async def force_disconnect(self) -> None:
        """Close the active WebSocket abruptly without interrupting local tasks."""
        if self._ws is not None:
            with contextlib.suppress(Exception):
                await self._ws.close()

    async def _send_ws(self, payload: dict[str, Any]) -> bool:
        ws = self._ws
        if ws is None:
            return False
        async with self._ws_lock:
            if self._ws is not ws:
                return False
            try:
                await ws.send(json.dumps(payload, ensure_ascii=False, separators=(",", ":")))
                return True
            except Exception:
                return False

    def _build_active_reports(self) -> list[dict[str, Any]]:
        reports: list[dict[str, Any]] = []
        for meta in self.spool.active_dispatches():
            out_state = meta["state"] if meta["state"] in {"succeeded", "failed"} else "running"
            reports.append(
                {
                    "dispatch_id": meta["dispatch_id"],
                    "fencing_token": int(meta["fencing_token"]),
                    "state": out_state,
                    "max_seq": int(meta["max_seq"]),
                }
            )
        return reports

    async def _run_connection(self, ws: Any, *, reconnect: bool) -> None:
        hello = {
            "op": "hello",
            "runner_id": self.settings.runner_id,
            "host": self.settings.runner_host,
            "harnesses": self.settings.harness_list,
            "sandbox_mode": self.settings.runner_sandbox_mode,
            "max_concurrent": self.settings.runner_max_concurrent,
            "busy": len(self._running_tasks),
            "reconnect": reconnect,
            "active_dispatches": self._build_active_reports(),
        }
        if self.settings.runner_shared_secret:
            hello["auth_token"] = self.settings.runner_shared_secret
        await ws.send(json.dumps(hello, ensure_ascii=False, separators=(",", ":")))
        raw_welcome = await asyncio.wait_for(ws.recv(), timeout=15.0)
        welcome = json.loads(raw_welcome)
        if welcome.get("op") != "welcome":
            raise ConnectionError(f"Expected welcome, got {welcome}")

        self._connected_event.set()
        self.log.info(
            "Runner handshake complete",
            runner_id=self.settings.runner_id,
            extra={"claims": len(welcome.get("claim_decisions") or [])},
        )

        # Process claim handshake decisions
        for dec in welcome.get("claim_decisions") or []:
            dsp_id = str(dec.get("dispatch_id") or "")
            action = str(dec.get("action") or "abort")
            if action == "abort":
                await self._abort_dispatch(dsp_id, reason=str(dec.get("reason") or "claim_rejected"))
            elif action == "claim":
                server_ack = int(dec.get("ack_seq") or 0)
                await self._replay_claimed_dispatch(dsp_id, server_ack=server_ack)

        hb_task = asyncio.create_task(self._heartbeat_loop(ws))
        try:
            async for raw in ws:
                msg = json.loads(raw)
                if not isinstance(msg, dict):
                    continue
                await self._handle_hub_message(msg)
        finally:
            hb_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await hb_task

    async def _heartbeat_loop(self, ws: Any) -> None:
        interval = max(0.3, float(self.settings.runner_heartbeat_sec))
        while self._ws is ws and not self._closed:
            await asyncio.sleep(interval)
            if self._ws is not ws:
                break
            await self._send_ws(
                {
                    "op": "heartbeat",
                    "busy": len(self._running_tasks),
                    "active_dispatches": [
                        {
                            "dispatch_id": m["dispatch_id"],
                            "fencing_token": m["fencing_token"],
                        }
                        for m in self.spool.active_dispatches()
                        if m["state"] == "running"
                    ],
                }
            )

    async def _handle_hub_message(self, msg: dict[str, Any]) -> None:
        op = str(msg.get("op") or "")
        if op == "event.ack":
            if self.drop_next_ack:
                self.drop_next_ack = False
                return
            self.spool.ack(str(msg.get("dispatch_id") or ""), int(msg.get("ack_seq") or 0))
            return

        if op == "job.result.ack":
            if self.drop_next_result_ack:
                self.drop_next_result_ack = False
                return
            dsp_id = str(msg.get("dispatch_id") or "")
            ack_token = msg.get("fencing_token")
            meta = self.spool.get_meta(dsp_id) if dsp_id else None
            if (
                meta is not None
                and meta.get("state") in {"succeeded", "failed"}
                and (ack_token is None or int(ack_token) == int(meta.get("fencing_token") or 0))
            ):
                self.spool.mark_result_acked(dsp_id)
            return

        if op == "job.abort":
            await self._abort_dispatch(
                str(msg.get("dispatch_id") or ""),
                reason=str(msg.get("reason") or "hub_abort"),
            )
            return

        if op == "job.dispatch":
            await self._accept_dispatch(msg)

    async def _replay_claimed_dispatch(self, dispatch_id: str, server_ack: int) -> None:
        meta = self.spool.get_meta(dispatch_id)
        if meta is None:
            return
        # Replay only events strictly after min(local ack_seq, server_ack) to cover ACK loss cleanly
        replay_after = min(int(meta.get("ack_seq") or 0), server_ack)
        pending = self.spool.unacked_events(dispatch_id, after_seq=replay_after)
        if pending:
            await self._send_ws(
                {
                    "op": "event.batch",
                    "dispatch_id": dispatch_id,
                    "fencing_token": int(meta["fencing_token"]),
                    "events": pending,
                    "replayed": True,
                }
            )
        if meta["state"] in {"succeeded", "failed"} and not meta.get("result_acked"):
            res_payload = dict(meta.get("result_payload") or {})
            ok = await self._send_ws(
                {
                    "op": "job.result",
                    "dispatch_id": dispatch_id,
                    "fencing_token": int(meta["fencing_token"]),
                    "status": meta["state"],
                    "output": res_payload.get("output") or {},
                    "error": res_payload.get("error") or "",
                }
            )
            if ok:
                self.spool.mark_result_sent(dispatch_id)
                if self.on_result_sent is not None:
                    self.on_result_sent(dispatch_id)

    async def _abort_dispatch(self, dispatch_id: str, reason: str = "") -> None:
        self.log.warning(
            "Aborting local dispatch",
            runner_id=self.settings.runner_id,
            dispatch_id=dispatch_id,
            extra={"reason": reason},
        )
        ev = self._abort_events.get(dispatch_id)
        if ev is not None:
            ev.set()
        task = self._running_tasks.get(dispatch_id)
        if task is not None and not task.done():
            task.cancel()
        self.spool.mark_finished(dispatch_id, state="aborted", result_sent=True)

    async def _accept_dispatch(self, msg: dict[str, Any]) -> None:
        dispatch_id = str(msg["dispatch_id"])
        run_id = str(msg["run_id"])
        node_id = str(msg["node_id"])
        fencing_token = int(msg["fencing_token"])
        harness = str(msg.get("harness") or "mock")

        is_new = self.spool.register_dispatch(
            dispatch_id=dispatch_id,
            run_id=run_id,
            node_id=node_id,
            fencing_token=fencing_token,
            harness=harness,
        )
        await self._send_ws({"op": "job.ack", "dispatch_id": dispatch_id})
        if not is_new:
            self.log.info(
                "Duplicate dispatch_id ignored locally",
                run_id=run_id,
                node_id=node_id,
                dispatch_id=dispatch_id,
                runner_id=self.settings.runner_id,
            )
            return

        self.execution_counts[dispatch_id] = self.execution_counts.get(dispatch_id, 0) + 1
        abort_ev = asyncio.Event()
        self._abort_events[dispatch_id] = abort_ev
        task = asyncio.create_task(self._execute_dispatch_task(msg, abort_ev))
        self._running_tasks[dispatch_id] = task

    async def _spool_and_send(
        self,
        dispatch_id: str,
        fencing_token: int,
        event_type: str,
        payload: dict[str, Any],
    ) -> None:
        meta = self.spool.get_meta(dispatch_id)
        if meta is None or meta.get("state") == "aborted":
            return
        record = self.spool.append_event(dispatch_id, event_type, payload)
        sent = await self._send_ws(
            {
                "op": "event.batch",
                "dispatch_id": dispatch_id,
                "fencing_token": fencing_token,
                "events": [record],
                "replayed": False,
            }
        )
        if sent and self.on_event_sent is not None:
            self.on_event_sent(dispatch_id, int(record["seq"]))

    async def _execute_dispatch_task(self, msg: dict[str, Any], abort_ev: asyncio.Event) -> None:
        dispatch_id = str(msg["dispatch_id"])
        fencing_token = int(msg["fencing_token"])
        ws_dir = os.path.abspath(str(msg["workspace_dir"]))
        subdir = str(msg.get("workdir_subdir") or ".")
        workdir = ws_dir if subdir == "." else os.path.abspath(os.path.join(ws_dir, subdir))
        os.makedirs(workdir, exist_ok=True)
        session_dir = str(
            Path(self.settings.resolved_data_dir)
            / "sessions"
            / f"{msg.get('node_type', 'agent')}-{dispatch_id}"
        )
        os.makedirs(session_dir, exist_ok=True)

        status = "failed"
        output: dict[str, Any] = {}
        error_msg = ""

        try:
            async def _emit_cb(ev_type: str, ev_payload: dict[str, Any]) -> None:
                await self._spool_and_send(dispatch_id, fencing_token, ev_type, ev_payload)

            status, output, error_msg = await self.executor_fn(msg, _emit_cb, abort_ev)
        except asyncio.CancelledError:
            return
        except Exception as exc:
            error_msg = str(exc)
            status = "failed"
            await self._spool_and_send(
                dispatch_id,
                fencing_token,
                "node.error",
                {"error": error_msg},
            )
        finally:
            self._running_tasks.pop(dispatch_id, None)
            self._abort_events.pop(dispatch_id, None)

        meta = self.spool.get_meta(dispatch_id)
        if abort_ev.is_set() or (meta and meta.get("state") == "aborted"):
            return

        self.spool.mark_finished(
            dispatch_id,
            state=status,
            result_payload={"output": output, "error": error_msg},
            result_sent=False,
            result_acked=False,
        )
        sent = await self._send_ws(
            {
                "op": "job.result",
                "dispatch_id": dispatch_id,
                "fencing_token": fencing_token,
                "status": status,
                "output": output,
                "error": error_msg,
            }
        )
        if sent:
            self.spool.mark_result_sent(dispatch_id)
            if self.on_result_sent is not None:
                self.on_result_sent(dispatch_id)
