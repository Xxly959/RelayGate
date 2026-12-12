"""WebSocket Runner control plane, claim handshake, dispatch scheduler, and cross-instance abort."""
from __future__ import annotations

import asyncio
import contextlib
import hmac
import json
import uuid
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Callable

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from sqlalchemy import select, update

from . import engine
from .db import utcnow
from .events import EventRepository
from .models import Dispatch, NodeRun, RunnerRecord, WorkflowRun, WorkflowTemplate
from .proxy import issue_dispatch_proxy_token, revoke_dispatch_token, sync_revoked_tokens_to_store
from .scheduler_lock import SchedulerLock
from .schemas import ActiveDispatchReport

ws_router = APIRouter()


@dataclass
class ConnectedRunner:
    runner_id: str
    connection_id: str
    ws: WebSocket
    host: str
    harnesses: list[str]
    sandbox_mode: str
    max_concurrent: int
    busy: int = 0
    reserved: set[str] = field(default_factory=set)
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def has_capacity(self) -> bool:
        return (self.busy + len(self.reserved)) < self.max_concurrent

    def supports_harness(self, harness: str) -> bool:
        if harness == "verify":
            return True
        return harness in self.harnesses


class RunnerHub:
    """Manages Runner WebSocket connections, scheduler polling, and cross-instance aborts."""

    def __init__(self, ctx: Any) -> None:
        self.ctx = ctx
        self.event_repo = EventRepository(ctx.db)
        self.scheduler_lock = SchedulerLock(ctx.settings.redis_url)
        self._runners: dict[str, ConnectedRunner] = {}
        self._scheduler_task: asyncio.Task[None] | None = None
        self._control_task: asyncio.Task[None] | None = None
        self._wake_event = asyncio.Event()
        self._dispatch_lock = asyncio.Lock()
        self._reconcile_cursor = ""
        self._closed = False
        # Optional test hooks for deterministic fault injection on job.result
        self.on_before_job_result_db: Callable[[ConnectedRunner, dict[str, Any]], Any] | None = None
        self.on_before_job_result_ack: Callable[[ConnectedRunner, dict[str, Any]], Any] | None = None

    async def trigger_schedule(self, *, broadcast: bool = True) -> None:
        """Wake local and (optionally) peer Hub schedulers immediately without waiting for poll."""
        self._wake_event.set()
        if broadcast and self.ctx.event_bus is not None:
            await self.ctx.event_bus.publish_control(
                {"op": "schedule.wake", "source": self.ctx.settings.hub_instance_id}
            )
        if self._scheduler_task is None or self._scheduler_task.done():
            await self.schedule_once()

    async def start(self) -> None:
        self._closed = False
        await self.scheduler_lock.start()
        self._scheduler_task = asyncio.create_task(self._scheduler_loop())
        self._control_task = asyncio.create_task(self._control_loop())

    async def close(self) -> None:
        self._closed = True
        for task in (self._scheduler_task, self._control_task):
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        for conn in list(self._runners.values()):
            with contextlib.suppress(Exception):
                await conn.ws.close(code=1001)
        self._runners.clear()
        await self.scheduler_lock.close()

    async def _send_json(self, conn: ConnectedRunner, payload: dict[str, Any]) -> bool:
        async with conn.send_lock:
            if payload.get("op") != "job.dispatch" or await self._dispatch_is_current(payload):
                try:
                    await asyncio.wait_for(conn.ws.send_json(payload), timeout=10.0)
                    return True
                except Exception:
                    return False

        # An invalidation may have revoked the peer before its token was minted.
        await revoke_dispatch_token(self.ctx, payload["dispatch_id"], reason="superseded_before_send")
        return False

    async def _dispatch_is_current(self, payload: dict[str, Any]) -> bool:
        # Check after proxy issuance, serialized with outgoing abort messages.
        # No database transaction is held open while writing to the socket.
        async with self.ctx.db.session() as session:
            active = await session.scalar(
                select(Dispatch.id)
                .join(NodeRun, NodeRun.id == Dispatch.node_run_id)
                .join(WorkflowRun, WorkflowRun.id == Dispatch.run_id)
                .where(
                    Dispatch.id == payload["dispatch_id"],
                    Dispatch.state == "running",
                    Dispatch.abort_requested_at.is_(None),
                    NodeRun.active_dispatch_id == Dispatch.id,
                    NodeRun.state == "running",
                    NodeRun.fencing_token == Dispatch.fencing_token,
                    WorkflowRun.state.in_(("running", "waiting_human")),
                    WorkflowRun.rework_round == payload["rework_round"],
                )
            )
        return active is not None

    async def request_abort(self, dispatch_id: str, reason: str = "aborted") -> bool:
        """Send job.abort locally if runner is here, else broadcast over EventBus control channel."""
        sent_local = False
        async with self.ctx.db.session() as session:
            dsp = await session.get(Dispatch, dispatch_id)
            runner_id = dsp.runner_id if dsp else ""
        if runner_id and runner_id in self._runners:
            conn = self._runners[runner_id]
            sent_local = await self._send_json(
                conn, {"op": "job.abort", "dispatch_id": dispatch_id, "reason": reason}
            )
        if not sent_local and self.ctx.event_bus is not None:
            return await self.ctx.event_bus.publish_control(
                {"op": "job.abort", "dispatch_id": dispatch_id, "runner_id": runner_id, "reason": reason}
            )
        return sent_local

    async def _retry_peer_aborts(self, run_id: str | None = None, reason: str = "peer_invalidated") -> None:
        """Drain durable peer cancellations without holding database locks across I/O."""
        due = Dispatch.peer_abort_due_at <= utcnow()
        stmt = select(Dispatch.id).where(due, Dispatch.result_received_at.is_(None))
        if run_id is not None:
            stmt = stmt.where(Dispatch.run_id == run_id)
        async with self.ctx.db.session() as session:
            ids = list(await session.scalars(stmt.order_by(Dispatch.peer_abort_due_at, Dispatch.id).limit(32)))
        for dispatch_id in ids:
            # A short lease prevents duplicate work by concurrent Hubs. A crash or
            # publication failure leaves this row eligible for a later pass.
            async with self.ctx.db.session() as session:
                claimed = await session.execute(
                    update(Dispatch)
                    .where(Dispatch.id == dispatch_id, due, Dispatch.result_received_at.is_(None))
                    .values(peer_abort_due_at=utcnow() + timedelta(seconds=30))
                )
                await session.commit()
                if not claimed.rowcount:
                    continue
            try:
                await revoke_dispatch_token(self.ctx, dispatch_id, reason=reason)
                if not await self.request_abort(dispatch_id, reason=reason):
                    continue
                async with self.ctx.db.session() as session:
                    await session.execute(
                        update(Dispatch).where(Dispatch.id == dispatch_id).values(peer_abort_due_at=None)
                    )
                    await session.commit()
            except Exception as exc:
                self.ctx.log.warning(
                    "Peer cleanup will retry", dispatch_id=dispatch_id, extra={"err": str(exc)}
                )

    async def _control_loop(self) -> None:
        if self.ctx.event_bus is None:
            return
        async with self.ctx.event_bus.subscribe_control() as queue:
            while not self._closed:
                try:
                    msg = await queue.get()
                except asyncio.CancelledError:
                    raise
                if msg.get("op") == "schedule.wake":
                    if str(msg.get("source") or "") != self.ctx.settings.hub_instance_id:
                        self._wake_event.set()
                    continue
                if msg.get("op") == "job.abort":
                    dispatch_id = str(msg.get("dispatch_id") or "")
                    runner_id = str(msg.get("runner_id") or "")
                    conn = self._runners.get(runner_id) if runner_id else None
                    if conn is not None:
                        await self._send_json(
                            conn,
                            {
                                "op": "job.abort",
                                "dispatch_id": dispatch_id,
                                "reason": str(msg.get("reason") or "aborted"),
                            },
                        )

    async def _emit_and_publish(
        self,
        *,
        run_id: str,
        event_type: str,
        payload: dict[str, Any],
        node_id: str = "",
        dispatch_id: str | None = None,
        fencing_token: int = 0,
    ) -> None:
        async with self.ctx.db.session() as session:
            ev = await self.event_repo.emit_hub_event(
                session,
                run_id=run_id,
                event_type=event_type,
                payload=payload,
                node_id=node_id,
                dispatch_id=dispatch_id,
                fencing_token=fencing_token,
            )
        if self.ctx.event_bus is not None:
            await self.ctx.event_bus.publish_run_event(
                run_id, int(ev.run_seq or ev.event_id), ev.event_type
            )

    async def handle_ws(self, ws: WebSocket) -> None:
        await ws.accept()
        runner_id = ""
        conn: ConnectedRunner | None = None
        try:
            raw_hello = await asyncio.wait_for(ws.receive_text(), timeout=15.0)
            hello = json.loads(raw_hello)
            if not isinstance(hello, dict) or hello.get("op") != "hello":
                await ws.close(code=4400)
                return

            expected_secret = str(self.ctx.settings.runner_shared_secret or "").strip()
            if expected_secret:
                provided = str(hello.get("auth_token") or "").strip()
                if not provided:
                    auth_hdr = (ws.headers.get("authorization") or "").strip()
                    if auth_hdr.lower().startswith("bearer "):
                        provided = auth_hdr[7:].strip()
                if not provided or not hmac.compare_digest(provided, expected_secret):
                    await ws.close(code=4401)
                    return

            runner_id = str(hello.get("runner_id") or f"runner_{uuid.uuid4().hex[:8]}")[:128]
            host = str(hello.get("host") or "")[:128]
            harnesses = [str(h) for h in (hello.get("harnesses") or ["mock"])][:16]
            sandbox_mode = str(hello.get("sandbox_mode") or "local")[:32]
            max_concurrent = max(1, min(32, int(hello.get("max_concurrent") or 2)))
            busy = max(0, int(hello.get("busy") or 0))
            is_reconnect = bool(hello.get("reconnect")) or runner_id in self._runners

            # Replace previous socket safely
            old = self._runners.get(runner_id)
            if old is not None and old.ws is not ws:
                with contextlib.suppress(Exception):
                    await old.ws.close(code=1012)

            conn = ConnectedRunner(
                runner_id=runner_id,
                connection_id=uuid.uuid4().hex[:12],
                ws=ws,
                host=host,
                harnesses=harnesses,
                sandbox_mode=sandbox_mode,
                max_concurrent=max_concurrent,
                busy=busy,
            )

            # Upsert RunnerRecord and adjudicate active_dispatches before exposing runner to scheduler
            claim_decisions = []
            raw_active = hello.get("active_dispatches") or []
            async with self.ctx.db.session() as session:
                rec = await session.get(RunnerRecord, runner_id)
                now = utcnow()
                if rec is None:
                    rec = RunnerRecord(
                        runner_id=runner_id,
                        host=host,
                        hub_instance_id=self.ctx.settings.hub_instance_id,
                        harnesses_json=harnesses,
                        sandbox_mode=sandbox_mode,
                        max_concurrent=max_concurrent,
                        busy=busy,
                        online=True,
                        last_heartbeat_at=now,
                    )
                    session.add(rec)
                else:
                    is_reconnect = True
                    rec.host = host
                    rec.hub_instance_id = self.ctx.settings.hub_instance_id
                    rec.harnesses_json = harnesses
                    rec.sandbox_mode = sandbox_mode
                    rec.max_concurrent = max_concurrent
                    rec.busy = busy
                    rec.online = True
                    rec.last_heartbeat_at = now
                await session.commit()

                for item in raw_active:
                    report = ActiveDispatchReport.model_validate(item)
                    decision = await engine.adjudicate_reconnect_claim(
                        session,
                        runner_id,
                        report,
                        lease_ttl_sec=self.ctx.settings.lease_ttl_sec,
                    )
                    claim_decisions.append(decision.model_dump(mode="json"))

            if is_reconnect:
                self.ctx.metrics.inc("relaygate_ws_reconnects_total")

            await self._send_json(
                conn,
                {
                    "op": "welcome",
                    "hub_instance_id": self.ctx.settings.hub_instance_id,
                    "runner_id": runner_id,
                    "claim_decisions": claim_decisions,
                },
            )
            for dec in claim_decisions:
                if dec["action"] == "abort":
                    await self._send_json(
                        conn,
                        {
                            "op": "job.abort",
                            "dispatch_id": dec["dispatch_id"],
                            "reason": dec["reason"],
                        },
                    )
                elif dec.get("reason") == "claimed":
                    # Emit recovery audit event only for live in-flight claims (not duplicate result ACKs)
                    async with self.ctx.db.session() as session:
                        dsp = await session.get(Dispatch, dec["dispatch_id"])
                        if dsp is not None:
                            await self._emit_and_publish(
                                run_id=dsp.run_id,
                                node_id=dsp.node_run_id,
                                event_type="node.claimed",
                                payload={
                                    "dispatch_id": dsp.id,
                                    "runner_id": runner_id,
                                    "fencing_token": dsp.fencing_token,
                                },
                            )

            # Only expose runner to dispatch scheduler after welcome & claim decisions are sent
            self._runners[runner_id] = conn

            self.ctx.log.info(
                "Runner connected",
                runner_id=runner_id,
                extra={"harnesses": harnesses, "claims": len(claim_decisions)},
            )

            # Trigger immediate event-driven scheduling pass
            await self.trigger_schedule(broadcast=False)

            while True:
                raw_msg = await ws.receive_text()
                msg = json.loads(raw_msg)
                if not isinstance(msg, dict):
                    continue
                await self._handle_runner_message(conn, msg)

        except (WebSocketDisconnect, asyncio.TimeoutError):
            pass
        except Exception as exc:
            self.ctx.log.warning("Runner WS error", runner_id=runner_id, extra={"err": str(exc)})
        finally:
            if conn is not None:
                await self._drop_runner(conn)

    async def _drop_runner(self, conn: ConnectedRunner) -> None:
        current = self._runners.get(conn.runner_id)
        if current is conn:
            self._runners.pop(conn.runner_id, None)
            async with self.ctx.db.session() as session:
                rec = await session.get(RunnerRecord, conn.runner_id)
                if rec is not None and rec.hub_instance_id == self.ctx.settings.hub_instance_id:
                    rec.online = False
                    await session.commit()
            self.ctx.log.info("Runner disconnected", runner_id=conn.runner_id)

    async def _handle_runner_message(self, conn: ConnectedRunner, msg: dict[str, Any]) -> None:
        op = str(msg.get("op") or "")
        if op == "heartbeat":
            aborted = []
            prev_busy = conn.busy
            conn.busy = max(0, int(msg.get("busy") or 0))
            async with self.ctx.db.session() as session:
                rec = await session.get(RunnerRecord, conn.runner_id)
                if rec is not None:
                    rec.busy = conn.busy
                    rec.online = True
                    rec.last_heartbeat_at = utcnow()
                for item in msg.get("active_dispatches") or []:
                    dsp_id = str(item.get("dispatch_id") or "")
                    tok = int(item.get("fencing_token") or 0)
                    dsp = await session.get(Dispatch, dsp_id)
                    if dsp is None or dsp.fencing_token != tok or dsp.runner_id != conn.runner_id:
                        continue
                    if dsp.abort_requested_at is not None and dsp.result_received_at is None:
                        aborted.append(dsp_id)
                    elif dsp.state == "running":
                        await engine.renew_lease(
                            session, dsp.node_run_id, tok, self.ctx.settings.lease_ttl_sec
                        )
                await session.commit()
            # Pub/Sub publication does not guarantee delivery. A still-active
            # invalidated job is fenced again on its next heartbeat.
            for dsp_id in aborted:
                await self._send_json(
                    conn, {"op": "job.abort", "dispatch_id": dsp_id, "reason": "stale_or_aborted"}
                )
            if conn.busy < prev_busy and conn.has_capacity():
                self._wake_event.set()
            return

        if op == "job.ack":
            dsp_id = str(msg.get("dispatch_id") or "")
            if dsp_id in conn.reserved:
                conn.reserved.discard(dsp_id)
                conn.busy = min(conn.max_concurrent, conn.busy + 1)
            return

        if op == "event.batch":
            await self._handle_event_batch(conn, msg)
            return

        if op == "job.result":
            await self._handle_job_result(conn, msg)
            return

    async def _handle_event_batch(self, conn: ConnectedRunner, msg: dict[str, Any]) -> None:
        dispatch_id = str(msg.get("dispatch_id") or "")
        fencing_token = int(msg.get("fencing_token") or 0)
        events = list(msg.get("events") or [])
        replayed = bool(msg.get("replayed"))

        # Step 1: Isolated read-only routing lookup (no stale snapshot carried into locked write tx)
        async with self.ctx.db.session() as lookup_session:
            route = (
                await lookup_session.execute(
                    select(Dispatch.run_id, Dispatch.node_run_id).where(Dispatch.id == dispatch_id)
                )
            ).first()
        if route is None:
            await self._send_json(
                conn, {"op": "job.abort", "dispatch_id": dispatch_id, "reason": "unknown_dispatch"}
            )
            return
        run_id, node_id = str(route[0]), str(route[1])

        # Step 2: Fresh transaction obeying Lock Order: NodeRun(L2 S) -> Dispatch(L3 X) -> RunEventCursor(L4 X) -> RunEvent(L5)
        should_renew_lease = False
        async with self.ctx.db.session() as session:
            if self.ctx.db.dialect == "mysql":
                nr = await session.scalar(
                    select(NodeRun)
                    .where(NodeRun.id == node_id)
                    .with_for_update(read=True)
                    .execution_options(populate_existing=True)
                )
                dsp = await self.event_repo._lock_dispatch_for_update(session, dispatch_id)
            else:
                dsp = await self.event_repo._lock_dispatch_for_update(session, dispatch_id)
                nr = await session.scalar(
                    select(NodeRun)
                    .where(NodeRun.id == node_id)
                    .execution_options(populate_existing=True)
                )
            if dsp is None:
                await session.commit()
                await self._send_json(
                    conn, {"op": "job.abort", "dispatch_id": dispatch_id, "reason": "unknown_dispatch"}
                )
                return

            already_accepted = (
                dsp.result_received_at is not None
                and dsp.fencing_token == fencing_token
                and dsp.runner_id == conn.runner_id
                and dsp.abort_requested_at is None
            )
            owns_dispatch = (
                nr is not None
                and nr.fencing_token == dsp.fencing_token == fencing_token
                and nr.active_dispatch_id == dispatch_id
                and dsp.runner_id == conn.runner_id
                and dsp.state == "running"
                and dsp.abort_requested_at is None
                and dsp.result_received_at is None
            )
            needs_claim = owns_dispatch and nr.state == "unknown"
            is_stale = not already_accepted and not (owns_dispatch and nr.state == "running")
            inserted, ack_seq = await self.event_repo.ingest_runner_events(
                session,
                dispatch_id=dispatch_id,
                run_id=run_id,
                node_id=node_id,
                fencing_token=fencing_token,
                events=events,
                is_stale=is_stale,
                locked_dispatch=dsp,
            )
            should_renew_lease = (
                not is_stale
                and not already_accepted
                and nr is not None
                and nr.state == "running"
            )

        if needs_claim:
            # Do not ACK or abort: the Runner must retain its spool and claim on reconnect.
            await self._reconnect_for_claim(conn)
            return

        # Renew lease in a separate short transaction after event commit (zero cursor/dispatch locks held)
        if should_renew_lease:
            async with self.ctx.db.session() as renew_session:
                await engine.renew_lease(
                    renew_session, node_id, fencing_token, self.ctx.settings.lease_ttl_sec
                )

        if replayed and events:
            self.ctx.metrics.inc("relaygate_spool_replayed_frames_total", len(events))

        if is_stale:
            await self._send_json(
                conn, {"op": "job.abort", "dispatch_id": dispatch_id, "reason": "stale_or_aborted"}
            )
        else:
            for ev in inserted:
                if self.ctx.event_bus is not None:
                    await self.ctx.event_bus.publish_run_event(
                        ev.run_id, int(ev.run_seq or ev.event_id), ev.event_type
                    )

        if not msg.get("suppress_ack"):
            await self._send_json(
                conn, {"op": "event.ack", "dispatch_id": dispatch_id, "ack_seq": ack_seq}
            )

    async def _reconnect_for_claim(self, conn: ConnectedRunner) -> None:
        async with conn.send_lock:
            await conn.ws.close(code=1012)

    async def _handle_job_result(self, conn: ConnectedRunner, msg: dict[str, Any]) -> None:
        dispatch_id = str(msg.get("dispatch_id") or "")
        fencing_token = int(msg.get("fencing_token") or 0)
        status = str(msg.get("status") or "failed")
        output = dict(msg.get("output") or {})
        error = str(msg.get("error") or "")

        if self.on_before_job_result_db is not None:
            hook_res = self.on_before_job_result_db(conn, msg)
            if asyncio.iscoroutine(hook_res):
                hook_res = await hook_res
            if hook_res is False:
                return

        # Step 1: Isolated read-only routing lookup (no open transaction / snapshot carried into lock)
        async with self.ctx.db.session() as lookup_session:
            route = (
                await lookup_session.execute(
                    select(Dispatch.run_id, Dispatch.node_run_id).where(Dispatch.id == dispatch_id)
                )
            ).first()
        if route is None:
            await self._send_json(
                conn, {"op": "job.abort", "dispatch_id": dispatch_id, "reason": "unknown_dispatch"}
            )
            return
        run_id, node_id = str(route[0]), str(route[1])

        # Step 2: Fresh locked transaction serialized per run_id (node + run + receipt + completion event atomic!)
        async with self.ctx.db.session() as session:
            result = await engine.process_node_completion(
                session,
                run_id=run_id,
                node_run_id=node_id,
                fencing_token=fencing_token,
                dispatch_id=dispatch_id,
                status=status,
                output=output,
                error=error,
                runner_id=conn.runner_id,
                event_repo=self.event_repo,
            )
        outcome = result.outcome
        accepted_outcome = result.accepted_outcome or status

        if outcome == "ignored":
            return

        if outcome == "reclaim":
            await self._reconnect_for_claim(conn)
            return

        if outcome == "duplicate":
            # Converge post-commit cleanup idempotently without re-emitting events or touching runner slots
            await revoke_dispatch_token(
                self.ctx, dispatch_id, reason=f"job_result_duplicate:{accepted_outcome}"
            )
            await self._retry_peer_aborts(run_id)
            ack_payload = {
                "op": "job.result.ack",
                "dispatch_id": dispatch_id,
                "fencing_token": fencing_token,
                "outcome": accepted_outcome,
                "duplicate": True,
            }
            if self.on_before_job_result_ack is not None:
                hook_res = self.on_before_job_result_ack(conn, ack_payload)
                if asyncio.iscoroutine(hook_res):
                    hook_res = await hook_res
                if hook_res is False:
                    return
            await self._send_json(conn, ack_payload)
            await self.trigger_schedule(broadcast=True)
            return

        if dispatch_id in conn.reserved:
            conn.reserved.discard(dispatch_id)
        else:
            conn.busy = max(0, conn.busy - 1)

        if outcome == "stale":
            await self._send_json(
                conn, {"op": "job.abort", "dispatch_id": dispatch_id, "reason": "stale_result"}
            )
            return

        await revoke_dispatch_token(self.ctx, dispatch_id, reason=f"job_result:{status}")
        if result.invalidated_dispatch_ids:
            await self._retry_peer_aborts(run_id, reason=f"peer_{outcome}")

        if outcome == "rework":
            self.ctx.metrics.inc("relaygate_reworks_total", trigger="review")

        # Broadcast ONLY the already-committed completion event; SSE DB reconcile recovers if Redis drops
        if result.completion_event is not None and self.ctx.event_bus is not None:
            await self.ctx.event_bus.publish_run_event(
                run_id,
                int(result.completion_event.run_seq or result.completion_event.event_id),
                result.completion_event.event_type,
            )
        ack_payload = {
            "op": "job.result.ack",
            "dispatch_id": dispatch_id,
            "fencing_token": fencing_token,
            "outcome": outcome,
            "duplicate": False,
        }
        send_ack = True
        if self.on_before_job_result_ack is not None:
            hook_res = self.on_before_job_result_ack(conn, ack_payload)
            if asyncio.iscoroutine(hook_res):
                hook_res = await hook_res
            if hook_res is False:
                send_ack = False
        if send_ack:
            await self._send_json(conn, ack_payload)
        await self.trigger_schedule(broadcast=True)

    async def _scheduler_loop(self) -> None:
        interval = max(0.1, float(self.ctx.settings.poll_interval_sec))
        while not self._closed:
            self._wake_event.clear()
            try:
                await self.schedule_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.ctx.log.warning("Scheduler pass error", extra={"err": str(exc)})
            if self._wake_event.is_set():
                continue
            try:
                await asyncio.wait_for(self._wake_event.wait(), timeout=interval)
            except asyncio.TimeoutError:
                pass

    async def schedule_once(self) -> None:
        # 1. Maintenance (token revocation, lease expiration, bounded stuck-run reconciliation)
        lock_token = await self.scheduler_lock.acquire("scheduler", ttl_ms=1500)
        if lock_token is not None:
            try:
                await sync_revoked_tokens_to_store(self.ctx)
                await self._expire_leases_pass()
                await self._reconcile_runs_pass()
                await self._retry_peer_aborts()
            finally:
                await self.scheduler_lock.release("scheduler", lock_token)

        # 2. Dispatch ready nodes to locally connected runners; DB CAS in allocate_dispatch is
        # authoritative across Hubs so an idle Hub never blocks a peer Hub holding runners.
        if self._runners:
            async with self._dispatch_lock:
                await self._dispatch_ready_pass()

    async def _expire_leases_pass(self) -> None:
        async with self.ctx.db.session() as session:
            expired = await engine.expire_stale_leases(
                session, grace_sec=self.ctx.settings.lease_grace_sec
            )
        for nr in expired:
            self.ctx.log.warning(
                "Node lease expired; transitioned to unknown",
                run_id=nr.run_id,
                node_id=nr.id,
                dispatch_id=nr.active_dispatch_id or "",
                runner_id=nr.lease_owner or "",
            )
            await self._emit_and_publish(
                run_id=nr.run_id,
                node_id=nr.id,
                event_type="node.unknown",
                payload={"node_key": nr.node_key, "dispatch_id": nr.active_dispatch_id},
            )

    async def _reconcile_runs_pass(self, batch_limit: int = 50) -> list[str]:
        reconciled, next_cursor = await engine.reconcile_stuck_runs(
            self.ctx.db,
            batch_limit=batch_limit,
            after_run_id=self._reconcile_cursor,
        )
        self._reconcile_cursor = next_cursor
        for rid in reconciled:
            self.ctx.log.warning("Reconciled stuck workflow run state", run_id=rid)
        return reconciled

    def _pick_runner(self, harness: str) -> ConnectedRunner | None:
        candidates = [
            r
            for r in self._runners.values()
            if r.has_capacity() and r.supports_harness(harness)
        ]
        if not candidates:
            return None
        candidates.sort(key=lambda r: (r.busy + len(r.reserved), r.runner_id))
        return candidates[0]

    async def _dispatch_ready_pass(self) -> None:
        if not self._runners:
            return
        if not any(r.has_capacity() for r in self._runners.values()):
            return
        async with self.ctx.db.session() as session:
            runs = list(
                (
                    await session.scalars(
                        select(WorkflowRun)
                        .where(WorkflowRun.state.in_(("running", "waiting_human")))
                        .order_by(WorkflowRun.created_at.asc())
                    )
                ).all()
            )
            if not runs:
                return
            tpl_ids = {r.template_id for r in runs}
            run_ids = [r.id for r in runs]
            tpl_rows = list(
                (
                    await session.scalars(
                        select(WorkflowTemplate).where(WorkflowTemplate.id.in_(tpl_ids))
                    )
                ).all()
            )
            tpl_by_id = {tpl.id: tpl for tpl in tpl_rows}
            dag_by_tpl = {tpl.id: engine.load_validated_dag(tpl) for tpl in tpl_rows}
            all_nodes = list(
                (await session.scalars(select(NodeRun).where(NodeRun.run_id.in_(run_ids)))).all()
            )
            nodes_by_run: dict[str, list[NodeRun]] = {}
            for nr in all_nodes:
                nodes_by_run.setdefault(nr.run_id, []).append(nr)

            for run in runs:
                if run.template_id not in tpl_by_id:
                    continue
                dag = dag_by_tpl[run.template_id]
                node_rows = nodes_by_run.get(run.id, [])
                # Locking the first candidate may refresh every row in this session.
                expected_round = run.rework_round
                candidates = [(n, n.fencing_token) for n in engine.compute_ready_nodes(dag, node_rows)]

                for nr, expected_token in candidates:
                    if nr.node_type == "approval":
                        continue
                    runner = self._pick_runner(nr.harness)
                    if runner is None:
                        continue
                    dsp = await engine.allocate_dispatch(
                        session,
                        run,
                        nr,
                        runner.runner_id,
                        lease_ttl_sec=self.ctx.settings.lease_ttl_sec,
                        expected_round=expected_round,
                        expected_token=expected_token,
                    )
                    if dsp is None:
                        continue
                    handoff = engine.build_handoff_context(run, dag, node_rows, nr)
                    spec = dag.nodes_by_key[nr.node_key]
                    overrides = dict(run.harness_overrides_json or {})
                    budget = (overrides.get("budget_overrides") or {}).get(nr.node_key, {})
                    max_tokens = int(budget.get("max_tokens") or spec.max_tokens or self.ctx.settings.default_max_tokens)
                    max_requests = int(budget.get("max_requests") or spec.max_requests or self.ctx.settings.default_max_requests)
                    scenario = (overrides.get("node_scenarios") or {}).get(nr.node_key) or spec.mock_scenario or ""

                    proxy_token = await issue_dispatch_proxy_token(
                        self.ctx,
                        dispatch_id=dsp.id,
                        run_id=run.id,
                        node_id=nr.id,
                        max_tokens=max_tokens,
                        max_requests=max_requests,
                        tenant_id=getattr(run, "tenant_id", "default"),
                    )

                    dispatch_msg = {
                        "op": "job.dispatch",
                        "dispatch_id": dsp.id,
                        "run_id": run.id,
                        "node_id": nr.id,
                        "node_key": nr.node_key,
                        "node_type": nr.node_type,
                        "harness": nr.harness,
                        "fencing_token": dsp.fencing_token,
                        "attempt": nr.attempt,
                        "workspace_dir": run.workspace_dir,
                        "workdir_subdir": nr.workdir_subdir,
                        "prompt": spec.prompt,
                        "commands": list(spec.commands),
                        "timeout_sec": spec.timeout_sec,
                        "max_output_bytes": spec.max_output_bytes,
                        "declared_artifacts": list(spec.declared_artifacts),
                        "mock_scenario": scenario,
                        "rework_round": run.rework_round,
                        "handoff": handoff.model_dump(mode="json"),
                        "proxy": {
                            "base_url": self.ctx.settings.proxy_public_base_url,
                            "token": proxy_token,
                            "model": self.ctx.settings.upstream_default_model,
                            "max_tokens": max_tokens,
                            "max_requests": max_requests,
                        },
                    }
                    ok = False
                    runner.reserved.add(dsp.id)
                    try:
                        ok = await self._send_json(runner, dispatch_msg)
                    finally:
                        if not ok:
                            runner.reserved.discard(dsp.id)
                    if ok:
                        self.ctx.metrics.inc(
                            "relaygate_dispatches_total",
                            harness=nr.harness,
                            node_type=nr.node_type,
                        )
                        await self._emit_and_publish(
                            run_id=run.id,
                            node_id=nr.id,
                            event_type="node.dispatched",
                            payload={
                                "node_key": nr.node_key,
                                "node_type": nr.node_type,
                                "harness": nr.harness,
                                "dispatch_id": dsp.id,
                                "fencing_token": dsp.fencing_token,
                                "runner_id": runner.runner_id,
                            },
                        )
