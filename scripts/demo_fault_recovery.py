"""Zero-API-key local Mock fault-recovery demo:
Submit Run -> Runner Disconnect + ACK Loss -> Reconnect Claim & Spool Replay -> Human Sign-off.

Run from a clean checkout (no Docker or API key required):
    .venv/bin/python scripts/demo_fault_recovery.py
"""
from __future__ import annotations

import asyncio
import json
import socket
import sys
import tempfile
import time
from functools import partial
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import httpx
import uvicorn
from sqlalchemy import select

from hub.app import create_app
from hub.config import HubSettings
from hub.events import format_sse_cursor
from hub.models import Dispatch, RunEvent
from hub.schemas import RunCreateRequest
from runner.adapters.mock_adapter import MockHarnessAdapter
from runner.config import RunnerSettings
from runner.executor import execute_dispatch_node
from runner.ws_client import RunnerClient


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _step(title: str) -> None:
    print(f"\n==> {title}", flush=True)


async def _collect_sse_frames(
    client: httpx.AsyncClient,
    url: str,
    *,
    last_run_seq: int = 0,
    stop_after_count: int | None = None,
    stop_event_types: set[str] | None = None,
    timeout: float = 15.0,
) -> list[dict]:
    headers = {"Accept": "text/event-stream"}
    if last_run_seq > 0:
        headers["Last-Event-ID"] = format_sse_cursor(last_run_seq)
    frames: list[dict] = []

    async def _read() -> None:
        async with client.stream("GET", url, headers=headers, timeout=timeout) as resp:
            resp.raise_for_status()
            data_lines: list[str] = []
            async for line in resp.aiter_lines():
                if line == "":
                    if data_lines:
                        frame = json.loads("\n".join(data_lines))
                        frames.append(frame)
                        data_lines.clear()
                        if stop_after_count and len(frames) >= stop_after_count:
                            return
                        if stop_event_types and frame.get("event_type") in stop_event_types:
                            return
                    continue
                if line.startswith("data:"):
                    data_lines.append(line[5:].strip())

    await asyncio.wait_for(_read(), timeout=timeout)
    return frames


async def run_demo() -> int:
    with tempfile.TemporaryDirectory(prefix="relaygate_demo_") as tmp:
        tmp_path = Path(tmp)
        port = _free_port()
        app = create_app(
            HubSettings(
                database_url=f"sqlite+aiosqlite:///{tmp_path / 'demo.db'}",
                workspace_root=str(tmp_path / "workspaces"),
                hub_instance_id="hub-demo-1",
                poll_interval_sec=0.1,
                lease_ttl_sec=1.0,
                lease_grace_sec=0.3,
                sse_reconcile_interval_sec=0.2,
                log_level="WARNING",
            )
        )
        server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
        server_task = asyncio.create_task(server.serve())
        deadline = time.time() + 10.0
        while not server.started and time.time() < deadline:
            await asyncio.sleep(0.02)
        if not server.started:
            raise RuntimeError("Demo Hub failed to start")

        r_cfg = RunnerSettings(
            runner_hub_url=f"ws://127.0.0.1:{port}/ws/runners",
            runner_id="runner-demo-1",
            runner_data_dir=str(tmp_path / "runner_data"),
            runner_harnesses="mock",
            runner_heartbeat_sec=5.0,  # let lease expire while disconnected
            runner_log_level="WARNING",
        )
        runner = RunnerClient(
            r_cfg,
            executor_fn=partial(
                execute_dispatch_node,
                settings=r_cfg,
                adapter_factory=lambda _h: MockHarnessAdapter(chunk_delay_sec=0.12),
            ),
        )
        runner_task = asyncio.create_task(runner.start_forever())

        try:
            await runner.wait_connected(timeout=10.0)
            base_url = f"http://127.0.0.1:{port}"
            async with httpx.AsyncClient(base_url=base_url, timeout=20.0) as client:
                _step("1. 提交任务（零 API Key · standard-delivery · Mock Harness）")
                resp = await client.post(
                    "/api/runs",
                    headers={"Idempotency-Key": "demo-run-create-1"},
                    json=RunCreateRequest(
                        template_name="standard-delivery",
                        template_version=1,
                        objective="演示：提交任务 -> Runner 断线 -> 重连补发 -> 人工签收",
                        acceptance_criteria=["compute_sum 实现正确", "verify 校验通过"],
                        draft_harness="mock",
                        review_harness="mock",
                        node_scenario_overrides={"draft": "slow"},
                    ).model_dump(mode="json"),
                )
                resp.raise_for_status()
                run_id = resp.json()["id"]
                print(f"   created run_id={run_id} (template=standard-delivery)")

                # Collect initial SSE frames before disconnect
                sse_part1 = await _collect_sse_frames(
                    client, f"/api/runs/{run_id}/events", stop_after_count=3
                )
                cursor_after_p1 = int(sse_part1[-1]["run_seq"])
                print(
                    f"   SSE 已收到前 {len(sse_part1)} 帧，当前游标 cursor={sse_part1[-1]['cursor']} "
                    f"(events={[f['event_type'] for f in sse_part1]})"
                )

                _step("2. 注入故障：丢弃 event.ack + 强断 Runner WebSocket（本地不中断，持续写入 JSONL Spool）")
                runner.drop_next_ack = True
                runner.reconnect_gate.clear()
                await runner.force_disconnect()
                print("   Runner WS 已强制断开；等待租约+宽限期超时进入 unknown 隔离态（绝不自动重跑）...")

                deadline = time.time() + 8.0
                node_state = ""
                draft_dsp_id = ""
                while time.time() < deadline:
                    detail = (await client.get(f"/api/runs/{run_id}")).json()
                    draft = next(n for n in detail["nodes"] if n["node_key"] == "draft")
                    node_state = draft["state"]
                    draft_dsp_id = str(draft["active_dispatch_id"] or "")
                    if node_state == "unknown":
                        break
                    await asyncio.sleep(0.1)
                assert node_state == "unknown", f"Expected unknown, got {node_state}"
                print(
                    f"   节点 draft 已转入 state={node_state} (dispatch_id={draft_dsp_id}, "
                    f"fencing_token={draft['fencing_token']})"
                )

                _step("3. 恢复网络：Runner 携 fencing_token 认领重连 -> 补发 Spool -> job.result.ack 确认")
                runner.reconnect_gate.set()
                deadline = time.time() + 15.0
                detail = {}
                while time.time() < deadline:
                    detail = (await client.get(f"/api/runs/{run_id}")).json()
                    if detail["state"] == "waiting_human":
                        break
                    await asyncio.sleep(0.1)
                assert detail["state"] == "waiting_human", f"Expected waiting_human, got {detail.get('state')}"

                replayed = int(app.state.ctx.metrics.get_value("relaygate_spool_replayed_frames_total"))
                reconnects = int(app.state.ctx.metrics.get_value("relaygate_ws_reconnects_total"))
                draft_exec_count = runner.execution_counts.get(draft_dsp_id, 0)
                meta = runner.spool.get_meta(draft_dsp_id) or {}
                print(
                    f"   重连认领成功：draft->verify->review 全部通过，进入 waiting_human\n"
                    f"   验证指标：ws_reconnects={reconnects}, spool_replayed_frames={replayed}, "
                    f"draft_execution_count={draft_exec_count} (严格不重跑), result_acked={meta.get('result_acked')}"
                )
                assert draft_exec_count == 1
                assert meta.get("result_acked") is True

                _step("4. 人工幂等签收（POST /api/runs/{id}/nodes/signoff/approve）与 SSE 无损续传校验")
                idem_headers = {"Idempotency-Key": f"demo-approve-{run_id}"}
                approve_resp = await client.post(
                    f"/api/runs/{run_id}/nodes/signoff/approve",
                    headers=idem_headers,
                    json={"reason": "Demo verified after disconnect recovery"},
                )
                approve_resp.raise_for_status()
                assert approve_resp.json()["state"] == "succeeded"

                # Resume SSE with Last-Event-ID: rseq:<cursor_after_p1>
                sse_part2 = await _collect_sse_frames(
                    client,
                    f"/api/runs/{run_id}/events",
                    last_run_seq=cursor_after_p1,
                    stop_event_types={"node.approved"},
                )
                combined_seqs = [int(f["run_seq"]) for f in sse_part1 + sse_part2]
                async with app.state.ctx.db.session() as session:
                    db_seqs = list(
                        (
                            await session.scalars(
                                select(RunEvent.run_seq)
                                .where(RunEvent.run_id == run_id, RunEvent.is_stale.is_(False))
                                .order_by(RunEvent.run_seq.asc())
                            )
                        ).all()
                    )
                    dsp_row = await session.get(Dispatch, draft_dsp_id)
                assert combined_seqs == [int(x or 0) for x in db_seqs] == list(range(1, len(db_seqs) + 1))
                assert dsp_row is not None and dsp_row.result_received_at is not None

                print(
                    f"   人工签收成功：run.state=succeeded\n"
                    f"   SSE 断连续传完整一致：收到 run_seq 1..{combined_seqs[-1]}（共 {len(combined_seqs)} 帧，0 丢帧，0 重复）"
                )
                print("\nDEMO PASSED: 提交任务 -> Runner 断线 -> 重连补发 -> 人工签收 全链路验证通过。")
                return 0
        finally:
            await runner.close()
            runner_task.cancel()
            try:
                await runner_task
            except asyncio.CancelledError:
                pass
            server.should_exit = True
            await asyncio.gather(server_task, return_exceptions=True)


if __name__ == "__main__":
    raise SystemExit(asyncio.run(run_demo()))
