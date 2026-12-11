from __future__ import annotations

import asyncio
import json
import socket
import subprocess
import threading
import time
import uuid
from functools import partial
from pathlib import Path
from typing import Any

import httpx
import pytest
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from sqlalchemy import select

from hub.app import create_app
from hub.config import HubSettings
from hub.models import Dispatch, ProxyTokenAudit, RunEvent
from hub.proxy import issue_dispatch_proxy_token
from hub.schemas import NodeSpec, RunCreateRequest, WorkflowTemplateCreate
from runner.adapters.mock_adapter import MockHarnessAdapter
from runner.config import RunnerSettings
from runner.executor import build_isolated_review_prompt, execute_dispatch_node
from runner.ws_client import RunnerClient


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class _LiveServer:
    def __init__(self, app: FastAPI, port: int) -> None:
        self.config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
        self.server = uvicorn.Server(self.config)
        self.thread = threading.Thread(target=self.server.run, daemon=True)

    def start(self) -> None:
        self.thread.start()
        deadline = time.time() + 15.0
        while not self.server.started and time.time() < deadline:
            time.sleep(0.02)
        if not self.server.started:
            raise RuntimeError("Uvicorn server failed to start")

    def stop(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=8.0)


async def _collect_sse_until(
    client: httpx.AsyncClient,
    url: str,
    *,
    last_event_id: int = 0,
    stop_after_count: int | None = None,
    stop_event_types: set[str] | None = None,
    timeout: float = 15.0,
) -> list[dict[str, Any]]:
    headers = {"Accept": "text/event-stream"}
    if last_event_id > 0:
        headers["Last-Event-ID"] = str(last_event_id)
    collected: list[dict[str, Any]] = []

    async def _read():
        async with client.stream("GET", url, headers=headers, timeout=timeout) as resp:
            assert resp.status_code == 200
            data_lines: list[str] = []
            async for line in resp.aiter_lines():
                if line == "":
                    if data_lines:
                        frame = json.loads("\n".join(data_lines))
                        collected.append(frame)
                        data_lines.clear()
                        if stop_after_count and len(collected) >= stop_after_count:
                            return
                        if stop_event_types and frame.get("event_type") in stop_event_types:
                            return
                    continue
                if line.startswith(":"):
                    continue
                if line.startswith("data:"):
                    data_lines.append(line[5:].strip())

    await asyncio.wait_for(_read(), timeout=timeout)
    return collected


# ---------------------------------------------------------------------------
# Scenario 1: WS Disconnect + ACK Loss -> Exact Spool Replay & Dedup
# ---------------------------------------------------------------------------
async def test_drill_1_ws_disconnect_ack_loss_spool_replay(tmp_path) -> None:
    port = _free_port()
    app = create_app(
        HubSettings(
            database_url=f"sqlite+aiosqlite:///{tmp_path / 'drill1.db'}",
            workspace_root=str(tmp_path / "ws"),
            poll_interval_sec=0.1,
            lease_ttl_sec=10.0,
            lease_grace_sec=2.0,
        )
    )
    srv = _LiveServer(app, port)
    srv.start()

    r_cfg = RunnerSettings(
        runner_hub_url=f"ws://127.0.0.1:{port}/ws/runners",
        runner_id="drill1-runner",
        runner_data_dir=str(tmp_path / "rdata"),
        runner_harnesses="mock",
        runner_heartbeat_sec=0.5,
    )
    runner = RunnerClient(
        r_cfg,
        executor_fn=partial(
            execute_dispatch_node,
            settings=r_cfg,
            adapter_factory=lambda _h: MockHarnessAdapter(chunk_delay_sec=0.08),
        ),
    )
    runner_task = asyncio.create_task(runner.start_forever())

    try:
        await runner.wait_connected()
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=20.0) as client:
            resp = await client.post(
                "/api/runs",
                json=RunCreateRequest(
                    objective="Drill 1 spool replay",
                    acceptance_criteria=["Pass"],
                    draft_harness="mock",
                    review_harness="mock",
                    node_scenario_overrides={"draft": "slow"},
                ).model_dump(mode="json"),
            )
            assert resp.status_code == 201
            run_id = resp.json()["id"]

            # Drop ACK and forcibly sever WS mid-execution, hold offline briefly while local finishes
            runner.drop_next_ack = True
            triggered = False

            def _on_sent(_dsp_id: str, seq: int) -> None:
                nonlocal triggered
                if seq == 2 and not triggered:
                    triggered = True
                    runner.reconnect_gate.clear()
                    asyncio.create_task(runner.force_disconnect())

            runner.on_event_sent = _on_sent
            deadline = time.time() + 10.0
            while not triggered and time.time() < deadline:
                await asyncio.sleep(0.05)
            assert triggered

            # Let Runner complete local execution offline into JSONL Spool, then release reconnect
            await asyncio.sleep(0.6)
            runner.reconnect_gate.set()

            deadline = time.time() + 15.0
            run_state = ""
            while time.time() < deadline:
                run_state = (await client.get(f"/api/runs/{run_id}")).json()["state"]
                if run_state == "waiting_human":
                    break
                await asyncio.sleep(0.1)
            assert run_state == "waiting_human"

            # Verify zero duplicate execution, zero duplicate DB rows, contiguous seqs, and replay metrics
            assert runner.execution_counts
            assert all(cnt == 1 for cnt in runner.execution_counts.values())
            assert app.state.ctx.metrics.get_value("relaygate_spool_replayed_frames_total") > 0
            assert app.state.ctx.metrics.get_value("relaygate_ws_reconnects_total") >= 1

            async with app.state.ctx.db.session() as session:
                events = list(
                    (
                        await session.scalars(
                            select(RunEvent)
                            .where(RunEvent.run_id == run_id, RunEvent.is_stale.is_(False))
                            .order_by(RunEvent.event_id.asc())
                        )
                    ).all()
                )
                by_dispatch: dict[str, list[int]] = {}
                for e in events:
                    by_dispatch.setdefault(e.dispatch_id, []).append(e.seq)
                for dsp_id, seqs in by_dispatch.items():
                    assert seqs == list(range(1, len(seqs) + 1)), f"Gap or dup in {dsp_id}: {seqs}"
    finally:
        await runner.close()
        runner_task.cancel()
        with pytest.MonkeyPatch.context():
            try:
                await runner_task
            except asyncio.CancelledError:
                pass
        srv.stop()


# ---------------------------------------------------------------------------
# Scenario 2: Lease Expiry -> unknown (Claim Recovery vs Manual Redispatch) + SSE Last-Event-ID
# ---------------------------------------------------------------------------
async def test_drill_2_unknown_claim_vs_manual_redispatch_and_sse_resume(tmp_path) -> None:
    port = _free_port()
    app = create_app(
        HubSettings(
            database_url=f"sqlite+aiosqlite:///{tmp_path / 'drill2.db'}",
            workspace_root=str(tmp_path / "ws"),
            poll_interval_sec=0.1,
            lease_ttl_sec=0.7,
            lease_grace_sec=0.2,
            sse_reconcile_interval_sec=0.2,
        )
    )
    srv = _LiveServer(app, port)
    srv.start()

    r1_cfg = RunnerSettings(
        runner_hub_url=f"ws://127.0.0.1:{port}/ws/runners",
        runner_id="drill2-runner-1",
        runner_data_dir=str(tmp_path / "r1"),
        runner_harnesses="mock",
        runner_heartbeat_sec=5.0,  # long heartbeat so lease expires when disconnected
    )
    r1 = RunnerClient(
        r1_cfg,
        executor_fn=partial(
            execute_dispatch_node,
            settings=r1_cfg,
            adapter_factory=lambda _h: MockHarnessAdapter(chunk_delay_sec=0.18),
        ),
    )
    r1_task = asyncio.create_task(r1.start_forever())

    r2: RunnerClient | None = None
    r2_task: asyncio.Task | None = None

    try:
        await r1.wait_connected()
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=20.0) as client:
            # Create single-node workflow for sharp lease/claim isolation
            await client.post(
                "/api/templates",
                json=WorkflowTemplateCreate(
                    name="single-agent",
                    version=1,
                    nodes=[NodeSpec(key="draft", type="agent", name="Draft", harness="mock")],
                ).model_dump(mode="json"),
            )

            # ---- Branch A: Un-redispatched unknown -> safe claim recovery + SSE Last-Event-ID ----
            run_a = (
                await client.post(
                    "/api/runs",
                    json=RunCreateRequest(
                        template_name="single-agent",
                        template_version=1,
                        objective="Drill 2 Branch A",
                        draft_harness="mock",
                        node_scenario_overrides={"draft": "slow"},
                    ).model_dump(mode="json"),
                )
            ).json()["id"]

            # Wait until first event arrives, collect SSE up to 2 events, then sever r1
            sse_part1 = await _collect_sse_until(client, f"/api/runs/{run_a}/events", stop_after_count=2)
            last_id_a = sse_part1[-1]["event_id"]

            r1.reconnect_gate.clear()
            await r1.force_disconnect()

            # Wait for lease + grace expiry -> MUST become 'unknown' (never auto-rerun)
            deadline = time.time() + 6.0
            node_state = ""
            while time.time() < deadline:
                detail = (await client.get(f"/api/runs/{run_a}")).json()
                node_state = detail["nodes"][0]["state"]
                if node_state == "unknown":
                    break
                await asyncio.sleep(0.1)
            assert node_state == "unknown"

            # Reconnect r1 with matching fencing_token -> claim & recover to succeeded
            r1.reconnect_gate.set()
            deadline = time.time() + 10.0
            while time.time() < deadline:
                detail = (await client.get(f"/api/runs/{run_a}")).json()
                if detail["state"] == "succeeded":
                    break
                await asyncio.sleep(0.1)
            assert detail["state"] == "succeeded"
            assert r1.execution_counts[detail["nodes"][0]["active_dispatch_id"]] == 1

            # Resume SSE with Last-Event-ID -> lossless union of all events
            sse_part2 = await _collect_sse_until(
                client,
                f"/api/runs/{run_a}/events",
                last_event_id=last_id_a,
                stop_event_types={"node.succeeded"},
            )
            combined_ids = [e["event_id"] for e in sse_part1 + sse_part2]
            assert combined_ids == sorted(set(combined_ids))
            assert sse_part2[0]["event_id"] > last_id_a
            async with app.state.ctx.db.session() as session:
                db_ids = list(
                    (
                        await session.scalars(
                            select(RunEvent.event_id)
                            .where(
                                RunEvent.run_id == run_a,
                                RunEvent.is_stale.is_(False),
                                RunEvent.event_id <= combined_ids[-1],
                            )
                            .order_by(RunEvent.event_id.asc())
                        )
                    ).all()
                )
            assert combined_ids == [int(x) for x in db_ids]

            # ---- Branch B: Manually redispatched unknown -> old Runner-1 rejected with abort ----
            run_b = (
                await client.post(
                    "/api/runs",
                    json=RunCreateRequest(
                        template_name="single-agent",
                        template_version=1,
                        objective="Drill 2 Branch B",
                        draft_harness="mock",
                        node_scenario_overrides={"draft": "slow"},
                    ).model_dump(mode="json"),
                )
            ).json()["id"]

            # Wait until draft is running on r1, then hold r1 disconnected
            deadline = time.time() + 5.0
            old_dispatch_id = ""
            while time.time() < deadline:
                d = (await client.get(f"/api/runs/{run_b}")).json()
                if d["nodes"][0]["state"] == "running":
                    old_dispatch_id = d["nodes"][0]["active_dispatch_id"]
                    break
                await asyncio.sleep(0.05)
            assert old_dispatch_id

            r1.reconnect_gate.clear()
            await r1.force_disconnect()

            deadline = time.time() + 6.0
            while time.time() < deadline:
                d = (await client.get(f"/api/runs/{run_b}")).json()
                if d["nodes"][0]["state"] == "unknown":
                    break
                await asyncio.sleep(0.1)
            assert d["nodes"][0]["state"] == "unknown"

            # Connect r2, then manually redispatch -> fencing_token bumps from 1 -> 2
            r2_cfg = RunnerSettings(
                runner_hub_url=f"ws://127.0.0.1:{port}/ws/runners",
                runner_id="drill2-runner-2",
                runner_data_dir=str(tmp_path / "r2"),
                runner_harnesses="mock",
                runner_heartbeat_sec=0.5,
            )
            r2 = RunnerClient(
                r2_cfg,
                executor_fn=partial(
                    execute_dispatch_node,
                    settings=r2_cfg,
                    adapter_factory=lambda _h: MockHarnessAdapter(chunk_delay_sec=0.02),
                ),
            )
            r2_task = asyncio.create_task(r2.start_forever())
            await r2.wait_connected()

            # Pause r2 briefly by doing redispatch right after r2 connects
            redisp = await client.post(
                f"/api/runs/{run_b}/nodes/draft/redispatch",
                json={"reason": "runner1 lost"},
            )
            assert redisp.status_code == 200
            assert redisp.json()["nodes"][0]["fencing_token"] == 2

            # Now release old r1 -> Hub MUST reject r1 with abort and NOT corrupt main timeline
            r1.reconnect_gate.set()

            deadline = time.time() + 10.0
            while time.time() < deadline:
                d = (await client.get(f"/api/runs/{run_b}")).json()
                if d["state"] == "succeeded":
                    break
                await asyncio.sleep(0.1)
            assert d["state"] == "succeeded"

            # Verify r1's old dispatch was aborted / marked stale & SSE has zero stale events
            async with app.state.ctx.db.session() as session:
                old_dsp = await session.get(Dispatch, old_dispatch_id)
                assert old_dsp is not None and old_dsp.state == "stale"
                stale_events = list(
                    (
                        await session.scalars(
                            select(RunEvent).where(
                                RunEvent.dispatch_id == old_dispatch_id,
                                RunEvent.is_stale.is_(True),
                            )
                        )
                    ).all()
                )
                # Ensure any replayed frames from old_dispatch_id never leaked into non-stale stream
                r1_meta = r1.spool.get_meta(old_dispatch_id)
                assert r1_meta is not None and r1_meta["state"] == "aborted"
                sse_all = await _collect_sse_until(
                    client, f"/api/runs/{run_b}/events", stop_event_types={"node.succeeded"}
                )
                assert all(e["dispatch_id"] != old_dispatch_id or e["seq"] <= 2 for e in sse_all)
                _ = stale_events
    finally:
        await r1.close()
        r1_task.cancel()
        if r2 is not None:
            await r2.close()
        if r2_task is not None:
            r2_task.cancel()
        srv.stop()


# ---------------------------------------------------------------------------
# Scenario 3: Fraud Draft -> Verify + Isolated Readonly Review Block -> Rework & 3-Round Cap -> Sign-off
# ---------------------------------------------------------------------------
async def test_drill_3_fraud_rework_3_round_cap_and_human_signoff(tmp_path) -> None:
    port = _free_port()
    app = create_app(
        HubSettings(
            database_url=f"sqlite+aiosqlite:///{tmp_path / 'drill3.db'}",
            workspace_root=str(tmp_path / "ws"),
            poll_interval_sec=0.1,
        )
    )
    srv = _LiveServer(app, port)
    srv.start()

    r_cfg = RunnerSettings(
        runner_hub_url=f"ws://127.0.0.1:{port}/ws/runners",
        runner_id="drill3-runner",
        runner_data_dir=str(tmp_path / "rdata"),
        runner_harnesses="mock",
    )
    captured_review_prompts: list[str] = []

    async def _recording_executor(msg, emit, abort_ev):
        if msg.get("node_type") == "review":
            prompt = build_isolated_review_prompt(str(msg.get("prompt") or ""), dict(msg.get("handoff") or {}))
            captured_review_prompts.append(prompt)
        return await execute_dispatch_node(msg, emit, abort_ev, settings=r_cfg)

    runner = RunnerClient(r_cfg, executor_fn=_recording_executor)
    runner_task = asyncio.create_task(runner.start_forever())

    try:
        await runner.wait_connected()
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=20.0) as client:
            # Part A: fraud_then_fix + readonly_probe_review -> block -> rework(1) -> fix -> pass -> approve
            run_a = (
                await client.post(
                    "/api/runs",
                    json=RunCreateRequest(
                        template_name="standard-delivery",
                        template_version=1,
                        objective="Drill 3 fraud fix",
                        acceptance_criteria=["compute_sum real implementation", "check passes"],
                        draft_harness="mock",
                        review_harness="mock",
                        node_scenario_overrides={
                            "draft": "fraud_then_fix",
                            "review": "readonly_probe_review",
                        },
                    ).model_dump(mode="json"),
                )
            ).json()["id"]

            deadline = time.time() + 20.0
            detail_a: dict[str, Any] = {}
            while time.time() < deadline:
                detail_a = (await client.get(f"/api/runs/{run_a}")).json()
                if detail_a["state"] == "waiting_human":
                    break
                await asyncio.sleep(0.1)

            assert detail_a["state"] == "waiting_human"
            assert detail_a["rework_round"] == 1
            rev_node = next(n for n in detail_a["nodes"] if n["node_key"] == "review")
            assert rev_node["review_verdict_json"]["verdict"] == "pass"

            # Verify round 0 block + readonly tool interception events + zero transcript in review prompt
            assert len(captured_review_prompts) >= 2
            for p in captured_review_prompts:
                assert "raw_transcript" not in p
                assert "HandoffContext" in p
            async with app.state.ctx.db.session() as session:
                ev_rows = list(
                    (await session.scalars(select(RunEvent).where(RunEvent.run_id == run_a))).all()
                )
                assert any(e.event_type == "node.tool_blocked" for e in ev_rows)
                assert any(e.event_type == "node.rework" for e in ev_rows)

            # Idempotent human Sign-off
            idem = {"Idempotency-Key": f"signoff-{run_a}"}
            app1 = await client.post(
                f"/api/runs/{run_a}/nodes/signoff/approve",
                headers=idem,
                json={"reason": "Verified after rework"},
            )
            assert app1.status_code == 200
            assert app1.json()["state"] == "succeeded"
            app2 = await client.post(
                f"/api/runs/{run_a}/nodes/signoff/approve",
                headers=idem,
                json={"reason": "Verified after rework"},
            )
            assert app2.status_code == 200
            assert app2.json()["state"] == "succeeded"

            # Part B: always_fraud hits max_rework_rounds=3 -> terminal 'blocked'
            run_b = (
                await client.post(
                    "/api/runs",
                    json=RunCreateRequest(
                        template_name="standard-delivery",
                        template_version=1,
                        objective="Drill 3 cap",
                        draft_harness="mock",
                        review_harness="mock",
                        node_scenario_overrides={
                            "draft": "always_fraud",
                            "review": "readonly_probe_review",
                        },
                    ).model_dump(mode="json"),
                )
            ).json()["id"]

            deadline = time.time() + 25.0
            detail_b: dict[str, Any] = {}
            while time.time() < deadline:
                detail_b = (await client.get(f"/api/runs/{run_b}")).json()
                if detail_b["state"] in {"blocked", "failed", "succeeded"}:
                    break
                await asyncio.sleep(0.15)
            assert detail_b["state"] == "blocked"
            assert detail_b["rework_round"] == 3
    finally:
        await runner.close()
        runner_task.cancel()
        srv.stop()


# ---------------------------------------------------------------------------
# Scenario 4: Zero-Trust Model Proxy (403 Budget, 401 Post-Finish, Zero Sentinel Key Leak)
# ---------------------------------------------------------------------------
async def test_drill_4_zero_trust_proxy_budget_revocation_and_key_isolation(tmp_path) -> None:
    sentinel_key = "sk-sentinel-never-expose-9999"
    upstream = FastAPI()

    @upstream.post("/v1/chat/completions")
    async def chat(request: Request):
        assert request.headers.get("authorization") == f"Bearer {sentinel_key}"
        return JSONResponse(
            {
                "id": "cmpl-1",
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}}],
                "usage": {"prompt_tokens": 20, "completion_tokens": 10, "total_tokens": 30},
            }
        )

    up_port = _free_port()
    up_srv = _LiveServer(upstream, up_port)
    up_srv.start()

    hub_port = _free_port()
    app = create_app(
        HubSettings(
            database_url=f"sqlite+aiosqlite:///{tmp_path / 'drill4.db'}",
            workspace_root=str(tmp_path / "ws"),
            hub_port=hub_port,
            proxy_public_base_url=f"http://127.0.0.1:{hub_port}/proxy/v1",
            poll_interval_sec=0.1,
            upstream_openai_base_url=f"http://127.0.0.1:{up_port}/v1",
            upstream_openai_api_key=sentinel_key,
            upstream_default_model="gpt-test",
        )
    )
    hub_srv = _LiveServer(app, hub_port)
    hub_srv.start()

    r_cfg = RunnerSettings(
        runner_hub_url=f"ws://127.0.0.1:{hub_port}/ws/runners",
        runner_id="drill4-runner",
        runner_data_dir=str(tmp_path / "rdata"),
        runner_harnesses="mock",
    )
    observed_dispatch_tokens: list[str] = []

    async def _inspecting_executor(msg, emit, abort_ev):
        assert sentinel_key not in json.dumps(msg)
        tok = str((msg.get("proxy") or {}).get("token") or "")
        if tok:
            observed_dispatch_tokens.append(tok)
        return await execute_dispatch_node(msg, emit, abort_ev, settings=r_cfg)

    runner = RunnerClient(r_cfg, executor_fn=_inspecting_executor)
    runner_task = asyncio.create_task(runner.start_forever())

    try:
        await runner.wait_connected()
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{hub_port}", timeout=15.0) as client:
            await client.post(
                "/api/templates",
                json=WorkflowTemplateCreate(
                    name="proxy-test",
                    version=1,
                    nodes=[NodeSpec(key="draft", type="agent", name="Draft", harness="mock")],
                ).model_dump(mode="json"),
            )

            # Subtest A: max_requests=2 with proxy_burn (5 calls) -> 403 BUDGET_EXCEEDED -> node failed
            run_a = (
                await client.post(
                    "/api/runs",
                    json=RunCreateRequest(
                        template_name="proxy-test",
                        template_version=1,
                        objective="Drill 4 budget",
                        draft_harness="mock",
                        node_scenario_overrides={"draft": "proxy_burn"},
                        budget_overrides={"draft": {"max_requests": 2, "max_tokens": 5000}},
                    ).model_dump(mode="json"),
                )
            ).json()["id"]

            deadline = time.time() + 10.0
            detail_a: dict[str, Any] = {}
            while time.time() < deadline:
                detail_a = (await client.get(f"/api/runs/{run_a}")).json()
                if detail_a["state"] in {"failed", "succeeded"}:
                    break
                await asyncio.sleep(0.1)
            assert detail_a["state"] == "failed"
            assert "403" in detail_a["error"] or "budget" in detail_a["error"].lower()
            assert app.state.ctx.metrics.get_value("relaygate_budget_exceeded_total") >= 1

            # Subtest B: normal_with_proxy succeeds, then replaying its token MUST return 401
            run_b = (
                await client.post(
                    "/api/runs",
                    json=RunCreateRequest(
                        template_name="proxy-test",
                        template_version=1,
                        objective="Drill 4 normal",
                        draft_harness="mock",
                        node_scenario_overrides={"draft": "normal_with_proxy"},
                    ).model_dump(mode="json"),
                )
            ).json()["id"]

            deadline = time.time() + 10.0
            detail_b: dict[str, Any] = {}
            while time.time() < deadline:
                detail_b = (await client.get(f"/api/runs/{run_b}")).json()
                if detail_b["state"] == "succeeded":
                    break
                await asyncio.sleep(0.1)
            assert detail_b["state"] == "succeeded"

            # Verify captured token from completed node is immediately revoked -> 401
            assert len(observed_dispatch_tokens) >= 2
            replay_resp = await client.post(
                "/proxy/v1/chat/completions",
                headers={"Authorization": f"Bearer {observed_dispatch_tokens[-1]}"},
                json={"messages": [{"role": "user", "content": "replay"}]},
            )
            assert replay_resp.status_code == 401

            # Verify sentinel key NEVER appeared anywhere in Runner Spool or Pi models.json
            for p in Path(tmp_path / "rdata").rglob("*"):
                if p.is_file():
                    assert sentinel_key not in p.read_text(encoding="utf-8", errors="replace")
    finally:
        await runner.close()
        runner_task.cancel()
        hub_srv.stop()
        up_srv.stop()


# ---------------------------------------------------------------------------
# Scenario 5: Real MySQL 8.4 + Redis 7 + 2x Hub Cross-Instance Penetration, Reconcile & Mid-Stream Revocation
# ---------------------------------------------------------------------------
def _start_docker_infra(mysql_port: int, redis_port: int) -> tuple[str, str]:
    suffix = uuid.uuid4().hex[:8]
    mysql_name = f"rg-test-mysql-{suffix}"
    redis_name = f"rg-test-redis-{suffix}"
    init_sh = str(Path("deploy/mysql/init.sh").resolve())

    subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--name",
            mysql_name,
            "-p",
            f"127.0.0.1:{mysql_port}:3306",
            "-e",
            "MYSQL_ROOT_PASSWORD=root_test_pass",
            "-e",
            "MYSQL_DATABASE=relaygate",
            "-e",
            "MYSQL_APP_USER=relaygate",
            "-e",
            "MYSQL_APP_PASSWORD=relaygate_test_pass",
            "-v",
            f"{init_sh}:/docker-entrypoint-initdb.d/init.sh:ro",
            "mysql:8.4",
        ],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--name",
            redis_name,
            "-p",
            f"127.0.0.1:{redis_port}:6379",
            "redis:7-alpine",
            "redis-server",
            "--save",
            "",
            "--appendonly",
            "no",
        ],
        check=True,
        capture_output=True,
    )

    # Wait for Redis & MySQL least-privilege user 'relaygate' to accept connections
    deadline = time.time() + 60.0
    while time.time() < deadline:
        r_ok = (
            subprocess.run(
                ["docker", "exec", redis_name, "redis-cli", "ping"],
                capture_output=True,
                text=True,
            ).returncode
            == 0
        )
        m_ok = (
            subprocess.run(
                [
                    "docker",
                    "exec",
                    mysql_name,
                    "mysql",
                    "-urelaygate",
                    "-prelaygate_test_pass",
                    "-e",
                    "SELECT 1",
                    "relaygate",
                ],
                capture_output=True,
                text=True,
            ).returncode
            == 0
        )
        if r_ok and m_ok:
            return mysql_name, redis_name
        time.sleep(1.0)
    raise RuntimeError("MySQL 8.4 / Redis 7 containers did not become ready in time")


async def test_drill_5_mysql8_redis7_dual_hub_cross_instance_and_midstream_revocation(tmp_path) -> None:
    mysql_port = _free_port()
    redis_port = _free_port()
    mysql_ctr, redis_ctr = _start_docker_infra(mysql_port, redis_port)

    # Slow-streaming mock upstream for Subtest 5b mid-stream cut-off
    upstream = FastAPI()

    @upstream.post("/v1/chat/completions")
    async def slow_stream_chat(request: Request):
        body = await request.json()
        if body.get("stream"):
            async def gen():
                for i in range(20):
                    await asyncio.sleep(0.12)
                    yield f"data: {json.dumps({'choices': [{'index': 0, 'delta': {'content': f'c{i} '}}]})}\n\n"
                yield "data: [DONE]\n\n"

            return StreamingResponse(gen(), media_type="text/event-stream")
        return JSONResponse({"choices": [{"message": {"content": "ok"}}], "usage": {"total_tokens": 10}})

    up_port = _free_port()
    up_srv = _LiveServer(upstream, up_port)
    up_srv.start()

    db_url = f"mysql+asyncmy://relaygate:relaygate_test_pass@127.0.0.1:{mysql_port}/relaygate"
    redis_url = f"redis://127.0.0.1:{redis_port}/0"
    ws_root = str(tmp_path / "ws")

    hub1_port = _free_port()
    hub2_port = _free_port()

    app1 = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="hub-1",
            workspace_root=ws_root,
            poll_interval_sec=0.15,
            sse_reconcile_interval_sec=0.2,
            upstream_openai_base_url=f"http://127.0.0.1:{up_port}/v1",
            upstream_openai_api_key="sk-drill5",
        )
    )
    app2 = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="hub-2",
            workspace_root=ws_root,
            poll_interval_sec=10.0,  # let hub-1 drive scheduling cleanly
            sse_reconcile_interval_sec=0.2,
            upstream_openai_base_url=f"http://127.0.0.1:{up_port}/v1",
            upstream_openai_api_key="sk-drill5",
        )
    )

    srv1 = uvicorn.Server(uvicorn.Config(app1, host="127.0.0.1", port=hub1_port, log_level="error"))
    srv2 = uvicorn.Server(uvicorn.Config(app2, host="127.0.0.1", port=hub2_port, log_level="error"))
    srv1_task = asyncio.create_task(srv1.serve())
    srv2_task = asyncio.create_task(srv2.serve())
    deadline = time.time() + 15.0
    while (not srv1.started or not srv2.started) and time.time() < deadline:
        await asyncio.sleep(0.02)
    assert srv1.started and srv2.started

    r_cfg = RunnerSettings(
        runner_hub_url=f"ws://127.0.0.1:{hub1_port}/ws/runners",
        runner_id="drill5-runner",
        runner_data_dir=str(tmp_path / "rdata"),
        runner_harnesses="mock",
    )
    runner = RunnerClient(r_cfg, executor_fn=partial(execute_dispatch_node, settings=r_cfg))
    runner_task = asyncio.create_task(runner.start_forever())

    try:
        await runner.wait_connected()
        async with httpx.AsyncClient(timeout=20.0) as client:
            c1 = f"http://127.0.0.1:{hub1_port}"
            c2 = f"http://127.0.0.1:{hub2_port}"

            # Check both Hubs healthy with MySQL + Redis
            rz1 = (await client.get(f"{c1}/readyz")).json()
            assert rz1["status"] == "ok"
            assert rz1["components"]["db"] == "ok"
            assert rz1["components"]["redis"] == "ok"

            # Subtest 5a: Drop ONE Redis PUBLISH on hub-1 while Runner->hub-1 and SSE->hub-2
            dropped_once = False
            dropped_event_id = 0

            def _drop_one(_rid: str, _eid: int, etype: str) -> bool:
                nonlocal dropped_once, dropped_event_id
                if etype == "node.text_delta" and not dropped_once:
                    dropped_once = True
                    dropped_event_id = int(_eid)
                    return True
                return False

            app1.state.ctx.event_bus.drop_next_publish_predicate = _drop_one

            run_resp = await client.post(
                f"{c1}/api/runs",
                json=RunCreateRequest(
                    template_name="standard-delivery",
                    template_version=1,
                    objective="Drill 5 dual-hub MySQL+Redis",
                    draft_harness="mock",
                    review_harness="mock",
                    node_scenario_overrides={"draft": "slow"},
                ).model_dump(mode="json"),
            )
            assert run_resp.status_code == 201
            run_id = run_resp.json()["id"]

            # Connect SSE to Hub-2 and read first 3 events (includes reconcile recovery of dropped publish!)
            part1 = await _collect_sse_until(client, f"{c2}/api/runs/{run_id}/events", stop_after_count=3)
            last_id = part1[-1]["event_id"]

            # Wait for run to reach waiting_human via hub-1, then resume SSE on hub-2 with Last-Event-ID
            deadline = time.time() + 20.0
            while time.time() < deadline:
                st = (await client.get(f"{c2}/api/runs/{run_id}")).json()["state"]
                if st == "waiting_human":
                    break
                await asyncio.sleep(0.15)
            assert st == "waiting_human"

            part2 = await _collect_sse_until(
                client,
                f"{c2}/api/runs/{run_id}/events",
                last_event_id=last_id,
                stop_event_types={"node.succeeded"},
            )
            # Approve via hub-2 and confirm final succeeded
            app_resp = await client.post(
                f"{c2}/api/runs/{run_id}/nodes/signoff/approve",
                headers={"Idempotency-Key": f"d5-app-{run_id}"},
                json={"reason": "Dual-hub verified"},
            )
            assert app_resp.status_code == 200
            assert app_resp.json()["state"] == "succeeded"

            assert dropped_once and dropped_event_id > 0
            assert app1.state.ctx.metrics.get_value("relaygate_redis_pubsub_published_total") > 0
            assert app2.state.ctx.metrics.get_value("relaygate_sse_reconcile_recovered_events_total") >= 1
            ids_all = [e["event_id"] for e in part1 + part2]
            assert dropped_event_id in ids_all
            async with app2.state.ctx.db.session() as session:
                db_ids = list(
                    (
                        await session.scalars(
                            select(RunEvent.event_id)
                            .where(
                                RunEvent.run_id == run_id,
                                RunEvent.is_stale.is_(False),
                                RunEvent.event_id <= ids_all[-1],
                            )
                            .order_by(RunEvent.event_id.asc())
                        )
                    ).all()
                )
            assert ids_all == [int(x) for x in db_ids]

            # Subtest 5b: Token issued on hub-1 -> stream on hub-2 -> revoke on hub-1 -> <=1s 401 & mid-stream cut-off
            tok_5b = await issue_dispatch_proxy_token(
                app1.state.ctx,
                dispatch_id="dsp_5b_mid",
                run_id=run_id,
                node_id="node_5b",
                max_tokens=10000,
                max_requests=20,
            )

            chunks_received = 0
            revoke_t0 = 0.0

            async def _revoke_after_two_chunks():
                nonlocal revoke_t0
                while chunks_received < 2:
                    await asyncio.sleep(0.03)
                revoke_t0 = time.monotonic()
                r_rev = await client.post(f"{c1}/api/dispatches/dsp_5b_mid/revoke-token")
                assert r_rev.status_code == 200

            rev_task = asyncio.create_task(_revoke_after_two_chunks())
            async with client.stream(
                "POST",
                f"{c2}/proxy/v1/chat/completions",
                headers={"Authorization": f"Bearer {tok_5b}"},
                json={"messages": [{"role": "user", "content": "stream"}], "stream": True},
            ) as stream_resp:
                assert stream_resp.status_code == 200
                async for line in stream_resp.aiter_lines():
                    if line.startswith("data: ") and "c" in line:
                        chunks_received += 1
            await rev_task

            assert 2 <= chunks_received < 10
            # New request to hub-2 within <= 1s MUST return 401
            new_req = await client.post(
                f"{c2}/proxy/v1/chat/completions",
                headers={"Authorization": f"Bearer {tok_5b}"},
                json={"messages": [{"role": "user", "content": "after revoke"}], "stream": False},
            )
            elapsed_since_revoke = time.monotonic() - revoke_t0
            assert new_req.status_code == 401
            assert elapsed_since_revoke <= 1.0
            assert app2.state.ctx.metrics.get_value("relaygate_proxy_revoked_mid_stream_total") >= 1

            async with app2.state.ctx.db.session() as session:
                audit = await session.scalar(
                    select(ProxyTokenAudit).where(ProxyTokenAudit.dispatch_id == "dsp_5b_mid")
                )
                assert audit is not None and audit.revoked is True
    finally:
        await runner.close()
        runner_task.cancel()
        srv1.should_exit = True
        srv2.should_exit = True
        await asyncio.gather(srv1_task, srv2_task, return_exceptions=True)
        up_srv.stop()
        subprocess.run(["docker", "rm", "-f", mysql_ctr, redis_ctr], capture_output=True)
