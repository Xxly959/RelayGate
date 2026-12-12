from __future__ import annotations

import asyncio
import atexit
import json
import os
import socket
import subprocess
import threading
import time
import uuid
from datetime import timedelta
from functools import partial
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx
import pytest
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import create_async_engine

from hub import engine
from hub.app import create_app
from hub.config import HubSettings
from hub.db import utcnow
from hub.events import EventRepository, format_sse_cursor
from hub.models import Dispatch, NodeRun, ProxyTokenAudit, RunEvent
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
    last_event_id: int | str = 0,
    stop_after_count: int | None = None,
    stop_event_types: set[str] | None = None,
    timeout: float = 15.0,
) -> list[dict[str, Any]]:
    headers = {"Accept": "text/event-stream"}
    if isinstance(last_event_id, str):
        if last_event_id.strip():
            headers["Last-Event-ID"] = last_event_id.strip()
    elif last_event_id > 0:
        headers["Last-Event-ID"] = format_sse_cursor(last_event_id)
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
            last_seq_a = sse_part1[-1]["run_seq"]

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

            # Resume SSE with Last-Event-ID -> lossless union of all events ordered by run_seq
            sse_part2 = await _collect_sse_until(
                client,
                f"/api/runs/{run_a}/events",
                last_event_id=last_seq_a,
                stop_event_types={"node.succeeded"},
            )
            combined_seqs = [e["run_seq"] for e in sse_part1 + sse_part2]
            assert combined_seqs == list(range(1, len(combined_seqs) + 1))
            assert sse_part2[0]["run_seq"] == last_seq_a + 1
            async with app.state.ctx.db.session() as session:
                db_seqs = list(
                    (
                        await session.scalars(
                            select(RunEvent.run_seq)
                            .where(
                                RunEvent.run_id == run_a,
                                RunEvent.is_stale.is_(False),
                                RunEvent.run_seq <= combined_seqs[-1],
                            )
                            .order_by(RunEvent.run_seq.asc())
                        )
                    ).all()
                )
            assert combined_seqs == [int(x) for x in db_seqs]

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


# ---------------------------------------------------------------------------
# Shared MySQL 8.4 + Redis 7 Infrastructure Helper (CI services OR local Docker)
# ---------------------------------------------------------------------------
_SHARED_INFRA: dict[str, Any] = {}


def _cleanup_shared_docker_infra() -> None:
    ctrs = _SHARED_INFRA.get("docker_containers") or []
    if ctrs:
        subprocess.run(["docker", "rm", "-f", *ctrs], capture_output=True)
        _SHARED_INFRA.clear()


atexit.register(_cleanup_shared_docker_infra)


def _ensure_mysql_redis_infra() -> tuple[str, str, str]:
    """Return (mysql_admin_url, mysql_app_base_url_template, redis_url).

    If RELAYGATE_TEST_MYSQL_URL and RELAYGATE_TEST_REDIS_URL are provided (e.g. GitHub Actions
    services), connect directly without spawning Docker containers; otherwise spin up one shared
    local mysql:8.4 + redis:7-alpine container pair reused across all MySQL drills in this process.
    """
    env_mysql = os.environ.get("RELAYGATE_TEST_MYSQL_URL", "").strip()
    env_redis = os.environ.get("RELAYGATE_TEST_REDIS_URL", "").strip()
    if env_mysql and env_redis:
        parsed = urlparse(env_mysql)
        host = parsed.hostname or "127.0.0.1"
        port = parsed.port or 3306
        user = parsed.username or "root"
        pwd = parsed.password or ""
        auth = f"{user}:{pwd}@" if pwd else f"{user}@"
        return env_mysql, f"mysql+asyncmy://{auth}{host}:{port}/{{db_name}}", env_redis

    if _SHARED_INFRA.get("ready"):
        return (
            _SHARED_INFRA["mysql_admin_url"],
            _SHARED_INFRA["mysql_app_template"],
            _SHARED_INFRA["redis_url"],
        )

    mysql_port = _free_port()
    redis_port = _free_port()
    mysql_ctr, redis_ctr = _start_docker_infra(mysql_port, redis_port)
    _SHARED_INFRA["docker_containers"] = [mysql_ctr, redis_ctr]
    _SHARED_INFRA["mysql_admin_url"] = (
        f"mysql+asyncmy://root:root_test_pass@127.0.0.1:{mysql_port}/relaygate"
    )
    _SHARED_INFRA["mysql_app_template"] = (
        f"mysql+asyncmy://relaygate:relaygate_test_pass@127.0.0.1:{mysql_port}/{{db_name}}"
    )
    _SHARED_INFRA["redis_url"] = f"redis://127.0.0.1:{redis_port}/0"
    _SHARED_INFRA["ready"] = True
    return (
        _SHARED_INFRA["mysql_admin_url"],
        _SHARED_INFRA["mysql_app_template"],
        _SHARED_INFRA["redis_url"],
    )


async def _create_isolated_mysql_db() -> tuple[str, str, str, str]:
    """Create a fresh isolated MySQL database for one test and return (db_url, redis_url, db_name, admin_url)."""
    admin_url, app_tpl, redis_url = _ensure_mysql_redis_infra()
    db_name = f"rg_it_{uuid.uuid4().hex[:10]}"
    admin_engine = create_async_engine(admin_url, future=True)
    try:
        async with admin_engine.begin() as conn:
            await conn.execute(
                text(f"CREATE DATABASE `{db_name}` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
            )
            parsed_app = urlparse(app_tpl.format(db_name=db_name))
            app_user = parsed_app.username or ""
            if app_user and app_user != "root":
                await conn.execute(
                    text(
                        f"GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, INDEX, ALTER, REFERENCES "
                        f"ON `{db_name}`.* TO '{app_user}'@'%'"
                    )
                )
                await conn.execute(text("FLUSH PRIVILEGES"))
    finally:
        await admin_engine.dispose()
    return app_tpl.format(db_name=db_name), redis_url, db_name, admin_url


async def _drop_isolated_mysql_db(admin_url: str, db_name: str) -> None:
    admin_engine = create_async_engine(admin_url, future=True)
    try:
        async with admin_engine.begin() as conn:
            await conn.execute(text(f"DROP DATABASE IF EXISTS `{db_name}`"))
    finally:
        await admin_engine.dispose()


async def _start_hub_in_loop(app: FastAPI, port: int) -> tuple[uvicorn.Server, asyncio.Task[None]]:
    srv = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    task = asyncio.create_task(srv.serve())
    deadline = time.time() + 15.0
    while not srv.started and time.time() < deadline:
        await asyncio.sleep(0.02)
    assert srv.started, f"Hub on port {port} failed to start"
    return srv, task


async def _stop_hub_in_loop(srv: uvicorn.Server, task: asyncio.Task[None]) -> None:
    srv.should_exit = True
    await asyncio.gather(task, return_exceptions=True)


async def test_drill_5_mysql8_redis7_dual_hub_cross_instance_and_midstream_revocation(tmp_path) -> None:
    db_url, redis_url, db_name, admin_url = await _create_isolated_mysql_db()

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

    srv1, srv1_task = await _start_hub_in_loop(app1, hub1_port)
    srv2, srv2_task = await _start_hub_in_loop(app2, hub2_port)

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
            dropped_run_seq = 0

            def _drop_one(_rid: str, rseq: int, etype: str) -> bool:
                nonlocal dropped_once, dropped_run_seq
                if etype == "node.text_delta" and not dropped_once:
                    dropped_once = True
                    dropped_run_seq = int(rseq)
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
            last_seq = part1[-1]["run_seq"]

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
                last_event_id=last_seq,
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

            assert dropped_once and dropped_run_seq > 0
            assert app1.state.ctx.metrics.get_value("relaygate_redis_pubsub_published_total") > 0
            assert app2.state.ctx.metrics.get_value("relaygate_sse_reconcile_recovered_events_total") >= 1
            seqs_all = [e["run_seq"] for e in part1 + part2]
            assert dropped_run_seq in seqs_all
            assert seqs_all == list(range(1, len(seqs_all) + 1))
            async with app2.state.ctx.db.session() as session:
                db_seqs = list(
                    (
                        await session.scalars(
                            select(RunEvent.run_seq)
                            .where(
                                RunEvent.run_id == run_id,
                                RunEvent.is_stale.is_(False),
                                RunEvent.run_seq <= seqs_all[-1],
                            )
                            .order_by(RunEvent.run_seq.asc())
                        )
                    ).all()
                )
            assert seqs_all == [int(x) for x in db_seqs]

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
        await _stop_hub_in_loop(srv1, srv1_task)
        await _stop_hub_in_loop(srv2, srv2_task)
        up_srv.stop()
        await _drop_isolated_mysql_db(admin_url, db_name)


# ---------------------------------------------------------------------------
# Scenario 6 (P0.1): Dual-Hub Rolling Restart + Lease Expiry Grace + Renewal TOCTOU Guard
# ---------------------------------------------------------------------------
async def test_drill_6_mysql8_redis7_dual_hub_rolling_restart_and_lease_toctou(tmp_path) -> None:
    db_url, redis_url, db_name, admin_url = await _create_isolated_mysql_db()
    ws_root = str(tmp_path / "ws_drill6")
    hub_a_port = _free_port()
    hub_b_port = _free_port()

    app_a = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="hub-a",
            workspace_root=ws_root,
            poll_interval_sec=0.15,
            lease_ttl_sec=2.5,
            lease_grace_sec=1.0,
        )
    )
    app_b = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="hub-b",
            workspace_root=ws_root,
            poll_interval_sec=0.15,
            lease_ttl_sec=2.5,
            lease_grace_sec=1.0,
        )
    )
    srv_a, srv_a_task = await _start_hub_in_loop(app_a, hub_a_port)
    srv_b, srv_b_task = await _start_hub_in_loop(app_b, hub_b_port)

    r_cfg = RunnerSettings(
        runner_hub_url=f"ws://127.0.0.1:{hub_a_port}/ws/runners",
        runner_id="drill6-runner-a",
        runner_data_dir=str(tmp_path / "rdata6"),
        runner_harnesses="mock",
        runner_heartbeat_sec=0.4,
    )
    runner = RunnerClient(
        r_cfg,
        executor_fn=partial(
            execute_dispatch_node,
            settings=r_cfg,
            adapter_factory=lambda _h: MockHarnessAdapter(chunk_delay_sec=0.18),
        ),
    )
    runner_task = asyncio.create_task(runner.start_forever())
    srv_b2: uvicorn.Server | None = None
    srv_b2_task: asyncio.Task[None] | None = None

    try:
        await runner.wait_connected()
        async with httpx.AsyncClient(timeout=20.0) as client:
            ca = f"http://127.0.0.1:{hub_a_port}"
            cb = f"http://127.0.0.1:{hub_b_port}"

            await client.post(
                f"{ca}/api/templates",
                json=WorkflowTemplateCreate(
                    name="single-slow-agent",
                    version=1,
                    nodes=[NodeSpec(key="draft", type="agent", name="Draft", harness="mock")],
                ).model_dump(mode="json"),
            )

            # Part A: Submit long task executed via Hub A, then perform rolling restart of Hub B mid-flight
            run_a = (
                await client.post(
                    f"{cb}/api/runs",
                    json=RunCreateRequest(
                        template_name="single-slow-agent",
                        template_version=1,
                        objective="Rolling restart Hub B while Hub A runs",
                        draft_harness="mock",
                        node_scenario_overrides={"draft": "slow"},
                    ).model_dump(mode="json"),
                )
            ).json()["id"]

            # Wait until draft is running on Hub A
            deadline = time.time() + 10.0
            dsp_a = ""
            while time.time() < deadline:
                detail = (await client.get(f"{ca}/api/runs/{run_a}")).json()
                if detail["nodes"][0]["state"] == "running":
                    dsp_a = str(detail["nodes"][0]["active_dispatch_id"] or "")
                    break
                await asyncio.sleep(0.05)
            assert dsp_a

            # Rolling restart Hub B (stop + start fresh Hub B instance on same MySQL+Redis)
            await _stop_hub_in_loop(srv_b, srv_b_task)
            app_b2 = create_app(
                HubSettings(
                    database_url=db_url,
                    redis_url=redis_url,
                    hub_instance_id="hub-b",
                    workspace_root=ws_root,
                    poll_interval_sec=0.15,
                    lease_ttl_sec=2.5,
                    lease_grace_sec=1.0,
                )
            )
            srv_b2, srv_b2_task = await _start_hub_in_loop(app_b2, hub_b_port)

            # Immediately verify Hub A's in-flight node was NOT quarantined to unknown
            mid_detail = (await client.get(f"{ca}/api/runs/{run_a}")).json()
            assert mid_detail["nodes"][0]["state"] in {"running", "succeeded"}

            # Task on Hub A continues and finishes cleanly with execution_counts == 1
            deadline = time.time() + 15.0
            while time.time() < deadline:
                detail = (await client.get(f"{cb}/api/runs/{run_a}")).json()
                if detail["state"] == "succeeded":
                    break
                await asyncio.sleep(0.1)
            assert detail["state"] == "succeeded"
            assert runner.execution_counts[dsp_a] == 1

            # Part B: Genuine runner disconnect -> only enters unknown AFTER lease + grace, then claims back
            run_b = (
                await client.post(
                    f"{ca}/api/runs",
                    json=RunCreateRequest(
                        template_name="single-slow-agent",
                        template_version=1,
                        objective="Genuine disconnect lease+grace then claim",
                        draft_harness="mock",
                        node_scenario_overrides={"draft": "slow"},
                    ).model_dump(mode="json"),
                )
            ).json()["id"]

            deadline = time.time() + 10.0
            dsp_b = ""
            while time.time() < deadline:
                d_b = (await client.get(f"{ca}/api/runs/{run_b}")).json()
                if d_b["nodes"][0]["state"] == "running":
                    dsp_b = str(d_b["nodes"][0]["active_dispatch_id"] or "")
                    break
                await asyncio.sleep(0.05)
            assert dsp_b

            runner.reconnect_gate.clear()
            await runner.force_disconnect()
            t_disconnect = time.monotonic()

            # Wait for lease (2.5s) + grace (1.0s) expiry -> transitions to unknown
            deadline = time.time() + 12.0
            unknown_at = 0.0
            while time.time() < deadline:
                d_b = (await client.get(f"{cb}/api/runs/{run_b}")).json()
                if d_b["nodes"][0]["state"] == "unknown":
                    unknown_at = time.monotonic()
                    break
                await asyncio.sleep(0.1)
            assert unknown_at > 0.0
            assert (unknown_at - t_disconnect) >= 2.0, "Entered unknown before lease+grace elapsed"

            # Reconnect original runner -> claims matching dispatch and completes without re-executing
            runner.reconnect_gate.set()
            deadline = time.time() + 15.0
            while time.time() < deadline:
                d_b = (await client.get(f"{ca}/api/runs/{run_b}")).json()
                if d_b["state"] == "succeeded":
                    break
                await asyncio.sleep(0.1)
            assert d_b["state"] == "succeeded"
            assert runner.execution_counts[dsp_b] == 1

            # Part C: Real MySQL TOCTOU test — renew_lease commits before expire_stale_leases conditional UPDATE
            async with app_a.state.ctx.db.session() as s1, app_b2.state.ctx.db.session() as s2:
                run_c, nodes_c = await engine.create_run(
                    s1,
                    RunCreateRequest(
                        template_name="single-slow-agent",
                        template_version=1,
                        objective="MySQL lease TOCTOU check",
                        draft_harness="mock",
                    ),
                    ws_root,
                )
                draft_c = nodes_c[0]
                dsp_c = await engine.allocate_dispatch(s1, run_c, draft_c, "runner-c", lease_ttl_sec=1.0)
                assert dsp_c is not None
                stale_check_now = utcnow() + timedelta(seconds=15)
                cutoff = stale_check_now - timedelta(seconds=5.0)
                # s2 renews lease well past cutoff (same fencing_token & running state)
                assert await engine.renew_lease(s2, draft_c.id, dsp_c.fencing_token, lease_ttl_sec=60.0)
                # s1 attempts conditional expiry UPDATE with old cutoff -> MySQL current-read sees new lease -> 0 rows!
                overwrote = await engine.transition_node_cas(
                    s1,
                    draft_c.id,
                    dsp_c.fencing_token,
                    ("running",),
                    {"state": "unknown", "updated_at": stale_check_now},
                    extra_where=(
                        NodeRun.lease_expires_at.is_not(None),
                        NodeRun.lease_expires_at < cutoff,
                    ),
                )
                assert overwrote is False
                fresh_c = await s2.get(NodeRun, draft_c.id)
                assert fresh_c is not None and fresh_c.state == "running"
    finally:
        await runner.close()
        runner_task.cancel()
        await _stop_hub_in_loop(srv_a, srv_a_task)
        if srv_b2 is not None and srv_b2_task is not None:
            await _stop_hub_in_loop(srv_b2, srv_b2_task)
        else:
            await _stop_hub_in_loop(srv_b, srv_b_task)
        await _drop_isolated_mysql_db(admin_url, db_name)


# ---------------------------------------------------------------------------
# Scenario 7 (P0.2): MySQL Concurrent TX SSE Gap Repro vs Per-Run run_seq Fix + Migration
# ---------------------------------------------------------------------------
async def test_drill_7_mysql8_redis7_sse_concurrent_tx_no_loss_and_migration(tmp_path) -> None:
    db_url, redis_url, db_name, admin_url = await _create_isolated_mysql_db()
    ws_root = str(tmp_path / "ws_drill7")
    hub1_port = _free_port()
    hub2_port = _free_port()

    app1 = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="hub-sse-1",
            workspace_root=ws_root,
            poll_interval_sec=5.0,
            sse_reconcile_interval_sec=0.15,
        )
    )
    app2 = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="hub-sse-2",
            workspace_root=ws_root,
            poll_interval_sec=5.0,
            sse_reconcile_interval_sec=0.15,
        )
    )
    srv1, srv1_task = await _start_hub_in_loop(app1, hub1_port)
    srv2, srv2_task = await _start_hub_in_loop(app2, hub2_port)

    try:
        ctx1 = app1.state.ctx
        ctx2 = app2.state.ctx

        # ---- Part A: Deterministically reproduce the OLD AUTO_INCREMENT event_id MVCC gap in MySQL 8.4 ----
        repro_run_id = f"run_repro_{uuid.uuid4().hex[:8]}"
        async with ctx1.db.session() as tx1, ctx1.db.session() as tx2, ctx2.db.session() as reader:
            now = utcnow()
            # tx1 inserts FIRST -> gets smaller AUTO_INCREMENT event_id (uncommitted!)
            r1 = RunEvent(
                run_id=repro_run_id,
                run_seq=None,
                node_id="n1",
                dispatch_id=f"dsp_old_1_{uuid.uuid4().hex[:6]}",
                fencing_token=1,
                seq=1,
                event_type="legacy.slow_tx",
                payload_json={"tx": 1},
                is_stale=False,
                created_at=now,
            )
            tx1.add(r1)
            await tx1.flush()
            eid1 = int(r1.event_id)

            # tx2 inserts SECOND -> gets larger AUTO_INCREMENT event_id and commits immediately!
            r2 = RunEvent(
                run_id=repro_run_id,
                run_seq=None,
                node_id="n2",
                dispatch_id=f"dsp_old_2_{uuid.uuid4().hex[:6]}",
                fencing_token=1,
                seq=1,
                event_type="legacy.fast_tx",
                payload_json={"tx": 2},
                is_stale=False,
                created_at=now,
            )
            tx2.add(r2)
            await tx2.commit()
            eid2 = int(r2.event_id)
            assert eid2 > eid1

            # Legacy SSE query using global event_id sees ONLY eid2 and advances cursor to eid2!
            seen_first = list(
                (
                    await reader.scalars(
                        select(RunEvent.event_id)
                        .where(
                            RunEvent.run_id == repro_run_id,
                            RunEvent.is_stale.is_(False),
                            RunEvent.event_id > 0,
                        )
                        .order_by(RunEvent.event_id.asc())
                    )
                ).all()
            )
            assert [int(x) for x in seen_first] == [eid2]
            legacy_cursor = eid2

            # tx1 now commits eid1 -> legacy cursor > eid2 PERMANENTLY MISSES eid1!
            await tx1.commit()
            async with ctx2.db.session() as reader2:
                seen_after = list(
                    (
                        await reader2.scalars(
                            select(RunEvent.event_id)
                            .where(
                                RunEvent.run_id == repro_run_id,
                                RunEvent.is_stale.is_(False),
                                RunEvent.event_id > legacy_cursor,
                            )
                            .order_by(RunEvent.event_id.asc())
                        )
                    ).all()
                )
            assert seen_after == [], "Legacy event_id cursor must stably reproduce permanent frame loss"

        # ---- Part B: Fixed per-run run_seq under concurrent writers + Redis drops + SSE reconnect ----
        c1 = f"http://127.0.0.1:{hub1_port}"
        c2 = f"http://127.0.0.1:{hub2_port}"
        async with httpx.AsyncClient(timeout=20.0) as client:
            run_id = (
                await client.post(
                    f"{c1}/api/runs",
                    json=RunCreateRequest(
                        objective="Concurrent MySQL writers SSE zero-loss",
                        draft_harness="mock",
                        review_harness="mock",
                    ).model_dump(mode="json"),
                )
            ).json()["id"]

            # Drop 30% of Redis PUBLISH notifications on Hub-1
            dropped_count = 0

            def _drop_some(_rid: str, rseq: int, etype: str) -> bool:
                nonlocal dropped_count
                if etype != "run.created" and int(rseq) % 3 == 0:
                    dropped_count += 1
                    return True
                return False

            ctx1.event_bus.drop_next_publish_predicate = _drop_some

            # Start SSE stream on Hub-2 with forced mid-stream disconnect & rseq reconnect
            expected_total = 1 + 24  # run.created + 24 concurrent events (12 runner + 12 hub)
            sse_received: list[dict[str, Any]] = []
            sse_done = asyncio.Event()

            async def _sse_consumer() -> None:
                cursor = ""
                disconnected_once = False
                while len(sse_received) < expected_total:
                    headers = {"Accept": "text/event-stream"}
                    if cursor:
                        headers["Last-Event-ID"] = cursor
                    async with client.stream("GET", f"{c2}/api/runs/{run_id}/events", headers=headers) as resp:
                        assert resp.status_code == 200
                        data_lines: list[str] = []
                        async for line in resp.aiter_lines():
                            if line == "":
                                if data_lines:
                                    frame = json.loads("\n".join(data_lines))
                                    data_lines.clear()
                                    sse_received.append(frame)
                                    cursor = str(frame["cursor"])
                                    if len(sse_received) >= expected_total:
                                        sse_done.set()
                                        return
                                    if len(sse_received) == 10 and not disconnected_once:
                                        disconnected_once = True
                                        break  # Force SSE disconnect & Last-Event-ID resume
                                continue
                            if line.startswith("data:"):
                                data_lines.append(line[5:].strip())

            sse_task = asyncio.create_task(_sse_consumer())
            await asyncio.sleep(0.15)

            # Writer 1 (Runner ingest) pauses BEFORE commit on first batch while Writer 2 (Hub emit) races concurrently
            w1_entered_pre_commit = asyncio.Event()
            w1_release_commit = asyncio.Event()

            async def _slow_first_commit(inserted: list[RunEvent]) -> None:
                if not w1_entered_pre_commit.is_set() and inserted:
                    w1_entered_pre_commit.set()
                    await asyncio.wait_for(w1_release_commit.wait(), timeout=5.0)

            repo_slow = EventRepository(ctx1.db, before_commit_hook=_slow_first_commit)
            repo_fast = EventRepository(ctx1.db)

            async def _writer_runner() -> None:
                dsp_id = f"dsp_conc_{uuid.uuid4().hex[:8]}"
                async with ctx1.db.session() as s:
                    s.add(
                        Dispatch(
                            id=dsp_id,
                            run_id=run_id,
                            node_run_id="n_conc",
                            runner_id="r_conc",
                            harness="mock",
                            fencing_token=1,
                            state="running",
                            ack_seq=0,
                            max_seq=0,
                            created_at=utcnow(),
                        )
                    )
                    await s.commit()
                for batch_idx in range(4):
                    batch = [
                        {
                            "seq": batch_idx * 3 + offset + 1,
                            "event_type": "node.output",
                            "payload": {"writer": "runner", "idx": batch_idx * 3 + offset + 1},
                        }
                        for offset in range(3)
                    ]
                    async with ctx1.db.session() as s:
                        evs, _ = await repo_slow.ingest_runner_events(
                            s,
                            dispatch_id=dsp_id,
                            run_id=run_id,
                            node_id="n_conc",
                            fencing_token=1,
                            events=batch,
                        )
                    for ev in evs:
                        await ctx1.event_bus.publish_run_event(run_id, int(ev.run_seq or 0), ev.event_type)

            w2_committed_before_w1_released = False

            async def _writer_hub() -> None:
                nonlocal w2_committed_before_w1_released
                await asyncio.wait_for(w1_entered_pre_commit.wait(), timeout=5.0)
                for i in range(12):
                    async with ctx1.db.session() as s:
                        ev = await repo_fast.emit_hub_event(
                            s,
                            run_id=run_id,
                            node_id="n_hub",
                            event_type="node.progress",
                            payload={"writer": "hub", "idx": i + 1},
                        )
                    if i == 0 and not w1_release_commit.is_set():
                        w2_committed_before_w1_released = True
                    await ctx1.event_bus.publish_run_event(run_id, int(ev.run_seq or 0), ev.event_type)

            t_w1 = asyncio.create_task(_writer_runner())
            t_w2 = asyncio.create_task(_writer_hub())

            # Hold Writer 1 right before commit for 0.25s while Writer 2 actively tries to commit concurrently
            await asyncio.wait_for(w1_entered_pre_commit.wait(), timeout=5.0)
            await asyncio.sleep(0.25)
            assert not w2_committed_before_w1_released, "Writer 2 MUST block on run_event_cursors lock until Writer 1 commits"
            w1_release_commit.set()

            await asyncio.gather(t_w1, t_w2)
            await asyncio.wait_for(sse_done.wait(), timeout=15.0)
            await sse_task

            assert dropped_count >= 1
            async with ctx2.db.session() as s:
                db_rows = list(
                    (
                        await s.scalars(
                            select(RunEvent)
                            .where(RunEvent.run_id == run_id, RunEvent.is_stale.is_(False))
                            .order_by(RunEvent.run_seq.asc())
                        )
                    ).all()
                )
            db_pairs = [(int(r.run_seq or 0), int(r.event_id), r.event_type) for r in db_rows]
            sse_pairs = [(int(f["run_seq"]), int(f["event_id"]), str(f["event_type"])) for f in sse_received]
            assert sse_pairs == db_pairs
            assert [p[0] for p in sse_pairs] == list(range(1, expected_total + 1))

            # ---- Part C: Backfill migration of existing run_seq=NULL rows + legacy event_id Last-Event-ID resume ----
            # repro_run_id from Part A had 2 events inserted with run_seq=NULL; run migration and verify backfill!
            await ctx1.db.init_schema()
            async with ctx1.db.session() as s:
                migrated = list(
                    (
                        await s.scalars(
                            select(RunEvent)
                            .where(RunEvent.run_id == repro_run_id, RunEvent.is_stale.is_(False))
                            .order_by(RunEvent.run_seq.asc())
                        )
                    ).all()
                )
            assert [int(m.run_seq or 0) for m in migrated] == [1, 2]
            assert [int(m.event_id) for m in migrated] == sorted([eid1, eid2])

            # Resume run_id using a LEGACY global event_id header (bare int & eid: prefix) -> exact tail without loss/dup
            pivot_row = db_rows[11]  # run_seq == 12
            expected_tail = [int(r.run_seq or 0) for r in db_rows[12:]]
            resumed_legacy_bare = await _collect_sse_until(
                client,
                f"{c2}/api/runs/{run_id}/events",
                last_event_id=str(int(pivot_row.event_id)),
                stop_after_count=len(expected_tail),
            )
            assert [int(f["run_seq"]) for f in resumed_legacy_bare] == expected_tail

            resumed_legacy_tagged = await _collect_sse_until(
                client,
                f"{c2}/api/runs/{run_id}/events",
                last_event_id=f"eid:{int(pivot_row.event_id)}",
                stop_after_count=len(expected_tail),
            )
            assert [int(f["run_seq"]) for f in resumed_legacy_tagged] == expected_tail
    finally:
        await _stop_hub_in_loop(srv1, srv1_task)
        await _stop_hub_in_loop(srv2, srv2_task)
        await _drop_isolated_mysql_db(admin_url, db_name)


# ---------------------------------------------------------------------------
# Scenario 8 (P0.3): Runner job.result.ack — Disconnect Before DB Commit & ACK Loss (incl. Rework)
# ---------------------------------------------------------------------------
async def test_drill_8_mysql8_redis7_runner_job_result_ack_and_rework_dedup(tmp_path) -> None:
    db_url, redis_url, db_name, admin_url = await _create_isolated_mysql_db()
    ws_root = str(tmp_path / "ws_drill8")
    hub_port = _free_port()

    app = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="hub-ack-1",
            workspace_root=ws_root,
            poll_interval_sec=0.15,
            lease_ttl_sec=10.0,
            lease_grace_sec=2.0,
        )
    )
    srv, srv_task = await _start_hub_in_loop(app, hub_port)

    r_cfg = RunnerSettings(
        runner_hub_url=f"ws://127.0.0.1:{hub_port}/ws/runners",
        runner_id="drill8-runner",
        runner_data_dir=str(tmp_path / "rdata8"),
        runner_harnesses="mock",
        runner_heartbeat_sec=0.5,
    )
    runner = RunnerClient(r_cfg, executor_fn=partial(execute_dispatch_node, settings=r_cfg))
    runner_task = asyncio.create_task(runner.start_forever())

    try:
        await runner.wait_connected()
        base = f"http://127.0.0.1:{hub_port}"
        async with httpx.AsyncClient(base_url=base, timeout=20.0) as client:
            await client.post(
                "/api/templates",
                json=WorkflowTemplateCreate(
                    name="single-ack-agent",
                    version=1,
                    nodes=[NodeSpec(key="draft", type="agent", name="Draft", harness="mock")],
                ).model_dump(mode="json"),
            )

            # ---- Part A: Disconnect BEFORE Hub persists job.result to MySQL ----
            dropped_before_db = False

            async def _drop_before_db(conn, _msg):
                nonlocal dropped_before_db
                if not dropped_before_db:
                    dropped_before_db = True
                    await conn.ws.close(code=1011)
                    return False  # Abort before DB write!
                return True

            app.state.ctx.runner_hub.on_before_job_result_db = _drop_before_db

            run_a = (
                await client.post(
                    "/api/runs",
                    json=RunCreateRequest(
                        template_name="single-ack-agent",
                        template_version=1,
                        objective="Drop WS right before Hub commits job.result",
                        draft_harness="mock",
                    ).model_dump(mode="json"),
                )
            ).json()["id"]

            deadline = time.time() + 15.0
            detail_a: dict[str, Any] = {}
            while time.time() < deadline:
                detail_a = (await client.get(f"/api/runs/{run_a}")).json()
                if detail_a["state"] == "succeeded":
                    break
                await asyncio.sleep(0.1)
            assert dropped_before_db is True
            assert detail_a["state"] == "succeeded"
            dsp_a = str(detail_a["nodes"][0]["active_dispatch_id"])
            assert runner.execution_counts[dsp_a] == 1, "Runner must resend result only, never re-execute"

            # Wait briefly for job.result.ack to be persisted in runner spool
            deadline = time.time() + 5.0
            while time.time() < deadline:
                meta_a = runner.spool.get_meta(dsp_a)
                if meta_a and meta_a.get("result_acked"):
                    break
                await asyncio.sleep(0.05)
            assert meta_a is not None and meta_a["result_acked"] is True

            # Verify exactly one node.succeeded event & durable Dispatch receipt in MySQL
            async with app.state.ctx.db.session() as s:
                dsp_row_a = await s.get(Dispatch, dsp_a)
                assert dsp_row_a is not None
                assert dsp_row_a.result_received_at is not None
                assert dsp_row_a.result_outcome == "succeeded"
                succ_evs = list(
                    (
                        await s.scalars(
                            select(RunEvent).where(
                                RunEvent.run_id == run_a,
                                RunEvent.event_type == "node.succeeded",
                            )
                        )
                    ).all()
                )
                assert len(succ_evs) == 1

            app.state.ctx.runner_hub.on_before_job_result_db = None

            # ---- Part B: Hub COMMITS review(block)->rework to MySQL, then job.result.ack is LOST + WS drops ----
            dropped_rework_ack = False
            saw_duplicate_rework_ack = False

            async def _drop_rework_ack_once(conn, ack_payload):
                nonlocal dropped_rework_ack, saw_duplicate_rework_ack
                if ack_payload.get("outcome") == "rework":
                    if not dropped_rework_ack and not ack_payload.get("duplicate"):
                        dropped_rework_ack = True
                        await conn.ws.close(code=1011)
                        return False  # Hub already committed rework, drop ACK + sever WS!
                    if ack_payload.get("duplicate"):
                        saw_duplicate_rework_ack = True
                return True

            app.state.ctx.runner_hub.on_before_job_result_ack = _drop_rework_ack_once

            run_b = (
                await client.post(
                    "/api/runs",
                    json=RunCreateRequest(
                        template_name="standard-delivery",
                        template_version=1,
                        objective="Hub commits review rework then ACK lost",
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

            deadline = time.time() + 25.0
            detail_b: dict[str, Any] = {}
            while time.time() < deadline:
                detail_b = (await client.get(f"/api/runs/{run_b}")).json()
                if detail_b["state"] == "waiting_human":
                    break
                await asyncio.sleep(0.1)

            assert dropped_rework_ack is True
            assert saw_duplicate_rework_ack is True, "Expected Runner reconnect to resend review result and receive duplicate ACK"
            assert detail_b["state"] == "waiting_human"
            assert detail_b["rework_round"] == 1, "Rework MUST be triggered at most once!"
            assert app.state.ctx.metrics.get_value("relaygate_reworks_total", trigger="review") == 1
            assert all(cnt == 1 for cnt in runner.execution_counts.values())

            async with app.state.ctx.db.session() as s:
                rework_evs = list(
                    (
                        await s.scalars(
                            select(RunEvent).where(
                                RunEvent.run_id == run_b,
                                RunEvent.event_type == "node.rework",
                            )
                        )
                    ).all()
                )
                assert len(rework_evs) == 1

                # Stale result with mismatched fencing_token MUST still be rejected as 'stale'
                draft_node = next(n for n in detail_b["nodes"] if n["node_key"] == "draft")
                stale_outcome = await engine.apply_node_completion(
                    s,
                    run_id=run_b,
                    node_run_id=draft_node["id"],
                    fencing_token=999,
                    dispatch_id=str(draft_node["active_dispatch_id"]),
                    status="succeeded",
                    output={"summary": "forged stale token"},
                    runner_id="drill8-runner",
                )
                assert stale_outcome == "stale"
    finally:
        await runner.close()
        runner_task.cancel()
        await _stop_hub_in_loop(srv, srv_task)
        await _drop_isolated_mysql_db(admin_url, db_name)


# ---------------------------------------------------------------------------
# Scenario 9 (P0): Parallel Review Concurrent Join, Mixed Rework, Legacy Reconcile & Isolation
# ---------------------------------------------------------------------------
class _DummyWs:
    """Minimal in-memory WebSocket stand-in capturing Hub JSON frames for direct handler drills."""

    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []
        self.closed = False

    async def send_json(self, payload: dict[str, Any]) -> None:
        self.sent.append(dict(payload))

    async def close(self, code: int = 1000) -> None:
        self.closed = True


async def _prepare_parallel_review_ready_for_reviews(
    db: Any,
    ws_root: str,
    *,
    objective: str = "Parallel review drill",
    runner_logic: str = "runner-logic",
    runner_security: str = "runner-security",
) -> tuple[str, dict[str, NodeRun], Dispatch, Dispatch]:
    """Create a parallel-review run, complete draft & verify via engine, and dispatch both reviews."""
    async with db.session() as session:
        run, nodes = await engine.create_run(
            session,
            RunCreateRequest(
                template_name="parallel-review",
                template_version=1,
                objective=objective,
                acceptance_criteria=["logic ok", "security ok"],
                draft_harness="mock",
                review_harness="mock",
            ),
            ws_root,
        )
        by_key = {n.node_key: n for n in nodes}

        d_draft = await engine.allocate_dispatch(session, run, by_key["draft"], "runner-draft", 30.0)
        assert d_draft is not None
        out_draft = await engine.apply_node_completion(
            session,
            run.id,
            by_key["draft"].id,
            d_draft.fencing_token,
            d_draft.id,
            "succeeded",
            output={"summary": "draft done"},
            runner_id="runner-draft",
        )
        assert out_draft == "succeeded"

        d_verify = await engine.allocate_dispatch(session, run, by_key["verify"], "runner-verify", 30.0)
        assert d_verify is not None
        out_verify = await engine.apply_node_completion(
            session,
            run.id,
            by_key["verify"].id,
            d_verify.fencing_token,
            d_verify.id,
            "succeeded",
            output={"summary": "verify done"},
            runner_id="runner-verify",
        )
        assert out_verify == "succeeded"

        dsp_logic = await engine.allocate_dispatch(session, run, by_key["review_logic"], runner_logic, 30.0)
        dsp_sec = await engine.allocate_dispatch(session, run, by_key["review_security"], runner_security, 30.0)
        assert dsp_logic is not None and dsp_sec is not None
        return run.id, by_key, dsp_logic, dsp_sec


def _make_dummy_runner_conn(runner_id: str) -> Any:
    from hub.runner_hub import ConnectedRunner

    return ConnectedRunner(
        runner_id=runner_id,
        connection_id=f"conn_{uuid.uuid4().hex[:8]}",
        ws=_DummyWs(),  # type: ignore[arg-type]
        host="127.0.0.1",
        harnesses=["mock"],
        sandbox_mode="local",
        max_concurrent=4,
        busy=1,
    )


async def test_drill_9_mysql8_redis7_parallel_review_join(tmp_path, monkeypatch) -> None:
    """P0: Concurrent dual-review pass join, mixed rework/block, legacy reconcile, and cross-run isolation."""
    db_url, redis_url, db_name, admin_url = await _create_isolated_mysql_db()
    ws_root = str(tmp_path / "ws_drill9")
    hub1_port = _free_port()
    hub2_port = _free_port()

    app1 = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="hub-p0-1",
            workspace_root=ws_root,
            poll_interval_sec=60.0,  # disable background polling so normal completion path is isolated
        )
    )
    app2 = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="hub-p0-2",
            workspace_root=ws_root,
            poll_interval_sec=60.0,
        )
    )
    srv1, srv1_task = await _start_hub_in_loop(app1, hub1_port)
    srv2, srv2_task = await _start_hub_in_loop(app2, hub2_port)

    try:
        ctx1 = app1.state.ctx
        ctx2 = app2.state.ctx

        # Assert real MySQL InnoDB REPEATABLE-READ isolation level
        async with ctx1.db.session() as s_iso:
            iso = await s_iso.scalar(text("SELECT @@transaction_isolation"))
            assert str(iso) == "REPEATABLE-READ", f"Expected REPEATABLE-READ, got {iso}"

        pass_verdict_logic = {
            "summary": "logic ok",
            "review_verdict": {"verdict": "pass", "summary": "logic passed", "findings": []},
        }
        pass_verdict_sec = {
            "summary": "security ok",
            "review_verdict": {"verdict": "pass", "summary": "security passed", "findings": []},
        }
        block_verdict = {
            "summary": "critical issue",
            "review_verdict": {
                "verdict": "block",
                "summary": "blocked by review",
                "findings": [
                    {"severity": "critical", "file": "deliverable.py", "line": 1, "message": "Bug found"}
                ],
            },
        }

        async with httpx.AsyncClient(timeout=20.0) as client:
            c1 = f"http://127.0.0.1:{hub1_port}"

            # ---- Part 1: Sequential baseline ----
            seq_run_id, _, seq_dsp_l, seq_dsp_s = await _prepare_parallel_review_ready_for_reviews(
                ctx1.db, ws_root, objective="P0 sequential baseline"
            )
            conn_l = _make_dummy_runner_conn("runner-logic")
            conn_s = _make_dummy_runner_conn("runner-security")
            await ctx1.runner_hub._handle_job_result(
                conn_l,
                {
                    "op": "job.result",
                    "dispatch_id": seq_dsp_l.id,
                    "fencing_token": seq_dsp_l.fencing_token,
                    "status": "succeeded",
                    "output": pass_verdict_logic,
                    "error": "",
                },
            )
            await ctx2.runner_hub._handle_job_result(
                conn_s,
                {
                    "op": "job.result",
                    "dispatch_id": seq_dsp_s.id,
                    "fencing_token": seq_dsp_s.fencing_token,
                    "status": "succeeded",
                    "output": pass_verdict_sec,
                    "error": "",
                },
            )
            async with ctx1.db.session() as s_chk:
                from hub.models import WorkflowRun

                seq_run = await s_chk.get(WorkflowRun, seq_run_id)
                seq_nodes = {
                    n.node_key: n
                    for n in (await s_chk.scalars(select(NodeRun).where(NodeRun.run_id == seq_run_id))).all()
                }
                assert seq_run is not None and seq_run.state == "waiting_human"
                assert seq_nodes["review_logic"].state == "succeeded"
                assert seq_nodes["review_security"].state == "succeeded"
                assert seq_nodes["signoff"].state == "waiting_human"
                assert seq_nodes["signoff"].fencing_token == 1

            # ---- Part 2: Deterministic concurrent dual-pass (2 separate Hubs + pre-lock Barrier) ----
            stress_runs = max(1, int(os.environ.get("RELAYGATE_P0_CONCURRENT_RUNS", "5")))
            orig_apply = engine.apply_node_completion
            orig_process = getattr(engine, "process_node_completion", None)

            direct_waiting_human = 0
            for idx in range(stress_runs):
                run_id, _, dsp_l, dsp_s = await _prepare_parallel_review_ready_for_reviews(
                    ctx1.db, ws_root, objective=f"P0 concurrent join #{idx}"
                )
                barrier = asyncio.Barrier(2)

                async def _gated_apply(*args, **kwargs):
                    await asyncio.wait_for(barrier.wait(), timeout=5.0)
                    return await orig_apply(*args, **kwargs)

                async def _gated_process(*args, **kwargs):
                    await asyncio.wait_for(barrier.wait(), timeout=5.0)
                    return await orig_process(*args, **kwargs)

                with monkeypatch.context() as mp:
                    if orig_process is not None:
                        mp.setattr(engine, "process_node_completion", _gated_process)
                    else:
                        mp.setattr(engine, "apply_node_completion", _gated_apply)

                    cl = _make_dummy_runner_conn("runner-logic")
                    cs = _make_dummy_runner_conn("runner-security")
                    # Hub 1 handles review_logic, Hub 2 handles review_security concurrently!
                    await asyncio.wait_for(
                        asyncio.gather(
                            ctx1.runner_hub._handle_job_result(
                                cl,
                                {
                                    "op": "job.result",
                                    "dispatch_id": dsp_l.id,
                                    "fencing_token": dsp_l.fencing_token,
                                    "status": "succeeded",
                                    "output": pass_verdict_logic,
                                    "error": "",
                                },
                            ),
                            ctx2.runner_hub._handle_job_result(
                                cs,
                                {
                                    "op": "job.result",
                                    "dispatch_id": dsp_s.id,
                                    "fencing_token": dsp_s.fencing_token,
                                    "status": "succeeded",
                                    "output": pass_verdict_sec,
                                    "error": "",
                                },
                            ),
                        ),
                        timeout=15.0,
                    )

                # Fresh 3rd session check BEFORE any schedule_once reconciliation!
                async with ctx1.db.session() as s_verify:
                    from hub.models import WorkflowRun

                    run_row = await s_verify.get(WorkflowRun, run_id)
                    node_map = {
                        n.node_key: n
                        for n in (await s_verify.scalars(select(NodeRun).where(NodeRun.run_id == run_id))).all()
                    }
                    dl_row = await s_verify.get(Dispatch, dsp_l.id)
                    ds_row = await s_verify.get(Dispatch, dsp_s.id)

                assert node_map["review_logic"].state == "succeeded"
                assert node_map["review_security"].state == "succeeded"
                assert dl_row is not None and dl_row.result_received_at is not None
                assert ds_row is not None and ds_row.result_received_at is not None
                assert run_row is not None and run_row.state == "waiting_human", (
                    f"Run #{idx} stuck after concurrent dual-pass: run.state={run_row.state if run_row else None}, "
                    f"signoff.state={node_map['signoff'].state}, "
                    f"logic={node_map['review_logic'].state}, security={node_map['review_security'].state}"
                )
                assert node_map["signoff"].state == "waiting_human"
                assert node_map["signoff"].fencing_token == 1
                direct_waiting_human += 1

                # Verify real HTTP approve transitions EVERY run to succeeded
                app_resp = await client.post(
                    f"{c1}/api/runs/{run_id}/nodes/signoff/approve",
                    headers={"Idempotency-Key": f"p0-app-{run_id}"},
                    json={"reason": f"approved #{idx}"},
                )
                assert app_resp.status_code == 200, app_resp.text
                assert app_resp.json()["state"] == "succeeded"

            assert direct_waiting_human == stress_runs
            print(
                f"[P0] concurrent dual-pass verified: {direct_waiting_human}/{stress_runs} "
                f"directly reached waiting_human (signoff fencing_token==1) and approved->succeeded"
            )

            # ---- Part 3: Mixed concurrent scenarios ----
            # 3a. Concurrent pass + block -> exactly 1 rework, reset set pending, old-round late result stale
            mix1_id, _, m1_l, m1_s = await _prepare_parallel_review_ready_for_reviews(
                ctx1.db, ws_root, objective="P0 mixed pass+block"
            )
            b_mix1 = asyncio.Barrier(2)

            async def _gate_m1(*args, **kwargs):
                await asyncio.wait_for(b_mix1.wait(), timeout=5.0)
                if orig_process is not None:
                    return await orig_process(*args, **kwargs)
                return await orig_apply(*args, **kwargs)

            with monkeypatch.context() as mp:
                mp.setattr(engine, "process_node_completion" if orig_process else "apply_node_completion", _gate_m1)
                await asyncio.wait_for(
                    asyncio.gather(
                        ctx1.runner_hub._handle_job_result(
                            _make_dummy_runner_conn("runner-logic"),
                            {
                                "op": "job.result",
                                "dispatch_id": m1_l.id,
                                "fencing_token": m1_l.fencing_token,
                                "status": "succeeded",
                                "output": pass_verdict_logic,
                                "error": "",
                            },
                        ),
                        ctx2.runner_hub._handle_job_result(
                            _make_dummy_runner_conn("runner-security"),
                            {
                                "op": "job.result",
                                "dispatch_id": m1_s.id,
                                "fencing_token": m1_s.fencing_token,
                                "status": "succeeded",
                                "output": block_verdict,
                                "error": "",
                            },
                        ),
                    ),
                    timeout=15.0,
                )

            async with ctx1.db.session() as s_chk:
                from hub.models import WorkflowRun

                r_m1 = await s_chk.get(WorkflowRun, mix1_id)
                n_m1 = {
                    n.node_key: n
                    for n in (await s_chk.scalars(select(NodeRun).where(NodeRun.run_id == mix1_id))).all()
                }
                assert r_m1 is not None and r_m1.rework_round == 1 and r_m1.state == "running"
                for k in ("draft", "verify", "review_logic", "review_security", "signoff"):
                    assert n_m1[k].state == "pending", f"Expected {k} reset to pending, got {n_m1[k].state}"
                # Duplicate resubmit of accepted block result -> idempotent duplicate, rework_round stays 1
                dup_conn = _make_dummy_runner_conn("runner-security")
                await ctx2.runner_hub._handle_job_result(
                    dup_conn,
                    {
                        "op": "job.result",
                        "dispatch_id": m1_s.id,
                        "fencing_token": m1_s.fencing_token,
                        "status": "succeeded",
                        "output": block_verdict,
                        "error": "",
                    },
                )
                assert any(m.get("op") == "job.result.ack" and m.get("duplicate") is True for m in dup_conn.ws.sent)
                # Delayed old-round result with stale token must be rejected as stale
                stale_res = await engine.apply_node_completion(
                    s_chk,
                    mix1_id,
                    n_m1["review_logic"].id,
                    m1_l.fencing_token,
                    m1_l.id,
                    "succeeded",
                    output=pass_verdict_logic,
                    runner_id="runner-logic",
                )
                assert stale_res in {"stale", "duplicate"}
            async with ctx1.db.session() as s_chk2:
                r_m1_after = await s_chk2.get(WorkflowRun, mix1_id)
                assert r_m1_after is not None and r_m1_after.rework_round == 1

            # 3b. Concurrent block + block -> at most 1 rework per round; hitting cap enters terminal blocked
            mix2_id, _, m2_l, m2_s = await _prepare_parallel_review_ready_for_reviews(
                ctx1.db, ws_root, objective="P0 mixed block+block"
            )
            b_mix2 = asyncio.Barrier(2)

            async def _gate_m2(*args, **kwargs):
                await asyncio.wait_for(b_mix2.wait(), timeout=5.0)
                if orig_process is not None:
                    return await orig_process(*args, **kwargs)
                return await orig_apply(*args, **kwargs)

            with monkeypatch.context() as mp:
                mp.setattr(engine, "process_node_completion" if orig_process else "apply_node_completion", _gate_m2)
                await asyncio.wait_for(
                    asyncio.gather(
                        ctx1.runner_hub._handle_job_result(
                            _make_dummy_runner_conn("runner-logic"),
                            {
                                "op": "job.result",
                                "dispatch_id": m2_l.id,
                                "fencing_token": m2_l.fencing_token,
                                "status": "succeeded",
                                "output": block_verdict,
                                "error": "",
                            },
                        ),
                        ctx2.runner_hub._handle_job_result(
                            _make_dummy_runner_conn("runner-security"),
                            {
                                "op": "job.result",
                                "dispatch_id": m2_s.id,
                                "fencing_token": m2_s.fencing_token,
                                "status": "succeeded",
                                "output": block_verdict,
                                "error": "",
                            },
                        ),
                    ),
                    timeout=15.0,
                )
            async with ctx1.db.session() as s_chk:
                from hub.models import WorkflowRun

                r_m2 = await s_chk.get(WorkflowRun, mix2_id)
                assert r_m2 is not None and r_m2.rework_round == 1 and r_m2.state == "running"

            # Advance mix2 to rework cap (rework_round == max_rework_rounds == 3) and test concurrent block + pass -> blocked
            async with ctx1.db.session() as s_cap:
                from hub.models import WorkflowRun

                r_cap = await s_cap.get(WorkflowRun, mix2_id)
                assert r_cap is not None
                r_cap.rework_round = r_cap.max_rework_rounds
                nodes_cap = {
                    n.node_key: n
                    for n in (await s_cap.scalars(select(NodeRun).where(NodeRun.run_id == mix2_id))).all()
                }
                nodes_cap["draft"].state = "succeeded"
                nodes_cap["verify"].state = "succeeded"
                await s_cap.commit()
                dcap_l = await engine.allocate_dispatch(s_cap, r_cap, nodes_cap["review_logic"], "runner-logic", 30.0)
                dcap_s = await engine.allocate_dispatch(s_cap, r_cap, nodes_cap["review_security"], "runner-security", 30.0)
                assert dcap_l is not None and dcap_s is not None

            b_cap = asyncio.Barrier(2)

            async def _gate_cap(*args, **kwargs):
                await asyncio.wait_for(b_cap.wait(), timeout=5.0)
                if orig_process is not None:
                    return await orig_process(*args, **kwargs)
                return await orig_apply(*args, **kwargs)

            with monkeypatch.context() as mp:
                mp.setattr(engine, "process_node_completion" if orig_process else "apply_node_completion", _gate_cap)
                await asyncio.wait_for(
                    asyncio.gather(
                        ctx1.runner_hub._handle_job_result(
                            _make_dummy_runner_conn("runner-logic"),
                            {
                                "op": "job.result",
                                "dispatch_id": dcap_l.id,
                                "fencing_token": dcap_l.fencing_token,
                                "status": "succeeded",
                                "output": block_verdict,
                                "error": "",
                            },
                        ),
                        ctx2.runner_hub._handle_job_result(
                            _make_dummy_runner_conn("runner-security"),
                            {
                                "op": "job.result",
                                "dispatch_id": dcap_s.id,
                                "fencing_token": dcap_s.fencing_token,
                                "status": "succeeded",
                                "output": pass_verdict_sec,
                                "error": "",
                            },
                        ),
                    ),
                    timeout=15.0,
                )
            async with ctx1.db.session() as s_cap_chk:
                from hub.models import WorkflowRun

                r_cap_final = await s_cap_chk.get(WorkflowRun, mix2_id)
                n_cap_final = {
                    n.node_key: n
                    for n in (await s_cap_chk.scalars(select(NodeRun).where(NodeRun.run_id == mix2_id))).all()
                }
                assert r_cap_final is not None and r_cap_final.state == "blocked"
                assert r_cap_final.rework_round == r_cap_final.max_rework_rounds
                assert n_cap_final["signoff"].state == "pending"

            # 3c. Parallel terminal DAG WITHOUT approval node -> concurrent dual pass reaches succeeded directly
            tpl_no_app = await client.post(
                f"{c1}/api/templates",
                json=WorkflowTemplateCreate(
                    name="parallel-no-approval",
                    version=1,
                    nodes=[
                        NodeSpec(key="draft", type="agent", name="Draft", harness="mock"),
                        NodeSpec(key="rev_a", type="review", name="RevA", depends_on=["draft"], harness="mock"),
                        NodeSpec(key="rev_b", type="review", name="RevB", depends_on=["draft"], harness="mock"),
                    ],
                ).model_dump(mode="json"),
            )
            assert tpl_no_app.status_code == 201
            async with ctx1.db.session() as s_na:
                run_na, nodes_na = await engine.create_run(
                    s_na,
                    RunCreateRequest(
                        template_name="parallel-no-approval",
                        template_version=1,
                        objective="Parallel terminal no approval",
                    ),
                    ws_root,
                )
                nmap_na = {n.node_key: n for n in nodes_na}
                dd_na = await engine.allocate_dispatch(s_na, run_na, nmap_na["draft"], "r-d", 30.0)
                assert dd_na is not None
                await engine.apply_node_completion(
                    s_na, run_na.id, nmap_na["draft"].id, dd_na.fencing_token, dd_na.id, "succeeded", {"summary": "ok"}
                )
                da_na = await engine.allocate_dispatch(s_na, run_na, nmap_na["rev_a"], "r-a", 30.0)
                db_na = await engine.allocate_dispatch(s_na, run_na, nmap_na["rev_b"], "r-b", 30.0)
                assert da_na is not None and db_na is not None

            b_na = asyncio.Barrier(2)

            async def _gate_na(*args, **kwargs):
                await asyncio.wait_for(b_na.wait(), timeout=5.0)
                if orig_process is not None:
                    return await orig_process(*args, **kwargs)
                return await orig_apply(*args, **kwargs)

            with monkeypatch.context() as mp:
                mp.setattr(engine, "process_node_completion" if orig_process else "apply_node_completion", _gate_na)
                await asyncio.wait_for(
                    asyncio.gather(
                        ctx1.runner_hub._handle_job_result(
                            _make_dummy_runner_conn("r-a"),
                            {
                                "op": "job.result",
                                "dispatch_id": da_na.id,
                                "fencing_token": da_na.fencing_token,
                                "status": "succeeded",
                                "output": pass_verdict_logic,
                                "error": "",
                            },
                        ),
                        ctx2.runner_hub._handle_job_result(
                            _make_dummy_runner_conn("r-b"),
                            {
                                "op": "job.result",
                                "dispatch_id": db_na.id,
                                "fencing_token": db_na.fencing_token,
                                "status": "succeeded",
                                "output": pass_verdict_sec,
                                "error": "",
                            },
                        ),
                    ),
                    timeout=15.0,
                )
            async with ctx1.db.session() as s_na_chk:
                from hub.models import WorkflowRun

                r_na_final = await s_na_chk.get(WorkflowRun, run_na.id)
                assert r_na_final is not None and r_na_final.state == "succeeded"
                assert r_na_final.completed_at is not None

            # ---- Part 4: Legacy stuck Run reconciliation with 0 online Runners ----
            stuck_id, _, _, _ = await _prepare_parallel_review_ready_for_reviews(
                ctx1.db, ws_root, objective="P0 legacy stuck run"
            )
            async with ctx1.db.session() as s_stuck:
                from hub.models import WorkflowRun

                r_stuck = await s_stuck.get(WorkflowRun, stuck_id)
                assert r_stuck is not None
                r_stuck.state = "running"
                stuck_nodes = {
                    n.node_key: n
                    for n in (await s_stuck.scalars(select(NodeRun).where(NodeRun.run_id == stuck_id))).all()
                }
                stuck_nodes["review_logic"].state = "succeeded"
                stuck_nodes["review_security"].state = "succeeded"
                stuck_nodes["signoff"].state = "pending"
                stuck_nodes["signoff"].fencing_token = 0
                await s_stuck.commit()

            assert len(ctx1.runner_hub._runners) == 0
            await ctx1.runner_hub.schedule_once()
            async with ctx1.db.session() as s_rec1:
                from hub.models import WorkflowRun

                r_rec1 = await s_rec1.get(WorkflowRun, stuck_id)
                sign_rec1 = await s_rec1.scalar(
                    select(NodeRun).where(NodeRun.run_id == stuck_id, NodeRun.node_key == "signoff")
                )
                assert r_rec1 is not None and r_rec1.state == "waiting_human"
                assert sign_rec1 is not None and sign_rec1.state == "waiting_human"
                assert sign_rec1.fencing_token == 1
                ev_cnt_1 = len(
                    (await s_rec1.scalars(select(RunEvent).where(RunEvent.run_id == stuck_id))).all()
                )

            # Second maintenance run must be an idempotent no-op
            await ctx1.runner_hub.schedule_once()
            async with ctx1.db.session() as s_rec2:
                from hub.models import WorkflowRun

                r_rec2 = await s_rec2.get(WorkflowRun, stuck_id)
                sign_rec2 = await s_rec2.scalar(
                    select(NodeRun).where(NodeRun.run_id == stuck_id, NodeRun.node_key == "signoff")
                )
                ev_cnt_2 = len(
                    (await s_rec2.scalars(select(RunEvent).where(RunEvent.run_id == stuck_id))).all()
                )
                assert r_rec2 is not None and r_rec2.state == "waiting_human"
                assert sign_rec2 is not None and sign_rec2.state == "waiting_human"
                assert sign_rec2.fencing_token == 1
                assert ev_cnt_2 == ev_cnt_1

            # ---- Part 5: Cross-Run Isolation (Run A locked does NOT block Run B) ----
            run_a_id, _, _, _ = await _prepare_parallel_review_ready_for_reviews(
                ctx1.db, ws_root, objective="P0 isolation Run A"
            )
            run_b_id, _, dsp_b_l, dsp_b_s = await _prepare_parallel_review_ready_for_reviews(
                ctx1.db, ws_root, objective="P0 isolation Run B"
            )
            lock_a_acquired = asyncio.Event()
            release_lock_a = asyncio.Event()

            async def _hold_run_a_lock() -> None:
                from hub.models import WorkflowRun

                async with ctx1.db.session() as s_hold:
                    row_a = await s_hold.scalar(
                        select(WorkflowRun).where(WorkflowRun.id == run_a_id).with_for_update()
                    )
                    assert row_a is not None
                    lock_a_acquired.set()
                    await asyncio.wait_for(release_lock_a.wait(), timeout=10.0)
                    await s_hold.rollback()

            holder_task = asyncio.create_task(_hold_run_a_lock())
            try:
                await asyncio.wait_for(lock_a_acquired.wait(), timeout=5.0)
                # While Run A is X-locked, Run B must complete concurrent dual-pass unimpeded!
                await asyncio.wait_for(
                    asyncio.gather(
                        ctx1.runner_hub._handle_job_result(
                            _make_dummy_runner_conn("runner-logic"),
                            {
                                "op": "job.result",
                                "dispatch_id": dsp_b_l.id,
                                "fencing_token": dsp_b_l.fencing_token,
                                "status": "succeeded",
                                "output": pass_verdict_logic,
                                "error": "",
                            },
                        ),
                        ctx2.runner_hub._handle_job_result(
                            _make_dummy_runner_conn("runner-security"),
                            {
                                "op": "job.result",
                                "dispatch_id": dsp_b_s.id,
                                "fencing_token": dsp_b_s.fencing_token,
                                "status": "succeeded",
                                "output": pass_verdict_sec,
                                "error": "",
                            },
                        ),
                    ),
                    timeout=10.0,
                )
                async with ctx2.db.session() as s_b_chk:
                    from hub.models import WorkflowRun

                    rb = await s_b_chk.get(WorkflowRun, run_b_id)
                    assert rb is not None and rb.state == "waiting_human"
            finally:
                release_lock_a.set()
                await holder_task
    finally:
        await _stop_hub_in_loop(srv1, srv1_task)
        await _stop_hub_in_loop(srv2, srv2_task)
        await _drop_isolated_mysql_db(admin_url, db_name)


# ---------------------------------------------------------------------------
# Scenario 10 (P1-A): Same-Dispatch Concurrent Replay, Out-of-Order Gaps, 1500-Frame Stress & Rollback
# ---------------------------------------------------------------------------
async def test_drill_10_mysql8_redis7_same_dispatch_replay(tmp_path) -> None:
    """P1-A: Verify zero run_seq skips, monotonic ACK, payload preservation, and SSE parity under concurrent replays."""
    import random

    from hub.models import RunEventCursor

    db_url, redis_url, db_name, admin_url = await _create_isolated_mysql_db()
    ws_root = str(tmp_path / "ws_drill10")
    hub1_port = _free_port()
    hub2_port = _free_port()

    app1 = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="hub-p1a-1",
            workspace_root=ws_root,
            poll_interval_sec=60.0,
            sse_reconcile_interval_sec=0.15,
        )
    )
    app2 = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="hub-p1a-2",
            workspace_root=ws_root,
            poll_interval_sec=60.0,
            sse_reconcile_interval_sec=0.15,
        )
    )
    srv1, srv1_task = await _start_hub_in_loop(app1, hub1_port)
    srv2, srv2_task = await _start_hub_in_loop(app2, hub2_port)

    try:
        ctx1 = app1.state.ctx
        ctx2 = app2.state.ctx
        repo1 = EventRepository(ctx1.db)

        # Assert real MySQL 8.4 REPEATABLE-READ isolation
        async with ctx1.db.session() as s_iso:
            iso = await s_iso.scalar(text("SELECT @@transaction_isolation"))
            assert str(iso) == "REPEATABLE-READ", f"Expected REPEATABLE-READ, got {iso}"

        # ---- Part 1: Deterministic minimal stale-snapshot replay repro ----
        async with ctx1.db.session() as s_setup:
            run1, nodes1 = await engine.create_run(
                s_setup,
                RunCreateRequest(objective="P1-A minimal stale-snapshot replay"),
                ws_root,
            )
            draft1 = next(n for n in nodes1 if n.node_key == "draft")
            dsp1 = await engine.allocate_dispatch(s_setup, run1, draft1, "runner-p1a", 30.0)
            assert dsp1 is not None

        async with ctx1.db.session() as sess_a, ctx1.db.session() as sess_b:
            # A establishes an old MVCC snapshot AND caches ORM Dispatch/NodeRun in its identity map
            cached_dsp_a = await sess_a.get(Dispatch, dsp1.id)
            cached_nr_a = await sess_a.get(NodeRun, draft1.id)
            assert cached_dsp_a is not None and cached_dsp_a.ack_seq == 0
            assert cached_nr_a is not None

            # B commits seq=1 -> ACK=1, run_seq=1
            ins_b1, ack_b1 = await repo1.ingest_runner_events(
                sess_b,
                dispatch_id=dsp1.id,
                run_id=run1.id,
                node_id=draft1.id,
                fencing_token=dsp1.fencing_token,
                events=[{"seq": 1, "event_type": "node.output", "payload": {"v": "orig-1"}}],
            )
            assert len(ins_b1) == 1
            assert int(ins_b1[0].run_seq or 0) == 1
            assert ack_b1 == 1

            # A replays seq=1 in its EXISTING transaction holding the stale snapshot & ORM cache
            ins_a1, ack_a1 = await repo1.ingest_runner_events(
                sess_a,
                dispatch_id=dsp1.id,
                run_id=run1.id,
                node_id=draft1.id,
                fencing_token=dsp1.fencing_token,
                events=[{"seq": 1, "event_type": "node.output", "payload": {"v": "MUTATED-DUP"}}],
            )
            async with ctx1.db.session() as sess_mid:
                cur_mid = await sess_mid.get(RunEventCursor, run1.id)
                mid_last_seq = int(cur_mid.last_seq) if cur_mid is not None else -1

            # B commits seq=2 -> ACK=2, run_seq=2
            ins_b2, ack_b2 = await repo1.ingest_runner_events(
                sess_b,
                dispatch_id=dsp1.id,
                run_id=run1.id,
                node_id=draft1.id,
                fencing_token=dsp1.fencing_token,
                events=[{"seq": 2, "event_type": "node.output", "payload": {"v": "orig-2"}}],
            )

        # Session C verifies visible run_seq=[1, 2], original payload intact, cursor & dispatch aligned
        async with ctx2.db.session() as sess_c:
            vis_rows = list(
                (
                    await sess_c.scalars(
                        select(RunEvent)
                        .where(RunEvent.run_id == run1.id, RunEvent.is_stale.is_(False))
                        .order_by(RunEvent.run_seq.asc())
                    )
                ).all()
            )
            vis_seqs = [int(r.run_seq or 0) for r in vis_rows]
            cur_c = await sess_c.get(RunEventCursor, run1.id)
            dsp_c = await sess_c.get(Dispatch, dsp1.id)

            assert ins_a1 == [], f"Replay must not return newly inserted rows, got {len(ins_a1)}"
            assert (
                ack_a1 == 1
                and mid_last_seq == 1
                and ack_b2 == 2
                and vis_seqs == [1, 2]
                and cur_c is not None
                and int(cur_c.last_seq) == 2
            ), (
                f"P1-A defect observed: ack_seq sequence=({ack_b1}->{ack_a1}->{ack_b2}), "
                f"mid_last_seq={mid_last_seq}, visible_run_seqs={vis_seqs}, "
                f"final_last_seq={cur_c.last_seq if cur_c else None}"
            )
            assert len(ins_b2) == 1 and int(ins_b2[0].run_seq or 0) == 2
            assert vis_rows[0].payload_json == {"v": "orig-1"}, "Duplicate replay overwrote original payload!"
            assert dsp_c is not None and int(dsp_c.ack_seq) == 2 and int(dsp_c.max_seq) == 2

        # ---- Part 2: Hub _handle_event_batch replay, intra-batch dup, overlap, cross-dispatch same seq ----
        async with ctx1.db.session() as s2:
            run2, nodes2 = await engine.create_run(
                s2,
                RunCreateRequest(
                    template_name="parallel-review",
                    template_version=1,
                    objective="P1-A hub handler & cross-dispatch",
                ),
                ws_root,
            )
            by_k2 = {n.node_key: n for n in nodes2}
            dd2 = await engine.allocate_dispatch(s2, run2, by_k2["draft"], "r-h", 30.0)
            assert dd2 is not None
            await engine.apply_node_completion(
                s2, run2.id, by_k2["draft"].id, dd2.fencing_token, dd2.id, "succeeded", {"summary": "ok"}
            )
            dv2 = await engine.allocate_dispatch(s2, run2, by_k2["verify"], "r-h", 30.0)
            assert dv2 is not None
            await engine.apply_node_completion(
                s2, run2.id, by_k2["verify"].id, dv2.fencing_token, dv2.id, "succeeded", {"summary": "ok"}
            )
            dsp2_a = await engine.allocate_dispatch(s2, run2, by_k2["review_logic"], "r-rev-a", 30.0)
            dsp2_b = await engine.allocate_dispatch(s2, run2, by_k2["review_security"], "r-rev-b", 30.0)
            assert dsp2_a is not None and dsp2_b is not None

        broadcast_log: list[tuple[str, int, str]] = []
        orig_pub = ctx1.event_bus.publish_run_event

        async def _spy_publish(rid: str, rseq: int, etype: str) -> None:
            if rid == run2.id:
                broadcast_log.append((rid, int(rseq), etype))
            await orig_pub(rid, rseq, etype)

        ctx1.event_bus.publish_run_event = _spy_publish  # type: ignore[method-assign]
        try:
            conn_a = _make_dummy_runner_conn("r-rev-a")
            conn_b = _make_dummy_runner_conn("r-rev-b")

            # Intra-batch duplicate [1, 1, 2] -> only 2 unique inserted & 2 broadcasts
            await ctx1.runner_hub._handle_event_batch(
                conn_a,
                {
                    "op": "event.batch",
                    "dispatch_id": dsp2_a.id,
                    "fencing_token": dsp2_a.fencing_token,
                    "events": [
                        {"seq": 1, "event_type": "node.output", "payload": {"k": "a1"}},
                        {"seq": 1, "event_type": "node.output", "payload": {"k": "a1-dup-ignored"}},
                        {"seq": 2, "event_type": "node.output", "payload": {"k": "a2"}},
                    ],
                },
            )
            assert len(broadcast_log) == 2
            assert conn_a.ws.sent[-1] == {"op": "event.ack", "dispatch_id": dsp2_a.id, "ack_seq": 2}

            # Exact duplicate batch replay -> 0 new broadcasts, ACK remains 2
            await ctx1.runner_hub._handle_event_batch(
                conn_a,
                {
                    "op": "event.batch",
                    "dispatch_id": dsp2_a.id,
                    "fencing_token": dsp2_a.fencing_token,
                    "events": [
                        {"seq": 1, "event_type": "node.output", "payload": {"k": "a1-bad"}},
                        {"seq": 2, "event_type": "node.output", "payload": {"k": "a2-bad"}},
                    ],
                },
            )
            assert len(broadcast_log) == 2
            assert conn_a.ws.sent[-1] == {"op": "event.ack", "dispatch_id": dsp2_a.id, "ack_seq": 2}

            # Partial overlap [2, 3] -> only seq=3 newly inserted & broadcast (total 3)
            await ctx1.runner_hub._handle_event_batch(
                conn_a,
                {
                    "op": "event.batch",
                    "dispatch_id": dsp2_a.id,
                    "fencing_token": dsp2_a.fencing_token,
                    "events": [
                        {"seq": 2, "event_type": "node.output", "payload": {"k": "a2-bad"}},
                        {"seq": 3, "event_type": "node.output", "payload": {"k": "a3"}},
                    ],
                },
            )
            assert len(broadcast_log) == 3
            assert conn_a.ws.sent[-1] == {"op": "event.ack", "dispatch_id": dsp2_a.id, "ack_seq": 3}

            # Different dispatch in same run using same seq=1 -> newly inserted & broadcast (total 4)
            await ctx1.runner_hub._handle_event_batch(
                conn_b,
                {
                    "op": "event.batch",
                    "dispatch_id": dsp2_b.id,
                    "fencing_token": dsp2_b.fencing_token,
                    "events": [{"seq": 1, "event_type": "node.output", "payload": {"k": "b1"}}],
                },
            )
            assert len(broadcast_log) == 4
            assert conn_b.ws.sent[-1] == {"op": "event.ack", "dispatch_id": dsp2_b.id, "ack_seq": 1}
        finally:
            ctx1.event_bus.publish_run_event = orig_pub  # type: ignore[method-assign]

        async with ctx2.db.session() as s2_chk:
            r2_evs = list(
                (
                    await s2_chk.scalars(
                        select(RunEvent)
                        .where(RunEvent.run_id == run2.id, RunEvent.is_stale.is_(False))
                        .order_by(RunEvent.run_seq.asc())
                    )
                ).all()
            )
            # Direct Engine completions now occupy the first two cursor positions.
            assert [int(e.run_seq or 0) for e in r2_evs] == [1, 2, 3, 4, 5, 6]
            assert [(e.event_type, e.payload_json["dispatch_id"]) for e in r2_evs[:2]] == [
                ("node.succeeded", dd2.id), ("node.succeeded", dv2.id),
            ]
            assert [e.dispatch_id for e in r2_evs[2:]] == [dsp2_a.id] * 3 + [dsp2_b.id]
            a_evs = [e for e in r2_evs if e.dispatch_id == dsp2_a.id]
            assert [(e.seq, e.payload_json) for e in a_evs] == [
                (1, {"k": "a1"}),
                (2, {"k": "a2"}),
                (3, {"k": "a3"}),
            ]

        # ---- Part 3: Out-of-order gap fill [1,3] -> [3] -> [2] ----
        async with ctx1.db.session() as s3:
            run3, nodes3 = await engine.create_run(
                s3, RunCreateRequest(objective="P1-A out-of-order gap fill"), ws_root
            )
            draft3 = next(n for n in nodes3 if n.node_key == "draft")
            dsp3 = await engine.allocate_dispatch(s3, run3, draft3, "r-ooo", 30.0)
            assert dsp3 is not None

        async with ctx1.db.session() as s_ooo:
            ins_13, ack_13 = await repo1.ingest_runner_events(
                s_ooo,
                dispatch_id=dsp3.id,
                run_id=run3.id,
                node_id=draft3.id,
                fencing_token=dsp3.fencing_token,
                events=[
                    {"seq": 1, "event_type": "node.output", "payload": {"s": 1}},
                    {"seq": 3, "event_type": "node.output", "payload": {"s": 3}},
                ],
            )
            d_13 = await s_ooo.get(Dispatch, dsp3.id)
            assert [int(e.run_seq or 0) for e in ins_13] == [1, 2]
            assert ack_13 == 1
            assert d_13 is not None and d_13.ack_seq == 1 and d_13.max_seq == 3

            ins_3dup, ack_3dup = await repo1.ingest_runner_events(
                s_ooo,
                dispatch_id=dsp3.id,
                run_id=run3.id,
                node_id=draft3.id,
                fencing_token=dsp3.fencing_token,
                events=[{"seq": 3, "event_type": "node.output", "payload": {"s": "dup3"}}],
            )
            d_3dup = await s_ooo.get(Dispatch, dsp3.id)
            assert ins_3dup == []
            assert ack_3dup == 1
            assert d_3dup is not None and d_3dup.ack_seq == 1 and d_3dup.max_seq == 3

            ins_2, ack_2 = await repo1.ingest_runner_events(
                s_ooo,
                dispatch_id=dsp3.id,
                run_id=run3.id,
                node_id=draft3.id,
                fencing_token=dsp3.fencing_token,
                events=[{"seq": 2, "event_type": "node.output", "payload": {"s": 2}}],
            )
            d_2 = await s_ooo.get(Dispatch, dsp3.id)
            assert [int(e.run_seq or 0) for e in ins_2] == [3]
            assert ack_2 == 3
            assert d_2 is not None and d_2.ack_seq == 3 and d_2.max_seq == 3

        # ---- Part 4: Exception before cursor commit -> rollback leaves ZERO run_seq holes ----
        async with ctx1.db.session() as s4:
            run4, nodes4 = await engine.create_run(
                s4, RunCreateRequest(objective="P1-A pre-commit rollback"), ws_root
            )
            draft4 = next(n for n in nodes4 if n.node_key == "draft")
            dsp4 = await engine.allocate_dispatch(s4, run4, draft4, "r-rb", 30.0)
            assert dsp4 is not None

        fail_once = {"armed": True, "hits": 0}

        def _fail_before_commit(_inserted: list[RunEvent]) -> None:
            if fail_once["armed"]:
                fail_once["armed"] = False
                fail_once["hits"] += 1
                raise RuntimeError("injected crash before cursor commit")

        repo_crash = EventRepository(ctx1.db, before_commit_hook=_fail_before_commit)
        async with ctx1.db.session() as s_rb:
            with pytest.raises(RuntimeError, match="injected crash before cursor commit"):
                await repo_crash.ingest_runner_events(
                    s_rb,
                    dispatch_id=dsp4.id,
                    run_id=run4.id,
                    node_id=draft4.id,
                    fencing_token=dsp4.fencing_token,
                    events=[
                        {"seq": 1, "event_type": "node.output", "payload": {"rb": 1}},
                        {"seq": 2, "event_type": "node.output", "payload": {"rb": 2}},
                    ],
                )
        assert fail_once["hits"] == 1

        # Verify clean rollback: 0 events, cursor last_seq == 0, dispatch ack_seq == 0
        async with ctx2.db.session() as s_rb_chk:
            cur4 = await s_rb_chk.get(RunEventCursor, run4.id)
            d4 = await s_rb_chk.get(Dispatch, dsp4.id)
            evs4_pre = list((await s_rb_chk.scalars(select(RunEvent).where(RunEvent.run_id == run4.id))).all())
            assert cur4 is not None and int(cur4.last_seq) == 0
            assert d4 is not None and int(d4.ack_seq) == 0 and int(d4.max_seq) == 0
            assert evs4_pre == []

        # Replay after rollback -> contiguous run_seq=[1, 2], zero holes!
        async with ctx1.db.session() as s_rb_retry:
            ins_retry, ack_retry = await repo_crash.ingest_runner_events(
                s_rb_retry,
                dispatch_id=dsp4.id,
                run_id=run4.id,
                node_id=draft4.id,
                fencing_token=dsp4.fencing_token,
                events=[
                    {"seq": 1, "event_type": "node.output", "payload": {"rb": 1}},
                    {"seq": 2, "event_type": "node.output", "payload": {"rb": 2}},
                ],
            )
            assert [int(e.run_seq or 0) for e in ins_retry] == [1, 2]
            assert ack_retry == 2

        # ---- Part 5: 1,000 unique + 500 duplicate deliveries across 3 concurrent writers + stale frames + Hub-2 SSE ----
        c1 = f"http://127.0.0.1:{hub1_port}"
        c2 = f"http://127.0.0.1:{hub2_port}"
        async with httpx.AsyncClient(timeout=30.0) as client:
            run5_resp = await client.post(
                f"{c1}/api/runs",
                json=RunCreateRequest(objective="P1-A 1500 concurrent deliveries + SSE").model_dump(mode="json"),
            )
            assert run5_resp.status_code == 201
            run5_id = run5_resp.json()["id"]

        async with ctx1.db.session() as s5:
            from hub.models import WorkflowRun

            run5 = await s5.get(WorkflowRun, run5_id)
            assert run5 is not None
            nodes5 = list((await s5.scalars(select(NodeRun).where(NodeRun.run_id == run5_id))).all())
            draft5 = next(n for n in nodes5 if n.node_key == "draft")
            dsp5 = await engine.allocate_dispatch(s5, run5, draft5, "r-stress", 60.0)
            assert dsp5 is not None
            # Create an extra stale dispatch on the same run for explicit stale frame injection
            stale_dsp5_id = f"dsp_stale_{uuid.uuid4().hex[:8]}"
            s5.add(
                Dispatch(
                    id=stale_dsp5_id,
                    run_id=run5_id,
                    node_run_id=draft5.id,
                    runner_id="r-stale-old",
                    harness="mock",
                    fencing_token=0,
                    state="stale",
                    ack_seq=0,
                    max_seq=0,
                    abort_requested_at=utcnow(),
                    created_at=utcnow(),
                )
            )
            await s5.commit()

        rng = random.Random(20261211)
        unique_total = 1000
        dup_total = 500
        expected_payloads: dict[int, dict[str, Any]] = {
            seq: {"seq": seq, "tag": f"orig-{seq}", "hash": f"h{seq * 31 % 9973}"}
            for seq in range(1, unique_total + 1)
        }
        # Build 1,000 unique deliveries + 500 duplicate deliveries (with canary marker on duplicates)
        # Note: Originals come before or overlap with duplicates; we verify every persisted payload is from valid deliveries
        # For strict payload-preservation test, first deliver chunk origins and overlap replays across 3 concurrent writers
        deliveries: list[dict[str, Any]] = [
            {"seq": seq, "event_type": "node.output", "payload": dict(expected_payloads[seq])}
            for seq in range(1, unique_total + 1)
        ]
        dup_seqs = [rng.randint(1, unique_total) for _ in range(dup_total)]
        for dseq in dup_seqs:
            deliveries.append(
                {
                    "seq": dseq,
                    "event_type": "node.output",
                    "payload": dict(expected_payloads[dseq]),
                }
            )
        assert len(deliveries) == unique_total + dup_total == 1500
        rng.shuffle(deliveries)

        # Chunk into overlapping batches of 10 across 3 concurrent writers
        batches: list[list[dict[str, Any]]] = [
            deliveries[i : i + 10] for i in range(0, len(deliveries), 10)
        ]
        writer_buckets: list[list[list[dict[str, Any]]]] = [[], [], []]
        for idx, b in enumerate(batches):
            writer_buckets[idx % 3].append(b)

        # Inject 25% Redis PUBLISH drops on Hub-1 + force 2 SSE disconnects on Hub-2
        dropped_publishes = 0

        def _drop_quarter(rid: str, rseq: int, etype: str) -> bool:
            nonlocal dropped_publishes
            if rid == run5_id and etype == "node.output" and int(rseq) % 4 == 0:
                dropped_publishes += 1
                return True
            return False

        ctx1.event_bus.drop_next_publish_predicate = _drop_quarter

        # Expected visible total = 1 (run.created) + 1000 (unique business events)
        expected_visible_total = 1 + unique_total
        sse_frames: list[dict[str, Any]] = []
        sse_done = asyncio.Event()
        sse_reconnects = 0

        async def _sse_reader_hub2() -> None:
            nonlocal sse_reconnects
            cursor = ""
            async with httpx.AsyncClient(timeout=30.0) as sc:
                while len(sse_frames) < expected_visible_total:
                    hdrs = {"Accept": "text/event-stream"}
                    if cursor:
                        hdrs["Last-Event-ID"] = cursor
                    async with sc.stream("GET", f"{c2}/api/runs/{run5_id}/events", headers=hdrs) as sr:
                        assert sr.status_code == 200
                        dlines: list[str] = []
                        async for ln in sr.aiter_lines():
                            if ln == "":
                                if dlines:
                                    frame = json.loads("\n".join(dlines))
                                    dlines.clear()
                                    sse_frames.append(frame)
                                    cursor = str(frame["cursor"])
                                    if len(sse_frames) >= expected_visible_total:
                                        sse_done.set()
                                        return
                                    if len(sse_frames) in {300, 700}:
                                        sse_reconnects += 1
                                        break
                                continue
                            if ln.startswith("data:"):
                                dlines.append(ln[5:].strip())

        sse_task = asyncio.create_task(_sse_reader_hub2())
        await asyncio.sleep(0.15)

        delivered_calls = 0

        async def _concurrent_writer(writer_idx: int, my_batches: list[list[dict[str, Any]]]) -> None:
            nonlocal delivered_calls
            target_ctx = ctx1 if writer_idx != 2 else ctx2
            writer_repo = EventRepository(target_ctx.db)
            for b in my_batches:
                delivered_calls += len(b)
                async with target_ctx.db.session() as ws_sess:
                    # Periodically pre-read Dispatch to simulate stale ReadView pressure concurrently
                    if writer_idx == 1:
                        _ = await ws_sess.get(Dispatch, dsp5.id)
                    inserted_evs, _ = await writer_repo.ingest_runner_events(
                        ws_sess,
                        dispatch_id=dsp5.id,
                        run_id=run5_id,
                        node_id=draft5.id,
                        fencing_token=dsp5.fencing_token,
                        events=b,
                        is_stale=False,
                    )
                for ev in inserted_evs:
                    await ctx1.event_bus.publish_run_event(run5_id, int(ev.run_seq or 0), ev.event_type)

        async def _stale_injector() -> None:
            stale_repo = EventRepository(ctx2.db)
            for s_idx in range(1, 21):
                async with ctx2.db.session() as ss:
                    ins_st, _ = await stale_repo.ingest_runner_events(
                        ss,
                        dispatch_id=stale_dsp5_id,
                        run_id=run5_id,
                        node_id=draft5.id,
                        fencing_token=0,
                        events=[{"seq": s_idx, "event_type": "node.output", "payload": {"stale": s_idx}}],
                        is_stale=True,
                    )
                    assert ins_st == []

        try:
            await asyncio.wait_for(
                asyncio.gather(
                    _concurrent_writer(0, writer_buckets[0]),
                    _concurrent_writer(1, writer_buckets[1]),
                    _concurrent_writer(2, writer_buckets[2]),
                    _stale_injector(),
                ),
                timeout=30.0,
            )
            await asyncio.wait_for(sse_done.wait(), timeout=20.0)
            await sse_task
        finally:
            ctx1.event_bus.drop_next_publish_predicate = None
            if not sse_task.done():
                sse_task.cancel()
                await asyncio.gather(sse_task, return_exceptions=True)

        assert delivered_calls == 1500
        assert dropped_publishes > 0
        assert sse_reconnects == 2

        # Fresh session full verification
        async with ctx2.db.session() as s5_chk:
            db_visible = list(
                (
                    await s5_chk.scalars(
                        select(RunEvent)
                        .where(RunEvent.run_id == run5_id, RunEvent.is_stale.is_(False))
                        .order_by(RunEvent.run_seq.asc())
                    )
                ).all()
            )
            db_stale = list(
                (
                    await s5_chk.scalars(
                        select(RunEvent).where(RunEvent.run_id == run5_id, RunEvent.is_stale.is_(True))
                    )
                ).all()
            )
            cur5 = await s5_chk.get(RunEventCursor, run5_id)
            dsp5_final = await s5_chk.get(Dispatch, dsp5.id)

        assert len(db_stale) == 20
        assert all(r.run_seq is None for r in db_stale)
        assert len(db_visible) == expected_visible_total
        assert [int(r.run_seq or 0) for r in db_visible] == list(range(1, expected_visible_total + 1))
        assert cur5 is not None and int(cur5.last_seq) == expected_visible_total
        assert dsp5_final is not None and int(dsp5_final.ack_seq) == unique_total and int(dsp5_final.max_seq) == unique_total

        # Verify business events: exactly 1,000 unique, 0 missing, 0 dup, 100% payload match
        biz_rows = [r for r in db_visible if r.dispatch_id == dsp5.id]
        assert len(biz_rows) == unique_total
        biz_by_seq = {int(r.seq): r.payload_json for r in biz_rows}
        assert len(biz_by_seq) == unique_total
        for seq in range(1, unique_total + 1):
            assert biz_by_seq.get(seq) == expected_payloads[seq]

        # Verify SSE received sequence matches DB 100% identically and contains 0 stale frames
        assert all(f["dispatch_id"] != stale_dsp5_id for f in sse_frames)
        db_tuples = [
            (int(r.run_seq or 0), int(r.event_id), r.dispatch_id, int(r.seq), r.event_type, r.payload_json)
            for r in db_visible
        ]
        sse_tuples = [
            (int(f["run_seq"]), int(f["event_id"]), str(f["dispatch_id"]), int(f["seq"]), str(f["event_type"]), f["payload"])
            for f in sse_frames
        ]
        assert sse_tuples == db_tuples
        print(
            f"[P1-A] verified: deliveries={delivered_calls}, unique_business={len(biz_rows)}, "
            f"visible_total={len(db_visible)} (1..{cur5.last_seq}), stale={len(db_stale)}, "
            f"ack_seq={dsp5_final.ack_seq}, max_seq={dsp5_final.max_seq}, "
            f"dropped_publishes={dropped_publishes}, sse_reconnects={sse_reconnects}"
        )
    finally:
        await _stop_hub_in_loop(srv1, srv1_task)
        await _stop_hub_in_loop(srv2, srv2_task)
        await _drop_isolated_mysql_db(admin_url, db_name)


# ---------------------------------------------------------------------------
# Scenario 11 (P1-B): Atomic Result + Receipt + Completion Event (MySQL 8.4 + Redis 7 & SQLite)
# ---------------------------------------------------------------------------
async def test_drill_11_mysql8_redis7_atomic_result_event(tmp_path, monkeypatch) -> None:
    """P1-B: Full 7-row fault matrix, 5 outcome branches, 10x concurrent dupes, SSE reconcile, and Runner Spool."""
    from hub.events import make_result_event_dispatch_id
    from hub.models import RunEventCursor, WorkflowRun

    db_url, redis_url, db_name, admin_url = await _create_isolated_mysql_db()
    ws_root = str(tmp_path / "ws_drill11")
    hub1_port = _free_port()
    hub2_port = _free_port()

    app1 = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="hub-p1b-1",
            workspace_root=ws_root,
            poll_interval_sec=0.15,
            lease_ttl_sec=10.0,
            lease_grace_sec=2.0,
            sse_reconcile_interval_sec=0.15,
        )
    )
    app2 = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="hub-p1b-2",
            workspace_root=ws_root,
            poll_interval_sec=60.0,
            sse_reconcile_interval_sec=0.15,
        )
    )
    srv1, srv1_task = await _start_hub_in_loop(app1, hub1_port)
    srv2, srv2_task = await _start_hub_in_loop(app2, hub2_port)

    c1 = f"http://127.0.0.1:{hub1_port}"
    c2 = f"http://127.0.0.1:{hub2_port}"

    try:
        ctx1 = app1.state.ctx
        ctx2 = app2.state.ctx

        async with ctx1.db.session() as s_iso:
            iso = await s_iso.scalar(text("SELECT @@transaction_isolation"))
            assert str(iso) == "REPEATABLE-READ", f"Expected REPEATABLE-READ, got {iso}"

        # ---- Fault Matrix Row 2: Failure AFTER state write, BEFORE completion event write ----
        async with ctx1.db.session() as s_r2:
            run_r2, nodes_r2 = await engine.create_run(
                s_r2, RunCreateRequest(objective="P1-B row 2 pre-event error"), ws_root
            )
            draft_r2 = next(n for n in nodes_r2 if n.node_key == "draft")
            dsp_r2 = await engine.allocate_dispatch(s_r2, run_r2, draft_r2, "runner-r2", 30.0)
            assert dsp_r2 is not None

        conn_r2 = _make_dummy_runner_conn("runner-r2")
        await ctx1.runner_hub._handle_event_batch(
            conn_r2,
            {
                "op": "event.batch",
                "dispatch_id": dsp_r2.id,
                "fencing_token": dsp_r2.fencing_token,
                "events": [{"seq": 1, "event_type": "node.output", "payload": {"line": "r2"}}],
            },
        )

        orig_append = ctx1.runner_hub.event_repo.append_hub_event_in_tx
        row2_hits = 0

        async def _fail_before_event_once(*args, **kwargs):
            nonlocal row2_hits
            if row2_hits == 0 and kwargs.get("event_type") == "node.succeeded":
                row2_hits += 1
                raise RuntimeError("injected error after state flush, before event write")
            return await orig_append(*args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(ctx1.runner_hub.event_repo, "append_hub_event_in_tx", _fail_before_event_once)
            msg_r2 = {
                "op": "job.result",
                "dispatch_id": dsp_r2.id,
                "fencing_token": dsp_r2.fencing_token,
                "status": "succeeded",
                "output": {"summary": "r2 ok"},
                "error": "",
            }
            with pytest.raises(RuntimeError, match="before event write"):
                await ctx1.runner_hub._handle_job_result(conn_r2, msg_r2)
        assert row2_hits == 1

        # Independent session sees ZERO partial state, ZERO receipt, ZERO completion events, ZERO success ACK
        async with ctx2.db.session() as s_chk:
            nr_mid = await s_chk.get(NodeRun, draft_r2.id)
            dsp_mid = await s_chk.get(Dispatch, dsp_r2.id)
            cur_mid = await s_chk.get(RunEventCursor, run_r2.id)
            evs_mid = list(
                (await s_chk.scalars(select(RunEvent).where(RunEvent.run_id == run_r2.id))).all()
            )
        assert nr_mid is not None and nr_mid.state == "running"
        assert dsp_mid is not None and dsp_mid.result_received_at is None
        assert cur_mid is not None and int(cur_mid.last_seq) == 1
        assert [e.event_type for e in evs_mid] == ["node.output"]
        assert not any(m.get("op") == "job.result.ack" for m in conn_r2.ws.sent)

        # Replay succeeds atomically once
        await ctx1.runner_hub._handle_job_result(conn_r2, msg_r2)
        async with ctx2.db.session() as s_chk:
            nr_ok = await s_chk.get(NodeRun, draft_r2.id)
            dsp_ok = await s_chk.get(Dispatch, dsp_r2.id)
            cur_ok = await s_chk.get(RunEventCursor, run_r2.id)
            evs_ok = list(
                (
                    await s_chk.scalars(
                        select(RunEvent)
                        .where(RunEvent.run_id == run_r2.id, RunEvent.is_stale.is_(False))
                        .order_by(RunEvent.run_seq.asc())
                    )
                ).all()
            )
        assert nr_ok is not None and nr_ok.state == "succeeded"
        assert dsp_ok is not None and dsp_ok.result_received_at is not None and dsp_ok.result_outcome == "succeeded"
        assert cur_ok is not None and int(cur_ok.last_seq) == 2
        assert [(int(e.run_seq or 0), e.event_type) for e in evs_ok] == [(1, "node.output"), (2, "node.succeeded")]
        assert evs_ok[1].dispatch_id == make_result_event_dispatch_id(dsp_r2.id, dsp_r2.fencing_token)
        assert evs_ok[1].payload_json["dispatch_id"] == dsp_r2.id
        assert any(m.get("op") == "job.result.ack" and m.get("duplicate") is False for m in conn_r2.ws.sent)

        # ---- Fault Matrix Row 3: Event written & flushed, error BEFORE commit -> full rollback + zero holes ----
        async with ctx1.db.session() as s_r3:
            run_r3, nodes_r3 = await engine.create_run(
                s_r3, RunCreateRequest(objective="P1-B row 3 pre-commit flush error"), ws_root
            )
            draft_r3 = next(n for n in nodes_r3 if n.node_key == "draft")
            dsp_r3 = await engine.allocate_dispatch(s_r3, run_r3, draft_r3, "runner-r3", 30.0)
            assert dsp_r3 is not None

        conn_r3 = _make_dummy_runner_conn("runner-r3")
        row3_hits = 0

        def _fail_after_event_flush(evs: list[RunEvent]) -> None:
            nonlocal row3_hits
            if row3_hits == 0 and any(e.event_type == "node.succeeded" for e in evs):
                row3_hits += 1
                raise RuntimeError("injected error after event flush, before commit")

        ctx1.runner_hub.event_repo.before_commit_hook = _fail_after_event_flush
        try:
            msg_r3 = {
                "op": "job.result",
                "dispatch_id": dsp_r3.id,
                "fencing_token": dsp_r3.fencing_token,
                "status": "succeeded",
                "output": {"summary": "r3 ok"},
                "error": "",
            }
            with pytest.raises(RuntimeError, match="before commit"):
                await ctx1.runner_hub._handle_job_result(conn_r3, msg_r3)
        finally:
            ctx1.runner_hub.event_repo.before_commit_hook = None
        assert row3_hits == 1

        async with ctx2.db.session() as s_chk3:
            nr3_mid = await s_chk3.get(NodeRun, draft_r3.id)
            dsp3_mid = await s_chk3.get(Dispatch, dsp_r3.id)
            cur3_mid = await s_chk3.get(RunEventCursor, run_r3.id)
            evs3_mid = list(
                (await s_chk3.scalars(select(RunEvent).where(RunEvent.run_id == run_r3.id))).all()
            )
        assert nr3_mid is not None and nr3_mid.state == "running"
        assert dsp3_mid is not None and dsp3_mid.result_received_at is None
        assert cur3_mid is not None and int(cur3_mid.last_seq) == 0
        assert evs3_mid == []

        # Retry succeeds cleanly with run_seq == 1 (zero cursor hole)
        await ctx1.runner_hub._handle_job_result(conn_r3, msg_r3)
        async with ctx2.db.session() as s_chk3b:
            cur3_ok = await s_chk3b.get(RunEventCursor, run_r3.id)
            evs3_ok = list(
                (
                    await s_chk3b.scalars(
                        select(RunEvent)
                        .where(RunEvent.run_id == run_r3.id, RunEvent.is_stale.is_(False))
                        .order_by(RunEvent.run_seq.asc())
                    )
                ).all()
            )
        assert cur3_ok is not None and int(cur3_ok.last_seq) == 1
        assert [(int(e.run_seq or 0), e.event_type) for e in evs3_ok] == [(1, "node.succeeded")]

        # ---- Fault Matrix Row 4: Commit succeeded, post-commit publish/ACK blocked + Redis drop + Hub-2 SSE reconcile ----
        async with httpx.AsyncClient(timeout=20.0) as client:
            r4_resp = await client.post(
                f"{c1}/api/runs",
                json=RunCreateRequest(objective="P1-B row 4 post-commit crash & SSE reconcile").model_dump(mode="json"),
            )
            assert r4_resp.status_code == 201
            run_r4_id = r4_resp.json()["id"]

            async with ctx1.db.session() as s_r4:
                run_r4 = await s_r4.get(WorkflowRun, run_r4_id)
                assert run_r4 is not None
                draft_r4 = await s_r4.scalar(
                    select(NodeRun).where(NodeRun.run_id == run_r4_id, NodeRun.node_key == "draft")
                )
                assert draft_r4 is not None
                dsp_r4 = await engine.allocate_dispatch(s_r4, run_r4, draft_r4, "runner-r4", 30.0)
                assert dsp_r4 is not None

            # Start Hub-2 SSE consumer BEFORE result arrives
            sse_r4_task = asyncio.create_task(
                _collect_sse_until(
                    client,
                    f"{c2}/api/runs/{run_r4_id}/events",
                    stop_event_types={"node.succeeded"},
                    timeout=10.0,
                )
            )
            await asyncio.sleep(0.15)

            # Drop post-commit publish AND close WS before ACK (simulates crash right after commit)
            conn_r4 = _make_dummy_runner_conn("runner-r4")
            row4_hits = 0
            orig_pub_r4 = ctx1.event_bus.publish_run_event

            async def _crash_before_publish_once(rid: str, rseq: int, etype: str) -> None:
                nonlocal row4_hits
                if rid == run_r4_id and etype == "node.succeeded" and row4_hits == 0:
                    row4_hits += 1
                    await conn_r4.ws.close(code=1011)
                    raise RuntimeError("simulated post-commit crash before Redis publish & ACK")
                return await orig_pub_r4(rid, rseq, etype)

            msg_r4 = {
                "op": "job.result",
                "dispatch_id": dsp_r4.id,
                "fencing_token": dsp_r4.fencing_token,
                "status": "succeeded",
                "output": {"summary": "r4 committed"},
                "error": "",
            }
            with monkeypatch.context() as mp:
                mp.setattr(ctx1.event_bus, "publish_run_event", _crash_before_publish_once)
                with pytest.raises(RuntimeError, match="before Redis publish"):
                    await ctx1.runner_hub._handle_job_result(conn_r4, msg_r4)
            assert row4_hits == 1
            assert conn_r4.ws.closed is True
            assert not any(m.get("op") == "job.result.ack" for m in conn_r4.ws.sent)

            # BEFORE replay and BEFORE ACK: independent session simultaneously sees node state, receipt, AND completion event!
            async with ctx2.db.session() as s_r4_imm:
                nr4_imm = await s_r4_imm.get(NodeRun, draft_r4.id)
                dsp4_imm = await s_r4_imm.get(Dispatch, dsp_r4.id)
                evs4_imm = list(
                    (
                        await s_r4_imm.scalars(
                            select(RunEvent)
                            .where(RunEvent.run_id == run_r4_id, RunEvent.is_stale.is_(False))
                            .order_by(RunEvent.run_seq.asc())
                        )
                    ).all()
                )
            assert nr4_imm is not None and nr4_imm.state == "succeeded"
            assert dsp4_imm is not None and dsp4_imm.result_received_at is not None
            assert [e.event_type for e in evs4_imm] == ["run.created", "node.succeeded"]

            # Hub-2 SSE recovers node.succeeded purely via DB reconcile (Redis publish was dropped!)
            sse_r4_frames = await sse_r4_task
            assert [(int(f["run_seq"]), f["event_type"]) for f in sse_r4_frames] == [
                (1, "run.created"),
                (2, "node.succeeded"),
            ]

            # 10x concurrent & sequential duplicate deliveries -> ALL return duplicate=True, event count stays 1!
            dup_conns = [_make_dummy_runner_conn("runner-r4") for _ in range(10)]
            await asyncio.gather(
                *[ctx1.runner_hub._handle_job_result(c, msg_r4) for c in dup_conns[:6]]
            )
            for c in dup_conns[6:]:
                await ctx2.runner_hub._handle_job_result(c, msg_r4)
            for c in dup_conns:
                acks = [m for m in c.ws.sent if m.get("op") == "job.result.ack"]
                assert len(acks) == 1 and acks[0]["duplicate"] is True and acks[0]["outcome"] == "succeeded"

            async with ctx2.db.session() as s_r4_after:
                succ_r4 = list(
                    (
                        await s_r4_after.scalars(
                            select(RunEvent).where(
                                RunEvent.run_id == run_r4_id,
                                RunEvent.event_type == "node.succeeded",
                            )
                        )
                    ).all()
                )
            assert len(succ_r4) == 1

            # ---- All remaining outcome branches: failed, invalid review JSON -> failed, block -> rework, cap -> blocked, legacy dup ----
            # Branch A: execution failed -> node.failed (10x concurrent duplicates -> still 1 event)
            async with ctx1.db.session() as s_fa:
                run_fa, nodes_fa = await engine.create_run(
                    s_fa, RunCreateRequest(objective="P1-B failed outcome"), ws_root
                )
                draft_fa = next(n for n in nodes_fa if n.node_key == "draft")
                dsp_fa = await engine.allocate_dispatch(s_fa, run_fa, draft_fa, "runner-fa", 30.0)
                assert dsp_fa is not None
            msg_fa = {
                "op": "job.result",
                "dispatch_id": dsp_fa.id,
                "fencing_token": dsp_fa.fencing_token,
                "status": "failed",
                "output": {"summary": "boom"},
                "error": "exit code 1",
            }
            await asyncio.gather(
                *[
                    ctx1.runner_hub._handle_job_result(_make_dummy_runner_conn("runner-fa"), msg_fa)
                    for _ in range(10)
                ]
            )
            async with ctx2.db.session() as s_fa_chk:
                r_fa_row = await s_fa_chk.get(WorkflowRun, run_fa.id)
                ev_fa = list(
                    (
                        await s_fa_chk.scalars(
                            select(RunEvent).where(RunEvent.run_id == run_fa.id, RunEvent.event_type == "node.failed")
                        )
                    ).all()
                )
            assert r_fa_row is not None and r_fa_row.state == "failed"
            assert len(ev_fa) == 1 and ev_fa[0].payload_json["error"] == "exit code 1"

            # Branch B: invalid Review Verdict JSON -> actual outcome 'failed' -> node.failed
            async with ctx1.db.session() as s_inv:
                run_inv, nodes_inv = await engine.create_run(
                    s_inv, RunCreateRequest(objective="P1-B invalid review json"), ws_root
                )
                nmap_inv = {n.node_key: n for n in nodes_inv}
                for k in ("draft", "verify"):
                    d_tmp = await engine.allocate_dispatch(s_inv, run_inv, nmap_inv[k], "r-inv", 30.0)
                    assert d_tmp is not None
                    await engine.apply_node_completion(
                        s_inv, run_inv.id, nmap_inv[k].id, d_tmp.fencing_token, d_tmp.id, "succeeded", {"summary": "ok"}
                    )
                dsp_inv = await engine.allocate_dispatch(s_inv, run_inv, nmap_inv["review"], "r-inv", 30.0)
                assert dsp_inv is not None
            await ctx1.runner_hub._handle_job_result(
                _make_dummy_runner_conn("r-inv"),
                {
                    "op": "job.result",
                    "dispatch_id": dsp_inv.id,
                    "fencing_token": dsp_inv.fencing_token,
                    "status": "succeeded",
                    "output": {"review_verdict": {"verdict": "NOT_A_VALID_VERDICT"}},
                    "error": "",
                },
            )
            async with ctx2.db.session() as s_inv_chk:
                r_inv_row = await s_inv_chk.get(WorkflowRun, run_inv.id)
                ev_inv = list(
                    (
                        await s_inv_chk.scalars(
                            select(RunEvent).where(RunEvent.run_id == run_inv.id, RunEvent.event_type == "node.failed")
                        )
                    ).all()
                )
            assert r_inv_row is not None and r_inv_row.state == "failed"
            assert len(ev_inv) == 1 and "Invalid review verdict JSON" in ev_inv[0].payload_json["error"]

            # Branch C & D: review block -> node.rework (10x concurrent dupes -> 1 rework) AND cap -> node.blocked
            async with ctx1.db.session() as s_rw:
                run_rw, nodes_rw = await engine.create_run(
                    s_rw, RunCreateRequest(objective="P1-B rework & blocked outcomes"), ws_root
                )
                nmap_rw = {n.node_key: n for n in nodes_rw}
                for k in ("draft", "verify"):
                    d_tmp = await engine.allocate_dispatch(s_rw, run_rw, nmap_rw[k], "r-rw", 30.0)
                    assert d_tmp is not None
                    await engine.apply_node_completion(
                        s_rw, run_rw.id, nmap_rw[k].id, d_tmp.fencing_token, d_tmp.id, "succeeded", {"summary": "ok"}
                    )
                dsp_rw = await engine.allocate_dispatch(s_rw, run_rw, nmap_rw["review"], "r-rw", 30.0)
                assert dsp_rw is not None

            block_payload = {
                "summary": "needs fix",
                "review_verdict": {
                    "verdict": "block",
                    "summary": "critical bug",
                    "findings": [{"severity": "critical", "file": "a.py", "line": 1, "message": "fix"}],
                },
            }
            msg_rw = {
                "op": "job.result",
                "dispatch_id": dsp_rw.id,
                "fencing_token": dsp_rw.fencing_token,
                "status": "succeeded",
                "output": block_payload,
                "error": "",
            }
            await asyncio.gather(
                *[ctx1.runner_hub._handle_job_result(_make_dummy_runner_conn("r-rw"), msg_rw) for _ in range(10)]
            )
            async with ctx2.db.session() as s_rw_chk:
                r_rw_row = await s_rw_chk.get(WorkflowRun, run_rw.id)
                ev_rw = list(
                    (
                        await s_rw_chk.scalars(
                            select(RunEvent).where(RunEvent.run_id == run_rw.id, RunEvent.event_type == "node.rework")
                        )
                    ).all()
                )
                assert r_rw_row is not None and r_rw_row.rework_round == 1
                assert len(ev_rw) == 1

                # Move run_rw to max_rework_rounds and trigger blocked outcome
                r_rw_row.rework_round = r_rw_row.max_rework_rounds
                nodes_rw2 = {
                    n.node_key: n
                    for n in (await s_rw_chk.scalars(select(NodeRun).where(NodeRun.run_id == run_rw.id))).all()
                }
                nodes_rw2["draft"].state = "succeeded"
                nodes_rw2["verify"].state = "succeeded"
                await s_rw_chk.commit()
                dsp_blk = await engine.allocate_dispatch(s_rw_chk, r_rw_row, nodes_rw2["review"], "r-rw", 30.0)
                assert dsp_blk is not None

            await ctx1.runner_hub._handle_job_result(
                _make_dummy_runner_conn("r-rw"),
                {
                    "op": "job.result",
                    "dispatch_id": dsp_blk.id,
                    "fencing_token": dsp_blk.fencing_token,
                    "status": "succeeded",
                    "output": block_payload,
                    "error": "",
                },
            )
            async with ctx2.db.session() as s_blk_chk:
                r_blk_row = await s_blk_chk.get(WorkflowRun, run_rw.id)
                ev_blk = list(
                    (
                        await s_blk_chk.scalars(
                            select(RunEvent).where(RunEvent.run_id == run_rw.id, RunEvent.event_type == "node.blocked")
                        )
                    ).all()
                )
            assert r_blk_row is not None and r_blk_row.state == "blocked"
            assert len(ev_blk) == 1

            # Branch E: Legacy receipt compatibility (already has random hub_xxx event -> duplicate replay must NOT double-write)
            async with ctx1.db.session() as s_leg:
                run_leg, nodes_leg = await engine.create_run(
                    s_leg, RunCreateRequest(objective="P1-B legacy receipt compat"), ws_root
                )
                draft_leg = next(n for n in nodes_leg if n.node_key == "draft")
                dsp_leg = await engine.allocate_dispatch(s_leg, run_leg, draft_leg, "r-leg", 30.0)
                assert dsp_leg is not None
                draft_leg.state = "succeeded"
                dsp_leg.state = "succeeded"
                dsp_leg.result_received_at = utcnow()
                dsp_leg.result_status = "succeeded"
                dsp_leg.result_outcome = "succeeded"
                await s_leg.commit()
                await EventRepository(ctx1.db).emit_hub_event(
                    s_leg,
                    run_id=run_leg.id,
                    node_id=draft_leg.id,
                    event_type="node.succeeded",
                    payload={"dispatch_id": dsp_leg.id, "status": "succeeded", "output": {}, "error": ""},
                    dispatch_id="hub_legacyrandom1",
                )
            leg_conn = _make_dummy_runner_conn("r-leg")
            await ctx1.runner_hub._handle_job_result(
                leg_conn,
                {
                    "op": "job.result",
                    "dispatch_id": dsp_leg.id,
                    "fencing_token": dsp_leg.fencing_token,
                    "status": "succeeded",
                    "output": {},
                    "error": "",
                },
            )
            assert any(m.get("op") == "job.result.ack" and m.get("duplicate") is True for m in leg_conn.ws.sent)
            async with ctx2.db.session() as s_leg_chk:
                leg_evs = list(
                    (
                        await s_leg_chk.scalars(
                            select(RunEvent).where(
                                RunEvent.run_id == run_leg.id, RunEvent.event_type == "node.succeeded"
                            )
                        )
                    ).all()
                )
            assert len(leg_evs) == 1

            # ---- Fault Matrix Row 7: Superseded old dispatch arrives late -> rejected as stale, 0 completion events ----
            async with ctx1.db.session() as s_r7:
                run_r7, nodes_r7 = await engine.create_run(
                    s_r7, RunCreateRequest(objective="P1-B row 7 superseded dispatch"), ws_root
                )
                draft_r7 = next(n for n in nodes_r7 if n.node_key == "draft")
                dsp_r7_old = await engine.allocate_dispatch(s_r7, run_r7, draft_r7, "r-old", 1.0)
                assert dsp_r7_old is not None
                await engine.expire_stale_leases(s_r7, grace_sec=0.1, now=utcnow() + timedelta(seconds=10))
                await engine.manual_redispatch_unknown(s_r7, run_r7.id, "draft", "superseded")
                await s_r7.refresh(draft_r7)
                dsp_r7_new = await engine.allocate_dispatch(s_r7, run_r7, draft_r7, "r-new", 30.0)
                assert dsp_r7_new is not None

            conn_r7_old = _make_dummy_runner_conn("r-old")
            await ctx1.runner_hub._handle_job_result(
                conn_r7_old,
                {
                    "op": "job.result",
                    "dispatch_id": dsp_r7_old.id,
                    "fencing_token": dsp_r7_old.fencing_token,
                    "status": "succeeded",
                    "output": {"summary": "late old"},
                    "error": "",
                },
            )
            assert any(m.get("op") == "job.abort" and m.get("reason") == "stale_result" for m in conn_r7_old.ws.sent)
            async with ctx2.db.session() as s_r7_chk:
                nr7_now = await s_r7_chk.get(NodeRun, draft_r7.id)
                evs7_now = list(
                    (
                        await s_r7_chk.scalars(
                            select(RunEvent).where(
                                RunEvent.run_id == run_r7.id,
                                RunEvent.event_type.in_(("node.succeeded", "node.failed")),
                            )
                        )
                    ).all()
                )
            assert nr7_now is not None and nr7_now.state == "running" and nr7_now.active_dispatch_id == dsp_r7_new.id
            assert evs7_now == []

            # ---- Live Runner + Spool Tests: Fault Matrix Rows 1, 5, and 6 (both succeeded & failed results!) ----
            await client.post(
                f"{c1}/api/templates",
                json=WorkflowTemplateCreate(
                    name="p1b-single",
                    version=1,
                    nodes=[NodeSpec(key="draft", type="agent", name="Draft", harness="mock")],
                ).model_dump(mode="json"),
            )

            r_cfg = RunnerSettings(
                runner_hub_url=f"ws://127.0.0.1:{hub1_port}/ws/runners",
                runner_id="drill11-runner",
                runner_data_dir=str(tmp_path / "rdata11"),
                runner_harnesses="mock",
                runner_heartbeat_sec=0.5,
            )

            async def _p1b_executor(msg: dict[str, Any], emit: Any, abort_ev: asyncio.Event):
                scenario = str(msg.get("mock_scenario") or "")
                if scenario == "force_fail":
                    await emit("node.output", {"text": "failing chunk 1"})
                    await emit("node.output", {"text": "failing chunk 2"})
                    return ("failed", {"summary": "forced fail"}, "forced execution error")
                return await execute_dispatch_node(msg, emit, abort_ev, settings=r_cfg)

            runner = RunnerClient(r_cfg, executor_fn=_p1b_executor)
            runner_task = asyncio.create_task(runner.start_forever())
            try:
                await runner.wait_connected()

                # Row 1: Disconnect before result DB write -> reconnect resends result, exec count == 1
                row1_hits = 0

                async def _drop_before_db_r1(conn, _msg):
                    nonlocal row1_hits
                    if row1_hits == 0:
                        row1_hits += 1
                        await conn.ws.close(code=1011)
                        return False
                    return True

                ctx1.runner_hub.on_before_job_result_db = _drop_before_db_r1
                run_r1_id = (
                    await client.post(
                        f"{c1}/api/runs",
                        json=RunCreateRequest(
                            template_name="p1b-single",
                            template_version=1,
                            objective="P1-B row 1 pre-db ws close",
                        ).model_dump(mode="json"),
                    )
                ).json()["id"]
                deadline = time.time() + 15.0
                d_r1: dict[str, Any] = {}
                while time.time() < deadline:
                    d_r1 = (await client.get(f"{c1}/api/runs/{run_r1_id}")).json()
                    if d_r1["state"] == "succeeded":
                        break
                    await asyncio.sleep(0.08)
                ctx1.runner_hub.on_before_job_result_db = None
                assert row1_hits == 1
                assert d_r1["state"] == "succeeded"
                dsp_r1_id = str(d_r1["nodes"][0]["active_dispatch_id"])
                assert runner.execution_counts[dsp_r1_id] == 1
                deadline = time.time() + 5.0
                while time.time() < deadline:
                    if (runner.spool.get_meta(dsp_r1_id) or {}).get("result_acked"):
                        break
                    await asyncio.sleep(0.05)
                assert (runner.spool.get_meta(dsp_r1_id) or {}).get("result_acked") is True

                # Row 6 (succeeded AND failed): Lose BOTH event.ack AND job.result.ack -> reconnect converges with 0 aborts
                for scenario_tag, expected_run_state, expected_ev_type in [
                    ("pass", "succeeded", "node.succeeded"),
                    ("force_fail", "failed", "node.failed"),
                ]:
                    row6_ack_drops = 0
                    row6_dropped_event_acks = 0
                    drop_event_acks_active = True
                    pre_disconnect_unacked_verified = False
                    orig_runner_handle = runner._handle_hub_message

                    async def _intercept_runner_msg(msg: dict[str, Any]) -> None:
                        nonlocal row6_dropped_event_acks
                        if drop_event_acks_active and msg.get("op") == "event.ack":
                            row6_dropped_event_acks += 1
                            return
                        await orig_runner_handle(msg)

                    async def _drop_result_ack_r6(conn, ack_payload):
                        nonlocal row6_ack_drops, drop_event_acks_active, pre_disconnect_unacked_verified
                        if row6_ack_drops == 0 and not ack_payload.get("duplicate"):
                            dsp_cur = str(ack_payload.get("dispatch_id") or "")
                            pre_meta = runner.spool.get_meta(dsp_cur) or {}
                            # Assert BOTH WAL events AND result are genuinely unacked at disconnect time!
                            assert int(pre_meta.get("max_seq") or 0) > 0
                            assert int(pre_meta.get("ack_seq") or 0) < int(pre_meta.get("max_seq") or 0), (
                                f"Expected unacked WAL events before disconnect, got {pre_meta}"
                            )
                            assert pre_meta.get("result_acked") is False
                            pre_disconnect_unacked_verified = True
                            row6_ack_drops += 1
                            drop_event_acks_active = False
                            await conn.ws.close(code=1011)
                            return False
                        return True

                    with monkeypatch.context() as mp:
                        mp.setattr(runner, "_handle_hub_message", _intercept_runner_msg)
                        ctx1.runner_hub.on_before_job_result_ack = _drop_result_ack_r6
                        run_r6_id = (
                            await client.post(
                                f"{c1}/api/runs",
                                json=RunCreateRequest(
                                    template_name="p1b-single",
                                    template_version=1,
                                    objective=f"P1-B row 6 dual ACK loss ({scenario_tag})",
                                    node_scenario_overrides={"draft": scenario_tag},
                                ).model_dump(mode="json"),
                            )
                        ).json()["id"]

                        deadline = time.time() + 15.0
                        d_r6: dict[str, Any] = {}
                        while time.time() < deadline:
                            d_r6 = (await client.get(f"{c1}/api/runs/{run_r6_id}")).json()
                            if d_r6["state"] == expected_run_state:
                                break
                            await asyncio.sleep(0.08)
                        assert d_r6["state"] == expected_run_state
                        assert row6_ack_drops == 1
                        assert row6_dropped_event_acks >= 1
                        assert pre_disconnect_unacked_verified is True
                        dsp_r6_id = str(d_r6["nodes"][0]["active_dispatch_id"])

                        # Wait until Runner spool clears ALL pending WAL events & result ACK cleanly
                        deadline = time.time() + 10.0
                        meta_r6: dict[str, Any] = {}
                        while time.time() < deadline:
                            meta_r6 = runner.spool.get_meta(dsp_r6_id) or {}
                            if (
                                meta_r6.get("result_acked") is True
                                and int(meta_r6.get("ack_seq") or 0) == int(meta_r6.get("max_seq") or 0)
                            ):
                                break
                            await asyncio.sleep(0.05)
                        ctx1.runner_hub.on_before_job_result_ack = None
                    assert meta_r6.get("state") != "aborted", f"Unexpected abort on dual ACK loss: {meta_r6}"
                    assert meta_r6.get("result_acked") is True
                    assert int(meta_r6.get("ack_seq") or 0) == int(meta_r6.get("max_seq") or 0)
                    assert all(m["dispatch_id"] != dsp_r6_id for m in runner.spool.active_dispatches())
                    assert runner.execution_counts[dsp_r6_id] == 1

                    async with ctx2.db.session() as s_r6_chk:
                        evs_r6 = list(
                            (
                                await s_r6_chk.scalars(
                                    select(RunEvent).where(
                                        RunEvent.run_id == run_r6_id,
                                        RunEvent.event_type == expected_ev_type,
                                    )
                                )
                            ).all()
                        )
                    assert len(evs_r6) == 1

                # Concurrent event.batch vs job.result on the SAME dispatch_id across 2 Hubs -> 0 deadlocks!
                for race_i in range(5):
                    async with ctx1.db.session() as s_rc:
                        run_rc, nodes_rc = await engine.create_run(
                            s_rc,
                            RunCreateRequest(
                                template_name="p1b-single",
                                template_version=1,
                                objective=f"P1-B lock-order race #{race_i}",
                            ),
                            ws_root,
                        )
                        draft_rc = nodes_rc[0]
                        dsp_rc = await engine.allocate_dispatch(s_rc, run_rc, draft_rc, "r-race", 30.0)
                        assert dsp_rc is not None
                    await asyncio.wait_for(
                        asyncio.gather(
                            ctx1.runner_hub._handle_event_batch(
                                _make_dummy_runner_conn("r-race"),
                                {
                                    "op": "event.batch",
                                    "dispatch_id": dsp_rc.id,
                                    "fencing_token": dsp_rc.fencing_token,
                                    "events": [
                                        {"seq": k, "event_type": "node.output", "payload": {"k": k}}
                                        for k in range(1, 6)
                                    ],
                                },
                            ),
                            ctx2.runner_hub._handle_job_result(
                                _make_dummy_runner_conn("r-race"),
                                {
                                    "op": "job.result",
                                    "dispatch_id": dsp_rc.id,
                                    "fencing_token": dsp_rc.fencing_token,
                                    "status": "succeeded",
                                    "output": {"summary": "race ok"},
                                    "error": "",
                                },
                            ),
                        ),
                        timeout=10.0,
                    )
                    async with ctx2.db.session() as s_rc_chk:
                        evs_rc = list(
                            (
                                await s_rc_chk.scalars(
                                    select(RunEvent)
                                    .where(RunEvent.run_id == run_rc.id, RunEvent.is_stale.is_(False))
                                    .order_by(RunEvent.run_seq.asc())
                                )
                            ).all()
                        )
                    assert [int(e.run_seq or 0) for e in evs_rc] == list(range(1, len(evs_rc) + 1))
                    assert sum(1 for e in evs_rc if e.event_type == "node.succeeded") == 1

                # Row 5: Rework completion event committed, job.result.ack lost -> duplicate=True, rework count == 1
                row5_drops = 0
                row5_dups = 0

                async def _drop_rework_ack_r5(conn, ack_payload):
                    nonlocal row5_drops, row5_dups
                    if ack_payload.get("outcome") == "rework":
                        if row5_drops == 0 and not ack_payload.get("duplicate"):
                            row5_drops += 1
                            await conn.ws.close(code=1011)
                            return False
                        if ack_payload.get("duplicate"):
                            row5_dups += 1
                    return True

                ctx1.runner_hub.on_before_job_result_ack = _drop_rework_ack_r5
                run_r5_id = (
                    await client.post(
                        f"{c1}/api/runs",
                        json=RunCreateRequest(
                            template_name="standard-delivery",
                            template_version=1,
                            objective="P1-B row 5 rework ack loss",
                            acceptance_criteria=["compute_sum real implementation", "check passes"],
                            node_scenario_overrides={
                                "draft": "fraud_then_fix",
                                "review": "readonly_probe_review",
                            },
                        ).model_dump(mode="json"),
                    )
                ).json()["id"]
                deadline = time.time() + 25.0
                d_r5: dict[str, Any] = {}
                while time.time() < deadline:
                    d_r5 = (await client.get(f"{c1}/api/runs/{run_r5_id}")).json()
                    if d_r5["state"] == "waiting_human":
                        break
                    await asyncio.sleep(0.1)
                ctx1.runner_hub.on_before_job_result_ack = None
                assert d_r5["state"] == "waiting_human"
                assert d_r5["rework_round"] == 1
                assert row5_drops == 1 and row5_dups >= 1
                assert all(cnt == 1 for cnt in runner.execution_counts.values())
                async with ctx2.db.session() as s_r5_chk:
                    rw_evs_r5 = list(
                        (
                            await s_r5_chk.scalars(
                                select(RunEvent).where(
                                    RunEvent.run_id == run_r5_id,
                                    RunEvent.event_type == "node.rework",
                                )
                            )
                        ).all()
                    )
                assert len(rw_evs_r5) == 1
                print(
                    "[P1-B] verified: 7-row fault matrix + 5 outcome branches + 10x concurrent dupes + "
                    "dual ACK loss (succeeded & failed) + Hub-2 SSE reconcile + legacy compat PASSED"
                )
            finally:
                await runner.close()
                runner_task.cancel()
                await asyncio.gather(runner_task, return_exceptions=True)
    finally:
        await _stop_hub_in_loop(srv1, srv1_task)
        await _stop_hub_in_loop(srv2, srv2_task)
        await _drop_isolated_mysql_db(admin_url, db_name)


async def test_drill_11_sqlite_atomic_result_event(tmp_path, monkeypatch) -> None:
    """Fast SQLite regression verifying atomic result+receipt+completion event and rollback invariants."""
    from hub.models import RunEventCursor

    app = create_app(
        HubSettings(
            database_url=f"sqlite+aiosqlite:///{tmp_path / 'drill11_sqlite.db'}",
            workspace_root=str(tmp_path / "ws_d11_sqlite"),
            poll_interval_sec=60.0,
        )
    )
    async with app.router.lifespan_context(app):
        ctx = app.state.ctx
        async with ctx.db.session() as s:
            run, nodes = await engine.create_run(
                s, RunCreateRequest(objective="SQLite P1-B atomic commit"), ctx.settings.resolved_workspace_root
            )
            draft = next(n for n in nodes if n.node_key == "draft")
            dsp = await engine.allocate_dispatch(s, run, draft, "r-sq", 30.0)
            assert dsp is not None

        conn = _make_dummy_runner_conn("r-sq")
        hits = 0

        def _crash_pre_commit(evs: list[RunEvent]) -> None:
            nonlocal hits
            if hits == 0 and any(e.event_type == "node.succeeded" for e in evs):
                hits += 1
                raise RuntimeError("sqlite pre-commit crash")

        ctx.runner_hub.event_repo.before_commit_hook = _crash_pre_commit
        msg = {
            "op": "job.result",
            "dispatch_id": dsp.id,
            "fencing_token": dsp.fencing_token,
            "status": "succeeded",
            "output": {"summary": "sq ok"},
            "error": "",
        }
        try:
            with pytest.raises(RuntimeError, match="sqlite pre-commit crash"):
                await ctx.runner_hub._handle_job_result(conn, msg)
        finally:
            ctx.runner_hub.event_repo.before_commit_hook = None
        assert hits == 1

        async with ctx.db.session() as s_chk:
            nr_mid = await s_chk.get(NodeRun, draft.id)
            dsp_mid = await s_chk.get(Dispatch, dsp.id)
            cur_mid = await s_chk.get(RunEventCursor, run.id)
            evs_mid = list((await s_chk.scalars(select(RunEvent).where(RunEvent.run_id == run.id))).all())
        assert nr_mid is not None and nr_mid.state == "running"
        assert dsp_mid is not None and dsp_mid.result_received_at is None
        assert cur_mid is not None and int(cur_mid.last_seq) == 0
        assert evs_mid == []

        # Retry succeeds once + 5 duplicate replays yield exactly 1 completion event
        await ctx.runner_hub._handle_job_result(conn, msg)
        for _ in range(5):
            await ctx.runner_hub._handle_job_result(_make_dummy_runner_conn("r-sq"), msg)

        async with ctx.db.session() as s_fin:
            nr_fin = await s_fin.get(NodeRun, draft.id)
            dsp_fin = await s_fin.get(Dispatch, dsp.id)
            cur_fin = await s_fin.get(RunEventCursor, run.id)
            evs_fin = list((await s_fin.scalars(select(RunEvent).where(RunEvent.run_id == run.id))).all())
        assert nr_fin is not None and nr_fin.state == "succeeded"
        assert dsp_fin is not None and dsp_fin.result_received_at is not None
        assert cur_fin is not None and int(cur_fin.last_seq) == 1
        assert [(int(e.run_seq or 0), e.event_type) for e in evs_fin] == [(1, "node.succeeded")]
