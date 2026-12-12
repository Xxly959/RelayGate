from __future__ import annotations

import asyncio
import json
import socket
import threading
import time
from datetime import timedelta
from typing import Any

import httpx
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from sqlalchemy import select

from hub import engine
from hub.app import create_app
from hub.config import HubSettings
from hub.db import utcnow
from hub.events import EventRepository
from hub.models import RunEvent
from hub.proxy import issue_dispatch_proxy_token, revoke_dispatch_token, sync_revoked_tokens_to_store
from hub.proxy_store import ProxyStoreUnavailableError
from hub.schemas import NodeSpec, RunCreateRequest, WorkflowTemplateCreate
from runner.adapters.stub import StubAdapter
from runner.config import RunnerSettings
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
        deadline = time.time() + 10.0
        while not self.server.started and time.time() < deadline:
            time.sleep(0.02)
        if not self.server.started:
            raise RuntimeError("Uvicorn server failed to start")

    def stop(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=5.0)


def _create_fake_upstream(
    *,
    omit_usage: bool = False,
    reject_stream_options: bool = False,
    slow_chunks: int = 0,
    chunk_delay: float = 0.08,
) -> tuple[FastAPI, list[dict[str, Any]]]:
    upstream = FastAPI()
    seen_requests: list[dict[str, Any]] = []

    @upstream.post("/v1/chat/completions")
    async def chat(request: Request):
        body = await request.json()
        seen_requests.append(
            {
                "auth": request.headers.get("authorization", ""),
                "body": body,
            }
        )
        if reject_stream_options and "stream_options" in body:
            return JSONResponse(status_code=400, content={"error": "Unsupported parameter: stream_options"})

        if body.get("stream"):
            async def gen():
                count = slow_chunks if slow_chunks > 0 else 3
                for i in range(count):
                    if slow_chunks > 0:
                        await asyncio.sleep(chunk_delay)
                    chunk = {
                        "id": "chatcmpl-1",
                        "choices": [{"index": 0, "delta": {"content": f"tok{i} "}}],
                    }
                    yield f"data: {json.dumps(chunk)}\n\n"
                if not omit_usage and slow_chunks == 0:
                    yield f"data: {json.dumps({'choices': [], 'usage': {'prompt_tokens': 12, 'completion_tokens': 8, 'total_tokens': 20}})}\n\n"
                yield "data: [DONE]\n\n"

            return StreamingResponse(gen(), media_type="text/event-stream")

        resp: dict[str, Any] = {
            "id": "chatcmpl-nonstream",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "hello world"}}],
        }
        if not omit_usage:
            resp["usage"] = {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
        return JSONResponse(content=resp)

    return upstream, seen_requests


async def test_proxy_metering_budget_revocation_and_fail_closed(tmp_path) -> None:
    upstream_app, seen = _create_fake_upstream(omit_usage=False, reject_stream_options=True)
    up_port = _free_port()
    up_srv = _LiveServer(upstream_app, up_port)
    up_srv.start()

    try:
        cfg = HubSettings(
            database_url=f"sqlite+aiosqlite:///{tmp_path / 'proxy.db'}",
            workspace_root=str(tmp_path / "ws"),
            upstream_openai_base_url=f"http://127.0.0.1:{up_port}/v1",
            upstream_openai_api_key="sk-real-secret-upstream",
            upstream_default_model="gpt-test",
        )
        app = create_app(cfg)
        async with app.router.lifespan_context(app):
            ctx = app.state.ctx
            # 1. Streaming injection & 400 fallback + usage accounting
            tok1 = await issue_dispatch_proxy_token(
                ctx,
                dispatch_id="dsp_p1",
                run_id="run_p1",
                node_id="node_p1",
                max_tokens=100,
                max_requests=2,
            )
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://hub") as client:
                async with client.stream(
                    "POST",
                    "/proxy/v1/chat/completions",
                    headers={"Authorization": f"Bearer {tok1}"},
                    json={"messages": [{"role": "user", "content": "hi"}], "stream": True},
                ) as resp:
                    assert resp.status_code == 200
                    body_text = (await resp.aread()).decode("utf-8")
                    assert "tok0" in body_text
                    assert "[DONE]" in body_text

                # Upstream saw stream_options first (rejected 400), then retried cleanly with real key
                assert len(seen) == 2
                assert seen[0]["auth"] == "Bearer sk-real-secret-upstream"
                assert "stream_options" in seen[0]["body"]
                assert "stream_options" not in seen[1]["body"]

                # 2nd request exceeds max_requests on 3rd call
                r2 = await client.post(
                    "/proxy/v1/chat/completions",
                    headers={"Authorization": f"Bearer {tok1}"},
                    json={"messages": [{"role": "user", "content": "second"}], "stream": False},
                )
                assert r2.status_code == 200
                r3 = await client.post(
                    "/proxy/v1/chat/completions",
                    headers={"Authorization": f"Bearer {tok1}"},
                    json={"messages": [{"role": "user", "content": "third"}], "stream": False},
                )
                assert r3.status_code == 403
                assert r3.json()["error"]["code"] == "BUDGET_EXCEEDED"

                # Revoke token -> 401
                await revoke_dispatch_token(ctx, "dsp_p1", reason="done")
                r4 = await client.post(
                    "/proxy/v1/chat/completions",
                    headers={"Authorization": f"Bearer {tok1}"},
                    json={"messages": [{"role": "user", "content": "after"}], "stream": False},
                )
                assert r4.status_code == 401

                # Fail-closed 503 when store raises ProxyStoreUnavailableError
                orig_check = ctx.proxy_store.check_and_reserve_request

                async def _down(_h):
                    raise ProxyStoreUnavailableError("redis down")

                ctx.proxy_store.check_and_reserve_request = _down
                r503 = await client.post(
                    "/proxy/v1/chat/completions",
                    headers={"Authorization": f"Bearer {tok1}"},
                    json={"messages": [{"role": "user", "content": "failclosed"}]},
                )
                assert r503.status_code == 503
                ctx.proxy_store.check_and_reserve_request = orig_check
    finally:
        up_srv.stop()


async def test_proxy_char_estimation_and_mid_stream_revocation(tmp_path) -> None:
    upstream_app, _ = _create_fake_upstream(omit_usage=True, slow_chunks=15, chunk_delay=0.06)
    up_port = _free_port()
    up_srv = _LiveServer(upstream_app, up_port)
    up_srv.start()

    try:
        cfg = HubSettings(
            database_url=f"sqlite+aiosqlite:///{tmp_path / 'midstream.db'}",
            workspace_root=str(tmp_path / "ws"),
            upstream_openai_base_url=f"http://127.0.0.1:{up_port}/v1",
            upstream_openai_api_key="sk-upstream",
        )
        app = create_app(cfg)
        hub_port = _free_port()
        hub_srv = _LiveServer(app, hub_port)
        hub_srv.start()
        try:
            async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{hub_port}", timeout=10.0) as client:
                ctx = app.state.ctx
                tok = await issue_dispatch_proxy_token(
                    ctx,
                    dispatch_id="dsp_mid",
                    run_id="run_mid",
                    node_id="node_mid",
                    max_tokens=50000,
                    max_requests=10,
                )

                chunks_seen = 0

                async def _revoke_soon():
                    await asyncio.sleep(0.18)
                    await revoke_dispatch_token(ctx, "dsp_mid", reason="mid_stream_test")

                rev_task = asyncio.create_task(_revoke_soon())
                async with client.stream(
                    "POST",
                    "/proxy/v1/chat/completions",
                    headers={"Authorization": f"Bearer {tok}"},
                    json={"messages": [{"role": "user", "content": "stream long"}], "stream": True},
                ) as resp:
                    assert resp.status_code == 200
                    async for line in resp.aiter_lines():
                        if line.startswith("data: ") and "tok" in line:
                            chunks_seen += 1
                await rev_task
                assert 1 <= chunks_seen < 15
                assert ctx.metrics.get_value("relaygate_proxy_revoked_mid_stream_total") >= 1
                assert ctx.metrics.get_value("relaygate_proxy_tokens_total", kind="estimated") >= 1
        finally:
            hub_srv.stop()
    finally:
        up_srv.stop()


async def test_idempotent_event_ingestion_idempotency_key_and_readyz_degraded(tmp_path) -> None:
    cfg = HubSettings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'idem.db'}",
        workspace_root=str(tmp_path / "ws"),
    )
    app = create_app(cfg)
    async with app.router.lifespan_context(app):
        ctx = app.state.ctx
        repo = EventRepository(ctx.db)

        async with ctx.db.session() as session:
            # 1. Insert seq 1, 2, then duplicate 2 + gap 4 -> ack_seq must be 2, then fill 3 -> ack_seq=4
            ins1, ack1 = await repo.ingest_runner_events(
                session,
                dispatch_id="dsp_idem",
                run_id="run_1",
                node_id="node_1",
                fencing_token=1,
                events=[
                    {"seq": 1, "event_type": "node.text_delta", "payload": {"d": "a"}},
                    {"seq": 2, "event_type": "node.text_delta", "payload": {"d": "b"}},
                ],
            )
            assert len(ins1) == 2 and ack1 == 2

            ins2, ack2 = await repo.ingest_runner_events(
                session,
                dispatch_id="dsp_idem",
                run_id="run_1",
                node_id="node_1",
                fencing_token=1,
                events=[
                    {"seq": 2, "event_type": "node.text_delta", "payload": {"d": "b"}},
                    {"seq": 4, "event_type": "node.text_delta", "payload": {"d": "d"}},
                ],
            )
            assert len(ins2) == 1 and ack2 == 2

            ins3, ack3 = await repo.ingest_runner_events(
                session,
                dispatch_id="dsp_idem",
                run_id="run_1",
                node_id="node_1",
                fencing_token=1,
                events=[{"seq": 3, "event_type": "node.text_delta", "payload": {"d": "c"}}],
            )
            assert len(ins3) == 1 and ack3 == 4

            total_rows = list(
                (await session.scalars(select(RunEvent).where(RunEvent.dispatch_id == "dsp_idem"))).all()
            )
            assert [r.seq for r in total_rows] == [1, 2, 3, 4]

        # 2. Idempotency-Key & /readyz degraded checks
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://hub") as client:
            headers = {"Idempotency-Key": "req-key-1"}
            r_a = await client.post("/api/runs", headers=headers, json={"objective": "Same obj"})
            assert r_a.status_code == 201
            r_b = await client.post("/api/runs", headers=headers, json={"objective": "Same obj"})
            assert r_b.status_code == 201
            assert r_a.json()["id"] == r_b.json()["id"]

            r_conflict = await client.post("/api/runs", headers=headers, json={"objective": "Different"})
            assert r_conflict.status_code == 409

            # Simulate Redis degraded while DB is ok -> /readyz must return 200 with status='degraded'
            orig_health = ctx.event_bus.health

            async def _degraded():
                return "degraded"

            ctx.event_bus.health = _degraded
            r_deg = await client.get("/readyz")
            assert r_deg.status_code == 200
            assert r_deg.json()["status"] == "degraded"
            assert r_deg.json()["components"]["db"] == "ok"
            assert r_deg.json()["components"]["redis"] == "degraded"
            ctx.event_bus.health = orig_health

            # Simulate DB down -> 503
            orig_db_health = ctx.db.check_health

            async def _db_down():
                return False

            ctx.db.check_health = _db_down
            r_down = await client.get("/readyz")
            assert r_down.status_code == 503
            ctx.db.check_health = orig_db_health


async def test_live_runner_spool_disconnect_ack_loss_and_claim(tmp_path) -> None:
    port = _free_port()
    cfg = HubSettings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'live.db'}",
        workspace_root=str(tmp_path / "ws"),
        poll_interval_sec=0.1,
        lease_ttl_sec=1.0,
        lease_grace_sec=0.2,
        sse_reconcile_interval_sec=0.2,
    )
    app = create_app(cfg)
    srv = _LiveServer(app, port)
    srv.start()

    runner_settings = RunnerSettings(
        runner_hub_url=f"ws://127.0.0.1:{port}/ws/runners",
        runner_id="runner-p2-1",
        runner_data_dir=str(tmp_path / "runner_data"),
        runner_harnesses="stub",
        runner_heartbeat_sec=0.4,
    )
    runner = RunnerClient(
        runner_settings,
        adapter_factory=lambda _h: StubAdapter(chunk_delay_sec=0.12, total_chunks=6),
    )
    runner_task = asyncio.create_task(runner.start_forever())

    try:
        await runner.wait_connected(timeout=8.0)
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=15.0) as client:
            # Create simple 2-node template: draft -> review using stub
            tpl_resp = await client.post(
                "/api/templates",
                json=WorkflowTemplateCreate(
                    name="stub-flow",
                    version=1,
                    nodes=[
                        NodeSpec(key="draft", type="agent", name="Draft", harness="stub"),
                        NodeSpec(key="review", type="review", name="Review", depends_on=["draft"], harness="stub"),
                    ],
                ).model_dump(mode="json"),
            )
            assert tpl_resp.status_code == 201

            run_resp = await client.post(
                "/api/runs",
                json=RunCreateRequest(
                    template_name="stub-flow",
                    template_version=1,
                    objective="Phase 2 live stub drill",
                    harness_overrides={"draft": "stub", "review": "stub"},
                ).model_dump(mode="json"),
            )
            assert run_resp.status_code == 201
            run_id = run_resp.json()["id"]

            # Drop ACK on first event AND force-disconnect mid-draft!
            runner.drop_next_ack = True
            disconnected_once = False

            def _on_sent(_dsp_id: str, seq: int) -> None:
                nonlocal disconnected_once
                if seq == 2 and not disconnected_once:
                    disconnected_once = True
                    asyncio.create_task(runner.force_disconnect())

            runner.on_event_sent = _on_sent

            # Wait for run completion across disconnect + reconnect + claim
            deadline = time.time() + 15.0
            final_state = ""
            while time.time() < deadline:
                r = await client.get(f"/api/runs/{run_id}")
                final_state = r.json()["state"]
                if final_state in {"succeeded", "failed", "blocked"}:
                    break
                await asyncio.sleep(0.15)

            assert final_state == "succeeded"
            assert disconnected_once
            assert all(cnt == 1 for cnt in runner.execution_counts.values())
            metrics_text = (await client.get("/metrics")).text
            assert "relaygate_spool_replayed_frames_total" in metrics_text

            # Verify zero duplicate (dispatch_id, seq) rows in DB
            async with app.state.ctx.db.session() as session:
                events = list(
                    (
                        await session.scalars(
                            select(RunEvent).where(RunEvent.run_id == run_id, RunEvent.is_stale.is_(False))
                        )
                    ).all()
                )
                pairs = [(e.dispatch_id, e.seq) for e in events]
                assert len(pairs) == len(set(pairs))
    finally:
        await runner.close()
        runner_task.cancel()
        try:
            await runner_task
        except asyncio.CancelledError:
            pass
        srv.stop()


async def test_proxy_revoke_survives_store_outage_and_syncs(tmp_path) -> None:
    upstream_app, _ = _create_fake_upstream()
    up_port = _free_port()
    up_srv = _LiveServer(upstream_app, up_port)
    up_srv.start()

    try:
        cfg = HubSettings(
            database_url=f"sqlite+aiosqlite:///{tmp_path / 'outage.db'}",
            workspace_root=str(tmp_path / "ws"),
            upstream_openai_base_url=f"http://127.0.0.1:{up_port}/v1",
            upstream_openai_api_key="sk-outage-upstream",
        )
        app = create_app(cfg)
        async with app.router.lifespan_context(app):
            ctx = app.state.ctx
            tok1 = await issue_dispatch_proxy_token(
                ctx, dispatch_id="dsp_out1", run_id="run_out", node_id="n1", max_tokens=5000, max_requests=10
            )
            tok2 = await issue_dispatch_proxy_token(
                ctx, dispatch_id="dsp_out2", run_id="run_out", node_id="n2", max_tokens=5000, max_requests=10
            )

            orig_revoke = ctx.proxy_store.revoke_token

            async def _store_down(_h: str, _r: str = "revoked"):
                raise ProxyStoreUnavailableError("redis transient outage")

            ctx.proxy_store.revoke_token = _store_down
            await revoke_dispatch_token(ctx, "dsp_out1", reason="outage_revoke_1")
            await revoke_dispatch_token(ctx, "dsp_out2", reason="outage_revoke_2")
            ctx.proxy_store.revoke_token = orig_revoke

            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://hub") as client:
                # Secondary DB revocation check blocks tok1 even though store missed revoke during outage!
                resp = await client.post(
                    "/proxy/v1/chat/completions",
                    headers={"Authorization": f"Bearer {tok1}"},
                    json={"messages": [{"role": "user", "content": "hi"}]},
                )
                assert resp.status_code == 401
                assert resp.json()["error"]["code"] == "TOKEN_REVOKED"

            # Background reconciliation heals tok2 in ProxyTokenStore so streaming checks reject it too
            synced = await sync_revoked_tokens_to_store(ctx)
            assert synced >= 1
            from hub.proxy_store import hash_proxy_token

            alive2 = await ctx.proxy_store.check_stream_alive(hash_proxy_token(tok2), 0)
            assert alive2.ok is False and alive2.code == "TOKEN_REVOKED"
    finally:
        up_srv.stop()


async def test_unknown_event_batch_quarantined_and_fanout_continues_during_waiting_human(tmp_path) -> None:
    port = _free_port()
    cfg = HubSettings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'fanout.db'}",
        workspace_root=str(tmp_path / "ws"),
        poll_interval_sec=0.08,
    )
    app = create_app(cfg)
    srv = _LiveServer(app, port)
    srv.start()

    r_cfg = RunnerSettings(
        runner_hub_url=f"ws://127.0.0.1:{port}/ws/runners",
        runner_id="runner-m10-m17",
        runner_data_dir=str(tmp_path / "rdata"),
        runner_harnesses="mock",
    )
    # Use default executor_fn (M10: exercises execute_dispatch_node directly!)
    runner = RunnerClient(r_cfg)
    runner_task = asyncio.create_task(runner.start_forever())

    try:
        await runner.wait_connected(timeout=8.0)
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=15.0) as client:
            tpl_resp = await client.post(
                "/api/templates",
                json=WorkflowTemplateCreate(
                    name="fanout-approval-parallel",
                    version=1,
                    nodes=[
                        NodeSpec(key="a_work", type="agent", name="AWork", workdir_subdir="dir_a"),
                        NodeSpec(
                            key="a_signoff",
                            type="approval",
                            name="ASignoff",
                            depends_on=["a_work"],
                            workdir_subdir="dir_a",
                            rework_target="a_work",
                        ),
                        NodeSpec(key="b_work", type="agent", name="BWork", workdir_subdir="dir_b"),
                        NodeSpec(
                            key="b_verify",
                            type="verify",
                            name="BVerify",
                            depends_on=["b_work"],
                            workdir_subdir="dir_b",
                            commands=["python3 -c \"print('FANOUT_VERIFY_OK')\""],
                        ),
                    ],
                ).model_dump(mode="json"),
            )
            assert tpl_resp.status_code == 201

            run_resp = await client.post(
                "/api/runs",
                json=RunCreateRequest(
                    template_name="fanout-approval-parallel",
                    template_version=1,
                    objective="Fanout while branch A waiting_human",
                    draft_harness="mock",
                    node_scenario_overrides={"a_work": "pass", "b_work": "slow"},
                ).model_dump(mode="json"),
            )
            assert run_resp.status_code == 201
            run_id = run_resp.json()["id"]

            # Branch A reaches waiting_human first; Branch B must NOT get stuck and must still finish b_verify!
            deadline = time.time() + 15.0
            detail: dict[str, Any] = {}
            while time.time() < deadline:
                detail = (await client.get(f"/api/runs/{run_id}")).json()
                b_ver = next(n for n in detail["nodes"] if n["node_key"] == "b_verify")
                if detail["state"] == "waiting_human" and b_ver["state"] == "succeeded":
                    break
                await asyncio.sleep(0.1)
            assert detail["state"] == "waiting_human"
            assert next(n for n in detail["nodes"] if n["node_key"] == "b_verify")["state"] == "succeeded"

            # Approve Branch A -> whole run succeeds
            app_resp = await client.post(
                f"/api/runs/{run_id}/nodes/a_signoff/approve",
                headers={"Idempotency-Key": f"m17-app-{run_id}"},
                json={"reason": "OK"},
            )
            assert app_resp.status_code == 200
            assert app_resp.json()["state"] == "succeeded"

            # B2: verify event.batch on unclaimed 'unknown' node records is_stale=True and does not leak to SSE query
            ctx = app.state.ctx
            async with ctx.db.session() as session:
                run_u, nodes_u = await engine.create_run(
                    session, RunCreateRequest(objective="Unknown stale batch"), ctx.settings.resolved_workspace_root
                )
                draft_u = next(n for n in nodes_u if n.node_key == "draft")
                dsp_u = await engine.allocate_dispatch(session, run_u, draft_u, "runner-m10-m17", 30.0)
                assert dsp_u is not None
                await engine.expire_stale_leases(
                    session, grace_sec=5.0, now=utcnow() + timedelta(seconds=60)
                )

            conn = ctx.runner_hub._runners["runner-m10-m17"]
            await ctx.runner_hub._handle_event_batch(
                conn,
                {
                    "op": "event.batch",
                    "dispatch_id": dsp_u.id,
                    "fencing_token": dsp_u.fencing_token,
                    "events": [{"seq": 1, "event_type": "node.text_delta", "payload": {"delta": "orphan"}}],
                },
            )
            async with ctx.db.session() as session:
                repo = EventRepository(ctx.db)
                live_events = await repo.fetch_events_after(session, run_u.id, 0)
                assert live_events == []
                stale_rows = list(
                    (
                        await session.scalars(
                            select(RunEvent).where(RunEvent.dispatch_id == dsp_u.id, RunEvent.is_stale.is_(True))
                        )
                    ).all()
                )
                assert len(stale_rows) == 1
    finally:
        await runner.close()
        runner_task.cancel()
        try:
            await runner_task
        except asyncio.CancelledError:
            pass
        srv.stop()
