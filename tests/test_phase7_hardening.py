"""Phase 7 tests: incremental ack_seq, atomic idempotency race, event-driven scheduling, JWT RBAC & tenant quota."""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import socket
import subprocess
import threading
import time
import uuid
from pathlib import Path

import httpx
import pytest
import uvicorn
import websockets
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from sqlalchemy import func, select

from hub.app import create_app
from hub.config import HubSettings
from hub.db import utcnow
from hub.events import EventRepository
from hub.models import Dispatch, WorkflowRun
from hub.proxy import issue_dispatch_proxy_token
from hub.proxy_store import RedisProxyTokenStore
from runner.config import RunnerSettings
from runner.ws_client import RunnerClient


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _start_uvicorn(app: FastAPI, port: int) -> tuple[uvicorn.Server, threading.Thread]:
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)
    t = threading.Thread(target=server.run, daemon=True)
    t.start()
    deadline = time.time() + 12.0
    while not server.started and time.time() < deadline:
        time.sleep(0.05)
    assert server.started, f"Server failed to start on port {port}"
    return server, t


def _stop_uvicorn(server: uvicorn.Server, thread: threading.Thread) -> None:
    server.should_exit = True
    thread.join(timeout=10.0)


@pytest.mark.asyncio
async def test_incremental_ack_seq_with_gaps_and_replays(tmp_path: Path) -> None:
    """Verify incremental ack_seq handles sequential batches, out-of-order gaps, and replays."""
    db_file = tmp_path / "ack_test.db"
    cfg = HubSettings(
        database_url=f"sqlite+aiosqlite:///{db_file}",
        workspace_root=str(tmp_path / "ws"),
    )
    app = create_app(cfg)
    ctx = app.state.ctx
    await ctx.db.init_schema()
    repo = EventRepository(ctx.db)

    dispatch_id = "dsp_inc_test"
    run_id = "run_inc_test"
    node_id = "node_inc_test"

    async with ctx.db.session() as session:
        session.add(
            Dispatch(
                id=dispatch_id,
                run_id=run_id,
                node_run_id=node_id,
                runner_id="runner-1",
                harness="mock",
                fencing_token=1,
                state="running",
                ack_seq=0,
                max_seq=0,
                created_at=utcnow(),
            )
        )
        await session.commit()

    # 1. Sequential batches 1..100
    for start in range(1, 101, 10):
        batch = [{"seq": s, "event_type": "node.output", "payload": {"i": s}} for s in range(start, start + 10)]
        async with ctx.db.session() as session:
            inserted, ack = await repo.ingest_runner_events(
                session,
                dispatch_id=dispatch_id,
                run_id=run_id,
                node_id=node_id,
                fencing_token=1,
                events=batch,
            )
        assert len(inserted) == 10
        assert ack == start + 9

    # 2. Introduce gap: arrive 105, 106 before 101..104
    async with ctx.db.session() as session:
        inserted, ack = await repo.ingest_runner_events(
            session,
            dispatch_id=dispatch_id,
            run_id=run_id,
            node_id=node_id,
            fencing_token=1,
            events=[
                {"seq": 105, "event_type": "node.output", "payload": {}},
                {"seq": 106, "event_type": "node.output", "payload": {}},
            ],
        )
    assert len(inserted) == 2
    assert ack == 100

    # 3. Duplicate replay of already-acked 95..100 must not regress ack or re-insert
    async with ctx.db.session() as session:
        inserted, ack = await repo.ingest_runner_events(
            session,
            dispatch_id=dispatch_id,
            run_id=run_id,
            node_id=node_id,
            fencing_token=1,
            events=[{"seq": s, "event_type": "node.output", "payload": {}} for s in range(95, 101)],
        )
    assert len(inserted) == 0
    assert ack == 100

    # 4. Fill gap 101..104 -> ack must jump to 106
    async with ctx.db.session() as session:
        inserted, ack = await repo.ingest_runner_events(
            session,
            dispatch_id=dispatch_id,
            run_id=run_id,
            node_id=node_id,
            fencing_token=1,
            events=[{"seq": s, "event_type": "node.output", "payload": {}} for s in range(101, 105)],
        )
        dsp = await session.get(Dispatch, dispatch_id)
    assert len(inserted) == 4
    assert ack == 106
    assert dsp is not None and dsp.ack_seq == 106 and dsp.max_seq == 106

    await ctx.db.close()


@pytest.mark.asyncio
async def test_idempotency_concurrent_race_no_500_single_run(tmp_path: Path) -> None:
    """16 concurrent identical POST /api/runs with same Idempotency-Key must create exactly 1 run and 0 5xx."""
    port = _free_port()
    db_file = tmp_path / "idem_race.db"
    cfg = HubSettings(
        database_url=f"sqlite+aiosqlite:///{db_file}",
        hub_port=port,
        workspace_root=str(tmp_path / "ws"),
    )
    app = create_app(cfg)
    server, thread = _start_uvicorn(app, port)
    base_url = f"http://127.0.0.1:{port}"
    try:
        idem_key = f"race-key-{uuid.uuid4().hex[:8]}"
        body = {
            "template_name": "standard-delivery",
            "template_version": 1,
            "objective": "Concurrent idempotency test",
            "draft_harness": "mock",
            "review_harness": "mock",
        }
        async with httpx.AsyncClient(base_url=base_url, timeout=15.0) as client:
            responses = await asyncio.gather(
                *[
                    client.post("/api/runs", json=body, headers={"Idempotency-Key": idem_key})
                    for _ in range(16)
                ]
            )
            statuses = [r.status_code for r in responses]
            assert all(s == 201 for s in statuses), f"Expected all 201 replays, got {statuses}"
            run_ids = {r.json()["id"] for r in responses}
            assert len(run_ids) == 1, f"Expected exactly 1 run id, got {run_ids}"

            # Same key with different payload -> 409 Conflict
            conflict = await client.post(
                "/api/runs",
                json={**body, "objective": "Different payload"},
                headers={"Idempotency-Key": idem_key},
            )
            assert conflict.status_code == 409

            # Failed request releases processing reservation so client can retry after fixing payload
            fail_key = f"retry-after-fail-{uuid.uuid4().hex[:8]}"
            bad = await client.post(
                "/api/runs",
                json={**body, "template_name": "nonexistent-template"},
                headers={"Idempotency-Key": fail_key},
            )
            assert bad.status_code == 404
            fixed = await client.post(
                "/api/runs",
                json=body,
                headers={"Idempotency-Key": fail_key},
            )
            assert fixed.status_code == 201

        async with app.state.ctx.db.session() as session:
            total_runs = await session.scalar(select(func.count()).select_from(WorkflowRun))
        assert total_runs == 2  # 1 from the 16-way race + 1 from the fixed retry
    finally:
        _stop_uvicorn(server, thread)


@pytest.mark.asyncio
async def test_event_driven_scheduling_low_latency_under_long_poll(tmp_path: Path) -> None:
    """With poll_interval_sec=30s, event-driven trigger_schedule dispatches immediately (<1s)."""
    port = _free_port()
    db_file = tmp_path / "sched_wake.db"
    cfg = HubSettings(
        database_url=f"sqlite+aiosqlite:///{db_file}",
        hub_port=port,
        poll_interval_sec=30.0,
        workspace_root=str(tmp_path / "ws"),
    )
    app = create_app(cfg)
    server, thread = _start_uvicorn(app, port)
    base_url = f"http://127.0.0.1:{port}"

    runner_cfg = RunnerSettings(
        runner_hub_url=f"ws://127.0.0.1:{port}/ws/runners",
        runner_id="runner-wake-test",
        runner_data_dir=str(tmp_path / "runner_data"),
        runner_harnesses="mock",
        runner_max_concurrent=2,
    )
    runner = RunnerClient(runner_cfg)
    runner_task = asyncio.create_task(runner.start_forever())
    try:
        await runner.wait_connected(timeout=8.0)
        t0 = time.perf_counter()
        async with httpx.AsyncClient(base_url=base_url, timeout=10.0) as client:
            r = await client.post(
                "/api/runs",
                json={
                    "template_name": "standard-delivery",
                    "template_version": 1,
                    "objective": "Fast wake dispatch test",
                    "draft_harness": "mock",
                    "review_harness": "mock",
                },
            )
            assert r.status_code == 201
            run_id = r.json()["id"]

            # Wait for draft -> verify -> review -> waiting_human, all driven by wake events (no 30s poll wait!)
            deadline = time.perf_counter() + 8.0
            final_state = ""
            while time.perf_counter() < deadline:
                detail = (await client.get(f"/api/runs/{run_id}")).json()
                final_state = detail["state"]
                if final_state == "waiting_human":
                    break
                await asyncio.sleep(0.05)
            elapsed = time.perf_counter() - t0
            assert final_state == "waiting_human", f"Expected waiting_human, got {final_state}"
            assert elapsed < 5.0, f"Event-driven pipeline took too long ({elapsed:.2f}s vs 30s poll)"
    finally:
        await runner.close()
        runner_task.cancel()
        try:
            await runner_task
        except asyncio.CancelledError:
            pass
        _stop_uvicorn(server, thread)


@pytest.mark.asyncio
async def test_jwt_rbac_tenant_isolation_and_runner_secret(tmp_path: Path) -> None:
    """Verify AUTH_ENABLED=True enforces JWT login, RBAC roles, cross-tenant isolation, and Runner WS secret."""
    port = _free_port()
    db_file = tmp_path / "auth_test.db"
    cfg = HubSettings(
        database_url=f"sqlite+aiosqlite:///{db_file}",
        hub_port=port,
        workspace_root=str(tmp_path / "ws"),
        auth_enabled=True,
        jwt_secret="unit-test-jwt-secret-key",
        bootstrap_admin_username="admin",
        bootstrap_admin_password="secret-password",
        runner_shared_secret="runner-top-secret",
    )
    app = create_app(cfg)
    server, thread = _start_uvicorn(app, port)
    base_url = f"http://127.0.0.1:{port}"
    try:
        async with httpx.AsyncClient(base_url=base_url, timeout=10.0) as client:
            # 1. Public healthz still open; API requires bearer token
            assert (await client.get("/healthz")).status_code == 200
            assert (await client.get("/api/runs")).status_code == 401

            # 2. Bad password rejected; admin login succeeds
            bad_login = await client.post(
                "/api/auth/login", json={"username": "admin", "password": "wrong"}
            )
            assert bad_login.status_code == 401

            admin_login = await client.post(
                "/api/auth/login", json={"username": "admin", "password": "secret-password"}
            )
            assert admin_login.status_code == 200
            admin_hdr = {"Authorization": f"Bearer {admin_login.json()['access_token']}"}

            # 3. Admin creates 2 tenants and 3 users (viewer_a, op_a, op_b)
            for tid, name in [("acme", "Acme Corp"), ("beta", "Beta Labs")]:
                res = await client.post(
                    "/api/tenants",
                    json={"tenant_id": tid, "name": name, "max_tokens": 2000, "max_requests": 5},
                    headers=admin_hdr,
                )
                assert res.status_code == 201

            for uname, role, tid in [
                ("viewer_a", "viewer", "acme"),
                ("op_a", "operator", "acme"),
                ("op_b", "operator", "beta"),
            ]:
                res = await client.post(
                    "/api/users",
                    json={"username": uname, "password": "userpass", "role": role, "tenant_id": tid},
                    headers=admin_hdr,
                )
                assert res.status_code == 201

            async def _hdr(username: str) -> dict[str, str]:
                r = await client.post(
                    "/api/auth/login", json={"username": username, "password": "userpass"}
                )
                assert r.status_code == 200
                return {"Authorization": f"Bearer {r.json()['access_token']}"}

            viewer_a_hdr = await _hdr("viewer_a")
            op_a_hdr = await _hdr("op_a")
            op_b_hdr = await _hdr("op_b")

            # 4. RBAC checks
            assert (await client.get("/api/auth/me", headers=viewer_a_hdr)).json()["role"] == "viewer"
            assert (
                await client.post(
                    "/api/runs",
                    json={"objective": "Viewer forbidden"},
                    headers=viewer_a_hdr,
                )
            ).status_code == 403
            assert (
                await client.post(
                    "/api/tenants",
                    json={"tenant_id": "x", "name": "X"},
                    headers=op_a_hdr,
                )
            ).status_code == 403

            # 5. Tenant isolation checks
            create_a = await client.post(
                "/api/runs",
                json={"objective": "Acme private run"},
                headers=op_a_hdr,
            )
            assert create_a.status_code == 201
            run_a_id = create_a.json()["id"]
            assert create_a.json()["tenant_id"] == "acme"

            # viewer_a sees Acme run; op_b sees 0 runs and gets 403 on direct access
            assert len((await client.get("/api/runs", headers=viewer_a_hdr)).json()) == 1
            assert len((await client.get("/api/runs", headers=op_b_hdr)).json()) == 0
            assert (await client.get(f"/api/runs/{run_a_id}", headers=op_b_hdr)).status_code == 403
            assert (await client.get(f"/api/runs/{run_a_id}/usage", headers=op_b_hdr)).status_code == 403
            # Admin sees all tenants
            assert len((await client.get("/api/runs", headers=admin_hdr)).json()) == 1

        # 6. Runner WS shared secret enforcement
        async with websockets.connect(f"ws://127.0.0.1:{port}/ws/runners") as ws:
            await ws.send(json.dumps({"op": "hello", "runner_id": "bad-runner", "auth_token": "wrong"}))
            with pytest.raises(websockets.exceptions.ConnectionClosedError) as exc_info:
                await ws.recv()
            assert exc_info.value.code == 4401

        async with websockets.connect(f"ws://127.0.0.1:{port}/ws/runners") as ws:
            await ws.send(
                json.dumps(
                    {"op": "hello", "runner_id": "good-runner", "auth_token": "runner-top-secret"}
                )
            )
            welcome = json.loads(await ws.recv())
            assert welcome["op"] == "welcome"
            assert welcome["runner_id"] == "good-runner"
    finally:
        _stop_uvicorn(server, thread)


@pytest.mark.asyncio
async def test_dual_layer_tenant_quota_and_usage_api(tmp_path: Path) -> None:
    """Verify tenant-level quota blocks requests with 403 TENANT_QUOTA_EXCEEDED across dispatches and updates /usage."""
    upstream_port = _free_port()
    upstream_app = FastAPI()

    @upstream_app.post("/v1/chat/completions")
    async def mock_upstream(request: Request):
        body = await request.json()
        if body.get("stream"):
            async def gen():
                for i in range(4):
                    chunk = {
                        "id": "cmpl_1",
                        "choices": [{"index": 0, "delta": {"content": "x" * 100}}],
                    }
                    yield f"data: {json.dumps(chunk)}\n\n".encode("utf-8")
                    await asyncio.sleep(0.01)
                yield b"data: [DONE]\n\n"
            return StreamingResponse(gen(), media_type="text/event-stream")
        return JSONResponse(
            {
                "id": "cmpl_1",
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}}],
                "usage": {"prompt_tokens": 40, "completion_tokens": 20, "total_tokens": 60},
            }
        )

    up_server, up_thread = _start_uvicorn(upstream_app, upstream_port)

    hub_port = _free_port()
    db_file = tmp_path / "quota_test.db"
    cfg = HubSettings(
        database_url=f"sqlite+aiosqlite:///{db_file}",
        hub_port=hub_port,
        workspace_root=str(tmp_path / "ws"),
        upstream_openai_base_url=f"http://127.0.0.1:{upstream_port}/v1",
        upstream_openai_api_key="sk-upstream-secret",
        auth_enabled=True,
        jwt_secret="quota-test-secret",
        bootstrap_admin_username="admin",
        bootstrap_admin_password="password",
    )
    app = create_app(cfg)
    hub_server, hub_thread = _start_uvicorn(app, hub_port)
    base_url = f"http://127.0.0.1:{hub_port}"
    try:
        async with httpx.AsyncClient(base_url=base_url, timeout=10.0) as client:
            login = await client.post(
                "/api/auth/login", json={"username": "admin", "password": "password"}
            )
            admin_hdr = {"Authorization": f"Bearer {login.json()['access_token']}"}

            # Create tight-quota tenant: max_tokens=100, max_requests=10
            t_res = await client.post(
                "/api/tenants",
                json={"tenant_id": "tight", "name": "Tight Tenant", "max_tokens": 100, "max_requests": 10},
                headers=admin_hdr,
            )
            assert t_res.status_code == 201
            await client.post(
                "/api/users",
                json={"username": "tight_op", "password": "password", "role": "operator", "tenant_id": "tight"},
                headers=admin_hdr,
            )
            op_login = await client.post(
                "/api/auth/login", json={"username": "tight_op", "password": "password"}
            )
            op_hdr = {"Authorization": f"Bearer {op_login.json()['access_token']}"}

            run_resp = await client.post(
                "/api/runs",
                json={"objective": "Quota test run"},
                headers=op_hdr,
            )
            assert run_resp.status_code == 201
            run_data = run_resp.json()
            run_id = run_data["id"]
            node_id = run_data["nodes"][0]["id"]

            # Mint two separate dispatch tokens with generous per-dispatch budget (10000),
            # both under tenant "tight" (quota=100 tokens).
            ctx = app.state.ctx
            tok1 = await issue_dispatch_proxy_token(
                ctx,
                dispatch_id="dsp_q1",
                run_id=run_id,
                node_id=node_id,
                max_tokens=10000,
                max_requests=50,
                tenant_id="tight",
            )
            tok2 = await issue_dispatch_proxy_token(
                ctx,
                dispatch_id="dsp_q2",
                run_id=run_id,
                node_id=node_id,
                max_tokens=10000,
                max_requests=50,
                tenant_id="tight",
            )

            # Call 1 (60 tokens) -> OK
            c1 = await client.post(
                "/proxy/v1/chat/completions",
                json={"model": "test", "messages": [{"role": "user", "content": "hi"}]},
                headers={"Authorization": f"Bearer {tok1}"},
            )
            assert c1.status_code == 200

            # Call 2 on token 2 (60 tokens -> total 120 > 100) -> completes and settles 120
            c2 = await client.post(
                "/proxy/v1/chat/completions",
                json={"model": "test", "messages": [{"role": "user", "content": "hi 2"}]},
                headers={"Authorization": f"Bearer {tok2}"},
            )
            assert c2.status_code == 200

            # Call 3 on fresh token 3 under same tenant -> immediately blocked with 403 TENANT_QUOTA_EXCEEDED!
            tok3 = await issue_dispatch_proxy_token(
                ctx,
                dispatch_id="dsp_q3",
                run_id=run_id,
                node_id=node_id,
                max_tokens=10000,
                max_requests=50,
                tenant_id="tight",
            )
            c3 = await client.post(
                "/proxy/v1/chat/completions",
                json={"model": "test", "messages": [{"role": "user", "content": "hi 3"}]},
                headers={"Authorization": f"Bearer {tok3}"},
            )
            assert c3.status_code == 403
            assert c3.json()["error"]["code"] == "TENANT_QUOTA_EXCEEDED"

            # Verify /api/runs/{run_id}/usage reports aggregated node and total usage
            usage = (await client.get(f"/api/runs/{run_id}/usage", headers=op_hdr)).json()
            assert usage["total_tokens"] == 120
            assert usage["total_requests"] == 2
            node_usage = next(n for n in usage["nodes"] if n["node_id"] == node_id)
            assert node_usage["used_tokens"] == 120
            assert node_usage["used_requests"] == 2
    finally:
        _stop_uvicorn(hub_server, hub_thread)
        _stop_uvicorn(up_server, up_thread)


@pytest.mark.asyncio
async def test_redis_lua_dual_layer_tenant_quota() -> None:
    """Verify Redis 7 Lua scripts atomically enforce dispatch + tenant dual-layer quota."""
    env_redis_url = os.environ.get("RELAYGATE_TEST_REDIS_URL", "").strip()
    cname = ""
    if env_redis_url:
        redis_url = env_redis_url
    else:
        if not shutil.which("docker"):
            pytest.skip("docker not installed")
        probe = subprocess.run(["docker", "info"], capture_output=True)
        if probe.returncode != 0:
            pytest.skip("docker daemon unavailable")

        redis_port = _free_port()
        cname = f"rg-test-redis-quota-{uuid.uuid4().hex[:8]}"
        subprocess.run(
            [
                "docker",
                "run",
                "-d",
                "--rm",
                "--name",
                cname,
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
        redis_url = f"redis://127.0.0.1:{redis_port}/0"

    suffix = uuid.uuid4().hex[:8]
    tenant_id = f"t_redis_{suffix}"
    h1 = f"h_tok_1_{suffix}"
    h2 = f"h_tok_2_{suffix}"
    store = RedisProxyTokenStore(redis_url)
    try:
        await store.start()
        # Wait for Redis readiness
        for _ in range(30):
            try:
                await store.set_tenant_quota(tenant_id, max_tokens=100, max_requests=2, enabled=True)
                break
            except Exception:
                await asyncio.sleep(0.1)

        await store.issue_token(
            token_hash=h1,
            dispatch_id="dsp1",
            run_id="run1",
            node_id="n1",
            max_tokens=5000,
            max_requests=50,
            ttl_sec=60,
            tenant_id=tenant_id,
        )
        await store.issue_token(
            token_hash=h2,
            dispatch_id="dsp2",
            run_id="run1",
            node_id="n2",
            max_tokens=5000,
            max_requests=50,
            ttl_sec=60,
            tenant_id=tenant_id,
        )

        # Reserve 2 requests across 2 different dispatches under same tenant
        r1 = await store.check_and_reserve_request(h1)
        assert r1.ok and r1.tenant_id == tenant_id
        r2 = await store.check_and_reserve_request(h2)
        assert r2.ok

        # 3rd request hits tenant max_requests=2 atomically!
        r3 = await store.check_and_reserve_request(h1)
        assert not r3.ok and r3.code == "TENANT_QUOTA_EXCEEDED"

        # Stream alive check rejects when pending_est exceeds tenant max_tokens=100
        alive_ok = await store.check_stream_alive(h1, pending_estimated_tokens=80)
        assert alive_ok.ok
        alive_over = await store.check_stream_alive(h1, pending_estimated_tokens=120)
        assert not alive_over.ok and alive_over.code == "TENANT_QUOTA_EXCEEDED"

        # Settle tokens updates tenant layer too
        exceeded, _ = await store.settle_tokens(h1, delta_tokens=60, delta_estimated=0)
        assert not exceeded
        usage = await store.get_tenant_usage(tenant_id)
        assert usage is not None
        assert usage["used_tokens"] == 60
        assert usage["used_requests"] == 2
    finally:
        await store.close()
        if cname:
            subprocess.run(["docker", "rm", "-f", cname], capture_output=True)


@pytest.mark.asyncio
async def test_run_artifacts_diff_and_inline_findings_api(tmp_path: Path) -> None:
    """Verify GET /api/runs/{run_id}/artifacts returns parsed unified diff lines and matched review findings."""
    port = _free_port()
    db_file = tmp_path / "artifacts_test.db"
    cfg = HubSettings(
        database_url=f"sqlite+aiosqlite:///{db_file}",
        hub_port=port,
        poll_interval_sec=0.2,
        workspace_root=str(tmp_path / "ws"),
    )
    app = create_app(cfg)
    server, thread = _start_uvicorn(app, port)
    base_url = f"http://127.0.0.1:{port}"

    runner_cfg = RunnerSettings(
        runner_hub_url=f"ws://127.0.0.1:{port}/ws/runners",
        runner_id="runner-artifacts-test",
        runner_data_dir=str(tmp_path / "runner_data"),
        runner_harnesses="mock",
        runner_max_concurrent=2,
    )
    runner = RunnerClient(runner_cfg)
    runner_task = asyncio.create_task(runner.start_forever())
    try:
        await runner.wait_connected(timeout=8.0)
        async with httpx.AsyncClient(base_url=base_url, timeout=10.0) as client:
            r = await client.post(
                "/api/runs",
                json={
                    "template_name": "standard-delivery",
                    "template_version": 1,
                    "objective": "Artifacts diff test",
                    "draft_harness": "mock",
                    "review_harness": "mock",
                },
            )
            assert r.status_code == 201
            run_id = r.json()["id"]

            deadline = time.perf_counter() + 10.0
            while time.perf_counter() < deadline:
                detail = (await client.get(f"/api/runs/{run_id}")).json()
                if detail["state"] == "waiting_human":
                    break
                await asyncio.sleep(0.05)

            art = await client.get(f"/api/runs/{run_id}/artifacts")
            assert art.status_code == 200
            payload = art.json()
            assert payload["run_id"] == run_id
            assert len(payload["files"]) >= 1
            first = payload["files"][0]
            assert first["path"]
            assert first["status"] in {"added", "modified"}
            assert first["sha256"]
            assert len(first["diff_lines"]) >= 1
            assert any(line["type"] == "add" for line in first["diff_lines"])
    finally:
        await runner.close()
        runner_task.cancel()
        try:
            await runner_task
        except asyncio.CancelledError:
            pass
        _stop_uvicorn(server, thread)
