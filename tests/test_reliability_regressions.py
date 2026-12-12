"""Deterministic interleavings for scheduling, late callbacks and post-commit recovery."""
import asyncio
from datetime import timedelta
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from sqlalchemy import select

from hub import engine, proxy
from hub.app import create_app
from hub.config import HubSettings
from hub.db import utcnow
from hub.events import EventRepository
from hub.models import Dispatch, NodeRun, ProxyTokenAudit, RunEvent, WorkflowRun
from hub.schemas import ActiveDispatchReport, NodeSpec, RunCreateRequest, WorkflowTemplateCreate
from runner.config import RunnerSettings
from runner.ws_client import RunnerClient
from tests.test_phase5_fault_drills import (
    _create_isolated_mysql_db,
    _drop_isolated_mysql_db,
    _free_port,
    _make_dummy_runner_conn,
    _prepare_parallel_review_ready_for_reviews,
    _start_hub_in_loop,
    _stop_hub_in_loop,
)


@pytest.fixture(params=["sqlite", "mysql8_redis7"])
async def app(tmp_path, request):
    url, redis = f"sqlite+aiosqlite:///{tmp_path / 'test.db'}", ""
    if request.param == "mysql8_redis7":
        url, redis, name, admin = await _create_isolated_mysql_db()
    try:
        application = create_app(HubSettings(
            _env_file=None, database_url=url, redis_url=redis,
            workspace_root=str(tmp_path / "ws"), log_level="ERROR",
        ))
        async with application.router.lifespan_context(application):
            hub = application.state.ctx.runner_hub
            await hub.close()  # Advance the scheduler explicitly at each fault boundary.
            hub.trigger_schedule = AsyncMock()
            yield application
    finally:
        if redis:
            await _drop_isolated_mysql_db(admin, name)


async def _create(ctx):
    async with ctx.db.session() as session:
        run, nodes = await engine.create_run(
            session, RunCreateRequest(template_name="parallel-review", objective="regression"),
            ctx.settings.resolved_workspace_root,
        )
        return run, {n.node_key: n for n in nodes}


async def _allocate(ctx, run, node):
    async with ctx.db.session() as session:
        dsp = await engine.allocate_dispatch(session, run, node, "worker", 30)
        assert dsp is not None
        return dsp


async def _result(ctx, dsp, verdict="pass"):
    conn = ctx.runner_hub._runners.get(dsp.runner_id) or _make_dummy_runner_conn(dsp.runner_id)
    await ctx.runner_hub._handle_job_result(conn, {
        "dispatch_id": dsp.id, "fencing_token": dsp.fencing_token, "status": "succeeded",
        "output": {"review_verdict": {"verdict": verdict, "summary": "review"}},
    })
    return conn.ws.sent


async def _expire(ctx):
    async with ctx.db.session() as session:
        await engine.expire_stale_leases(session, now=utcnow() + timedelta(minutes=2))


async def test_scheduler_rechecks_ready_snapshot_after_rework(app):
    ctx = app.state.ctx
    hub = ctx.runner_hub
    run, nodes = await _create(ctx)
    for key in ("draft", "verify"):
        await _result(ctx, await _allocate(ctx, run, nodes[key]))
    logic = await _allocate(ctx, run, nodes["review_logic"])
    runner = _make_dummy_runner_conn("other")
    hub._runners[runner.runner_id] = runner
    allocate = engine.allocate_dispatch

    async def interleave(session, candidate_run, node, *args, **kwargs):
        assert node.node_key == "review_security"
        assert (await _result(ctx, logic, "block"))[-1]["outcome"] == "rework"
        return await allocate(session, candidate_run, node, *args, **kwargs)

    with patch.object(engine, "allocate_dispatch", side_effect=interleave) as gate:
        await hub._dispatch_ready_pass()
        gate.assert_awaited_once()
    assert runner.ws.sent == []
    async with ctx.db.session() as session:
        fresh = await session.get(WorkflowRun, run.id)
        review = await session.get(NodeRun, nodes["review_security"].id)
        assert fresh.rework_round == 1 and review.active_dispatch_id is None
        assert await engine.allocate_dispatch(session, fresh, review, "other", 30) is None

    for key in ("draft", "verify"):
        await hub._dispatch_ready_pass()
        msg = runner.ws.sent[-1]
        assert msg["node_key"] == key
        assert msg["handoff"]["rework_round"] == msg["rework_round"] == 1
        async with ctx.db.session() as session:
            await _result(ctx, await session.get(Dispatch, msg["dispatch_id"]))
    await hub._dispatch_ready_pass()
    assert {m["node_key"] for m in runner.ws.sent[-2:]} == {"review_logic", "review_security"}


async def test_rework_during_proxy_issue_fences_unsent_dispatch(app):
    ctx = app.state.ctx
    hub = ctx.runner_hub
    run, nodes = await _create(ctx)
    for key in ("draft", "verify"):
        await _result(ctx, await _allocate(ctx, run, nodes[key]))
    logic = await _allocate(ctx, run, nodes["review_logic"])
    runner = _make_dummy_runner_conn("other")
    hub._runners[runner.runner_id] = runner

    async def issue_after_rework(*args, **kwargs):
        assert (await _result(ctx, logic, "block"))[-1]["outcome"] == "rework"
        return await proxy.issue_dispatch_proxy_token(*args, **kwargs)

    with patch("hub.runner_hub.issue_dispatch_proxy_token", side_effect=issue_after_rework) as issue:
        await hub._dispatch_ready_pass()
        issue.assert_awaited_once()
    assert not any(m["op"] == "job.dispatch" for m in runner.ws.sent)
    assert not runner.reserved
    async with ctx.db.session() as session:
        audit = await session.scalar(select(ProxyTokenAudit).where(ProxyTokenAudit.run_id == run.id))
        assert audit.revoked


async def test_budget_callback_only_fails_current_owner(app):
    ctx = app.state.ctx
    run, nodes = await _create(ctx)
    old = await _allocate(ctx, run, nodes["draft"])
    await _expire(ctx)
    async with ctx.db.session() as session:
        queued, _ = await engine.manual_redispatch_unknown(session, run.id, "draft")
    new = await _allocate(ctx, run, queued)
    abort = ctx.runner_hub.request_abort = AsyncMock()
    await proxy._abort_on_budget_exceeded(ctx, old.id, run.id, queued.id)
    async with ctx.db.session() as session:
        assert (await session.get(WorkflowRun, run.id)).state == "running"
        assert (await session.get(Dispatch, old.id)).state == "stale"
        assert (await session.get(NodeRun, queued.id)).active_dispatch_id == new.id
    await _result(ctx, new)
    await proxy._abort_on_budget_exceeded(ctx, new.id, run.id, queued.id)
    abort.assert_not_awaited()
    current = await _allocate(ctx, run, nodes["verify"])
    for _ in range(2):
        await proxy._abort_on_budget_exceeded(ctx, current.id, run.id, current.node_run_id)
    abort.assert_awaited_once_with(current.id, reason="BUDGET_EXCEEDED")
    async with ctx.db.session() as session:
        assert (await session.get(WorkflowRun, run.id)).state == "failed"
        assert (await session.get(Dispatch, new.id)).state == "succeeded"
        assert (await session.get(NodeRun, current.node_run_id)).state == "failed"


async def test_failed_abort_publication_is_retried_after_lease(app):
    ctx = app.state.ctx
    rid, _, logic, peer = await _prepare_parallel_review_ready_for_reviews(
        ctx.db, ctx.settings.resolved_workspace_root,
    )
    await proxy._abort_on_budget_exceeded(ctx, logic.id, rid, logic.node_run_id)
    with patch.object(ctx.event_bus, "publish_control", return_value=False) as publish:
        await ctx.runner_hub._retry_peer_aborts()
        publish.assert_awaited_once()
    async with ctx.db.session() as session:
        saved = await session.get(Dispatch, peer.id)
        assert saved.state == "stale" and saved.peer_abort_due_at > utcnow()
        saved.peer_abort_due_at = utcnow() - timedelta(seconds=1)
        await session.commit()
    with patch.object(ctx.event_bus, "publish_control", return_value=True) as publish:
        await ctx.runner_hub._retry_peer_aborts()
        await ctx.runner_hub._retry_peer_aborts()
        publish.assert_awaited_once()
        assert publish.await_args.args[0]["dispatch_id"] == peer.id


async def test_unknown_batch_claim_then_live_replay(app):
    ctx = app.state.ctx
    run, nodes = await _create(ctx)
    dsp = await _allocate(ctx, run, nodes["draft"])
    await _expire(ctx)
    conn = _make_dummy_runner_conn(dsp.runner_id)
    batch = dict(dispatch_id=dsp.id, fencing_token=dsp.fencing_token, events=[
        {"seq": 1, "event_type": "node.text_delta", "payload": {"delta": "late"}},
    ])
    await ctx.runner_hub._handle_event_batch(conn, batch)
    async with ctx.db.session() as session:
        saved = await session.get(Dispatch, dsp.id)
        assert saved.ack_seq == saved.max_seq == 0
        assert await ctx.runner_hub.event_repo.fetch_events_after(session, run.id, 0) == []
        assert conn.ws.closed and not conn.ws.sent
        claim = await engine.adjudicate_reconnect_claim(session, dsp.runner_id, ActiveDispatchReport(
            dispatch_id=dsp.id, fencing_token=dsp.fencing_token, state="running", max_seq=1,
        ))
        assert claim.action == "claim" and claim.ack_seq == 0
    replay = _make_dummy_runner_conn(dsp.runner_id)
    for _ in range(2):
        await ctx.runner_hub._handle_event_batch(replay, dict(batch, replayed=True))
    assert replay.ws.sent[-1]["ack_seq"] == 1
    async with ctx.db.session() as session:
        rows = await ctx.runner_hub.event_repo.fetch_events_after(session, run.id, 0)
        assert [(e.seq, e.run_seq, e.payload_json["delta"]) for e in rows] == [(1, 1, "late")]


async def test_invalid_operator_transitions_return_conflict(app):
    ctx = app.state.ctx
    run, _ = await _create(ctx)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, raise_app_exceptions=False), base_url="http://test",
    ) as client:
        for path, expected in [
            ("signoff/approve", 409), ("draft/redispatch", 409), ("draft/cancel", 200),
            ("draft/cancel", 409), ("draft/redispatch", 409), ("signoff/approve", 409),
        ]:
            response = await client.post(f"/api/runs/{run.id}/nodes/{path}", json={})
            assert response.status_code == expected, (path, response.text)


@pytest.mark.parametrize("replay", [True, False])
async def test_peer_cleanup_survives_commit_gap(app, replay):
    ctx = app.state.ctx
    rid, _, logic, peer = await _prepare_parallel_review_ready_for_reviews(
        ctx.db, ctx.settings.resolved_workspace_root,
    )
    await proxy.issue_dispatch_proxy_token(
        ctx, dispatch_id=peer.id, run_id=rid, node_id=peer.node_run_id, max_tokens=100, max_requests=2,
    )
    with patch("hub.runner_hub.revoke_dispatch_token", side_effect=RuntimeError("crash")):
        with pytest.raises(RuntimeError, match="crash"):
            await _result(ctx, logic, "block")
    other = _make_dummy_runner_conn(peer.runner_id)
    other.max_concurrent = other.busy  # No free slot for the next round.
    ctx.runner_hub._runners[peer.runner_id] = other
    if replay:
        assert (await _result(ctx, logic, "block"))[-1]["duplicate"]
    else:
        await ctx.runner_hub.schedule_once()
    assert len(other.ws.sent) == 1
    await ctx.runner_hub._retry_peer_aborts()
    assert [(m["op"], m["dispatch_id"]) for m in other.ws.sent] == [("job.abort", peer.id)]
    async with ctx.db.session() as session:
        audit = await session.scalar(select(ProxyTokenAudit).where(ProxyTokenAudit.dispatch_id == peer.id))
        assert audit.revoked
        assert (await session.get(Dispatch, peer.id)).peer_abort_due_at is None
    # Simulate a dropped abort notification. The next heartbeat repairs delivery.
    await ctx.runner_hub._handle_runner_message(other, {
        "op": "heartbeat",
        "active_dispatches": [{"dispatch_id": peer.id, "fencing_token": peer.fencing_token}],
    })
    assert [m["dispatch_id"] for m in other.ws.sent] == [peer.id, peer.id]


async def test_direct_engine_completion_atomic_event(app):
    ctx = app.state.ctx
    run, nodes = await _create(ctx)
    dsp = await _allocate(ctx, run, nodes["draft"])
    args = (run.id, dsp.node_run_id, dsp.fencing_token, dsp.id, "succeeded")
    async with ctx.db.session() as session:
        with patch.object(EventRepository, "append_hub_event_in_tx", side_effect=RuntimeError("write")):
            with pytest.raises(RuntimeError, match="write"):
                await engine.apply_node_completion(session, *args)
        assert (await session.get(Dispatch, dsp.id)).result_received_at is None
        assert (await session.get(NodeRun, dsp.node_run_id)).state == "running"
        assert await engine.apply_node_completion(session, *args) == "succeeded"
    assert (await _result(ctx, dsp))[-1]["duplicate"]
    async with ctx.db.session() as session:
        rows = list(await session.scalars(select(RunEvent).where(RunEvent.run_id == run.id)))
        assert [(e.event_type, e.run_seq) for e in rows] == [("node.succeeded", 1)]


@pytest.mark.parametrize("emit_late_frame", [True, False])
async def test_live_expired_owner_recovers_without_reexecution(tmp_path, emit_late_frame):
    port = _free_port()
    application = create_app(HubSettings(
        _env_file=None, database_url=f"sqlite+aiosqlite:///{tmp_path / 'live.db'}",
        workspace_root=str(tmp_path / "ws"), redis_url="", poll_interval_sec=0.1,
    ))
    server, task = await _start_hub_in_loop(application, port)
    ctx = application.state.ctx
    executions = []

    async def execute(msg, emit, abort):
        executions.append(msg["dispatch_id"])
        await _expire(ctx)
        if emit_late_frame:
            await emit("node.text_delta", {"delta": "recover me"})
        return "succeeded", {"summary": "done"}, ""

    runner = RunnerClient(RunnerSettings(
        _env_file=None, runner_hub_url=f"ws://127.0.0.1:{port}/ws/runners",
        runner_id="live-runner", runner_data_dir=str(tmp_path / "spool"), runner_harnesses="mock",
    ), executor_fn=execute)
    worker = asyncio.create_task(runner.start_forever())
    try:
        await runner.wait_connected(timeout=5)
        async with ctx.db.session() as session:
            await engine.create_template(session, WorkflowTemplateCreate(
                name="late-frame", version=1,
                nodes=[NodeSpec(key="work", name="Work", type="agent", harness="mock")],
            ))
            run, _ = await engine.create_run(
                session, RunCreateRequest(template_name="late-frame", objective="replay"),
                ctx.settings.resolved_workspace_root,
            )
        for _ in range(200):
            meta = runner.spool.get_meta(executions[0]) if executions else None
            if meta and meta["result_acked"]:
                break
            await asyncio.sleep(0.05)
        assert len(executions) == 1 and meta and meta["result_acked"]
        assert meta["ack_seq"] == meta["max_seq"] == int(emit_late_frame)
        async with ctx.db.session() as session:
            assert (await session.get(WorkflowRun, run.id)).state == "succeeded"
            events = await ctx.runner_hub.event_repo.fetch_events_after(session, run.id, 0)
            types = [e.event_type for e in events]
            assert types.count("node.claimed") == types.count("node.succeeded") == 1
            assert types.count("node.text_delta") == int(emit_late_frame)
    finally:
        await runner.close()
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
        await _stop_hub_in_loop(server, task)
