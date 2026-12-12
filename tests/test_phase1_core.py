from __future__ import annotations

import io
import json
import logging
from datetime import timedelta

import httpx
import pytest
from sqlalchemy import select, text

from hub import engine
from hub.app import create_app
from hub.config import HubSettings
from hub.dag import DAGValidationError, validate_template
from hub.db import utcnow
from hub.logging_utils import JsonLogFormatter, StructuredLogger
from hub.models import NodeRun
from hub.schemas import (
    ActiveDispatchReport,
    HandoffContext,
    NodeSpec,
    RunCreateRequest,
    WorkflowTemplateCreate,
)


def _settings(tmp_path) -> HubSettings:
    return HubSettings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'phase1.db'}",
        redis_url="",
        workspace_root=str(tmp_path / "workspaces"),
        hub_instance_id="hub-test-1",
    )


def test_structured_json_logging_and_redaction() -> None:
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonLogFormatter(component="hub"))
    raw_logger = logging.getLogger("relaygate.test.json")
    raw_logger.handlers = [handler]
    raw_logger.setLevel(logging.INFO)
    raw_logger.propagate = False

    slog = StructuredLogger(raw_logger, component="hub")
    slog.info(
        "test event",
        run_id="run_1",
        node_id="node_1",
        dispatch_id="dsp_1",
        runner_id="runner_1",
        extra={"upstream_api_key": "sk-secret", "safe": "ok"},
    )
    record = json.loads(stream.getvalue().strip())
    for key in ("ts", "level", "component", "run_id", "node_id", "dispatch_id", "runner_id"):
        assert key in record
        assert record[key] != ""
    assert record["extra"]["upstream_api_key"] == "***REDACTED***"
    assert record["extra"]["safe"] == "ok"


async def test_observability_and_sqlite_wal(tmp_path) -> None:
    app = create_app(_settings(tmp_path))
    async with app.router.lifespan_context(app):
        async with app.state.ctx.db.engine.connect() as conn:
            mode = (await conn.execute(text("PRAGMA journal_mode"))).scalar_one()
            assert str(mode).lower() == "wal"

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r_health = await client.get("/healthz")
            assert r_health.status_code == 200
            assert r_health.json()["status"] == "ok"

            r_ready = await client.get("/readyz")
            assert r_ready.status_code == 200
            body = r_ready.json()
            assert body["status"] == "ok"
            assert body["components"]["db"] == "ok"
            assert body["components"]["redis"] == "absent"

            r_metrics = await client.get("/metrics")
            assert r_metrics.status_code == 200
            assert "relaygate_runs_total" in r_metrics.text
            assert "relaygate_nodes_total" in r_metrics.text
            assert "relaygate_runners_online" in r_metrics.text
            assert "relaygate_dispatches_total" in r_metrics.text
            assert "relaygate_reworks_total" in r_metrics.text
            assert "relaygate_proxy_403_total" in r_metrics.text
            assert "relaygate_proxy_revoked_mid_stream_total" in r_metrics.text


def test_dag_validation_rules() -> None:
    # 1. Valid parallel readonly reviews
    valid_parallel_review = WorkflowTemplateCreate(
        name="valid-par-rev",
        version=1,
        nodes=[
            NodeSpec(key="draft", type="agent", name="Draft"),
            NodeSpec(key="rev1", type="review", name="R1", depends_on=["draft"], rework_target="draft"),
            NodeSpec(key="rev2", type="review", name="R2", depends_on=["draft"], rework_target="draft"),
            NodeSpec(key="signoff", type="approval", name="Signoff", depends_on=["rev1", "rev2"], rework_target="draft"),
        ],
    )
    dag = validate_template(valid_parallel_review)
    assert dag.rework_targets["rev1"] == "draft"

    # 2. Valid parallel writable nodes with disjoint workdir_subdir
    valid_disjoint = WorkflowTemplateCreate(
        name="valid-disjoint",
        version=1,
        nodes=[
            NodeSpec(key="a", type="agent", name="A", workdir_subdir="pkg_a"),
            NodeSpec(key="b", type="agent", name="B", workdir_subdir="pkg_b"),
            NodeSpec(key="rev", type="review", name="Rev", depends_on=["a", "b"], rework_target="a"),
        ],
    )
    validate_template(valid_disjoint)

    # 3. Cycle rejected
    with pytest.raises(DAGValidationError, match="cycle"):
        validate_template(
            WorkflowTemplateCreate(
                name="cyc",
                version=1,
                nodes=[
                    NodeSpec(key="a", type="agent", name="A", depends_on=["b"]),
                    NodeSpec(key="b", type="verify", name="B", depends_on=["a"]),
                ],
            )
        )

    # 4. Parallel writable conflict in default '.'
    with pytest.raises(DAGValidationError, match="Concurrent workspace conflict"):
        validate_template(
            WorkflowTemplateCreate(
                name="conflict-default",
                version=1,
                nodes=[
                    NodeSpec(key="a", type="agent", name="A"),
                    NodeSpec(key="b", type="verify", name="B"),
                ],
            )
        )

    # 5. Overlapping nested subdirs ('src' vs 'src/api')
    with pytest.raises(DAGValidationError, match="Concurrent workspace conflict"):
        validate_template(
            WorkflowTemplateCreate(
                name="conflict-nested",
                version=1,
                nodes=[
                    NodeSpec(key="a", type="agent", name="A", workdir_subdir="src"),
                    NodeSpec(key="b", type="agent", name="B", workdir_subdir="src/api"),
                ],
            )
        )

    # 6. Parallel review + writable in same workspace rejected
    with pytest.raises(DAGValidationError, match="Concurrent workspace conflict"):
        validate_template(
            WorkflowTemplateCreate(
                name="conflict-rev-write",
                version=1,
                nodes=[
                    NodeSpec(key="a", type="agent", name="A"),
                    NodeSpec(key="r", type="review", name="R"),
                ],
            )
        )

    # 7. Invalid rework_target (non-agent or non-ancestor)
    with pytest.raises(DAGValidationError, match="must be an 'agent'"):
        validate_template(
            WorkflowTemplateCreate(
                name="bad-target-type",
                version=1,
                nodes=[
                    NodeSpec(key="a", type="agent", name="A"),
                    NodeSpec(key="v", type="verify", name="V", depends_on=["a"]),
                    NodeSpec(key="r", type="review", name="R", depends_on=["v"], rework_target="v"),
                ],
            )
        )
    with pytest.raises(DAGValidationError, match="upstream ancestor"):
        validate_template(
            WorkflowTemplateCreate(
                name="bad-target-non-ancestor",
                version=1,
                nodes=[
                    NodeSpec(key="a", type="agent", name="A", workdir_subdir="a"),
                    NodeSpec(key="b", type="agent", name="B", workdir_subdir="b"),
                    NodeSpec(key="r", type="review", name="R", workdir_subdir="a", depends_on=["a"], rework_target="b"),
                ],
            )
        )

    # 8. max_rework_rounds bounds 0..5
    with pytest.raises(DAGValidationError, match="0 and 5"):
        validate_template(
            WorkflowTemplateCreate(
                name="bad-rounds",
                version=1,
                max_rework_rounds=6,
                nodes=[NodeSpec(key="a", type="agent", name="A")],
            )
        )

    # 9. Ambiguous tied equidistant upstream agents without explicit rework_target
    with pytest.raises(DAGValidationError, match="equidistant"):
        validate_template(
            WorkflowTemplateCreate(
                name="tied-agents",
                version=1,
                nodes=[
                    NodeSpec(key="a", type="agent", name="A", workdir_subdir="a"),
                    NodeSpec(key="b", type="agent", name="B", workdir_subdir="b"),
                    NodeSpec(key="r", type="review", name="R", depends_on=["a", "b"]),
                ],
            )
        )


async def test_template_api_422_and_immutability(tmp_path) -> None:
    app = create_app(_settings(tmp_path))
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            bad = {
                "name": "bad-parallel",
                "version": 1,
                "nodes": [
                    {"key": "a", "type": "agent", "name": "A"},
                    {"key": "b", "type": "agent", "name": "B"},
                ],
            }
            r1 = await client.post("/api/templates", json=bad)
            assert r1.status_code == 422

            good = {
                "name": "custom-flow",
                "version": 1,
                "max_rework_rounds": 2,
                "nodes": [
                    {"key": "draft", "type": "agent", "name": "Draft"},
                    {"key": "review", "type": "review", "name": "Review", "depends_on": ["draft"]},
                ],
            }
            r2 = await client.post("/api/templates", json=good)
            assert r2.status_code == 201
            r3 = await client.post("/api/templates", json=good)
            assert r3.status_code == 409


async def test_lease_unknown_claim_and_manual_redispatch_fencing(tmp_path) -> None:
    app = create_app(_settings(tmp_path))
    async with app.router.lifespan_context(app):
        ctx = app.state.ctx
        async with ctx.db.session() as session:
            run, nodes = await engine.create_run(
                session,
                RunCreateRequest(objective="Build test module", acceptance_criteria=["Passes check"]),
                ctx.settings.resolved_workspace_root,
            )
            draft = next(n for n in nodes if n.node_key == "draft")
            dispatch1 = await engine.allocate_dispatch(session, run, draft, "runner-1", lease_ttl_sec=1.0)
            assert dispatch1 is not None
            assert draft.fencing_token == 1
            assert draft.state == "running"

            # Expire lease past grace -> moves to unknown, never auto-reruns
            future_now = utcnow() + timedelta(seconds=10)
            expired = await engine.expire_stale_leases(session, grace_sec=5.0, now=future_now)
            assert len(expired) == 1
            await session.refresh(draft)
            assert draft.state == "unknown"

            # Branch A: original runner reconnects with matching fencing_token -> claim!
            decision = await engine.adjudicate_reconnect_claim(
                session,
                "runner-1",
                ActiveDispatchReport(
                    dispatch_id=dispatch1.id,
                    fencing_token=1,
                    state="running",
                    max_seq=3,
                ),
                lease_ttl_sec=30.0,
            )
            assert decision.action == "claim"
            await session.refresh(draft)
            assert draft.state == "running"

            # Simulate lease expiry past grace period -> running -> unknown
            quarantined = await engine.expire_stale_leases(
                session, grace_sec=5.0, now=utcnow() + timedelta(seconds=60)
            )
            assert len(quarantined) == 1
            await session.refresh(draft)
            assert draft.state == "unknown"

            # Branch B: operator manually redispatches unknown node -> fencing_token becomes 2
            nr, old_id = await engine.manual_redispatch_unknown(session, run.id, "draft", "retry elsewhere")
            assert old_id == dispatch1.id
            assert nr.fencing_token == 2
            assert nr.state == "queued"

            # Old runner-1 reconnects with stale fencing_token=1 -> MUST receive abort!
            stale_decision = await engine.adjudicate_reconnect_claim(
                session,
                "runner-1",
                ActiveDispatchReport(
                    dispatch_id=dispatch1.id,
                    fencing_token=1,
                    state="running",
                    max_seq=5,
                ),
            )
            assert stale_decision.action == "abort"

            # Stale completion with old token=1 MUST be rejected as stale
            res = await engine.apply_node_completion(
                session,
                run.id,
                draft.id,
                fencing_token=1,
                dispatch_id=dispatch1.id,
                status="succeeded",
                output={"summary": "stale"},
            )
            assert res == "stale"


async def test_rework_loop_cap_approval_and_handoff_schema(tmp_path) -> None:
    app = create_app(_settings(tmp_path))
    async with app.router.lifespan_context(app):
        ctx = app.state.ctx
        async with ctx.db.session() as session:
            run, _ = await engine.create_run(
                session,
                RunCreateRequest(
                    objective="Implement calculator",
                    acceptance_criteria=["Add works", "Tests pass"],
                    draft_harness="pi",
                    review_harness="dsh",
                ),
                ctx.settings.resolved_workspace_root,
            )

            # Run 3 rework cycles (round 0 -> 1 -> 2 -> 3) then 4th block -> blocked
            for round_idx in range(4):
                nodes = list(
                    (await session.scalars(select(NodeRun).where(NodeRun.run_id == run.id))).all()
                )
                draft = next(n for n in nodes if n.node_key == "draft")
                verify = next(n for n in nodes if n.node_key == "verify")
                review = next(n for n in nodes if n.node_key == "review")

                d_draft = await engine.allocate_dispatch(session, run, draft, "r1", 30.0)
                assert d_draft is not None
                await engine.apply_node_completion(
                    session,
                    run.id,
                    draft.id,
                    d_draft.fencing_token,
                    d_draft.id,
                    "succeeded",
                    output={
                        "summary": f"Draft round {round_idx}",
                        "changed_files": [{"path": "deliverable.py", "status": "modified", "sha256": "a" * 64}],
                        "raw_transcript": "MUST_NOT_LEAK_INTO_HANDOFF",
                    },
                )

                d_ver = await engine.allocate_dispatch(session, run, verify, "r1", 30.0)
                assert d_ver is not None
                await engine.apply_node_completion(
                    session,
                    run.id,
                    verify.id,
                    d_ver.fencing_token,
                    d_ver.id,
                    "succeeded",
                    output={
                        "summary": "Verify ok",
                        "verify_results": [{"command": "pytest", "exit_code": 0, "artifact_hashes_intact": True}],
                    },
                )

                # Verify HandoffContext schema strictly omits raw transcript
                tpl = await session.get(
                    __import__("hub.models", fromlist=["WorkflowTemplate"]).WorkflowTemplate,
                    run.template_id,
                )
                dag = engine.load_validated_dag(tpl)
                all_nodes = list(
                    (await session.scalars(select(NodeRun).where(NodeRun.run_id == run.id))).all()
                )
                handoff: HandoffContext = engine.build_handoff_context(run, dag, all_nodes, review)
                dumped = handoff.model_dump(mode="json")
                assert set(dumped.keys()) == {
                    "run_id",
                    "from_node_id",
                    "from_harness",
                    "workspace_dir",
                    "objective",
                    "acceptance_criteria",
                    "changed_files",
                    "summary",
                    "verify_results",
                    "review_findings",
                    "rework_round",
                }
                assert "MUST_NOT_LEAK_INTO_HANDOFF" not in json.dumps(dumped)
                assert handoff.from_harness == "verify"

                d_rev = await engine.allocate_dispatch(session, run, review, "r1", 30.0)
                assert d_rev is not None
                outcome = await engine.apply_node_completion(
                    session,
                    run.id,
                    review.id,
                    d_rev.fencing_token,
                    d_rev.id,
                    "succeeded",
                    output={
                        "review_verdict": {
                            "verdict": "block",
                            "summary": f"Issue in round {round_idx}",
                            "findings": [{"severity": "critical", "file": "deliverable.py", "line": 1, "message": "Stub"}],
                        }
                    },
                )
                await session.refresh(run)
                if round_idx < 3:
                    assert outcome == "rework"
                    assert run.rework_round == round_idx + 1
                else:
                    assert outcome == "blocked"
                    assert run.state == "blocked"
                    assert run.rework_round == 3

            # Verify approval reject triggers rework and approve completes run
            run2, _ = await engine.create_run(
                session,
                RunCreateRequest(objective="Signoff test"),
                ctx.settings.resolved_workspace_root,
            )
            for key in ("draft", "verify", "review"):
                nodes2 = list(
                    (await session.scalars(select(NodeRun).where(NodeRun.run_id == run2.id))).all()
                )
                nr = next(n for n in nodes2 if n.node_key == key)
                d = await engine.allocate_dispatch(session, run2, nr, "r1", 30.0)
                assert d is not None
                out = (
                    {"review_verdict": {"verdict": "pass", "summary": "ok", "findings": []}}
                    if key == "review"
                    else {"summary": "done"}
                )
                await engine.apply_node_completion(session, run2.id, nr.id, d.fencing_token, d.id, "succeeded", out)

            await session.refresh(run2)
            assert run2.state == "waiting_human"
            run2, _, res_rej = await engine.handle_approval(session, run2.id, "signoff", "reject", "Need polish")
            assert res_rej == "rework"
            assert run2.rework_round == 1

            for key in ("draft", "verify", "review"):
                nodes2 = list(
                    (await session.scalars(select(NodeRun).where(NodeRun.run_id == run2.id))).all()
                )
                nr = next(n for n in nodes2 if n.node_key == key)
                d = await engine.allocate_dispatch(session, run2, nr, "r1", 30.0)
                assert d is not None
                out = (
                    {"review_verdict": {"verdict": "pass", "summary": "ok", "findings": []}}
                    if key == "review"
                    else {"summary": "done"}
                )
                await engine.apply_node_completion(session, run2.id, nr.id, d.fencing_token, d.id, "succeeded", out)

            run2, _, res_app = await engine.handle_approval(session, run2.id, "signoff", "approve", "LGTM")
            assert res_app == "approved"
            assert run2.state == "succeeded"


async def test_queued_conflict_check_and_unclaimed_unknown_isolation(tmp_path) -> None:
    app = create_app(_settings(tmp_path))
    async with app.router.lifespan_context(app):
        ctx = app.state.ctx
        async with ctx.db.session() as session:
            tpl = await engine.create_template(
                session,
                WorkflowTemplateCreate(
                    name="fanout-conflict-check",
                    version=1,
                    nodes=[
                        NodeSpec(key="a", type="agent", name="A", workdir_subdir="pkg_a"),
                        NodeSpec(key="b", type="agent", name="B", workdir_subdir="pkg_b"),
                        NodeSpec(key="v_a", type="verify", name="VA", depends_on=["a"], workdir_subdir="pkg_a"),
                    ],
                ),
            )
            dag = engine.load_validated_dag(tpl)
            run, nodes = await engine.create_run(
                session,
                RunCreateRequest(template_name="fanout-conflict-check", template_version=1, objective="Conflict check"),
                ctx.settings.resolved_workspace_root,
            )
            by_key = {n.node_key: n for n in nodes}

            # 1. Mark 'a' succeeded, 'v_a' queued, and simulate another writable node 'a' re-queued in same subdir
            by_key["a"].state = "unknown"
            by_key["a"].fencing_token = 1
            by_key["a"].active_dispatch_id = "dsp_fake"
            by_key["v_a"].state = "queued"
            await session.commit()

            # B2: unclaimed unknown node cannot complete directly
            assert (
                await engine.apply_node_completion(
                    session, run.id, by_key["a"].id, 1, "dsp_fake", "succeeded", {"summary": "bypass"}
                )
                == "stale"
            )

            # M16: two conflicting queued writable nodes in same subdir -> only one admitted
            by_key["a"].state = "succeeded"
            by_key["v_a"].state = "queued"
            # Also add a conflicting queued node by temporarily adjusting in-memory node_rows for compute_ready_nodes
            ready_list = engine.compute_ready_nodes(dag, nodes)
            assert [n.node_key for n in ready_list] == ["v_a", "b"]

            # Now test overlap: 'a' is unknown on 'pkg_a', 'v_a' waits on 'a', 'b' is disjoint 'pkg_b' -> 'v_a' blocked even if queued
            by_key["a"].state = "unknown"
            by_key["v_a"].state = "queued"
            # Force depends_on check pass? Use two disjoint/overlapping subdirs in compute_ready_nodes directly:
            by_key["a"].workdir_subdir = "src"
            by_key["b"].workdir_subdir = "src/sub"
            by_key["a"].state = "unknown"
            by_key["b"].state = "queued"
            ready_overlap = engine.compute_ready_nodes(dag, nodes)
            assert "b" not in [n.node_key for n in ready_overlap]

            # Both queued with overlapping subdirs -> only the first one ('a') admitted
            by_key["a"].state = "queued"
            by_key["b"].state = "queued"
            ready_both_queued = engine.compute_ready_nodes(dag, nodes)
            assert [n.node_key for n in ready_both_queued] == ["a"]

            # B1 hardening: wrong runner_id rejected on claim handshake
            run_x, nodes_x = await engine.create_run(
                session,
                RunCreateRequest(objective="Wrong runner claim"),
                ctx.settings.resolved_workspace_root,
            )
            draft_x = next(n for n in nodes_x if n.node_key == "draft")
            dsp_x = await engine.allocate_dispatch(session, run_x, draft_x, "runner-owner", 30.0)
            assert dsp_x is not None
            await engine.expire_stale_leases(
                session, grace_sec=5.0, now=utcnow() + timedelta(seconds=60)
            )
            bad_claim = await engine.adjudicate_reconnect_claim(
                session,
                "runner-imposter",
                ActiveDispatchReport(
                    dispatch_id=dsp_x.id, fencing_token=dsp_x.fencing_token, state="running", max_seq=0
                ),
            )
            assert bad_claim.action == "abort"


async def test_list_runs_pagination_and_node_ordering(tmp_path) -> None:
    app = create_app(_settings(tmp_path))
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            created_ids: list[str] = []
            for idx in range(4):
                resp = await client.post("/api/runs", json={"objective": f"Run {idx}"})
                assert resp.status_code == 201
                created_ids.append(resp.json()["id"])

            page = await client.get("/api/runs?limit=2&offset=1")
            assert page.status_code == 200
            rows = page.json()
            assert len(rows) == 2
            assert [r["id"] for r in rows] == [created_ids[2], created_ids[1]]
            for r in rows:
                assert [n["node_key"] for n in r["nodes"]] == ["draft", "verify", "review", "signoff"]


async def test_hub_restart_preserves_running_and_lease_expiry_guards_renewal(tmp_path) -> None:
    """Starting a second Hub must not quarantine running nodes; lease expiry must not overwrite renewed leases."""
    cfg_a = HubSettings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'rolling.db'}",
        redis_url="",
        workspace_root=str(tmp_path / "workspaces"),
        hub_instance_id="hub-a",
    )
    cfg_b = HubSettings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'rolling.db'}",
        redis_url="",
        workspace_root=str(tmp_path / "workspaces"),
        hub_instance_id="hub-b",
    )
    app_a = create_app(cfg_a)
    async with app_a.router.lifespan_context(app_a):
        ctx_a = app_a.state.ctx
        async with ctx_a.db.session() as session:
            run, nodes = await engine.create_run(
                session,
                RunCreateRequest(objective="Rolling restart safety"),
                ctx_a.settings.resolved_workspace_root,
            )
            draft = next(n for n in nodes if n.node_key == "draft")
            dsp = await engine.allocate_dispatch(session, run, draft, "runner-on-a", lease_ttl_sec=10.0)
            assert dsp is not None
            assert draft.state == "running"

        # Start and restart Hub B against the same shared DB -> Hub A's running node stays running
        app_b = create_app(cfg_b)
        async with app_b.router.lifespan_context(app_b):
            async with ctx_a.db.session() as session:
                refreshed = await session.get(NodeRun, draft.id)
                assert refreshed is not None
                assert refreshed.state == "running"

        # Simulate TOCTOU race: lease_expires_at is stale at SELECT time, but renew_lease extends it
        # right before the conditional UPDATE in transition_node_cas runs.
        async with ctx_a.db.session() as session:
            stale_now = utcnow() + timedelta(seconds=20)
            cutoff = stale_now - timedelta(seconds=5.0)
            # Renew lease into the future (after cutoff) with same fencing_token
            renewed = await engine.renew_lease(session, draft.id, dsp.fencing_token, lease_ttl_sec=60.0)
            assert renewed is True
            # Conditional expiry UPDATE using the stale cutoff MUST affect 0 rows
            overwrote = await engine.transition_node_cas(
                session,
                draft.id,
                dsp.fencing_token,
                ("running",),
                {"state": "unknown", "updated_at": stale_now},
                extra_where=(
                    NodeRun.lease_expires_at.is_not(None),
                    NodeRun.lease_expires_at < cutoff,
                ),
            )
            assert overwrote is False
            latest = await session.get(NodeRun, draft.id)
            assert latest is not None and latest.state == "running"


async def test_run_seq_backfill_and_legacy_cursor_resolution(tmp_path) -> None:
    """Existing run_seq=NULL rows backfill cleanly and legacy event_id cursors map to exact run_seq."""
    from hub.events import EventRepository, resolve_sse_cursor
    from hub.models import RunEvent

    app = create_app(_settings(tmp_path))
    async with app.router.lifespan_context(app):
        ctx = app.state.ctx
        repo = EventRepository(ctx.db)
        async with ctx.db.session() as session:
            # First run consumes event_id 1..3 so second run's event_ids are strictly larger than its run_seqs
            run1, _ = await engine.create_run(
                session, RunCreateRequest(objective="Seed run 1"), ctx.settings.resolved_workspace_root
            )
            for i in range(3):
                await repo.emit_hub_event(session, run_id=run1.id, event_type="seed.ev", payload={"i": i})

            run2, _ = await engine.create_run(
                session, RunCreateRequest(objective="Legacy run 2"), ctx.settings.resolved_workspace_root
            )
            now = utcnow()
            legacy_rows = [
                RunEvent(
                    run_id=run2.id,
                    run_seq=None,
                    node_id="n1",
                    dispatch_id=f"legacy_dsp_{i}",
                    fencing_token=1,
                    seq=1,
                    event_type="legacy.ev",
                    payload_json={"i": i},
                    is_stale=False,
                    created_at=now,
                )
                for i in range(1, 5)
            ]
            session.add_all(legacy_rows)
            await session.commit()
            eids = [int(r.event_id) for r in legacy_rows]
            assert eids[0] >= 4

        # Run additive migration -> backfills run_seq 1..4 and run_event_cursors
        await ctx.db.init_schema()

        async with ctx.db.session() as session:
            # New event emitted after migration must get run_seq == 5
            ev5 = await repo.emit_hub_event(session, run_id=run2.id, event_type="new.ev", payload={"i": 5})
            assert int(ev5.run_seq or 0) == 5

            # Cursor resolution: versioned rseq:, tagged eid:, and bare legacy event_id
            assert await resolve_sse_cursor(session, run2.id, raw_header="rseq:2") == 2
            assert await resolve_sse_cursor(session, run2.id, raw_header=f"eid:{eids[1]}") == 2
            assert await resolve_sse_cursor(session, run2.id, raw_header=str(eids[2])) == 3
            assert await resolve_sse_cursor(session, run2.id, last_run_seq=4) == 4
            tail = await repo.fetch_events_after(session, run2.id, 3)
            assert [int(e.run_seq or 0) for e in tail] == [4, 5]
