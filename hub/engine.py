"""Persistent DAG state machine, CAS fencing transitions, unknown/claim adjudication, and rework."""
from __future__ import annotations

import asyncio
import os
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import exists, not_, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from .dag import ValidatedDAG, rework_reset_set, subdirs_overlap, validate_template
from .db import utcnow
from .events import EventRepository, make_result_event_dispatch_id
from .models import Dispatch, NodeRun, RunEventCursor, WorkflowRun, WorkflowTemplate
from .schemas import (
    ActiveDispatchReport,
    ChangedFile,
    ClaimDecision,
    HandoffContext,
    ReviewFinding,
    ReviewVerdict,
    RunCreateRequest,
    VerifyResultItem,
    WorkflowTemplateCreate,
)

TERMINAL_RUN_STATES = {"succeeded", "failed", "blocked", "cancelled"}
TERMINAL_NODE_STATES = {"succeeded", "failed", "blocked", "cancelled"}


class EngineError(ValueError):
    """Domain error mapped to HTTP 4xx."""

    def __init__(self, message: str, status_code: int = 400) -> None:
        super().__init__(message)
        self.status_code = status_code


class _CasConflictError(RuntimeError):
    """Internal rollback signal when a mandatory CAS predicate affects 0 rows."""


@dataclass
class NodeCompletionResult:
    """Structured result of an atomic node completion state transition."""

    outcome: str
    run_id: str = ""
    node_run_id: str = ""
    accepted_outcome: str = ""
    effective_error: str = ""
    completion_event: Any = None
    invalidated_dispatch_ids: list[str] = field(default_factory=list)


def _is_mysql(session: AsyncSession) -> bool:
    bind = session.get_bind()
    return bind is not None and bind.dialect.name == "mysql"


async def _lock_run_for_update(session: AsyncSession, run_id: str) -> WorkflowRun | None:
    """Level 1 lock: serialize state transitions for one run_id using current read."""
    if _is_mysql(session):
        return await session.scalar(
            select(WorkflowRun)
            .where(WorkflowRun.id == run_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    # SQLite: acquire RESERVED write lock before reading so concurrent writers serialize cleanly.
    await session.execute(
        update(WorkflowRun)
        .where(WorkflowRun.id == run_id)
        .values(updated_at=WorkflowRun.updated_at)
    )
    return await session.scalar(
        select(WorkflowRun)
        .where(WorkflowRun.id == run_id)
        .execution_options(populate_existing=True)
    )


async def _lock_run_nodes_for_update(session: AsyncSession, run_id: str) -> list[NodeRun]:
    """Level 2 lock: load and lock all NodeRun rows for one run_id in stable id ASC order."""
    stmt = (
        select(NodeRun)
        .where(NodeRun.run_id == run_id)
        .order_by(NodeRun.id.asc())
        .execution_options(populate_existing=True)
    )
    if _is_mysql(session):
        stmt = stmt.with_for_update()
    return list((await session.scalars(stmt)).all())


async def _lock_node_for_update(session: AsyncSession, node_run_id: str) -> NodeRun | None:
    """Level 2 lock: lock a single NodeRun row with current read."""
    stmt = (
        select(NodeRun)
        .where(NodeRun.id == node_run_id)
        .execution_options(populate_existing=True)
    )
    if _is_mysql(session):
        stmt = stmt.with_for_update()
    return await session.scalar(stmt)


async def _lock_dispatches_for_update(
    session: AsyncSession, dispatch_ids: list[str]
) -> dict[str, Dispatch]:
    """Level 3 lock: lock Dispatch rows in stable id ASC order with current read."""
    ordered = sorted({d for d in dispatch_ids if d})
    if not ordered:
        return {}
    stmt = (
        select(Dispatch)
        .where(Dispatch.id.in_(ordered))
        .order_by(Dispatch.id.asc())
        .execution_options(populate_existing=True)
    )
    if _is_mysql(session):
        stmt = stmt.with_for_update()
    rows = list((await session.scalars(stmt)).all())
    return {d.id: d for d in rows}


async def create_template(session: AsyncSession, payload: WorkflowTemplateCreate) -> WorkflowTemplate:
    validated = validate_template(payload)
    existing = await session.scalar(
        select(WorkflowTemplate).where(
            WorkflowTemplate.name == validated.template.name,
            WorkflowTemplate.version == validated.template.version,
        )
    )
    if existing is not None:
        raise EngineError(
            f"Template {validated.template.name} v{validated.template.version} is immutable and already exists",
            status_code=409,
        )
    row = WorkflowTemplate(
        id=f"tpl_{uuid.uuid4().hex[:12]}",
        name=validated.template.name,
        version=validated.template.version,
        description=validated.template.description,
        max_rework_rounds=validated.template.max_rework_rounds,
        definition_json=validated.template.model_dump(mode="json"),
    )
    session.add(row)
    await session.commit()
    await session.refresh(row)
    return row


def load_validated_dag(template_row: WorkflowTemplate) -> ValidatedDAG:
    tpl = WorkflowTemplateCreate.model_validate(template_row.definition_json)
    return validate_template(tpl)


async def create_run(
    session: AsyncSession,
    req: RunCreateRequest,
    workspace_root: str,
    *,
    tenant_id: str = "default",
) -> tuple[WorkflowRun, list[NodeRun]]:
    template_row = await session.scalar(
        select(WorkflowTemplate).where(
            WorkflowTemplate.name == req.template_name,
            WorkflowTemplate.version == req.template_version,
        )
    )
    if template_row is None:
        raise EngineError(
            f"Template {req.template_name} v{req.template_version} not found",
            status_code=404,
        )
    dag = load_validated_dag(template_row)
    run_id = f"run_{uuid.uuid4().hex[:12]}"
    ws_dir = os.path.abspath(os.path.join(workspace_root, run_id))
    os.makedirs(ws_dir, exist_ok=True)
    now = utcnow()

    overrides: dict[str, Any] = {
        "draft_harness": req.draft_harness,
        "review_harness": req.review_harness,
        "node_harnesses": dict(req.harness_overrides),
        "node_scenarios": dict(req.node_scenario_overrides),
        "budget_overrides": dict(req.budget_overrides),
    }

    run = WorkflowRun(
        id=run_id,
        tenant_id=str(tenant_id or "default")[:64],
        template_id=template_row.id,
        template_name=template_row.name,
        template_version=template_row.version,
        objective=req.objective,
        acceptance_criteria_json=list(req.acceptance_criteria),
        workspace_dir=ws_dir,
        state="running",
        rework_round=0,
        max_rework_rounds=dag.template.max_rework_rounds,
        harness_overrides_json=overrides,
        created_at=now,
        updated_at=now,
    )
    session.add(run)
    session.add(RunEventCursor(run_id=run_id, last_seq=0))
    await session.flush()

    nodes: list[NodeRun] = []
    for key in dag.topo_order:
        spec = dag.nodes_by_key[key]
        if key in req.harness_overrides:
            harness = req.harness_overrides[key]
        elif spec.type == "agent":
            harness = req.draft_harness
        elif spec.type == "review":
            harness = req.review_harness
        elif spec.type == "verify":
            harness = "verify"
        else:
            harness = "human"
        nr = NodeRun(
            id=f"node_{uuid.uuid4().hex[:12]}",
            run_id=run_id,
            node_key=spec.key,
            node_type=spec.type,
            name=spec.name,
            workdir_subdir=spec.workdir_subdir,
            harness=harness,
            state="pending",
            attempt=0,
            fencing_token=0,
            updated_at=now,
        )
        session.add(nr)
        nodes.append(nr)

    await session.commit()
    return run, nodes


async def transition_node_cas(
    session: AsyncSession,
    node_run_id: str,
    expected_fencing_token: int,
    expected_states: tuple[str, ...],
    values: dict[str, Any],
    *,
    extra_where: tuple[Any, ...] = (),
) -> bool:
    """Atomically advance a node_runs row guarded by fencing_token, state, and optional predicates."""
    payload = dict(values)
    payload.setdefault("updated_at", utcnow())
    stmt = (
        update(NodeRun)
        .where(
            NodeRun.id == node_run_id,
            NodeRun.fencing_token == expected_fencing_token,
            NodeRun.state.in_(expected_states),
            *extra_where,
        )
        .values(**payload)
    )
    result = await session.execute(stmt)
    return (result.rowcount or 0) == 1


def compute_ready_nodes(
    dag: ValidatedDAG,
    node_rows: list[NodeRun],
) -> list[NodeRun]:
    """Return queued/pending nodes whose deps succeeded and have no runtime write conflicts."""
    by_key = {n.node_key: n for n in node_rows}
    # Only currently active/quarantined nodes hold an existing workspace subdir lock.
    locked_writable_subdirs = [
        n.workdir_subdir
        for n in node_rows
        if n.state in {"running", "unknown"} and n.node_type in {"agent", "verify"}
    ]
    locked_any_subdirs = [
        n.workdir_subdir
        for n in node_rows
        if n.state in {"running", "unknown"} and n.node_type in {"agent", "verify", "review"}
    ]

    def _try_admit(nr: NodeRun) -> bool:
        spec = dag.nodes_by_key[nr.node_key]
        if not all(by_key[dep].state == "succeeded" for dep in spec.depends_on):
            return False
        if nr.node_type in {"agent", "verify"}:
            if any(subdirs_overlap(nr.workdir_subdir, sub) for sub in locked_any_subdirs):
                return False
            locked_writable_subdirs.append(nr.workdir_subdir)
            locked_any_subdirs.append(nr.workdir_subdir)
        elif nr.node_type == "review":
            if any(subdirs_overlap(nr.workdir_subdir, sub) for sub in locked_writable_subdirs):
                return False
            locked_any_subdirs.append(nr.workdir_subdir)
        return True

    ready: list[NodeRun] = []
    # Pass 1: admit conflict-free manually re-queued nodes first.
    for key in dag.topo_order:
        nr = by_key[key]
        if nr.state == "queued" and _try_admit(nr):
            ready.append(nr)
    # Pass 2: admit conflict-free pending nodes against active + newly admitted queued locks.
    for key in dag.topo_order:
        nr = by_key[key]
        if nr.state == "pending" and _try_admit(nr):
            ready.append(nr)
    return ready


def build_handoff_context(
    run: WorkflowRun,
    dag: ValidatedDAG,
    node_rows: list[NodeRun],
    target_node: NodeRun,
) -> HandoffContext:
    """Assemble strict HandoffContext from upstream outputs (zero raw agent transcript)."""
    by_key = {n.node_key: n for n in node_rows}
    spec = dag.nodes_by_key[target_node.node_key]

    changed_files: list[ChangedFile] = []
    verify_results: list[VerifyResultItem] = []
    review_findings: list[ReviewFinding] = []
    summaries: list[str] = []
    from_node_id = ""
    from_harness = target_node.harness

    # Walk ancestors in topological order to collect latest verified facts
    ancestors = dag.ancestors.get(target_node.node_key, set())
    for key in dag.topo_order:
        if key not in ancestors and key not in spec.depends_on:
            continue
        up = by_key.get(key)
        if up is None:
            continue
        out = dict(up.output_json or {})
        if key in spec.depends_on:
            from_node_id = up.id
            from_harness = up.harness
        if out.get("summary"):
            summaries.append(f"[{up.node_key}] {out['summary']}")
        for cf in out.get("changed_files") or []:
            try:
                changed_files.append(ChangedFile.model_validate(cf))
            except Exception:
                pass
        for vr in up.verify_results_json or []:
            try:
                verify_results.append(VerifyResultItem.model_validate(vr))
            except Exception:
                pass
        if isinstance(up.review_verdict_json, dict):
            for f in up.review_verdict_json.get("findings") or []:
                try:
                    review_findings.append(ReviewFinding.model_validate(f))
                except Exception:
                    pass

    # If target is being reworked, preserve the rework findings injected into handoff_in_json
    prior_handoff = dict(target_node.handoff_in_json or {})
    if prior_handoff.get("review_findings") and not review_findings:
        for f in prior_handoff["review_findings"]:
            try:
                review_findings.append(ReviewFinding.model_validate(f))
            except Exception:
                pass

    return HandoffContext(
        run_id=run.id,
        from_node_id=from_node_id or target_node.id,
        from_harness=from_harness,
        workspace_dir=run.workspace_dir,
        objective=run.objective,
        acceptance_criteria=list(run.acceptance_criteria_json or []),
        changed_files=changed_files,
        summary="\n".join(summaries).strip(),
        verify_results=verify_results,
        review_findings=review_findings,
        rework_round=run.rework_round,
    )


async def allocate_dispatch(
    session: AsyncSession,
    run: WorkflowRun,
    node_run: NodeRun,
    runner_id: str,
    lease_ttl_sec: float,
    *,
    expected_round: int | None = None,
    expected_token: int | None = None,
) -> Dispatch | None:
    """Revalidate the candidate under Run -> Nodes locks before issuing a lease."""
    # populate_existing refreshes objects in place, including the caller's own rows.
    old_token = node_run.fencing_token if expected_token is None else expected_token
    old_round = run.rework_round if expected_round is None else expected_round
    locked_run = await _lock_run_for_update(session, run.id)
    if (
        locked_run is None
        or locked_run.state not in {"running", "waiting_human"}
        or locked_run.rework_round != old_round
    ):
        await session.commit()
        return None
    nodes = await _lock_run_nodes_for_update(session, locked_run.id)
    locked_nr = next((n for n in nodes if n.id == node_run.id), None)
    if (
        locked_nr is None
        or locked_nr.fencing_token != old_token
        or locked_nr.node_type == "approval"
        or locked_nr.state not in {"pending", "queued"}
    ):
        await session.commit()
        return None

    template = await session.get(WorkflowTemplate, locked_run.template_id)
    if template is None or locked_nr not in compute_ready_nodes(load_validated_dag(template), nodes):
        await session.commit()
        return None

    now = utcnow()
    new_token = old_token + 1
    dispatch_id = f"dsp_{uuid.uuid4().hex[:12]}"
    lease_expires = now + timedelta(seconds=lease_ttl_sec)

    ok = await transition_node_cas(
        session,
        locked_nr.id,
        old_token,
        ("pending", "queued"),
        {
            "state": "running",
            "attempt": locked_nr.attempt + 1,
            "fencing_token": new_token,
            "active_dispatch_id": dispatch_id,
            "lease_owner": runner_id,
            "lease_expires_at": lease_expires,
            "started_at": locked_nr.started_at or now,
            "completed_at": None,
            "error": "",
        },
    )
    if not ok:
        await session.rollback()
        return None

    dispatch = Dispatch(
        id=dispatch_id,
        run_id=locked_run.id,
        node_run_id=locked_nr.id,
        runner_id=runner_id,
        harness=locked_nr.harness,
        fencing_token=new_token,
        state="running",
        ack_seq=0,
        max_seq=0,
        created_at=now,
    )
    session.add(dispatch)
    # Keep the locked snapshot for the scheduler (expire_on_commit=False). A refresh
    # after commit could mix this dispatch with a subsequent rework round.
    await session.commit()
    return dispatch


async def expire_stale_leases(
    session: AsyncSession,
    grace_sec: float = 5.0,
    now: datetime | None = None,
) -> list[NodeRun]:
    """Move running nodes whose lease + grace expired into 'unknown' (never auto-rerun).

    The UPDATE re-checks state, fencing_token, and lease_expires_at < cutoff atomically so a
    concurrent renew_lease() commit cannot be overwritten by a stale SELECT snapshot.
    """
    current = now or utcnow()
    cutoff = current - timedelta(seconds=grace_sec)
    rows = list(
        (
            await session.scalars(
                select(NodeRun).where(
                    NodeRun.state == "running",
                    NodeRun.lease_expires_at.is_not(None),
                    NodeRun.lease_expires_at < cutoff,
                )
            )
        ).all()
    )
    expired: list[NodeRun] = []
    for nr in rows:
        ok = await transition_node_cas(
            session,
            nr.id,
            nr.fencing_token,
            ("running",),
            {"state": "unknown", "updated_at": current},
            extra_where=(
                NodeRun.lease_expires_at.is_not(None),
                NodeRun.lease_expires_at < cutoff,
            ),
        )
        if ok:
            await session.refresh(nr)
            expired.append(nr)
    if expired:
        await session.commit()
    return expired


async def renew_lease(
    session: AsyncSession,
    node_run_id: str,
    fencing_token: int,
    lease_ttl_sec: float,
) -> bool:
    """Extend lease while fencing_token and running state still match."""
    new_expiry = utcnow() + timedelta(seconds=lease_ttl_sec)
    ok = await transition_node_cas(
        session,
        node_run_id,
        fencing_token,
        ("running",),
        {"lease_expires_at": new_expiry},
    )
    if ok:
        await session.commit()
    return ok


async def adjudicate_reconnect_claim(
    session: AsyncSession,
    runner_id: str,
    report: ActiveDispatchReport,
    lease_ttl_sec: float = 30.0,
) -> ClaimDecision:
    """Deterministic claim adjudication on Runner reconnect handshake (Lock order: NodeRun -> Dispatch)."""
    route = (
        await session.execute(
            select(Dispatch.run_id, Dispatch.node_run_id).where(Dispatch.id == report.dispatch_id)
        )
    ).first()
    if route is None:
        return ClaimDecision(
            dispatch_id=report.dispatch_id,
            action="abort",
            ack_seq=0,
            reason="unknown_dispatch",
        )
    _, target_node_id = str(route[0]), str(route[1])

    # Level 2 -> Level 3 locking with current read
    if not _is_mysql(session):
        await session.execute(
            update(NodeRun)
            .where(NodeRun.id == target_node_id)
            .values(updated_at=NodeRun.updated_at)
        )
    node_run = await _lock_node_for_update(session, target_node_id)
    dispatches = await _lock_dispatches_for_update(session, [report.dispatch_id])
    dispatch = dispatches.get(report.dispatch_id)
    if dispatch is None:
        await session.commit()
        return ClaimDecision(
            dispatch_id=report.dispatch_id,
            action="abort",
            ack_seq=0,
            reason="unknown_dispatch",
        )
    if node_run is None:
        ack_val = int(dispatch.ack_seq)
        await session.commit()
        return ClaimDecision(
            dispatch_id=report.dispatch_id,
            action="abort",
            ack_seq=ack_val,
            reason="missing_node_run",
        )

    # Already durably accepted result for this exact (dispatch_id, fencing_token, runner_id):
    # allow Runner to reconnect and receive idempotent job.result.ack without mutating node state.
    if (
        dispatch.result_received_at is not None
        and dispatch.fencing_token == report.fencing_token
        and dispatch.runner_id == runner_id
    ):
        ack_val = int(dispatch.ack_seq)
        outcome_val = dispatch.result_outcome or dispatch.state
        await session.commit()
        return ClaimDecision(
            dispatch_id=report.dispatch_id,
            action="claim",
            ack_seq=ack_val,
            result_acked=False,
            result_outcome=outcome_val,
            reason="result_already_received",
        )

    # Check exact fencing_token & active dispatch ownership (must belong to reconnecting runner)
    is_claimable_state = node_run.state in {"unknown", "running"} and dispatch.state == "running"
    token_matches = (
        node_run.fencing_token == report.fencing_token
        and dispatch.fencing_token == report.fencing_token
        and dispatch.runner_id == runner_id
        and node_run.active_dispatch_id == report.dispatch_id
    )
    if not is_claimable_state or not token_matches or dispatch.abort_requested_at is not None:
        ack_val = int(dispatch.ack_seq)
        reason = f"stale_or_superseded(node_state={node_run.state},db_token={node_run.fencing_token})"
        if token_matches and dispatch.state == "running":
            dispatch.state = "stale"
            dispatch.finished_at = dispatch.finished_at or utcnow()
        await session.commit()
        return ClaimDecision(
            dispatch_id=report.dispatch_id,
            action="abort",
            ack_seq=ack_val,
            reason=reason,
        )

    # Claim recovery: renew lease and move unknown -> running via CAS
    now = utcnow()
    new_expiry = now + timedelta(seconds=lease_ttl_sec)
    ok = await transition_node_cas(
        session,
        node_run.id,
        report.fencing_token,
        ("unknown", "running"),
        {
            "state": "running",
            "lease_owner": runner_id,
            "lease_expires_at": new_expiry,
        },
    )
    if not ok:
        ack_val = int(dispatch.ack_seq)
        await session.rollback()
        return ClaimDecision(
            dispatch_id=report.dispatch_id,
            action="abort",
            ack_seq=ack_val,
            reason="cas_race_lost",
        )

    await session.commit()
    return ClaimDecision(
        dispatch_id=report.dispatch_id,
        action="claim",
        ack_seq=int(dispatch.ack_seq),
        reason="claimed",
    )


async def manual_redispatch_unknown(
    session: AsyncSession,
    run_id: str,
    node_key: str,
    reason: str = "manual_redispatch",
) -> tuple[NodeRun, str | None]:
    """Operator manually re-queues an unknown node, bumping fencing_token to fence off old Runner."""
    run = await _lock_run_for_update(session, run_id)
    if run is None:
        await session.rollback()
        raise EngineError(f"Run '{run_id}' not found", status_code=404)
    if run.state in TERMINAL_RUN_STATES:
        state = run.state
        await session.rollback()
        raise EngineError(f"Run '{run_id}' is already in terminal state '{state}'", status_code=409)

    all_nodes = await _lock_run_nodes_for_update(session, run_id)
    nr = next((n for n in all_nodes if n.node_key == node_key), None)
    if nr is None:
        await session.rollback()
        raise EngineError(f"Node '{node_key}' not found in run '{run_id}'", status_code=404)
    if nr.state != "unknown":
        state = nr.state
        await session.rollback()
        raise EngineError(
            f"Node '{node_key}' is '{state}', only 'unknown' nodes can be redispatched",
            status_code=409,
        )

    old_dispatch_id = nr.active_dispatch_id
    old_dispatches = await _lock_dispatches_for_update(
        session, [old_dispatch_id] if old_dispatch_id else []
    )
    now = utcnow()
    ok = await transition_node_cas(
        session,
        nr.id,
        nr.fencing_token,
        ("unknown",),
        {
            "state": "queued",
            "fencing_token": nr.fencing_token + 1,
            "active_dispatch_id": None,
            "lease_owner": None,
            "lease_expires_at": None,
            "error": f"Redispatched: {reason}",
        },
    )
    if not ok:
        await session.rollback()
        raise EngineError("Concurrent state transition during redispatch", status_code=409)

    if old_dispatch_id:
        old_d = old_dispatches.get(old_dispatch_id)
        if old_d is not None:
            old_d.state = "stale"
            old_d.abort_requested_at = old_d.abort_requested_at or now
            old_d.finished_at = old_d.finished_at or now

    await session.commit()
    await session.refresh(nr)
    return nr, old_dispatch_id


async def manual_cancel_or_fail_node(
    session: AsyncSession,
    run_id: str,
    node_key: str,
    target_state: str,
    reason: str,
) -> tuple[NodeRun, str | None]:
    """Operator cancels or marks failed a running/unknown/waiting_human/queued node (Lock: Run->Nodes->Dispatches)."""
    assert target_state in {"cancelled", "failed"}
    run = await _lock_run_for_update(session, run_id)
    if run is None:
        await session.rollback()
        raise EngineError(f"Run '{run_id}' not found", status_code=404)
    all_nodes = await _lock_run_nodes_for_update(session, run_id)
    nr = next((n for n in all_nodes if n.node_key == node_key), None)
    if nr is None:
        await session.rollback()
        raise EngineError(f"Node '{node_key}' not found", status_code=404)
    if nr.state in TERMINAL_NODE_STATES:
        state = nr.state
        await session.rollback()
        raise EngineError(f"Node '{node_key}' already in terminal state '{state}'", status_code=409)

    old_dispatch_id = nr.active_dispatch_id
    active_dsp_ids = [n.active_dispatch_id for n in all_nodes if n.active_dispatch_id]
    locked_dispatches = await _lock_dispatches_for_update(session, active_dsp_ids)

    now = utcnow()
    ok = await transition_node_cas(
        session,
        nr.id,
        nr.fencing_token,
        ("pending", "queued", "running", "unknown", "waiting_human"),
        {
            "state": target_state,
            "fencing_token": nr.fencing_token + 1,
            "active_dispatch_id": None,
            "lease_expires_at": None,
            "completed_at": now,
            "error": reason,
        },
    )
    if not ok:
        await session.rollback()
        raise EngineError("Concurrent state transition", status_code=409)

    for dsp_id, dsp in locked_dispatches.items():
        if dsp_id == old_dispatch_id:
            dsp.state = target_state
            dsp.abort_requested_at = dsp.abort_requested_at or now
            dsp.finished_at = dsp.finished_at or now
        else:
            invalidate_locked_peer(dsp, now)

    if run.state not in TERMINAL_RUN_STATES:
        run.state = target_state
        run.error = reason
        run.completed_at = now
        run.updated_at = now

    await session.commit()
    await session.refresh(nr)
    return nr, old_dispatch_id


def invalidate_locked_peer(dispatch: Dispatch, now: datetime) -> bool:
    """Fence an unfinished peer and persist its cleanup in the caller's transaction."""
    if dispatch.result_received_at is not None or dispatch.abort_requested_at is not None:
        return False
    dispatch.state = "stale"
    # MySQL DATETIME can round fractional seconds into the future.
    dispatch.peer_abort_due_at = now.replace(microsecond=0)
    dispatch.abort_requested_at = now
    dispatch.finished_at = dispatch.finished_at or now
    return True


async def _invalidate_peer_dispatches_in_tx(
    session: AsyncSession,
    nodes: list[NodeRun],
    *,
    exclude_dispatch_id: str | None = None,
    now: datetime,
) -> list[str]:
    """Lock and mark unaccepted active peer dispatches stale in stable id ASC order."""
    candidate_ids = [
        n.active_dispatch_id
        for n in nodes
        if n.active_dispatch_id and n.active_dispatch_id != exclude_dispatch_id
    ]
    if not candidate_ids:
        return []
    locked = await _lock_dispatches_for_update(session, candidate_ids)
    invalidated = [d.id for d in locked.values() if invalidate_locked_peer(d, now)]
    if invalidated:
        await session.flush()
    return invalidated


async def _trigger_rework_in_tx(
    session: AsyncSession,
    run: WorkflowRun,
    dag: ValidatedDAG,
    trigger_node: NodeRun,
    all_nodes: list[NodeRun],
    findings: list[ReviewFinding],
    summary: str,
    *,
    source_dispatch: Dispatch | None = None,
    now: datetime | None = None,
) -> tuple[str, str, list[str]]:
    """Rewind DAG to nearest upstream agent or enter 'blocked' inside caller's locked transaction.

    Caller must already hold WorkflowRun (Level 1) and all NodeRun (Level 2) locks and owns commit/rollback.
    """
    ts = now or utcnow()
    if run.state in TERMINAL_RUN_STATES:
        raise _CasConflictError(f"Run {run.id} already terminal ({run.state})")

    target_key = dag.rework_targets.get(trigger_node.node_key)
    if target_key is None or run.rework_round >= run.max_rework_rounds:
        err_msg = (
            f"Rework limit reached ({run.rework_round}/{run.max_rework_rounds}): {summary}"
            if target_key
            else f"No upstream agent rework target: {summary}"
        )
        ok = await transition_node_cas(
            session,
            trigger_node.id,
            trigger_node.fencing_token,
            ("rework", "running", "waiting_human"),
            {
                "state": "blocked",
                "fencing_token": trigger_node.fencing_token + 1,
                "active_dispatch_id": None,
                "lease_owner": None,
                "lease_expires_at": None,
                "completed_at": ts,
                "error": err_msg,
                "updated_at": ts,
            },
        )
        if not ok:
            raise _CasConflictError("Trigger node CAS missed while transitioning to blocked")
        invalidated = await _invalidate_peer_dispatches_in_tx(
            session,
            all_nodes,
            exclude_dispatch_id=source_dispatch.id if source_dispatch is not None else None,
            now=ts,
        )
        run_res = await session.execute(
            update(WorkflowRun)
            .where(
                WorkflowRun.id == run.id,
                WorkflowRun.state.notin_(TERMINAL_RUN_STATES),
            )
            .values(
                state="blocked",
                error=err_msg,
                completed_at=ts,
                updated_at=ts,
            )
        )
        if (run_res.rowcount or 0) != 1:
            raise _CasConflictError("WorkflowRun CAS missed while transitioning to blocked")
        if source_dispatch is not None:
            source_dispatch.result_outcome = "blocked"
        await session.flush()
        return "blocked", err_msg, invalidated

    new_round = run.rework_round + 1
    run_res = await session.execute(
        update(WorkflowRun)
        .where(
            WorkflowRun.id == run.id,
            WorkflowRun.rework_round == run.rework_round,
            WorkflowRun.state.notin_(TERMINAL_RUN_STATES),
        )
        .values(
            rework_round=new_round,
            state="running",
            updated_at=ts,
        )
    )
    if (run_res.rowcount or 0) != 1:
        raise _CasConflictError("WorkflowRun rework_round CAS missed")

    reset_keys = rework_reset_set(dag, target_key)
    reset_nodes = [nr for nr in all_nodes if nr.node_key in reset_keys]
    invalidated = await _invalidate_peer_dispatches_in_tx(
        session,
        reset_nodes,
        exclude_dispatch_id=source_dispatch.id if source_dispatch is not None else None,
        now=ts,
    )

    for nr in reset_nodes:
        values: dict[str, Any] = {
            "state": "pending",
            "fencing_token": nr.fencing_token + 1,
            "active_dispatch_id": None,
            "lease_owner": None,
            "lease_expires_at": None,
            "completed_at": None,
            "error": "",
            "updated_at": ts,
        }
        if nr.node_key == target_key:
            values["handoff_in_json"] = {
                "rework_round": new_round,
                "rework_trigger_node": trigger_node.node_key,
                "summary": summary,
                "review_findings": [f.model_dump(mode="json") for f in findings],
            }
        else:
            values["handoff_in_json"] = None
            values["review_verdict_json"] = None
            values["verify_results_json"] = None
            values["output_json"] = None
        ok = await transition_node_cas(
            session,
            nr.id,
            nr.fencing_token,
            (
                "pending",
                "queued",
                "running",
                "unknown",
                "succeeded",
                "failed",
                "rework",
                "waiting_human",
            ),
            values,
        )
        if not ok:
            raise _CasConflictError(f"Rework reset CAS missed for node '{nr.node_key}'")

    if source_dispatch is not None:
        source_dispatch.result_outcome = "rework"
    await session.flush()
    return "rework", summary, invalidated


async def trigger_rework(
    session: AsyncSession,
    run: WorkflowRun,
    dag: ValidatedDAG,
    trigger_node: NodeRun,
    findings: list[ReviewFinding],
    summary: str,
    *,
    source_dispatch: Dispatch | None = None,
) -> str:
    """Standalone transactional wrapper for triggering rework."""
    try:
        locked_run = await _lock_run_for_update(session, run.id)
        if locked_run is None or locked_run.state in TERMINAL_RUN_STATES:
            await session.rollback()
            return "stale"
        all_nodes = await _lock_run_nodes_for_update(session, run.id)
        locked_trigger = next((n for n in all_nodes if n.id == trigger_node.id), None)
        if locked_trigger is None:
            await session.rollback()
            return "stale"
        locked_src = None
        if source_dispatch is not None:
            locked_src = (
                await _lock_dispatches_for_update(session, [source_dispatch.id])
            ).get(source_dispatch.id)
        outcome, _, _ = await _trigger_rework_in_tx(
            session,
            locked_run,
            dag,
            locked_trigger,
            all_nodes,
            findings,
            summary,
            source_dispatch=locked_src,
        )
        await session.commit()
        await session.refresh(locked_trigger)
        await session.refresh(locked_run)
        return outcome
    except _CasConflictError:
        await session.rollback()
        return "stale"
    except Exception:
        await session.rollback()
        raise


async def _advance_run_in_tx(
    session: AsyncSession,
    run: WorkflowRun,
    dag: ValidatedDAG,
    all_nodes: list[NodeRun],
    *,
    now: datetime | None = None,
    touch_updated_at: bool = True,
) -> bool:
    """Advance ready pending approval nodes to waiting_human and align WorkflowRun state in-tx.

    Caller must hold WorkflowRun (Level 1) and NodeRun (Level 2) locks and owns commit/rollback.
    Returns True if any approval node or WorkflowRun state transitioned.
    """
    if run.state in TERMINAL_RUN_STATES:
        return False

    ts = now or utcnow()
    by_key = {n.node_key: n for n in all_nodes}
    changed = False

    for key in dag.topo_order:
        nr = by_key.get(key)
        if nr is None:
            continue
        if nr.state == "pending" and nr.node_type == "approval":
            deps = dag.nodes_by_key[nr.node_key].depends_on
            if all(by_key[d].state == "succeeded" for d in deps):
                ok = await transition_node_cas(
                    session,
                    nr.id,
                    nr.fencing_token,
                    ("pending",),
                    {
                        "state": "waiting_human",
                        "fencing_token": nr.fencing_token + 1,
                        "started_at": nr.started_at or ts,
                        "updated_at": ts,
                    },
                )
                if not ok:
                    raise _CasConflictError(
                        f"Approval transition CAS missed for node '{nr.node_key}'"
                    )
                await session.refresh(nr)
                changed = True

    if any(n.state == "waiting_human" for n in all_nodes):
        desired_state = "waiting_human"
        run_values: dict[str, Any] = {"state": "waiting_human", "updated_at": ts}
    elif all(n.state == "succeeded" for n in all_nodes):
        desired_state = "succeeded"
        run_values = {"state": "succeeded", "completed_at": ts, "updated_at": ts}
    else:
        desired_state = "running"
        run_values = {"state": "running", "updated_at": ts}

    state_changed = run.state != desired_state or (
        desired_state == "succeeded" and run.completed_at is None
    )
    if not changed and not state_changed and not touch_updated_at:
        return False

    res = await session.execute(
        update(WorkflowRun)
        .where(
            WorkflowRun.id == run.id,
            WorkflowRun.state.notin_(TERMINAL_RUN_STATES),
        )
        .values(**run_values)
    )
    if (res.rowcount or 0) != 1:
        raise _CasConflictError(f"WorkflowRun advance CAS missed for run '{run.id}'")
    await session.flush()
    return changed or state_changed


async def _check_and_advance_run(
    session: AsyncSession,
    run: WorkflowRun,
    dag: ValidatedDAG,
) -> None:
    """Standalone wrapper locking Run -> Nodes, advancing approvals/run state, and committing."""
    locked_run = await _lock_run_for_update(session, run.id)
    if locked_run is None or locked_run.state in TERMINAL_RUN_STATES:
        await session.rollback()
        return
    all_nodes = await _lock_run_nodes_for_update(session, run.id)
    await _advance_run_in_tx(session, locked_run, dag, all_nodes)
    await session.commit()
    await session.refresh(locked_run)


async def process_node_completion(
    session: AsyncSession,
    *,
    run_id: str,
    node_run_id: str,
    fencing_token: int,
    dispatch_id: str,
    status: str,
    output: dict[str, Any] | None = None,
    error: str = "",
    runner_id: str | None = None,
    event_repo: EventRepository | None = None,
) -> NodeCompletionResult:
    """Apply Runner result with per-run serialization (Lock: Run -> Nodes -> Dispatches -> Cursor -> Event) and single commit."""
    now = utcnow()
    out_dict = dict(output or {})

    async def _recover_duplicate_or_stale() -> NodeCompletionResult:
        await session.rollback()
        fresh_d = await session.scalar(
            select(Dispatch)
            .where(Dispatch.id == dispatch_id)
            .execution_options(populate_existing=True)
        )
        if (
            fresh_d is not None
            and fresh_d.result_received_at is not None
            and fresh_d.fencing_token == fencing_token
        ):
            return NodeCompletionResult(
                outcome="duplicate",
                run_id=fresh_d.run_id,
                node_run_id=fresh_d.node_run_id,
                accepted_outcome=fresh_d.result_outcome or fresh_d.state,
            )
        return NodeCompletionResult(outcome="stale", run_id=run_id, node_run_id=node_run_id)

    try:
        # Strict Lock Order: Level 1 WorkflowRun -> Level 2 NodeRun(id ASC) -> Level 3 Dispatch(id ASC)
        run = await _lock_run_for_update(session, run_id)
        if run is None:
            await session.commit()
            return NodeCompletionResult(outcome="ignored", run_id=run_id, node_run_id=node_run_id)

        all_nodes = await _lock_run_nodes_for_update(session, run_id)
        nr = next((n for n in all_nodes if n.id == node_run_id), None)
        if nr is None:
            await session.commit()
            return NodeCompletionResult(outcome="ignored", run_id=run_id, node_run_id=node_run_id)

        locked_dispatches = await _lock_dispatches_for_update(session, [dispatch_id])
        dispatch = locked_dispatches.get(dispatch_id)
        if dispatch is None:
            await session.commit()
            return NodeCompletionResult(outcome="stale", run_id=run_id, node_run_id=node_run_id)
        if dispatch.run_id != run_id or dispatch.node_run_id != node_run_id:
            await session.commit()
            return NodeCompletionResult(outcome="stale", run_id=run_id, node_run_id=node_run_id)
        if runner_id is not None and dispatch.runner_id != runner_id:
            await session.commit()
            return NodeCompletionResult(outcome="stale", run_id=run_id, node_run_id=node_run_id)

        # Idempotent duplicate detection by (dispatch_id, fencing_token) using durable receipt
        if dispatch.result_received_at is not None:
            accepted = dispatch.result_outcome or dispatch.state
            token_ok = dispatch.fencing_token == fencing_token
            await session.commit()
            if token_ok:
                return NodeCompletionResult(
                    outcome="duplicate",
                    run_id=run_id,
                    node_run_id=node_run_id,
                    accepted_outcome=accepted,
                )
            return NodeCompletionResult(outcome="stale", run_id=run_id, node_run_id=node_run_id)

        # Terminal Run protection: unaccepted results cannot mutate failed/cancelled/blocked/succeeded runs
        if run.state in TERMINAL_RUN_STATES:
            if dispatch.state == "running":
                dispatch.state = "stale"
                dispatch.abort_requested_at = dispatch.abort_requested_at or now
                dispatch.finished_at = dispatch.finished_at or now
            await session.commit()
            return NodeCompletionResult(outcome="stale", run_id=run_id, node_run_id=node_run_id)

        if (
            dispatch.fencing_token != fencing_token
            or dispatch.abort_requested_at is not None
            or nr.fencing_token != fencing_token
            or nr.active_dispatch_id != dispatch_id
            or dispatch.state != "running"
            or nr.state not in {"running", "unknown"}
        ):
            await session.commit()
            return NodeCompletionResult(outcome="stale", run_id=run_id, node_run_id=node_run_id)
        if nr.state == "unknown":
            await session.commit()
            return NodeCompletionResult(outcome="reclaim", run_id=run_id, node_run_id=node_run_id)

        tpl_row = await session.get(WorkflowTemplate, run.template_id)
        if tpl_row is None:
            await session.commit()
            return NodeCompletionResult(outcome="ignored", run_id=run_id, node_run_id=node_run_id)
        dag = load_validated_dag(tpl_row)

        def _record_dispatch_receipt(outcome_label: str) -> None:
            dispatch.state = "succeeded" if status == "succeeded" else "failed"
            dispatch.finished_at = now
            dispatch.result_received_at = now
            dispatch.result_status = str(status)[:32]
            dispatch.result_outcome = str(outcome_label)[:32]

        invalidated_dispatches: list[str] = []
        outcome = "succeeded"
        effective_error = error

        if status != "succeeded":
            effective_error = error or "Node execution failed"
            ok = await transition_node_cas(
                session,
                nr.id,
                fencing_token,
                ("running",),
                {
                    "state": "failed",
                    "output_json": out_dict,
                    "verify_results_json": out_dict.get("verify_results"),
                    "error": effective_error,
                    "completed_at": now,
                    "lease_expires_at": None,
                    "updated_at": now,
                },
            )
            if not ok:
                raise _CasConflictError("Node failed CAS missed")
            _record_dispatch_receipt("failed")
            invalidated_dispatches = await _invalidate_peer_dispatches_in_tx(
                session, all_nodes, exclude_dispatch_id=dispatch.id, now=now
            )
            run_res = await session.execute(
                update(WorkflowRun)
                .where(WorkflowRun.id == run.id, WorkflowRun.state.notin_(TERMINAL_RUN_STATES))
                .values(
                    state="failed",
                    error=error or f"Node {nr.node_key} failed",
                    completed_at=now,
                    updated_at=now,
                )
            )
            if (run_res.rowcount or 0) != 1:
                raise _CasConflictError("WorkflowRun failed CAS missed")
            outcome = "failed"
        elif nr.node_type == "review":
            try:
                verdict = ReviewVerdict.model_validate(out_dict.get("review_verdict") or out_dict)
            except Exception as exc:
                effective_error = f"Invalid review verdict JSON: {exc}"
                ok = await transition_node_cas(
                    session,
                    nr.id,
                    fencing_token,
                    ("running",),
                    {
                        "state": "failed",
                        "error": effective_error,
                        "completed_at": now,
                        "lease_expires_at": None,
                        "updated_at": now,
                    },
                )
                if not ok:
                    raise _CasConflictError("Invalid review JSON CAS missed")
                _record_dispatch_receipt("failed")
                invalidated_dispatches = await _invalidate_peer_dispatches_in_tx(
                    session, all_nodes, exclude_dispatch_id=dispatch.id, now=now
                )
                run_res = await session.execute(
                    update(WorkflowRun)
                    .where(WorkflowRun.id == run.id, WorkflowRun.state.notin_(TERMINAL_RUN_STATES))
                    .values(
                        state="failed",
                        error=f"Invalid review verdict JSON from {nr.node_key}",
                        completed_at=now,
                        updated_at=now,
                    )
                )
                if (run_res.rowcount or 0) != 1:
                    raise _CasConflictError("WorkflowRun invalid review CAS missed")
                outcome = "failed"
            else:
                if verdict.verdict == "block":
                    ok = await transition_node_cas(
                        session,
                        nr.id,
                        fencing_token,
                        ("running",),
                        {
                            "state": "rework",
                            "output_json": out_dict,
                            "review_verdict_json": verdict.model_dump(mode="json"),
                            "error": verdict.summary,
                            "completed_at": now,
                            "lease_expires_at": None,
                            "updated_at": now,
                        },
                    )
                    if not ok:
                        raise _CasConflictError("Review block CAS missed")
                    await session.refresh(nr)
                    _record_dispatch_receipt("rework")
                    await session.flush()
                    outcome, effective_error, invalidated_dispatches = await _trigger_rework_in_tx(
                        session,
                        run,
                        dag,
                        nr,
                        all_nodes,
                        verdict.findings,
                        verdict.summary,
                        source_dispatch=dispatch,
                        now=now,
                    )
                else:
                    ok = await transition_node_cas(
                        session,
                        nr.id,
                        fencing_token,
                        ("running",),
                        {
                            "state": "succeeded",
                            "output_json": out_dict,
                            "review_verdict_json": verdict.model_dump(mode="json"),
                            "completed_at": now,
                            "lease_expires_at": None,
                            "updated_at": now,
                        },
                    )
                    if not ok:
                        raise _CasConflictError("Review pass CAS missed")
                    await session.refresh(nr)
                    _record_dispatch_receipt("succeeded")
                    await session.flush()
                    await _advance_run_in_tx(session, run, dag, all_nodes, now=now)
                    outcome = "succeeded"
        else:
            ok = await transition_node_cas(
                session,
                nr.id,
                fencing_token,
                ("running",),
                {
                    "state": "succeeded",
                    "output_json": out_dict,
                    "verify_results_json": out_dict.get("verify_results"),
                    "completed_at": now,
                    "lease_expires_at": None,
                    "updated_at": now,
                },
            )
            if not ok:
                raise _CasConflictError("Node succeeded CAS missed")
            await session.refresh(nr)
            _record_dispatch_receipt("succeeded")
            await session.flush()
            await _advance_run_in_tx(session, run, dag, all_nodes, now=now)
            outcome = "succeeded"

        await session.flush()

        # Level 4 -> Level 5: Atomically append deterministic completion event in the SAME transaction
        completion_event = None
        if outcome in {"succeeded", "failed", "rework", "blocked"}:
            if event_repo is None:
                event_repo = EventRepository()
            synth_dispatch_id = make_result_event_dispatch_id(dispatch_id, fencing_token)
            event_error = (
                error
                if error
                else (effective_error if outcome in {"failed", "blocked"} else "")
            )
            completion_event = await event_repo.append_hub_event_in_tx(
                session,
                run_id=run.id,
                node_id=nr.id,
                event_type=f"node.{outcome}",
                payload={
                    "dispatch_id": dispatch_id,
                    "fencing_token": int(fencing_token),
                    "status": outcome,
                    "output": out_dict,
                    "error": event_error,
                },
                dispatch_id=synth_dispatch_id,
                fencing_token=fencing_token,
                seq=1,
                auto_next_seq=False,
            )
            if event_repo.before_commit_hook is not None and completion_event is not None:
                hook_res = event_repo.before_commit_hook([completion_event])
                if asyncio.iscoroutine(hook_res):
                    await hook_res

        await session.commit()
        return NodeCompletionResult(
            outcome=outcome,
            run_id=run.id,
            node_run_id=nr.id,
            accepted_outcome=outcome,
            effective_error=effective_error,
            completion_event=completion_event,
            invalidated_dispatch_ids=invalidated_dispatches,
        )
    except _CasConflictError:
        return await _recover_duplicate_or_stale()
    except Exception:
        await session.rollback()
        raise


async def apply_node_completion(
    session: AsyncSession,
    run_id: str,
    node_run_id: str,
    fencing_token: int,
    dispatch_id: str,
    status: str,
    output: dict[str, Any] | None = None,
    error: str = "",
    *,
    runner_id: str | None = None,
    event_repo: EventRepository | None = None,
) -> str:
    """Apply Runner result with strict fencing_token CAS and atomic dispatch result receipt."""
    res = await process_node_completion(
        session,
        run_id=run_id,
        node_run_id=node_run_id,
        fencing_token=fencing_token,
        dispatch_id=dispatch_id,
        status=status,
        output=output,
        error=error,
        runner_id=runner_id,
        event_repo=event_repo,
    )
    return res.outcome


async def reconcile_stuck_runs(
    db: Any,
    *,
    batch_limit: int = 50,
    after_run_id: str = "",
) -> tuple[list[str], str]:
    """Bounded maintenance scan advancing legacy stuck approval/terminal runs without online Runners.

    Reuses the exact same dependency check and _advance_run_in_tx transition logic.
    Returns (reconciled_run_ids, next_cursor_run_id).
    """
    limit = max(1, int(batch_limit))
    has_pending_approval = exists(
        select(1).where(
            NodeRun.run_id == WorkflowRun.id,
            NodeRun.node_type == "approval",
            NodeRun.state == "pending",
        )
    )
    has_waiting_human = exists(
        select(1).where(
            NodeRun.run_id == WorkflowRun.id,
            NodeRun.state == "waiting_human",
        )
    )
    has_any_node = exists(select(1).where(NodeRun.run_id == WorkflowRun.id))
    has_unsucceeded_node = exists(
        select(1).where(
            NodeRun.run_id == WorkflowRun.id,
            NodeRun.state != "succeeded",
        )
    )

    candidate_stmt = (
        select(WorkflowRun)
        .where(
            WorkflowRun.state.in_(("running", "waiting_human")),
            or_(
                has_pending_approval,
                (WorkflowRun.state == "running") & has_waiting_human,
                (WorkflowRun.state == "running") & has_any_node & not_(has_unsucceeded_node),
            ),
        )
        .order_by(WorkflowRun.id.asc())
        .limit(limit)
    )
    if after_run_id:
        candidate_stmt = candidate_stmt.where(WorkflowRun.id > after_run_id)

    async with db.session() as scan_session:
        candidates = list((await scan_session.scalars(candidate_stmt)).all())
        if not candidates:
            return [], ""

        next_cursor = candidates[-1].id if len(candidates) == limit else ""
        run_ids = [r.id for r in candidates]
        tpl_ids = {r.template_id for r in candidates}
        tpl_rows = list(
            (await scan_session.scalars(select(WorkflowTemplate).where(WorkflowTemplate.id.in_(tpl_ids)))).all()
        )
        dag_by_tpl = {tpl.id: load_validated_dag(tpl) for tpl in tpl_rows}
        all_nodes = list(
            (await scan_session.scalars(select(NodeRun).where(NodeRun.run_id.in_(run_ids)))).all()
        )
        nodes_by_run: dict[str, list[NodeRun]] = {}
        for nr in all_nodes:
            nodes_by_run.setdefault(nr.run_id, []).append(nr)

    # Read-only pre-filter: only lock & write runs that actually require advancement
    runs_to_advance: list[tuple[str, ValidatedDAG]] = []
    for run in candidates:
        dag = dag_by_tpl.get(run.template_id)
        if dag is None:
            continue
        node_rows = nodes_by_run.get(run.id, [])
        if not node_rows:
            continue
        by_key = {n.node_key: n for n in node_rows}
        ready_approval = any(
            nr.state == "pending"
            and nr.node_type == "approval"
            and all(by_key[d].state == "succeeded" for d in dag.nodes_by_key[nr.node_key].depends_on)
            for nr in node_rows
        )
        all_succeeded = all(n.state == "succeeded" for n in node_rows)
        has_waiting = any(n.state == "waiting_human" for n in node_rows)
        if (
            ready_approval
            or (all_succeeded and run.state != "succeeded")
            or (has_waiting and run.state != "waiting_human")
        ):
            runs_to_advance.append((run.id, dag))

    reconciled: list[str] = []
    for run_id, dag in runs_to_advance:
        async with db.session() as tx_session:
            try:
                locked_run = await _lock_run_for_update(tx_session, run_id)
                if locked_run is None or locked_run.state in TERMINAL_RUN_STATES:
                    await tx_session.rollback()
                    continue
                locked_nodes = await _lock_run_nodes_for_update(tx_session, run_id)
                changed = await _advance_run_in_tx(
                    tx_session, locked_run, dag, locked_nodes, touch_updated_at=False
                )
                if changed:
                    await tx_session.commit()
                    reconciled.append(run_id)
                else:
                    await tx_session.rollback()
            except _CasConflictError:
                await tx_session.rollback()
            except Exception:
                await tx_session.rollback()
                raise

    return reconciled, next_cursor


async def handle_approval(
    session: AsyncSession,
    run_id: str,
    node_key: str,
    decision: str,
    reason: str = "",
) -> tuple[WorkflowRun, NodeRun, str]:
    """Process human approve or reject on a waiting_human approval node under per-run lock."""
    run = await _lock_run_for_update(session, run_id)
    if run is None:
        await session.rollback()
        raise EngineError(f"Run '{run_id}' not found", status_code=404)
    if run.state in TERMINAL_RUN_STATES:
        state = run.state
        await session.rollback()
        raise EngineError(f"Run '{run_id}' is already in terminal state '{state}'", status_code=409)

    all_nodes = await _lock_run_nodes_for_update(session, run_id)
    nr = next((n for n in all_nodes if n.node_key == node_key), None)
    if nr is None:
        await session.rollback()
        raise EngineError(f"Node '{node_key}' not found", status_code=404)
    if nr.node_type != "approval":
        await session.rollback()
        raise EngineError(f"Node '{node_key}' is not an approval gate", status_code=422)
    if nr.state != "waiting_human":
        state = nr.state
        await session.rollback()
        raise EngineError(
            f"Approval node '{node_key}' is '{state}', expected 'waiting_human'",
            status_code=409,
        )

    tpl_row = await session.get(WorkflowTemplate, run.template_id)
    assert tpl_row is not None
    dag = load_validated_dag(tpl_row)
    now = utcnow()

    try:
        if decision == "approve":
            ok = await transition_node_cas(
                session,
                nr.id,
                nr.fencing_token,
                ("waiting_human",),
                {
                    "state": "succeeded",
                    "fencing_token": nr.fencing_token + 1,
                    "output_json": {"decision": "approve", "reason": reason},
                    "completed_at": now,
                    "updated_at": now,
                },
            )
            if not ok:
                raise _CasConflictError("Concurrent approval transition")
            await session.refresh(nr)
            await _advance_run_in_tx(session, run, dag, all_nodes, now=now)
            await session.commit()
            await session.refresh(run)
            await session.refresh(nr)
            return run, nr, "approved"

        # Reject -> trigger rework inside the same locked transaction
        ok = await transition_node_cas(
            session,
            nr.id,
            nr.fencing_token,
            ("waiting_human",),
            {
                "state": "rework",
                "fencing_token": nr.fencing_token + 1,
                "output_json": {"decision": "reject", "reason": reason},
                "error": reason or "Rejected by human reviewer",
                "completed_at": now,
                "updated_at": now,
            },
        )
        if not ok:
            raise _CasConflictError("Concurrent approval transition")
        await session.refresh(nr)
        finding = ReviewFinding(
            severity="critical",
            file="signoff",
            message=reason or "Human operator rejected delivery and requested rework.",
        )
        outcome, _, _ = await _trigger_rework_in_tx(
            session,
            run,
            dag,
            nr,
            all_nodes,
            [finding],
            reason or "Human rejected sign-off",
            now=now,
        )
        await session.commit()
        await session.refresh(run)
        await session.refresh(nr)
        return run, nr, outcome
    except _CasConflictError as exc:
        await session.rollback()
        raise EngineError(str(exc) or "Concurrent approval transition", status_code=409) from exc
    except Exception:
        await session.rollback()
        raise
