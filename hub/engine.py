"""Persistent DAG state machine, CAS fencing transitions, unknown/claim adjudication, and rework."""
from __future__ import annotations

import os
import uuid
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from .dag import ValidatedDAG, rework_reset_set, subdirs_overlap, validate_template
from .db import utcnow
from .models import Dispatch, NodeRun, WorkflowRun, WorkflowTemplate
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
) -> bool:
    """Atomically advance a node_runs row guarded by fencing_token and state CAS."""
    payload = dict(values)
    payload.setdefault("updated_at", utcnow())
    stmt = (
        update(NodeRun)
        .where(
            NodeRun.id == node_run_id,
            NodeRun.fencing_token == expected_fencing_token,
            NodeRun.state.in_(expected_states),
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
) -> Dispatch | None:
    """Atomically increment fencing_token, assign dispatch_id & lease, and set node running."""
    now = utcnow()
    old_token = node_run.fencing_token
    new_token = old_token + 1
    dispatch_id = f"dsp_{uuid.uuid4().hex[:12]}"
    lease_expires = now + timedelta(seconds=lease_ttl_sec)

    ok = await transition_node_cas(
        session,
        node_run.id,
        old_token,
        ("pending", "queued"),
        {
            "state": "running",
            "attempt": node_run.attempt + 1,
            "fencing_token": new_token,
            "active_dispatch_id": dispatch_id,
            "lease_owner": runner_id,
            "lease_expires_at": lease_expires,
            "started_at": node_run.started_at or now,
            "completed_at": None,
            "error": "",
        },
    )
    if not ok:
        return None

    dispatch = Dispatch(
        id=dispatch_id,
        run_id=run.id,
        node_run_id=node_run.id,
        runner_id=runner_id,
        harness=node_run.harness,
        fencing_token=new_token,
        state="running",
        ack_seq=0,
        max_seq=0,
        created_at=now,
    )
    session.add(dispatch)
    await session.commit()
    await session.refresh(node_run)
    await session.refresh(dispatch)
    return dispatch


async def mark_running_unknown_on_startup(session: AsyncSession) -> list[NodeRun]:
    """Quarantine any in-flight 'running' nodes into 'unknown' when Hub restarts."""
    now = utcnow()
    rows = list(
        (await session.scalars(select(NodeRun).where(NodeRun.state == "running"))).all()
    )
    quarantined: list[NodeRun] = []
    for nr in rows:
        ok = await transition_node_cas(
            session,
            nr.id,
            nr.fencing_token,
            ("running",),
            {"state": "unknown", "lease_expires_at": now},
        )
        if ok:
            await session.refresh(nr)
            quarantined.append(nr)
    if quarantined:
        await session.commit()
    return quarantined


async def expire_stale_leases(
    session: AsyncSession,
    grace_sec: float = 5.0,
    now: datetime | None = None,
) -> list[NodeRun]:
    """Move running nodes whose lease + grace expired into 'unknown' (never auto-rerun)."""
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
            {"state": "unknown"},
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
    """Deterministic claim adjudication on Runner reconnect handshake."""
    dispatch = await session.get(Dispatch, report.dispatch_id)
    if dispatch is None:
        return ClaimDecision(
            dispatch_id=report.dispatch_id,
            action="abort",
            ack_seq=0,
            reason="unknown_dispatch",
        )

    node_run = await session.get(NodeRun, dispatch.node_run_id)
    if node_run is None:
        return ClaimDecision(
            dispatch_id=report.dispatch_id,
            action="abort",
            ack_seq=dispatch.ack_seq,
            reason="missing_node_run",
        )

    # Check exact fencing_token & active dispatch ownership (must belong to reconnecting runner)
    is_claimable_state = node_run.state in {"unknown", "running"}
    token_matches = (
        node_run.fencing_token == report.fencing_token
        and dispatch.fencing_token == report.fencing_token
        and dispatch.runner_id == runner_id
        and node_run.active_dispatch_id == report.dispatch_id
    )
    if not is_claimable_state or not token_matches or dispatch.abort_requested_at is not None:
        if dispatch.state == "running":
            dispatch.state = "stale"
            dispatch.finished_at = dispatch.finished_at or utcnow()
            await session.commit()
        return ClaimDecision(
            dispatch_id=report.dispatch_id,
            action="abort",
            ack_seq=dispatch.ack_seq,
            reason=f"stale_or_superseded(node_state={node_run.state},db_token={node_run.fencing_token})",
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
        return ClaimDecision(
            dispatch_id=report.dispatch_id,
            action="abort",
            ack_seq=dispatch.ack_seq,
            reason="cas_race_lost",
        )

    await session.commit()
    return ClaimDecision(
        dispatch_id=report.dispatch_id,
        action="claim",
        ack_seq=dispatch.ack_seq,
        reason="claimed",
    )


async def manual_redispatch_unknown(
    session: AsyncSession,
    run_id: str,
    node_key: str,
    reason: str = "manual_redispatch",
) -> tuple[NodeRun, str | None]:
    """Operator manually re-queues an unknown node, bumping fencing_token to fence off old Runner."""
    nr = await session.scalar(
        select(NodeRun).where(NodeRun.run_id == run_id, NodeRun.node_key == node_key)
    )
    if nr is None:
        raise EngineError(f"Node '{node_key}' not found in run '{run_id}'", status_code=404)
    if nr.state != "unknown":
        raise EngineError(
            f"Node '{node_key}' is '{nr.state}', only 'unknown' nodes can be redispatched",
            status_code=409,
        )

    old_dispatch_id = nr.active_dispatch_id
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
        raise EngineError("Concurrent state transition during redispatch", status_code=409)

    if old_dispatch_id:
        old_d = await session.get(Dispatch, old_dispatch_id)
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
    """Operator cancels or marks failed a running/unknown/waiting_human/queued node."""
    assert target_state in {"cancelled", "failed"}
    nr = await session.scalar(
        select(NodeRun).where(NodeRun.run_id == run_id, NodeRun.node_key == node_key)
    )
    if nr is None:
        raise EngineError(f"Node '{node_key}' not found", status_code=404)
    if nr.state in TERMINAL_NODE_STATES:
        raise EngineError(f"Node '{node_key}' already in terminal state '{nr.state}'", status_code=409)

    old_dispatch_id = nr.active_dispatch_id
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
        raise EngineError("Concurrent state transition", status_code=409)

    if old_dispatch_id:
        old_d = await session.get(Dispatch, old_dispatch_id)
        if old_d is not None:
            old_d.state = target_state
            old_d.abort_requested_at = old_d.abort_requested_at or now
            old_d.finished_at = old_d.finished_at or now

    run = await session.get(WorkflowRun, run_id)
    if run is not None and run.state not in TERMINAL_RUN_STATES:
        run.state = target_state
        run.error = reason
        run.completed_at = now
        run.updated_at = now

    await session.commit()
    await session.refresh(nr)
    return nr, old_dispatch_id


async def trigger_rework(
    session: AsyncSession,
    run: WorkflowRun,
    dag: ValidatedDAG,
    trigger_node: NodeRun,
    findings: list[ReviewFinding],
    summary: str,
) -> str:
    """Rewind DAG to nearest upstream agent via CAS or enter 'blocked' if cap reached."""
    now = utcnow()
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
                "completed_at": now,
                "error": err_msg,
            },
        )
        if not ok:
            return "stale"
        await session.execute(
            update(WorkflowRun)
            .where(
                WorkflowRun.id == run.id,
                WorkflowRun.state.notin_(TERMINAL_RUN_STATES),
            )
            .values(
                state="blocked",
                error=err_msg,
                completed_at=now,
                updated_at=now,
            )
        )
        await session.commit()
        await session.refresh(trigger_node)
        await session.refresh(run)
        return "blocked"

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
            updated_at=now,
        )
    )
    if (run_res.rowcount or 0) != 1:
        return "stale"

    reset_keys = rework_reset_set(dag, target_key)
    all_nodes = list(
        (await session.scalars(select(NodeRun).where(NodeRun.run_id == run.id))).all()
    )
    for nr in all_nodes:
        if nr.node_key not in reset_keys:
            continue
        if nr.active_dispatch_id:
            old_d = await session.get(Dispatch, nr.active_dispatch_id)
            if old_d is not None:
                old_d.state = "stale"
                old_d.abort_requested_at = old_d.abort_requested_at or now
                old_d.finished_at = old_d.finished_at or now
        values: dict[str, Any] = {
            "state": "pending",
            "fencing_token": nr.fencing_token + 1,
            "active_dispatch_id": None,
            "lease_owner": None,
            "lease_expires_at": None,
            "completed_at": None,
            "error": "",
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
        await transition_node_cas(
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

    await session.commit()
    await session.refresh(run)
    return "rework"


async def apply_node_completion(
    session: AsyncSession,
    run_id: str,
    node_run_id: str,
    fencing_token: int,
    dispatch_id: str,
    status: str,
    output: dict[str, Any] | None = None,
    error: str = "",
) -> str:
    """Apply Runner result with strict fencing_token CAS and advance DAG / rework / approval."""
    nr = await session.get(NodeRun, node_run_id)
    run = await session.get(WorkflowRun, run_id)
    if nr is None or run is None:
        return "ignored"

    if nr.fencing_token != fencing_token or nr.active_dispatch_id != dispatch_id:
        return "stale"

    tpl_row = await session.get(WorkflowTemplate, run.template_id)
    if tpl_row is None:
        return "ignored"
    dag = load_validated_dag(tpl_row)
    now = utcnow()
    out_dict = dict(output or {})

    dispatch = await session.get(Dispatch, dispatch_id)
    if dispatch is not None:
        dispatch.state = "succeeded" if status == "succeeded" else "failed"
        dispatch.finished_at = now

    if status != "succeeded":
        ok = await transition_node_cas(
            session,
            nr.id,
            fencing_token,
            ("running",),
            {
                "state": "failed",
                "output_json": out_dict,
                "verify_results_json": out_dict.get("verify_results"),
                "error": error or "Node execution failed",
                "completed_at": now,
                "lease_expires_at": None,
            },
        )
        if not ok:
            return "stale"
        run.state = "failed"
        run.error = error or f"Node {nr.node_key} failed"
        run.completed_at = now
        run.updated_at = now
        await session.commit()
        return "failed"

    # Handle node-type specific post-processing
    if nr.node_type == "review":
        try:
            verdict = ReviewVerdict.model_validate(out_dict.get("review_verdict") or out_dict)
        except Exception as exc:
            ok = await transition_node_cas(
                session,
                nr.id,
                fencing_token,
                ("running",),
                {
                    "state": "failed",
                    "error": f"Invalid review verdict JSON: {exc}",
                    "completed_at": now,
                    "lease_expires_at": None,
                },
            )
            if not ok:
                return "stale"
            run.state = "failed"
            run.error = f"Invalid review verdict JSON from {nr.node_key}"
            run.completed_at = now
            run.updated_at = now
            await session.commit()
            return "failed"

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
                },
            )
            if not ok:
                return "stale"
            await session.refresh(nr)
            return await trigger_rework(
                session, run, dag, nr, verdict.findings, verdict.summary
            )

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
            },
        )
        if not ok:
            return "stale"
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
            },
        )
        if not ok:
            return "stale"

    await _check_and_advance_run(session, run, dag)
    return "succeeded"


async def _check_and_advance_run(
    session: AsyncSession,
    run: WorkflowRun,
    dag: ValidatedDAG,
) -> None:
    """Move approval nodes whose deps succeeded into waiting_human via CAS, or mark run succeeded."""
    now = utcnow()
    all_nodes = list(
        (await session.scalars(select(NodeRun).where(NodeRun.run_id == run.id))).all()
    )
    by_key = {n.node_key: n for n in all_nodes}

    for nr in all_nodes:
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
                        "started_at": nr.started_at or now,
                    },
                )
                if ok:
                    await session.refresh(nr)

    if any(n.state == "waiting_human" for n in all_nodes):
        run_values: dict[str, Any] = {"state": "waiting_human", "updated_at": now}
    elif all(n.state == "succeeded" for n in all_nodes):
        run_values = {"state": "succeeded", "completed_at": now, "updated_at": now}
    else:
        run_values = {"state": "running", "updated_at": now}

    await session.execute(
        update(WorkflowRun)
        .where(
            WorkflowRun.id == run.id,
            WorkflowRun.state.notin_(TERMINAL_RUN_STATES),
        )
        .values(**run_values)
    )
    await session.commit()
    await session.refresh(run)


async def handle_approval(
    session: AsyncSession,
    run_id: str,
    node_key: str,
    decision: str,
    reason: str = "",
) -> tuple[WorkflowRun, NodeRun, str]:
    """Process human approve or reject on a waiting_human approval node."""
    run = await session.get(WorkflowRun, run_id)
    if run is None:
        raise EngineError(f"Run '{run_id}' not found", status_code=404)
    nr = await session.scalar(
        select(NodeRun).where(NodeRun.run_id == run_id, NodeRun.node_key == node_key)
    )
    if nr is None:
        raise EngineError(f"Node '{node_key}' not found", status_code=404)
    if nr.node_type != "approval":
        raise EngineError(f"Node '{node_key}' is not an approval gate", status_code=422)
    if nr.state != "waiting_human":
        raise EngineError(
            f"Approval node '{node_key}' is '{nr.state}', expected 'waiting_human'",
            status_code=409,
        )

    tpl_row = await session.get(WorkflowTemplate, run.template_id)
    assert tpl_row is not None
    dag = load_validated_dag(tpl_row)
    now = utcnow()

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
            },
        )
        if not ok:
            raise EngineError("Concurrent approval transition", status_code=409)
        await _check_and_advance_run(session, run, dag)
        await session.refresh(run)
        await session.refresh(nr)
        return run, nr, "approved"

    # Reject -> trigger rework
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
        },
    )
    if not ok:
        raise EngineError("Concurrent approval transition", status_code=409)
    await session.refresh(nr)
    finding = ReviewFinding(
        severity="critical",
        file="signoff",
        message=reason or "Human operator rejected delivery and requested rework.",
    )
    outcome = await trigger_rework(
        session, run, dag, nr, [finding], reason or "Human rejected sign-off"
    )
    await session.refresh(run)
    await session.refresh(nr)
    return run, nr, outcome
