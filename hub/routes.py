"""FastAPI HTTP routes for health, metrics, templates, runs, SSE, runners, and operator actions."""
from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request, Response, WebSocket
from fastapi.responses import JSONResponse, PlainTextResponse, StreamingResponse
from sqlalchemy import func, select

from . import engine
from .auth import (
    assert_tenant_access,
    encode_jwt_hs256,
    hash_password,
    resolve_principal,
    verify_password,
)
from .dag import DAGValidationError, parse_template_payload
from .db import utcnow
from .events import EventRepository, resolve_sse_cursor, stream_run_events_sse
from .idempotency import IdempotencyGuard
from .models import (
    Dispatch,
    NodeRun,
    ProxyTokenAudit,
    RunnerRecord,
    TenantAccount,
    UserAccount,
    WorkflowRun,
    WorkflowTemplate,
)
from .proxy import revoke_dispatch_token
from .schemas import (
    ApprovalActionRequest,
    CancelOrFailRequest,
    LoginRequest,
    NodeRunResponse,
    RedispatchRequest,
    RunCreateRequest,
    TenantCreateRequest,
    UserCreateRequest,
    WorkflowRunResponse,
    WorkflowTemplateCreate,
    WorkflowTemplateResponse,
)

router = APIRouter()


def _node_to_dto(nr: NodeRun) -> NodeRunResponse:
    return NodeRunResponse(
        id=nr.id,
        run_id=nr.run_id,
        node_key=nr.node_key,
        node_type=nr.node_type,
        name=nr.name,
        workdir_subdir=nr.workdir_subdir,
        harness=nr.harness,
        state=nr.state,
        attempt=nr.attempt,
        fencing_token=nr.fencing_token,
        active_dispatch_id=nr.active_dispatch_id,
        lease_owner=nr.lease_owner,
        lease_expires_at=nr.lease_expires_at,
        handoff_in_json=nr.handoff_in_json,
        output_json=nr.output_json,
        review_verdict_json=nr.review_verdict_json,
        verify_results_json=nr.verify_results_json,
        error=nr.error,
        started_at=nr.started_at,
        completed_at=nr.completed_at,
        updated_at=nr.updated_at,
    )


def _run_to_dto(
    run: WorkflowRun,
    nodes: list[NodeRun],
    node_order: dict[str, int] | None = None,
) -> WorkflowRunResponse:
    ordered = (
        sorted(nodes, key=lambda n: node_order.get(n.node_key, 999))
        if node_order
        else nodes
    )
    return WorkflowRunResponse(
        id=run.id,
        tenant_id=getattr(run, "tenant_id", "default"),
        template_id=run.template_id,
        template_name=run.template_name,
        template_version=run.template_version,
        objective=run.objective,
        acceptance_criteria=list(run.acceptance_criteria_json or []),
        workspace_dir=run.workspace_dir,
        state=run.state,
        rework_round=run.rework_round,
        max_rework_rounds=run.max_rework_rounds,
        harness_overrides=dict(run.harness_overrides_json or {}),
        error=run.error,
        created_at=run.created_at,
        updated_at=run.updated_at,
        completed_at=run.completed_at,
        nodes=[_node_to_dto(n) for n in ordered],
    )


async def _load_run_dto(session, run: WorkflowRun) -> WorkflowRunResponse:
    tpl = await session.get(WorkflowTemplate, run.template_id)
    order_map: dict[str, int] = {}
    if tpl is not None:
        order_map = {
            str(item.get("key") or ""): idx
            for idx, item in enumerate(tpl.definition_json.get("nodes") or [])
            if isinstance(item, dict)
        }
    nodes = list((await session.scalars(select(NodeRun).where(NodeRun.run_id == run.id))).all())
    return _run_to_dto(run, nodes, order_map)


async def _emit_bus_event(
    ctx: Any,
    *,
    run_id: str,
    node_id: str,
    event_type: str,
    payload: dict[str, Any],
) -> None:
    repo = EventRepository(ctx.db)
    async with ctx.db.session() as session:
        ev = await repo.emit_hub_event(
            session,
            run_id=run_id,
            node_id=node_id,
            event_type=event_type,
            payload=payload,
        )
    if ctx.event_bus is not None:
        await ctx.event_bus.publish_run_event(run_id, int(ev.run_seq or ev.event_id), ev.event_type)


@router.get("/healthz")
async def healthz(request: Request) -> dict[str, Any]:
    state = request.app.state.ctx
    return {"status": "ok", "hub_instance_id": state.settings.hub_instance_id}


@router.get("/readyz")
async def readyz(request: Request) -> JSONResponse:
    ctx = request.app.state.ctx
    db_ok = await ctx.db.check_health()

    redis_status = "absent"
    if ctx.event_bus is not None:
        redis_status = await ctx.event_bus.health()
    elif ctx.settings.redis_url:
        redis_status = "degraded"

    runners_online = 0
    if db_ok:
        async with ctx.db.session() as session:
            count = await session.scalar(
                select(func.count()).select_from(RunnerRecord).where(RunnerRecord.online.is_(True))
            )
            runners_online = int(count or 0)

    if not db_ok:
        return JSONResponse(
            status_code=503,
            content={
                "status": "unavailable",
                "components": {
                    "db": "down",
                    "redis": redis_status,
                    "runners_online": runners_online,
                },
            },
        )

    overall = "degraded" if redis_status == "degraded" else "ok"
    return JSONResponse(
        status_code=200,
        content={
            "status": overall,
            "components": {
                "db": "ok",
                "redis": redis_status,
                "runners_online": runners_online,
            },
        },
    )


@router.get("/metrics")
async def prometheus_metrics(request: Request) -> Response:
    ctx = request.app.state.ctx
    async with ctx.db.session() as session:
        run_rows = (
            await session.execute(select(WorkflowRun.state, func.count()).group_by(WorkflowRun.state))
        ).all()
        ctx.metrics.replace_gauge_series(
            "relaygate_runs_total",
            {(("state", str(state)),): float(cnt) for state, cnt in run_rows},
        )
        node_rows = (
            await session.execute(select(NodeRun.state, func.count()).group_by(NodeRun.state))
        ).all()
        ctx.metrics.replace_gauge_series(
            "relaygate_nodes_total",
            {(("state", str(state)),): float(cnt) for state, cnt in node_rows},
        )
        online_runners = await session.scalar(
            select(func.count()).select_from(RunnerRecord).where(RunnerRecord.online.is_(True))
        )
        ctx.metrics.set_gauge("relaygate_runners_online", float(online_runners or 0))
    return PlainTextResponse(
        ctx.metrics.render_prometheus(),
        media_type="text/plain; version=0.0.4; charset=utf-8",
    )


@router.post("/api/auth/login")
async def login_route(req: LoginRequest, request: Request) -> dict[str, Any]:
    ctx = request.app.state.ctx
    async with ctx.db.session() as session:
        user = await session.get(UserAccount, req.username)
        if user is None or user.disabled or not verify_password(req.password, user.password_hash):
            raise HTTPException(status_code=401, detail="Invalid username or password")
        tenant = await session.get(TenantAccount, user.tenant_id)
        if tenant is None or not tenant.enabled:
            raise HTTPException(status_code=403, detail="Tenant disabled")
    token = encode_jwt_hs256(
        {"sub": user.username, "role": user.role, "tenant_id": user.tenant_id},
        ctx.settings.jwt_secret,
        ttl_sec=ctx.settings.jwt_ttl_sec,
    )
    return {
        "access_token": token,
        "token_type": "bearer",
        "expires_in": int(ctx.settings.jwt_ttl_sec),
        "user": {
            "username": user.username,
            "role": user.role,
            "tenant_id": user.tenant_id,
        },
    }


@router.get("/api/auth/me")
async def auth_me_route(request: Request) -> dict[str, Any]:
    ctx = request.app.state.ctx
    principal = resolve_principal(request, min_role="viewer")
    async with ctx.db.session() as session:
        tenant = await session.get(TenantAccount, principal.tenant_id)
    live = None
    try:
        live = await ctx.proxy_store.get_tenant_usage(principal.tenant_id)
    except Exception:
        live = None
    quota = None
    if tenant is not None:
        quota = {
            "tenant_id": tenant.tenant_id,
            "name": tenant.name,
            "max_tokens": int(live["max_tokens"]) if live else int(tenant.max_tokens),
            "max_requests": int(live["max_requests"]) if live else int(tenant.max_requests),
            "used_tokens": max(int(tenant.used_tokens), int(live["used_tokens"])) if live else int(tenant.used_tokens),
            "used_requests": max(int(tenant.used_requests), int(live["used_requests"])) if live else int(tenant.used_requests),
            "enabled": bool(tenant.enabled),
        }
    return {
        "auth_enabled": bool(ctx.settings.auth_enabled),
        "username": principal.username,
        "role": principal.role,
        "tenant_id": principal.tenant_id,
        "authenticated": principal.authenticated,
        "tenant_quota": quota,
    }


@router.get("/api/tenants")
async def list_tenants_route(request: Request) -> list[dict[str, Any]]:
    ctx = request.app.state.ctx
    resolve_principal(request, min_role="admin")
    async with ctx.db.session() as session:
        rows = list((await session.scalars(select(TenantAccount).order_by(TenantAccount.tenant_id))).all())
    result: list[dict[str, Any]] = []
    for t in rows:
        live = None
        try:
            live = await ctx.proxy_store.get_tenant_usage(t.tenant_id)
        except Exception:
            live = None
        result.append(
            {
                "tenant_id": t.tenant_id,
                "name": t.name,
                "max_tokens": int(t.max_tokens),
                "max_requests": int(t.max_requests),
                "used_tokens": max(int(t.used_tokens), int(live["used_tokens"])) if live else int(t.used_tokens),
                "used_requests": max(int(t.used_requests), int(live["used_requests"])) if live else int(t.used_requests),
                "enabled": bool(t.enabled),
                "created_at": t.created_at.isoformat() + "Z",
            }
        )
    return result


@router.post("/api/tenants", status_code=201)
async def upsert_tenant_route(req: TenantCreateRequest, request: Request) -> dict[str, Any]:
    ctx = request.app.state.ctx
    resolve_principal(request, min_role="admin")
    async with ctx.db.session() as session:
        row = await session.get(TenantAccount, req.tenant_id)
        if row is None:
            row = TenantAccount(
                tenant_id=req.tenant_id,
                name=req.name,
                max_tokens=req.max_tokens,
                max_requests=req.max_requests,
                used_tokens=0,
                used_requests=0,
                enabled=req.enabled,
                created_at=utcnow(),
            )
            session.add(row)
        else:
            row.name = req.name
            row.max_tokens = req.max_tokens
            row.max_requests = req.max_requests
            row.enabled = req.enabled
        await session.commit()
        await session.refresh(row)

    await ctx.proxy_store.set_tenant_quota(
        row.tenant_id,
        max_tokens=row.max_tokens,
        max_requests=row.max_requests,
        enabled=bool(row.enabled),
        used_tokens=row.used_tokens,
        used_requests=row.used_requests,
    )
    return {
        "tenant_id": row.tenant_id,
        "name": row.name,
        "max_tokens": int(row.max_tokens),
        "max_requests": int(row.max_requests),
        "used_tokens": int(row.used_tokens),
        "used_requests": int(row.used_requests),
        "enabled": bool(row.enabled),
    }


@router.post("/api/users", status_code=201)
async def create_user_route(req: UserCreateRequest, request: Request) -> dict[str, Any]:
    ctx = request.app.state.ctx
    resolve_principal(request, min_role="admin")
    async with ctx.db.session() as session:
        tenant = await session.get(TenantAccount, req.tenant_id)
        if tenant is None:
            raise HTTPException(status_code=404, detail=f"Tenant '{req.tenant_id}' not found")
        existing = await session.get(UserAccount, req.username)
        if existing is not None:
            raise HTTPException(status_code=409, detail=f"User '{req.username}' already exists")
        user = UserAccount(
            username=req.username,
            password_hash=hash_password(req.password),
            role=req.role,
            tenant_id=req.tenant_id,
            disabled=False,
            created_at=utcnow(),
        )
        session.add(user)
        await session.commit()
    return {
        "username": req.username,
        "role": req.role,
        "tenant_id": req.tenant_id,
        "disabled": False,
    }


@router.get("/api/runners")
async def list_runners(request: Request) -> list[dict[str, Any]]:
    ctx = request.app.state.ctx
    resolve_principal(request, min_role="viewer")
    async with ctx.db.session() as session:
        rows = list(
            (await session.scalars(select(RunnerRecord).order_by(RunnerRecord.runner_id))).all()
        )
        return [
            {
                "runner_id": r.runner_id,
                "host": r.host,
                "hub_instance_id": r.hub_instance_id,
                "harnesses": list(r.harnesses_json or []),
                "sandbox_mode": r.sandbox_mode,
                "max_concurrent": r.max_concurrent,
                "busy": r.busy,
                "online": bool(r.online),
                "last_heartbeat_at": r.last_heartbeat_at.isoformat() + "Z",
            }
            for r in rows
        ]


@router.get("/api/templates", response_model=list[WorkflowTemplateResponse])
async def list_templates(request: Request) -> list[WorkflowTemplateResponse]:
    ctx = request.app.state.ctx
    resolve_principal(request, min_role="viewer")
    async with ctx.db.session() as session:
        rows = list(
            (
                await session.scalars(
                    select(WorkflowTemplate).order_by(WorkflowTemplate.name, WorkflowTemplate.version)
                )
            ).all()
        )
        return [
            WorkflowTemplateResponse(
                id=r.id,
                name=r.name,
                version=r.version,
                description=r.description,
                max_rework_rounds=r.max_rework_rounds,
                nodes=r.definition_json.get("nodes", []),
                created_at=r.created_at,
            )
            for r in rows
        ]


@router.post("/api/templates", response_model=WorkflowTemplateResponse, status_code=201)
async def create_template_route(request: Request) -> WorkflowTemplateResponse:
    ctx = request.app.state.ctx
    resolve_principal(request, min_role="admin")
    content_type = request.headers.get("content-type", "")
    raw_body = await request.body()
    try:
        if "yaml" in content_type or "text/plain" in content_type:
            tpl_req = parse_template_payload(raw_body.decode("utf-8"))
        else:
            parsed = json.loads(raw_body.decode("utf-8"))
            if isinstance(parsed, dict) and isinstance(parsed.get("yaml"), str):
                tpl_req = parse_template_payload(parsed["yaml"])
            else:
                tpl_req = WorkflowTemplateCreate.model_validate(parsed)
    except DAGValidationError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=422, detail=f"Invalid template body: {exc}") from exc

    async with ctx.db.session() as session:
        try:
            row = await engine.create_template(session, tpl_req)
        except DAGValidationError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except engine.EngineError as exc:
            raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
        return WorkflowTemplateResponse(
            id=row.id,
            name=row.name,
            version=row.version,
            description=row.description,
            max_rework_rounds=row.max_rework_rounds,
            nodes=row.definition_json.get("nodes", []),
            created_at=row.created_at,
        )


@router.get("/api/runs", response_model=list[WorkflowRunResponse])
async def list_runs(
    request: Request,
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
) -> list[WorkflowRunResponse]:
    ctx = request.app.state.ctx
    principal = resolve_principal(request, min_role="viewer")
    async with ctx.db.session() as session:
        stmt = select(WorkflowRun)
        if not principal.is_admin:
            stmt = stmt.where(WorkflowRun.tenant_id == principal.tenant_id)
        runs = list(
            (
                await session.scalars(
                    stmt.order_by(WorkflowRun.created_at.desc()).offset(offset).limit(limit)
                )
            ).all()
        )
        if not runs:
            return []
        tpl_ids = {r.template_id for r in runs}
        run_ids = [r.id for r in runs]
        tpl_rows = list(
            (
                await session.scalars(
                    select(WorkflowTemplate).where(WorkflowTemplate.id.in_(tpl_ids))
                )
            ).all()
        )
        order_by_tpl = {
            tpl.id: {
                str(item.get("key") or ""): idx
                for idx, item in enumerate(tpl.definition_json.get("nodes") or [])
                if isinstance(item, dict)
            }
            for tpl in tpl_rows
        }
        node_rows = list(
            (await session.scalars(select(NodeRun).where(NodeRun.run_id.in_(run_ids)))).all()
        )
        nodes_by_run: dict[str, list[NodeRun]] = {}
        for nr in node_rows:
            nodes_by_run.setdefault(nr.run_id, []).append(nr)
        return [
            _run_to_dto(r, nodes_by_run.get(r.id, []), order_by_tpl.get(r.template_id))
            for r in runs
        ]


@router.post("/api/runs", response_model=WorkflowRunResponse, status_code=201)
async def create_run_route(req: RunCreateRequest, request: Request):
    ctx = request.app.state.ctx
    principal = resolve_principal(request, min_role="operator")
    body_dict = req.model_dump(mode="json")
    idem_scope = principal.tenant_id if ctx.settings.auth_enabled else ""
    async with IdempotencyGuard(
        ctx.db, request, "POST /api/runs", body_dict, scope=idem_scope
    ) as guard:
        if guard.cached_response is not None:
            return guard.cached_response
        async with ctx.db.session() as session:
            try:
                run, nodes = await engine.create_run(
                    session,
                    req,
                    ctx.settings.resolved_workspace_root,
                    tenant_id=principal.tenant_id,
                )
            except engine.EngineError as exc:
                raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
            dto = _run_to_dto(run, nodes)
            resp_json = dto.model_dump(mode="json")
        await guard.complete(201, resp_json)

    await _emit_bus_event(
        ctx,
        run_id=run.id,
        node_id="",
        event_type="run.created",
        payload={"objective": run.objective, "template": run.template_name},
    )
    if ctx.runner_hub is not None:
        await ctx.runner_hub.trigger_schedule(broadcast=True)
    ctx.log.info(
        "Workflow run created",
        run_id=run.id,
        extra={"template": f"{run.template_name}:v{run.template_version}"},
    )
    return JSONResponse(status_code=201, content=resp_json)


@router.get("/api/runs/{run_id}", response_model=WorkflowRunResponse)
async def get_run_route(run_id: str, request: Request) -> WorkflowRunResponse:
    ctx = request.app.state.ctx
    principal = resolve_principal(request, min_role="viewer")
    async with ctx.db.session() as session:
        run = await session.get(WorkflowRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found")
        assert_tenant_access(principal, run.tenant_id)
        return await _load_run_dto(session, run)


@router.get("/api/runs/{run_id}/usage")
async def get_run_usage_route(run_id: str, request: Request) -> dict[str, Any]:
    ctx = request.app.state.ctx
    principal = resolve_principal(request, min_role="viewer")
    async with ctx.db.session() as session:
        run = await session.get(WorkflowRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found")
        assert_tenant_access(principal, run.tenant_id)
        nodes = list((await session.scalars(select(NodeRun).where(NodeRun.run_id == run_id))).all())
        audits = list(
            (await session.scalars(select(ProxyTokenAudit).where(ProxyTokenAudit.run_id == run_id))).all()
        )
    node_meta = {n.id: n for n in nodes}
    by_node: dict[str, dict[str, Any]] = {}
    for n in nodes:
        by_node[n.id] = {
            "node_id": n.id,
            "node_key": n.node_key,
            "node_type": n.node_type,
            "harness": n.harness,
            "used_tokens": 0,
            "estimated_tokens": 0,
            "used_requests": 0,
            "max_tokens": 0,
            "max_requests": 0,
            "dispatches": 0,
        }
    total_tokens = 0
    total_estimated = 0
    total_requests = 0
    for a in audits:
        entry = by_node.setdefault(
            a.node_id,
            {
                "node_id": a.node_id,
                "node_key": node_meta[a.node_id].node_key if a.node_id in node_meta else a.node_id,
                "node_type": node_meta[a.node_id].node_type if a.node_id in node_meta else "",
                "harness": node_meta[a.node_id].harness if a.node_id in node_meta else "",
                "used_tokens": 0,
                "estimated_tokens": 0,
                "used_requests": 0,
                "max_tokens": 0,
                "max_requests": 0,
                "dispatches": 0,
            },
        )
        entry["used_tokens"] += int(a.used_tokens)
        entry["estimated_tokens"] += int(a.estimated_tokens)
        entry["used_requests"] += int(a.used_requests)
        entry["max_tokens"] += int(a.max_tokens)
        entry["max_requests"] += int(a.max_requests)
        entry["dispatches"] += 1
        total_tokens += int(a.used_tokens)
        total_estimated += int(a.estimated_tokens)
        total_requests += int(a.used_requests)

    return {
        "run_id": run.id,
        "tenant_id": run.tenant_id,
        "total_tokens": total_tokens,
        "total_estimated_tokens": total_estimated,
        "total_requests": total_requests,
        "nodes": list(by_node.values()),
    }


_HUNK_RE = re.compile(r"^@@ -(\d+)(?:,\d+)? \+(\d+)(?:,\d+)? @@")
_ARTIFACT_EXCLUDE_DIRS = {".git", ".relaygate", "__pycache__", ".pytest_cache", "node_modules"}


def _parse_unified_diff(diff_text: str) -> list[dict[str, Any]]:
    lines: list[dict[str, Any]] = []
    old_ln = 0
    new_ln = 0
    for raw in diff_text.splitlines():
        if raw.startswith("--- ") or raw.startswith("+++ "):
            continue
        m = _HUNK_RE.match(raw)
        if m:
            old_ln = int(m.group(1))
            new_ln = int(m.group(2))
            lines.append({"type": "hunk", "old_line": None, "new_line": None, "text": raw})
            continue
        if raw.startswith("+"):
            lines.append({"type": "add", "old_line": None, "new_line": new_ln, "text": raw[1:]})
            new_ln += 1
        elif raw.startswith("-"):
            lines.append({"type": "del", "old_line": old_ln, "new_line": None, "text": raw[1:]})
            old_ln += 1
        elif raw.startswith(" "):
            lines.append({"type": "ctx", "old_line": old_ln, "new_line": new_ln, "text": raw[1:]})
            old_ln += 1
            new_ln += 1
    return lines


def _norm_rel(path: str) -> str:
    clean = str(path or "").strip().replace("\\", "/")
    while clean.startswith("./"):
        clean = clean[2:]
    return clean.lstrip("/")


def _safe_read_workspace_file(ws_root: str, rel_path: str, max_bytes: int = 131072) -> tuple[str | None, int, bool]:
    base = os.path.realpath(os.path.abspath(ws_root))
    candidate = os.path.realpath(os.path.abspath(os.path.join(base, rel_path)))
    try:
        if os.path.commonpath((base, candidate)) != base:
            return None, 0, False
    except ValueError:
        return None, 0, False
    fpath = Path(candidate)
    if not fpath.is_file() or fpath.is_symlink():
        return None, 0, False
    try:
        raw = fpath.read_bytes()
    except OSError:
        return None, 0, False
    size = len(raw)
    if b"\x00" in raw[:4096]:
        return None, size, False
    truncated = size > max_bytes
    if truncated:
        raw = raw[:max_bytes]
    return raw.decode("utf-8", errors="replace"), size, truncated


@router.get("/api/runs/{run_id}/artifacts")
async def get_run_artifacts_route(run_id: str, request: Request) -> dict[str, Any]:
    ctx = request.app.state.ctx
    principal = resolve_principal(request, min_role="viewer")
    async with ctx.db.session() as session:
        run = await session.get(WorkflowRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found")
        assert_tenant_access(principal, run.tenant_id)
        nodes = list((await session.scalars(select(NodeRun).where(NodeRun.run_id == run_id))).all())

    # Collect review findings indexed by normalized path & basename
    findings_by_path: dict[str, list[dict[str, Any]]] = {}
    findings_by_base: dict[str, list[dict[str, Any]]] = {}
    for n in nodes:
        verdict = n.review_verdict_json
        if not isinstance(verdict, dict):
            continue
        for f in verdict.get("findings") or []:
            if not isinstance(f, dict):
                continue
            item = {
                "reviewer_node": n.node_key,
                "reviewer_name": n.name,
                "severity": str(f.get("severity") or "major"),
                "file": _norm_rel(str(f.get("file") or "")),
                "line": f.get("line"),
                "message": str(f.get("message") or ""),
                "evidence_ref": f.get("evidence_ref"),
            }
            if item["file"]:
                findings_by_path.setdefault(item["file"], []).append(item)
                findings_by_base.setdefault(os.path.basename(item["file"]), []).append(item)

    # Collect changed_files and file_diffs from agent nodes
    file_entries: dict[str, dict[str, Any]] = {}
    for n in nodes:
        out = n.output_json
        if not isinstance(out, dict):
            continue
        subdir = _norm_rel(n.workdir_subdir) if n.workdir_subdir not in {"", "."} else ""
        raw_diffs = out.get("file_diffs") if isinstance(out.get("file_diffs"), dict) else {}
        for cf in out.get("changed_files") or []:
            if not isinstance(cf, dict):
                continue
            raw_rel = _norm_rel(str(cf.get("path") or ""))
            if not raw_rel:
                continue
            full_rel = f"{subdir}/{raw_rel}" if subdir and not raw_rel.startswith(f"{subdir}/") else raw_rel
            diff_text = str(raw_diffs.get(raw_rel) or raw_diffs.get(full_rel) or "")
            file_entries[full_rel] = {
                "path": full_rel,
                "status": str(cf.get("status") or "modified"),
                "sha256": str(cf.get("sha256") or ""),
                "node_key": n.node_key,
                "node_name": n.name,
                "attempt": int(n.attempt),
                "unified_diff": diff_text,
            }

    # Fallback: if workspace has files not yet listed in changed_files, include them safely
    ws_base = Path(os.path.realpath(os.path.abspath(run.workspace_dir)))
    if not file_entries and ws_base.is_dir():
        for cur, dirs, files in os.walk(ws_base):
            dirs[:] = sorted(d for d in dirs if d not in _ARTIFACT_EXCLUDE_DIRS)
            for fname in sorted(files):
                fpath = Path(cur) / fname
                if fpath.is_symlink():
                    continue
                rel = fpath.relative_to(ws_base).as_posix()
                file_entries[rel] = {
                    "path": rel,
                    "status": "added",
                    "sha256": "",
                    "node_key": "",
                    "node_name": "",
                    "attempt": 0,
                    "unified_diff": "",
                }

    out_files: list[dict[str, Any]] = []
    for rel_path in sorted(file_entries.keys()):
        meta = file_entries[rel_path]
        content, size_bytes, truncated = (
            (None, 0, False)
            if meta["status"] == "deleted"
            else _safe_read_workspace_file(run.workspace_dir, rel_path)
        )
        diff_lines = _parse_unified_diff(meta["unified_diff"]) if meta["unified_diff"] else []
        if not diff_lines and content is not None:
            line_type = "add" if meta["status"] == "added" else "ctx"
            diff_lines = [
                {
                    "type": line_type,
                    "old_line": None if line_type == "add" else idx + 1,
                    "new_line": idx + 1,
                    "text": line,
                }
                for idx, line in enumerate(content.splitlines())
            ]
        matched_findings = list(findings_by_path.get(rel_path) or [])
        if not matched_findings:
            matched_findings = list(findings_by_base.get(os.path.basename(rel_path)) or [])

        out_files.append(
            {
                "path": rel_path,
                "status": meta["status"],
                "sha256": meta["sha256"],
                "node_key": meta["node_key"],
                "node_name": meta["node_name"],
                "attempt": meta["attempt"],
                "size_bytes": size_bytes,
                "truncated": truncated,
                "content": content,
                "diff_lines": diff_lines,
                "findings": matched_findings,
            }
        )

    return {
        "run_id": run.id,
        "workspace_dir": run.workspace_dir,
        "files": out_files,
    }


@router.get("/api/runs/{run_id}/events")
async def stream_run_events(
    run_id: str,
    request: Request,
    last_run_seq: int = 0,
    last_event_id: int = 0,
) -> StreamingResponse:
    ctx = request.app.state.ctx
    principal = resolve_principal(request, min_role="viewer")
    async with ctx.db.session() as session:
        run = await session.get(WorkflowRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found")
        assert_tenant_access(principal, run.tenant_id)
        cursor = await resolve_sse_cursor(
            session,
            run_id,
            raw_header=request.headers.get("Last-Event-ID"),
            last_run_seq=last_run_seq,
            last_event_id=last_event_id,
        )

    repo = EventRepository(ctx.db)
    generator = stream_run_events_sse(
        db=ctx.db,
        repo=repo,
        event_bus=ctx.event_bus,
        metrics=ctx.metrics,
        run_id=run_id,
        last_run_seq=cursor,
        reconcile_interval_sec=ctx.settings.sse_reconcile_interval_sec,
        request=request,
    )
    return StreamingResponse(
        generator,
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.post("/api/runs/{run_id}/nodes/{node_key}/approve", response_model=WorkflowRunResponse)
async def approve_node_route(
    run_id: str,
    node_key: str,
    body: ApprovalActionRequest,
    request: Request,
):
    ctx = request.app.state.ctx
    principal = resolve_principal(request, min_role="operator")
    if not principal.is_admin:
        async with ctx.db.session() as check_sess:
            run_check = await check_sess.get(WorkflowRun, run_id)
            if run_check is not None:
                assert_tenant_access(principal, run_check.tenant_id)
    route_key = f"POST /api/runs/{run_id}/nodes/{node_key}/approve"
    idem_scope = principal.tenant_id if ctx.settings.auth_enabled else ""
    async with IdempotencyGuard(
        ctx.db, request, route_key, body.model_dump(mode="json"), scope=idem_scope
    ) as guard:
        if guard.cached_response is not None:
            return guard.cached_response
        async with ctx.db.session() as session:
            try:
                run, nr, _ = await engine.handle_approval(
                    session, run_id, node_key, "approve", body.reason
                )
            except engine.EngineError as exc:
                raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
            resp_json = (await _load_run_dto(session, run)).model_dump(mode="json")
        await guard.complete(200, resp_json)

    await _emit_bus_event(
        ctx,
        run_id=run_id,
        node_id=nr.id,
        event_type="node.approved",
        payload={"node_key": node_key, "reason": body.reason},
    )
    if ctx.runner_hub is not None:
        await ctx.runner_hub.trigger_schedule(broadcast=True)
    ctx.log.info("Approval node approved", run_id=run_id, node_id=nr.id)
    return JSONResponse(status_code=200, content=resp_json)


@router.post("/api/runs/{run_id}/nodes/{node_key}/reject", response_model=WorkflowRunResponse)
async def reject_node_route(
    run_id: str,
    node_key: str,
    body: ApprovalActionRequest,
    request: Request,
):
    ctx = request.app.state.ctx
    principal = resolve_principal(request, min_role="operator")
    if not principal.is_admin:
        async with ctx.db.session() as check_sess:
            run_check = await check_sess.get(WorkflowRun, run_id)
            if run_check is not None:
                assert_tenant_access(principal, run_check.tenant_id)
    route_key = f"POST /api/runs/{run_id}/nodes/{node_key}/reject"
    idem_scope = principal.tenant_id if ctx.settings.auth_enabled else ""
    async with IdempotencyGuard(
        ctx.db, request, route_key, body.model_dump(mode="json"), scope=idem_scope
    ) as guard:
        if guard.cached_response is not None:
            return guard.cached_response
        async with ctx.db.session() as session:
            try:
                run, nr, outcome = await engine.handle_approval(
                    session, run_id, node_key, "reject", body.reason
                )
            except engine.EngineError as exc:
                raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
            resp_json = (await _load_run_dto(session, run)).model_dump(mode="json")
        await guard.complete(200, resp_json)

    if outcome == "rework":
        ctx.metrics.inc("relaygate_reworks_total", trigger="approval")

    await _emit_bus_event(
        ctx,
        run_id=run_id,
        node_id=nr.id,
        event_type=f"node.{outcome}",
        payload={"node_key": node_key, "reason": body.reason},
    )
    if ctx.runner_hub is not None:
        await ctx.runner_hub.trigger_schedule(broadcast=True)
    ctx.log.info("Approval node rejected", run_id=run_id, node_id=nr.id)
    return JSONResponse(status_code=200, content=resp_json)


@router.post("/api/runs/{run_id}/nodes/{node_key}/redispatch", response_model=WorkflowRunResponse)
async def redispatch_node_route(
    run_id: str,
    node_key: str,
    body: RedispatchRequest,
    request: Request,
):
    ctx = request.app.state.ctx
    principal = resolve_principal(request, min_role="operator")
    if not principal.is_admin:
        async with ctx.db.session() as check_sess:
            run_check = await check_sess.get(WorkflowRun, run_id)
            if run_check is not None:
                assert_tenant_access(principal, run_check.tenant_id)
    route_key = f"POST /api/runs/{run_id}/nodes/{node_key}/redispatch"
    idem_scope = principal.tenant_id if ctx.settings.auth_enabled else ""
    async with IdempotencyGuard(
        ctx.db, request, route_key, body.model_dump(mode="json"), scope=idem_scope
    ) as guard:
        if guard.cached_response is not None:
            return guard.cached_response
        async with ctx.db.session() as session:
            try:
                nr, old_dispatch_id = await engine.manual_redispatch_unknown(
                    session, run_id, node_key, body.reason
                )
            except engine.EngineError as exc:
                raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
            run = await session.get(WorkflowRun, run_id)
            assert run is not None
            resp_json = (await _load_run_dto(session, run)).model_dump(mode="json")
        await guard.complete(200, resp_json)

    if old_dispatch_id:
        await revoke_dispatch_token(ctx, old_dispatch_id, reason="manual_redispatch")
        if ctx.runner_hub is not None:
            await ctx.runner_hub.request_abort(old_dispatch_id, reason="manual_redispatch")

    await _emit_bus_event(
        ctx,
        run_id=run_id,
        node_id=nr.id,
        event_type="node.redispatched",
        payload={"node_key": node_key, "new_fencing_token": nr.fencing_token},
    )
    if ctx.runner_hub is not None:
        await ctx.runner_hub.trigger_schedule(broadcast=True)
    ctx.log.info(
        "Unknown node manually redispatched",
        run_id=run_id,
        node_id=nr.id,
        dispatch_id=old_dispatch_id or "",
        extra={"new_fencing_token": nr.fencing_token},
    )
    return JSONResponse(status_code=200, content=resp_json)


@router.post("/api/runs/{run_id}/nodes/{node_key}/cancel", response_model=WorkflowRunResponse)
async def cancel_node_route(
    run_id: str,
    node_key: str,
    body: CancelOrFailRequest,
    request: Request,
):
    return await _cancel_or_fail(run_id, node_key, "cancelled", body, request)


@router.post("/api/runs/{run_id}/nodes/{node_key}/mark-failed", response_model=WorkflowRunResponse)
async def mark_failed_node_route(
    run_id: str,
    node_key: str,
    body: CancelOrFailRequest,
    request: Request,
):
    return await _cancel_or_fail(run_id, node_key, "failed", body, request)


async def _cancel_or_fail(
    run_id: str,
    node_key: str,
    target_state: str,
    body: CancelOrFailRequest,
    request: Request,
) -> JSONResponse:
    ctx = request.app.state.ctx
    principal = resolve_principal(request, min_role="operator")
    if not principal.is_admin:
        async with ctx.db.session() as check_sess:
            run_check = await check_sess.get(WorkflowRun, run_id)
            if run_check is not None:
                assert_tenant_access(principal, run_check.tenant_id)
    action = "cancel" if target_state == "cancelled" else "mark-failed"
    route_key = f"POST /api/runs/{run_id}/nodes/{node_key}/{action}"
    idem_scope = principal.tenant_id if ctx.settings.auth_enabled else ""
    async with IdempotencyGuard(
        ctx.db, request, route_key, body.model_dump(mode="json"), scope=idem_scope
    ) as guard:
        if guard.cached_response is not None:
            return guard.cached_response
        async with ctx.db.session() as session:
            try:
                nr, old_dispatch_id = await engine.manual_cancel_or_fail_node(
                    session, run_id, node_key, target_state, body.reason
                )
            except engine.EngineError as exc:
                raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
            run = await session.get(WorkflowRun, run_id)
            assert run is not None
            resp_json = (await _load_run_dto(session, run)).model_dump(mode="json")
        await guard.complete(200, resp_json)

    if old_dispatch_id:
        await revoke_dispatch_token(ctx, old_dispatch_id, reason=f"operator_{target_state}")
        if ctx.runner_hub is not None:
            await ctx.runner_hub.request_abort(old_dispatch_id, reason=body.reason)

    await _emit_bus_event(
        ctx,
        run_id=run_id,
        node_id=nr.id,
        event_type=f"node.{target_state}",
        payload={"node_key": node_key, "reason": body.reason},
    )
    return JSONResponse(status_code=200, content=resp_json)


@router.post("/api/dispatches/{dispatch_id}/revoke-token")
async def revoke_dispatch_token_route(dispatch_id: str, request: Request) -> dict[str, Any]:
    ctx = request.app.state.ctx
    principal = resolve_principal(request, min_role="operator")
    if not principal.is_admin:
        async with ctx.db.session() as session:
            dsp = await session.get(Dispatch, dispatch_id)
            if dsp is not None:
                run = await session.get(WorkflowRun, dsp.run_id)
                if run is not None:
                    assert_tenant_access(principal, run.tenant_id)
    await revoke_dispatch_token(ctx, dispatch_id, reason="operator_revoke")
    return {"ok": True, "dispatch_id": dispatch_id}


@router.websocket("/ws/runners")
async def runner_ws_endpoint(websocket: WebSocket) -> None:
    ctx = websocket.app.state.ctx
    await ctx.runner_hub.handle_ws(websocket)
