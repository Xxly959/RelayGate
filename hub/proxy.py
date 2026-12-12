"""Zero-trust OpenAI-compatible Model Proxy with streaming usage metering and mid-stream revocation."""
from __future__ import annotations

import asyncio
import json
import math
from datetime import timedelta
from typing import Any, AsyncIterator

import httpx
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from sqlalchemy import select, update

from . import engine
from .db import utcnow
from .models import Dispatch, NodeRun, ProxyTokenAudit, TenantAccount
from .proxy_store import ProxyStoreUnavailableError, generate_proxy_token, hash_proxy_token

proxy_router = APIRouter()


async def issue_dispatch_proxy_token(
    ctx: Any,
    *,
    dispatch_id: str,
    run_id: str,
    node_id: str,
    max_tokens: int,
    max_requests: int,
    tenant_id: str = "default",
) -> str:
    """Mint a short-TTL scoped proxy token and persist its hash in proxy_tokens."""
    raw_token, token_hash = generate_proxy_token()
    ttl_sec = int(ctx.settings.proxy_token_ttl_sec)
    await ctx.proxy_store.issue_token(
        token_hash=token_hash,
        dispatch_id=dispatch_id,
        run_id=run_id,
        node_id=node_id,
        max_tokens=max_tokens,
        max_requests=max_requests,
        ttl_sec=ttl_sec,
        tenant_id=tenant_id,
    )
    now = utcnow()
    async with ctx.db.session() as session:
        session.add(
            ProxyTokenAudit(
                token_hash=token_hash,
                tenant_id=tenant_id or "default",
                dispatch_id=dispatch_id,
                run_id=run_id,
                node_id=node_id,
                max_tokens=max_tokens,
                max_requests=max_requests,
                used_tokens=0,
                used_requests=0,
                estimated_tokens=0,
                revoked=False,
                revoke_reason="",
                expires_at=now + timedelta(seconds=ttl_sec),
                created_at=now,
            )
        )
        await session.commit()
    return raw_token


async def _record_usage_audit(
    ctx: Any,
    *,
    token_hash: str,
    tenant_id: str,
    delta_tokens: int,
    delta_estimated: int,
    delta_requests: int = 1,
) -> None:
    """Atomically increment settled token/request deltas in DB audit tables (avoids ORM lost updates)."""
    d_tok = max(0, int(delta_tokens))
    d_est = max(0, int(delta_estimated))
    d_req = max(0, int(delta_requests))
    try:
        async with ctx.db.session() as session:
            await session.execute(
                update(ProxyTokenAudit)
                .where(ProxyTokenAudit.token_hash == token_hash)
                .values(
                    used_tokens=ProxyTokenAudit.used_tokens + d_tok,
                    estimated_tokens=ProxyTokenAudit.estimated_tokens + d_est,
                    used_requests=ProxyTokenAudit.used_requests + d_req,
                )
            )
            if tenant_id:
                await session.execute(
                    update(TenantAccount)
                    .where(TenantAccount.tenant_id == tenant_id)
                    .values(
                        used_tokens=TenantAccount.used_tokens + d_tok,
                        used_requests=TenantAccount.used_requests + d_req,
                    )
                )
            await session.commit()
    except Exception as exc:
        ctx.log.warning("Failed to persist proxy usage audit", extra={"err": str(exc)})


async def revoke_dispatch_token(ctx: Any, dispatch_id: str, reason: str = "node_finished") -> None:
    """Persist DB revocation first (fail-safe), then revoke in ProxyTokenStore and sync usage."""
    if not dispatch_id:
        return
    now = utcnow()
    token_hashes: list[str] = []
    async with ctx.db.session() as session:
        rows = list(
            (
                await session.scalars(
                    select(ProxyTokenAudit).where(ProxyTokenAudit.dispatch_id == dispatch_id)
                )
            ).all()
        )
        dirty = False
        for row in rows:
            if not row.revoked:
                row.revoked = True
                row.revoke_reason = reason[:128]
                row.revoked_at = row.revoked_at or now
                dirty = True
            token_hashes.append(row.token_hash)
        if dirty:
            await session.commit()

    if not token_hashes:
        return

    updates: list[tuple[str, int, int, int]] = []
    for token_hash in token_hashes:
        try:
            used_tokens, used_requests, est_tokens = await ctx.proxy_store.revoke_token(
                token_hash, reason
            )
            updates.append((token_hash, int(used_tokens), int(used_requests), int(est_tokens)))
        except ProxyStoreUnavailableError as exc:
            ctx.log.warning(
                "Proxy token revoked in DB; proxy store unavailable for immediate sync",
                dispatch_id=dispatch_id,
                extra={"err": str(exc)},
            )

    if updates:
        async with ctx.db.session() as session:
            for token_hash, u_tok, u_req, est_tok in updates:
                row = await session.get(ProxyTokenAudit, token_hash)
                if row is not None:
                    row.used_tokens = max(int(row.used_tokens), u_tok)
                    row.used_requests = max(int(row.used_requests), u_req)
                    row.estimated_tokens = max(int(row.estimated_tokens), est_tok)
            await session.commit()


async def sync_revoked_tokens_to_store(ctx: Any) -> int:
    """Reconcile unexpired DB-revoked tokens into ProxyTokenStore after store recovery."""
    now = utcnow()
    async with ctx.db.session() as session:
        rows = list(
            (
                await session.scalars(
                    select(ProxyTokenAudit).where(
                        ProxyTokenAudit.revoked.is_(True),
                        ProxyTokenAudit.expires_at > now,
                    )
                )
            ).all()
        )
    synced = 0
    for row in rows:
        try:
            await ctx.proxy_store.revoke_token(row.token_hash, row.revoke_reason or "db_sync")
            synced += 1
        except ProxyStoreUnavailableError:
            break
    return synced


async def _abort_on_budget_exceeded(ctx: Any, dispatch_id: str, run_id: str, node_id: str) -> None:
    if not dispatch_id:
        return
    now = utcnow()
    err_msg = "403 BUDGET_EXCEEDED: Node token/request budget exceeded"
    target_run_id = run_id
    target_node_id = node_id
    if not target_run_id or not target_node_id:
        async with ctx.db.session() as lookup_session:
            route = (
                await lookup_session.execute(
                    select(Dispatch.run_id, Dispatch.node_run_id).where(Dispatch.id == dispatch_id)
                )
            ).first()
            if route is not None:
                target_run_id = target_run_id or str(route[0])
                target_node_id = target_node_id or str(route[1])

    # Strict Lock Order: WorkflowRun (L1) -> NodeRun (L2) -> Dispatch (L3)
    async with ctx.db.session() as session:
        run = await engine._lock_run_for_update(session, target_run_id) if target_run_id else None
        nodes = await engine._lock_run_nodes_for_update(session, run.id) if run is not None else []
        nr = next((n for n in nodes if n.id == target_node_id), None)
        active_ids = [n.active_dispatch_id for n in nodes if n.active_dispatch_id]
        locked_dispatches = await engine._lock_dispatches_for_update(session, active_ids)
        dsp = locked_dispatches.get(dispatch_id)
        # A deferred usage callback may arrive after completion or redispatch.
        aborted = False
        if (
            run is not None and run.state not in engine.TERMINAL_RUN_STATES
            and nr is not None and nr.run_id == run.id
            and dsp is not None and dsp.run_id == run.id and dsp.node_run_id == nr.id
            and dsp.state == "running" and dsp.result_received_at is None
            and dsp.abort_requested_at is None
        ):
            aborted = await engine.transition_node_cas(
                session,
                nr.id,
                dsp.fencing_token,
                ("running", "unknown"),
                {
                    "state": "failed",
                    "error": err_msg,
                    "completed_at": now,
                    "lease_expires_at": None,
                    "updated_at": now,
                },
                extra_where=(NodeRun.active_dispatch_id == dispatch_id,),
            )
        if aborted:
            dsp.abort_requested_at = now
            dsp.state = "failed"
            dsp.finished_at = now
            for peer in locked_dispatches.values():
                if peer.id != dispatch_id:
                    engine.invalidate_locked_peer(peer, now)
            run.state = "failed"
            run.error = err_msg
            run.completed_at = now
            run.updated_at = now
        await session.commit()
    await revoke_dispatch_token(ctx, dispatch_id, reason="budget_exceeded")
    if not aborted:
        return
    if ctx.runner_hub is not None:
        await ctx.runner_hub.request_abort(dispatch_id, reason="BUDGET_EXCEEDED")
    ctx.log.warning(
        "Proxy budget exceeded; aborting dispatch",
        run_id=target_run_id,
        node_id=target_node_id,
        dispatch_id=dispatch_id,
    )


def _extract_bearer(request: Request) -> str:
    auth = request.headers.get("authorization") or ""
    if not auth.lower().startswith("bearer "):
        return ""
    return auth[7:].strip()


def _estimate_tokens(chars: int) -> int:
    return max(1, math.ceil(max(0, chars) / 3.5)) if chars > 0 else 0


@proxy_router.post("/proxy/v1/chat/completions")
async def proxy_chat_completions(request: Request):
    ctx = request.app.state.ctx
    raw_token = _extract_bearer(request)
    if not raw_token:
        ctx.metrics.inc("relaygate_proxy_requests_total", status="401")
        raise HTTPException(status_code=401, detail={"code": "TOKEN_INVALID", "message": "Missing Bearer token"})

    token_hash = hash_proxy_token(raw_token)
    try:
        res = await ctx.proxy_store.check_and_reserve_request(token_hash)
    except ProxyStoreUnavailableError as exc:
        ctx.metrics.inc("relaygate_proxy_requests_total", status="503")
        return JSONResponse(
            status_code=503,
            content={"error": {"code": "PROXY_STORE_UNAVAILABLE", "message": str(exc)}},
        )

    if not res.ok:
        if res.code in {"BUDGET_EXCEEDED", "TENANT_QUOTA_EXCEEDED", "TENANT_DISABLED"}:
            ctx.metrics.inc("relaygate_proxy_requests_total", status="403")
            ctx.metrics.inc("relaygate_proxy_403_total")
            ctx.metrics.inc("relaygate_budget_exceeded_total")
            await _abort_on_budget_exceeded(ctx, res.dispatch_id, res.run_id, res.node_id)
            msg = (
                "Tenant token/request quota exceeded"
                if res.code == "TENANT_QUOTA_EXCEEDED"
                else ("Tenant disabled" if res.code == "TENANT_DISABLED" else "Node token/request budget exceeded")
            )
            return JSONResponse(
                status_code=403,
                content={"error": {"code": res.code, "message": msg}},
            )
        ctx.metrics.inc("relaygate_proxy_requests_total", status="401")
        return JSONResponse(
            status_code=401,
            content={"error": {"code": res.code, "message": "Proxy token rejected"}},
        )

    # Secondary fail-closed DB revocation check: prevents silent fail-open if Redis missed a revoke.
    async with ctx.db.session() as session:
        audit = await session.get(ProxyTokenAudit, token_hash)
    if audit is None or audit.revoked:
        revoke_reason = (audit.revoke_reason if audit else "missing_audit") or "db_revoked_sync"
        try:
            await ctx.proxy_store.revoke_token(token_hash, revoke_reason)
        except ProxyStoreUnavailableError:
            pass
        ctx.metrics.inc("relaygate_proxy_requests_total", status="401")
        return JSONResponse(
            status_code=401,
            content={"error": {"code": "TOKEN_REVOKED", "message": "Proxy token revoked"}},
        )

    raw_body = await request.body()
    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except Exception as exc:
        ctx.metrics.inc("relaygate_proxy_requests_total", status="400")
        raise HTTPException(status_code=400, detail="Invalid JSON request body") from exc

    req_chars = len(raw_body)
    is_stream = bool(payload.get("stream"))
    upstream_base = ctx.settings.upstream_openai_base_url.rstrip("/")
    upstream_url = f"{upstream_base}/chat/completions"
    upstream_headers = {"Content-Type": "application/json"}
    if ctx.settings.upstream_openai_api_key:
        upstream_headers["Authorization"] = f"Bearer {ctx.settings.upstream_openai_api_key}"

    if not payload.get("model") and ctx.settings.upstream_default_model:
        payload["model"] = ctx.settings.upstream_default_model

    if not is_stream:
        return await _forward_non_streaming(
            ctx,
            token_hash=token_hash,
            reservation=res,
            upstream_url=upstream_url,
            upstream_headers=upstream_headers,
            payload=payload,
            req_chars=req_chars,
        )

    return await _forward_streaming(
        ctx,
        token_hash=token_hash,
        reservation=res,
        upstream_url=upstream_url,
        upstream_headers=upstream_headers,
        payload=payload,
        req_chars=req_chars,
    )


_RETRY_STATUSES = {429, 502, 503}
_RETRY_BACKOFF_SECS = (3.0, 8.0, 15.0, 25.0)


def _compute_retry_delay(resp: httpx.Response, attempt: int) -> float:
    base = _RETRY_BACKOFF_SECS[min(attempt, len(_RETRY_BACKOFF_SECS) - 1)]
    raw_after = resp.headers.get("retry-after")
    if raw_after:
        try:
            val = float(raw_after.strip())
            return max(1.0, min(30.0, val))
        except ValueError:
            pass
    return base


async def _send_upstream_with_retry(
    ctx: Any,
    *,
    client: httpx.AsyncClient,
    token_hash: str,
    upstream_url: str,
    upstream_headers: dict[str, str],
    payload: dict[str, Any],
    stream: bool,
) -> httpx.Response:
    for attempt in range(len(_RETRY_BACKOFF_SECS) + 1):
        req = client.build_request("POST", upstream_url, headers=upstream_headers, json=payload)
        try:
            resp = await client.send(req, stream=stream)
        except (httpx.RemoteProtocolError, httpx.ConnectError, httpx.ReadTimeout) as exc:
            if attempt >= len(_RETRY_BACKOFF_SECS):
                raise
            delay = _RETRY_BACKOFF_SECS[attempt]
            try:
                alive = await ctx.proxy_store.check_stream_alive(token_hash, 0)
                if not alive.ok:
                    return httpx.Response(status_code=401, json={"error": {"code": alive.code, "message": "Proxy token rejected"}})
            except ProxyStoreUnavailableError:
                return httpx.Response(status_code=503, json={"error": {"code": "PROXY_STORE_UNAVAILABLE", "message": "Proxy store unavailable"}})
            ctx.log.warning(
                "Upstream transient connection error; backing off before retry",
                extra={"err": type(exc).__name__, "attempt": attempt + 1, "delay_sec": delay},
            )
            await asyncio.sleep(delay)
            continue
        if resp.status_code not in _RETRY_STATUSES or attempt >= len(_RETRY_BACKOFF_SECS):
            return resp
        delay = _compute_retry_delay(resp, attempt)
        status_code = resp.status_code
        await resp.aclose()
        try:
            alive = await ctx.proxy_store.check_stream_alive(token_hash, 0)
            if not alive.ok:
                return httpx.Response(status_code=401, json={"error": {"code": alive.code, "message": "Proxy token rejected"}})
        except ProxyStoreUnavailableError:
            return httpx.Response(status_code=503, json={"error": {"code": "PROXY_STORE_UNAVAILABLE", "message": "Proxy store unavailable"}})
        ctx.log.warning(
            "Upstream transient status; backing off before retry",
            extra={"status": status_code, "attempt": attempt + 1, "delay_sec": delay},
        )
        await asyncio.sleep(delay)
    raise RuntimeError("Unreachable retry loop")


async def _forward_non_streaming(
    ctx: Any,
    *,
    token_hash: str,
    reservation: Any,
    upstream_url: str,
    upstream_headers: dict[str, str],
    payload: dict[str, Any],
    req_chars: int,
) -> JSONResponse:
    async with httpx.AsyncClient(timeout=httpx.Timeout(300.0, connect=10.0)) as client:
        resp = await _send_upstream_with_retry(
            ctx,
            client=client,
            token_hash=token_hash,
            upstream_url=upstream_url,
            upstream_headers=upstream_headers,
            payload=payload,
            stream=False,
        )
        if resp.status_code == 401 and resp.request is None:
            ctx.metrics.inc("relaygate_proxy_requests_total", status="401")
            return JSONResponse(status_code=401, content=resp.json())
        if resp.status_code == 503 and resp.request is None:
            ctx.metrics.inc("relaygate_proxy_requests_total", status="503")
            return JSONResponse(status_code=503, content=resp.json())
        await resp.aread()

    resp_bytes = resp.content
    try:
        data = resp.json()
    except Exception:
        data = None

    used_prompt = 0
    used_completion = 0
    estimated = 0
    total_delta = 0

    if isinstance(data, dict) and isinstance(data.get("usage"), dict):
        usage = data["usage"]
        used_prompt = int(usage.get("prompt_tokens") or 0)
        used_completion = int(usage.get("completion_tokens") or 0)
        total_delta = int(usage.get("total_tokens") or (used_prompt + used_completion))
    else:
        estimated = _estimate_tokens(req_chars + len(resp_bytes))
        total_delta = estimated

    try:
        exceeded, _ = await ctx.proxy_store.settle_tokens(
            token_hash, delta_tokens=total_delta, delta_estimated=estimated
        )
    except ProxyStoreUnavailableError as exc:
        ctx.metrics.inc("relaygate_proxy_requests_total", status="503")
        return JSONResponse(
            status_code=503,
            content={"error": {"code": "PROXY_STORE_UNAVAILABLE", "message": str(exc)}},
        )
    await _record_usage_audit(
        ctx,
        token_hash=token_hash,
        tenant_id=reservation.tenant_id,
        delta_tokens=total_delta,
        delta_estimated=estimated,
        delta_requests=1,
    )

    if used_prompt:
        ctx.metrics.inc("relaygate_proxy_tokens_total", used_prompt, kind="prompt")
    if used_completion:
        ctx.metrics.inc("relaygate_proxy_tokens_total", used_completion, kind="completion")
    if estimated:
        ctx.metrics.inc("relaygate_proxy_tokens_total", estimated, kind="estimated")

    if exceeded:
        ctx.metrics.inc("relaygate_budget_exceeded_total")
        await _abort_on_budget_exceeded(ctx, reservation.dispatch_id, reservation.run_id, reservation.node_id)

    ctx.metrics.inc("relaygate_proxy_requests_total", status=str(resp.status_code))
    if isinstance(data, dict):
        return JSONResponse(status_code=resp.status_code, content=data)
    return JSONResponse(status_code=resp.status_code, content={"raw": resp.text})


async def _forward_streaming(
    ctx: Any,
    *,
    token_hash: str,
    reservation: Any,
    upstream_url: str,
    upstream_headers: dict[str, str],
    payload: dict[str, Any],
    req_chars: int,
):
    injected = dict(payload)
    added_stream_options = False
    if "stream_options" not in injected:
        injected["stream_options"] = {"include_usage": True}
        added_stream_options = True

    client = httpx.AsyncClient(timeout=httpx.Timeout(300.0, connect=10.0))
    resp = await _send_upstream_with_retry(
        ctx,
        client=client,
        token_hash=token_hash,
        upstream_url=upstream_url,
        upstream_headers=upstream_headers,
        payload=injected,
        stream=True,
    )

    # Graceful fallback if upstream rejects stream_options with 400
    if resp.status_code == 400 and added_stream_options:
        err_body = (await resp.aread()).decode("utf-8", errors="replace")
        await resp.aclose()
        if "stream_options" in err_body or "include_usage" in err_body:
            resp = await _send_upstream_with_retry(
                ctx,
                client=client,
                token_hash=token_hash,
                upstream_url=upstream_url,
                upstream_headers=upstream_headers,
                payload=payload,
                stream=True,
            )
        else:
            await client.aclose()
            ctx.metrics.inc("relaygate_proxy_requests_total", status="400")
            return JSONResponse(status_code=400, content={"error": err_body})

    if resp.status_code >= 400:
        err_bytes = await resp.aread()
        status = resp.status_code
        await resp.aclose()
        await client.aclose()
        ctx.metrics.inc("relaygate_proxy_requests_total", status=str(status))
        try:
            return JSONResponse(status_code=status, content=json.loads(err_bytes.decode("utf-8")))
        except Exception:
            return JSONResponse(status_code=status, content={"error": err_bytes.decode("utf-8", errors="replace")})

    ctx.metrics.inc("relaygate_proxy_requests_total", status=str(resp.status_code))

    async def stream_body() -> AsyncIterator[bytes]:
        resp_chars = 0
        observed_prompt = 0
        observed_completion = 0
        observed_total = 0
        try:
            async for line in resp.aiter_lines():
                if not line:
                    yield b"\n"
                    continue
                chunk_bytes = (line + "\n").encode("utf-8")

                delta_chars = 0
                if line.startswith("data: "):
                    data_str = line[6:].strip()
                    if data_str and data_str != "[DONE]":
                        try:
                            parsed = json.loads(data_str)
                            if isinstance(parsed, dict):
                                if isinstance(parsed.get("usage"), dict):
                                    u = parsed["usage"]
                                    observed_prompt = int(u.get("prompt_tokens") or observed_prompt)
                                    observed_completion = int(u.get("completion_tokens") or observed_completion)
                                    observed_total = int(
                                        u.get("total_tokens") or (observed_prompt + observed_completion)
                                    )
                                for choice in parsed.get("choices") or []:
                                    if isinstance(choice, dict):
                                        delta = choice.get("delta")
                                        if isinstance(delta, dict):
                                            delta_chars += len(delta.get("content") or "")
                                            delta_chars += len(delta.get("reasoning_content") or "")
                                            for tc in delta.get("tool_calls") or []:
                                                if isinstance(tc, dict) and isinstance(tc.get("function"), dict):
                                                    fn = tc["function"]
                                                    delta_chars += len(fn.get("name") or "")
                                                    delta_chars += len(fn.get("arguments") or "")
                            else:
                                delta_chars = len(chunk_bytes)
                        except Exception:
                            delta_chars = len(chunk_bytes)
                else:
                    delta_chars = len(chunk_bytes)
                resp_chars += delta_chars

                pending_est = observed_total if observed_total > 0 else _estimate_tokens(req_chars + resp_chars)
                try:
                    alive = await ctx.proxy_store.check_stream_alive(token_hash, pending_est)
                except ProxyStoreUnavailableError:
                    ctx.metrics.inc("relaygate_proxy_revoked_mid_stream_total")
                    ctx.log.warning(
                        "revoked_mid_stream: proxy store unavailable",
                        run_id=reservation.run_id,
                        node_id=reservation.node_id,
                        dispatch_id=reservation.dispatch_id,
                    )
                    break

                if not alive.ok:
                    ctx.metrics.inc("relaygate_proxy_revoked_mid_stream_total")
                    if alive.code in {"BUDGET_EXCEEDED", "TENANT_QUOTA_EXCEEDED", "TENANT_DISABLED"}:
                        ctx.metrics.inc("relaygate_budget_exceeded_total")
                        await _abort_on_budget_exceeded(
                            ctx, reservation.dispatch_id, reservation.run_id, reservation.node_id
                        )
                    ctx.log.warning(
                        f"revoked_mid_stream: {alive.code}",
                        run_id=reservation.run_id,
                        node_id=reservation.node_id,
                        dispatch_id=reservation.dispatch_id,
                    )
                    break

                yield chunk_bytes
        finally:
            try:
                await resp.aclose()
            except Exception:
                pass
            try:
                await client.aclose()
            except Exception:
                pass

            if observed_total > 0:
                delta_tokens = observed_total
                estimated = 0
                if observed_prompt:
                    ctx.metrics.inc("relaygate_proxy_tokens_total", observed_prompt, kind="prompt")
                if observed_completion:
                    ctx.metrics.inc("relaygate_proxy_tokens_total", observed_completion, kind="completion")
            else:
                estimated = _estimate_tokens(req_chars + resp_chars)
                delta_tokens = estimated
                if estimated:
                    ctx.metrics.inc("relaygate_proxy_tokens_total", estimated, kind="estimated")

            try:
                exceeded, _ = await ctx.proxy_store.settle_tokens(
                    token_hash, delta_tokens=delta_tokens, delta_estimated=estimated
                )
                await _record_usage_audit(
                    ctx,
                    token_hash=token_hash,
                    tenant_id=reservation.tenant_id,
                    delta_tokens=delta_tokens,
                    delta_estimated=estimated,
                    delta_requests=1,
                )
                if exceeded:
                    ctx.metrics.inc("relaygate_budget_exceeded_total")
                    await _abort_on_budget_exceeded(
                        ctx, reservation.dispatch_id, reservation.run_id, reservation.node_id
                    )
            except ProxyStoreUnavailableError:
                pass

    return StreamingResponse(stream_body(), media_type="text/event-stream")
