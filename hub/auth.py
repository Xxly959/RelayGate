"""Lightweight HS256 JWT authentication, RBAC, and multi-tenant bootstrap helpers."""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time
from dataclasses import dataclass
from typing import Any

from fastapi import HTTPException, Request
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from .db import utcnow
from .models import TenantAccount, UserAccount

ROLE_RANK = {"viewer": 1, "operator": 2, "admin": 3}
VALID_ROLES = frozenset(ROLE_RANK.keys())


@dataclass(frozen=True)
class AuthPrincipal:
    username: str
    role: str
    tenant_id: str
    authenticated: bool = True

    @property
    def is_admin(self) -> bool:
        return self.role == "admin"


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(data: str) -> bytes:
    padding = "=" * (-len(data) % 4)
    return base64.urlsafe_b64decode((data + padding).encode("ascii"))


def hash_password(password: str, *, salt: str | None = None, iterations: int = 120_000) -> str:
    actual_salt = salt or secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), actual_salt.encode("utf-8"), iterations)
    return f"pbkdf2_sha256${iterations}${actual_salt}${dk.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        scheme, iter_str, salt, expected_hex = stored_hash.split("$", 3)
        if scheme != "pbkdf2_sha256":
            return False
        iterations = int(iter_str)
    except ValueError:
        return False
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), iterations)
    return hmac.compare_digest(dk.hex(), expected_hex)


def encode_jwt_hs256(
    payload: dict[str, Any],
    secret: str,
    *,
    ttl_sec: int = 3600,
    now_ts: int | None = None,
) -> str:
    issued_at = int(now_ts if now_ts is not None else time.time())
    body = dict(payload)
    body.setdefault("iat", issued_at)
    body["exp"] = issued_at + max(60, int(ttl_sec))
    header_seg = _b64url_encode(
        json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode("utf-8")
    )
    payload_seg = _b64url_encode(
        json.dumps(body, separators=(",", ":"), sort_keys=True).encode("utf-8")
    )
    signing_input = f"{header_seg}.{payload_seg}".encode("ascii")
    sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    return f"{header_seg}.{payload_seg}.{_b64url_encode(sig)}"


def decode_jwt_hs256(token: str, secret: str, *, now_ts: int | None = None) -> dict[str, Any]:
    parts = token.split(".")
    if len(parts) != 3:
        raise HTTPException(status_code=401, detail="Malformed bearer token")
    header_seg, payload_seg, sig_seg = parts
    try:
        header = json.loads(_b64url_decode(header_seg).decode("utf-8"))
        if header.get("alg") != "HS256":
            raise HTTPException(status_code=401, detail="Unsupported JWT algorithm")
        signing_input = f"{header_seg}.{payload_seg}".encode("ascii")
        expected_sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
        provided_sig = _b64url_decode(sig_seg)
        if not hmac.compare_digest(expected_sig, provided_sig):
            raise HTTPException(status_code=401, detail="Invalid token signature")
        payload = json.loads(_b64url_decode(payload_seg).decode("utf-8"))
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=401, detail="Invalid bearer token") from exc

    now = int(now_ts if now_ts is not None else time.time())
    exp = int(payload.get("exp") or 0)
    if exp <= now:
        raise HTTPException(status_code=401, detail="Token expired")
    return payload


def _extract_bearer_token(request: Request) -> str | None:
    auth_header = (request.headers.get("Authorization") or "").strip()
    if auth_header.lower().startswith("bearer "):
        tok = auth_header[7:].strip()
        if tok:
            return tok
    query_tok = (request.query_params.get("access_token") or "").strip()
    return query_tok or None


def resolve_principal(request: Request, *, min_role: str = "viewer") -> AuthPrincipal:
    """Resolve current principal and enforce RBAC when AUTH_ENABLED=True."""
    ctx = request.app.state.ctx
    token = _extract_bearer_token(request)

    if not ctx.settings.auth_enabled:
        if token:
            try:
                claims = decode_jwt_hs256(token, ctx.settings.jwt_secret)
                role = str(claims.get("role") or "operator")
                if role in VALID_ROLES:
                    return AuthPrincipal(
                        username=str(claims.get("sub") or "user"),
                        role=role,
                        tenant_id=str(claims.get("tenant_id") or "default"),
                        authenticated=True,
                    )
            except HTTPException:
                pass
        return AuthPrincipal(
            username="anonymous",
            role="admin",
            tenant_id="default",
            authenticated=False,
        )

    if not token:
        raise HTTPException(
            status_code=401,
            detail="Missing bearer token",
            headers={"WWW-Authenticate": "Bearer"},
        )
    claims = decode_jwt_hs256(token, ctx.settings.jwt_secret)
    role = str(claims.get("role") or "")
    tenant_id = str(claims.get("tenant_id") or "")
    username = str(claims.get("sub") or "")
    if not username or not tenant_id or role not in VALID_ROLES:
        raise HTTPException(status_code=401, detail="Invalid token claims")

    if ROLE_RANK[role] < ROLE_RANK[min_role]:
        raise HTTPException(
            status_code=403,
            detail=f"Role '{role}' cannot perform this action (requires '{min_role}')",
        )
    return AuthPrincipal(username=username, role=role, tenant_id=tenant_id, authenticated=True)


def assert_tenant_access(principal: AuthPrincipal, resource_tenant_id: str) -> None:
    if principal.is_admin:
        return
    if principal.tenant_id != resource_tenant_id:
        raise HTTPException(status_code=403, detail="Cross-tenant access denied")


async def seed_default_auth(session: AsyncSession, settings: Any) -> list[TenantAccount]:
    """Ensure the default tenant and bootstrap admin exist (safe under concurrent multi-Hub boot)."""
    now = utcnow()
    default_tenant = await session.get(TenantAccount, "default")
    if default_tenant is None:
        session.add(
            TenantAccount(
                tenant_id="default",
                name="Default Tenant",
                max_tokens=int(settings.default_tenant_max_tokens),
                max_requests=int(settings.default_tenant_max_requests),
                used_tokens=0,
                used_requests=0,
                enabled=True,
                created_at=now,
            )
        )
        try:
            await session.commit()
        except IntegrityError:
            await session.rollback()

    existing_user = await session.scalar(select(UserAccount.username).limit(1))
    if existing_user is None:
        session.add(
            UserAccount(
                username=str(settings.bootstrap_admin_username),
                password_hash=hash_password(str(settings.bootstrap_admin_password)),
                role="admin",
                tenant_id="default",
                disabled=False,
                created_at=now,
            )
        )
        try:
            await session.commit()
        except IntegrityError:
            await session.rollback()

    return list((await session.scalars(select(TenantAccount))).all())
