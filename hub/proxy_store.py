"""ProxyTokenStore with atomic InMemory asyncio.Lock and Redis 7 Hash+Lua implementations."""
from __future__ import annotations

import asyncio
import hashlib
import secrets
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass

import redis.asyncio as aioredis


class ProxyStoreUnavailableError(RuntimeError):
    """Raised when Redis is configured for ProxyTokenStore but unreachable (fail-closed 503)."""


@dataclass
class TokenReservationResult:
    ok: bool
    code: str  # OK | TOKEN_INVALID | TOKEN_EXPIRED | TOKEN_REVOKED | BUDGET_EXCEEDED | TENANT_QUOTA_EXCEEDED | TENANT_DISABLED
    run_id: str = ""
    node_id: str = ""
    dispatch_id: str = ""
    tenant_id: str = ""
    used_tokens: int = 0
    used_requests: int = 0
    estimated_tokens: int = 0
    max_tokens: int = 0
    max_requests: int = 0


def hash_proxy_token(raw_token: str) -> str:
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


def generate_proxy_token() -> tuple[str, str]:
    raw = "rgp_" + secrets.token_urlsafe(24)
    return raw, hash_proxy_token(raw)


# Lua script 1: atomically check token + optional tenant quota and reserve 1 request on both layers.
_LUA_CHECK_AND_RESERVE = """
local key = KEYS[1]
local now = tonumber(ARGV[1])
if redis.call("EXISTS", key) == 0 then
    return {"ERR", "TOKEN_INVALID", "0", "0", "0", "0", "0", "", "", "", ""}
end
local revoked = redis.call("HGET", key, "revoked")
local expires_at = tonumber(redis.call("HGET", key, "expires_at") or "0")
local max_tokens = tonumber(redis.call("HGET", key, "max_tokens") or "0")
local max_requests = tonumber(redis.call("HGET", key, "max_requests") or "0")
local used_tokens = tonumber(redis.call("HGET", key, "used_tokens") or "0")
local used_requests = tonumber(redis.call("HGET", key, "used_requests") or "0")
local estimated_tokens = tonumber(redis.call("HGET", key, "estimated_tokens") or "0")
local run_id = redis.call("HGET", key, "run_id") or ""
local node_id = redis.call("HGET", key, "node_id") or ""
local dispatch_id = redis.call("HGET", key, "dispatch_id") or ""
local tenant_id = redis.call("HGET", key, "tenant_id") or ""

if revoked == "1" then
    return {"ERR", "TOKEN_REVOKED", tostring(used_tokens), tostring(used_requests), tostring(estimated_tokens), tostring(max_tokens), tostring(max_requests), run_id, node_id, dispatch_id, tenant_id}
end
if now >= expires_at then
    return {"ERR", "TOKEN_EXPIRED", tostring(used_tokens), tostring(used_requests), tostring(estimated_tokens), tostring(max_tokens), tostring(max_requests), run_id, node_id, dispatch_id, tenant_id}
end
if used_requests >= max_requests or used_tokens >= max_tokens then
    return {"ERR", "BUDGET_EXCEEDED", tostring(used_tokens), tostring(used_requests), tostring(estimated_tokens), tostring(max_tokens), tostring(max_requests), run_id, node_id, dispatch_id, tenant_id}
end

local tkey = ""
if tenant_id ~= "" then
    local candidate = "relaygate:tenant:" .. tenant_id
    if redis.call("EXISTS", candidate) == 1 then
        tkey = candidate
        local tenabled = redis.call("HGET", tkey, "enabled") or "1"
        if tenabled ~= "1" then
            return {"ERR", "TENANT_DISABLED", tostring(used_tokens), tostring(used_requests), tostring(estimated_tokens), tostring(max_tokens), tostring(max_requests), run_id, node_id, dispatch_id, tenant_id}
        end
        local tmax_tok = tonumber(redis.call("HGET", tkey, "max_tokens") or "0")
        local tmax_req = tonumber(redis.call("HGET", tkey, "max_requests") or "0")
        local tused_tok = tonumber(redis.call("HGET", tkey, "used_tokens") or "0")
        local tused_req = tonumber(redis.call("HGET", tkey, "used_requests") or "0")
        if tused_req >= tmax_req or tused_tok >= tmax_tok then
            return {"ERR", "TENANT_QUOTA_EXCEEDED", tostring(used_tokens), tostring(used_requests), tostring(estimated_tokens), tostring(max_tokens), tostring(max_requests), run_id, node_id, dispatch_id, tenant_id}
        end
    end
end

used_requests = redis.call("HINCRBY", key, "used_requests", 1)
if tkey ~= "" then
    redis.call("HINCRBY", tkey, "used_requests", 1)
end
return {"OK", "OK", tostring(used_tokens), tostring(used_requests), tostring(estimated_tokens), tostring(max_tokens), tostring(max_requests), run_id, node_id, dispatch_id, tenant_id}
"""

# Lua script 2: per-chunk check during streaming across dispatch + optional tenant quota.
_LUA_CHECK_STREAM_ALIVE = """
local key = KEYS[1]
local now = tonumber(ARGV[1])
local pending_est = tonumber(ARGV[2])
if redis.call("EXISTS", key) == 0 then
    return {"ERR", "TOKEN_INVALID", "0", "0", "", "", "", ""}
end
local revoked = redis.call("HGET", key, "revoked")
local expires_at = tonumber(redis.call("HGET", key, "expires_at") or "0")
local max_tokens = tonumber(redis.call("HGET", key, "max_tokens") or "0")
local used_tokens = tonumber(redis.call("HGET", key, "used_tokens") or "0")
local run_id = redis.call("HGET", key, "run_id") or ""
local node_id = redis.call("HGET", key, "node_id") or ""
local dispatch_id = redis.call("HGET", key, "dispatch_id") or ""
local tenant_id = redis.call("HGET", key, "tenant_id") or ""

if revoked == "1" then
    return {"ERR", "TOKEN_REVOKED", tostring(used_tokens), tostring(max_tokens), run_id, node_id, dispatch_id, tenant_id}
end
if now >= expires_at then
    return {"ERR", "TOKEN_EXPIRED", tostring(used_tokens), tostring(max_tokens), run_id, node_id, dispatch_id, tenant_id}
end
if (used_tokens + pending_est) > max_tokens then
    return {"ERR", "BUDGET_EXCEEDED", tostring(used_tokens), tostring(max_tokens), run_id, node_id, dispatch_id, tenant_id}
end
if tenant_id ~= "" then
    local tkey = "relaygate:tenant:" .. tenant_id
    if redis.call("EXISTS", tkey) == 1 then
        local tenabled = redis.call("HGET", tkey, "enabled") or "1"
        if tenabled ~= "1" then
            return {"ERR", "TENANT_DISABLED", tostring(used_tokens), tostring(max_tokens), run_id, node_id, dispatch_id, tenant_id}
        end
        local tmax_tok = tonumber(redis.call("HGET", tkey, "max_tokens") or "0")
        local tused_tok = tonumber(redis.call("HGET", tkey, "used_tokens") or "0")
        if (tused_tok + pending_est) > tmax_tok then
            return {"ERR", "TENANT_QUOTA_EXCEEDED", tostring(used_tokens), tostring(max_tokens), run_id, node_id, dispatch_id, tenant_id}
        end
    end
end
return {"OK", "OK", tostring(used_tokens), tostring(max_tokens), run_id, node_id, dispatch_id, tenant_id}
"""

# Lua script 3: atomically settle actual/estimated tokens on both dispatch and tenant layers.
_LUA_SETTLE_TOKENS = """
local key = KEYS[1]
local delta_tokens = tonumber(ARGV[1])
local delta_estimated = tonumber(ARGV[2])
if redis.call("EXISTS", key) == 0 then
    return {"ERR", "TOKEN_INVALID", "0", "0", "0"}
end
local max_tokens = tonumber(redis.call("HGET", key, "max_tokens") or "0")
local used_tokens = redis.call("HINCRBY", key, "used_tokens", delta_tokens)
local estimated_tokens = redis.call("HINCRBY", key, "estimated_tokens", delta_estimated)
local exceeded = "0"
if used_tokens > max_tokens then
    exceeded = "1"
end
local tenant_id = redis.call("HGET", key, "tenant_id") or ""
if tenant_id ~= "" then
    local tkey = "relaygate:tenant:" .. tenant_id
    if redis.call("EXISTS", tkey) == 1 then
        local tmax_tok = tonumber(redis.call("HGET", tkey, "max_tokens") or "0")
        local tused_tok = redis.call("HINCRBY", tkey, "used_tokens", delta_tokens)
        if tused_tok > tmax_tok then
            exceeded = "1"
        end
    end
end
return {"OK", exceeded, tostring(used_tokens), tostring(estimated_tokens), tostring(max_tokens)}
"""

# Lua script 4: mark revoked while retaining cumulative counters for audit.
_LUA_REVOKE = """
local key = KEYS[1]
local reason = ARGV[1]
if redis.call("EXISTS", key) == 0 then
    return {"0", "0", "0", "0"}
end
redis.call("HSET", key, "revoked", "1", "revoke_reason", reason)
local used_tokens = redis.call("HGET", key, "used_tokens") or "0"
local used_requests = redis.call("HGET", key, "used_requests") or "0"
local estimated_tokens = redis.call("HGET", key, "estimated_tokens") or "0"
return {"1", tostring(used_tokens), tostring(used_requests), tostring(estimated_tokens)}
"""


class ProxyTokenStore(ABC):
    """Atomic short-TTL Proxy token and budget state store."""

    @abstractmethod
    async def start(self) -> None: ...

    @abstractmethod
    async def close(self) -> None: ...

    @abstractmethod
    async def issue_token(
        self,
        *,
        token_hash: str,
        dispatch_id: str,
        run_id: str,
        node_id: str,
        max_tokens: int,
        max_requests: int,
        ttl_sec: int,
        tenant_id: str = "",
    ) -> float:
        """Store token and return expires_at unix timestamp."""

    @abstractmethod
    async def set_tenant_quota(
        self,
        tenant_id: str,
        *,
        max_tokens: int,
        max_requests: int,
        enabled: bool = True,
        used_tokens: int | None = None,
        used_requests: int | None = None,
    ) -> None:
        """Configure or update tenant-level atomic quota."""

    @abstractmethod
    async def get_tenant_usage(self, tenant_id: str) -> dict[str, int | bool] | None:
        """Return live tenant usage counters if registered."""

    @abstractmethod
    async def check_and_reserve_request(self, token_hash: str) -> TokenReservationResult: ...

    @abstractmethod
    async def check_stream_alive(
        self, token_hash: str, pending_estimated_tokens: int = 0
    ) -> TokenReservationResult: ...

    @abstractmethod
    async def settle_tokens(
        self, token_hash: str, delta_tokens: int, delta_estimated: int = 0
    ) -> tuple[bool, int]:
        """Atomically add tokens; returns (budget_exceeded, new_used_tokens)."""

    @abstractmethod
    async def revoke_token(self, token_hash: str, reason: str = "revoked") -> tuple[int, int, int]:
        """Revoke token and return (used_tokens, used_requests, estimated_tokens)."""


class InMemoryProxyTokenStore(ProxyTokenStore):
    """In-memory ProxyTokenStore guarded by asyncio.Lock matching Redis Lua atomicity."""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._tokens: dict[str, dict] = {}
        self._tenants: dict[str, dict] = {}

    async def start(self) -> None:
        return None

    async def close(self) -> None:
        self._tokens.clear()
        self._tenants.clear()

    async def set_tenant_quota(
        self,
        tenant_id: str,
        *,
        max_tokens: int,
        max_requests: int,
        enabled: bool = True,
        used_tokens: int | None = None,
        used_requests: int | None = None,
    ) -> None:
        tid = str(tenant_id or "").strip()
        if not tid:
            return
        async with self._lock:
            existing = self._tenants.get(tid)
            if existing is None:
                self._tenants[tid] = {
                    "max_tokens": int(max_tokens),
                    "max_requests": int(max_requests),
                    "used_tokens": int(used_tokens or 0),
                    "used_requests": int(used_requests or 0),
                    "enabled": bool(enabled),
                }
            else:
                existing["max_tokens"] = int(max_tokens)
                existing["max_requests"] = int(max_requests)
                existing["enabled"] = bool(enabled)
                if used_tokens is not None:
                    existing["used_tokens"] = max(existing["used_tokens"], int(used_tokens))
                if used_requests is not None:
                    existing["used_requests"] = max(existing["used_requests"], int(used_requests))

    async def get_tenant_usage(self, tenant_id: str) -> dict[str, int | bool] | None:
        async with self._lock:
            rec = self._tenants.get(tenant_id)
            return dict(rec) if rec is not None else None

    async def issue_token(
        self,
        *,
        token_hash: str,
        dispatch_id: str,
        run_id: str,
        node_id: str,
        max_tokens: int,
        max_requests: int,
        ttl_sec: int,
        tenant_id: str = "",
    ) -> float:
        expires_at = time.time() + max(1, int(ttl_sec))
        async with self._lock:
            self._tokens[token_hash] = {
                "dispatch_id": dispatch_id,
                "run_id": run_id,
                "node_id": node_id,
                "tenant_id": str(tenant_id or ""),
                "max_tokens": int(max_tokens),
                "max_requests": int(max_requests),
                "used_tokens": 0,
                "used_requests": 0,
                "estimated_tokens": 0,
                "revoked": False,
                "revoke_reason": "",
                "expires_at": expires_at,
            }
        return expires_at

    async def check_and_reserve_request(self, token_hash: str) -> TokenReservationResult:
        now = time.time()
        async with self._lock:
            rec = self._tokens.get(token_hash)
            if rec is None:
                return TokenReservationResult(ok=False, code="TOKEN_INVALID")
            tenant_id = str(rec.get("tenant_id") or "")
            if rec["revoked"]:
                return TokenReservationResult(
                    ok=False,
                    code="TOKEN_REVOKED",
                    run_id=rec["run_id"],
                    node_id=rec["node_id"],
                    dispatch_id=rec["dispatch_id"],
                    tenant_id=tenant_id,
                )
            if now >= rec["expires_at"]:
                return TokenReservationResult(
                    ok=False,
                    code="TOKEN_EXPIRED",
                    run_id=rec["run_id"],
                    node_id=rec["node_id"],
                    dispatch_id=rec["dispatch_id"],
                    tenant_id=tenant_id,
                )
            if rec["used_requests"] >= rec["max_requests"] or rec["used_tokens"] >= rec["max_tokens"]:
                return TokenReservationResult(
                    ok=False,
                    code="BUDGET_EXCEEDED",
                    run_id=rec["run_id"],
                    node_id=rec["node_id"],
                    dispatch_id=rec["dispatch_id"],
                    tenant_id=tenant_id,
                    used_tokens=rec["used_tokens"],
                    used_requests=rec["used_requests"],
                    max_tokens=rec["max_tokens"],
                    max_requests=rec["max_requests"],
                )
            trec = self._tenants.get(tenant_id) if tenant_id else None
            if trec is not None:
                if not trec["enabled"]:
                    return TokenReservationResult(
                        ok=False,
                        code="TENANT_DISABLED",
                        run_id=rec["run_id"],
                        node_id=rec["node_id"],
                        dispatch_id=rec["dispatch_id"],
                        tenant_id=tenant_id,
                    )
                if (
                    trec["used_requests"] >= trec["max_requests"]
                    or trec["used_tokens"] >= trec["max_tokens"]
                ):
                    return TokenReservationResult(
                        ok=False,
                        code="TENANT_QUOTA_EXCEEDED",
                        run_id=rec["run_id"],
                        node_id=rec["node_id"],
                        dispatch_id=rec["dispatch_id"],
                        tenant_id=tenant_id,
                        used_tokens=rec["used_tokens"],
                        used_requests=rec["used_requests"],
                        max_tokens=rec["max_tokens"],
                        max_requests=rec["max_requests"],
                    )
            rec["used_requests"] += 1
            if trec is not None:
                trec["used_requests"] += 1
            return TokenReservationResult(
                ok=True,
                code="OK",
                run_id=rec["run_id"],
                node_id=rec["node_id"],
                dispatch_id=rec["dispatch_id"],
                tenant_id=tenant_id,
                used_tokens=rec["used_tokens"],
                used_requests=rec["used_requests"],
                estimated_tokens=rec["estimated_tokens"],
                max_tokens=rec["max_tokens"],
                max_requests=rec["max_requests"],
            )

    async def check_stream_alive(
        self, token_hash: str, pending_estimated_tokens: int = 0
    ) -> TokenReservationResult:
        now = time.time()
        async with self._lock:
            rec = self._tokens.get(token_hash)
            if rec is None:
                return TokenReservationResult(ok=False, code="TOKEN_INVALID")
            tenant_id = str(rec.get("tenant_id") or "")
            if rec["revoked"]:
                return TokenReservationResult(
                    ok=False,
                    code="TOKEN_REVOKED",
                    run_id=rec["run_id"],
                    node_id=rec["node_id"],
                    dispatch_id=rec["dispatch_id"],
                    tenant_id=tenant_id,
                )
            if now >= rec["expires_at"]:
                return TokenReservationResult(
                    ok=False,
                    code="TOKEN_EXPIRED",
                    run_id=rec["run_id"],
                    node_id=rec["node_id"],
                    dispatch_id=rec["dispatch_id"],
                    tenant_id=tenant_id,
                )
            if (rec["used_tokens"] + int(pending_estimated_tokens)) > rec["max_tokens"]:
                return TokenReservationResult(
                    ok=False,
                    code="BUDGET_EXCEEDED",
                    run_id=rec["run_id"],
                    node_id=rec["node_id"],
                    dispatch_id=rec["dispatch_id"],
                    tenant_id=tenant_id,
                    used_tokens=rec["used_tokens"],
                    max_tokens=rec["max_tokens"],
                )
            trec = self._tenants.get(tenant_id) if tenant_id else None
            if trec is not None:
                if not trec["enabled"]:
                    return TokenReservationResult(
                        ok=False,
                        code="TENANT_DISABLED",
                        run_id=rec["run_id"],
                        node_id=rec["node_id"],
                        dispatch_id=rec["dispatch_id"],
                        tenant_id=tenant_id,
                    )
                if (trec["used_tokens"] + int(pending_estimated_tokens)) > trec["max_tokens"]:
                    return TokenReservationResult(
                        ok=False,
                        code="TENANT_QUOTA_EXCEEDED",
                        run_id=rec["run_id"],
                        node_id=rec["node_id"],
                        dispatch_id=rec["dispatch_id"],
                        tenant_id=tenant_id,
                        used_tokens=rec["used_tokens"],
                        max_tokens=rec["max_tokens"],
                    )
            return TokenReservationResult(
                ok=True,
                code="OK",
                run_id=rec["run_id"],
                node_id=rec["node_id"],
                dispatch_id=rec["dispatch_id"],
                tenant_id=tenant_id,
                used_tokens=rec["used_tokens"],
                max_tokens=rec["max_tokens"],
            )

    async def settle_tokens(
        self, token_hash: str, delta_tokens: int, delta_estimated: int = 0
    ) -> tuple[bool, int]:
        async with self._lock:
            rec = self._tokens.get(token_hash)
            if rec is None:
                return False, 0
            delta = max(0, int(delta_tokens))
            rec["used_tokens"] += delta
            rec["estimated_tokens"] += max(0, int(delta_estimated))
            exceeded = rec["used_tokens"] > rec["max_tokens"]
            tenant_id = str(rec.get("tenant_id") or "")
            trec = self._tenants.get(tenant_id) if tenant_id else None
            if trec is not None:
                trec["used_tokens"] += delta
                if trec["used_tokens"] > trec["max_tokens"]:
                    exceeded = True
            return exceeded, int(rec["used_tokens"])

    async def revoke_token(self, token_hash: str, reason: str = "revoked") -> tuple[int, int, int]:
        async with self._lock:
            rec = self._tokens.get(token_hash)
            if rec is None:
                return 0, 0, 0
            rec["revoked"] = True
            rec["revoke_reason"] = reason
            return (
                int(rec["used_tokens"]),
                int(rec["used_requests"]),
                int(rec["estimated_tokens"]),
            )


class RedisProxyTokenStore(ProxyTokenStore):
    """Redis 7 Hash + TTL + atomic Lua ProxyTokenStore (fail-closed when Redis is unreachable)."""

    def __init__(self, redis_url: str) -> None:
        self.redis_url = redis_url
        self._client: aioredis.Redis | None = None

    @staticmethod
    def _key(token_hash: str) -> str:
        return f"relaygate:ptok:{token_hash}"

    @staticmethod
    def _tenant_key(tenant_id: str) -> str:
        return f"relaygate:tenant:{tenant_id}"

    async def start(self) -> None:
        self._client = aioredis.from_url(
            self.redis_url,
            decode_responses=True,
            socket_timeout=2.0,
            socket_connect_timeout=2.0,
        )

    async def close(self) -> None:
        if self._client is not None:
            try:
                await self._client.aclose()
            except Exception:
                pass
            self._client = None

    def _require_client(self) -> aioredis.Redis:
        if self._client is None:
            raise ProxyStoreUnavailableError("RedisProxyTokenStore not started")
        return self._client

    async def set_tenant_quota(
        self,
        tenant_id: str,
        *,
        max_tokens: int,
        max_requests: int,
        enabled: bool = True,
        used_tokens: int | None = None,
        used_requests: int | None = None,
    ) -> None:
        tid = str(tenant_id or "").strip()
        if not tid:
            return
        client = self._require_client()
        tkey = self._tenant_key(tid)
        mapping = {
            "max_tokens": str(int(max_tokens)),
            "max_requests": str(int(max_requests)),
            "enabled": "1" if enabled else "0",
        }
        try:
            async with client.pipeline(transaction=True) as pipe:
                pipe.hset(tkey, mapping=mapping)
                if used_tokens is not None:
                    pipe.hsetnx(tkey, "used_tokens", str(int(used_tokens)))
                else:
                    pipe.hsetnx(tkey, "used_tokens", "0")
                if used_requests is not None:
                    pipe.hsetnx(tkey, "used_requests", str(int(used_requests)))
                else:
                    pipe.hsetnx(tkey, "used_requests", "0")
                await pipe.execute()
        except Exception as exc:
            raise ProxyStoreUnavailableError(f"Redis unavailable during set_tenant_quota: {exc}") from exc

    async def get_tenant_usage(self, tenant_id: str) -> dict[str, int | bool] | None:
        client = self._require_client()
        try:
            raw = await client.hgetall(self._tenant_key(tenant_id))
        except Exception as exc:
            raise ProxyStoreUnavailableError(f"Redis unavailable during get_tenant_usage: {exc}") from exc
        if not raw:
            return None
        return {
            "max_tokens": int(raw.get("max_tokens") or 0),
            "max_requests": int(raw.get("max_requests") or 0),
            "used_tokens": int(raw.get("used_tokens") or 0),
            "used_requests": int(raw.get("used_requests") or 0),
            "enabled": (raw.get("enabled") or "1") == "1",
        }

    async def issue_token(
        self,
        *,
        token_hash: str,
        dispatch_id: str,
        run_id: str,
        node_id: str,
        max_tokens: int,
        max_requests: int,
        ttl_sec: int,
        tenant_id: str = "",
    ) -> float:
        client = self._require_client()
        ttl = max(1, int(ttl_sec))
        expires_at = time.time() + ttl
        key = self._key(token_hash)
        try:
            async with client.pipeline(transaction=True) as pipe:
                pipe.hset(
                    key,
                    mapping={
                        "dispatch_id": dispatch_id,
                        "run_id": run_id,
                        "node_id": node_id,
                        "tenant_id": str(tenant_id or ""),
                        "max_tokens": str(int(max_tokens)),
                        "max_requests": str(int(max_requests)),
                        "used_tokens": "0",
                        "used_requests": "0",
                        "estimated_tokens": "0",
                        "revoked": "0",
                        "revoke_reason": "",
                        "expires_at": f"{expires_at:.3f}",
                    },
                )
                # Keep hash slightly beyond expires_at so audit/401 EXPIRED distinguishes from invalid.
                pipe.expire(key, ttl + 300)
                await pipe.execute()
            return expires_at
        except Exception as exc:
            raise ProxyStoreUnavailableError(f"Redis unavailable during issue_token: {exc}") from exc

    async def check_and_reserve_request(self, token_hash: str) -> TokenReservationResult:
        client = self._require_client()
        try:
            res = await client.eval(
                _LUA_CHECK_AND_RESERVE, 1, self._key(token_hash), f"{time.time():.3f}"
            )
        except Exception as exc:
            raise ProxyStoreUnavailableError(f"Redis unavailable: {exc}") from exc

        status, code, u_tok, u_req, est_tok, m_tok, m_req, run_id, node_id, dsp_id, tenant_id = res
        return TokenReservationResult(
            ok=(status == "OK"),
            code=str(code),
            run_id=str(run_id),
            node_id=str(node_id),
            dispatch_id=str(dsp_id),
            tenant_id=str(tenant_id),
            used_tokens=int(u_tok),
            used_requests=int(u_req),
            estimated_tokens=int(est_tok),
            max_tokens=int(m_tok),
            max_requests=int(m_req),
        )

    async def check_stream_alive(
        self, token_hash: str, pending_estimated_tokens: int = 0
    ) -> TokenReservationResult:
        client = self._require_client()
        try:
            res = await client.eval(
                _LUA_CHECK_STREAM_ALIVE,
                1,
                self._key(token_hash),
                f"{time.time():.3f}",
                str(max(0, int(pending_estimated_tokens))),
            )
        except Exception as exc:
            raise ProxyStoreUnavailableError(f"Redis unavailable during stream check: {exc}") from exc

        status, code, u_tok, m_tok, run_id, node_id, dsp_id, tenant_id = res
        return TokenReservationResult(
            ok=(status == "OK"),
            code=str(code),
            run_id=str(run_id),
            node_id=str(node_id),
            dispatch_id=str(dsp_id),
            tenant_id=str(tenant_id),
            used_tokens=int(u_tok),
            max_tokens=int(m_tok),
        )

    async def settle_tokens(
        self, token_hash: str, delta_tokens: int, delta_estimated: int = 0
    ) -> tuple[bool, int]:
        client = self._require_client()
        try:
            res = await client.eval(
                _LUA_SETTLE_TOKENS,
                1,
                self._key(token_hash),
                str(max(0, int(delta_tokens))),
                str(max(0, int(delta_estimated))),
            )
        except Exception as exc:
            raise ProxyStoreUnavailableError(f"Redis unavailable during settle: {exc}") from exc
        if res[0] != "OK":
            return False, 0
        return res[1] == "1", int(res[2])

    async def revoke_token(self, token_hash: str, reason: str = "revoked") -> tuple[int, int, int]:
        client = self._require_client()
        try:
            res = await client.eval(_LUA_REVOKE, 1, self._key(token_hash), reason[:128])
        except Exception as exc:
            raise ProxyStoreUnavailableError(f"Redis unavailable during revoke: {exc}") from exc
        if res[0] == "0":
            return 0, 0, 0
        return int(res[1]), int(res[2]), int(res[3])


def build_proxy_token_store(redis_url: str) -> ProxyTokenStore:
    if str(redis_url or "").strip():
        return RedisProxyTokenStore(redis_url.strip())
    return InMemoryProxyTokenStore()
