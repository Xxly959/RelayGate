"""Optional Redis SET NX PX scheduler deduplication lock (DB CAS remains authoritative)."""
from __future__ import annotations

import uuid

import redis.asyncio as aioredis

_LUA_RELEASE = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
"""


class SchedulerLock:
    """Best-effort distributed lock to reduce redundant polling across Hub instances."""

    def __init__(self, redis_url: str = "") -> None:
        self.redis_url = str(redis_url or "").strip()
        self._client: aioredis.Redis | None = None

    async def start(self) -> None:
        if self.redis_url:
            self._client = aioredis.from_url(
                self.redis_url,
                decode_responses=True,
                socket_timeout=1.0,
                socket_connect_timeout=1.0,
            )

    async def close(self) -> None:
        if self._client is not None:
            try:
                await self._client.aclose()
            except Exception:
                pass
            self._client = None

    async def acquire(self, key: str, ttl_ms: int = 2000) -> str | None:
        """Acquire lock token; returns token or 'local' if Redis absent/unavailable."""
        if self._client is None:
            return "local"
        token = uuid.uuid4().hex
        try:
            ok = await self._client.set(f"relaygate:lock:{key}", token, nx=True, px=ttl_ms)
            return token if ok else None
        except Exception:
            # Degrade gracefully: DB CAS & UNIQUE constraints guarantee safety.
            return "local"

    async def release(self, key: str, token: str | None) -> None:
        if not token or token == "local" or self._client is None:
            return
        try:
            await self._client.eval(_LUA_RELEASE, 1, f"relaygate:lock:{key}", token)
        except Exception:
            pass
