"""Atomic reserve-first Idempotency-Key guard backed by PRIMARY KEY uniqueness."""
from __future__ import annotations

import asyncio
import hashlib
import json
import time
from typing import Any

from fastapi import HTTPException, Request
from fastapi.responses import JSONResponse
from sqlalchemy import delete, update
from sqlalchemy.exc import IntegrityError

from .db import Database, utcnow
from .models import IdempotencyRecord


def payload_hash(route: str, body_dict: dict[str, Any], scope: str = "") -> str:
    canonical = json.dumps(
        {"route": route, "scope": scope, "body": body_dict},
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class IdempotencyGuard:
    """Async context manager that reserves an Idempotency-Key via PK INSERT before execution.

    Lifecycle:
    1. If header is absent -> no-op.
    2. Attempt atomic INSERT with state='processing'.
    3. On PK conflict (IntegrityError):
       - Verify route + request_hash match (else HTTP 409).
       - If existing state=='completed' -> replay cached status_code & JSON response.
       - If existing state=='processing' -> briefly poll for completion; if still in-flight
         after wait_timeout_sec -> HTTP 409 with Retry-After.
       - If placeholder vanished (owner failed & rolled back) -> retry reservation once.
    4. If caller exits without calling complete() (e.g. exception), delete the 'processing' row
       so the client can fix & retry without getting stuck.
    """

    def __init__(
        self,
        db: Database,
        request: Request,
        route_key: str,
        body_dict: dict[str, Any],
        *,
        scope: str = "",
        wait_timeout_sec: float = 2.0,
        poll_interval_sec: float = 0.02,
    ) -> None:
        self.db = db
        self.route_key = route_key
        self.scope = scope
        self.wait_timeout_sec = max(0.05, float(wait_timeout_sec))
        self.poll_interval_sec = max(0.005, float(poll_interval_sec))

        raw_key = (request.headers.get("Idempotency-Key") or "").strip()
        if raw_key and scope:
            # Namespace key by tenant/scope when multi-tenant auth is active.
            scoped = f"{scope}:{raw_key}"
            self.idem_key: str | None = scoped[:128]
        else:
            self.idem_key = raw_key[:128] if raw_key else None

        self.req_hash = payload_hash(route_key, body_dict, scope=scope) if self.idem_key else ""
        self.cached_response: JSONResponse | None = None
        self._acquired = False
        self._completed = False

    async def __aenter__(self) -> "IdempotencyGuard":
        if not self.idem_key:
            return self

        for _attempt in range(2):
            acquired = await self._try_reserve()
            if acquired:
                self._acquired = True
                return self

            # Conflict: inspect existing record and wait briefly if in-flight.
            deadline = time.monotonic() + self.wait_timeout_sec
            reacquire = False
            while True:
                async with self.db.session() as session:
                    existing = await session.get(IdempotencyRecord, self.idem_key)

                if existing is None:
                    reacquire = True
                    break

                if existing.route != self.route_key or existing.request_hash != self.req_hash:
                    raise HTTPException(
                        status_code=409,
                        detail="Idempotency-Key reused with different route or payload",
                    )

                if existing.state == "completed":
                    self.cached_response = JSONResponse(
                        status_code=int(existing.status_code),
                        content=existing.response_json,
                    )
                    return self

                if time.monotonic() >= deadline:
                    raise HTTPException(
                        status_code=409,
                        detail="Request with this Idempotency-Key is currently in progress",
                        headers={"Retry-After": "1"},
                    )
                await asyncio.sleep(self.poll_interval_sec)

            if not reacquire:
                break

        raise HTTPException(
            status_code=409,
            detail="Request with this Idempotency-Key is currently in progress",
            headers={"Retry-After": "1"},
        )

    async def _try_reserve(self) -> bool:
        assert self.idem_key is not None
        async with self.db.session() as session:
            session.add(
                IdempotencyRecord(
                    idempotency_key=self.idem_key,
                    route=self.route_key,
                    request_hash=self.req_hash,
                    state="processing",
                    status_code=0,
                    response_json={},
                    created_at=utcnow(),
                )
            )
            try:
                await session.commit()
                return True
            except IntegrityError:
                await session.rollback()
                return False

    async def complete(self, status_code: int, response_dict: dict[str, Any]) -> None:
        if not self.idem_key or not self._acquired:
            return
        async with self.db.session() as session:
            await session.execute(
                update(IdempotencyRecord)
                .where(IdempotencyRecord.idempotency_key == self.idem_key)
                .values(
                    state="completed",
                    status_code=int(status_code),
                    response_json=response_dict,
                )
            )
            await session.commit()
        self._completed = True

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if self.idem_key and self._acquired and not self._completed:
            async with self.db.session() as session:
                await session.execute(
                    delete(IdempotencyRecord).where(
                        IdempotencyRecord.idempotency_key == self.idem_key,
                        IdempotencyRecord.state == "processing",
                    )
                )
                await session.commit()
