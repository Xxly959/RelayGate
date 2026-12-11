"""Two-stage reliable event repository and SSE stream with 5s DB reconciliation."""
from __future__ import annotations

import asyncio
import json
from typing import Any, AsyncIterator

from fastapi import Request
from sqlalchemy import select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from .db import Database, utcnow
from .event_bus import EventBus
from .metrics import MetricsRegistry
from .models import Dispatch, RunEvent


class EventRepository:
    """Dialect-aware idempotent event ingestion and ordered SSE query repository."""

    def __init__(self, db: Database) -> None:
        self.db = db

    async def ingest_runner_events(
        self,
        session: AsyncSession,
        *,
        dispatch_id: str,
        run_id: str,
        node_id: str,
        fencing_token: int,
        events: list[dict[str, Any]],
        is_stale: bool = False,
    ) -> tuple[list[RunEvent], int]:
        """Insert (dispatch_id, seq) frames idempotently and return (newly_inserted_live, ack_seq)."""
        if not events:
            dispatch = await session.get(Dispatch, dispatch_id)
            return [], int(dispatch.ack_seq if dispatch else 0)

        seqs = sorted({int(item["seq"]) for item in events})
        existing_seqs = set(
            (
                await session.scalars(
                    select(RunEvent.seq).where(
                        RunEvent.dispatch_id == dispatch_id,
                        RunEvent.seq.in_(seqs),
                    )
                )
            ).all()
        )

        now = utcnow()
        rows_to_insert: list[dict[str, Any]] = []
        seen_batch: set[int] = set()
        for item in events:
            seq = int(item["seq"])
            if seq in seen_batch:
                continue
            seen_batch.add(seq)
            rows_to_insert.append(
                {
                    "run_id": run_id,
                    "node_id": node_id,
                    "dispatch_id": dispatch_id,
                    "fencing_token": fencing_token,
                    "seq": seq,
                    "event_type": str(item.get("event_type") or "node.output")[:64],
                    "payload_json": dict(item.get("payload") or {}),
                    "is_stale": bool(is_stale),
                    "created_at": now,
                }
            )

        if self.db.dialect == "mysql":
            stmt = mysql_insert(RunEvent).values(rows_to_insert)
            stmt = stmt.on_duplicate_key_update(seq=stmt.inserted.seq)
            await session.execute(stmt)
        else:
            stmt = sqlite_insert(RunEvent).values(rows_to_insert)
            stmt = stmt.on_conflict_do_nothing(index_elements=["dispatch_id", "seq"])
            await session.execute(stmt)

        newly_inserted_seqs = [s for s in seen_batch if s not in existing_seqs]
        newly_inserted_events: list[RunEvent] = []
        if newly_inserted_seqs and not is_stale:
            newly_inserted_events = list(
                (
                    await session.scalars(
                        select(RunEvent)
                        .where(
                            RunEvent.dispatch_id == dispatch_id,
                            RunEvent.seq.in_(newly_inserted_seqs),
                            RunEvent.is_stale.is_(False),
                        )
                        .order_by(RunEvent.event_id.asc())
                    )
                ).all()
            )

        # Incrementally compute highest contiguous seq starting from dispatch.ack_seq
        # using the covering UNIQUE(dispatch_id, seq) index (O(batch + gap) instead of O(N)).
        dispatch = await session.get(Dispatch, dispatch_id)
        base_ack = int(dispatch.ack_seq) if dispatch is not None else 0
        tail_seqs = list(
            (
                await session.scalars(
                    select(RunEvent.seq)
                    .where(
                        RunEvent.dispatch_id == dispatch_id,
                        RunEvent.seq > base_ack,
                    )
                    .order_by(RunEvent.seq.asc())
                )
            ).all()
        )
        contiguous_ack = base_ack
        for raw_seq in tail_seqs:
            s = int(raw_seq)
            if s == contiguous_ack + 1:
                contiguous_ack = s
            elif s > contiguous_ack + 1:
                break

        max_batch_seq = max(seen_batch) if seen_batch else 0
        max_seen_seq = max(max_batch_seq, int(tail_seqs[-1]) if tail_seqs else 0)
        if dispatch is not None:
            dispatch.ack_seq = max(int(dispatch.ack_seq), contiguous_ack)
            dispatch.max_seq = max(int(dispatch.max_seq), max_seen_seq)

        await session.commit()
        return newly_inserted_events, contiguous_ack

    async def emit_hub_event(
        self,
        session: AsyncSession,
        *,
        run_id: str,
        event_type: str,
        payload: dict[str, Any],
        node_id: str = "",
        dispatch_id: str | None = None,
        fencing_token: int = 0,
    ) -> RunEvent:
        """Persist a Hub-originated run event using synthetic unique dispatch_id."""
        import uuid

        synthetic_dispatch = dispatch_id or f"hub_{uuid.uuid4().hex[:14]}"
        # If dispatch_id was provided, pick next unused seq for that hub stream
        seq = 1
        if dispatch_id is not None:
            existing = list(
                (
                    await session.scalars(
                        select(RunEvent.seq)
                        .where(RunEvent.dispatch_id == synthetic_dispatch)
                        .order_by(RunEvent.seq.desc())
                        .limit(1)
                    )
                ).all()
            )
            if existing:
                seq = int(existing[0]) + 1

        row = RunEvent(
            run_id=run_id,
            node_id=node_id,
            dispatch_id=synthetic_dispatch,
            fencing_token=fencing_token,
            seq=seq,
            event_type=event_type[:64],
            payload_json=dict(payload),
            is_stale=False,
            created_at=utcnow(),
        )
        session.add(row)
        await session.commit()
        await session.refresh(row)
        return row

    async def fetch_events_after(
        self,
        session: AsyncSession,
        run_id: str,
        last_event_id: int,
        limit: int = 500,
    ) -> list[RunEvent]:
        """Fetch ordered non-stale events strictly after last_event_id."""
        return list(
            (
                await session.scalars(
                    select(RunEvent)
                    .where(
                        RunEvent.run_id == run_id,
                        RunEvent.is_stale.is_(False),
                        RunEvent.event_id > int(last_event_id),
                    )
                    .order_by(RunEvent.event_id.asc())
                    .limit(limit)
                )
            ).all()
        )


def format_sse_frame(ev: RunEvent) -> str:
    """Format one RunEvent as an SSE frame using event_id as the SSE id cursor."""
    data = {
        "event_id": int(ev.event_id),
        "run_id": ev.run_id,
        "node_id": ev.node_id,
        "dispatch_id": ev.dispatch_id,
        "seq": int(ev.seq),
        "event_type": ev.event_type,
        "payload": ev.payload_json,
        "created_at": ev.created_at.isoformat() + "Z",
    }
    return (
        f"id: {int(ev.event_id)}\n"
        f"event: {ev.event_type}\n"
        f"data: {json.dumps(data, ensure_ascii=False, separators=(',', ':'))}\n\n"
    )


async def stream_run_events_sse(
    *,
    db: Database,
    repo: EventRepository,
    event_bus: EventBus,
    metrics: MetricsRegistry,
    run_id: str,
    last_event_id: int,
    reconcile_interval_sec: float,
    request: Request | None = None,
) -> AsyncIterator[str]:
    """Subscribe first, backfill history, then merge Pub/Sub + periodic DB reconciliation."""
    last_sent = max(0, int(last_event_id))
    interval = max(0.05, float(reconcile_interval_sec))

    async with event_bus.subscribe_run(run_id) as queue:
        # Initial backfill after subscription is active so no live event is missed in between.
        while True:
            async with db.session() as session:
                batch = await repo.fetch_events_after(session, run_id, last_sent, limit=500)
            if not batch:
                break
            for ev in batch:
                if int(ev.event_id) > last_sent:
                    last_sent = int(ev.event_id)
                    yield format_sse_frame(ev)

        while True:
            if request is not None and await request.is_disconnected():
                break

            woke_by_pubsub = False
            try:
                await asyncio.wait_for(queue.get(), timeout=interval)
                woke_by_pubsub = True
                # Drain burst notifications so we do one clean DB read
                while not queue.empty():
                    try:
                        queue.get_nowait()
                    except asyncio.QueueEmpty:
                        break
            except asyncio.TimeoutError:
                woke_by_pubsub = False

            while True:
                async with db.session() as session:
                    rows = await repo.fetch_events_after(session, run_id, last_sent, limit=500)
                if not rows:
                    break
                for ev in rows:
                    if int(ev.event_id) > last_sent:
                        last_sent = int(ev.event_id)
                        if not woke_by_pubsub:
                            metrics.inc("relaygate_sse_reconcile_recovered_events_total")
                        yield format_sse_frame(ev)
            if not woke_by_pubsub:
                yield ": keepalive\n\n"
