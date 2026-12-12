"""Two-stage reliable event repository and SSE stream with per-run serialized run_seq cursors."""
from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from typing import Any, AsyncIterator, Callable

from fastapi import Request
from sqlalchemy import case, func, select, update
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from .db import Database, utcnow
from .event_bus import EventBus
from .metrics import MetricsRegistry
from .models import Dispatch, RunEvent, RunEventCursor

CURSOR_PREFIX = "rseq:"
LEGACY_CURSOR_PREFIX = "eid:"


def make_result_event_dispatch_id(dispatch_id: str, fencing_token: int) -> str:
    """Build a deterministic <=64-char synthetic dispatch_id for Hub completion events.

    Disjoint from Runner dispatch_ids so completion events never occupy Runner (dispatch_id, seq)
    or advance Dispatch.ack_seq/max_seq, while reusing uq_run_events_dispatch_seq for DB-level
    at-most-once idempotency per (dispatch_id, fencing_token).
    """
    candidate = f"hubres:{dispatch_id}:{int(fencing_token)}"
    if len(candidate) <= 64:
        return candidate
    digest = hashlib.sha256(f"{dispatch_id}:{int(fencing_token)}".encode("utf-8")).hexdigest()[:32]
    return f"hubres:{digest}"


def format_sse_cursor(run_seq: int) -> str:
    """Format canonical versioned SSE cursor for a per-run sequence number."""
    return f"{CURSOR_PREFIX}{max(0, int(run_seq))}"


def parse_sse_cursor(raw: str | int | None) -> tuple[str, int]:
    """Parse SSE cursor into (kind, value) where kind is 'rseq', 'eid', or 'auto'."""
    if raw is None:
        return ("rseq", 0)
    if isinstance(raw, int):
        return ("auto", max(0, raw))
    text_val = str(raw).strip()
    if not text_val:
        return ("rseq", 0)
    if text_val.startswith(CURSOR_PREFIX):
        suffix = text_val[len(CURSOR_PREFIX) :].strip()
        return ("rseq", int(suffix)) if suffix.isdigit() else ("rseq", 0)
    if text_val.startswith(LEGACY_CURSOR_PREFIX):
        suffix = text_val[len(LEGACY_CURSOR_PREFIX) :].strip()
        return ("eid", int(suffix)) if suffix.isdigit() else ("eid", 0)
    if text_val.isdigit():
        return ("auto", int(text_val))
    return ("rseq", 0)


async def resolve_sse_cursor(
    session: AsyncSession,
    run_id: str,
    *,
    raw_header: str | None = None,
    last_run_seq: int = 0,
    last_event_id: int = 0,
) -> int:
    """Resolve Last-Event-ID / query cursor into a per-run run_seq, migrating legacy event_id cursors."""

    async def _translate_legacy_event_id(legacy_eid: int) -> int:
        if legacy_eid <= 0:
            return 0
        mapped = await session.scalar(
            select(func.coalesce(func.max(RunEvent.run_seq), 0)).where(
                RunEvent.run_id == run_id,
                RunEvent.is_stale.is_(False),
                RunEvent.run_seq.is_not(None),
                RunEvent.event_id <= int(legacy_eid),
            )
        )
        return int(mapped or 0)

    async def _resolve_auto(val: int) -> int:
        if val <= 0:
            return 0
        min_eid = await session.scalar(
            select(func.min(RunEvent.event_id)).where(
                RunEvent.run_id == run_id,
                RunEvent.is_stale.is_(False),
                RunEvent.run_seq.is_not(None),
            )
        )
        if min_eid is not None and val >= int(min_eid):
            return await _translate_legacy_event_id(val)
        return val

    if raw_header is not None and str(raw_header).strip():
        kind, val = parse_sse_cursor(raw_header)
        if val <= 0:
            return 0
        if kind == "rseq":
            return val
        if kind == "eid":
            return await _translate_legacy_event_id(val)
        return await _resolve_auto(val)

    if int(last_run_seq) > 0:
        return int(last_run_seq)
    if int(last_event_id) > 0:
        return await _resolve_auto(int(last_event_id))
    return 0


class EventRepository:
    """Dialect-aware idempotent event ingestion with per-run serialized run_seq allocation."""

    def __init__(
        self,
        db: Database | None = None,
        *,
        before_commit_hook: Callable[[list[RunEvent]], Any] | None = None,
    ) -> None:
        self.db = db
        self.before_commit_hook = before_commit_hook

    async def _lock_dispatch_for_update(
        self, session: AsyncSession, dispatch_id: str
    ) -> Dispatch | None:
        """Level 3 lock: acquire exclusive lock on Dispatch row with current read."""
        if session.get_bind().dialect.name == "mysql":
            return await session.scalar(
                select(Dispatch)
                .where(Dispatch.id == dispatch_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        await session.execute(
            update(Dispatch)
            .where(Dispatch.id == dispatch_id)
            .values(ack_seq=Dispatch.ack_seq)
        )
        return await session.scalar(
            select(Dispatch)
            .where(Dispatch.id == dispatch_id)
            .execution_options(populate_existing=True)
        )

    async def _lock_run_cursor(self, session: AsyncSession, run_id: str) -> int:
        """Level 4 lock: lock this run's counter row in the active DB transaction and return current last_seq."""
        if session.get_bind().dialect.name == "mysql":
            # Upsert first with no-op self-assignment acquires PK X-lock directly without gap-lock races
            # on missing cursor rows or S->X lock-upgrade deadlocks on existing rows.
            stmt = mysql_insert(RunEventCursor).values(run_id=run_id, last_seq=0)
            stmt = stmt.on_duplicate_key_update(last_seq=RunEventCursor.last_seq)
            await session.execute(stmt)
            cur = await session.scalar(
                select(RunEventCursor.last_seq)
                .where(RunEventCursor.run_id == run_id)
                .with_for_update()
            )
            return int(cur or 0)

        stmt = sqlite_insert(RunEventCursor).values(run_id=run_id, last_seq=0)
        stmt = stmt.on_conflict_do_nothing(index_elements=["run_id"])
        await session.execute(stmt)
        # Touch row to acquire SQLite RESERVED write lock before reading last_seq
        await session.execute(
            update(RunEventCursor)
            .where(RunEventCursor.run_id == run_id)
            .values(last_seq=RunEventCursor.last_seq)
        )
        cur = await session.scalar(
            select(RunEventCursor.last_seq).where(RunEventCursor.run_id == run_id)
        )
        return int(cur or 0)

    async def _append_events_locked(
        self,
        session: AsyncSession,
        *,
        run_id: str,
        node_id: str,
        dispatch_id: str,
        fencing_token: int,
        events: list[dict[str, Any]],
        is_stale: bool = False,
        auto_next_seq: bool = False,
    ) -> tuple[list[RunEvent], set[int]]:
        """Unified Hub/Runner event write path: deduplicate, lock cursor, insert idempotently, assign run_seq."""
        # Serialize both audit and live writes for this run. They share the
        # dispatch/seq and SSE indexes even though audit frames consume no run_seq.
        cursor_seq = await self._lock_run_cursor(session, run_id)
        now = utcnow()
        if is_stale:
            first_by_seq: dict[int, dict[str, Any]] = {}
            for item in events:
                seq = int(item["seq"])
                if seq not in first_by_seq:
                    first_by_seq[seq] = item
            seen_batch = set(first_by_seq.keys())
            deduped = [
                {
                    "run_id": run_id,
                    "run_seq": None,
                    "node_id": node_id,
                    "dispatch_id": dispatch_id,
                    "fencing_token": fencing_token,
                    "seq": seq,
                    "event_type": str(first_by_seq[seq].get("event_type") or "node.output")[:64],
                    "payload_json": dict(first_by_seq[seq].get("payload") or {}),
                    "is_stale": True,
                    "created_at": now,
                }
                for seq in sorted(seen_batch)
            ]
            if deduped:
                if session.get_bind().dialect.name == "mysql":
                    stmt = mysql_insert(RunEvent).values(deduped)
                    stmt = stmt.on_duplicate_key_update(seq=RunEvent.seq)
                    await session.execute(stmt)
                else:
                    stmt = sqlite_insert(RunEvent).values(deduped)
                    stmt = stmt.on_conflict_do_nothing(index_elements=["dispatch_id", "seq"])
                    await session.execute(stmt)
            return [], seen_batch

        normalized: list[tuple[int, dict[str, Any]]] = []
        seen_batch: set[int] = set()
        if auto_next_seq:
            max_stmt = (
                select(RunEvent.seq)
                .where(RunEvent.dispatch_id == dispatch_id)
                .order_by(RunEvent.seq.desc())
                .limit(1)
            )
            if session.get_bind().dialect.name == "mysql":
                max_stmt = max_stmt.with_for_update(read=True)
            max_existing = await session.scalar(max_stmt)
            next_dispatch_seq = int(max_existing or 0)
            for item in events:
                next_dispatch_seq += 1
                seen_batch.add(next_dispatch_seq)
                normalized.append((next_dispatch_seq, item))
        else:
            # Deduplicate within batch keeping the FIRST occurrence per seq, then process in seq ASC order.
            first_by_seq = {}
            for item in events:
                seq = int(item["seq"])
                if seq not in first_by_seq:
                    first_by_seq[seq] = item
            seen_batch = set(first_by_seq.keys())
            normalized = [(seq, first_by_seq[seq]) for seq in sorted(seen_batch)]

        if not normalized:
            return [], seen_batch

        # A negative run_seq identifies new rows under the cursor lock. A validated
        # live replay can replace a quarantined frame, never a previously live row.
        candidate_rows: list[dict[str, Any]] = []
        for idx, (seq, item) in enumerate(normalized):
            candidate_rows.append(
                {
                    "run_id": run_id,
                    "run_seq": -(idx + 1),
                    "node_id": node_id,
                    "dispatch_id": dispatch_id,
                    "fencing_token": fencing_token,
                    "seq": seq,
                    "event_type": str(item.get("event_type") or "node.output")[:64],
                    "payload_json": dict(item.get("payload") or {}),
                    "is_stale": False,
                    "created_at": now,
                }
            )

        replay_fields = ("run_seq", "fencing_token", "event_type", "payload_json", "created_at")
        if session.get_bind().dialect.name == "mysql":
            stmt = mysql_insert(RunEvent).values(candidate_rows)
            # MySQL evaluates assignments left-to-right. Clear is_stale last.
            updates = [
                (key, case((RunEvent.is_stale.is_(True), stmt.inserted[key]), else_=getattr(RunEvent, key)))
                for key in replay_fields
            ]
            stmt = stmt.on_duplicate_key_update([*updates, ("is_stale", False)])
        else:
            stmt = sqlite_insert(RunEvent).values(candidate_rows)
            stmt = stmt.on_conflict_do_update(
                index_elements=["dispatch_id", "seq"],
                set_={**{k: stmt.excluded[k] for k in replay_fields}, "is_stale": False},
                where=RunEvent.is_stale.is_(True),
            )
        await session.execute(stmt)

        # Read back ONLY rows genuinely inserted by THIS transaction (identified by run_seq < 0).
        newly_inserted_events = list(
            (
                await session.scalars(
                    select(RunEvent)
                    .where(
                        RunEvent.run_id == run_id,
                        RunEvent.dispatch_id == dispatch_id,
                        RunEvent.run_seq < 0,
                    )
                    .order_by(RunEvent.seq.asc())
                    .execution_options(populate_existing=True)
                )
            ).all()
        )

        if newly_inserted_events:
            for ev in newly_inserted_events:
                cursor_seq += 1
                ev.run_seq = cursor_seq
            await session.flush()
            await session.execute(
                update(RunEventCursor)
                .where(RunEventCursor.run_id == run_id)
                .values(last_seq=cursor_seq)
            )
            await session.flush()

        return newly_inserted_events, seen_batch

    async def append_hub_event_in_tx(
        self,
        session: AsyncSession,
        *,
        run_id: str,
        event_type: str,
        payload: dict[str, Any],
        node_id: str = "",
        dispatch_id: str | None = None,
        fencing_token: int = 0,
        seq: int = 1,
        auto_next_seq: bool = False,
    ) -> RunEvent | None:
        """Append a Hub-originated event inside caller's active transaction without committing."""
        synthetic_dispatch = dispatch_id or f"hub_{uuid.uuid4().hex[:14]}"
        inserted, _ = await self._append_events_locked(
            session,
            run_id=run_id,
            node_id=node_id,
            dispatch_id=synthetic_dispatch,
            fencing_token=fencing_token,
            events=[{"seq": int(seq), "event_type": event_type, "payload": payload}],
            is_stale=False,
            auto_next_seq=auto_next_seq,
        )
        return inserted[0] if inserted else None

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
        locked_dispatch: Dispatch | None = None,
    ) -> tuple[list[RunEvent], int]:
        """Insert (dispatch_id, seq) frames idempotently and return (newly_inserted_live, ack_seq).

        Lock order: Dispatch (Level 3) -> RunEventCursor (Level 4, live only) -> RunEvent (Level 5).
        """
        if not events:
            if locked_dispatch is not None:
                return [], int(locked_dispatch.ack_seq)
            stmt = (
                select(Dispatch.ack_seq)
                .where(Dispatch.id == dispatch_id)
            )
            if session.get_bind().dialect.name == "mysql":
                stmt = stmt.with_for_update(read=True)
            ack_val = await session.scalar(stmt)
            return [], int(ack_val or 0)

        try:
            # Level 3: Lock Dispatch BEFORE Level 4 RunEventCursor to prevent lock-order inversion
            # with the result path (WorkflowRun -> NodeRun -> Dispatch -> RunEventCursor).
            dispatch = (
                locked_dispatch
                if locked_dispatch is not None
                else await self._lock_dispatch_for_update(session, dispatch_id)
            )

            newly_inserted_events, seen_batch = await self._append_events_locked(
                session,
                run_id=run_id,
                node_id=node_id,
                dispatch_id=dispatch_id,
                fencing_token=fencing_token,
                events=events,
                is_stale=is_stale,
            )

            # Incrementally compute highest contiguous seq starting from current-read dispatch.ack_seq
            # using the UNIQUE(dispatch_id, seq) index (O(batch + gap)).
            base_ack = int(dispatch.ack_seq) if dispatch is not None else 0
            prev_max_seq = int(dispatch.max_seq) if dispatch is not None else 0
            max_batch_seq = max(seen_batch) if seen_batch and not is_stale else 0
            upper_bound = max(prev_max_seq, max_batch_seq)

            if is_stale or (dispatch is not None and upper_bound <= base_ack):
                contiguous_ack = base_ack
                max_seen_seq = prev_max_seq
            else:
                tail_stmt = select(RunEvent.seq).where(
                    RunEvent.dispatch_id == dispatch_id,
                    RunEvent.seq > base_ack,
                    RunEvent.is_stale.is_(False),
                )
                if dispatch is not None and upper_bound > base_ack:
                    tail_stmt = tail_stmt.where(RunEvent.seq <= upper_bound)
                tail_stmt = tail_stmt.order_by(RunEvent.seq.asc())
                if session.get_bind().dialect.name == "mysql":
                    # Current read under REPEATABLE-READ so events committed by other sessions are visible.
                    tail_stmt = tail_stmt.with_hint(
                        RunEvent, "FORCE INDEX (uq_run_events_dispatch_seq)", dialect_name="mysql"
                    ).with_for_update(read=True)
                tail_seqs = list((await session.scalars(tail_stmt)).all())

                contiguous_ack = base_ack
                for raw_seq in tail_seqs:
                    s = int(raw_seq)
                    if s == contiguous_ack + 1:
                        contiguous_ack = s
                    elif s > contiguous_ack + 1:
                        break
                max_seen_seq = max(upper_bound, int(tail_seqs[-1]) if tail_seqs else 0)

            if dispatch is not None:
                dispatch.ack_seq = max(base_ack, contiguous_ack)
                dispatch.max_seq = max(prev_max_seq, max_seen_seq)
                await session.flush()

            if self.before_commit_hook is not None:
                res = self.before_commit_hook(newly_inserted_events)
                if asyncio.iscoroutine(res):
                    await res

            await session.commit()
            return newly_inserted_events, contiguous_ack
        except Exception:
            await session.rollback()
            raise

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
        """Persist a Hub-originated run event through the unified per-run locked write path."""
        try:
            ev = await self.append_hub_event_in_tx(
                session,
                run_id=run_id,
                event_type=event_type,
                payload=payload,
                node_id=node_id,
                dispatch_id=dispatch_id,
                fencing_token=fencing_token,
                seq=1,
                auto_next_seq=(dispatch_id is not None),
            )
            assert ev is not None
            if self.before_commit_hook is not None:
                res = self.before_commit_hook([ev])
                if asyncio.iscoroutine(res):
                    await res
            await session.commit()
            return ev
        except Exception:
            await session.rollback()
            raise

    async def fetch_events_after(
        self,
        session: AsyncSession,
        run_id: str,
        last_run_seq: int,
        limit: int = 500,
    ) -> list[RunEvent]:
        """Fetch ordered non-stale events strictly after per-run last_run_seq."""
        return list(
            (
                await session.scalars(
                    select(RunEvent)
                    .where(
                        RunEvent.run_id == run_id,
                        RunEvent.is_stale.is_(False),
                        RunEvent.run_seq.is_not(None),
                        RunEvent.run_seq > int(last_run_seq),
                    )
                    .order_by(RunEvent.run_seq.asc())
                    .limit(limit)
                )
            ).all()
        )


def format_sse_frame(ev: RunEvent) -> str:
    """Format one RunEvent as an SSE frame using per-run run_seq as the versioned SSE id cursor."""
    run_seq = int(ev.run_seq if ev.run_seq is not None else ev.event_id)
    cursor = format_sse_cursor(run_seq)
    data = {
        "event_id": int(ev.event_id),
        "run_seq": run_seq,
        "cursor": cursor,
        "run_id": ev.run_id,
        "node_id": ev.node_id,
        "dispatch_id": ev.dispatch_id,
        "seq": int(ev.seq),
        "event_type": ev.event_type,
        "payload": ev.payload_json,
        "created_at": ev.created_at.isoformat() + "Z",
    }
    return (
        f"id: {cursor}\n"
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
    last_event_id: int = 0,
    last_run_seq: int | None = None,
    reconcile_interval_sec: float = 5.0,
    request: Request | None = None,
) -> AsyncIterator[str]:
    """Subscribe first, backfill history, then merge Pub/Sub + periodic DB reconciliation."""
    initial = last_run_seq if last_run_seq is not None else last_event_id
    last_sent = max(0, int(initial))
    interval = max(0.05, float(reconcile_interval_sec))

    async with event_bus.subscribe_run(run_id) as queue:
        # Initial backfill after subscription is active so no live event is missed in between.
        while True:
            async with db.session() as session:
                batch = await repo.fetch_events_after(session, run_id, last_sent, limit=500)
            if not batch:
                break
            for ev in batch:
                ev_seq = int(ev.run_seq if ev.run_seq is not None else ev.event_id)
                if ev_seq > last_sent:
                    last_sent = ev_seq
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
                    ev_seq = int(ev.run_seq if ev.run_seq is not None else ev.event_id)
                    if ev_seq > last_sent:
                        last_sent = ev_seq
                        if not woke_by_pubsub:
                            metrics.inc("relaygate_sse_reconcile_recovered_events_total")
                        yield format_sse_frame(ev)
            if not woke_by_pubsub:
                yield ": keepalive\n\n"
