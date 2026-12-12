"""Async SQLAlchemy dual-driver database manager (SQLite WAL / MySQL 8.4)."""
from __future__ import annotations

import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import AsyncIterator

from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase


def utcnow() -> datetime:
    """Return naive UTC datetime so SQLite and MySQL timestamps compare uniformly."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


class Base(DeclarativeBase):
    """Shared declarative base for all RelayGate ORM tables."""


class Database:
    """Manages async engine lifecycle, PRAGMA/pool configuration, and schema initialization."""

    def __init__(self, database_url: str) -> None:
        self.database_url = database_url
        self.dialect = "mysql" if database_url.startswith("mysql") else "sqlite"

        if self.dialect == "sqlite":
            self._ensure_sqlite_dir(database_url)
            self.engine: AsyncEngine = create_async_engine(
                database_url,
                future=True,
                pool_pre_ping=False,
                connect_args={"timeout": 30},
            )
            event.listen(self.engine.sync_engine, "connect", self._on_sqlite_connect)
        else:
            self.engine = create_async_engine(
                database_url,
                future=True,
                pool_pre_ping=True,
                pool_size=20,
                max_overflow=20,
                pool_recycle=1800,
                pool_timeout=30,
            )

        self.session_factory = async_sessionmaker(
            bind=self.engine,
            class_=AsyncSession,
            expire_on_commit=False,
            autoflush=False,
        )

    @staticmethod
    def _ensure_sqlite_dir(database_url: str) -> None:
        # Handle sqlite+aiosqlite:///./path/to/file.db
        if ":///" in database_url and ":memory:" not in database_url:
            raw_path = database_url.split(":///", 1)[1].split("?", 1)[0]
            if raw_path and raw_path != ":memory:":
                parent = os.path.dirname(os.path.abspath(raw_path))
                if parent:
                    os.makedirs(parent, exist_ok=True)

    @staticmethod
    def _on_sqlite_connect(dbapi_connection, _connection_record) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA synchronous=NORMAL")
        cursor.execute("PRAGMA busy_timeout=5000")
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    @staticmethod
    def _ensure_additive_columns(sync_conn) -> None:
        from sqlalchemy import inspect as sa_inspect

        inspector = sa_inspect(sync_conn)
        tables = set(inspector.get_table_names())
        migrations: list[tuple[str, str, str]] = [
            ("idempotency_keys", "state", "VARCHAR(16) NOT NULL DEFAULT 'completed'"),
            ("workflow_runs", "tenant_id", "VARCHAR(64) NOT NULL DEFAULT 'default'"),
            ("proxy_tokens", "tenant_id", "VARCHAR(64) NOT NULL DEFAULT 'default'"),
            ("dispatches", "result_received_at", "DATETIME NULL"),
            ("dispatches", "peer_abort_due_at", "DATETIME NULL"),
            ("dispatches", "result_status", "VARCHAR(32) NOT NULL DEFAULT ''"),
            ("dispatches", "result_outcome", "VARCHAR(32) NOT NULL DEFAULT ''"),
            ("run_events", "run_seq", "BIGINT NULL"),
        ]
        for table_name, col_name, col_ddl in migrations:
            if table_name not in tables:
                continue
            existing_cols = {c["name"] for c in inspector.get_columns(table_name)}
            if col_name not in existing_cols:
                sync_conn.execute(text(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_ddl}"))

        if "dispatches" in tables:
            indexes = {idx["name"] for idx in inspector.get_indexes("dispatches")}
            if "ix_dispatches_peer_abort_due" not in indexes:
                sync_conn.execute(text(
                    "CREATE INDEX ix_dispatches_peer_abort_due ON dispatches (peer_abort_due_at, id)"
                ))

        if "run_events" in tables and "run_event_cursors" in tables:
            Database._migrate_run_event_sequences(sync_conn, inspector)

    @staticmethod
    def _migrate_run_event_sequences(sync_conn, inspector) -> None:
        """Backfill per-run run_seq for existing non-stale events and align SSE indexes."""
        missing = sync_conn.execute(
            text(
                "SELECT event_id, run_id FROM run_events "
                "WHERE is_stale = 0 AND run_seq IS NULL "
                "ORDER BY run_id ASC, event_id ASC"
            )
        ).fetchall()
        if missing:
            existing_max_rows = sync_conn.execute(
                text(
                    "SELECT run_id, COALESCE(MAX(run_seq), 0) "
                    "FROM run_events WHERE run_seq IS NOT NULL GROUP BY run_id"
                )
            ).fetchall()
            counters: dict[str, int] = {str(r[0]): int(r[1] or 0) for r in existing_max_rows}
            for event_id, run_id in missing:
                rid = str(run_id)
                nxt = counters.get(rid, 0) + 1
                counters[rid] = nxt
                sync_conn.execute(
                    text("UPDATE run_events SET run_seq = :rseq WHERE event_id = :eid"),
                    {"rseq": nxt, "eid": int(event_id)},
                )

        # Ensure run_event_cursors matches MAX(run_seq) for every run present in run_events
        max_rows = sync_conn.execute(
            text(
                "SELECT run_id, COALESCE(MAX(run_seq), 0) "
                "FROM run_events WHERE run_seq IS NOT NULL GROUP BY run_id"
            )
        ).fetchall()
        dialect_name = sync_conn.dialect.name
        for run_id, max_seq in max_rows:
            if dialect_name == "mysql":
                sync_conn.execute(
                    text(
                        "INSERT INTO run_event_cursors (run_id, last_seq) VALUES (:rid, :seq) "
                        "ON DUPLICATE KEY UPDATE last_seq = GREATEST(last_seq, VALUES(last_seq))"
                    ),
                    {"rid": str(run_id), "seq": int(max_seq or 0)},
                )
            else:
                sync_conn.execute(
                    text(
                        "INSERT INTO run_event_cursors (run_id, last_seq) VALUES (:rid, :seq) "
                        "ON CONFLICT(run_id) DO UPDATE SET last_seq = MAX(last_seq, excluded.last_seq)"
                    ),
                    {"rid": str(run_id), "seq": int(max_seq or 0)},
                )

        # Align ix_run_events_sse and uq_run_events_run_seq on upgraded tables
        existing_indexes = {idx["name"]: idx for idx in inspector.get_indexes("run_events")}
        existing_uqs = {uq["name"]: uq for uq in inspector.get_unique_constraints("run_events")}
        sse_idx = existing_indexes.get("ix_run_events_sse")
        desired_sse_cols = ["run_id", "is_stale", "run_seq"]
        if sse_idx is None or list(sse_idx.get("column_names") or []) != desired_sse_cols:
            if sse_idx is not None:
                if dialect_name == "mysql":
                    sync_conn.execute(text("DROP INDEX ix_run_events_sse ON run_events"))
                else:
                    sync_conn.execute(text("DROP INDEX ix_run_events_sse"))
            sync_conn.execute(
                text("CREATE INDEX ix_run_events_sse ON run_events (run_id, is_stale, run_seq)")
            )
        if "uq_run_events_run_seq" not in existing_indexes and "uq_run_events_run_seq" not in existing_uqs:
            sync_conn.execute(
                text("CREATE UNIQUE INDEX uq_run_events_run_seq ON run_events (run_id, run_seq)")
            )

    async def init_schema(self) -> None:
        from . import models  # noqa: F401

        async with self.engine.begin() as conn:
            if self.dialect == "mysql":
                await conn.execute(text("SELECT GET_LOCK('relaygate_init_schema', 30)"))
                try:
                    await conn.run_sync(Base.metadata.create_all)
                    await conn.run_sync(self._ensure_additive_columns)
                finally:
                    await conn.execute(text("SELECT RELEASE_LOCK('relaygate_init_schema')"))
            else:
                await conn.run_sync(Base.metadata.create_all)
                await conn.run_sync(self._ensure_additive_columns)

    @asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        async with self.session_factory() as sess:
            yield sess

    async def check_health(self) -> bool:
        try:
            async with self.engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
            return True
        except Exception:
            return False

    async def close(self) -> None:
        await self.engine.dispose()
