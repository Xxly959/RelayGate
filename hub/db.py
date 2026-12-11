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
        ]
        for table_name, col_name, col_ddl in migrations:
            if table_name not in tables:
                continue
            existing_cols = {c["name"] for c in inspector.get_columns(table_name)}
            if col_name not in existing_cols:
                sync_conn.execute(text(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_ddl}"))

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
