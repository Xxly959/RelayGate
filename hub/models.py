"""SQLAlchemy ORM models compatible with both SQLite WAL and MySQL 8.4."""
from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column

from .db import Base, utcnow

# BigInteger maps to BIGINT AUTO_INCREMENT in MySQL; SQLite requires INTEGER for rowid autoincrement.
EventIdType = BigInteger().with_variant(Integer, "sqlite")

_TABLE_ARGS_COMMON = {
    "mysql_engine": "InnoDB",
    "mysql_charset": "utf8mb4",
    "mysql_collate": "utf8mb4_unicode_ci",
}


class WorkflowTemplate(Base):
    __tablename__ = "workflow_templates"
    __table_args__ = (
        UniqueConstraint("name", "version", name="uq_template_name_version"),
        _TABLE_ARGS_COMMON,
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="")
    max_rework_rounds: Mapped[int] = mapped_column(Integer, nullable=False, default=3)
    definition_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)


class WorkflowRun(Base):
    __tablename__ = "workflow_runs"
    __table_args__ = (
        Index("ix_runs_state_created", "state", "created_at"),
        Index("ix_runs_tenant_created", "tenant_id", "created_at"),
        _TABLE_ARGS_COMMON,
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, default="default")
    template_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("workflow_templates.id"), nullable=False
    )
    template_name: Mapped[str] = mapped_column(String(128), nullable=False)
    template_version: Mapped[int] = mapped_column(Integer, nullable=False)
    objective: Mapped[str] = mapped_column(Text, nullable=False)
    acceptance_criteria_json: Mapped[list[str]] = mapped_column(JSON, nullable=False)
    workspace_dir: Mapped[str] = mapped_column(String(512), nullable=False)
    state: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    rework_round: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    max_rework_rounds: Mapped[int] = mapped_column(Integer, nullable=False, default=3)
    harness_overrides_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    error: Mapped[str] = mapped_column(Text, nullable=False, default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class NodeRun(Base):
    __tablename__ = "node_runs"
    __table_args__ = (
        UniqueConstraint("run_id", "node_key", name="uq_node_run_key"),
        Index("ix_node_runs_state_lease", "state", "lease_expires_at"),
        _TABLE_ARGS_COMMON,
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    run_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("workflow_runs.id", ondelete="CASCADE"), nullable=False
    )
    node_key: Mapped[str] = mapped_column(String(64), nullable=False)
    node_type: Mapped[str] = mapped_column(String(32), nullable=False)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    workdir_subdir: Mapped[str] = mapped_column(String(256), nullable=False, default=".")
    harness: Mapped[str] = mapped_column(String(32), nullable=False, default="mock")
    state: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    attempt: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    fencing_token: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    active_dispatch_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    lease_owner: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    handoff_in_json: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    output_json: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    review_verdict_json: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    verify_results_json: Mapped[list[dict[str, Any]] | None] = mapped_column(JSON, nullable=True)
    error: Mapped[str] = mapped_column(Text, nullable=False, default="")
    started_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)


class Dispatch(Base):
    __tablename__ = "dispatches"
    __table_args__ = (
        Index("ix_dispatches_node_fencing", "node_run_id", "fencing_token"),
        Index("ix_dispatches_runner_state", "runner_id", "state"),
        Index("ix_dispatches_peer_abort_due", "peer_abort_due_at", "id"),
        _TABLE_ARGS_COMMON,
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    run_id: Mapped[str] = mapped_column(String(64), nullable=False)
    node_run_id: Mapped[str] = mapped_column(String(64), nullable=False)
    runner_id: Mapped[str] = mapped_column(String(128), nullable=False)
    harness: Mapped[str] = mapped_column(String(32), nullable=False)
    fencing_token: Mapped[int] = mapped_column(BigInteger, nullable=False)
    state: Mapped[str] = mapped_column(String(32), nullable=False, default="running")
    ack_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    max_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    abort_requested_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    peer_abort_due_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    result_received_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    result_status: Mapped[str] = mapped_column(String(32), nullable=False, default="")
    result_outcome: Mapped[str] = mapped_column(String(32), nullable=False, default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class RunEventCursor(Base):
    __tablename__ = "run_event_cursors"
    __table_args__ = (_TABLE_ARGS_COMMON,)

    run_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    last_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)


class RunEvent(Base):
    __tablename__ = "run_events"
    __table_args__ = (
        UniqueConstraint("dispatch_id", "seq", name="uq_run_events_dispatch_seq"),
        UniqueConstraint("run_id", "run_seq", name="uq_run_events_run_seq"),
        Index("ix_run_events_sse", "run_id", "is_stale", "run_seq"),
        _TABLE_ARGS_COMMON,
    )

    event_id: Mapped[int] = mapped_column(EventIdType, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(String(64), nullable=False)
    run_seq: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    node_id: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    dispatch_id: Mapped[str] = mapped_column(String(64), nullable=False)
    fencing_token: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    payload_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    is_stale: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)


class ProxyTokenAudit(Base):
    __tablename__ = "proxy_tokens"
    __table_args__ = (
        Index("ix_proxy_tokens_dispatch", "dispatch_id"),
        Index("ix_proxy_tokens_run", "run_id"),
        _TABLE_ARGS_COMMON,
    )

    token_hash: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, default="default")
    dispatch_id: Mapped[str] = mapped_column(String(64), nullable=False)
    run_id: Mapped[str] = mapped_column(String(64), nullable=False)
    node_id: Mapped[str] = mapped_column(String(64), nullable=False)
    max_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False)
    max_requests: Mapped[int] = mapped_column(Integer, nullable=False)
    used_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    used_requests: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    estimated_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    revoked: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    revoke_reason: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    expires_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class IdempotencyRecord(Base):
    __tablename__ = "idempotency_keys"
    __table_args__ = (_TABLE_ARGS_COMMON,)

    idempotency_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    route: Mapped[str] = mapped_column(String(128), nullable=False)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    state: Mapped[str] = mapped_column(String(16), nullable=False, default="completed")
    status_code: Mapped[int] = mapped_column(Integer, nullable=False)
    response_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)


class RunnerRecord(Base):
    __tablename__ = "runners"
    __table_args__ = (_TABLE_ARGS_COMMON,)

    runner_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    host: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    hub_instance_id: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    harnesses_json: Mapped[list[str]] = mapped_column(JSON, nullable=False)
    sandbox_mode: Mapped[str] = mapped_column(String(32), nullable=False, default="local")
    max_concurrent: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    busy: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    online: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    last_heartbeat_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)


class TenantAccount(Base):
    __tablename__ = "tenants"
    __table_args__ = (_TABLE_ARGS_COMMON,)

    tenant_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    max_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=500000)
    max_requests: Mapped[int] = mapped_column(Integer, nullable=False, default=500)
    used_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    used_requests: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)


class UserAccount(Base):
    __tablename__ = "users"
    __table_args__ = (
        Index("ix_users_tenant", "tenant_id"),
        _TABLE_ARGS_COMMON,
    )

    username: Mapped[str] = mapped_column(String(64), primary_key=True)
    password_hash: Mapped[str] = mapped_column(String(256), nullable=False)
    role: Mapped[str] = mapped_column(String(32), nullable=False, default="operator")
    tenant_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("tenants.tenant_id"), nullable=False, default="default"
    )
    disabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)
