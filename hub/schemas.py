"""Pydantic v2 contracts for RelayGate workflows, HandoffContext, ReviewVerdict, and APIs."""
from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field

NodeType = Literal["agent", "verify", "review", "approval"]
HarnessKind = Literal["mock", "pi", "dsh", "stub"]
RunState = Literal["pending", "running", "waiting_human", "succeeded", "failed", "blocked", "cancelled"]
NodeState = Literal[
    "pending",
    "queued",
    "running",
    "unknown",
    "waiting_human",
    "succeeded",
    "failed",
    "rework",
    "blocked",
    "cancelled",
]


class NodeSpec(BaseModel):
    key: str = Field(..., min_length=1, max_length=64)
    type: NodeType
    name: str = Field(..., min_length=1, max_length=128)
    depends_on: list[str] = Field(default_factory=list)
    workdir_subdir: str = Field(default=".", max_length=256)
    harness: HarnessKind | None = None
    prompt: str = ""
    commands: list[str] = Field(default_factory=list)
    timeout_sec: int = Field(default=120, ge=1, le=3600)
    max_output_bytes: int = Field(default=32768, ge=256, le=1048576)
    declared_artifacts: list[str] = Field(default_factory=list)
    rework_target: str | None = None
    max_tokens: int = Field(default=64000, ge=1)
    max_requests: int = Field(default=50, ge=1)
    mock_scenario: str | None = None


class WorkflowTemplateCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=128)
    version: int = Field(default=1, ge=1)
    description: str = ""
    max_rework_rounds: int = Field(default=3)
    nodes: list[NodeSpec]


class WorkflowTemplateResponse(BaseModel):
    id: str
    name: str
    version: int
    description: str
    max_rework_rounds: int
    nodes: list[NodeSpec]
    created_at: datetime


class ChangedFile(BaseModel):
    path: str
    status: Literal["added", "modified", "deleted", "unchanged"] = "modified"
    sha256: str = ""


class VerifyResultItem(BaseModel):
    command: str
    exit_code: int
    stdout_tail: str = ""
    stderr_tail: str = ""
    timed_out: bool = False
    artifact_hashes_intact: bool = True
    polluted_artifacts: list[str] = Field(default_factory=list)


class EvidenceRef(BaseModel):
    kind: Literal["file", "command", "artifact", "hash"]
    ref: str
    line: int | None = None
    fingerprint: str | None = None
    excerpt: str = ""


class ReviewFinding(BaseModel):
    severity: Literal["critical", "major", "minor", "info"] = "major"
    file: str = ""
    line: int | None = None
    message: str
    evidence_ref: EvidenceRef | None = None


class ReviewVerdict(BaseModel):
    verdict: Literal["pass", "block"]
    summary: str
    findings: list[ReviewFinding] = Field(default_factory=list)


class HandoffContext(BaseModel):
    """Explicit structured handoff contract between workflow nodes and harnesses."""

    run_id: str
    from_node_id: str
    from_harness: str
    workspace_dir: str
    objective: str
    acceptance_criteria: list[str] = Field(default_factory=list)
    changed_files: list[ChangedFile] = Field(default_factory=list)
    summary: str = ""
    verify_results: list[VerifyResultItem] = Field(default_factory=list)
    review_findings: list[ReviewFinding] = Field(default_factory=list)
    rework_round: int = 0


class RunCreateRequest(BaseModel):
    template_name: str = "standard-delivery"
    template_version: int = 1
    objective: str = Field(..., min_length=1)
    acceptance_criteria: list[str] = Field(default_factory=list)
    draft_harness: HarnessKind = "mock"
    review_harness: HarnessKind = "mock"
    harness_overrides: dict[str, HarnessKind] = Field(default_factory=dict)
    node_scenario_overrides: dict[str, str] = Field(default_factory=dict)
    budget_overrides: dict[str, dict[str, int]] = Field(default_factory=dict)


class ApprovalActionRequest(BaseModel):
    reason: str = ""


class RedispatchRequest(BaseModel):
    reason: str = "manual_redispatch"


class CancelOrFailRequest(BaseModel):
    reason: str = "operator_action"


class ActiveDispatchReport(BaseModel):
    dispatch_id: str
    fencing_token: int
    state: Literal["running", "succeeded", "failed"]
    max_seq: int = 0
    output: dict[str, Any] = Field(default_factory=dict)
    error: str = ""


class ClaimDecision(BaseModel):
    dispatch_id: str
    action: Literal["claim", "abort"]
    ack_seq: int = 0
    result_acked: bool = False
    result_outcome: str = ""
    reason: str = ""


class NodeRunResponse(BaseModel):
    id: str
    run_id: str
    node_key: str
    node_type: str
    name: str
    workdir_subdir: str
    harness: str
    state: str
    attempt: int
    fencing_token: int
    active_dispatch_id: str | None
    lease_owner: str | None
    lease_expires_at: datetime | None
    handoff_in_json: dict[str, Any] | None
    output_json: dict[str, Any] | None
    review_verdict_json: dict[str, Any] | None
    verify_results_json: list[dict[str, Any]] | None
    error: str
    started_at: datetime | None
    completed_at: datetime | None
    updated_at: datetime


class WorkflowRunResponse(BaseModel):
    id: str
    tenant_id: str = "default"
    template_id: str
    template_name: str
    template_version: int
    objective: str
    acceptance_criteria: list[str]
    workspace_dir: str
    state: str
    rework_round: int
    max_rework_rounds: int
    harness_overrides: dict[str, Any]
    error: str
    created_at: datetime
    updated_at: datetime
    completed_at: datetime | None
    nodes: list[NodeRunResponse] = Field(default_factory=list)


class LoginRequest(BaseModel):
    username: str = Field(..., min_length=1, max_length=64)
    password: str = Field(..., min_length=1, max_length=128)


class TenantCreateRequest(BaseModel):
    tenant_id: str = Field(..., min_length=1, max_length=64)
    name: str = Field(..., min_length=1, max_length=128)
    max_tokens: int = Field(default=500000, ge=1)
    max_requests: int = Field(default=500, ge=1)
    enabled: bool = True


class UserCreateRequest(BaseModel):
    username: str = Field(..., min_length=1, max_length=64)
    password: str = Field(..., min_length=4, max_length=128)
    role: Literal["viewer", "operator", "admin"] = "operator"
    tenant_id: str = Field(default="default", min_length=1, max_length=64)
