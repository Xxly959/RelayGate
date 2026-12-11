"""Unified HarnessAdapter contract (start, send_turn, stream_events, abort, handoff)."""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Literal


class ReadonlyViolationError(RuntimeError):
    """Raised when a readonly node attempts a file write, delete, or mutating command."""


@dataclass
class AdapterEvent:
    event_type: str
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass
class ExecutionContext:
    dispatch_id: str
    run_id: str
    node_id: str
    node_key: str
    node_type: Literal["agent", "verify", "review"]
    harness: str
    mode: Literal["standard", "readonly"]
    workspace_dir: str
    workdir: str
    session_dir: str
    prompt: str
    handoff: dict[str, Any]
    commands: list[str] = field(default_factory=list)
    timeout_sec: int = 120
    max_output_bytes: int = 32768
    declared_artifacts: list[str] = field(default_factory=list)
    mock_scenario: str = ""
    rework_round: int = 0
    proxy_base_url: str = ""
    proxy_token: str = ""
    proxy_model: str = ""
    sandbox_mode: str = "local"
    docker_image: str = "python:3.12-slim"


class HarnessAdapter(ABC):
    """Unified contract implemented by Stub, Mock, Pi, and DeepSeek ACP adapters."""

    @abstractmethod
    async def start(self, ctx: ExecutionContext) -> None:
        """Prepare isolated runtime directory, environment, and process state."""

    @abstractmethod
    async def send_turn(self, ctx: ExecutionContext, prompt: str) -> None:
        """Start execution of the turn with the rendered prompt."""

    @abstractmethod
    def stream_events(self, ctx: ExecutionContext) -> AsyncIterator[AdapterEvent]:
        """Yield normalized AdapterEvents until completion or abort."""

    @abstractmethod
    async def abort(self) -> None:
        """Deterministically stop execution and reap any child process groups."""

    @abstractmethod
    async def handoff(self, ctx: ExecutionContext) -> dict[str, Any]:
        """Return structured node output payload used to build downstream HandoffContext."""
