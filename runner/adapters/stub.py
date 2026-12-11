"""Minimal deterministic StubAdapter for Phase 2 transport, Spool, and claim drills."""
from __future__ import annotations

import asyncio
from typing import Any, AsyncIterator

from .base import AdapterEvent, ExecutionContext, HarnessAdapter


class StubAdapter(HarnessAdapter):
    """Lightweight deterministic stub emitting paced chunks without LLM calls."""

    def __init__(self, chunk_delay_sec: float = 0.05, total_chunks: int = 4) -> None:
        self.chunk_delay_sec = chunk_delay_sec
        self.total_chunks = total_chunks
        self._aborted = False
        self._ctx: ExecutionContext | None = None

    async def start(self, ctx: ExecutionContext) -> None:
        self._aborted = False
        self._ctx = ctx

    async def send_turn(self, ctx: ExecutionContext, prompt: str) -> None:
        self._ctx = ctx

    async def stream_events(self, ctx: ExecutionContext) -> AsyncIterator[AdapterEvent]:
        chunks = self.total_chunks
        delay = self.chunk_delay_sec
        if ctx.mock_scenario == "slow_stub":
            chunks = 8
            delay = 0.15
        for idx in range(1, chunks + 1):
            if self._aborted:
                return
            await asyncio.sleep(delay)
            if self._aborted:
                return
            yield AdapterEvent(
                event_type="node.text_delta",
                payload={"node_key": ctx.node_key, "delta": f"[stub chunk {idx}/{chunks}] "},
            )

    async def abort(self) -> None:
        self._aborted = True

    async def handoff(self, ctx: ExecutionContext) -> dict[str, Any]:
        if ctx.node_type == "review":
            return {
                "summary": "Stub review passed",
                "review_verdict": {"verdict": "pass", "summary": "Stub review passed", "findings": []},
            }
        return {"summary": f"Stub completed {ctx.node_key}", "changed_files": []}
