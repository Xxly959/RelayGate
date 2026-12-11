"""Node execution orchestrator enforcing physical review isolation, readonly SHA-256 checks, and HandoffContext."""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Any, Awaitable, Callable

from .adapters.base import ExecutionContext, HarnessAdapter
from .adapters.dsh_adapter import DeepSeekAcpAdapter
from .adapters.mock_adapter import MockHarnessAdapter
from .adapters.pi_adapter import PiAdapter
from .adapters.stub import StubAdapter
from .backend import build_execution_backend
from .config import RunnerSettings
from .logging_utils import configure_logging
from .verify import run_verify_node
from .workspace import (
    build_unified_diffs,
    diff_snapshots,
    snapshot_text_contents,
    snapshot_workspace,
)


def build_agent_prompt(base_prompt: str, handoff: dict[str, Any]) -> str:
    """Render an agent prompt with objective, acceptance criteria, and structured HandoffContext."""
    parts = [
        f"Objective: {handoff.get('objective', '')}",
        f"Acceptance Criteria: {json.dumps(handoff.get('acceptance_criteria') or [], ensure_ascii=False)}",
    ]
    if base_prompt:
        parts.append(f"Node Instructions: {base_prompt}")
    if handoff.get("review_findings"):
        parts.append(
            "Rework Required - Fix ALL findings below (rework_round="
            f"{handoff.get('rework_round', 0)}):\n"
            + json.dumps(handoff["review_findings"], ensure_ascii=False, indent=2)
        )
    if handoff.get("verify_results"):
        parts.append(
            "Previous Verify Results:\n"
            + json.dumps(handoff["verify_results"], ensure_ascii=False, indent=2)
        )
    return "\n\n".join(parts)


def build_isolated_review_prompt(base_prompt: str, handoff: dict[str, Any]) -> str:
    """Render physically isolated review prompt strictly from HandoffContext (NO upstream transcript)."""
    sanitized_handoff = {
        "run_id": handoff.get("run_id", ""),
        "from_node_id": handoff.get("from_node_id", ""),
        "from_harness": handoff.get("from_harness", ""),
        "workspace_dir": handoff.get("workspace_dir", ""),
        "objective": handoff.get("objective", ""),
        "acceptance_criteria": list(handoff.get("acceptance_criteria") or []),
        "changed_files": list(handoff.get("changed_files") or []),
        "summary": str(handoff.get("summary") or ""),
        "verify_results": list(handoff.get("verify_results") or []),
        "review_findings": list(handoff.get("review_findings") or []),
        "rework_round": int(handoff.get("rework_round") or 0),
    }
    return (
        "You are an independent READONLY reviewer running in an isolated session.\n"
        "Inspect the workspace artifacts and verify results, and respond ONLY with valid JSON matching:\n"
        '{"verdict": "pass" | "block", "summary": "...", "findings": [{"severity": "critical|major|minor|info", "file": "...", "line": 1, "message": "...", "evidence_ref": {"kind": "file|command|artifact|hash", "ref": "...", "line": 1, "excerpt": "..."}}]}\n\n'
        f"Instructions: {base_prompt}\n\n"
        "HandoffContext:\n"
        + json.dumps(sanitized_handoff, ensure_ascii=False, indent=2)
    )


def default_adapter_factory(harness: str) -> HarnessAdapter:
    if harness == "mock":
        return MockHarnessAdapter()
    if harness == "pi":
        return PiAdapter()
    if harness == "dsh":
        return DeepSeekAcpAdapter()
    if harness == "stub":
        return StubAdapter()
    raise ValueError(f"Unsupported harness: {harness}")


async def execute_dispatch_node(
    msg: dict[str, Any],
    emit: Callable[[str, dict[str, Any]], Awaitable[None]],
    abort_ev: asyncio.Event,
    *,
    settings: RunnerSettings | None = None,
    adapter_factory: Callable[[str], HarnessAdapter] | None = None,
) -> tuple[str, dict[str, Any], str]:
    """Execute one agent, verify, or physically isolated review dispatch."""
    cfg = settings or RunnerSettings()
    factory = adapter_factory or default_adapter_factory

    dispatch_id = str(msg["dispatch_id"])
    node_type = str(msg.get("node_type") or "agent")
    harness = str(msg.get("harness") or "mock")
    ws_dir = os.path.abspath(str(msg["workspace_dir"]))
    subdir = str(msg.get("workdir_subdir") or ".")
    workdir = ws_dir if subdir == "." else os.path.abspath(os.path.join(ws_dir, subdir))
    os.makedirs(workdir, exist_ok=True)

    # Physical isolation: every review node gets a brand-new isolated session directory
    session_dir = str(
        Path(cfg.resolved_data_dir) / "sessions" / f"{node_type}-{dispatch_id}"
    )
    os.makedirs(session_dir, exist_ok=True)

    handoff = dict(msg.get("handoff") or {})
    base_prompt = str(msg.get("prompt") or "")
    rendered_prompt = (
        build_isolated_review_prompt(base_prompt, handoff)
        if node_type == "review"
        else build_agent_prompt(base_prompt, handoff)
    )
    proxy = dict(msg.get("proxy") or {})

    ctx = ExecutionContext(
        dispatch_id=dispatch_id,
        run_id=str(msg["run_id"]),
        node_id=str(msg["node_id"]),
        node_key=str(msg.get("node_key") or ""),
        node_type=node_type,  # type: ignore[arg-type]
        harness=harness,
        mode="readonly" if node_type == "review" else "standard",
        workspace_dir=ws_dir,
        workdir=workdir,
        session_dir=session_dir,
        prompt=rendered_prompt,
        handoff=handoff,
        commands=list(msg.get("commands") or []),
        timeout_sec=int(msg.get("timeout_sec") or 120),
        max_output_bytes=int(msg.get("max_output_bytes") or 32768),
        declared_artifacts=list(msg.get("declared_artifacts") or []),
        mock_scenario=str(msg.get("mock_scenario") or ""),
        rework_round=int(msg.get("rework_round") or 0),
        proxy_base_url=str(proxy.get("base_url") or ""),
        proxy_token=str(proxy.get("token") or ""),
        proxy_model=str(proxy.get("model") or ""),
        sandbox_mode=cfg.runner_sandbox_mode,
        docker_image=cfg.runner_docker_image,
    )

    if node_type == "verify":
        backend = build_execution_backend(ctx.sandbox_mode, ctx.docker_image)
        return await run_verify_node(ctx, backend, emit)

    if str(ctx.sandbox_mode).lower() == "docker" and harness in {"pi", "dsh"}:
        configure_logging("runner", level=cfg.runner_log_level).info(
            "Docker sandbox (--network none) scopes verify commands; CLI adapter runs in isolated process group with env whitelist",
            run_id=ctx.run_id,
            node_id=ctx.node_id,
            dispatch_id=dispatch_id,
            runner_id=cfg.runner_id,
            extra={"harness": harness, "node_type": node_type},
        )

    before_snap = snapshot_workspace(ctx.workdir)
    before_texts = snapshot_text_contents(ctx.workdir) if node_type == "agent" else {}
    adapter = factory(harness)

    async def _watch_abort() -> None:
        await abort_ev.wait()
        await adapter.abort()

    abort_watcher = asyncio.create_task(_watch_abort())
    try:
        await adapter.start(ctx)
        await adapter.send_turn(ctx, rendered_prompt)
        async for ev in adapter.stream_events(ctx):
            if abort_ev.is_set():
                await adapter.abort()
                return "failed", {}, "Aborted"
            await emit(ev.event_type, ev.payload)
    except Exception as exc:
        await adapter.abort()
        await emit("node.error", {"error": str(exc)})
        return "failed", {}, str(exc)
    finally:
        abort_watcher.cancel()
        try:
            await abort_watcher
        except asyncio.CancelledError:
            pass

    if abort_ev.is_set():
        await adapter.abort()
        return "failed", {}, "Aborted"

    after_snap = snapshot_workspace(ctx.workdir)
    changes = diff_snapshots(before_snap, after_snap)

    if node_type == "review" and changes:
        await emit(
            "node.tool_blocked",
            {"reason": "READONLY_VIOLATION", "changed_files": changes},
        )
        return (
            "failed",
            {"changed_files": changes},
            f"READONLY_VIOLATION: review node mutated workspace files {[c['path'] for c in changes]}",
        )

    output = await adapter.handoff(ctx)
    if node_type == "agent":
        output["changed_files"] = changes
        output["file_diffs"] = build_unified_diffs(before_texts, ctx.workdir, changes)
    return "succeeded", output, ""
