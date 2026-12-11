"""Deterministic verify node executor sharing ExecutionBackend and checking artifact hashes."""
from __future__ import annotations

from typing import Any, Awaitable, Callable

from .adapters.base import ExecutionContext
from .backend import ExecutionBackend
from .workspace import snapshot_declared_artifacts


async def run_verify_node(
    ctx: ExecutionContext,
    backend: ExecutionBackend,
    emit: Callable[[str, dict[str, Any]], Awaitable[None]],
) -> tuple[str, dict[str, Any], str]:
    """Execute verify commands on shared backend and verify artifact SHA-256 integrity."""
    commands = [c.strip() for c in ctx.commands if str(c).strip()]
    if not commands:
        return "succeeded", {"summary": "No verify commands configured", "verify_results": []}, ""

    results: list[dict[str, Any]] = []
    all_ok = True
    errors: list[str] = []

    for cmd in commands:
        before_hashes = snapshot_declared_artifacts(ctx.workdir, ctx.declared_artifacts)
        res = await backend.run_command(
            cmd,
            workdir=ctx.workdir,
            timeout_sec=ctx.timeout_sec,
            max_output_bytes=ctx.max_output_bytes,
        )
        after_hashes = snapshot_declared_artifacts(ctx.workdir, ctx.declared_artifacts)
        polluted = sorted(
            path
            for path in set(before_hashes) | set(after_hashes)
            if before_hashes.get(path) != after_hashes.get(path)
        )
        intact = len(polluted) == 0

        item = {
            "command": cmd,
            "exit_code": res.exit_code,
            "stdout_tail": res.stdout,
            "stderr_tail": res.stderr,
            "timed_out": res.timed_out,
            "artifact_hashes_intact": intact,
            "polluted_artifacts": polluted,
        }
        results.append(item)
        await emit("node.verify_result", {"node_key": ctx.node_key, **item})

        if res.timed_out:
            all_ok = False
            errors.append(f"Command timed out after {ctx.timeout_sec}s: {cmd}")
        elif not intact:
            all_ok = False
            errors.append(f"ARTIFACT_POLLUTED: verify command modified artifacts {polluted}")
        elif res.exit_code != 0:
            all_ok = False
            errors.append(f"Verify command exited {res.exit_code}: {cmd}")

    output = {
        "summary": (
            f"All {len(results)} verify command(s) passed"
            if all_ok
            else "; ".join(errors)
        ),
        "verify_results": results,
    }
    return ("succeeded" if all_ok else "failed"), output, ("" if all_ok else "; ".join(errors))
