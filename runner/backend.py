"""ExecutionBackend (controlled local workspace or Docker --network none) for verify commands."""
from __future__ import annotations

import asyncio
import contextlib
import os
import signal
from abc import ABC, abstractmethod
from dataclasses import dataclass

from .env_policy import sanitized_env


@dataclass
class CommandResult:
    command: str
    exit_code: int
    stdout: str
    stderr: str
    timed_out: bool = False
    truncated: bool = False


class ExecutionBackend(ABC):
    """Command execution backend for verify (Docker --network none --user 65532:65532 or local)."""

    @abstractmethod
    async def run_command(
        self,
        command: str,
        *,
        workdir: str,
        timeout_sec: int = 120,
        max_output_bytes: int = 32768,
        extra_env: dict[str, str] | None = None,
    ) -> CommandResult: ...


def _truncate_text(raw: bytes, limit: int) -> tuple[str, bool]:
    if len(raw) <= limit:
        return raw.decode("utf-8", errors="replace"), False
    return raw[:limit].decode("utf-8", errors="replace") + "\n...[truncated]", True


async def _run_subprocess_bounded(
    argv: list[str],
    *,
    cwd: str,
    env: dict[str, str],
    command_label: str,
    timeout_sec: int,
    max_output_bytes: int,
) -> CommandResult:
    kwargs = {"start_new_session": True} if os.name != "nt" else {}
    proc = await asyncio.create_subprocess_exec(
        *argv,
        cwd=cwd,
        env=env,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        **kwargs,
    )
    timed_out = False
    try:
        stdout_b, stderr_b = await asyncio.wait_for(proc.communicate(), timeout=timeout_sec)
    except asyncio.TimeoutError:
        timed_out = True
        if os.name != "nt":
            with contextlib.suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)
        else:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
        stdout_b, stderr_b = await proc.communicate()

    out_text, out_trunc = _truncate_text(stdout_b or b"", max_output_bytes)
    err_text, err_trunc = _truncate_text(stderr_b or b"", max_output_bytes)
    return CommandResult(
        command=command_label,
        exit_code=int(proc.returncode if proc.returncode is not None else -1),
        stdout=out_text,
        stderr=err_text,
        timed_out=timed_out,
        truncated=out_trunc or err_trunc,
    )


class LocalExecutionBackend(ExecutionBackend):
    """Controlled local workspace directory backend (zero external dependency default)."""

    async def run_command(
        self,
        command: str,
        *,
        workdir: str,
        timeout_sec: int = 120,
        max_output_bytes: int = 32768,
        extra_env: dict[str, str] | None = None,
    ) -> CommandResult:
        env = sanitized_env(extra_env)
        argv = ["/bin/sh", "-lc", command] if os.name != "nt" else ["cmd", "/c", command]
        return await _run_subprocess_bounded(
            argv,
            cwd=os.path.realpath(os.path.abspath(workdir)),
            env=env,
            command_label=command,
            timeout_sec=timeout_sec,
            max_output_bytes=max_output_bytes,
        )


class DockerSandboxBackend(ExecutionBackend):
    """Hardened Docker sandbox (--network none, non-root UID, workspace mount only)."""

    def __init__(self, image: str = "python:3.12-slim") -> None:
        self.image = image

    async def run_command(
        self,
        command: str,
        *,
        workdir: str,
        timeout_sec: int = 120,
        max_output_bytes: int = 32768,
        extra_env: dict[str, str] | None = None,
    ) -> CommandResult:
        abs_ws = os.path.realpath(os.path.abspath(workdir))
        argv = [
            "docker",
            "run",
            "--rm",
            "--network",
            "none",
            "--user",
            "65532:65532",
            "-v",
            f"{abs_ws}:/workspace",
            "-w",
            "/workspace",
        ]
        safe_extra = sanitized_env(extra_env, base_env={})
        for k, v in safe_extra.items():
            argv.extend(["-e", f"{k}={v}"])
        argv.extend([self.image, "/bin/sh", "-lc", command])

        return await _run_subprocess_bounded(
            argv,
            cwd=abs_ws,
            env=sanitized_env(),
            command_label=command,
            timeout_sec=timeout_sec,
            max_output_bytes=max_output_bytes,
        )


def build_execution_backend(sandbox_mode: str, docker_image: str = "python:3.12-slim") -> ExecutionBackend:
    if str(sandbox_mode).lower() == "docker":
        return DockerSandboxBackend(image=docker_image)
    return LocalExecutionBackend()
