"""Bounded cleanup of ACP-owned processes, private POSIX process groups, and pipe readers."""
from __future__ import annotations

import errno
import os
import signal
import subprocess
import threading
from dataclasses import dataclass


class ProcessCleanupError(RuntimeError):
    """Raised when an ACP subprocess group fails to terminate cleanly."""


@dataclass
class OwnedProcessGroup:
    leader_pid: int
    active: bool = True


def _owned_group(proc: subprocess.Popen, ownership: OwnedProcessGroup | None) -> int | None:
    if os.name == "nt" or ownership is None or not ownership.active:
        return None
    pgid = ownership.leader_pid
    if pgid != proc.pid or pgid <= 1 or pgid == os.getpgrp():
        raise ProcessCleanupError("ACP process group ownership is invalid")
    return pgid


def _signal_group(pgid: int, sig: int) -> None:
    try:
        os.killpg(pgid, sig)
    except ProcessLookupError:
        pass


def _finish_group(ownership: OwnedProcessGroup | None, pgid: int | None) -> None:
    if pgid is not None and ownership is not None:
        _signal_group(pgid, signal.SIGKILL)
        ownership.active = False


def kill_process_tree(
    proc: subprocess.Popen, process_group: OwnedProcessGroup | None = None
) -> None:
    pgid = _owned_group(proc, process_group)
    if proc.poll() is not None:
        _finish_group(process_group, pgid)
        return
    try:
        if pgid is not None:
            _signal_group(pgid, signal.SIGTERM)
        else:
            proc.terminate()
    except OSError:
        try:
            proc.kill()
        except OSError:
            pass
    try:
        proc.wait(timeout=2)
    except subprocess.TimeoutExpired:
        try:
            if pgid is not None:
                _signal_group(pgid, signal.SIGKILL)
            else:
                proc.kill()
        except OSError:
            pass
        try:
            proc.wait(timeout=3)
        except (OSError, subprocess.SubprocessError) as exc:
            raise ProcessCleanupError(f"ACP process cleanup failed: {exc}") from exc
    _finish_group(process_group, pgid)


def close_process(
    proc: subprocess.Popen,
    readers: list[threading.Thread],
    process_group: OwnedProcessGroup | None = None,
) -> None:
    errors: list[Exception] = []
    try:
        if proc.stdin:
            proc.stdin.close()
    except BrokenPipeError:
        pass
    except OSError as exc:
        if os.name != "nt" or exc.errno != errno.EINVAL:
            errors.append(exc)
    try:
        kill_process_tree(proc, process_group)
    except (OSError, ProcessCleanupError) as exc:
        errors.append(exc)
    for reader in readers:
        if reader is not threading.current_thread():
            reader.join(timeout=1.5)
    for stream in (proc.stdout, proc.stderr):
        try:
            if stream:
                stream.close()
        except OSError as exc:
            errors.append(exc)
    if errors:
        raise ProcessCleanupError(f"ACP cleanup failed: {errors[0]}") from errors[0]
