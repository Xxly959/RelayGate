"""Workspace path confinement and SHA-256 snapshot/diff utilities."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
from typing import Any

_EXCLUDE_DIRS = {".git", ".relaygate", "__pycache__", ".pytest_cache", "node_modules"}


class WorkspaceEscapeError(ValueError):
    """Raised when a path escapes the confined workspace root."""


def safe_workspace_path(root: str, target: str) -> str:
    """Resolve target relative or inside root and reject symlink/parent escapes."""
    base = os.path.realpath(os.path.abspath(root))
    raw = str(target or "").strip()
    if not raw:
        raise WorkspaceEscapeError("Empty path")
    candidate = raw if os.path.isabs(raw) else os.path.join(base, raw)
    resolved = os.path.realpath(os.path.abspath(candidate))
    try:
        inside = os.path.commonpath((base, resolved)) == base
    except ValueError:
        inside = False
    if not inside:
        raise WorkspaceEscapeError(f"Path '{target}' escapes workspace '{root}'")
    return resolved


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def snapshot_workspace(root: str) -> dict[str, str]:
    """Compute relative-path -> sha256 map for all files in workspace."""
    base = Path(os.path.realpath(os.path.abspath(root)))
    if not base.is_dir():
        return {}
    out: dict[str, str] = {}
    for cur, dirs, files in os.walk(base):
        dirs[:] = sorted(d for d in dirs if d not in _EXCLUDE_DIRS)
        cur_path = Path(cur)
        for fname in sorted(files):
            fpath = cur_path / fname
            if fpath.is_symlink():
                continue
            rel = fpath.relative_to(base).as_posix()
            out[rel] = sha256_file(fpath)
    return out


def diff_snapshots(before: dict[str, str], after: dict[str, str]) -> list[dict[str, Any]]:
    """Compute structured ChangedFile entries between two workspace snapshots."""
    changes: list[dict[str, Any]] = []
    for path in sorted(set(before) | set(after)):
        b_hash = before.get(path)
        a_hash = after.get(path)
        if b_hash is None and a_hash is not None:
            changes.append({"path": path, "status": "added", "sha256": a_hash})
        elif a_hash is None and b_hash is not None:
            changes.append({"path": path, "status": "deleted", "sha256": ""})
        elif b_hash != a_hash and a_hash is not None:
            changes.append({"path": path, "status": "modified", "sha256": a_hash})
    return changes


def snapshot_declared_artifacts(workdir: str, declared: list[str]) -> dict[str, str]:
    """Hash declared artifacts (or whole workdir if none declared) before/after verify."""
    if not declared:
        return snapshot_workspace(workdir)
    out: dict[str, str] = {}
    for rel in declared:
        resolved = Path(safe_workspace_path(workdir, rel))
        norm_rel = str(rel).replace("\\", "/").lstrip("/")
        if resolved.is_file():
            out[norm_rel] = sha256_file(resolved)
        else:
            out[norm_rel] = "__MISSING__"
    return out
