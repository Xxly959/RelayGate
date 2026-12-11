"""Workspace path confinement and SHA-256 snapshot/diff utilities."""
from __future__ import annotations

import difflib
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


def _read_utf8_text(path: Path, max_bytes: int = 65536) -> str | None:
    try:
        if not path.is_file() or path.is_symlink():
            return None
        raw = path.read_bytes()
        if b"\x00" in raw[:4096]:
            return None
        if len(raw) > max_bytes:
            raw = raw[:max_bytes]
        return raw.decode("utf-8", errors="replace")
    except OSError:
        return None


def snapshot_text_contents(
    root: str,
    *,
    max_file_bytes: int = 65536,
    max_total_bytes: int = 512 * 1024,
) -> dict[str, str]:
    """Capture pre-execution UTF-8 text snapshots for unified diff generation."""
    base = Path(os.path.realpath(os.path.abspath(root)))
    if not base.is_dir():
        return {}
    out: dict[str, str] = {}
    used = 0
    for cur, dirs, files in os.walk(base):
        dirs[:] = sorted(d for d in dirs if d not in _EXCLUDE_DIRS)
        cur_path = Path(cur)
        for fname in sorted(files):
            fpath = cur_path / fname
            if fpath.is_symlink():
                continue
            try:
                size = fpath.stat().st_size
            except OSError:
                continue
            if size > max_file_bytes or used + size > max_total_bytes:
                continue
            text = _read_utf8_text(fpath, max_bytes=max_file_bytes)
            if text is not None:
                rel = fpath.relative_to(base).as_posix()
                out[rel] = text
                used += size
    return out


def build_unified_diffs(
    before_texts: dict[str, str],
    after_root: str,
    changes: list[dict[str, Any]],
    *,
    max_file_bytes: int = 65536,
) -> dict[str, str]:
    """Build compact unified diffs for added/modified/deleted text files."""
    base = Path(os.path.realpath(os.path.abspath(after_root)))
    diffs: dict[str, str] = {}
    for ch in changes:
        rel = str(ch.get("path") or "").strip()
        status = str(ch.get("status") or "modified")
        if not rel:
            continue
        old_text = before_texts.get(rel, "")
        if status == "deleted":
            new_text = ""
        else:
            try:
                resolved = Path(safe_workspace_path(str(base), rel))
            except WorkspaceEscapeError:
                continue
            loaded = _read_utf8_text(resolved, max_bytes=max_file_bytes)
            if loaded is None:
                continue
            new_text = loaded
        old_lines = old_text.splitlines(keepends=True)
        new_lines = new_text.splitlines(keepends=True)
        from_label = "/dev/null" if status == "added" else f"a/{rel}"
        to_label = "/dev/null" if status == "deleted" else f"b/{rel}"
        diff_str = "".join(
            difflib.unified_diff(old_lines, new_lines, fromfile=from_label, tofile=to_label, n=3)
        )
        if diff_str:
            diffs[rel] = diff_str
    return diffs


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
