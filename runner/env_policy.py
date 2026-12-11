"""Strict environment-variable allowlist for Runner child subprocesses."""
from __future__ import annotations

import os

_SAFE_BASE_VARS = (
    "PATH",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TERM",
    "TMPDIR",
    "TEMP",
    "TMP",
    "TZ",
    "HOME",
    "USER",
    "LOGNAME",
    "SHELL",
    "SYSTEMROOT",
    "COMSPEC",
    "NO_PROXY",
    "no_proxy",
)

_BLOCKED_EXACT = {
    "UPSTREAM_OPENAI_API_KEY",
    "UPSTREAM_OPENAI_BASE_URL",
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "DEEPSEEK_API_KEY",
    "GEMINI_API_KEY",
    "OPENROUTER_API_KEY",
    "DATABASE_URL",
    "REDIS_URL",
}


def sanitized_env(
    extra_env: dict[str, str] | None = None,
    *,
    base_env: dict[str, str] | None = None,
) -> dict[str, str]:
    """Construct a minimal allowlisted environment for Harness/verify subprocesses.

    Real upstream credentials (e.g. UPSTREAM_OPENAI_API_KEY) are strictly stripped
    and never inherited by child processes.
    """
    source = base_env if base_env is not None else os.environ
    env: dict[str, str] = {}
    for key in _SAFE_BASE_VARS:
        if key in source and source[key]:
            env[key] = source[key]

    if extra_env:
        for k, v in extra_env.items():
            upper = str(k).upper()
            if upper in _BLOCKED_EXACT or upper.startswith("UPSTREAM_"):
                continue
            env[str(k)] = str(v)

    # Guarantee blocked vars cannot sneak in via allowlist or overrides
    for blocked in _BLOCKED_EXACT:
        env.pop(blocked, None)
    for k in list(env):
        if k.upper().startswith("UPSTREAM_"):
            env.pop(k, None)
    return env
