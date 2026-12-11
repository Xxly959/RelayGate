"""Native Pi Coding Agent (@earendil-works/pi-coding-agent) adapter."""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Any, AsyncIterator

from ..acp_process import OwnedProcessGroup, close_process
from ..env_policy import sanitized_env
from .base import AdapterEvent, ExecutionContext, HarnessAdapter

_WRITE_TOOLS = {"write", "edit", "delete", "multi_edit", "apply_patch"}

_PI_READONLY_HOOK_JS = """// RelayGate readonly tool-hook guard for Pi
export default function (pi) {
  const blocked = new Set(["write", "edit", "delete", "bash"]);
  if (typeof pi?.on === "function") {
    pi.on("tool_call", (event) => {
      const name = String(event?.toolName || event?.name || "").toLowerCase();
      if (blocked.has(name)) {
        return { block: true, reason: "RelayGate readonly mode forbids mutating tools: " + name };
      }
    });
  }
}
"""


class PiAdapter(HarnessAdapter):
    """Runs @earendil-works/pi-coding-agent in -p --mode json with env-ref credentials."""

    def __init__(self, pi_bin: str | None = None) -> None:
        self._explicit_bin = pi_bin
        self._proc: subprocess.Popen | None = None
        self._pg: OwnedProcessGroup | None = None
        self._aborted = False
        self._summary_parts: list[str] = []
        self._agent_dir: Path | None = None
        self._prompt: str = ""

    def find_pi_command(self) -> list[str]:
        override = self._explicit_bin or os.environ.get("RELAYGATE_PI_BIN") or shutil.which("pi")
        if not override:
            raise RuntimeError("Pi CLI (@earendil-works/pi-coding-agent) not found in PATH or RELAYGATE_PI_BIN")
        if override.endswith(".js") or override.endswith(".mjs"):
            node = shutil.which("node") or "node"
            return [node, override]
        return [override]

    def prepare_models_json(self, ctx: ExecutionContext) -> Path:
        agent_dir = Path(ctx.session_dir) / "pi-agent"
        sessions_dir = agent_dir / "sessions"
        sessions_dir.mkdir(parents=True, exist_ok=True)

        model_id = ctx.proxy_model or "gpt-4o-mini"
        config = {
            "providers": {
                "relaygate": {
                    "name": "RelayGate Model Proxy",
                    "baseUrl": ctx.proxy_base_url or "http://127.0.0.1:8000/proxy/v1",
                    "api": "openai-completions",
                    # Credential is NEVER written in plaintext; Pi expands $RELAYGATE_PROXY_TOKEN from env.
                    "apiKey": "$RELAYGATE_PROXY_TOKEN",
                    "compat": {"supportsDeveloperRole": False, "supportsReasoningEffort": False},
                    "models": [
                        {
                            "id": model_id,
                            "name": model_id,
                            "input": ["text"],
                            "contextWindow": 128000,
                            "maxTokens": 8192,
                        }
                    ],
                }
            }
        }
        target = agent_dir / "models.json"
        raw = json.dumps(config, ensure_ascii=False, indent=2).encode("utf-8")
        with tempfile.NamedTemporaryFile(
            mode="wb", dir=str(agent_dir), prefix=".models-", suffix=".json", delete=False
        ) as fh:
            tmp = Path(fh.name)
            fh.write(raw)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, target)
        if ctx.mode == "readonly":
            (agent_dir / "readonly-hook.mjs").write_text(_PI_READONLY_HOOK_JS, encoding="utf-8")
        self._agent_dir = agent_dir
        return agent_dir

    def build_argv(self, ctx: ExecutionContext) -> list[str]:
        assert self._agent_dir is not None
        cmd = self.find_pi_command()
        model_id = ctx.proxy_model or "gpt-4o-mini"
        argv = [
            *cmd,
            "-p",
            "--mode",
            "json",
            "--no-extensions",
            "--no-skills",
            "--no-context-files",
            "--provider",
            "relaygate",
            "--model",
            model_id,
            "--exclude-tools",
            "ask_question",
            "--approve",
        ]
        if ctx.mode == "readonly":
            argv.extend(["--tools", "read,grep,find,ls"])
            hook_file = self._agent_dir / "readonly-hook.mjs"
            if hook_file.is_file():
                argv.extend(["--extension", str(hook_file)])
        return argv

    def build_env(self, ctx: ExecutionContext) -> dict[str, str]:
        assert self._agent_dir is not None
        extra = {
            "PI_CODING_AGENT_DIR": str(self._agent_dir),
            "PI_CODING_AGENT_SESSION_DIR": str(self._agent_dir / "sessions"),
            "RELAYGATE_PROXY_TOKEN": ctx.proxy_token or "unauthenticated",
        }
        return sanitized_env(extra)

    async def start(self, ctx: ExecutionContext) -> None:
        self._aborted = False
        self._summary_parts = []
        self.prepare_models_json(ctx)

    async def send_turn(self, ctx: ExecutionContext, prompt: str) -> None:
        self._prompt = prompt
        argv = self.build_argv(ctx)
        env = self.build_env(ctx)
        kwargs: dict[str, Any] = {"start_new_session": True} if os.name != "nt" else {}
        self._proc = subprocess.Popen(
            argv,
            cwd=ctx.workdir,
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            **kwargs,
        )
        if os.name != "nt":
            self._pg = OwnedProcessGroup(self._proc.pid)
        assert self._proc.stdin is not None
        self._proc.stdin.write(prompt)
        self._proc.stdin.close()

    async def stream_events(self, ctx: ExecutionContext) -> AsyncIterator[AdapterEvent]:
        assert self._proc is not None and self._proc.stdout is not None
        loop = asyncio.get_running_loop()

        def _readline() -> str:
            assert self._proc and self._proc.stdout
            return self._proc.stdout.readline()

        while not self._aborted:
            line = await loop.run_in_executor(None, _readline)
            if not line:
                break
            raw = line.strip()
            if not raw:
                continue
            try:
                ev = json.loads(raw)
            except json.JSONDecodeError:
                continue
            kind = str(ev.get("type") or "")
            if kind == "message_update":
                part = ev.get("assistantMessageEvent") or {}
                if part.get("type") == "text_delta":
                    delta = str(part.get("delta") or "")
                    if delta:
                        self._summary_parts.append(delta)
                        yield AdapterEvent("node.text_delta", {"delta": delta})
            elif kind == "text":
                delta = str((ev.get("part") or {}).get("delta") or (ev.get("part") or {}).get("text") or "")
                if delta:
                    self._summary_parts.append(delta)
                    yield AdapterEvent("node.text_delta", {"delta": delta})
            elif kind == "tool_execution_start":
                tool_name = str(ev.get("toolName") or ev.get("tool") or "").lower()
                if ctx.mode == "readonly" and tool_name in _WRITE_TOOLS:
                    yield AdapterEvent(
                        "node.tool_blocked",
                        {"tool": tool_name, "reason": "readonly_pi_tool_guard"},
                    )
                    await self.abort()
                    raise RuntimeError(f"Pi readonly violation attempted tool: {tool_name}")
                yield AdapterEvent(
                    "node.tool_call",
                    {"tool": tool_name, "status": "started", "input": ev.get("args") or {}},
                )
            elif kind == "tool_execution_end":
                yield AdapterEvent(
                    "node.tool_call",
                    {"tool": str(ev.get("toolName") or ""), "status": "completed"},
                )

        rc = await loop.run_in_executor(None, self._proc.wait)
        if rc != 0 and not self._aborted:
            err_tail = ""
            if self._proc.stderr:
                err_tail = self._proc.stderr.read()[:500]
            raise RuntimeError(f"Pi exited with code {rc}: {err_tail}")

    async def abort(self) -> None:
        self._aborted = True
        if self._proc is not None:
            close_process(self._proc, [], self._pg)
            self._proc = None

    async def handoff(self, ctx: ExecutionContext) -> dict[str, Any]:
        full_text = "".join(self._summary_parts).strip()
        if ctx.node_type == "review":
            verdict = _parse_review_verdict_json(full_text)
            return {"summary": verdict.get("summary", full_text[:300]), "review_verdict": verdict}
        return {"summary": full_text[:2000]}


def _parse_review_verdict_json(text: str) -> dict[str, Any]:
    start = text.find("{")
    end = text.rfind("}")
    if start >= 0 and end > start:
        return json.loads(text[start : end + 1])
    raise ValueError("Reviewer did not emit structured JSON ReviewVerdict")
