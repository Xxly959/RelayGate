"""DeepSeek Harness ACP (@openma/deepseek-harness-acp / dsh-acp) adapter."""
from __future__ import annotations

import asyncio
import json
import os
import shutil
from pathlib import Path
from typing import Any, AsyncIterator

from ..acp_bridge import AcpBridgeClient
from ..env_policy import sanitized_env
from .base import AdapterEvent, ExecutionContext, HarnessAdapter
from .pi_adapter import _parse_review_verdict_json


class DeepSeekAcpAdapter(HarnessAdapter):
    """Runs DeepSeek Harness via ACP v1 stdio JSON-RPC with isolated DSH_HOME."""

    def __init__(self, dsh_cmd: list[str] | None = None) -> None:
        self._explicit_cmd = dsh_cmd
        self._bridge: AcpBridgeClient | None = None
        self._aborted = False
        self._prompt = ""
        self._full_text = ""
        self._dsh_home: Path | None = None

    def find_dsh_command(self) -> list[str]:
        if self._explicit_cmd:
            return list(self._explicit_cmd)
        override = os.environ.get("RELAYGATE_DSH_BIN")
        if override:
            return [override]
        found = shutil.which("dsh-acp")
        if found:
            return [found]
        raise RuntimeError("DeepSeek Harness ACP (dsh-acp) not found in PATH or RELAYGATE_DSH_BIN")

    def prepare_env(self, ctx: ExecutionContext) -> dict[str, str]:
        dsh_home = Path(ctx.session_dir) / "dsh-home"
        dsh_home.mkdir(parents=True, exist_ok=True)
        self._dsh_home = dsh_home

        model_id = ctx.proxy_model or "deepseek-chat"
        base_url = (ctx.proxy_base_url or "http://127.0.0.1:8000/proxy/v1").rstrip("/")
        providers = {
            "relaygate": {
                "displayName": "RelayGate Proxy",
                "baseURL": base_url,
                "api": "openai-completions",
                "apiKeyEnv": "RELAYGATE_API_KEY",
                "models": [
                    {
                        "id": model_id,
                        "name": model_id,
                        "input": ["text"],
                        "contextWindow": 64000,
                        "maxTokens": 8192,
                    }
                ],
                "compat": {
                    "supportsStore": False,
                    "supportsDeveloperRole": False,
                    "supportsReasoningEffort": False,
                    "maxTokensField": "max_tokens",
                },
            }
        }
        compaction = {
            "auto": True,
            "thresholdRatio": 0.8,
            "retainRatio": 0.16,
            "headroomTokens": 4096,
            "maxTokens": 4096,
        }
        extra = {
            "DSH_HOME": str(dsh_home),
            "DSH_TELEMETRY_DISABLED": "1",
            "DSH_PROVIDER": "relaygate",
            "DSH_MODEL": model_id,
            "DSH_ACP_MODELS": model_id,
            "RELAYGATE_API_KEY": ctx.proxy_token or "unauthenticated",
            "RELAYGATE_DSH_PROVIDERS": json.dumps(providers, ensure_ascii=False),
            "RELAYGATE_DSH_COMPACTION": json.dumps(compaction),
        }
        return sanitized_env(extra)

    def build_argv(self, ctx: ExecutionContext) -> list[str]:
        cmd = self.find_dsh_command()
        if self._explicit_cmd is None:
            args = list(cmd)
            bundle = Path(__file__).with_name("dsh_bundle")
            if (bundle / "cordis.patch.yml").is_file():
                args.extend(["--bundle", str(bundle)])
            perm_mode = "read-only" if ctx.mode == "readonly" else "workspace-write"
            args.extend(["--permission-mode", perm_mode])
            return args
        return cmd

    async def start(self, ctx: ExecutionContext) -> None:
        self._aborted = False
        self._full_text = ""

    async def send_turn(self, ctx: ExecutionContext, prompt: str) -> None:
        self._prompt = prompt

    async def stream_events(self, ctx: ExecutionContext) -> AsyncIterator[AdapterEvent]:
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue[AdapterEvent | None] = asyncio.Queue()

        def _emit_sync(ev_type: str, payload: dict[str, Any]) -> None:
            loop.call_soon_threadsafe(queue.put_nowait, AdapterEvent(ev_type, payload))

        argv = self.build_argv(ctx)
        env = self.prepare_env(ctx)
        bridge = AcpBridgeClient(
            argv,
            cwd=ctx.workdir,
            env=env,
            readonly=(ctx.mode == "readonly"),
            emit_fn=_emit_sync,
        )
        self._bridge = bridge

        def _worker() -> str:
            try:
                return bridge.run_turn(self._prompt)
            finally:
                bridge.close()
                loop.call_soon_threadsafe(queue.put_nowait, None)

        fut = loop.run_in_executor(None, _worker)
        while True:
            item = await queue.get()
            if item is None:
                break
            yield item

        self._full_text = await fut

    async def abort(self) -> None:
        self._aborted = True
        if self._bridge is not None:
            self._bridge.close()
            self._bridge = None

    async def handoff(self, ctx: ExecutionContext) -> dict[str, Any]:
        if ctx.node_type == "review":
            verdict = _parse_review_verdict_json(self._full_text)
            return {
                "summary": verdict.get("summary", self._full_text[:300]),
                "review_verdict": verdict,
            }
        return {"summary": self._full_text[:2000]}
