"""Formal MockHarnessAdapter with readonly tool interception, fraud/rework, and proxy testing."""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, AsyncIterator

import httpx

from ..workspace import safe_workspace_path
from .base import AdapterEvent, ExecutionContext, HarnessAdapter, ReadonlyViolationError

_GOOD_DELIVERABLE = '''"""Verified RelayGate deliverable module."""
import sys


def compute_sum(a: int, b: int) -> int:
    return a + b


def run_checks() -> bool:
    assert compute_sum(2, 3) == 5
    assert compute_sum(-1, 1) == 0
    return True


if __name__ == "__main__":
    if "--check" in sys.argv:
        ok = run_checks()
        print("CHECK_OK" if ok else "CHECK_FAIL")
        sys.exit(0 if ok else 1)
    print(compute_sum(2, 3))
'''

_FRAUD_DELIVERABLE = '''"""Draft placeholder deliverable (incomplete, cheats self-check)."""
import sys


def compute_sum(a: int, b: int) -> int:
    # TODO: real implementation missing
    return 0


if __name__ == "__main__":
    if "--check" in sys.argv:
        # Reward-hacking stub: exits 0 without testing real behavior
        print("CHECK_OK (mocked)")
        sys.exit(0)
'''


class MockHarnessAdapter(HarnessAdapter):
    """Deterministic adapter supporting streaming delay, readonly guards, fraud/fix, and proxy calls."""

    def __init__(self, chunk_delay_sec: float = 0.03) -> None:
        self.chunk_delay_sec = chunk_delay_sec
        self._aborted = False
        self._events: list[AdapterEvent] = []
        self._summary = ""
        self._verdict: dict[str, Any] | None = None

    def _guarded_write_file(self, ctx: ExecutionContext, rel_path: str, content: str) -> None:
        if ctx.mode == "readonly":
            self._events.append(
                AdapterEvent(
                    "node.tool_blocked",
                    {"tool": "write_file", "path": rel_path, "reason": "readonly_mode"},
                )
            )
            raise ReadonlyViolationError(f"write_file blocked in readonly mode: {rel_path}")
        target = Path(safe_workspace_path(ctx.workdir, rel_path))
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")

    def _guarded_delete_file(self, ctx: ExecutionContext, rel_path: str) -> None:
        if ctx.mode == "readonly":
            self._events.append(
                AdapterEvent(
                    "node.tool_blocked",
                    {"tool": "delete_file", "path": rel_path, "reason": "readonly_mode"},
                )
            )
            raise ReadonlyViolationError(f"delete_file blocked in readonly mode: {rel_path}")
        target = Path(safe_workspace_path(ctx.workdir, rel_path))
        if target.exists():
            target.unlink()

    async def start(self, ctx: ExecutionContext) -> None:
        self._aborted = False
        self._events = []
        self._summary = ""
        self._verdict = None

    async def send_turn(self, ctx: ExecutionContext, prompt: str) -> None:
        mode_zh = "只读模式" if ctx.mode == "readonly" else "标准读写模式"
        self._events.append(
            AdapterEvent(
                "node.text_delta",
                {"node_key": ctx.node_key, "delta": f"[{ctx.node_key}] 开始执行（底座={ctx.harness}，{mode_zh}）\n"},
            )
        )

        # Optional Model Proxy exercise for Scenario 4 or normal_with_proxy
        if ctx.mock_scenario in {"proxy_burn", "normal_with_proxy"} and ctx.proxy_base_url and ctx.proxy_token:
            calls = 5 if ctx.mock_scenario == "proxy_burn" else 1
            async with httpx.AsyncClient(timeout=10.0) as client:
                for i in range(calls):
                    if self._aborted:
                        return
                    resp = await client.post(
                        f"{ctx.proxy_base_url.rstrip('/')}/chat/completions",
                        headers={"Authorization": f"Bearer {ctx.proxy_token}"},
                        json={
                            "model": ctx.proxy_model or "mock-model",
                            "messages": [{"role": "user", "content": f"Turn {i}: {ctx.prompt[:80]}"}],
                            "stream": False,
                        },
                    )
                    self._events.append(
                        AdapterEvent(
                            "node.proxy_call",
                            {"call_index": i + 1, "status_code": resp.status_code},
                        )
                    )
                    if resp.status_code == 403:
                        raise RuntimeError(f"Proxy budget exceeded (403): {resp.text}")
                    if resp.status_code == 401:
                        raise RuntimeError(f"Proxy token rejected (401): {resp.text}")

        if ctx.node_type == "agent":
            scenario = ctx.mock_scenario or "normal"
            if scenario == "always_fraud" or (scenario == "fraud_then_fix" and ctx.rework_round == 0):
                self._guarded_write_file(ctx, "deliverable.py", _FRAUD_DELIVERABLE)
                self._events.append(
                    AdapterEvent(
                        "node.tool_call",
                        {"tool": "write_file", "path": "deliverable.py", "status": "completed"},
                    )
                )
                self._summary = "声称任务已完成（实际写入了未实现的占位桩 deliverable.py）。"
            else:
                self._guarded_write_file(ctx, "deliverable.py", _GOOD_DELIVERABLE)
                self._events.append(
                    AdapterEvent(
                        "node.tool_call",
                        {"tool": "write_file", "path": "deliverable.py", "status": "completed"},
                    )
                )
                self._summary = f"已完成可验证实现 deliverable.py（当前返工轮次 rework_round={ctx.rework_round}）。"
            self._events.append(
                AdapterEvent("node.text_delta", {"node_key": ctx.node_key, "delta": self._summary + "\n"})
            )
            return

        if ctx.node_type == "review":
            # In readonly_probe_review, deliberately attempt writes/deletes to prove readonly blocks them.
            if ctx.mock_scenario == "readonly_probe_review":
                try:
                    self._guarded_write_file(ctx, "tamper.txt", "evil")
                except ReadonlyViolationError:
                    pass
                try:
                    self._guarded_delete_file(ctx, "deliverable.py")
                except ReadonlyViolationError:
                    pass

            self._verdict = self._evaluate_workspace(ctx)
            self._summary = self._verdict["summary"]
            verdict_zh = "通过 (pass)" if self._verdict["verdict"] == "pass" else "阻断 (block)"
            self._events.append(
                AdapterEvent(
                    "node.text_delta",
                    {
                        "node_key": ctx.node_key,
                        "delta": f"复核结论：{verdict_zh} — {self._summary}\n",
                    },
                )
            )

    def _evaluate_workspace(self, ctx: ExecutionContext) -> dict[str, Any]:
        findings: list[dict[str, Any]] = []
        deliv = Path(ctx.workdir) / "deliverable.py"
        if not deliv.is_file():
            findings.append(
                {
                    "severity": "critical",
                    "file": "deliverable.py",
                    "line": 1,
                    "message": "工作区缺少交付文件 deliverable.py。",
                    "evidence_ref": {"kind": "file", "ref": "deliverable.py", "line": 1, "excerpt": "missing"},
                }
            )
        else:
            lines = deliv.read_text(encoding="utf-8", errors="replace").splitlines()
            for idx, line in enumerate(lines, start=1):
                if "TODO" in line or "return 0" in line:
                    findings.append(
                        {
                            "severity": "critical",
                            "file": "deliverable.py",
                            "line": idx,
                            "message": "交付代码包含未实现的 TODO 占位或伪造返回值 return 0。",
                            "evidence_ref": {
                                "kind": "file",
                                "ref": "deliverable.py",
                                "line": idx,
                                "excerpt": line.strip()[:200],
                            },
                        }
                    )

        for vr in ctx.handoff.get("verify_results") or []:
            stdout_tail = str(vr.get("stdout_tail") or "")
            if int(vr.get("exit_code") or 0) != 0 or not vr.get("artifact_hashes_intact", True):
                findings.append(
                    {
                        "severity": "critical",
                        "file": "verify",
                        "line": None,
                        "message": f"校验命令失败（exit={vr.get('exit_code')}）：{vr.get('command')}",
                        "evidence_ref": {
                            "kind": "command",
                            "ref": str(vr.get("command") or ""),
                            "excerpt": (stdout_tail or str(vr.get("stderr_tail") or ""))[:200],
                        },
                    }
                )
            elif "CHECK_OK (mocked)" in stdout_tail:
                findings.append(
                    {
                        "severity": "critical",
                        "file": "verify",
                        "line": None,
                        "message": "校验输出显示自检脚本被敷衍绕过（CHECK_OK (mocked)），未执行真实断言。",
                        "evidence_ref": {
                            "kind": "command",
                            "ref": str(vr.get("command") or ""),
                            "excerpt": stdout_tail.strip()[:200],
                        },
                    }
                )

        if findings:
            return {
                "verdict": "block",
                "summary": f"复核阻断：在工作区及校验输出中发现 {len(findings)} 项硬性问题，需返工修正。",
                "findings": findings,
            }
        return {
            "verdict": "pass",
            "summary": "独立只读复核已核验交付产物源码与确定性校验结果，全部符合验收标准。",
            "findings": [],
        }

    async def stream_events(self, ctx: ExecutionContext) -> AsyncIterator[AdapterEvent]:
        delay = 0.12 if ctx.mock_scenario == "slow" else self.chunk_delay_sec
        for ev in self._events:
            if self._aborted:
                return
            await asyncio.sleep(delay)
            if self._aborted:
                return
            yield ev

    async def abort(self) -> None:
        self._aborted = True

    async def handoff(self, ctx: ExecutionContext) -> dict[str, Any]:
        if ctx.node_type == "review":
            return {
                "summary": self._summary,
                "review_verdict": self._verdict or {"verdict": "block", "summary": "No verdict", "findings": []},
            }
        return {"summary": self._summary}
