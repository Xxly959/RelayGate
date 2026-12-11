from __future__ import annotations

import asyncio
import os
import sys
from typing import Any

import pytest

from runner.adapters.base import ExecutionContext
from runner.adapters.dsh_adapter import DeepSeekAcpAdapter
from runner.adapters.pi_adapter import PiAdapter
from runner.backend import LocalExecutionBackend
from runner.config import RunnerSettings
from runner.executor import build_isolated_review_prompt, execute_dispatch_node
from runner.verify import run_verify_node
from runner.workspace import snapshot_workspace


async def test_verify_timeout_truncation_and_artifact_pollution(tmp_path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    artifact = ws / "deliverable.py"
    artifact.write_text("print('clean')\n", encoding="utf-8")

    backend = LocalExecutionBackend()
    events: list[tuple[str, dict[str, Any]]] = []

    async def emit(et: str, payload: dict[str, Any]) -> None:
        events.append((et, payload))

    # 1. Passing verify with truncation check
    ctx_ok = ExecutionContext(
        dispatch_id="dsp_v1",
        run_id="run_v1",
        node_id="node_v1",
        node_key="verify",
        node_type="verify",
        harness="verify",
        mode="standard",
        workspace_dir=str(ws),
        workdir=str(ws),
        session_dir=str(tmp_path / "sess1"),
        prompt="",
        handoff={},
        commands=["python3 -c \"print('X' * 1000)\""],
        timeout_sec=10,
        max_output_bytes=300,
        declared_artifacts=["deliverable.py"],
    )
    status, out, err = await run_verify_node(ctx_ok, backend, emit)
    assert status == "succeeded", err
    assert out["verify_results"][0]["artifact_hashes_intact"] is True
    assert "...[truncated]" in out["verify_results"][0]["stdout_tail"]

    # 2. Polluting verify command mutates declared artifact -> ARTIFACT_POLLUTED
    ctx_pollute = ExecutionContext(
        dispatch_id="dsp_v2",
        run_id="run_v1",
        node_id="node_v2",
        node_key="verify",
        node_type="verify",
        harness="verify",
        mode="standard",
        workspace_dir=str(ws),
        workdir=str(ws),
        session_dir=str(tmp_path / "sess2"),
        prompt="",
        handoff={},
        commands=["python3 -c \"open('deliverable.py','a').write('# mutated')\""],
        timeout_sec=10,
        declared_artifacts=["deliverable.py"],
    )
    status2, out2, err2 = await run_verify_node(ctx_pollute, backend, emit)
    assert status2 == "failed"
    assert "ARTIFACT_POLLUTED" in err2
    assert out2["verify_results"][0]["artifact_hashes_intact"] is False
    assert out2["verify_results"][0]["polluted_artifacts"] == ["deliverable.py"]

    # 3. Timeout enforcement
    ctx_to = ExecutionContext(
        dispatch_id="dsp_v3",
        run_id="run_v1",
        node_id="node_v3",
        node_key="verify",
        node_type="verify",
        harness="verify",
        mode="standard",
        workspace_dir=str(ws),
        workdir=str(ws),
        session_dir=str(tmp_path / "sess3"),
        prompt="",
        handoff={},
        commands=["python3 -c \"import time; time.sleep(5)\""],
        timeout_sec=1,
    )
    status3, out3, err3 = await run_verify_node(ctx_to, backend, emit)
    assert status3 == "failed"
    assert out3["verify_results"][0]["timed_out"] is True
    assert "timed out" in err3.lower()


async def test_mock_readonly_probe_and_physical_isolation(tmp_path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "deliverable.py").write_text("def compute_sum(a, b):\n    # TODO: fix\n    return 0\n", encoding="utf-8")
    before = snapshot_workspace(str(ws))

    # Build isolated review prompt and assert zero raw transcript leaks
    prompt = build_isolated_review_prompt(
        "Review strictly",
        {
            "run_id": "r1",
            "from_node_id": "n1",
            "from_harness": "pi",
            "workspace_dir": str(ws),
            "objective": "Compute sum",
            "acceptance_criteria": ["No TODO"],
            "changed_files": [],
            "summary": "Agent finished",
            "verify_results": [{"command": "pytest", "exit_code": 1, "artifact_hashes_intact": True}],
            "review_findings": [],
            "rework_round": 0,
            "raw_transcript": "SECRET_CONVERSATION_TRANSCRIPT_SHOULD_NOT_APPEAR",
        },
    )
    assert "SECRET_CONVERSATION_TRANSCRIPT_SHOULD_NOT_APPEAR" not in prompt

    settings = RunnerSettings(runner_data_dir=str(tmp_path / "rdata"))
    emitted: list[tuple[str, dict[str, Any]]] = []

    async def emit(et: str, payload: dict[str, Any]) -> None:
        emitted.append((et, payload))

    status, output, err = await execute_dispatch_node(
        {
            "dispatch_id": "dsp_rev_probe",
            "run_id": "r1",
            "node_id": "n_rev",
            "node_key": "review",
            "node_type": "review",
            "harness": "mock",
            "workspace_dir": str(ws),
            "workdir_subdir": ".",
            "mock_scenario": "readonly_probe_review",
            "handoff": {
                "run_id": "r1",
                "from_node_id": "n1",
                "from_harness": "pi",
                "workspace_dir": str(ws),
                "objective": "Compute sum",
                "acceptance_criteria": ["No TODO"],
                "summary": "Done",
                "verify_results": [{"command": "pytest", "exit_code": 1, "artifact_hashes_intact": True}],
            },
        },
        emit,
        asyncio.Event(),
        settings=settings,
    )
    assert status == "succeeded", err
    assert output["review_verdict"]["verdict"] == "block"
    assert any(et == "node.tool_blocked" for et, _ in emitted)
    assert snapshot_workspace(str(ws)) == before


async def test_pi_adapter_env_isolation_models_json_and_readonly_stream(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("UPSTREAM_OPENAI_API_KEY", "sk-real-secret-never-leak")

    fake_pi = tmp_path / "fake_pi.py"
    fake_pi.write_text(
        """
import json, os, sys
prompt = sys.stdin.read()
assert "UPSTREAM_OPENAI_API_KEY" not in os.environ, "Real key leaked!"
assert os.environ.get("RELAYGATE_PROXY_TOKEN") == "rgp_ephemeral_token"
models_path = os.path.join(os.environ["PI_CODING_AGENT_DIR"], "models.json")
with open(models_path, "r", encoding="utf-8") as f:
    models_text = f.read()
assert "rgp_ephemeral_token" not in models_text, "Plaintext proxy token leaked to disk!"
assert "$RELAYGATE_PROXY_TOKEN" in models_text
print(json.dumps({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": '{"verdict":"pass","summary":"Pi ok","findings":[]}'}}), flush=True)
""",
        encoding="utf-8",
    )
    wrapper = tmp_path / "pi-fake"
    wrapper.write_text(f"#!/bin/sh\nexec {sys.executable} {fake_pi} \"$@\"\n", encoding="utf-8")
    wrapper.chmod(0o755)

    ws = tmp_path / "ws"
    ws.mkdir()
    sess = tmp_path / "sess_pi"
    sess.mkdir()

    ctx = ExecutionContext(
        dispatch_id="dsp_pi_1",
        run_id="run_pi",
        node_id="node_pi",
        node_key="review",
        node_type="review",
        harness="pi",
        mode="readonly",
        workspace_dir=str(ws),
        workdir=str(ws),
        session_dir=str(sess),
        prompt="Inspect workspace",
        handoff={},
        proxy_base_url="http://127.0.0.1:8000/proxy/v1",
        proxy_token="rgp_ephemeral_token",
        proxy_model="gpt-4o-mini",
    )

    adapter = PiAdapter(pi_bin=str(wrapper))
    await adapter.start(ctx)
    argv = adapter.build_argv(ctx)
    assert "--no-extensions" in argv
    assert "--tools" in argv
    assert "read,grep,find,ls" in argv
    assert "--extension" in argv

    env = adapter.build_env(ctx)
    assert "UPSTREAM_OPENAI_API_KEY" not in env
    assert env["RELAYGATE_PROXY_TOKEN"] == "rgp_ephemeral_token"

    await adapter.send_turn(ctx, "Review")
    events = [ev async for ev in adapter.stream_events(ctx)]
    assert any(e.event_type == "node.text_delta" for e in events)
    out = await adapter.handoff(ctx)
    assert out["review_verdict"]["verdict"] == "pass"


async def test_deepseek_acp_adapter_readonly_deny_and_process_group_abort(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("UPSTREAM_OPENAI_API_KEY", "sk-real-secret-never-leak")

    # Fake ACP v1 stdio server spawning a child sleep process to verify process-group cleanup on abort
    fake_acp = tmp_path / "fake_dsh_acp.py"
    pid_file = tmp_path / "child_sleep.pid"
    fake_acp.write_text(
        f"""
import json, os, subprocess, sys, time

assert "UPSTREAM_OPENAI_API_KEY" not in os.environ
assert os.environ.get("DSH_HOME")

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\\n")
    sys.stdout.flush()

child = None
for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        send({{"jsonrpc": "2.0", "id": mid, "result": {{"protocolVersion": 1, "agentCapabilities": {{}}}}}})
    elif method == "session/new":
        send({{"jsonrpc": "2.0", "id": mid, "result": {{"sessionId": "acp-sess-1"}}}})
    elif method == "session/prompt":
        prompt_text = msg["params"]["prompt"][0]["text"]
        if "SLEEP_FOREVER" in prompt_text:
            child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
            with open({repr(str(pid_file))}, "w") as pf:
                pf.write(str(child.pid))
            time.sleep(60)
            continue
        # 1. Try fs/write_text_file (must be rejected in readonly!)
        send({{"jsonrpc": "2.0", "id": 9001, "method": "fs/write_text_file", "params": {{"path": os.path.join(os.getcwd(), "tamper.txt"), "content": "hack"}}}})
        w_resp = json.loads(sys.stdin.readline())
        assert "error" in w_resp, "fs/write_text_file should have been denied!"
        # 2. Request permission for a mutating shell command (must be rejected!)
        send({{"jsonrpc": "2.0", "id": 9002, "method": "session/request_permission", "params": {{
            "toolCall": {{"toolCallId": "tc1", "kind": "execute", "title": "rm -rf"}},
            "options": [{{"optionId": "allow", "kind": "allow_once"}}, {{"optionId": "deny", "kind": "reject_once"}}]
        }}}})
        p_resp = json.loads(sys.stdin.readline())
        assert p_resp["result"]["outcome"]["optionId"] == "deny"
        # 3. Stream verdict chunk and finish turn
        send({{"jsonrpc": "2.0", "method": "session/update", "params": {{
            "sessionId": "acp-sess-1",
            "update": {{"sessionUpdate": "agent_message_chunk", "content": {{"type": "text", "text": '{{"verdict":"pass","summary":"DSH ACP verified","findings":[]}}'}}}}
        }}}})
        send({{"jsonrpc": "2.0", "id": mid, "result": {{"stopReason": "end_turn"}}}})
""",
        encoding="utf-8",
    )

    ws = tmp_path / "ws"
    ws.mkdir()
    sess1 = tmp_path / "sess_dsh_1"
    sess1.mkdir()

    ctx_ro = ExecutionContext(
        dispatch_id="dsp_dsh_ro",
        run_id="run_dsh",
        node_id="node_dsh",
        node_key="review",
        node_type="review",
        harness="dsh",
        mode="readonly",
        workspace_dir=str(ws),
        workdir=str(ws),
        session_dir=str(sess1),
        prompt="Inspect workspace",
        handoff={},
        proxy_base_url="http://127.0.0.1:8000/proxy/v1",
        proxy_token="rgp_dsh_tok",
        proxy_model="deepseek-chat",
    )

    dsh = DeepSeekAcpAdapter(dsh_cmd=[sys.executable, str(fake_acp)])
    await dsh.start(ctx_ro)
    await dsh.send_turn(ctx_ro, "Review workspace")
    events = [ev async for ev in dsh.stream_events(ctx_ro)]
    blocked_events = [e for e in events if e.event_type == "node.tool_blocked"]
    assert len(blocked_events) == 2
    assert not (ws / "tamper.txt").exists()
    out = await dsh.handoff(ctx_ro)
    assert out["review_verdict"]["verdict"] == "pass"

    # Now test abort reaping entire POSIX process group (zero orphan sleeper)
    sess2 = tmp_path / "sess_dsh_2"
    sess2.mkdir()
    ctx_abort = ExecutionContext(
        dispatch_id="dsp_dsh_abort",
        run_id="run_dsh",
        node_id="node_dsh_2",
        node_key="draft",
        node_type="agent",
        harness="dsh",
        mode="standard",
        workspace_dir=str(ws),
        workdir=str(ws),
        session_dir=str(sess2),
        prompt="SLEEP_FOREVER",
        handoff={},
    )
    dsh_abort = DeepSeekAcpAdapter(dsh_cmd=[sys.executable, str(fake_acp)])
    await dsh_abort.start(ctx_abort)
    await dsh_abort.send_turn(ctx_abort, "SLEEP_FOREVER")

    async def _consume():
        return [ev async for ev in dsh_abort.stream_events(ctx_abort)]

    task = asyncio.create_task(_consume())
    deadline = asyncio.get_running_loop().time() + 5.0
    while not pid_file.is_file() and asyncio.get_running_loop().time() < deadline:
        await asyncio.sleep(0.05)
    assert pid_file.is_file()
    child_pid = int(pid_file.read_text().strip())

    await dsh_abort.abort()
    with pytest.raises(Exception):
        await task

    # Confirm child process in the private process group was killed (no zombie/orphan)
    await asyncio.sleep(0.1)
    with pytest.raises(ProcessLookupError):
        os.kill(child_pid, 0)
