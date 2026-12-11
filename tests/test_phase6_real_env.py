from __future__ import annotations

import asyncio
import json
import os
import shutil
import socket
import threading
import time
from typing import Any

import pytest
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse

from hub.app import create_app
from hub.config import HubSettings
from hub.proxy import issue_dispatch_proxy_token
from runner.adapters.base import ExecutionContext
from runner.adapters.dsh_adapter import DeepSeekAcpAdapter
from runner.adapters.pi_adapter import PiAdapter
from runner.backend import DockerSandboxBackend
from runner.verify import run_verify_node


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class _LiveServer:
    def __init__(self, app: FastAPI, port: int) -> None:
        self.config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
        self.server = uvicorn.Server(self.config)
        self.thread = threading.Thread(target=self.server.run, daemon=True)

    def start(self) -> None:
        self.thread.start()
        deadline = time.time() + 15.0
        while not self.server.started and time.time() < deadline:
            time.sleep(0.02)
        assert self.server.started

    def stop(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=8.0)


@pytest.mark.skipif(shutil.which("pi") is None, reason="Real pi CLI not installed")
async def test_real_pi_cli_through_hub_proxy(tmp_path) -> None:
    sentinel_upstream_key = "sk-real-pi-sentinel-key-777"
    seen_upstream_auth: list[str] = []

    upstream = FastAPI()

    @upstream.post("/v1/chat/completions")
    async def mock_openai(request: Request):
        seen_upstream_auth.append(request.headers.get("authorization", ""))
        _ = await request.json()

        async def gen():
            chunk1 = {
                "id": "chatcmpl-realpi",
                "object": "chat.completion.chunk",
                "choices": [
                    {
                        "index": 0,
                        "delta": {
                            "role": "assistant",
                            "content": '{"verdict":"pass","summary":"Real Pi 0.84 verified","findings":[]}',
                        },
                    }
                ],
            }
            chunk2 = {
                "id": "chatcmpl-realpi",
                "object": "chat.completion.chunk",
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 15, "completion_tokens": 12, "total_tokens": 27},
            }
            yield f"data: {json.dumps(chunk1)}\n\n"
            yield f"data: {json.dumps(chunk2)}\n\n"
            yield "data: [DONE]\n\n"

        return StreamingResponse(gen(), media_type="text/event-stream")

    up_port = _free_port()
    up_srv = _LiveServer(upstream, up_port)
    up_srv.start()

    hub_port = _free_port()
    app = create_app(
        HubSettings(
            database_url=f"sqlite+aiosqlite:///{tmp_path / 'realpi.db'}",
            workspace_root=str(tmp_path / "ws"),
            hub_port=hub_port,
            upstream_openai_base_url=f"http://127.0.0.1:{up_port}/v1",
            upstream_openai_api_key=sentinel_upstream_key,
            upstream_default_model="gpt-4o-mini",
        )
    )
    hub_srv = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=hub_port, log_level="error"))
    hub_task = asyncio.create_task(hub_srv.serve())
    deadline = time.time() + 10.0
    while not hub_srv.started and time.time() < deadline:
        await asyncio.sleep(0.02)
    assert hub_srv.started

    try:
        proxy_tok = await issue_dispatch_proxy_token(
            app.state.ctx,
            dispatch_id="dsp_real_pi",
            run_id="run_real_pi",
            node_id="node_real_pi",
            max_tokens=5000,
            max_requests=5,
        )

        ws = tmp_path / "workspace"
        ws.mkdir()
        (ws / "sample.py").write_text("def add(a, b): return a + b\n", encoding="utf-8")
        sess = tmp_path / "sess_real_pi"
        sess.mkdir()

        ctx = ExecutionContext(
            dispatch_id="dsp_real_pi",
            run_id="run_real_pi",
            node_id="node_real_pi",
            node_key="review",
            node_type="review",
            harness="pi",
            mode="readonly",
            workspace_dir=str(ws),
            workdir=str(ws),
            session_dir=str(sess),
            prompt="Return JSON verdict now without tools.",
            handoff={},
            proxy_base_url=f"http://127.0.0.1:{hub_port}/proxy/v1",
            proxy_token=proxy_tok,
            proxy_model="gpt-4o-mini",
        )

        adapter = PiAdapter()
        await adapter.start(ctx)
        models_text = (sess / "pi-agent" / "models.json").read_text(encoding="utf-8")
        assert "$RELAYGATE_PROXY_TOKEN" in models_text
        assert proxy_tok not in models_text
        assert sentinel_upstream_key not in models_text

        await adapter.send_turn(ctx, ctx.prompt)
        events = [ev async for ev in adapter.stream_events(ctx)]
        assert any(e.event_type == "node.text_delta" for e in events)
        out = await adapter.handoff(ctx)
        assert out["review_verdict"]["verdict"] == "pass"
        assert seen_upstream_auth == [f"Bearer {sentinel_upstream_key}"]
        assert app.state.ctx.metrics.get_value("relaygate_proxy_tokens_total", kind="completion") == 12
    finally:
        hub_srv.should_exit = True
        await asyncio.gather(hub_task, return_exceptions=True)
        up_srv.stop()


@pytest.mark.skipif(shutil.which("dsh-acp") is None, reason="Real dsh-acp CLI not installed")
async def test_real_dsh_acp_cli_through_hub_proxy(tmp_path) -> None:
    sentinel_upstream_key = "sk-real-dsh-sentinel-key-888"
    seen_upstream_auth: list[str] = []

    upstream = FastAPI()

    @upstream.post("/v1/chat/completions")
    async def mock_openai(request: Request):
        seen_upstream_auth.append(request.headers.get("authorization", ""))
        _ = await request.json()

        async def gen():
            chunk1 = {
                "id": "chatcmpl-realdsh",
                "object": "chat.completion.chunk",
                "choices": [
                    {
                        "index": 0,
                        "delta": {
                            "role": "assistant",
                            "content": '{"verdict":"pass","summary":"Real dsh-acp 0.4.43 verified","findings":[]}',
                        },
                    }
                ],
            }
            chunk2 = {
                "id": "chatcmpl-realdsh",
                "object": "chat.completion.chunk",
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 14, "completion_tokens": 11, "total_tokens": 25},
            }
            yield f"data: {json.dumps(chunk1)}\n\n"
            yield f"data: {json.dumps(chunk2)}\n\n"
            yield "data: [DONE]\n\n"

        return StreamingResponse(gen(), media_type="text/event-stream")

    up_port = _free_port()
    up_srv = _LiveServer(upstream, up_port)
    up_srv.start()

    hub_port = _free_port()
    app = create_app(
        HubSettings(
            database_url=f"sqlite+aiosqlite:///{tmp_path / 'realdsh.db'}",
            workspace_root=str(tmp_path / "ws"),
            hub_port=hub_port,
            upstream_openai_base_url=f"http://127.0.0.1:{up_port}/v1",
            upstream_openai_api_key=sentinel_upstream_key,
            upstream_default_model="deepseek-chat",
        )
    )
    hub_srv = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=hub_port, log_level="error"))
    hub_task = asyncio.create_task(hub_srv.serve())
    deadline = time.time() + 10.0
    while not hub_srv.started and time.time() < deadline:
        await asyncio.sleep(0.02)
    assert hub_srv.started

    try:
        proxy_tok = await issue_dispatch_proxy_token(
            app.state.ctx,
            dispatch_id="dsp_real_dsh",
            run_id="run_real_dsh",
            node_id="node_real_dsh",
            max_tokens=64000,
            max_requests=5,
        )

        ws = tmp_path / "workspace_dsh"
        ws.mkdir()
        (ws / "sample.py").write_text("def add(a, b): return a + b\n", encoding="utf-8")
        sess = tmp_path / "sess_real_dsh"
        sess.mkdir()

        ctx = ExecutionContext(
            dispatch_id="dsp_real_dsh",
            run_id="run_real_dsh",
            node_id="node_real_dsh",
            node_key="review",
            node_type="review",
            harness="dsh",
            mode="readonly",
            workspace_dir=str(ws),
            workdir=str(ws),
            session_dir=str(sess),
            prompt="Return JSON verdict now without tools.",
            handoff={},
            proxy_base_url=f"http://127.0.0.1:{hub_port}/proxy/v1",
            proxy_token=proxy_tok,
            proxy_model="deepseek-chat",
        )

        adapter = DeepSeekAcpAdapter()
        env = adapter.prepare_env(ctx)
        assert sentinel_upstream_key not in json.dumps(env)
        assert env["DSH_HOME"].startswith(str(sess))

        await adapter.start(ctx)
        await adapter.send_turn(ctx, ctx.prompt)
        events = [ev async for ev in adapter.stream_events(ctx)]
        assert any(e.event_type == "node.text_delta" for e in events)
        out = await adapter.handoff(ctx)
        assert out["review_verdict"]["verdict"] == "pass"
        assert seen_upstream_auth and all(a == f"Bearer {sentinel_upstream_key}" for a in seen_upstream_auth)
    finally:
        hub_srv.should_exit = True
        await asyncio.gather(hub_task, return_exceptions=True)
        up_srv.stop()


@pytest.mark.skipif(shutil.which("docker") is None, reason="Docker not installed")
async def test_real_docker_sandbox_backend_verify_and_network_none(tmp_path) -> None:
    ws = tmp_path / "docker_ws"
    ws.mkdir()
    deliv = ws / "deliverable.py"
    deliv.write_text("print('DOCKER_OK')\n", encoding="utf-8")
    # Ensure non-root UID 65532 inside Docker can read workspace & attempt write test
    os.chmod(ws, 0o777)
    os.chmod(deliv, 0o666)

    backend = DockerSandboxBackend(image="python:3.12-slim")
    emitted: list[tuple[str, dict[str, Any]]] = []

    async def emit(et: str, payload: dict[str, Any]) -> None:
        emitted.append((et, payload))

    # 1. Verify passes as non-root UID 65532 with --network none blocking outbound sockets
    ctx_ok = ExecutionContext(
        dispatch_id="dsp_dock_1",
        run_id="run_dock",
        node_id="n_dock_1",
        node_key="verify",
        node_type="verify",
        harness="verify",
        mode="standard",
        workspace_dir=str(ws),
        workdir=str(ws),
        session_dir=str(tmp_path / "sd1"),
        prompt="",
        handoff={},
        commands=[
            "python3 -c \"import os; assert os.getuid() == 65532; print('UID_65532_OK')\" && python3 deliverable.py",
            "python3 -c \"import socket; s = socket.socket(); s.settimeout(1); "
            "exec('try:\\n s.connect((\\'1.1.1.1\\', 80)); raise SystemExit(1)\\nexcept OSError:\\n print(\\'NET_NONE_BLOCKED\\')')\"",
        ],
        timeout_sec=30,
        declared_artifacts=["deliverable.py"],
        sandbox_mode="docker",
    )
    status, out, err = await run_verify_node(ctx_ok, backend, emit)
    assert status == "succeeded", err
    assert "UID_65532_OK" in out["verify_results"][0]["stdout_tail"]
    assert "NET_NONE_BLOCKED" in out["verify_results"][1]["stdout_tail"]
    assert all(r["artifact_hashes_intact"] for r in out["verify_results"])

    # 2. Verify detects ARTIFACT_POLLUTED inside Docker sandbox if command mutates artifact
    ctx_pollute = ExecutionContext(
        dispatch_id="dsp_dock_2",
        run_id="run_dock",
        node_id="n_dock_2",
        node_key="verify",
        node_type="verify",
        harness="verify",
        mode="standard",
        workspace_dir=str(ws),
        workdir=str(ws),
        session_dir=str(tmp_path / "sd2"),
        prompt="",
        handoff={},
        commands=["python3 -c \"open('deliverable.py', 'a').write('# tampered\\n')\""],
        timeout_sec=30,
        declared_artifacts=["deliverable.py"],
        sandbox_mode="docker",
    )
    status2, out2, err2 = await run_verify_node(ctx_pollute, backend, emit)
    assert status2 == "failed"
    assert "ARTIFACT_POLLUTED" in err2
    assert out2["verify_results"][0]["polluted_artifacts"] == ["deliverable.py"]
