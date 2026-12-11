from __future__ import annotations

import os
import socket
import subprocess
import sys
import time

import httpx


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_start_py_e2e_smoke(tmp_path) -> None:
    port = _free_port()
    env = os.environ.copy()
    env["DATABASE_URL"] = f"sqlite+aiosqlite:///{tmp_path / 'smoke.db'}"
    env["WORKSPACE_ROOT"] = str(tmp_path / "workspaces")
    env["RUNNER_DATA_DIR"] = str(tmp_path / "runner_data")
    env["POLL_INTERVAL_SEC"] = "0.1"

    proc = subprocess.Popen(
        [sys.executable, "start.py", "--host", "127.0.0.1", "--port", str(port), "--harnesses", "mock"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    try:
        base = f"http://127.0.0.1:{port}"
        with httpx.Client(base_url=base, timeout=10.0) as client:
            deadline = time.time() + 20.0
            while time.time() < deadline:
                try:
                    r = client.get("/readyz")
                    if r.status_code == 200:
                        runners = client.get("/api/runners").json()
                        if any(rn["online"] for rn in runners):
                            break
                except Exception:
                    pass
                time.sleep(0.25)
            else:
                raise AssertionError("Hub + Runner did not become ready in time")

            # Verify built Web SPA is served at /
            home = client.get("/")
            assert home.status_code == 200
            assert "RelayGate" in home.text

            # Create standard-delivery run & wait for waiting_human
            run_resp = client.post(
                "/api/runs",
                headers={"Idempotency-Key": "smoke-create-1"},
                json={
                    "template_name": "standard-delivery",
                    "template_version": 1,
                    "objective": "Smoke test run",
                    "acceptance_criteria": ["deliverable passes --check"],
                    "draft_harness": "mock",
                    "review_harness": "mock",
                },
            )
            assert run_resp.status_code == 201
            run_id = run_resp.json()["id"]

            deadline = time.time() + 20.0
            state = ""
            while time.time() < deadline:
                state = client.get(f"/api/runs/{run_id}").json()["state"]
                if state in {"waiting_human", "failed", "blocked"}:
                    break
                time.sleep(0.2)
            assert state == "waiting_human"

            # Approve -> succeeded
            app_resp = client.post(
                f"/api/runs/{run_id}/nodes/signoff/approve",
                headers={"Idempotency-Key": "smoke-approve-1"},
                json={"reason": "Smoke LGTM"},
            )
            assert app_resp.status_code == 200
            assert app_resp.json()["state"] == "succeeded"
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
