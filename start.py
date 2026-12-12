"""One-command zero-dependency RelayGate launcher (Hub + Runner + built Web SPA)."""
from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
import time
import urllib.request


def _wait_health(url: str, timeout: float = 15.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1.5) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            time.sleep(0.25)
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description="Start RelayGate Hub and local Runner")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument(
        "--harnesses",
        default="mock",
        help="Comma-separated harnesses to register on the local Runner (default: mock; add pi,dsh if installed)",
    )
    parser.add_argument("--dev-web", action="store_true", help="Also run Vite dev server on :5173")
    args = parser.parse_args()

    py = sys.executable
    env = os.environ.copy()
    env.setdefault("HUB_HOST", args.host)
    env.setdefault("HUB_PORT", str(args.port))
    env.setdefault("DATABASE_URL", "sqlite+aiosqlite:///./data/relaygate.db")
    env.setdefault("WORKSPACE_ROOT", "./data/workspaces")

    procs: list[subprocess.Popen] = []

    def _shutdown(*_args) -> None:
        for p in reversed(procs):
            if p.poll() is None:
                p.terminate()
        for p in reversed(procs):
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    hub_cmd = [
        py,
        "-m",
        "uvicorn",
        "hub.app:create_app",
        "--factory",
        "--host",
        args.host,
        "--port",
        str(args.port),
    ]
    hub_proc = subprocess.Popen(hub_cmd, env=env)
    procs.append(hub_proc)

    base_url = f"http://{args.host}:{args.port}"
    if not _wait_health(f"{base_url}/healthz", timeout=20.0):
        print("RelayGate Hub failed to become healthy", file=sys.stderr)
        _shutdown()
        return 1

    runner_cmd = [
        py,
        "-m",
        "runner.cli",
        "--hub-url",
        f"ws://{args.host}:{args.port}/ws/runners",
        "--runner-id",
        "runner-local-1",
        "--harnesses",
        args.harnesses,
    ]
    runner_proc = subprocess.Popen(runner_cmd, env=env)
    procs.append(runner_proc)

    if args.dev_web and os.path.isdir("web"):
        web_proc = subprocess.Popen(["npm", "run", "dev"], cwd="web", env=env)
        procs.append(web_proc)

    web_dist_index = os.path.join("web", "dist", "index.html")
    if os.path.isfile(web_dist_index) or args.dev_web:
        ui_hint = "http://127.0.0.1:5173 (Vite dev)" if args.dev_web else f"{base_url} (Web UI + API + WS)"
        print(f"RelayGate running at {ui_hint} [harnesses={args.harnesses}]. Press Ctrl+C to stop.")
    else:
        print(
            f"RelayGate API + WS running at {base_url} [harnesses={args.harnesses}].\n"
            "  Note: web/dist is not built yet. Run 'cd web && npm install && npm run build' "
            "for the Web UI, or pass --dev-web. Press Ctrl+C to stop."
        )
    try:
        while all(p.poll() is None for p in procs):
            time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        _shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
