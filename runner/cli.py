"""Standalone CLI entry point for RelayGate Runner."""
from __future__ import annotations

import argparse
import asyncio
import signal
from functools import partial

from .config import RunnerSettings
from .ws_client import RunnerClient


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="RelayGate independent Runner CLI")
    p.add_argument("--hub-url", default=None, help="Hub WebSocket URL (ws://.../ws/runners)")
    p.add_argument("--runner-id", default=None, help="Stable Runner ID")
    p.add_argument("--data-dir", default=None, help="Runner local state/spool directory")
    p.add_argument("--harnesses", default=None, help="Comma-separated harnesses (mock,pi,dsh)")
    p.add_argument(
        "--sandbox",
        choices=("local", "docker"),
        default=None,
        help="Execution backend for verify commands (local or docker --network none)",
    )
    p.add_argument("--max-concurrent", type=int, default=None, help="Max concurrent dispatches")
    return p


async def run_cli(args: argparse.Namespace) -> None:
    overrides = {}
    if args.hub_url:
        overrides["runner_hub_url"] = args.hub_url
    if args.runner_id:
        overrides["runner_id"] = args.runner_id
    if args.data_dir:
        overrides["runner_data_dir"] = args.data_dir
    if args.harnesses:
        overrides["runner_harnesses"] = args.harnesses
    if args.sandbox:
        overrides["runner_sandbox_mode"] = args.sandbox
    if args.max_concurrent:
        overrides["runner_max_concurrent"] = args.max_concurrent

    settings = RunnerSettings(**overrides)
    from .executor import execute_dispatch_node

    client = RunnerClient(settings, executor_fn=partial(execute_dispatch_node, settings=settings))
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, lambda: asyncio.create_task(client.close()))
        except NotImplementedError:
            pass
    await client.start_forever()


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    try:
        asyncio.run(run_cli(args))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
