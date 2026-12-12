"""Reproducible backend benchmarks for RelayGate hardening fixes & multi-Runner capacity.

Measures against real MySQL 8.4 + Redis 7 + Dual-Hub (Docker):
  A. ack_seq O(N) full scan vs O(batch) incremental indexed scan (1k & 5k events, + EXPLAIN rows)
  B. 32-way concurrent Idempotency-Key race against Dual-Hub + MySQL 8.4 (0x 5xx, 1 run created)
  C. Cross-Hub dispatch latency: 1.0s polling-only vs event-driven Redis schedule.wake
  D. Multi-Runner capacity: 4 Runners x 4 slots (16 concurrency) x 32 concurrent Runs on Dual-Hub

Run via:
    .venv/bin/python tests/load/bench_capacity_and_fixes.py --out docs/benchmarks/hardening_capacity_report.json
"""
from __future__ import annotations

import argparse
import asyncio
import json
import math
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import uvicorn
from sqlalchemy import func, select, text

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from hub.app import create_app
from hub.config import HubSettings
from hub.db import Database, utcnow
from hub.events import EventRepository
from hub.models import Dispatch, RunEvent, WorkflowRun
from runner.config import RunnerSettings
from runner.ws_client import RunnerClient
from tests.load.bench_ab_comparisons import _free_port, _start_docker_infra


def _git_metadata() -> dict[str, Any]:
    sha = "unknown"
    dirty = False
    try:
        sha = subprocess.check_output(
            ["git", "rev-parse", "--short=12", "HEAD"], cwd=ROOT_DIR, text=True
        ).strip()
        dirty = bool(
            subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT_DIR, text=True).strip()
        )
    except Exception:
        pass
    return {"git_commit": sha, "git_dirty": dirty}


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = (len(ordered) - 1) * (p / 100.0)
    lo = math.floor(idx)
    hi = math.ceil(idx)
    if lo == hi:
        return float(ordered[lo])
    frac = idx - lo
    return float(ordered[lo] * (1.0 - frac) + ordered[hi] * frac)


def _stats(values: list[float]) -> dict[str, float]:
    if not values:
        return {"count": 0, "min": 0.0, "p50": 0.0, "p95": 0.0, "max": 0.0, "mean": 0.0}
    return {
        "count": len(values),
        "min": round(min(values), 3),
        "p50": round(_percentile(values, 50), 3),
        "p95": round(_percentile(values, 95), 3),
        "max": round(max(values), 3),
        "mean": round(statistics.fmean(values), 3),
    }


def _start_uvicorn(app: Any, port: int) -> tuple[uvicorn.Server, threading.Thread]:
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.time() + 15.0
    while not server.started and time.time() < deadline:
        time.sleep(0.05)
    if not server.started:
        raise RuntimeError(f"Hub failed to start on port {port}")
    return server, thread


def _stop_uvicorn(server: uvicorn.Server, thread: threading.Thread) -> None:
    server.should_exit = True
    thread.join(timeout=10.0)


async def _legacy_ingest_ack_full_scan(
    repo: EventRepository,
    session: Any,
    *,
    dispatch_id: str,
    run_id: str,
    node_id: str,
    events: list[dict[str, Any]],
) -> int:
    """Reproduces the exact pre-fix ingest_runner_events with O(N) full scan for apples-to-apples comparison."""
    from sqlalchemy.dialects.mysql import insert as mysql_insert
    from sqlalchemy.dialects.sqlite import insert as sqlite_insert

    seqs = sorted({int(item["seq"]) for item in events})
    existing_seqs = set(
        (
            await session.scalars(
                select(RunEvent.seq).where(
                    RunEvent.dispatch_id == dispatch_id,
                    RunEvent.seq.in_(seqs),
                )
            )
        ).all()
    )

    now = utcnow()
    rows: list[dict[str, Any]] = []
    seen_batch: set[int] = set()
    for ev in events:
        seq = int(ev["seq"])
        if seq in seen_batch:
            continue
        seen_batch.add(seq)
        rows.append(
            {
                "run_id": run_id,
                "node_id": node_id,
                "dispatch_id": dispatch_id,
                "fencing_token": 1,
                "seq": seq,
                "event_type": "node.output",
                "payload_json": ev["payload"],
                "is_stale": False,
                "created_at": now,
            }
        )

    if repo.db.dialect == "mysql":
        stmt = mysql_insert(RunEvent).values(rows)
        stmt = stmt.on_duplicate_key_update(seq=stmt.inserted.seq)
        await session.execute(stmt)
    else:
        stmt = sqlite_insert(RunEvent).values(rows)
        stmt = stmt.on_conflict_do_nothing(index_elements=["dispatch_id", "seq"])
        await session.execute(stmt)

    newly_inserted_seqs = [s for s in seen_batch if s not in existing_seqs]
    if newly_inserted_seqs:
        _ = list(
            (
                await session.scalars(
                    select(RunEvent)
                    .where(
                        RunEvent.dispatch_id == dispatch_id,
                        RunEvent.seq.in_(newly_inserted_seqs),
                        RunEvent.is_stale.is_(False),
                    )
                    .order_by(RunEvent.event_id.asc())
                )
            ).all()
        )

    # Pre-fix O(N) query: fetch every seq for this dispatch on every batch
    all_seqs = sorted(
        (
            await session.scalars(
                select(RunEvent.seq)
                .where(RunEvent.dispatch_id == dispatch_id)
                .order_by(RunEvent.seq.asc())
            )
        ).all()
    )
    contiguous_ack = 0
    for s in all_seqs:
        if s == contiguous_ack + 1:
            contiguous_ack = s
        elif s > contiguous_ack + 1:
            break
    dsp = await session.get(Dispatch, dispatch_id)
    if dsp is not None:
        dsp.ack_seq = max(int(dsp.ack_seq), contiguous_ack)
        if all_seqs:
            dsp.max_seq = max(int(dsp.max_seq), all_seqs[-1])
    await session.commit()
    return contiguous_ack


async def bench_ack_seq_scaling(db_url: str) -> dict[str, Any]:
    """Experiment A: compare legacy O(N) full-scan vs incremental O(batch) ack at 1k & 10k events."""
    cfg = HubSettings(database_url=db_url)
    app = create_app(cfg)
    ctx = app.state.ctx
    await ctx.db.init_schema()
    repo = EventRepository(ctx.db)
    results: dict[str, Any] = {}

    try:
        for total_events in (1000, 10000):
            batch_size = 10
            dsp_legacy = f"dsp_leg_{total_events}_{uuid.uuid4().hex[:6]}"
            dsp_inc = f"dsp_inc_{total_events}_{uuid.uuid4().hex[:6]}"
            async with ctx.db.session() as session:
                for dsp_id in (dsp_legacy, dsp_inc):
                    session.add(
                        Dispatch(
                            id=dsp_id,
                            run_id="run_ack_bench",
                            node_run_id="node_ack_bench",
                            runner_id="runner-bench",
                            harness="mock",
                            fencing_token=1,
                            state="running",
                            ack_seq=0,
                            max_seq=0,
                            created_at=utcnow(),
                        )
                    )
                await session.commit()

            # Legacy O(N) run
            legacy_ms: list[float] = []
            t_leg_start = time.perf_counter()
            for start in range(1, total_events + 1, batch_size):
                batch = [
                    {"seq": s, "event_type": "node.output", "payload": {"s": s}}
                    for s in range(start, start + batch_size)
                ]
                t0 = time.perf_counter()
                async with ctx.db.session() as session:
                    ack = await _legacy_ingest_ack_full_scan(
                        repo,
                        session,
                        dispatch_id=dsp_legacy,
                        run_id="run_ack_bench",
                        node_id="node_ack_bench",
                        events=batch,
                    )
                legacy_ms.append((time.perf_counter() - t0) * 1000.0)
                assert ack == start + batch_size - 1
            legacy_total_ms = (time.perf_counter() - t_leg_start) * 1000.0

            # Incremental O(batch) run
            inc_ms: list[float] = []
            t_inc_start = time.perf_counter()
            for start in range(1, total_events + 1, batch_size):
                batch = [
                    {"seq": s, "event_type": "node.output", "payload": {"s": s}}
                    for s in range(start, start + batch_size)
                ]
                t0 = time.perf_counter()
                async with ctx.db.session() as session:
                    _, ack = await repo.ingest_runner_events(
                        session,
                        dispatch_id=dsp_inc,
                        run_id="run_ack_bench",
                        node_id="node_ack_bench",
                        fencing_token=1,
                        events=batch,
                    )
                inc_ms.append((time.perf_counter() - t0) * 1000.0)
                assert ack == start + batch_size - 1
            inc_total_ms = (time.perf_counter() - t_inc_start) * 1000.0

            explain_info: dict[str, Any] = {}
            if ctx.db.dialect == "mysql":
                async with ctx.db.session() as session:
                    await session.execute(text("ANALYZE TABLE run_events"))
                    exp_old = (
                        await session.execute(
                            text(
                                "EXPLAIN SELECT seq FROM run_events "
                                "WHERE dispatch_id = :d ORDER BY seq ASC"
                            ),
                            {"d": dsp_inc},
                        )
                    ).mappings().first()
                    exp_new = (
                        await session.execute(
                            text(
                                "EXPLAIN SELECT seq FROM run_events "
                                "WHERE dispatch_id = :d AND seq > :a ORDER BY seq ASC"
                            ),
                            {"d": dsp_inc, "a": total_events - batch_size},
                        )
                    ).mappings().first()
                    explain_info = {
                        "legacy_rows_estimate": int(exp_old["rows"]) if exp_old and exp_old["rows"] else 0,
                        "incremental_rows_estimate": int(exp_new["rows"]) if exp_new and exp_new["rows"] else 0,
                        "incremental_extra": str(exp_new["Extra"]) if exp_new else "",
                    }

            results[f"events_{total_events}"] = {
                "total_events": total_events,
                "batch_size": batch_size,
                "legacy_total_ms": round(legacy_total_ms, 2),
                "incremental_total_ms": round(inc_total_ms, 2),
                "speedup_total": round(legacy_total_ms / max(inc_total_ms, 0.01), 2),
                "legacy_batch_ms": _stats(legacy_ms),
                "incremental_batch_ms": _stats(inc_ms),
                "tail_last_20_batches_legacy_mean_ms": round(statistics.fmean(legacy_ms[-20:]), 3),
                "tail_last_20_batches_inc_mean_ms": round(statistics.fmean(inc_ms[-20:]), 3),
                "explain": explain_info,
            }
    finally:
        await ctx.db.close()
    return results


async def bench_dual_hub_idempotency_and_scheduling(
    db_url: str,
    redis_url: str,
    tmp_dir: Path,
) -> dict[str, Any]:
    """Experiments B, C, D against real Dual-Hub + MySQL 8.4 + Redis 7."""
    port1 = _free_port()
    port2 = _free_port()
    ws_root = str(tmp_dir / "workspaces")

    cfg1 = HubSettings(
        database_url=db_url,
        redis_url=redis_url,
        hub_port=port1,
        hub_instance_id="hub-bench-1",
        poll_interval_sec=1.0,
        workspace_root=ws_root,
    )
    cfg2 = HubSettings(
        database_url=db_url,
        redis_url=redis_url,
        hub_port=port2,
        hub_instance_id="hub-bench-2",
        poll_interval_sec=1.0,
        workspace_root=ws_root,
    )
    app1 = create_app(cfg1)
    app2 = create_app(cfg2)
    s1, t1 = _start_uvicorn(app1, port1)
    s2, t2 = _start_uvicorn(app2, port2)

    url1 = f"http://127.0.0.1:{port1}"
    url2 = f"http://127.0.0.1:{port2}"
    check_db = Database(db_url)

    try:
        # ---- Experiment B: 32-way concurrent Idempotency-Key race across Dual-Hub ----
        idem_key = f"dual-hub-race-{uuid.uuid4().hex[:8]}"
        body = {
            "template_name": "standard-delivery",
            "template_version": 1,
            "objective": "Dual-Hub 32-way concurrent idempotency race",
            "draft_harness": "mock",
            "review_harness": "mock",
        }
        async with httpx.AsyncClient(timeout=15.0) as client:
            t0 = time.perf_counter()
            coros = []
            for i in range(32):
                target = url1 if (i % 2 == 0) else url2
                coros.append(
                    client.post(f"{target}/api/runs", json=body, headers={"Idempotency-Key": idem_key})
                )
            resps = await asyncio.gather(*coros)
            race_ms = (time.perf_counter() - t0) * 1000.0

            status_counts: dict[str, int] = {}
            run_ids: set[str] = set()
            for r in resps:
                k = str(r.status_code)
                status_counts[k] = status_counts.get(k, 0) + 1
                if r.status_code == 201:
                    run_ids.add(r.json()["id"])

            # Verify DB has exactly 1 run for this objective
            async with check_db.session() as session:
                db_cnt = await session.scalar(
                    select(func.count())
                    .select_from(WorkflowRun)
                    .where(WorkflowRun.objective == body["objective"])
                )

            # Cancel Experiment B's single created run so it doesn't interfere with Experiments C & D
            if run_ids:
                race_run_id = next(iter(run_ids))
                async with check_db.session() as session:
                    race_run = await session.get(WorkflowRun, race_run_id)
                    if race_run is not None:
                        race_run.state = "cancelled"
                        await session.commit()

            exp_b = {
                "concurrency": 32,
                "dual_hub_split": "16 hub-1 + 16 hub-2",
                "status_counts": status_counts,
                "http_5xx": sum(v for k, v in status_counts.items() if k.startswith("5")),
                "unique_run_ids": len(run_ids),
                "db_runs_created": int(db_cnt or 0),
                "wall_ms": round(race_ms, 2),
            }

        # ---- Experiment C: Cross-Hub dispatch latency (polling-only vs event-driven wake) ----
        # Connect 1 fast mock runner ONLY to hub-2, while all POST /api/runs hit hub-1!
        async def _fast_mock_executor(msg: dict[str, Any], emit: Any, abort_ev: asyncio.Event):
            await emit("node.started", {"node_key": msg.get("node_key")})
            await emit("node.output", {"text": "fast bench output"})
            if msg.get("node_type") == "review":
                return (
                    "succeeded",
                    {
                        "summary": "bench pass",
                        "review_verdict": {"verdict": "pass", "summary": "ok", "findings": []},
                        "changed_files": [],
                    },
                    "",
                )
            return ("succeeded", {"summary": "bench ok", "changed_files": []}, "")

        r_cfg = RunnerSettings(
            runner_hub_url=f"ws://127.0.0.1:{port2}/ws/runners",
            runner_id="runner-latency-hub2",
            runner_data_dir=str(tmp_dir / "runner_lat"),
            runner_harnesses="mock",
            runner_max_concurrent=4,
        )
        lat_runner = RunnerClient(r_cfg, executor_fn=_fast_mock_executor)
        lat_task = asyncio.create_task(lat_runner.start_forever())
        await lat_runner.wait_connected(timeout=10.0)

        async def _measure_cross_hub_dispatch_latency(trials: int, disable_wake: bool) -> list[float]:
            orig_trigger = app1.state.ctx.runner_hub.trigger_schedule
            if disable_wake:
                async def _noop_trigger(*, broadcast: bool = True) -> None:
                    return None
                app1.state.ctx.runner_hub.trigger_schedule = _noop_trigger
            latencies_ms: list[float] = []
            try:
                async with httpx.AsyncClient(base_url=url1, timeout=15.0) as client:
                    for idx in range(trials):
                        t_create = time.perf_counter()
                        r = await client.post(
                            "/api/runs",
                            json={
                                "template_name": "standard-delivery",
                                "template_version": 1,
                                "objective": f"Cross-Hub latency trial {idx} wake={not disable_wake}",
                                "draft_harness": "mock",
                                "review_harness": "mock",
                            },
                        )
                        assert r.status_code == 201
                        rid = r.json()["id"]
                        # Poll DB directly at 5ms granularity for node.dispatched event on draft node
                        dispatched_at = None
                        deadline = time.perf_counter() + 5.0
                        while time.perf_counter() < deadline:
                            async with check_db.session() as session:
                                ev = await session.scalar(
                                    select(RunEvent.event_id).where(
                                        RunEvent.run_id == rid,
                                        RunEvent.event_type == "node.dispatched",
                                    ).limit(1)
                                )
                            if ev is not None:
                                dispatched_at = time.perf_counter()
                                break
                            await asyncio.sleep(0.005)
                        assert dispatched_at is not None, f"Run {rid} not dispatched in time"
                        latencies_ms.append((dispatched_at - t_create) * 1000.0)
                        # Wait for run to finish (waiting_human) before next trial so runner is quiescent
                        done_deadline = time.perf_counter() + 5.0
                        while time.perf_counter() < done_deadline:
                            async with check_db.session() as session:
                                st = await session.scalar(
                                    select(WorkflowRun.state).where(WorkflowRun.id == rid)
                                )
                            if st == "waiting_human":
                                break
                            await asyncio.sleep(0.02)
                        await asyncio.sleep(0.05)
            finally:
                app1.state.ctx.runner_hub.trigger_schedule = orig_trigger
            return latencies_ms

        try:
            trials = 30
            polling_lat_ms = await _measure_cross_hub_dispatch_latency(trials, disable_wake=True)
            event_driven_lat_ms = await _measure_cross_hub_dispatch_latency(trials, disable_wake=False)
            exp_c = {
                "trials_each": trials,
                "poll_interval_sec": 1.0,
                "topology": "POST /api/runs -> hub-1 (0 runners), Runner -> hub-2, Redis 7 Control Pub/Sub",
                "polling_only_ms": _stats(polling_lat_ms),
                "event_driven_wake_ms": _stats(event_driven_lat_ms),
                "p50_speedup": round(
                    _percentile(polling_lat_ms, 50) / max(_percentile(event_driven_lat_ms, 50), 0.1), 2
                ),
                "p95_speedup": round(
                    _percentile(polling_lat_ms, 95) / max(_percentile(event_driven_lat_ms, 95), 0.1), 2
                ),
            }
        finally:
            await lat_runner.close()
            lat_task.cancel()
            try:
                await lat_task
            except asyncio.CancelledError:
                pass

        # ---- Experiment D: Multi-Runner Capacity (4 Runners x 4 slots = 16 concurrency, 32 Runs) ----
        runners: list[RunnerClient] = []
        runner_tasks: list[asyncio.Task[Any]] = []

        async def _capacity_executor(msg: dict[str, Any], emit: Any, abort_ev: asyncio.Event):
            # Emit 5 events per node + tiny 15ms simulated work
            for i in range(5):
                await emit("node.output", {"chunk": i, "node_key": msg.get("node_key")})
            await asyncio.sleep(0.015)
            if msg.get("node_type") == "review":
                return (
                    "succeeded",
                    {
                        "summary": "cap pass",
                        "review_verdict": {"verdict": "pass", "summary": "ok", "findings": []},
                        "changed_files": [],
                    },
                    "",
                )
            return ("succeeded", {"summary": "cap ok", "changed_files": []}, "")

        for i in range(4):
            target_port = port1 if (i % 2 == 0) else port2
            rc = RunnerSettings(
                runner_hub_url=f"ws://127.0.0.1:{target_port}/ws/runners",
                runner_id=f"cap-runner-{i+1}",
                runner_data_dir=str(tmp_dir / f"cap_runner_{i+1}"),
                runner_harnesses="mock",
                runner_max_concurrent=4,
            )
            client_r = RunnerClient(rc, executor_fn=_capacity_executor)
            runners.append(client_r)
            runner_tasks.append(asyncio.create_task(client_r.start_forever()))

        try:
            for r in runners:
                await r.wait_connected(timeout=10.0)

            num_runs = 32
            t_cap_start = time.perf_counter()
            async with httpx.AsyncClient(timeout=20.0) as client:
                created = await asyncio.gather(
                    *[
                        client.post(
                            f"{url1 if (i % 2 == 0) else url2}/api/runs",
                            json={
                                "template_name": "standard-delivery",
                                "template_version": 1,
                                "objective": f"Capacity run #{i}",
                                "draft_harness": "mock",
                                "review_harness": "mock",
                            },
                        )
                        for i in range(num_runs)
                    ]
                )
                assert all(r.status_code == 201 for r in created)
                cap_run_ids = [r.json()["id"] for r in created]

                # Wait until all 32 runs reach waiting_human (each completes draft -> verify -> review = 3 dispatches)
                deadline = time.perf_counter() + 60.0
                completed_ids: set[str] = set()
                while len(completed_ids) < num_runs and time.perf_counter() < deadline:
                    async with check_db.session() as session:
                        rows = (
                            await session.execute(
                                select(WorkflowRun.id, WorkflowRun.state).where(
                                    WorkflowRun.id.in_(cap_run_ids)
                                )
                            )
                        ).all()
                    for rid, st in rows:
                        if st == "waiting_human":
                            completed_ids.add(rid)
                    if len(completed_ids) < num_runs:
                        await asyncio.sleep(0.05)
                cap_wall_sec = time.perf_counter() - t_cap_start

            async with check_db.session() as session:
                dsp_rows = list(
                    (
                        await session.scalars(
                            select(Dispatch).where(Dispatch.run_id.in_(cap_run_ids))
                        )
                    ).all()
                )
                dsp_count = len(dsp_rows)
                all_dispatches_receipted = all(d.result_received_at is not None for d in dsp_rows)
                ev_rows = list(
                    (
                        await session.execute(
                            select(RunEvent.run_id, RunEvent.run_seq)
                            .where(
                                RunEvent.run_id.in_(cap_run_ids),
                                RunEvent.is_stale.is_(False),
                            )
                            .order_by(RunEvent.run_id.asc(), RunEvent.run_seq.asc())
                        )
                    ).all()
                )
                ev_count = len(ev_rows)
                seqs_by_run: dict[str, list[int]] = {}
                for rid, rseq in ev_rows:
                    seqs_by_run.setdefault(str(rid), []).append(int(rseq or 0))
                all_run_seqs_contiguous = len(seqs_by_run) == num_runs and all(
                    seqs == list(range(1, len(seqs) + 1)) for seqs in seqs_by_run.values()
                )

            dup_execs = sum(
                max(0, cnt - 1)
                for r in runners
                for cnt in r.execution_counts.values()
            )
            total_runner_execs = sum(sum(r.execution_counts.values()) for r in runners)
            assert len(completed_ids) == num_runs
            assert dup_execs == 0
            assert all_dispatches_receipted
            assert all_run_seqs_contiguous

            exp_d = {
                "runners": 4,
                "slots_per_runner": 4,
                "total_concurrency_slots": 16,
                "hub_instances": 2,
                "submitted_runs": num_runs,
                "completed_runs": len(completed_ids),
                "total_dispatches": int(dsp_count or 0),
                "total_runner_executions": total_runner_execs,
                "duplicate_executions": dup_execs,
                "total_persisted_events": int(ev_count or 0),
                "wall_sec": round(cap_wall_sec, 3),
                "runs_per_sec": round(len(completed_ids) / max(cap_wall_sec, 0.001), 2),
                "dispatches_per_sec": round(int(dsp_count or 0) / max(cap_wall_sec, 0.001), 2),
                "events_per_sec": round(int(ev_count or 0) / max(cap_wall_sec, 0.001), 2),
                "correctness_assertions": {
                    "all_runs_completed": len(completed_ids) == num_runs,
                    "duplicate_executions_zero": dup_execs == 0,
                    "all_dispatches_result_receipted": all_dispatches_receipted,
                    "all_run_seqs_contiguous": all_run_seqs_contiguous,
                },
            }
        finally:
            for r in runners:
                await r.close()
            for t in runner_tasks:
                t.cancel()
                try:
                    await t
                except asyncio.CancelledError:
                    pass

        return {
            "experiment_b_idempotency_race": exp_b,
            "experiment_c_dispatch_latency": exp_c,
            "experiment_d_multi_runner_capacity": exp_d,
        }
    finally:
        await check_db.close()
        _stop_uvicorn(s1, t1)
        _stop_uvicorn(s2, t2)


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--out",
        default="docs/benchmarks/hardening_capacity_report.json",
        help="Path to write JSON benchmark report",
    )
    args = parser.parse_args()

    mysql_port = _free_port()
    redis_port = _free_port()
    mysql_name, redis_name = _start_docker_infra(mysql_port, redis_port)
    try:
        db_url = f"mysql+asyncmy://relaygate:relaygate_bench_pass@127.0.0.1:{mysql_port}/relaygate"
        redis_url = f"redis://127.0.0.1:{redis_port}/0"

        with tempfile.TemporaryDirectory(prefix="rg_bench_hardening_") as td:
            exp_a = await bench_ack_seq_scaling(db_url)
            exp_bcd = await bench_dual_hub_idempotency_and_scheduling(db_url, redis_url, Path(td))

        report = {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            **_git_metadata(),
            "infra": {"db": "mysql:8.4", "redis": "redis:7-alpine", "hubs": 2},
            "experiment_a_ack_seq_scaling": exp_a,
            **exp_bcd,
        }
        out_path = (ROOT_DIR / args.out).resolve()
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(json.dumps(report, indent=2, ensure_ascii=False))
        print(f"\nSaved benchmark report to {out_path}")
    finally:
        subprocess.run(["docker", "rm", "-f", mysql_name, redis_name], check=False, capture_output=True)


if __name__ == "__main__":
    asyncio.run(main())
