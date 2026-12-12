"""Reproducible A/B benchmarks against real MySQL 8.4 + Redis 7 + Dual-Hub topology.

Run via:
    .venv/bin/python tests/load/bench_ab_comparisons.py
"""
from __future__ import annotations

import argparse
import asyncio
import json
import math
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from sqlalchemy import select, text

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from hub.app import create_app
from hub.config import HubSettings
from hub.db import utcnow
from hub.events import EventRepository, format_sse_cursor
from hub.models import Dispatch, RunEvent, WorkflowRun, WorkflowTemplate
from hub.proxy import issue_dispatch_proxy_token
from hub.proxy_store import TokenReservationResult
from hub.schemas import RunCreateRequest


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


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


def _start_docker_infra(mysql_port: int, redis_port: int) -> tuple[str, str]:
    suffix = uuid.uuid4().hex[:8]
    mysql_name = f"rg-bench-mysql-{suffix}"
    redis_name = f"rg-bench-redis-{suffix}"
    init_sh = str((ROOT_DIR / "deploy/mysql/init.sh").resolve())

    subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--name",
            mysql_name,
            "-p",
            f"127.0.0.1:{mysql_port}:3306",
            "-e",
            "MYSQL_ROOT_PASSWORD=root_bench_pass",
            "-e",
            "MYSQL_DATABASE=relaygate",
            "-e",
            "MYSQL_APP_USER=relaygate",
            "-e",
            "MYSQL_APP_PASSWORD=relaygate_bench_pass",
            "-v",
            f"{init_sh}:/docker-entrypoint-initdb.d/init.sh:ro",
            "mysql:8.4",
        ],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--name",
            redis_name,
            "-p",
            f"127.0.0.1:{redis_port}:6379",
            "redis:7-alpine",
            "redis-server",
            "--save",
            "",
            "--appendonly",
            "no",
        ],
        check=True,
        capture_output=True,
    )

    deadline = time.time() + 90.0
    while time.time() < deadline:
        r_ok = (
            subprocess.run(
                ["docker", "exec", redis_name, "redis-cli", "ping"],
                capture_output=True,
                text=True,
            ).returncode
            == 0
        )
        m_ok = (
            subprocess.run(
                [
                    "docker",
                    "exec",
                    mysql_name,
                    "mysql",
                    "-urelaygate",
                    "-prelaygate_bench_pass",
                    "-e",
                    "SELECT 1",
                    "relaygate",
                ],
                capture_output=True,
                text=True,
            ).returncode
            == 0
        )
        if r_ok and m_ok:
            return mysql_name, redis_name
        time.sleep(1.0)
    raise RuntimeError("MySQL 8.4 / Redis 7 benchmark containers did not become ready in time")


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
        if not self.server.started:
            raise RuntimeError("Mock upstream server failed to start")

    def stop(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=8.0)


def _create_mock_upstream() -> FastAPI:
    upstream = FastAPI()

    @upstream.post("/v1/chat/completions")
    async def chat_completions(request: Request):
        body = await request.json()
        chunks = int(body.get("bench_chunks") or 50)
        delay_ms = float(body.get("bench_delay_ms") if body.get("bench_delay_ms") is not None else 40.0)
        chunk_chars = int(body.get("bench_chunk_chars") or 80)
        text_pad = "x" * max(1, chunk_chars)

        if body.get("stream"):
            async def gen():
                for i in range(chunks):
                    if delay_ms > 0:
                        await asyncio.sleep(delay_ms / 1000.0)
                    payload = {
                        "id": "chatcmpl-bench",
                        "choices": [{"index": 0, "delta": {"content": f"c{i}:{text_pad}"}}],
                    }
                    yield f"data: {json.dumps(payload, separators=(',', ':'))}\n\n"
                yield "data: [DONE]\n\n"

            return StreamingResponse(gen(), media_type="text/event-stream")

        return JSONResponse(
            {"choices": [{"message": {"content": "ok"}}], "usage": {"total_tokens": 10}}
        )

    return upstream


# ---------------------------------------------------------------------------
# Experiment 1: Event Stream Reliability & Latency Trade-off
# ---------------------------------------------------------------------------
async def run_experiment_1(app1: FastAPI, app2: FastAPI, c1: str, c2: str) -> dict[str, Any]:
    ctx1 = app1.state.ctx
    ctx2 = app2.state.ctx
    repo1 = EventRepository(ctx1.db)

    async with httpx.AsyncClient(timeout=30.0) as client:
        resp = await client.post(
            f"{c1}/api/runs",
            json=RunCreateRequest(
                template_name="standard-delivery",
                template_version=1,
                objective="Bench Exp1 Event Reliability",
                draft_harness="mock",
                review_harness="mock",
            ).model_dump(mode="json"),
        )
        assert resp.status_code == 201, resp.text
        run_id = resp.json()["id"]

    # Find initial cursor after run.created so we only track the 500 bench.event items
    async with ctx1.db.session() as session:
        existing_ids = list(
            (
                await session.scalars(
                    select(WorkflowRun.id).where(WorkflowRun.id == run_id)
                )
            ).all()
        )
        assert existing_ids
        existing_events = await repo1.fetch_events_after(session, run_id, 0, limit=100)
        baseline_cursor = max((int(e.run_seq or 0) for e in existing_events), default=0)

        dsp_id = f"dsp_bench1_{uuid.uuid4().hex[:8]}"
        session.add(
            Dispatch(
                id=dsp_id,
                run_id=run_id,
                node_run_id="nr_bench1",
                runner_id="bench-runner-1",
                harness="mock",
                fencing_token=1,
                state="running",
                ack_seq=0,
                max_seq=0,
                created_at=utcnow(),
            )
        )
        await session.commit()

    total_unique = 500
    burst_size = 10
    num_bursts = total_unique // burst_size  # 50 bursts

    # 20% dropped PUBLISH = 100 events: 2 per burst.
    # For 10 bursts (every 5th burst), drop burst-tail seq (offset 9) followed by 0.65s pause
    # so Hub-2's 0.5s DB reconcile scan must recover it (isolated from next PUBLISH).
    tail_pause_bursts = {4, 9, 14, 19, 24, 29, 34, 39, 44, 49}
    drop_seqs: set[int] = set()
    tail_drop_seqs: set[int] = set()
    for b in range(num_bursts):
        base = b * burst_size + 1
        drop_seqs.add(base + 2)
        if b in tail_pause_bursts:
            tail_seq = base + 9
            drop_seqs.add(tail_seq)
            tail_drop_seqs.add(tail_seq)
        else:
            drop_seqs.add(base + 5)

    assert len(drop_seqs) == 100
    assert len(tail_drop_seqs) == 10

    # Track Baseline A: raw Redis Pub/Sub consumer on Hub-2
    pubsub_received_event_ids: list[int] = []
    pubsub_stop = asyncio.Event()

    async def _baseline_pubsub_listener() -> None:
        async with ctx2.event_bus.subscribe_run(run_id) as q:
            while not pubsub_stop.is_set():
                try:
                    msg = await asyncio.wait_for(q.get(), timeout=0.1)
                except asyncio.TimeoutError:
                    continue
                if msg.get("event_type") == "bench.event":
                    pubsub_received_event_ids.append(int(msg["event_id"]))

    # Track Experiment B: real SSE client on Hub-2 with 3 forced reconnects using versioned Last-Event-ID
    sse_received_seqs: list[int] = []
    sse_received_run_seqs: list[int] = []
    sse_seen_set: set[int] = set()
    sse_recv_times: dict[int, float] = {}
    sent_times: dict[int, float] = {}
    disconnect_triggers = {120, 260, 390}
    triggered_disconnects: set[int] = set()
    sse_done = asyncio.Event()

    async def _experiment_b_sse_consumer() -> None:
        cursor = baseline_cursor
        async with httpx.AsyncClient(timeout=30.0) as sse_client:
            while len(sse_seen_set) < total_unique:
                headers = {"Accept": "text/event-stream"}
                if cursor > 0:
                    headers["Last-Event-ID"] = format_sse_cursor(cursor)
                async with sse_client.stream(
                    "GET", f"{c2}/api/runs/{run_id}/events", headers=headers
                ) as stream_resp:
                    assert stream_resp.status_code == 200
                    data_lines: list[str] = []
                    async for line in stream_resp.aiter_lines():
                        if line == "":
                            if data_lines:
                                frame = json.loads("\n".join(data_lines))
                                data_lines.clear()
                                rseq = int(frame["run_seq"])
                                cursor = max(cursor, rseq)
                                if frame.get("event_type") == "bench.event":
                                    bseq = int(frame["payload"]["bench_seq"])
                                    sse_received_seqs.append(bseq)
                                    sse_received_run_seqs.append(rseq)
                                    if bseq not in sse_seen_set:
                                        sse_seen_set.add(bseq)
                                        sse_recv_times[bseq] = time.perf_counter()
                                    if len(sse_seen_set) >= total_unique:
                                        sse_done.set()
                                        return
                                    # Force mid-run SSE disconnect & Last-Event-ID resume
                                    if (
                                        len(sse_seen_set) in disconnect_triggers
                                        and len(sse_seen_set) not in triggered_disconnects
                                    ):
                                        triggered_disconnects.add(len(sse_seen_set))
                                        break
                            continue
                        if line.startswith(":"):
                            continue
                        if line.startswith("data:"):
                            data_lines.append(line[5:].strip())

    # Configure Hub-1 drop predicate mapped by run_seq -> bench_seq
    run_seq_to_bench_seq: dict[int, int] = {}

    def _drop_predicate(_rid: str, rseq: int, etype: str) -> bool:
        if etype != "bench.event":
            return False
        bseq = run_seq_to_bench_seq.get(int(rseq))
        return bseq in drop_seqs

    ctx1.event_bus.drop_next_publish_predicate = _drop_predicate

    pubsub_task = asyncio.create_task(_baseline_pubsub_listener())
    sse_task = asyncio.create_task(_experiment_b_sse_consumer())
    await asyncio.sleep(0.25)  # let both Hub-2 subscriptions attach cleanly

    reconcile_before = ctx2.metrics.get_value("relaygate_sse_reconcile_recovered_events_total")
    raw_duplicate_replays_injected = 0

    try:
        for b in range(num_bursts):
            batch_events = []
            for offset in range(burst_size):
                seq = b * burst_size + offset + 1
                sent_times[seq] = time.perf_counter()
                batch_events.append(
                    {
                        "seq": seq,
                        "event_type": "bench.event",
                        "payload": {"bench_seq": seq},
                    }
                )

            if b in tail_pause_bursts:
                head_events = batch_events[:-1]
                tail_events = batch_events[-1:]
                async with ctx1.db.session() as session:
                    newly_head, _ = await repo1.ingest_runner_events(
                        session,
                        dispatch_id=dsp_id,
                        run_id=run_id,
                        node_id="nr_bench1",
                        fencing_token=1,
                        events=head_events,
                    )
                for ev in newly_head:
                    bseq = int(ev.payload_json["bench_seq"])
                    rseq = int(ev.run_seq or ev.event_id)
                    run_seq_to_bench_seq[rseq] = bseq
                    await ctx1.event_bus.publish_run_event(run_id, rseq, ev.event_type)

                # Wait briefly so Hub-2 processes head_events before tail_events commits
                await asyncio.sleep(0.03)
                # Update sent_times for tail event at actual tail ingest moment
                tail_seq = int(tail_events[0]["seq"])
                sent_times[tail_seq] = time.perf_counter()
                async with ctx1.db.session() as session:
                    newly_tail, _ = await repo1.ingest_runner_events(
                        session,
                        dispatch_id=dsp_id,
                        run_id=run_id,
                        node_id="nr_bench1",
                        fencing_token=1,
                        events=tail_events,
                    )
                for ev in newly_tail:
                    bseq = int(ev.payload_json["bench_seq"])
                    rseq = int(ev.run_seq or ev.event_id)
                    run_seq_to_bench_seq[rseq] = bseq
                    await ctx1.event_bus.publish_run_event(run_id, rseq, ev.event_type)
            else:
                async with ctx1.db.session() as session:
                    newly_inserted, _ = await repo1.ingest_runner_events(
                        session,
                        dispatch_id=dsp_id,
                        run_id=run_id,
                        node_id="nr_bench1",
                        fencing_token=1,
                        events=batch_events,
                    )

                for ev in newly_inserted:
                    bseq = int(ev.payload_json["bench_seq"])
                    rseq = int(ev.run_seq or ev.event_id)
                    run_seq_to_bench_seq[rseq] = bseq
                    await ctx1.event_bus.publish_run_event(run_id, rseq, ev.event_type)

            # Inject 15% duplicate replays (every 2nd burst, replay 3 prior events -> 25 * 3 = 75 duplicates)
            if b % 2 == 1:
                dup_slice = batch_events[:3]
                raw_duplicate_replays_injected += len(dup_slice)
                async with ctx1.db.session() as session:
                    dup_inserted, _ = await repo1.ingest_runner_events(
                        session,
                        dispatch_id=dsp_id,
                        run_id=run_id,
                        node_id="nr_bench1",
                        fencing_token=1,
                        events=dup_slice,
                    )
                assert dup_inserted == [], "Expected (dispatch_id, seq) dedup to suppress duplicates"

            if b in tail_pause_bursts:
                await asyncio.sleep(0.65)  # > 0.5s sse_reconcile_interval_sec
            else:
                await asyncio.sleep(0.005)

        await asyncio.wait_for(sse_done.wait(), timeout=20.0)
        await asyncio.sleep(0.2)
    finally:
        ctx1.event_bus.drop_next_publish_predicate = None
        pubsub_stop.set()
        await asyncio.gather(pubsub_task, sse_task, return_exceptions=True)

    reconcile_after = ctx2.metrics.get_value("relaygate_sse_reconcile_recovered_events_total")

    # Separate latency into Pub/Sub fast-path (non-dropped, not at forced SSE reconnect) vs tail-drop DB reconcile
    fast_path_lat_ms: list[float] = []
    tail_reconcile_lat_ms: list[float] = []
    for seq in range(1, total_unique + 1):
        if seq not in sse_recv_times or seq not in sent_times:
            continue
        lat_ms = (sse_recv_times[seq] - sent_times[seq]) * 1000.0
        if seq in tail_drop_seqs:
            tail_reconcile_lat_ms.append(lat_ms)
        elif seq not in drop_seqs and seq not in {120, 121, 260, 261, 390, 391}:
            fast_path_lat_ms.append(lat_ms)

    pubsub_unique_count = len(set(pubsub_received_event_ids))
    pubsub_lost = total_unique - pubsub_unique_count
    sse_unique_count = len(sse_seen_set)
    sse_lost = total_unique - sse_unique_count
    sse_duplicates = len(sse_received_seqs) - sse_unique_count
    async with ctx2.db.session() as session:
        db_bench_run_seqs = list(
            (
                await session.scalars(
                    select(RunEvent.run_seq)
                    .where(
                        RunEvent.run_id == run_id,
                        RunEvent.is_stale.is_(False),
                        RunEvent.event_type == "bench.event",
                    )
                    .order_by(RunEvent.run_seq.asc())
                )
            ).all()
        )
    exact_db_order_match = sse_received_run_seqs == [int(x or 0) for x in db_bench_run_seqs]
    assert sse_lost == 0 and sse_duplicates == 0 and exact_db_order_match

    # Concurrent dual-writer sub-check: 2 concurrent writers on the same run + 25% publish drops + SSE reconnect
    async with httpx.AsyncClient(timeout=20.0) as client:
        conc_run_id = (
            await client.post(
                f"{c1}/api/runs",
                json={"objective": "Bench 1B concurrent writers", "draft_harness": "mock", "review_harness": "mock"},
            )
        ).json()["id"]
    conc_total = 1 + 120  # run.created + 60 writerA + 60 writerB
    conc_sse: list[int] = []
    conc_done = asyncio.Event()
    conc_drops = 0

    def _conc_drop(_rid: str, rseq: int, etype: str) -> bool:
        nonlocal conc_drops
        if _rid == conc_run_id and etype != "run.created" and int(rseq) % 4 == 0:
            conc_drops += 1
            return True
        return False

    ctx1.event_bus.drop_next_publish_predicate = _conc_drop

    async def _conc_sse_reader() -> None:
        cursor = 0
        reconnected = False
        async with httpx.AsyncClient(timeout=20.0) as sc:
            while len(conc_sse) < conc_total:
                hdrs = {"Accept": "text/event-stream"}
                if cursor > 0:
                    hdrs["Last-Event-ID"] = format_sse_cursor(cursor)
                async with sc.stream("GET", f"{c2}/api/runs/{conc_run_id}/events", headers=hdrs) as sr:
                    assert sr.status_code == 200
                    dlines: list[str] = []
                    async for ln in sr.aiter_lines():
                        if ln == "":
                            if dlines:
                                fr = json.loads("\n".join(dlines))
                                dlines.clear()
                                rseq = int(fr["run_seq"])
                                conc_sse.append(rseq)
                                cursor = max(cursor, rseq)
                                if len(conc_sse) >= conc_total:
                                    conc_done.set()
                                    return
                                if len(conc_sse) == 55 and not reconnected:
                                    reconnected = True
                                    break
                            continue
                        if ln.startswith("data:"):
                            dlines.append(ln[5:].strip())

    conc_sse_task = asyncio.create_task(_conc_sse_reader())
    await asyncio.sleep(0.15)

    async def _conc_writer(tag: str, count: int) -> None:
        dsp = f"dsp_conc_{tag}_{uuid.uuid4().hex[:6]}"
        async with ctx1.db.session() as s:
            s.add(
                Dispatch(
                    id=dsp,
                    run_id=conc_run_id,
                    node_run_id=f"nr_{tag}",
                    runner_id="bench-runner-1",
                    harness="mock",
                    fencing_token=1,
                    state="running",
                    ack_seq=0,
                    max_seq=0,
                    created_at=utcnow(),
                )
            )
            await s.commit()
        for b_start in range(1, count + 1, 5):
            batch = [
                {"seq": s_idx, "event_type": "bench.conc", "payload": {"w": tag, "s": s_idx}}
                for s_idx in range(b_start, min(count + 1, b_start + 5))
            ]
            async with ctx1.db.session() as s:
                evs, _ = await repo1.ingest_runner_events(
                    s,
                    dispatch_id=dsp,
                    run_id=conc_run_id,
                    node_id=f"nr_{tag}",
                    fencing_token=1,
                    events=batch,
                )
            for ev in evs:
                await ctx1.event_bus.publish_run_event(conc_run_id, int(ev.run_seq or 0), ev.event_type)

    try:
        t_conc0 = time.perf_counter()
        await asyncio.gather(_conc_writer("A", 60), _conc_writer("B", 60))
        await asyncio.wait_for(conc_done.wait(), timeout=15.0)
        conc_wall_ms = round((time.perf_counter() - t_conc0) * 1000.0, 2)
        await conc_sse_task
    finally:
        ctx1.event_bus.drop_next_publish_predicate = None

    async with ctx2.db.session() as s:
        conc_db_seqs = list(
            (
                await s.scalars(
                    select(RunEvent.run_seq)
                    .where(RunEvent.run_id == conc_run_id, RunEvent.is_stale.is_(False))
                    .order_by(RunEvent.run_seq.asc())
                )
            ).all()
        )
    conc_exact_match = conc_sse == [int(x or 0) for x in conc_db_seqs] == list(range(1, conc_total + 1))
    assert conc_exact_match

    return {
        "total_unique_events": total_unique,
        "injected_duplicate_replays": raw_duplicate_replays_injected,
        "injected_dropped_publishes": len(drop_seqs),
        "forced_sse_reconnects": len(triggered_disconnects),
        "correctness_assertions": {
            "exact_db_order_match": exact_db_order_match,
            "zero_loss_zero_duplicates": sse_lost == 0 and sse_duplicates == 0,
            "concurrent_dual_writers_events": conc_total,
            "concurrent_dual_writers_dropped_publishes": conc_drops,
            "concurrent_dual_writers_exact_match": conc_exact_match,
            "concurrent_dual_writers_wall_ms": conc_wall_ms,
        },
        "baseline_pure_pubsub": {
            "unique_received": pubsub_unique_count,
            "lost_events": pubsub_lost,
            "loss_rate_pct": round((pubsub_lost / total_unique) * 100.0, 2),
            "unfiltered_duplicate_rate_pct": round(
                (raw_duplicate_replays_injected / total_unique) * 100.0, 2
            ),
        },
        "relaygate_two_stage": {
            "unique_received": sse_unique_count,
            "lost_events": sse_lost,
            "loss_rate_pct": round((sse_lost / total_unique) * 100.0, 2),
            "duplicate_events_delivered": sse_duplicates,
            "sse_reconcile_recovered_events_metric": int(reconcile_after - reconcile_before),
            "pubsub_fast_path_latency_ms": _stats(fast_path_lat_ms),
            "tail_drop_reconcile_latency_ms": _stats(tail_reconcile_lat_ms),
            "reconcile_interval_sec_used": 0.5,
            "default_reconcile_interval_sec": 5.0,
        },
    }


# ---------------------------------------------------------------------------
# Experiment 2: Streaming Model Proxy — Mid-Stream Revocation & Chunk Overhead
# ---------------------------------------------------------------------------
async def run_experiment_2(app1: FastAPI, app2: FastAPI, c1: str, c2: str) -> dict[str, Any]:
    ctx1 = app1.state.ctx
    ctx2 = app2.state.ctx

    # Part 2A: Stop-Loss (20 trials, 50 chunks * 40ms = ~2000ms total stream)
    total_chunks = 50
    delay_ms = 40.0
    stop_latencies_ms: list[float] = []
    chunks_received_list: list[int] = []
    chunks_after_revoke_list: list[int] = []
    post_revoke_401_ok = 0
    trials_2a = 20

    async with httpx.AsyncClient(timeout=30.0) as client:
        for t in range(trials_2a):
            dsp_id = f"dsp_2a_{t}_{uuid.uuid4().hex[:6]}"
            tok = await issue_dispatch_proxy_token(
                ctx1,
                dispatch_id=dsp_id,
                run_id="run_bench_2a",
                node_id="node_bench_2a",
                max_tokens=100_000,
                max_requests=10,
            )

            chunks_seen = 0
            revoke_t0 = 0.0
            revoked_event = asyncio.Event()

            async def _revoke_on_3rd_chunk(d_id: str) -> None:
                nonlocal revoke_t0
                while chunks_seen < 3:
                    await asyncio.sleep(0.005)
                revoke_t0 = time.perf_counter()
                r = await client.post(f"{c1}/api/dispatches/{d_id}/revoke-token")
                assert r.status_code == 200
                revoked_event.set()

            rev_task = asyncio.create_task(_revoke_on_3rd_chunk(dsp_id))
            async with client.stream(
                "POST",
                f"{c2}/proxy/v1/chat/completions",
                headers={"Authorization": f"Bearer {tok}"},
                json={
                    "messages": [{"role": "user", "content": "bench 2a"}],
                    "stream": True,
                    "bench_chunks": total_chunks,
                    "bench_delay_ms": delay_ms,
                    "bench_chunk_chars": 80,
                },
            ) as resp:
                assert resp.status_code == 200
                async for line in resp.aiter_lines():
                    if line.startswith("data: ") and "c" in line:
                        chunks_seen += 1
            t_end = time.perf_counter()
            await rev_task
            assert revoked_event.is_set()

            stop_latencies_ms.append((t_end - revoke_t0) * 1000.0)
            chunks_received_list.append(chunks_seen)
            chunks_after_revoke_list.append(max(0, chunks_seen - 3))

            after_resp = await client.post(
                f"{c2}/proxy/v1/chat/completions",
                headers={"Authorization": f"Bearer {tok}"},
                json={"messages": [{"role": "user", "content": "after"}], "stream": False},
            )
            if after_resp.status_code == 401:
                post_revoke_401_ok += 1

        avg_chunks = statistics.fmean(chunks_received_list)
        remaining_after_trigger = total_chunks - 3
        prevented_pct = ((total_chunks - avg_chunks) / remaining_after_trigger) * 100.0

        # Part 2B: Per-Chunk Redis Lua Overhead (20 trials x 100 chunks, 0ms upstream delay)
        trials_2b = 20
        chunks_2b = 100
        tok_2b = await issue_dispatch_proxy_token(
            ctx1,
            dispatch_id=f"dsp_2b_{uuid.uuid4().hex[:6]}",
            run_id="run_bench_2b",
            node_id="node_bench_2b",
            max_tokens=5_000_000,
            max_requests=200,
        )

        async def _run_fast_streams(n_trials: int) -> list[float]:
            durations_ms: list[float] = []
            for idx in range(n_trials + 2):  # 2 warmup + n_trials measured
                t0 = time.perf_counter()
                cnt = 0
                async with client.stream(
                    "POST",
                    f"{c2}/proxy/v1/chat/completions",
                    headers={"Authorization": f"Bearer {tok_2b}"},
                    json={
                        "messages": [{"role": "user", "content": "bench 2b"}],
                        "stream": True,
                        "bench_chunks": chunks_2b,
                        "bench_delay_ms": 0.0,
                        "bench_chunk_chars": 60,
                    },
                ) as resp:
                    assert resp.status_code == 200
                    async for line in resp.aiter_lines():
                        if line.startswith("data: ") and "c" in line:
                            cnt += 1
                assert cnt == chunks_2b
                if idx >= 2:
                    durations_ms.append((time.perf_counter() - t0) * 1000.0)
            return durations_ms

        with_lua_ms = await _run_fast_streams(trials_2b)

        orig_check_stream_alive = ctx2.proxy_store.check_stream_alive

        async def _noop_check_stream_alive(token_hash: str, pending_est_tokens: int):
            return TokenReservationResult(ok=True, code="OK")

        ctx2.proxy_store.check_stream_alive = _noop_check_stream_alive  # type: ignore[method-assign]
        try:
            without_lua_ms = await _run_fast_streams(trials_2b)
        finally:
            ctx2.proxy_store.check_stream_alive = orig_check_stream_alive  # type: ignore[method-assign]

    with_per_chunk = statistics.fmean(with_lua_ms) / chunks_2b
    without_per_chunk = statistics.fmean(without_lua_ms) / chunks_2b
    overhead_per_chunk = with_per_chunk - without_per_chunk

    return {
        "part_2a_stop_loss": {
            "trials": trials_2a,
            "stream_total_chunks": total_chunks,
            "chunk_interval_ms": delay_ms,
            "baseline_post_settlement": {
                "chunks_received": total_chunks,
                "stop_wait_ms": total_chunks * delay_ms,
            },
            "relaygate_mid_stream_revoke": {
                "stop_latency_ms": _stats(stop_latencies_ms),
                "chunks_received": _stats([float(x) for x in chunks_received_list]),
                "chunks_after_revoke": _stats([float(x) for x in chunks_after_revoke_list]),
                "remaining_chunks_prevented_pct": round(prevented_pct, 2),
                "post_revoke_401_verified": f"{post_revoke_401_ok}/{trials_2a}",
            },
        },
        "part_2b_per_chunk_overhead": {
            "trials": trials_2b,
            "chunks_per_stream": chunks_2b,
            "total_chunks_measured": trials_2b * chunks_2b,
            "without_per_chunk_lua_stream_ms": _stats(without_lua_ms),
            "with_per_chunk_lua_stream_ms": _stats(with_lua_ms),
            "without_ms_per_chunk": round(without_per_chunk, 4),
            "with_ms_per_chunk": round(with_per_chunk, 4),
            "overhead_ms_per_chunk": round(overhead_per_chunk, 4),
        },
    }


# ---------------------------------------------------------------------------
# Experiment 3: MySQL 8.4 Scale Benchmark (10k runs, 40k nodes, 500k events)
# ---------------------------------------------------------------------------
async def run_experiment_3(app1: FastAPI, c1: str) -> dict[str, Any]:
    ctx1 = app1.state.ctx
    num_runs = 10_000
    nodes_per_run = 4
    events_per_run = 50
    batch_size = 5_000

    async with ctx1.db.session() as session:
        tpl = await session.scalar(
            select(WorkflowTemplate).where(WorkflowTemplate.name == "standard-delivery")
        )
        assert tpl is not None
        tpl_id = tpl.id

    t_insert_start = time.perf_counter()
    now_str = utcnow().strftime("%Y-%m-%d %H:%M:%S")
    base_ts = datetime(2026, 12, 1, 0, 0, 0)

    async with ctx1.db.engine.connect() as conn:
        # 1. Insert 10,000 workflow_runs with strictly monotonic created_at
        for start in range(0, num_runs, batch_size):
            end = min(num_runs, start + batch_size)
            vals = []
            for i in range(start, end):
                rid = f"run_scale_{i:06d}"
                ts = (base_ts + timedelta(seconds=i)).strftime("%Y-%m-%d %H:%M:%S")
                vals.append(
                    f"('{rid}','default','{tpl_id}','standard-delivery',1,'scale obj {i}','[]','/tmp/ws/{rid}','succeeded',0,3,'{{}}','','{ts}','{ts}','{ts}')"
                )
            sql = (
                "INSERT INTO workflow_runs "
                "(id,tenant_id,template_id,template_name,template_version,objective,acceptance_criteria_json,workspace_dir,state,rework_round,max_rework_rounds,harness_overrides_json,error,created_at,updated_at,completed_at) "
                "VALUES " + ",".join(vals)
            )
            await conn.exec_driver_sql(sql)
            await conn.commit()

        # 2. Insert 40,000 node_runs (4 per run)
        node_keys = ["draft", "verify", "review", "signoff"]
        node_types = ["agent", "verify", "review", "approval"]
        nr_rows: list[str] = []
        for i in range(num_runs):
            rid = f"run_scale_{i:06d}"
            for k_idx, (nkey, ntype) in enumerate(zip(node_keys, node_types)):
                nid = f"nr_scale_{i:06d}_{k_idx}"
                nr_rows.append(
                    f"('{nid}','{rid}','{nkey}','{ntype}','{nkey}','.','mock','succeeded',1,1,NULL,NULL,NULL,NULL,NULL,NULL,NULL,'','{now_str}','{now_str}','{now_str}')"
                )
                if len(nr_rows) >= batch_size:
                    sql = (
                        "INSERT INTO node_runs "
                        "(id,run_id,node_key,node_type,name,workdir_subdir,harness,state,attempt,fencing_token,active_dispatch_id,lease_owner,lease_expires_at,handoff_in_json,output_json,review_verdict_json,verify_results_json,error,started_at,completed_at,updated_at) "
                        "VALUES " + ",".join(nr_rows)
                    )
                    await conn.exec_driver_sql(sql)
                    await conn.commit()
                    nr_rows.clear()
        if nr_rows:
            sql = (
                "INSERT INTO node_runs "
                "(id,run_id,node_key,node_type,name,workdir_subdir,harness,state,attempt,fencing_token,active_dispatch_id,lease_owner,lease_expires_at,handoff_in_json,output_json,review_verdict_json,verify_results_json,error,started_at,completed_at,updated_at) "
                "VALUES " + ",".join(nr_rows)
            )
            await conn.exec_driver_sql(sql)
            await conn.commit()

        # 3. Insert 500,000 run_events (50 per run) with contiguous per-run run_seq
        ev_rows: list[str] = []
        for i in range(num_runs):
            rid = f"run_scale_{i:06d}"
            dsp = f"dsp_scale_{i:06d}"
            for s in range(1, events_per_run + 1):
                ev_rows.append(
                    f"('{rid}',{s},'nr_scale_{i:06d}_0','{dsp}',1,{s},'node.output','{{\"s\":{s}}}',0,'{now_str}')"
                )
                if len(ev_rows) >= batch_size:
                    sql = (
                        "INSERT INTO run_events "
                        "(run_id,run_seq,node_id,dispatch_id,fencing_token,seq,event_type,payload_json,is_stale,created_at) "
                        "VALUES " + ",".join(ev_rows)
                    )
                    await conn.exec_driver_sql(sql)
                    await conn.commit()
                    ev_rows.clear()
        if ev_rows:
            sql = (
                "INSERT INTO run_events "
                "(run_id,run_seq,node_id,dispatch_id,fencing_token,seq,event_type,payload_json,is_stale,created_at) "
                "VALUES " + ",".join(ev_rows)
            )
            await conn.exec_driver_sql(sql)
            await conn.commit()

        await conn.execute(text("ANALYZE TABLE workflow_runs, node_runs, run_events"))
        await conn.commit()

        insert_elapsed_sec = round(time.perf_counter() - t_insert_start, 2)

        # Verify row counts
        cnt_runs = (await conn.execute(text("SELECT COUNT(*) FROM workflow_runs"))).scalar_one()
        cnt_nodes = (await conn.execute(text("SELECT COUNT(*) FROM node_runs"))).scalar_one()
        cnt_events = (await conn.execute(text("SELECT COUNT(*) FROM run_events"))).scalar_one()

        target_run_id = "run_scale_005000"
        cursor_rseq = 26  # resume halfway through the 50-event run -> expects 24 rows (27..50)

        # 3A: EXPLAIN & Timed SSE Resume Query (Indexed vs IGNORE INDEX full table scan)
        q_sse_idx = text(
            "SELECT event_id, run_id, run_seq, node_id, dispatch_id, fencing_token, seq, event_type, payload_json, is_stale, created_at "
            "FROM run_events "
            "WHERE run_id = :rid AND is_stale = 0 AND run_seq > :rseq "
            "ORDER BY run_seq ASC LIMIT 500"
        )
        q_sse_scan = text(
            "SELECT event_id, run_id, run_seq, node_id, dispatch_id, fencing_token, seq, event_type, payload_json, is_stale, created_at "
            "FROM run_events IGNORE INDEX (ix_run_events_sse, uq_run_events_run_seq) "
            "WHERE run_id = :rid AND is_stale = 0 AND run_seq > :rseq "
            "ORDER BY run_seq ASC LIMIT 500"
        )

        exp_idx = (
            await conn.execute(
                text(
                    "EXPLAIN SELECT event_id, run_id, run_seq, node_id, dispatch_id, fencing_token, seq, event_type, payload_json, is_stale, created_at "
                    "FROM run_events WHERE run_id = :rid AND is_stale = 0 AND run_seq > :rseq ORDER BY run_seq ASC LIMIT 500"
                ),
                {"rid": target_run_id, "rseq": cursor_rseq},
            )
        ).mappings().first()
        exp_scan = (
            await conn.execute(
                text(
                    "EXPLAIN SELECT event_id, run_id, run_seq, node_id, dispatch_id, fencing_token, seq, event_type, payload_json, is_stale, created_at "
                    "FROM run_events IGNORE INDEX (ix_run_events_sse, uq_run_events_run_seq) WHERE run_id = :rid AND is_stale = 0 AND run_seq > :rseq ORDER BY run_seq ASC LIMIT 500"
                ),
                {"rid": target_run_id, "rseq": cursor_rseq},
            )
        ).mappings().first()

        for _ in range(3):
            (await conn.execute(q_sse_idx, {"rid": target_run_id, "rseq": cursor_rseq})).all()
            (await conn.execute(q_sse_scan, {"rid": target_run_id, "rseq": cursor_rseq})).all()

        sse_idx_ms: list[float] = []
        sse_scan_ms: list[float] = []
        for _ in range(30):
            t0 = time.perf_counter()
            rows_i = (await conn.execute(q_sse_idx, {"rid": target_run_id, "rseq": cursor_rseq})).all()
            sse_idx_ms.append((time.perf_counter() - t0) * 1000.0)
            assert len(rows_i) == 24

            t0 = time.perf_counter()
            rows_s = (await conn.execute(q_sse_scan, {"rid": target_run_id, "rseq": cursor_rseq})).all()
            sse_scan_ms.append((time.perf_counter() - t0) * 1000.0)
            assert len(rows_s) == 24

        # 3B: Run List Page Query (limit=50): Batch (3 SQLs) vs N+1 (101 SQLs)
        q_runs_page = text(
            "SELECT id, template_id, state, objective, created_at FROM workflow_runs "
            "ORDER BY created_at DESC LIMIT 50 OFFSET 0"
        )

        async def _run_list_n_plus_1() -> int:
            runs = (await conn.execute(q_runs_page)).mappings().all()
            total_nodes = 0
            for r in runs:
                _tpl = (
                    await conn.execute(
                        text("SELECT id, definition_json FROM workflow_templates WHERE id = :tid"),
                        {"tid": r["template_id"]},
                    )
                ).all()
                nodes = (
                    await conn.execute(
                        text("SELECT id, node_key, state FROM node_runs WHERE run_id = :rid"),
                        {"rid": r["id"]},
                    )
                ).all()
                total_nodes += len(nodes)
            return total_nodes

        async def _run_list_batch() -> int:
            runs = (await conn.execute(q_runs_page)).mappings().all()
            run_ids = [r["id"] for r in runs]
            tpl_ids = list({r["template_id"] for r in runs})
            tpl_placeholders = ",".join(f":t{idx}" for idx in range(len(tpl_ids)))
            tpl_params = {f"t{idx}": val for idx, val in enumerate(tpl_ids)}
            _tpls = (
                await conn.execute(
                    text(f"SELECT id, definition_json FROM workflow_templates WHERE id IN ({tpl_placeholders})"),
                    tpl_params,
                )
            ).all()
            run_placeholders = ",".join(f":r{idx}" for idx in range(len(run_ids)))
            run_params = {f"r{idx}": val for idx, val in enumerate(run_ids)}
            nodes = (
                await conn.execute(
                    text(f"SELECT id, run_id, node_key, state FROM node_runs WHERE run_id IN ({run_placeholders})"),
                    run_params,
                )
            ).all()
            return len(nodes)

        for _ in range(3):
            await _run_list_n_plus_1()
            await _run_list_batch()

        n1_ms: list[float] = []
        batch_ms: list[float] = []
        for _ in range(30):
            t0 = time.perf_counter()
            c_n1 = await _run_list_n_plus_1()
            n1_ms.append((time.perf_counter() - t0) * 1000.0)

            t0 = time.perf_counter()
            c_b = await _run_list_batch()
            batch_ms.append((time.perf_counter() - t0) * 1000.0)
            assert c_n1 == c_b == 50 * nodes_per_run

        # 3C: Deep Pagination Degradation (OFFSET 0 vs OFFSET 9000 vs Keyset Cursor on tenant+created_at)
        q_page_off0 = text(
            "SELECT id, created_at FROM workflow_runs "
            "WHERE tenant_id = 'default' ORDER BY created_at DESC LIMIT 50 OFFSET 0"
        )
        q_page_off9000 = text(
            "SELECT id, created_at FROM workflow_runs "
            "WHERE tenant_id = 'default' ORDER BY created_at DESC LIMIT 50 OFFSET 9000"
        )
        deep_cursor_ts = (base_ts + timedelta(seconds=999)).strftime("%Y-%m-%d %H:%M:%S")
        q_page_keyset = text(
            "SELECT id, created_at FROM workflow_runs "
            "WHERE tenant_id = 'default' AND created_at < :cursor_ts "
            "ORDER BY created_at DESC LIMIT 50"
        )
        for _ in range(3):
            (await conn.execute(q_page_off0)).all()
            (await conn.execute(q_page_off9000)).all()
            (await conn.execute(q_page_keyset, {"cursor_ts": deep_cursor_ts})).all()

        off0_ms: list[float] = []
        off9000_ms: list[float] = []
        keyset_ms: list[float] = []
        for _ in range(30):
            t0 = time.perf_counter()
            r0 = (await conn.execute(q_page_off0)).all()
            off0_ms.append((time.perf_counter() - t0) * 1000.0)
            assert len(r0) == 50

            t0 = time.perf_counter()
            r9k = (await conn.execute(q_page_off9000)).all()
            off9000_ms.append((time.perf_counter() - t0) * 1000.0)
            assert len(r9k) == 50

            t0 = time.perf_counter()
            rk = (await conn.execute(q_page_keyset, {"cursor_ts": deep_cursor_ts})).all()
            keyset_ms.append((time.perf_counter() - t0) * 1000.0)
            assert len(rk) == 50

    # 3D: End-to-End FastAPI HTTP GET /api/runs on 10,000-run table (offset=0 vs offset=9000)
    http_off0_ms: list[float] = []
    http_off9000_ms: list[float] = []
    async with httpx.AsyncClient(timeout=20.0) as client:
        for _ in range(3):
            r = await client.get(f"{c1}/api/runs?limit=50&offset=0")
            assert r.status_code == 200 and len(r.json()) == 50
            r = await client.get(f"{c1}/api/runs?limit=50&offset=9000")
            assert r.status_code == 200 and len(r.json()) == 50
        for _ in range(20):
            t0 = time.perf_counter()
            r = await client.get(f"{c1}/api/runs?limit=50&offset=0")
            http_off0_ms.append((time.perf_counter() - t0) * 1000.0)
            assert r.status_code == 200 and len(r.json()) == 50

            t0 = time.perf_counter()
            r = await client.get(f"{c1}/api/runs?limit=50&offset=9000")
            http_off9000_ms.append((time.perf_counter() - t0) * 1000.0)
            assert r.status_code == 200 and len(r.json()) == 50

    return {
        "dataset": {
            "workflow_runs": int(cnt_runs),
            "node_runs": int(cnt_nodes),
            "run_events": int(cnt_events),
            "bulk_insert_elapsed_sec": insert_elapsed_sec,
        },
        "sse_resume_query": {
            "explain_indexed": {
                "type": exp_idx["type"] if exp_idx else None,
                "key": exp_idx["key"] if exp_idx else None,
                "rows": int(exp_idx["rows"]) if exp_idx and exp_idx["rows"] is not None else None,
            },
            "explain_no_index_scan": {
                "type": exp_scan["type"] if exp_scan else None,
                "key": exp_scan["key"] if exp_scan else None,
                "rows": int(exp_scan["rows"]) if exp_scan and exp_scan["rows"] is not None else None,
            },
            "no_index_scan_ms": _stats(sse_scan_ms),
            "composite_index_ms": _stats(sse_idx_ms),
            "p95_speedup_x": round(_percentile(sse_scan_ms, 95) / max(0.001, _percentile(sse_idx_ms, 95)), 1),
        },
        "run_list_page_50": {
            "naive_n_plus_1_sqls": 101,
            "batch_sqls": 3,
            "naive_n_plus_1_ms": _stats(n1_ms),
            "batch_ms": _stats(batch_ms),
            "p95_speedup_x": round(_percentile(n1_ms, 95) / max(0.001, _percentile(batch_ms, 95)), 1),
        },
        "deep_pagination_10k_runs": {
            "sql_offset_0_ms": _stats(off0_ms),
            "sql_offset_9000_ms": _stats(off9000_ms),
            "sql_keyset_cursor_ms": _stats(keyset_ms),
            "http_api_runs_offset_0_ms": _stats(http_off0_ms),
            "http_api_runs_offset_9000_ms": _stats(http_off9000_ms),
        },
    }


# ---------------------------------------------------------------------------
# Experiment 2C: Redis Outage Fail-Closed Verification (stops Redis container)
# ---------------------------------------------------------------------------
async def run_experiment_2c_redis_fail_closed(
    app1: FastAPI, c2: str, redis_ctr: str
) -> dict[str, Any]:
    tok = await issue_dispatch_proxy_token(
        app1.state.ctx,
        dispatch_id=f"dsp_2c_{uuid.uuid4().hex[:6]}",
        run_id="run_bench_2c",
        node_id="node_bench_2c",
        max_tokens=10_000,
        max_requests=10,
    )
    subprocess.run(["docker", "stop", redis_ctr], check=True, capture_output=True)
    async with httpx.AsyncClient(timeout=10.0) as client:
        r_proxy = await client.post(
            f"{c2}/proxy/v1/chat/completions",
            headers={"Authorization": f"Bearer {tok}"},
            json={"messages": [{"role": "user", "content": "redis down"}], "stream": False},
        )
        r_ready = await client.get(f"{c2}/readyz")
    return {
        "proxy_status_code": r_proxy.status_code,
        "proxy_error_code": r_proxy.json().get("error", {}).get("code"),
        "readyz_status_code": r_ready.status_code,
        "readyz_status": r_ready.json().get("status"),
        "readyz_redis_component": r_ready.json().get("components", {}).get("redis"),
    }


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--out",
        default="",
        help="Optional path to save JSON benchmark report",
    )
    args = parser.parse_args()

    mysql_port = _free_port()
    redis_port = _free_port()
    up_port = _free_port()
    hub1_port = _free_port()
    hub2_port = _free_port()

    mysql_ctr, redis_ctr = _start_docker_infra(mysql_port, redis_port)
    up_srv = _LiveServer(_create_mock_upstream(), up_port)
    up_srv.start()

    tmp_dir = tempfile.mkdtemp(prefix="rg_bench_")
    db_url = f"mysql+asyncmy://relaygate:relaygate_bench_pass@127.0.0.1:{mysql_port}/relaygate"
    redis_url = f"redis://127.0.0.1:{redis_port}/0"

    app1 = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="bench-hub-1",
            workspace_root=tmp_dir,
            poll_interval_sec=10.0,
            sse_reconcile_interval_sec=0.5,
            upstream_openai_base_url=f"http://127.0.0.1:{up_port}/v1",
            upstream_openai_api_key="sk-bench",
            log_level="WARNING",
        )
    )
    app2 = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="bench-hub-2",
            workspace_root=tmp_dir,
            poll_interval_sec=10.0,
            sse_reconcile_interval_sec=0.5,
            upstream_openai_base_url=f"http://127.0.0.1:{up_port}/v1",
            upstream_openai_api_key="sk-bench",
            log_level="WARNING",
        )
    )

    srv1 = uvicorn.Server(uvicorn.Config(app1, host="127.0.0.1", port=hub1_port, log_level="error"))
    srv2 = uvicorn.Server(uvicorn.Config(app2, host="127.0.0.1", port=hub2_port, log_level="error"))
    srv1_task = asyncio.create_task(srv1.serve())
    srv2_task = asyncio.create_task(srv2.serve())

    try:
        deadline = time.time() + 20.0
        while (not srv1.started or not srv2.started) and time.time() < deadline:
            await asyncio.sleep(0.02)
        if not (srv1.started and srv2.started):
            raise RuntimeError("Hub servers failed to start")

        c1 = f"http://127.0.0.1:{hub1_port}"
        c2 = f"http://127.0.0.1:{hub2_port}"

        print("Running Experiment 1: Event Stream Reliability & Latency Trade-off...")
        exp1 = await run_experiment_1(app1, app2, c1, c2)

        print("Running Experiment 2: Mid-Stream Revocation & Per-Chunk Redis Lua Overhead...")
        exp2 = await run_experiment_2(app1, app2, c1, c2)

        print("Running Experiment 3: MySQL 8.4 Scale Benchmark (10k runs / 500k events)...")
        exp3 = await run_experiment_3(app1, c1)

        print("Running Experiment 2C: Redis Outage Fail-Closed Check...")
        exp2c = await run_experiment_2c_redis_fail_closed(app1, c2, redis_ctr)
        exp2["part_2c_redis_fail_closed"] = exp2c

        git_sha = "unknown"
        git_dirty = False
        try:
            git_sha = subprocess.check_output(
                ["git", "rev-parse", "--short=12", "HEAD"], cwd=ROOT_DIR, text=True
            ).strip()
            git_dirty = bool(
                subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT_DIR, text=True).strip()
            )
        except Exception:
            pass
        results = {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "git_commit": git_sha,
            "git_dirty": git_dirty,
            "environment": {
                "mysql": "mysql:8.4 (Docker)",
                "redis": "redis:7-alpine (Docker)",
                "hubs": "2x FastAPI/uvicorn (bench-hub-1, bench-hub-2)",
                "upstream": "local FastAPI mock SSE upstream",
            },
            "experiment_1_event_stream": exp1,
            "experiment_2_proxy_revocation": exp2,
            "experiment_3_mysql_scale": exp3,
        }
        if args.out:
            out_path = (ROOT_DIR / args.out).resolve()
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(json.dumps(results, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
            print(f"Saved report to {out_path}")
        print("\n=== BENCHMARK_JSON_BEGIN ===")
        print(json.dumps(results, indent=2, ensure_ascii=False))
        print("=== BENCHMARK_JSON_END ===")
    finally:
        srv1.should_exit = True
        srv2.should_exit = True
        await asyncio.gather(srv1_task, srv2_task, return_exceptions=True)
        up_srv.stop()
        subprocess.run(["docker", "rm", "-f", mysql_ctr, redis_ctr], capture_output=True)


if __name__ == "__main__":
    asyncio.run(main())
