"""Reproducible dual-Hub benchmarks for valid-token quota anti-oversell & per-chunk check trade-offs.

Measures against real MySQL 8.4 + Redis 7 + 2x Hub (Docker):
  P1a. 50-way concurrent valid-token tenant quota anti-oversell (200 requests across 10 tokens,
       tenant max_requests=100, split 100 hub-1 + 100 hub-2) -> strictly 0 oversell, 0 5xx.
  P1b. 40-way concurrent single-token dispatch budget anti-oversell (max_requests=20, 20 hub-1 + 20 hub-2).
  P2.  Per-chunk mid-stream check frequency trade-off curve (every_1_chunk vs every_10_chunks vs
       every_100ms vs no_mid_stream_check):
       - Stream latency overhead & Redis Lua call count (20 trials x 200 chunks, 0ms upstream delay)
       - Revocation stop-loss precision & leaked chunks (15 trials x 200 chunks @ 20ms/chunk)

Run via:
    .venv/bin/python tests/load/bench_proxy_quota_and_tradeoff.py --out docs/benchmarks/proxy_quota_tradeoff_report.json
"""
from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from hub.app import create_app
from hub.config import HubSettings
from hub.db import utcnow
from hub.models import Dispatch, TenantAccount
from hub.proxy import issue_dispatch_proxy_token
from hub.proxy_store import TokenReservationResult
from tests.load.bench_ab_comparisons import _LiveServer, _free_port, _start_docker_infra, _stats


class _UpstreamCounter:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.counts: Counter[str] = Counter()

    def inc(self, tag: str) -> None:
        with self._lock:
            self.counts[tag] += 1

    def get(self, tag: str) -> int:
        with self._lock:
            return int(self.counts[tag])


def _create_counted_mock_upstream(counter: _UpstreamCounter) -> FastAPI:
    upstream = FastAPI()

    @upstream.post("/v1/chat/completions")
    async def chat_completions(request: Request):
        body = await request.json()
        tag = str(body.get("bench_tag") or "default")
        counter.inc(tag)

        if body.get("stream"):
            chunks = int(body.get("bench_chunks") or 200)
            delay_ms = float(body.get("bench_delay_ms") if body.get("bench_delay_ms") is not None else 0.0)
            chunk_chars = int(body.get("bench_chunk_chars") or 40)
            pad = "x" * max(1, chunk_chars)

            async def gen():
                for i in range(chunks):
                    if delay_ms > 0:
                        await asyncio.sleep(delay_ms / 1000.0)
                    payload = {
                        "id": "chatcmpl-tradeoff",
                        "choices": [{"index": 0, "delta": {"content": f"c{i}:{pad}"}}],
                    }
                    yield f"data: {json.dumps(payload, separators=(',', ':'))}\n\n"
                yield "data: [DONE]\n\n"

            return StreamingResponse(gen(), media_type="text/event-stream")

        return JSONResponse(
            {
                "id": "chatcmpl-quota",
                "choices": [{"message": {"role": "assistant", "content": "ok"}}],
                "usage": {"prompt_tokens": 12, "completion_tokens": 8, "total_tokens": 20},
            }
        )

    return upstream


async def run_p1_concurrent_quota_oversell(
    app1: FastAPI,
    c1: str,
    c2: str,
    counter: _UpstreamCounter,
) -> dict[str, Any]:
    ctx1 = app1.state.ctx

    # --- P1a: Tenant-layer dual-Hub concurrent anti-oversell ---
    tenant_id = f"tenant_stress_{uuid.uuid4().hex[:6]}"
    tenant_max_requests = 100
    tenant_max_tokens = 10_000_000
    num_tokens = 10
    dispatch_max_requests = 50  # 10 * 50 = 500 > tenant_max_requests (100), so tenant cap binds
    total_requests = 200
    concurrency = 50
    tag_p1a = f"p1a_{tenant_id}"

    async with ctx1.db.session() as session:
        session.add(
            TenantAccount(
                tenant_id=tenant_id,
                name="Stress Test Tenant",
                max_tokens=tenant_max_tokens,
                max_requests=tenant_max_requests,
                used_tokens=0,
                used_requests=0,
                enabled=True,
                created_at=utcnow(),
            )
        )
        await session.commit()

    await ctx1.proxy_store.set_tenant_quota(
        tenant_id,
        max_tokens=tenant_max_tokens,
        max_requests=tenant_max_requests,
        enabled=True,
        used_tokens=0,
        used_requests=0,
    )

    tokens: list[str] = []
    for i in range(num_tokens):
        dsp_id = f"dsp_p1a_{i}_{uuid.uuid4().hex[:6]}"
        async with ctx1.db.session() as session:
            session.add(
                Dispatch(
                    id=dsp_id,
                    run_id=f"run_p1a_{i}",
                    node_run_id=f"nr_p1a_{i}",
                    runner_id="bench-runner",
                    harness="mock",
                    fencing_token=1,
                    state="running",
                    ack_seq=0,
                    max_seq=0,
                    created_at=utcnow(),
                )
            )
            await session.commit()
        tok = await issue_dispatch_proxy_token(
            ctx1,
            dispatch_id=dsp_id,
            run_id=f"run_p1a_{i}",
            node_id=f"nr_p1a_{i}",
            max_tokens=500_000,
            max_requests=dispatch_max_requests,
            tenant_id=tenant_id,
        )
        tokens.append(tok)

    sem = asyncio.Semaphore(concurrency)
    status_counts_a: Counter[str] = Counter()
    error_codes_a: Counter[str] = Counter()
    lat_200_a: list[float] = []
    lat_rej_a: list[float] = []

    async with httpx.AsyncClient(
        timeout=20.0,
        limits=httpx.Limits(max_connections=100, max_keepalive_connections=100),
    ) as client:
        async def _fire_a(idx: int) -> None:
            hub_url = c1 if (idx % 2 == 0) else c2
            tok = tokens[idx % num_tokens]
            async with sem:
                t0 = time.perf_counter()
                r = await client.post(
                    f"{hub_url}/proxy/v1/chat/completions",
                    headers={"Authorization": f"Bearer {tok}"},
                    json={
                        "messages": [{"role": "user", "content": f"req-{idx}"}],
                        "stream": False,
                        "bench_tag": tag_p1a,
                    },
                )
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
            status_counts_a[str(r.status_code)] += 1
            if r.status_code == 200:
                lat_200_a.append(elapsed_ms)
            else:
                lat_rej_a.append(elapsed_ms)
                try:
                    code = str(r.json().get("error", {}).get("code") or "UNKNOWN")
                except Exception:
                    code = "NON_JSON"
                error_codes_a[code] += 1

        t_wall_a = time.perf_counter()
        await asyncio.gather(*[_fire_a(i) for i in range(total_requests)])
        wall_a_ms = (time.perf_counter() - t_wall_a) * 1000.0

    # Wait briefly for any in-flight audit updates to settle
    await asyncio.sleep(0.1)
    redis_usage_a = await ctx1.proxy_store.get_tenant_usage(tenant_id)
    async with ctx1.db.session() as session:
        db_tenant = await session.get(TenantAccount, tenant_id)
        db_used_req = int(db_tenant.used_requests) if db_tenant else -1
        db_used_tok = int(db_tenant.used_tokens) if db_tenant else -1

    upstream_hits_a = counter.get(tag_p1a)
    oversell_a = max(0, upstream_hits_a - tenant_max_requests)
    assert oversell_a == 0, f"Tenant quota oversold! upstream_hits={upstream_hits_a} > {tenant_max_requests}"
    assert int(status_counts_a.get("500", 0)) + int(status_counts_a.get("503", 0)) == 0

    # --- P1b: Dispatch-layer single-token concurrent anti-oversell ---
    dsp_b = f"dsp_p1b_{uuid.uuid4().hex[:6]}"
    dispatch_cap_b = 20
    total_req_b = 40
    tag_p1b = f"p1b_{dsp_b}"
    async with ctx1.db.session() as session:
        session.add(
            Dispatch(
                id=dsp_b,
                run_id="run_p1b",
                node_run_id="nr_p1b",
                runner_id="bench-runner",
                harness="mock",
                fencing_token=1,
                state="running",
                ack_seq=0,
                max_seq=0,
                created_at=utcnow(),
            )
        )
        await session.commit()

    tok_b = await issue_dispatch_proxy_token(
        ctx1,
        dispatch_id=dsp_b,
        run_id="run_p1b",
        node_id="nr_p1b",
        max_tokens=1_000_000,
        max_requests=dispatch_cap_b,
        tenant_id="",
    )

    status_counts_b: Counter[str] = Counter()
    error_codes_b: Counter[str] = Counter()
    lat_200_b: list[float] = []
    async with httpx.AsyncClient(
        timeout=20.0,
        limits=httpx.Limits(max_connections=60, max_keepalive_connections=60),
    ) as client:
        async def _fire_b(idx: int) -> None:
            hub_url = c1 if (idx % 2 == 0) else c2
            t0 = time.perf_counter()
            r = await client.post(
                f"{hub_url}/proxy/v1/chat/completions",
                headers={"Authorization": f"Bearer {tok_b}"},
                json={
                    "messages": [{"role": "user", "content": f"dsp-{idx}"}],
                    "stream": False,
                    "bench_tag": tag_p1b,
                },
            )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            status_counts_b[str(r.status_code)] += 1
            if r.status_code == 200:
                lat_200_b.append(elapsed_ms)
            else:
                try:
                    code = str(r.json().get("error", {}).get("code") or "UNKNOWN")
                except Exception:
                    code = "NON_JSON"
                error_codes_b[code] += 1

        t_wall_b = time.perf_counter()
        await asyncio.gather(*[_fire_b(i) for i in range(total_req_b)])
        wall_b_ms = (time.perf_counter() - t_wall_b) * 1000.0

    upstream_hits_b = counter.get(tag_p1b)
    oversell_b = max(0, upstream_hits_b - dispatch_cap_b)
    assert oversell_b == 0, f"Dispatch budget oversold! upstream_hits={upstream_hits_b} > {dispatch_cap_b}"

    return {
        "p1a_tenant_quota_dual_hub": {
            "concurrency": concurrency,
            "total_requests": total_requests,
            "dual_hub_split": "100 hub-1 + 100 hub-2",
            "valid_tokens_count": num_tokens,
            "tenant_max_requests": tenant_max_requests,
            "dispatch_max_requests_each": dispatch_max_requests,
            "status_counts": dict(sorted(status_counts_a.items())),
            "reject_error_codes": dict(sorted(error_codes_a.items())),
            "upstream_hits": upstream_hits_a,
            "oversell_count": oversell_a,
            "redis_tenant_usage": redis_usage_a,
            "db_tenant_used_requests": db_used_req,
            "db_tenant_used_tokens": db_used_tok,
            "wall_ms": round(wall_a_ms, 2),
            "valid_200_latency_ms": _stats(lat_200_a),
            "rejected_latency_ms": _stats(lat_rej_a),
        },
        "p1b_dispatch_budget_dual_hub": {
            "concurrency": total_req_b,
            "total_requests": total_req_b,
            "dual_hub_split": "20 hub-1 + 20 hub-2",
            "dispatch_max_requests": dispatch_cap_b,
            "status_counts": dict(sorted(status_counts_b.items())),
            "reject_error_codes": dict(sorted(error_codes_b.items())),
            "upstream_hits": upstream_hits_b,
            "oversell_count": oversell_b,
            "wall_ms": round(wall_b_ms, 2),
            "valid_200_latency_ms": _stats(lat_200_b),
        },
    }


async def run_p2_chunk_check_tradeoff(
    app1: FastAPI,
    app2: FastAPI,
    c1: str,
    c2: str,
) -> dict[str, Any]:
    ctx1 = app1.state.ctx
    ctx2 = app2.state.ctx
    orig_check = ctx2.proxy_store.check_stream_alive

    policies = [
        {"name": "every_1_chunk", "mode": "chunk", "every_n": 1, "window_ms": 0.0},
        {"name": "every_10_chunks", "mode": "chunk", "every_n": 10, "window_ms": 0.0},
        {"name": "every_100ms", "mode": "time", "every_n": 0, "window_ms": 100.0},
        {"name": "no_mid_stream_check", "mode": "none", "every_n": 0, "window_ms": 0.0},
    ]

    overhead_trials = 20
    overhead_chunks = 200
    stoploss_trials = 15
    stoploss_chunks = 200
    stoploss_delay_ms = 20.0  # 200 * 20ms = 4000ms full stream
    # Sweep trigger chunks 11..25 across the 15 trials so revocation hits every phase mod 10 & mod 100ms
    revoke_trigger_schedule = [11 + t for t in range(stoploss_trials)]

    policy_results: dict[str, Any] = {}

    async with httpx.AsyncClient(timeout=30.0) as client:
        for pol in policies:
            pname = pol["name"]
            # Shared per-request counter reset before each stream
            state = {"calls_seen": 0, "lua_calls": 0, "last_check_ts": 0.0}

            async def _wrapped_check(token_hash: str, pending_est: int = 0) -> TokenReservationResult:
                state["calls_seen"] += 1
                mode = pol["mode"]
                if mode == "none":
                    return TokenReservationResult(ok=True, code="OK")
                if mode == "chunk":
                    every_n = int(pol["every_n"])
                    if every_n <= 1 or ((state["calls_seen"] - 1) % every_n == 0):
                        state["lua_calls"] += 1
                        return await orig_check(token_hash, pending_est)
                    return TokenReservationResult(ok=True, code="OK")
                # time-windowed check
                now_m = time.monotonic()
                if state["last_check_ts"] == 0.0 or (now_m - state["last_check_ts"]) * 1000.0 >= float(pol["window_ms"]):
                    state["last_check_ts"] = now_m
                    state["lua_calls"] += 1
                    return await orig_check(token_hash, pending_est)
                return TokenReservationResult(ok=True, code="OK")

            ctx2.proxy_store.check_stream_alive = _wrapped_check  # type: ignore[method-assign]
            try:
                # 2A: Overhead & Redis Lua call count (0ms upstream delay, 200 chunks)
                tok_oh = await issue_dispatch_proxy_token(
                    ctx1,
                    dispatch_id=f"dsp_p2oh_{pname}_{uuid.uuid4().hex[:6]}",
                    run_id=f"run_p2oh_{pname}",
                    node_id=f"nr_p2oh_{pname}",
                    max_tokens=10_000_000,
                    max_requests=100,
                    tenant_id="",
                )
                oh_durations_ms: list[float] = []
                oh_lua_counts: list[int] = []

                for idx in range(overhead_trials + 2):  # 2 warmup
                    state["calls_seen"] = 0
                    state["lua_calls"] = 0
                    state["last_check_ts"] = 0.0
                    t0 = time.perf_counter()
                    cnt = 0
                    async with client.stream(
                        "POST",
                        f"{c2}/proxy/v1/chat/completions",
                        headers={"Authorization": f"Bearer {tok_oh}"},
                        json={
                            "messages": [{"role": "user", "content": "tradeoff oh"}],
                            "stream": True,
                            "bench_tag": f"p2oh_{pname}",
                            "bench_chunks": overhead_chunks,
                            "bench_delay_ms": 0.0,
                            "bench_chunk_chars": 40,
                        },
                    ) as resp:
                        assert resp.status_code == 200
                        async for line in resp.aiter_lines():
                            if line.startswith("data: ") and "c" in line:
                                cnt += 1
                    elapsed_ms = (time.perf_counter() - t0) * 1000.0
                    assert cnt == overhead_chunks
                    if idx >= 2:
                        oh_durations_ms.append(elapsed_ms)
                        oh_lua_counts.append(state["lua_calls"])

                # 2B: Stop-Loss precision (revoke on hub-1 across swept chunks 11..25 of 200 @ 20ms/chunk)
                leaked_chunks_list: list[float] = []
                stop_lat_ms_list: list[float] = []
                total_received_list: list[float] = []
                saved_pct_list: list[float] = []

                for t, trigger_chunk in enumerate(revoke_trigger_schedule):
                    state["calls_seen"] = 0
                    state["lua_calls"] = 0
                    state["last_check_ts"] = 0.0
                    dsp_id = f"dsp_p2sl_{pname}_{t}_{uuid.uuid4().hex[:5]}"
                    tok_sl = await issue_dispatch_proxy_token(
                        ctx1,
                        dispatch_id=dsp_id,
                        run_id=f"run_p2sl_{pname}",
                        node_id=f"nr_p2sl_{pname}",
                        max_tokens=1_000_000,
                        max_requests=10,
                        tenant_id="",
                    )

                    chunks_seen = 0
                    revoke_done_t0 = 0.0
                    chunks_at_revoke_done = 0
                    revoked_ev = asyncio.Event()

                    async def _revoke_at_threshold(d_id: str, trig: int) -> None:
                        nonlocal revoke_done_t0, chunks_at_revoke_done
                        while chunks_seen < trig:
                            await asyncio.sleep(0.002)
                        r = await client.post(f"{c1}/api/dispatches/{d_id}/revoke-token")
                        assert r.status_code == 200
                        revoke_done_t0 = time.perf_counter()
                        chunks_at_revoke_done = chunks_seen
                        revoked_ev.set()

                    rev_task = asyncio.create_task(_revoke_at_threshold(dsp_id, trigger_chunk))
                    async with client.stream(
                        "POST",
                        f"{c2}/proxy/v1/chat/completions",
                        headers={"Authorization": f"Bearer {tok_sl}"},
                        json={
                            "messages": [{"role": "user", "content": "tradeoff sl"}],
                            "stream": True,
                            "bench_tag": f"p2sl_{pname}",
                            "bench_chunks": stoploss_chunks,
                            "bench_delay_ms": stoploss_delay_ms,
                            "bench_chunk_chars": 40,
                        },
                    ) as resp:
                        assert resp.status_code == 200
                        async for line in resp.aiter_lines():
                            if line.startswith("data: ") and "c" in line:
                                chunks_seen += 1
                    t_end = time.perf_counter()
                    await rev_task
                    assert revoked_ev.is_set()

                    leaked = max(0, chunks_seen - chunks_at_revoke_done)
                    leaked_chunks_list.append(float(leaked))
                    total_received_list.append(float(chunks_seen))
                    stop_lat_ms_list.append(max(0.0, (t_end - revoke_done_t0) * 1000.0))
                    rem = max(1, stoploss_chunks - chunks_at_revoke_done)
                    saved_pct_list.append(max(0.0, ((stoploss_chunks - chunks_seen) / rem) * 100.0))

                saved_pct = statistics.fmean(saved_pct_list)

                policy_results[pname] = {
                    "overhead_0ms_delay": {
                        "trials": overhead_trials,
                        "chunks_per_stream": overhead_chunks,
                        "stream_duration_ms": _stats(oh_durations_ms),
                        "ms_per_chunk": round(statistics.fmean(oh_durations_ms) / overhead_chunks, 4),
                        "redis_lua_calls_per_stream_mean": round(statistics.fmean(oh_lua_counts), 2),
                    },
                    "stop_loss_20ms_chunk": {
                        "trials": stoploss_trials,
                        "total_chunks": stoploss_chunks,
                        "revoke_trigger_chunks_swept": f"{revoke_trigger_schedule[0]}..{revoke_trigger_schedule[-1]}",
                        "chunks_leaked_after_revoke": _stats(leaked_chunks_list),
                        "total_chunks_received": _stats(total_received_list),
                        "stop_latency_ms": _stats(stop_lat_ms_list),
                        "remaining_chunks_saved_pct": round(saved_pct, 2),
                    },
                }
            finally:
                ctx2.proxy_store.check_stream_alive = orig_check  # type: ignore[method-assign]

    baseline_ms_per_chunk = policy_results["no_mid_stream_check"]["overhead_0ms_delay"]["ms_per_chunk"]
    for pname, entry in policy_results.items():
        oh_delta = entry["overhead_0ms_delay"]["ms_per_chunk"] - baseline_ms_per_chunk
        entry["overhead_0ms_delay"]["overhead_vs_no_check_ms_per_chunk"] = round(oh_delta, 4)

    return {
        "methodology": {
            "overhead_trials": overhead_trials,
            "overhead_chunks": overhead_chunks,
            "stoploss_trials": stoploss_trials,
            "stoploss_chunks": stoploss_chunks,
            "stoploss_chunk_interval_ms": stoploss_delay_ms,
            "revoke_trigger_chunks_swept": f"{revoke_trigger_schedule[0]}..{revoke_trigger_schedule[-1]}",
        },
        "policies": policy_results,
    }


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--out",
        default="docs/benchmarks/proxy_quota_tradeoff_report.json",
        help="Path to write JSON benchmark report",
    )
    args = parser.parse_args()

    mysql_port = _free_port()
    redis_port = _free_port()
    up_port = _free_port()
    hub1_port = _free_port()
    hub2_port = _free_port()

    mysql_ctr, redis_ctr = _start_docker_infra(mysql_port, redis_port)
    counter = _UpstreamCounter()
    up_srv = _LiveServer(_create_counted_mock_upstream(counter), up_port)
    up_srv.start()

    tmp_dir = tempfile.mkdtemp(prefix="rg_bench_quota_")
    db_url = f"mysql+asyncmy://relaygate:relaygate_bench_pass@127.0.0.1:{mysql_port}/relaygate"
    redis_url = f"redis://127.0.0.1:{redis_port}/0"

    app1 = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="quota-hub-1",
            workspace_root=tmp_dir,
            poll_interval_sec=10.0,
            upstream_openai_base_url=f"http://127.0.0.1:{up_port}/v1",
            upstream_openai_api_key="sk-quota-bench",
            log_level="WARNING",
        )
    )
    app2 = create_app(
        HubSettings(
            database_url=db_url,
            redis_url=redis_url,
            hub_instance_id="quota-hub-2",
            workspace_root=tmp_dir,
            poll_interval_sec=10.0,
            upstream_openai_base_url=f"http://127.0.0.1:{up_port}/v1",
            upstream_openai_api_key="sk-quota-bench",
            log_level="WARNING",
        )
    )

    srv1 = uvicorn.Server(uvicorn.Config(app1, host="127.0.0.1", port=hub1_port, log_level="error"))
    srv2 = uvicorn.Server(uvicorn.Config(app2, host="127.0.0.1", port=hub2_port, log_level="error"))
    t1 = asyncio.create_task(srv1.serve())
    t2 = asyncio.create_task(srv2.serve())

    try:
        deadline = time.time() + 20.0
        while (not srv1.started or not srv2.started) and time.time() < deadline:
            await asyncio.sleep(0.02)
        if not (srv1.started and srv2.started):
            raise RuntimeError("Dual Hub servers failed to start")

        c1 = f"http://127.0.0.1:{hub1_port}"
        c2 = f"http://127.0.0.1:{hub2_port}"

        print("Running P1: 50-Way Concurrent Valid-Token Dual-Layer Quota Anti-Oversell...", flush=True)
        p1 = await run_p1_concurrent_quota_oversell(app1, c1, c2, counter)

        print("Running P2: Per-Chunk Stream Revocation Frequency Trade-off Curve...", flush=True)
        p2 = await run_p2_chunk_check_tradeoff(app1, app2, c1, c2)

        report = {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "infra": {
                "db": "mysql:8.4 (Docker)",
                "redis": "redis:7-alpine (Docker)",
                "hubs": "2x FastAPI/uvicorn (quota-hub-1, quota-hub-2)",
                "upstream": "local FastAPI counted mock SSE upstream",
            },
            "experiment_p1_quota_anti_oversell": p1,
            "experiment_p2_chunk_check_tradeoff": p2,
        }
        out_path = (ROOT_DIR / args.out).resolve()
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(json.dumps(report, indent=2, ensure_ascii=False))
        print(f"\nSaved report to {out_path}")
    finally:
        srv1.should_exit = True
        srv2.should_exit = True
        await asyncio.gather(t1, t2, return_exceptions=True)
        up_srv.stop()
        subprocess.run(["docker", "rm", "-f", mysql_ctr, redis_ctr], capture_output=True)


if __name__ == "__main__":
    asyncio.run(main())
