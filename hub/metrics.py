"""Lightweight Prometheus text-format metrics registry."""
from __future__ import annotations

import threading
from collections import defaultdict


def _format_labels(labels: tuple[tuple[str, str], ...]) -> str:
    if not labels:
        return ""
    parts = []
    for k, v in labels:
        escaped = str(v).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
        parts.append(f'{k}="{escaped}"')
    return "{" + ",".join(parts) + "}"


class MetricsRegistry:
    """Thread-safe Prometheus counter and gauge store."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._meta: dict[str, tuple[str, str]] = {}
        self._counters: dict[str, dict[tuple[tuple[str, str], ...], float]] = defaultdict(dict)
        self._gauges: dict[str, dict[tuple[tuple[str, str], ...], float]] = defaultdict(dict)
        self._register_defaults()

    def _register_defaults(self) -> None:
        self.register("relaygate_runs_total", "gauge", "Number of workflow runs by state")
        self.register("relaygate_nodes_total", "gauge", "Number of workflow node runs by state")
        self.register("relaygate_runners_online", "gauge", "Number of currently online runners")
        self.register("relaygate_dispatches_total", "counter", "Total node dispatches sent to runners")
        self.register("relaygate_reworks_total", "counter", "Total workflow rework rounds triggered")
        self.register("relaygate_ws_reconnects_total", "counter", "Total runner WS reconnects")
        self.register("relaygate_spool_replayed_frames_total", "counter", "Total replayed runner spool frames")
        self.register("relaygate_redis_pubsub_published_total", "counter", "Total Redis Pub/Sub event publishes")
        self.register(
            "relaygate_sse_reconcile_recovered_events_total",
            "counter",
            "Events recovered via periodic SSE database reconciliation",
        )
        self.register("relaygate_proxy_requests_total", "counter", "Model proxy HTTP requests by status")
        self.register("relaygate_proxy_403_total", "counter", "Total Model Proxy HTTP 403 rejections")
        self.register("relaygate_proxy_tokens_total", "counter", "Model proxy tokens by kind")
        self.register("relaygate_budget_exceeded_total", "counter", "Model proxy budget exceeded events")
        self.register(
            "relaygate_proxy_revoked_mid_stream_total",
            "counter",
            "Streaming proxy responses cut off mid-stream due to revocation or budget",
        )

    def register(self, name: str, kind: str, help_text: str) -> None:
        with self._lock:
            self._meta[name] = (kind, help_text)

    def inc(self, name: str, amount: float = 1.0, **labels: str) -> None:
        key = tuple(sorted((str(k), str(v)) for k, v in labels.items()))
        with self._lock:
            bucket = self._counters[name]
            bucket[key] = bucket.get(key, 0.0) + float(amount)

    def set_gauge(self, name: str, value: float, **labels: str) -> None:
        key = tuple(sorted((str(k), str(v)) for k, v in labels.items()))
        with self._lock:
            self._gauges[name][key] = float(value)

    def replace_gauge_series(self, name: str, series: dict[tuple[tuple[str, str], ...], float]) -> None:
        with self._lock:
            self._gauges[name] = dict(series)

    def get_value(self, name: str, **labels: str) -> float:
        key = tuple(sorted((str(k), str(v)) for k, v in labels.items()))
        with self._lock:
            kind = self._meta.get(name, ("counter", ""))[0]
            store = self._gauges if kind == "gauge" else self._counters
            return float(store[name].get(key, 0.0))

    def render_prometheus(self) -> str:
        lines: list[str] = []
        with self._lock:
            names = sorted(set(self._meta) | set(self._counters) | set(self._gauges))
            for name in names:
                kind, help_text = self._meta.get(name, ("counter", name))
                lines.append(f"# HELP {name} {help_text}")
                lines.append(f"# TYPE {name} {kind}")
                store = self._gauges.get(name, {}) if kind == "gauge" else self._counters.get(name, {})
                if not store:
                    lines.append(f"{name} 0")
                else:
                    for labels, val in sorted(store.items()):
                        lbl = _format_labels(labels)
                        rendered = str(int(val)) if val == int(val) else f"{val:.6g}"
                        lines.append(f"{name}{lbl} {rendered}")
        return "\n".join(lines) + "\n"


metrics = MetricsRegistry()
