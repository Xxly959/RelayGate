"""EventBus abstraction with InMemory fallback and Redis 7 Pub/Sub implementation."""
from __future__ import annotations

import asyncio
import json
from abc import ABC, abstractmethod
from collections import defaultdict
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Callable

import redis.asyncio as aioredis

from .logging_utils import StructuredLogger
from .metrics import MetricsRegistry


class EventBus(ABC):
    """Cross-instance low-latency notification bus (DB remains the sole source of truth)."""

    @abstractmethod
    async def start(self) -> None: ...

    @abstractmethod
    async def close(self) -> None: ...

    @abstractmethod
    async def health(self) -> str:
        """Return 'ok', 'degraded', or 'absent'."""

    @abstractmethod
    async def publish_run_event(self, run_id: str, event_id: int, event_type: str) -> None: ...

    @abstractmethod
    @asynccontextmanager
    def subscribe_run(self, run_id: str) -> AsyncIterator[asyncio.Queue[dict[str, Any]]]: ...

    @abstractmethod
    async def publish_control(self, message: dict[str, Any]) -> bool: ...

    @abstractmethod
    @asynccontextmanager
    def subscribe_control(self) -> AsyncIterator[asyncio.Queue[dict[str, Any]]]: ...


class InMemoryEventBus(EventBus):
    """Zero-dependency single-process EventBus when REDIS_URL is not configured."""

    def __init__(self) -> None:
        self._run_subs: dict[str, set[asyncio.Queue[dict[str, Any]]]] = defaultdict(set)
        self._ctrl_subs: set[asyncio.Queue[dict[str, Any]]] = set()

    async def start(self) -> None:
        return None

    async def close(self) -> None:
        self._run_subs.clear()
        self._ctrl_subs.clear()

    async def health(self) -> str:
        return "absent"

    async def publish_run_event(self, run_id: str, event_id: int, event_type: str) -> None:
        msg = {
            "run_id": run_id,
            "run_seq": int(event_id),
            "event_id": int(event_id),
            "event_type": event_type,
        }
        for q in list(self._run_subs.get(run_id, ())):
            try:
                q.put_nowait(msg)
            except asyncio.QueueFull:
                pass

    @asynccontextmanager
    async def subscribe_run(self, run_id: str) -> AsyncIterator[asyncio.Queue[dict[str, Any]]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=1024)
        self._run_subs[run_id].add(q)
        try:
            yield q
        finally:
            self._run_subs[run_id].discard(q)
            if not self._run_subs[run_id]:
                self._run_subs.pop(run_id, None)

    async def publish_control(self, message: dict[str, Any]) -> bool:
        published = True
        for q in list(self._ctrl_subs):
            try:
                q.put_nowait(dict(message))
            except asyncio.QueueFull:
                published = False
        return published

    @asynccontextmanager
    async def subscribe_control(self) -> AsyncIterator[asyncio.Queue[dict[str, Any]]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=1024)
        self._ctrl_subs.add(q)
        try:
            yield q
        finally:
            self._ctrl_subs.discard(q)


class RedisEventBus(EventBus):
    """Redis 7 Pub/Sub EventBus for multi-Hub instance live SSE & control fanout."""

    CONTROL_CHANNEL = "relaygate:hub:control"

    def __init__(
        self,
        redis_url: str,
        metrics: MetricsRegistry,
        log: StructuredLogger,
    ) -> None:
        self.redis_url = redis_url
        self.metrics = metrics
        self.log = log
        self._client: aioredis.Redis | None = None
        self._pubsub: aioredis.client.PubSub | None = None
        self._run_subs: dict[str, set[asyncio.Queue[dict[str, Any]]]] = defaultdict(set)
        self._ctrl_subs: set[asyncio.Queue[dict[str, Any]]] = set()
        self._subscribed_channels: set[str] = set()
        self._sub_lock = asyncio.Lock()
        self._listener_task: asyncio.Task[None] | None = None
        self._closed = False
        self._healthy = False
        # Optional test hook: if callable(run_id, event_id, event_type) returns True, skip PUBLISH once.
        self.drop_next_publish_predicate: Callable[[str, int, str], bool] | None = None

    @staticmethod
    def run_channel(run_id: str) -> str:
        return f"relaygate:run:{run_id}"

    async def start(self) -> None:
        self._closed = False
        self._client = aioredis.from_url(
            self.redis_url,
            decode_responses=True,
            socket_timeout=2.0,
            socket_connect_timeout=2.0,
        )
        try:
            await self._client.ping()
            self._healthy = True
        except Exception as exc:
            self._healthy = False
            self.log.warning("RedisEventBus initial ping failed; continuing in degraded mode", extra={"err": str(exc)})
        self._listener_task = asyncio.create_task(self._listen_loop())

    async def close(self) -> None:
        self._closed = True
        if self._listener_task is not None:
            self._listener_task.cancel()
            try:
                await self._listener_task
            except asyncio.CancelledError:
                pass
        if self._pubsub is not None:
            try:
                await self._pubsub.close()
            except Exception:
                pass
        if self._client is not None:
            try:
                await self._client.aclose()
            except Exception:
                pass
        self._run_subs.clear()
        self._ctrl_subs.clear()

    async def health(self) -> str:
        if self._client is None:
            return "degraded"
        try:
            await self._client.ping()
            self._healthy = True
            return "ok"
        except Exception:
            self._healthy = False
            return "degraded"

    async def _listen_loop(self) -> None:
        while not self._closed:
            try:
                assert self._client is not None
                self._pubsub = self._client.pubsub(ignore_subscribe_messages=True)
                async with self._sub_lock:
                    channels = {self.CONTROL_CHANNEL} | {
                        self.run_channel(rid) for rid in self._run_subs
                    }
                    self._subscribed_channels = set(channels)
                await self._pubsub.subscribe(*channels)
                self._healthy = True

                while not self._closed:
                    msg = await self._pubsub.get_message(timeout=0.5)
                    if msg is None:
                        await asyncio.sleep(0.01)
                        continue
                    channel = str(msg.get("channel") or "")
                    data_raw = msg.get("data")
                    if not isinstance(data_raw, str):
                        continue
                    try:
                        payload = json.loads(data_raw)
                    except json.JSONDecodeError:
                        continue
                    if channel == self.CONTROL_CHANNEL:
                        for q in list(self._ctrl_subs):
                            try:
                                q.put_nowait(payload)
                            except asyncio.QueueFull:
                                pass
                    elif channel.startswith("relaygate:run:"):
                        run_id = channel[len("relaygate:run:") :]
                        for q in list(self._run_subs.get(run_id, ())):
                            try:
                                q.put_nowait(payload)
                            except asyncio.QueueFull:
                                pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._healthy = False
                self.log.warning("RedisEventBus listener reconnecting", extra={"err": str(exc)})
                if self._pubsub is not None:
                    try:
                        await self._pubsub.close()
                    except Exception:
                        pass
                    self._pubsub = None
                await asyncio.sleep(0.5)

    async def publish_run_event(self, run_id: str, event_id: int, event_type: str) -> None:
        if self.drop_next_publish_predicate is not None:
            try:
                if self.drop_next_publish_predicate(run_id, event_id, event_type):
                    return
            except Exception:
                pass
        if self._client is None:
            return
        payload = json.dumps(
            {
                "run_id": run_id,
                "run_seq": int(event_id),
                "event_id": int(event_id),
                "event_type": event_type,
            },
            separators=(",", ":"),
        )
        try:
            await self._client.publish(self.run_channel(run_id), payload)
            self.metrics.inc("relaygate_redis_pubsub_published_total")
            self._healthy = True
        except Exception as exc:
            self._healthy = False
            self.log.warning(
                "Redis PUBLISH failed; SSE reconcile will recover",
                run_id=run_id,
                extra={"err": str(exc)},
            )

    @asynccontextmanager
    async def subscribe_run(self, run_id: str) -> AsyncIterator[asyncio.Queue[dict[str, Any]]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=1024)
        channel = self.run_channel(run_id)
        async with self._sub_lock:
            self._run_subs[run_id].add(q)
            if self._pubsub is not None and channel not in self._subscribed_channels:
                try:
                    await self._pubsub.subscribe(channel)
                    self._subscribed_channels.add(channel)
                except Exception:
                    pass
        try:
            yield q
        finally:
            async with self._sub_lock:
                self._run_subs[run_id].discard(q)
                if not self._run_subs[run_id]:
                    self._run_subs.pop(run_id, None)
                    if self._pubsub is not None and channel in self._subscribed_channels:
                        self._subscribed_channels.discard(channel)
                        try:
                            await self._pubsub.unsubscribe(channel)
                        except Exception:
                            pass

    async def publish_control(self, message: dict[str, Any]) -> bool:
        if self._client is None:
            return False
        try:
            await self._client.publish(
                self.CONTROL_CHANNEL, json.dumps(message, ensure_ascii=False, separators=(",", ":"))
            )
            self._healthy = True
            return True
        except Exception as exc:
            self._healthy = False
            self.log.warning("Redis control PUBLISH failed", extra={"err": str(exc)})
            return False

    @asynccontextmanager
    async def subscribe_control(self) -> AsyncIterator[asyncio.Queue[dict[str, Any]]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=1024)
        self._ctrl_subs.add(q)
        try:
            yield q
        finally:
            self._ctrl_subs.discard(q)


def build_event_bus(redis_url: str, metrics: MetricsRegistry, log: StructuredLogger) -> EventBus:
    if str(redis_url or "").strip():
        return RedisEventBus(redis_url.strip(), metrics, log)
    return InMemoryEventBus()
