"""FastAPI application factory and Hub lifecycle context."""
from __future__ import annotations

import os
from contextlib import asynccontextmanager
from dataclasses import dataclass

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from sqlalchemy import update

from .auth import seed_default_auth
from .config import HubSettings, get_settings
from .db import Database
from .event_bus import EventBus, build_event_bus
from .logging_utils import StructuredLogger, configure_logging
from .metrics import MetricsRegistry
from .models import RunnerRecord
from .proxy import proxy_router
from .proxy_store import ProxyTokenStore, build_proxy_token_store
from .routes import router
from .runner_hub import RunnerHub
from .templates import seed_preset_templates


@dataclass
class HubContext:
    settings: HubSettings
    db: Database
    log: StructuredLogger
    metrics: MetricsRegistry
    event_bus: EventBus
    proxy_store: ProxyTokenStore
    runner_hub: RunnerHub | None = None


def create_app(settings: HubSettings | None = None) -> FastAPI:
    cfg = settings or get_settings()
    log = configure_logging("hub", level=cfg.log_level)
    db = Database(cfg.database_url)
    app_metrics = MetricsRegistry()
    event_bus = build_event_bus(cfg.redis_url, app_metrics, log)
    proxy_store = build_proxy_token_store(cfg.redis_url)
    ctx = HubContext(
        settings=cfg,
        db=db,
        log=log,
        metrics=app_metrics,
        event_bus=event_bus,
        proxy_store=proxy_store,
    )
    runner_hub = RunnerHub(ctx)
    ctx.runner_hub = runner_hub

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await ctx.db.init_schema()
        await ctx.event_bus.start()
        await ctx.proxy_store.start()
        async with ctx.db.session() as session:
            await seed_preset_templates(session)
            tenants = await seed_default_auth(session, cfg)
            # Only reset stale runner online flags belonging to this specific Hub instance;
            # never quarantine in-flight NodeRuns globally (peer Hubs may own active tasks,
            # and lease expiration handles truly lost runners deterministically).
            await session.execute(
                update(RunnerRecord)
                .where(
                    RunnerRecord.hub_instance_id == cfg.hub_instance_id,
                    RunnerRecord.online.is_(True),
                )
                .values(online=False)
            )
            await session.commit()
        if cfg.auth_enabled:
            for tenant in tenants:
                try:
                    await ctx.proxy_store.set_tenant_quota(
                        tenant.tenant_id,
                        max_tokens=tenant.max_tokens,
                        max_requests=tenant.max_requests,
                        enabled=bool(tenant.enabled),
                        used_tokens=tenant.used_tokens,
                        used_requests=tenant.used_requests,
                    )
                except Exception as exc:
                    ctx.log.warning(
                        "Failed to sync tenant quota to proxy store on startup",
                        extra={"tenant_id": tenant.tenant_id, "err": str(exc)},
                    )
        await runner_hub.start()
        ctx.log.info("RelayGate Hub started", extra={"instance": cfg.hub_instance_id})
        try:
            yield
        finally:
            await runner_hub.close()
            await ctx.proxy_store.close()
            await ctx.event_bus.close()
            await ctx.db.close()

    app = FastAPI(title="RelayGate Hub", version="0.1.0", lifespan=lifespan)
    app.state.ctx = ctx
    app.include_router(router)
    app.include_router(proxy_router)

    dist_dir = os.path.abspath(cfg.web_dist_dir)
    if os.path.isdir(dist_dir):
        app.mount("/", StaticFiles(directory=dist_dir, html=True), name="web-spa")
    else:
        @app.get("/")
        async def root_fallback() -> dict[str, object]:
            return {
                "service": "RelayGate Hub",
                "status": "ok",
                "web_ui_built": False,
                "hint": "Run 'cd web && npm install && npm run build' to enable the Web UI, or use /api/runs, /readyz, /metrics directly.",
            }

    return app
