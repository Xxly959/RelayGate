"""Hub runtime configuration loaded from environment variables."""
from __future__ import annotations

import os
import socket
import uuid
from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


def _default_instance_id() -> str:
    host = socket.gethostname() or "hub"
    return f"{host}-{uuid.uuid4().hex[:6]}"


class HubSettings(BaseSettings):
    """Typed settings for the RelayGate Hub control plane."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str = "sqlite+aiosqlite:///./data/relaygate.db"
    redis_url: str = ""
    hub_host: str = "127.0.0.1"
    hub_port: int = 8000
    hub_instance_id: str = ""

    sse_reconcile_interval_sec: float = 5.0
    lease_ttl_sec: float = 30.0
    lease_grace_sec: float = 5.0
    poll_interval_sec: float = 1.0

    workspace_root: str = "./data/workspaces"
    web_dist_dir: str = "./web/dist"

    upstream_openai_base_url: str = "https://api.openai.com/v1"
    upstream_openai_api_key: str = ""
    upstream_default_model: str = "gpt-4o-mini"
    proxy_public_base_url: str = ""
    proxy_token_ttl_sec: int = 900
    default_max_tokens: int = 64000
    default_max_requests: int = 50
    auth_enabled: bool = False
    jwt_secret: str = "relaygate-dev-jwt-secret-change-in-prod"
    jwt_ttl_sec: int = 3600
    bootstrap_admin_username: str = "admin"
    bootstrap_admin_password: str = "admin123"
    default_tenant_max_tokens: int = 500000
    default_tenant_max_requests: int = 500
    runner_shared_secret: str = ""
    log_level: str = "INFO"

    def model_post_init(self, __context: object) -> None:
        if not self.hub_instance_id:
            self.hub_instance_id = _default_instance_id()
        if not self.proxy_public_base_url:
            host = "127.0.0.1" if self.hub_host in {"0.0.0.0", "::"} else self.hub_host
            self.proxy_public_base_url = f"http://{host}:{self.hub_port}/proxy/v1"

    @property
    def resolved_workspace_root(self) -> str:
        return os.path.abspath(self.workspace_root)


@lru_cache(maxsize=1)
def get_settings() -> HubSettings:
    """Return cached settings for process lifetime."""
    return HubSettings()
