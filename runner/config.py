"""Runner configuration loaded from environment variables or CLI flags."""
from __future__ import annotations

import os
import socket
import uuid

from pydantic_settings import BaseSettings, SettingsConfigDict


class RunnerSettings(BaseSettings):
    """Typed configuration for an independent RelayGate Runner process."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    runner_hub_url: str = "ws://127.0.0.1:8000/ws/runners"
    runner_id: str = ""
    runner_host: str = ""
    runner_max_concurrent: int = 2
    runner_sandbox_mode: str = "local"  # local | docker
    runner_docker_image: str = "python:3.12-slim"
    runner_data_dir: str = "./data/runner"
    runner_harnesses: str = "mock,pi,dsh"
    runner_heartbeat_sec: float = 5.0
    runner_shared_secret: str = ""
    runner_log_level: str = "INFO"

    def model_post_init(self, __context: object) -> None:
        if not self.runner_host:
            self.runner_host = socket.gethostname() or "runner-host"
        if not self.runner_id:
            self.runner_id = f"runner-{self.runner_host}-{uuid.uuid4().hex[:6]}"

    @property
    def harness_list(self) -> list[str]:
        return [h.strip() for h in self.runner_harnesses.split(",") if h.strip()]

    @property
    def resolved_data_dir(self) -> str:
        return os.path.abspath(self.runner_data_dir)
