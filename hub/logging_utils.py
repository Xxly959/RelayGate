"""Structured single-line JSON logging and secret redaction."""
from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone
from typing import Any

_SECRET_MARKERS = ("API_KEY", "TOKEN", "SECRET", "PASSWORD", "CREDENTIAL", "AUTHORIZATION")


def utc_iso_now() -> str:
    """Return an ISO-8601 UTC timestamp ending in Z."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def redact_secrets(value: Any) -> Any:
    """Recursively redact sensitive fields from dictionaries/lists."""
    if isinstance(value, dict):
        cleaned: dict[str, Any] = {}
        for k, v in value.items():
            key_upper = str(k).upper()
            if any(marker in key_upper for marker in _SECRET_MARKERS):
                cleaned[k] = "***REDACTED***"
            else:
                cleaned[k] = redact_secrets(v)
        return cleaned
    if isinstance(value, list):
        return [redact_secrets(item) for item in value]
    return value


class JsonLogFormatter(logging.Formatter):
    """Format log records as single-line JSON with mandatory correlation fields."""

    def __init__(self, component: str = "hub") -> None:
        super().__init__()
        self.component = component

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": utc_iso_now(),
            "level": record.levelname,
            "component": getattr(record, "component", None) or self.component,
            "run_id": getattr(record, "run_id", "") or "",
            "node_id": getattr(record, "node_id", "") or "",
            "dispatch_id": getattr(record, "dispatch_id", "") or "",
            "runner_id": getattr(record, "runner_id", "") or "",
            "msg": record.getMessage(),
        }
        extra_data = getattr(record, "extra_data", None)
        if isinstance(extra_data, dict) and extra_data:
            payload["extra"] = redact_secrets(extra_data)
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


class StructuredLogger:
    """Thin correlation-aware logger wrapper guaranteeing the 7 required fields."""

    def __init__(self, logger: logging.Logger, component: str = "hub") -> None:
        self._logger = logger
        self._component = component

    def log(
        self,
        level: int,
        msg: str,
        *,
        run_id: str = "",
        node_id: str = "",
        dispatch_id: str = "",
        runner_id: str = "",
        component: str | None = None,
        extra: dict[str, Any] | None = None,
        exc_info: Any = None,
    ) -> None:
        self._logger.log(
            level,
            msg,
            exc_info=exc_info,
            extra={
                "component": component or self._component,
                "run_id": run_id,
                "node_id": node_id,
                "dispatch_id": dispatch_id,
                "runner_id": runner_id,
                "extra_data": extra or {},
            },
        )

    def info(self, msg: str, **kwargs: Any) -> None:
        self.log(logging.INFO, msg, **kwargs)

    def warning(self, msg: str, **kwargs: Any) -> None:
        self.log(logging.WARNING, msg, **kwargs)

    def error(self, msg: str, **kwargs: Any) -> None:
        self.log(logging.ERROR, msg, **kwargs)


def configure_logging(component: str = "hub", level: str = "INFO") -> StructuredLogger:
    """Configure root/package logger to emit structured JSON to stdout."""
    target_name = f"relaygate.{component}"
    logger = logging.getLogger(target_name)
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    logger.propagate = False
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonLogFormatter(component=component))
        logger.addHandler(handler)
    else:
        for h in logger.handlers:
            h.setFormatter(JsonLogFormatter(component=component))
    return StructuredLogger(logger, component=component)
