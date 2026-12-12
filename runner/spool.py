"""Durable per-dispatch JSONL Spool (WAL) and dispatch_id deduplication journal."""
from __future__ import annotations

import json
import os
import tempfile
import threading
from pathlib import Path
from typing import Any


def _atomic_write_json(target: Path, payload: dict[str, Any]) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=str(target.parent),
            prefix=".meta-",
            suffix=".tmp",
            delete=False,
        ) as fh:
            tmp_path = Path(fh.name)
            fh.write(raw)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, target)
    finally:
        if tmp_path is not None and tmp_path.exists():
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass


class DispatchSpool:
    """Thread-safe local WAL spool per dispatch_id preventing duplicate execution and event loss."""

    def __init__(self, data_dir: str) -> None:
        self.root = Path(data_dir).resolve() / "spools"
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()

    def _dir(self, dispatch_id: str) -> Path:
        safe = "".join(c for c in dispatch_id if c.isalnum() or c in "-_")
        if not safe or safe != dispatch_id:
            raise ValueError(f"Unsafe dispatch_id: {dispatch_id}")
        return self.root / safe

    def _meta_path(self, dispatch_id: str) -> Path:
        return self._dir(dispatch_id) / "meta.json"

    def _wal_path(self, dispatch_id: str) -> Path:
        return self._dir(dispatch_id) / "events.jsonl"

    def has_dispatch(self, dispatch_id: str) -> bool:
        with self._lock:
            return self._meta_path(dispatch_id).is_file()

    def register_dispatch(
        self,
        *,
        dispatch_id: str,
        run_id: str,
        node_id: str,
        fencing_token: int,
        harness: str,
    ) -> bool:
        """Persist dispatch metadata; returns False if dispatch_id already seen (dedup)."""
        with self._lock:
            meta_file = self._meta_path(dispatch_id)
            if meta_file.is_file():
                return False
            d = self._dir(dispatch_id)
            d.mkdir(parents=True, exist_ok=True)
            meta = {
                "dispatch_id": dispatch_id,
                "run_id": run_id,
                "node_id": node_id,
                "fencing_token": int(fencing_token),
                "harness": harness,
                "state": "running",
                "max_seq": 0,
                "ack_seq": 0,
                "result_sent": False,
                "result_acked": False,
                "result_payload": None,
            }
            _atomic_write_json(meta_file, meta)
            self._wal_path(dispatch_id).touch(exist_ok=True)
            return True

    def get_meta(self, dispatch_id: str) -> dict[str, Any] | None:
        with self._lock:
            p = self._meta_path(dispatch_id)
            if not p.is_file():
                return None
            return json.loads(p.read_text(encoding="utf-8"))

    def append_event(self, dispatch_id: str, event_type: str, payload: dict[str, Any]) -> dict[str, Any]:
        """Append event to local JSONL WAL (flush+fsync) and increment max_seq."""
        with self._lock:
            meta = self.get_meta(dispatch_id)
            if meta is None:
                raise KeyError(f"Unknown dispatch_id in spool: {dispatch_id}")
            seq = int(meta["max_seq"]) + 1
            record = {
                "seq": seq,
                "event_type": str(event_type),
                "payload": dict(payload),
            }
            line = (json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
            wal = self._wal_path(dispatch_id)
            with open(wal, "ab") as fh:
                fh.write(line)
                fh.flush()
                os.fsync(fh.fileno())
            meta["max_seq"] = seq
            _atomic_write_json(self._meta_path(dispatch_id), meta)
            return record

    def unacked_events(self, dispatch_id: str, after_seq: int | None = None) -> list[dict[str, Any]]:
        """Read all spooled events with seq > ack_seq (or after_seq) in strict ascending order."""
        with self._lock:
            meta = self.get_meta(dispatch_id)
            if meta is None:
                return []
            cursor = int(meta["ack_seq"]) if after_seq is None else int(after_seq)
            wal = self._wal_path(dispatch_id)
            if not wal.is_file():
                return []
            out: list[dict[str, Any]] = []
            with open(wal, "r", encoding="utf-8") as fh:
                for raw in fh:
                    line = raw.strip()
                    if not line:
                        continue
                    item = json.loads(line)
                    if int(item["seq"]) > cursor:
                        out.append(item)
            out.sort(key=lambda x: int(x["seq"]))
            return out

    def ack(self, dispatch_id: str, ack_seq: int) -> None:
        """Advance durable ack_seq monotonically after Hub confirmation."""
        with self._lock:
            meta = self.get_meta(dispatch_id)
            if meta is None:
                return
            new_ack = max(int(meta["ack_seq"]), int(ack_seq))
            if new_ack != int(meta["ack_seq"]):
                meta["ack_seq"] = new_ack
                _atomic_write_json(self._meta_path(dispatch_id), meta)

    def mark_finished(
        self,
        dispatch_id: str,
        *,
        state: str,
        result_payload: dict[str, Any] | None = None,
        result_sent: bool = False,
        result_acked: bool | None = None,
    ) -> None:
        with self._lock:
            meta = self.get_meta(dispatch_id)
            if meta is None:
                return
            meta["state"] = state
            meta["result_payload"] = result_payload
            meta["result_sent"] = bool(result_sent)
            if result_acked is None:
                meta["result_acked"] = state == "aborted"
            else:
                meta["result_acked"] = bool(result_acked)
            _atomic_write_json(self._meta_path(dispatch_id), meta)

    def mark_result_sent(self, dispatch_id: str) -> None:
        with self._lock:
            meta = self.get_meta(dispatch_id)
            if meta is None:
                return
            meta["result_sent"] = True
            _atomic_write_json(self._meta_path(dispatch_id), meta)

    def mark_result_acked(self, dispatch_id: str) -> None:
        """Mark dispatch terminal result durably confirmed by Hub job.result.ack."""
        with self._lock:
            meta = self.get_meta(dispatch_id)
            if meta is None:
                return
            meta["result_sent"] = True
            meta["result_acked"] = True
            _atomic_write_json(self._meta_path(dispatch_id), meta)

    def active_dispatches(self) -> list[dict[str, Any]]:
        """Return all dispatches that are still running OR have unacked events / unacked result."""
        with self._lock:
            out: list[dict[str, Any]] = []
            if not self.root.is_dir():
                return out
            for d in sorted(self.root.iterdir()):
                meta_file = d / "meta.json"
                if not meta_file.is_file():
                    continue
                meta = json.loads(meta_file.read_text(encoding="utf-8"))
                state = str(meta.get("state") or "")
                if state in {"aborted"}:
                    continue
                result_acked = bool(meta.get("result_acked", False))
                needs_claim = (
                    state == "running"
                    or int(meta.get("ack_seq") or 0) < int(meta.get("max_seq") or 0)
                    or (state in {"succeeded", "failed"} and not result_acked)
                )
                if needs_claim:
                    out.append(meta)
            return out
