"""Clean ACP v1 stdio JSON-RPC client bridge with readonly enforcement and process-group cleanup."""
from __future__ import annotations

import json
import os
import queue
import subprocess
import threading
from typing import Any, Callable

from .acp_process import OwnedProcessGroup, close_process
from .workspace import WorkspaceEscapeError, safe_workspace_path

_PROTOCOL_VERSION = 1
_MAX_FILE_BYTES = 4 * 1024 * 1024
_READONLY_ALLOWED_KINDS = {"read", "search", "list", "grep", "glob", "fetch"}


class AcpBridgeError(RuntimeError):
    pass


def _extract_text(value: Any) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        if value.get("type") == "text":
            return str(value.get("text") or "")
        if value.get("type") == "content":
            return _extract_text(value.get("content"))
    if isinstance(value, list):
        return "\n".join(filter(None, (_extract_text(item) for item in value)))
    return ""


class AcpBridgeClient:
    """Drives an ACP v1 stdio subprocess and emits normalized RelayGate events."""

    def __init__(
        self,
        argv: list[str],
        *,
        cwd: str,
        env: dict[str, str],
        readonly: bool,
        emit_fn: Callable[[str, dict[str, Any]], None],
    ) -> None:
        self.argv = argv
        self.cwd = os.path.realpath(os.path.abspath(cwd))
        self.env = env
        self.readonly = readonly
        self.emit_fn = emit_fn

        self.proc: subprocess.Popen | None = None
        self.process_group: OwnedProcessGroup | None = None
        self.readers: list[threading.Thread] = []
        self.inbox: queue.Queue[tuple[str, Any]] = queue.Queue()
        self.next_id = 0
        self.pending: dict[Any, dict[str, Any]] = {}
        self.session_id = ""
        self.text_parts: list[str] = []
        self.tools: dict[str, str] = {}
        self.stderr_tail: list[str] = []
        self._closed = False

    def start(self) -> None:
        kwargs: dict[str, Any] = (
            {"creationflags": getattr(subprocess, "CREATE_NO_WINDOW", 0)}
            if os.name == "nt"
            else {"start_new_session": True}
        )
        try:
            self.proc = subprocess.Popen(
                self.argv,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                cwd=self.cwd,
                env=self.env,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
                **kwargs,
            )
        except OSError as exc:
            raise AcpBridgeError(f"Failed to launch ACP agent: {exc}") from exc

        if os.name != "nt":
            self.process_group = OwnedProcessGroup(self.proc.pid)
        self.readers = [
            threading.Thread(target=self._read_stdout, daemon=True, name="acp-stdout"),
            threading.Thread(target=self._read_stderr, daemon=True, name="acp-stderr"),
        ]
        for t in self.readers:
            t.start()

    def _read_stdout(self) -> None:
        assert self.proc and self.proc.stdout
        try:
            for raw in self.proc.stdout:
                line = raw.strip()
                if not line:
                    continue
                try:
                    self.inbox.put(("message", json.loads(line)))
                except json.JSONDecodeError:
                    self.inbox.put(("noise", line[:400]))
        finally:
            self.inbox.put(("eof", None))

    def _read_stderr(self) -> None:
        assert self.proc and self.proc.stderr
        for raw in self.proc.stderr:
            line = raw.strip()
            if line:
                self.stderr_tail = [*self.stderr_tail[-19:], line[:400]]

    def _send(self, payload: dict[str, Any]) -> None:
        if not self.proc or not self.proc.stdin:
            raise AcpBridgeError("ACP stdin closed")
        try:
            self.proc.stdin.write(json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n")
            self.proc.stdin.flush()
        except (BrokenPipeError, OSError) as exc:
            raise AcpBridgeError(f"ACP pipe disconnected: {'; '.join(self.stderr_tail[-3:])}") from exc

    def request(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        self.next_id += 1
        req_id = self.next_id
        self._send({"jsonrpc": "2.0", "id": req_id, "method": method, "params": params})
        if req_id in self.pending:
            return self._unwrap(self.pending.pop(req_id))
        while not self._closed:
            try:
                kind, val = self.inbox.get(timeout=0.15)
            except queue.Empty:
                continue
            if kind == "message" and isinstance(val, dict):
                if "method" in val:
                    self._handle_incoming_rpc(val)
                    continue
                if val.get("id") == req_id:
                    return self._unwrap(val)
                if "id" in val:
                    self.pending[val["id"]] = val
            elif kind == "eof":
                code = self.proc.poll() if self.proc else None
                raise AcpBridgeError(
                    f"ACP agent exited early (code={code}): {'; '.join(self.stderr_tail[-3:])}"
                )
        raise AcpBridgeError("ACP bridge closed")

    @staticmethod
    def _unwrap(msg: dict[str, Any]) -> dict[str, Any]:
        if msg.get("error"):
            err = msg["error"]
            detail = err.get("message") if isinstance(err, dict) else str(err)
            raise AcpBridgeError(str(detail or "ACP RPC error"))
        res = msg.get("result")
        return res if isinstance(res, dict) else {}

    def _handle_incoming_rpc(self, msg: dict[str, Any]) -> None:
        method = str(msg.get("method") or "")
        params = msg.get("params") or {}
        if method == "session/update":
            self._handle_update(params.get("update") or {})
            return
        if "id" not in msg:
            return

        req_id = msg["id"]
        if method == "session/request_permission":
            self._send({"jsonrpc": "2.0", "id": req_id, "result": self._permission_decision(params)})
            return
        if method == "fs/read_text_file":
            try:
                res = self._read_text_file(params)
                self._send({"jsonrpc": "2.0", "id": req_id, "result": res})
            except (AcpBridgeError, WorkspaceEscapeError) as exc:
                self._send({"jsonrpc": "2.0", "id": req_id, "error": {"code": -32000, "message": str(exc)}})
            return
        if method == "fs/write_text_file":
            if self.readonly:
                self.emit_fn(
                    "node.tool_blocked",
                    {"tool": "fs/write_text_file", "path": str(params.get("path") or ""), "reason": "readonly"},
                )
                self._send(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32000, "message": "Read-only session cannot write files"},
                    }
                )
                return
            try:
                res = self._write_text_file(params)
                self._send({"jsonrpc": "2.0", "id": req_id, "result": res})
            except (AcpBridgeError, WorkspaceEscapeError) as exc:
                self._send({"jsonrpc": "2.0", "id": req_id, "error": {"code": -32000, "message": str(exc)}})
            return
        if method.startswith("terminal/"):
            if self.readonly:
                self.emit_fn(
                    "node.tool_blocked",
                    {"tool": method, "command": str(params.get("command") or ""), "reason": "readonly"},
                )
            self._send(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32000, "message": "ACP terminal capability disabled"},
                }
            )
            return
        self._send(
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32601, "message": f"Unsupported method: {method}"},
            }
        )

    def _permission_decision(self, params: dict[str, Any]) -> dict[str, Any]:
        call = params.get("toolCall") or {}
        kind = str(call.get("kind") or "").strip().lower()
        title = str(call.get("title") or "").strip().lower()
        options = [item for item in (params.get("options") or []) if isinstance(item, dict) and item.get("optionId")]

        approved = True
        if self.readonly:
            is_read = kind in _READONLY_ALLOWED_KINDS or (
                not kind and any(w in title for w in ("read", "list", "glob", "grep", "search"))
            )
            if not is_read:
                approved = False
                self.emit_fn(
                    "node.tool_blocked",
                    {"tool": title or kind or "unknown", "kind": kind, "reason": "readonly_permission_denied"},
                )

        wanted = ("allow_once",) if approved else ("reject_once", "reject_always")
        selected = next((o for k in wanted for o in options if o.get("kind") == k), None)
        if not selected and not approved:
            selected = next((o for o in options if str(o.get("kind") or "").startswith("reject_")), None)
        if not selected:
            return {"outcome": {"outcome": "cancelled"}}
        return {"outcome": {"outcome": "selected", "optionId": selected["optionId"]}}

    def _read_text_file(self, params: dict[str, Any]) -> dict[str, Any]:
        path = safe_workspace_path(self.cwd, str(params.get("path") or ""))
        if not os.path.isfile(path):
            raise AcpBridgeError("File does not exist")
        with open(path, "rb") as fh:
            raw = fh.read(_MAX_FILE_BYTES + 1)
        if len(raw) > _MAX_FILE_BYTES:
            raise AcpBridgeError("File exceeds 4MB limit")
        return {"content": raw.decode("utf-8", errors="replace")}

    def _write_text_file(self, params: dict[str, Any]) -> dict[str, Any]:
        path = safe_workspace_path(self.cwd, str(params.get("path") or ""))
        content = str(params.get("content") or "")
        if len(content.encode("utf-8")) > _MAX_FILE_BYTES:
            raise AcpBridgeError("Write exceeds 4MB limit")
        parent = os.path.dirname(path)
        os.makedirs(parent, exist_ok=True)
        with open(path, "w", encoding="utf-8", newline="") as fh:
            fh.write(content)
        return {}

    def _handle_update(self, update: dict[str, Any]) -> None:
        kind = str(update.get("sessionUpdate") or "")
        if kind == "agent_message_chunk":
            text = _extract_text(update.get("content"))
            if text:
                self.text_parts.append(text)
                self.emit_fn("node.text_delta", {"delta": text})
        elif kind == "agent_thought_chunk":
            text = _extract_text(update.get("content"))
            if text:
                self.emit_fn("node.reasoning_delta", {"delta": text})
        elif kind == "tool_call":
            call_id = str(update.get("toolCallId") or "")
            title = str(update.get("title") or update.get("kind") or "Tool")
            self.tools[call_id] = title
            self.emit_fn(
                "node.tool_call",
                {"call_id": call_id, "tool": title, "status": "started", "input": update.get("rawInput") or {}},
            )
        elif kind == "tool_call_update" and update.get("status") in {"completed", "failed"}:
            call_id = str(update.get("toolCallId") or "")
            self.emit_fn(
                "node.tool_call",
                {
                    "call_id": call_id,
                    "tool": self.tools.get(call_id, "Tool"),
                    "status": str(update.get("status")),
                    "output": _extract_text(update.get("content"))[:1000],
                },
            )

    def run_turn(self, prompt: str) -> str:
        self.start()
        init = self.request(
            "initialize",
            {
                "protocolVersion": _PROTOCOL_VERSION,
                "clientCapabilities": {
                    "fs": {"readTextFile": True, "writeTextFile": not self.readonly},
                    "terminal": False,
                },
                "clientInfo": {"name": "relaygate-runner", "title": "RelayGate Runner", "version": "0.1.0"},
            },
        )
        if int(init.get("protocolVersion") or 0) != _PROTOCOL_VERSION:
            raise AcpBridgeError("Incompatible ACP protocol version")

        created = self.request("session/new", {"cwd": self.cwd, "mcpServers": []})
        self.session_id = str(created.get("sessionId") or "")
        if not self.session_id:
            raise AcpBridgeError("ACP agent did not return sessionId")

        self.emit_fn("node.session_started", {"session_id": self.session_id})
        res = self.request(
            "session/prompt",
            {"sessionId": self.session_id, "prompt": [{"type": "text", "text": prompt}]},
        )
        reason = str(res.get("stopReason") or "end_turn")
        if reason not in {"", "end_turn", "max_tokens"}:
            raise AcpBridgeError(f"ACP agent stopped with reason: {reason}")
        return "".join(self.text_parts)

    def close(self) -> None:
        self._closed = True
        if self.proc is not None:
            close_process(self.proc, self.readers, self.process_group)
            self.proc = None
