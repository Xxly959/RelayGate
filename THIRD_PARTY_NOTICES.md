# Third-Party Notices

RelayGate is licensed under the MIT License (see `LICENSE`).

## Architectural & Protocol Design References

Selected protocol designs, reliability patterns, and agent runtime isolation mechanisms in RelayGate were inspired by or adapted in concept from the MIT-licensed open-source project **SoduWork** (`mdiri-ai/SoduWork`, Copyright (c) 2026 MDiRi):

- **ACP Subprocess Bridge & Process Group Cleanup**: Inspired by SoduWork's `services/acp_bridge.py`, `services/acp_process.py`, and `services/access_policy.py` (ACP v1 NDJSON JSON-RPC lifecycle, workspace path confinement, deterministic `readonly` permission/write rejection, and POSIX `start_new_session` / `os.killpg` cleanup).
- **WebSocket Control Channel & Handshake Framing**: Inspired by SoduWork's `services/runner_hub.py`, `services/runner_handshake.py`, and `services/ws_frames.py` (hello/welcome negotiation, slot reservation, and connection-identity-safe socket replacement).
- **Local Outbox Spooling**: Inspired by SoduWork's `services/runner_event_outbox.py` (durable local write-ahead persistence prior to transmission and cursor advancement only after Hub ACK).
- **DAG Workflow & Evidence Reference Contracts**: Inspired by SoduWork's `services/workflow_engine.py`, `services/workflow_contracts.py`, and `services/acceptance_evidence_refs.py` (immutable template versioning, structured rework feedback, and fingerprinted evidence validation).
- **Pi & DeepSeek Harness Runtime Isolation**: Inspired by SoduWork's `agent_catalog.json`, `services/pi_runtime_config.py`, `services/dsh_runtime.py`, and `services/dsh_gateway.py` (environment-variable credential references in Pi `models.json`, isolated `PI_CODING_AGENT_DIR` / `DSH_HOME` directories, and DeepSeek Harness ACP gateway environment injection).

All RelayGate source files are cleanly written from scratch for RelayGate's three-tier architecture, keeping only minimal dependencies and zero commercial/enterprise modules.

## Runtime & Ecosystem Dependencies

RelayGate integrates with optional external agent CLIs when configured by the user:
- `@earendil-works/pi-coding-agent` (Pi Coding Agent)
- `@openma/deepseek-harness-acp` (DeepSeek Harness ACP)

And relies on open-source libraries declared in `pyproject.toml` and `web/package.json` (FastAPI, SQLAlchemy, Pydantic, Uvicorn, aiosqlite, asyncmy, cryptography, redis-py, httpx, websockets, PyYAML, React, Vite, Tailwind CSS), each retaining its respective open-source license.
