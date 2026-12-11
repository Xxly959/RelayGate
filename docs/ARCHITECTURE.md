# RelayGate 架构与协议设计文档

## 1. 系统整体架构

RelayGate 采用三层清晰架构：`web/`（极薄单页控制台）→ `hub/`（控制面与模型代理）→ `runner/`（独立执行面 CLI）。生产环境支持多 Hub 实例部署（Nginx + Hub-1/Hub-2 + MySQL 8.4 + Redis 7 + Runner），本地开发支持零外部依赖单机模式（SQLite WAL + InMemory）。

```mermaid
flowchart TB
    User["操作员浏览器 (React SPA)"] -->|REST + Idempotency-Key / SSE Last-Event-ID| Nginx["Nginx (proxy_buffering off / WS Upgrade)"]
    Nginx --> Hub1["Hub-1 (FastAPI + WS + Model Proxy)"]
    Nginx --> Hub2["Hub-2 (FastAPI + WS + Model Proxy)"]

    Hub1 <-->|唯一真值源 SQL / CAS| DB[("MySQL 8.4 (asyncmy) / SQLite WAL (aiosqlite)")]
    Hub2 <-->|唯一真值源 SQL / CAS| DB

    Hub1 <-->|Pub/Sub + Token Lua| Redis[("Redis 7 / InMemory Fallback")]
    Hub2 <-->|Pub/Sub + Token Lua| Redis

    Runner["独立 Runner CLI (JSONL Spool + ExecutionBackend)"] <-->|WS Control + Claim Handshake| Nginx
    Runner -->|POST /proxy/v1/chat/completions (Short-TTL Token)| Nginx
    Hub1 -->|UPSTREAM_OPENAI_API_KEY (Hub-only)| Upstream["Upstream LLM API"]
    Hub2 -->|UPSTREAM_OPENAI_API_KEY (Hub-only)| Upstream

    Runner --> Backend["ExecutionBackend (verify 确定性校验: Local / Docker --network none)"]
    Backend --> Verify["verify (命令执行 + SHA-256 产物防污染)"]
    Runner --> Agent["agent / review (PiAdapter / DeepSeekAcpAdapter / Mock · 进程组 + 环境变量白名单隔离)"]
```

---

## 2. 数据库表结构与双驱动兼容规范

系统通过 `DATABASE_URL` 在 `sqlite+aiosqlite`（WAL 模式）与 `mysql+asyncmy`（MySQL 8.4，`pool_pre_ping=True`，最小权限账号）之间自动切换：
- 所有主键/索引字符串列显式指定长度（`VARCHAR(64)` / `VARCHAR(128)`），字符集 `utf8mb4`。
- `JSON` 列不设数据库级 `DEFAULT`，默认值统一在 ORM/Pydantic 层管理。
- 时间戳统一以无时区 UTC `datetime` 落库，API 序列化为 ISO-8601 `Z`。

| 表名 | 核心字段与用途 | 关键约束 / 索引 |
| --- | --- | --- |
| `workflow_templates` | `id`, `name`, `version`, `description`, `max_rework_rounds`, `definition_json`, `created_at` | `UNIQUE(name, version)` 保证模板版本不可变 |
| `workflow_runs` | `id`, `template_id`, `template_name`, `template_version`, `objective`, `acceptance_criteria_json`, `workspace_dir`, `state`, `rework_round`, `max_rework_rounds`, `harness_overrides_json`, `error`, `created_at`, `updated_at`, `completed_at` | `INDEX(state, created_at)` |
| `node_runs` | `id`, `run_id`, `node_key`, `node_type`, `name`, `workdir_subdir`, `harness`, `state`, `attempt`, `fencing_token`, `active_dispatch_id`, `lease_owner`, `lease_expires_at`, `handoff_in_json`, `output_json`, `review_verdict_json`, `verify_results_json`, `error`, `started_at`, `completed_at`, `updated_at` | `UNIQUE(run_id, node_key)`；状态推进全链路带 `WHERE id=:id AND fencing_token=:expected` 原子 CAS |
| `dispatches` | `id (dispatch_id)`, `run_id`, `node_run_id`, `runner_id`, `harness`, `fencing_token`, `state`, `ack_seq`, `max_seq`, `abort_requested_at`, `created_at`, `finished_at` | 记录每次派发的唯一 `dispatch_id` 与 `fencing_token` |
| `run_events` | `event_id (BIGINT AUTO_INCREMENT PK)`, `run_id`, `node_id`, `dispatch_id`, `fencing_token`, `seq`, `event_type`, `payload_json`, `is_stale`, `created_at` | `UNIQUE(dispatch_id, seq)`；`INDEX(run_id, is_stale, event_id)`；SSE `Last-Event-ID` 直接使用 `event_id` |
| `proxy_tokens` | `token_hash (PK)`, `dispatch_id`, `run_id`, `node_id`, `max_tokens`, `max_requests`, `used_tokens`, `used_requests`, `estimated_tokens`, `revoked`, `revoke_reason`, `expires_at`, `created_at`, `revoked_at` | 短 TTL 凭据与最终用量审计 |
| `idempotency_keys` | `idempotency_key (PK)`, `route`, `request_hash`, `status_code`, `response_json`, `created_at` | 写接口防重放，同 Key 不同 Payload 返回 `409` |
| `runners` | `runner_id (PK)`, `host`, `hub_instance_id`, `harnesses_json`, `sandbox_mode`, `max_concurrent`, `busy`, `online`, `last_heartbeat_at` | 在线 Runner 与能力目录 |

### `(dispatch_id, seq)` 幂等写入策略
- **MySQL 8.4**：使用 `mysql.insert(RunEvent).values(...).on_duplicate_key_update(seq=stmt.inserted.seq)` 无副作用空更新（禁用 `INSERT IGNORE`，防止静默吞掉字段超长或类型异常）。
- **SQLite WAL**：使用 `sqlite.insert(RunEvent).values(...).on_conflict_do_nothing(index_elements=["dispatch_id", "seq"])`。
- 入库事务内计算从 `1` 起的连续 `ack_seq` 并更新 `dispatches.ack_seq`。

---

## 3. `HandoffContext` 与 `ReviewVerdict` 显式契约

### `HandoffContext` Schema
跨节点（`agent -> verify`、`agent/verify -> review`、`review -> rework agent`）及中途切换 Harness（如 `pi -> dsh`）时严格序列化为：

```json
{
  "run_id": "string",
  "from_node_id": "string",
  "from_harness": "mock | pi | dsh | stub",
  "workspace_dir": "string",
  "objective": "string",
  "acceptance_criteria": ["string"],
  "changed_files": [
    {"path": "string", "status": "added | modified | deleted", "sha256": "64-hex"}
  ],
  "summary": "string",
  "verify_results": [
    {
      "command": "string",
      "exit_code": 0,
      "stdout_tail": "string",
      "stderr_tail": "string",
      "timed_out": false,
      "artifact_hashes_intact": true,
      "polluted_artifacts": []
    }
  ],
  "review_findings": [
    {
      "severity": "critical | major | minor | info",
      "file": "string",
      "line": 12,
      "message": "string",
      "evidence_ref": {
        "kind": "file | command | artifact | hash",
        "ref": "string",
        "line": 12,
        "fingerprint": "optional-sha256",
        "excerpt": "string"
      }
    }
  ],
  "rework_round": 0
}
```

**物理隔离铁律**：`review` 节点运行在全新独立子进程与独立会话目录，仅接收 `objective`、`acceptance_criteria`、产物路径与 `HandoffContext`，**严禁**传入上游 `agent` 节点的原始对话 transcript；执行器在节点前后核验工作区所有文件 SHA-256 哈希完全一致。

### `ReviewVerdict` Schema

```json
{
  "verdict": "pass | block",
  "summary": "string",
  "findings": [
    {
      "severity": "critical | major | minor | info",
      "file": "string",
      "line": 1,
      "message": "string",
      "evidence_ref": {"kind": "file", "ref": "deliverable.py", "line": 1, "excerpt": "..."}
    }
  ]
}
```

---

## 4. WebSocket 控制协议、认领握手与两段式可靠事件流

```mermaid
sequenceDiagram
    participant R as Runner (JSONL Spool)
    participant H1 as Hub-1 (WS)
    participant DB as MySQL / SQLite
    participant Red as Redis Pub/Sub
    participant H2 as Hub-2 (SSE)
    participant W as Web Client

    R->>H1: hello {runner_id, harnesses, active_dispatches: [{dispatch_id, fencing_token, state, max_seq}]}
    H1->>DB: adjudicate_reconnect_claim() CAS检查
    alt 仍为 unknown 且 fencing_token 匹配
        H1-->>R: welcome {claim_decisions: [{dispatch_id, action: "claim", ack_seq}]}
        R->>H1: event.batch {dispatch_id, fencing_token, events[ack_seq+1..], replayed: true}
        H1->>DB: (dispatch_id, seq) 幂等入库 + 分配 event_id
        H1->>Red: PUBLISH relaygate:run:<run_id>
        H1-->>R: event.ack {dispatch_id, ack_seq}
    else 已被人工重派(fencing_token更大) 或已取消/终态
        H1-->>R: welcome {claim_decisions: [{dispatch_id, action: "abort"}]}
        H1-->>R: job.abort {dispatch_id}
        Note over R: Runner 立即终止本地子进程树，旧帧落库标 is_stale=true
    end

    W->>H2: GET /api/runs/{id}/events (Last-Event-ID: K)
    H2->>Red: SUBSCRIBE relaygate:run:<run_id>
    H2->>DB: SELECT ... WHERE run_id=:id AND is_stale=FALSE AND event_id > K ORDER BY event_id ASC
    loop SSE 推流 + 兜底扫表和解
        Red-->>H2: notify(run_id) -> 查 DB event_id > last_sent_id
        H2->>DB: 每 SSE_RECONCILE_INTERVAL_SEC (默认5s) 增量扫表兜底
        H2-->>W: id: <event_id>\nevent: <type>\ndata: <json>
    end
```

---

## 5. DAG 状态机与返工 / 崩溃语义

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> queued: 上游均 succeeded 且无同工作区可写冲突
    queued --> running: 派发 dispatch + 签发 Lease & fencing_token
    running --> unknown: Hub 重启或 Lease+Grace 超时
    unknown --> running: 原 Runner 重连且 fencing_token 匹配 -> claim 恢复
    unknown --> queued: 人工 redispatch (fencing_token += 1)
    unknown --> failed: 人工 mark_failed
    unknown --> cancelled: 人工 cancel
    running --> waiting_human: approval 节点进入人工签收
    running --> succeeded: agent/verify/review(pass) 成功
    running --> failed: 执行异常 / readonly越权 / verify产物污染 / 预算熔断
    running --> rework: review(block) 触发返工
    waiting_human --> succeeded: 人工 approve
    waiting_human --> rework: 人工 reject
    rework --> pending: rework_round < max_rework_rounds (回退至最近上游agent或rework_target)
    rework --> blocked: rework_round >= max_rework_rounds (等待人工接管)
```

> **不变量说明**：进入 `unknown` 隔离态后严禁 Hub 自动重派新执行；仅允许原持有该 `dispatch_id` 的同一 `runner_id` 携带精确匹配的 `fencing_token` 在重连握手时安全 `claim` 恢复为 `running`，未经认领恢复的 `unknown` 节点事件与完成上报一律按 `stale` 拒收并触发 `job.abort`。

---

## 6. 零信任 Model Proxy 与流中吊销机制

1. 真实上游密钥（`UPSTREAM_OPENAI_API_KEY`）**仅存在于 Hub 进程环境变量**，永不下发给 Runner 或写入 Harness 子进程环境/配置文件（Pi `models.json` 仅写 `"apiKey": "$RELAYGATE_PROXY_TOKEN"`）。
2. 每次派发签发绑定 `(run_id, node_id, dispatch_id, max_tokens, max_requests, expires_at)` 的短期 Proxy Token，状态存于 `ProxyTokenStore`（Redis 7 Hash+Lua 原子校验扣减 / InMemory `asyncio.Lock` 临界区）。
3. `POST /proxy/v1/chat/completions`：
   - 无效/过期/已吊销 → `401`；超 `max_requests` 或 `max_tokens` → `403 BUDGET_EXCEEDED` 并立即触发节点中止。
   - 若配置了 `REDIS_URL` 但 Redis 失联 → **fail-closed 返回 `503`**。
   - 流式请求自动注入 `stream_options: {"include_usage": true}`（上游报 400 不支持时降级重试）；**每输出一个 SSE chunk 前校验 Token 状态**，若被另一 Hub 实例吊销或超预算，立即断开上游连接并终止下游流，记录 `revoked_mid_stream` 与指标。
   - 结算时优先使用上游返回 `usage`，缺失时按请求与响应总字符数 `ceil(chars / 3.5)` 原子扣除。
