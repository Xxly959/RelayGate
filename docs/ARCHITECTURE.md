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
| `dispatches` | `id (dispatch_id)`, `run_id`, `node_run_id`, `runner_id`, `harness`, `fencing_token`, `state`, `ack_seq`, `max_seq`, `abort_requested_at`, `peer_abort_due_at`, `result_received_at`, `result_status`, `result_outcome`, `created_at`, `finished_at` | 记录每次派发的唯一 `dispatch_id`、`fencing_token` 与同事务结果接收凭据（用于 `job.result.ack` 幂等去重） |
| `run_event_cursors` | `run_id (PK)`, `last_seq` | 按 Run 隔离的事件计数行，写入同事务内 `FOR UPDATE` 串行分配 `run_seq`，消除 MySQL MVCC 并发漏帧 |
| `run_events` | `event_id (BIGINT AUTO_INCREMENT PK)`, `run_id`, `run_seq`, `node_id`, `dispatch_id`, `fencing_token`, `seq`, `event_type`, `payload_json`, `is_stale`, `created_at` | `UNIQUE(dispatch_id, seq)`；`UNIQUE(run_id, run_seq)`；`INDEX(run_id, is_stale, run_seq)`；SSE `Last-Event-ID` 使用 `rseq:<run_seq>`（兼容旧 `event_id` 游标翻译） |
| `proxy_tokens` | `token_hash (PK)`, `dispatch_id`, `run_id`, `node_id`, `max_tokens`, `max_requests`, `used_tokens`, `used_requests`, `estimated_tokens`, `revoked`, `revoke_reason`, `expires_at`, `created_at`, `revoked_at` | 短 TTL 凭据与最终用量审计 |
| `idempotency_keys` | `idempotency_key (PK)`, `route`, `request_hash`, `status_code`, `response_json`, `created_at` | 写接口防重放，同 Key 不同 Payload 返回 `409` |
| `runners` | `runner_id (PK)`, `host`, `hub_instance_id`, `harnesses_json`, `sandbox_mode`, `max_concurrent`, `busy`, `online`, `last_heartbeat_at` | 在线 Runner 与能力目录 |

### 跨表统一锁序、`(dispatch_id, seq)` 幂等写入与按 Run 串行 `run_seq` 策略
- **全局单调锁序（避免死锁与写偏斜）**：同一 Run 的跨表事务严格遵循 `WorkflowRun (L1) → NodeRun (L2, id ASC) → Dispatch (L3, id ASC) → RunEventCursor (L4) → RunEvent (L5)` 的局部偏序；不同 Run 之间完全无全局锁竞争。在 MySQL 8.4 InnoDB `REPEATABLE-READ` 下，状态推进与事件写入前均使用锁定当前读（`FOR UPDATE` / `FOR SHARE`）配合 SQLAlchemy `populate_existing=True` 刷新 identity map，避免旧快照读导致的并行汇合漏推进、返工并发重入或重复帧跳号。
- **统一写入路径与负值哨兵幂等分配 `run_seq`**：无论是 Runner `event.batch` 还是 Hub 合成事件，均先锁定所需 `Dispatch`（L3，若存在）与 `run_event_cursors(run_id)`（L4，MySQL 使用无副作用主键 upsert + `FOR UPDATE`，SQLite 使用行触达写锁），再使用负值临时哨兵 `run_seq = -(idx + 1)` 执行幂等插入：
  - MySQL 通过条件更新保护已可见的记录，SQLite 使用带条件的 `ON CONFLICT DO UPDATE`。同一派发的合法重放可以用实际重放内容替换隔离记录。已经可见的帧始终保留原始内容和序号。
  - 仅为本事务首次变为可见的行（`run_seq < 0`）按 `seq ASC` 分配连续正序号，推进 `last_seq`。重复帧不分配序号，也不广播。
- **增量确认**。按 `(dispatch_id, seq)` 索引扫描可见帧的连续前缀。隔离帧同样先锁当前 Run 的游标行以避免索引锁冲突，但保留 `run_seq=NULL`，不推进 `ack_seq` 或 `max_seq`。
- **派发前复核**。调度器保存候选的返工轮次和令牌，按顺序锁定 Run 与节点后复核依赖、工作区冲突和轮次，再从同一快照构建交接内容。预算超限回调只在当前派发匹配且节点状态转换成功时标记工作流失败。
- **并行任务取消**。返工或失败使其他派发失效时，同一事务写入 `peer_abort_due_at`。提交后、重复结果到达时以及调度维护时均可处理待取消项。每次最多处理 32 条，用 30 秒租约协调多 Hub 重试。撤销凭据并发送或发布取消指令后清除标记。发布成功不保证送达，仍在上报心跳的已失效任务会再次收到取消指令。
- **结果、凭据与完成事件单事务原子提交**：`process_node_completion` 在同一事务内完成节点状态、Run 状态、返工重置、`dispatches.result_received_at`/`result_outcome` 与确定性合成 ID（`hubres:<dispatch_id>:<fencing_token>`）的完成事件（`node.succeeded`/`node.failed`/`node.rework`/`node.blocked`）写入并单次提交；提交前任一异常整体回滚，提交后再执行凭证吊销、Redis 广播、下发 `job.result.ack` 与唤醒调度。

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
        H1->>DB: 按序锁 NodeRun(S)/Dispatch(X)/RunEventCursor(X) + 负值哨兵幂等入库 + 分配 run_seq
        H1->>Red: PUBLISH relaygate:run:<run_id>
        H1-->>R: event.ack {dispatch_id, ack_seq}
        R->>H1: job.result {dispatch_id, fencing_token, status, output}
        H1->>DB: 单事务按序锁 Run/Nodes/Dispatches/Cursor 原子推进状态、写入凭据与 hubres 完成事件
        H1->>Red: PUBLISH 已提交的完成事件 + 吊销 Proxy Token
        H1-->>R: job.result.ack {dispatch_id, fencing_token, outcome, duplicate}
    else 已被人工重派(fencing_token更大) 或已取消/终态
        H1-->>R: welcome {claim_decisions: [{dispatch_id, action: "abort"}]}
        H1-->>R: job.abort {dispatch_id}
        Note over R: Runner 立即终止本地子进程树，旧帧落库标 is_stale=true (run_seq=NULL)
    end

    W->>H2: GET /api/runs/{id}/events (Last-Event-ID: rseq:K)
    H2->>Red: SUBSCRIBE relaygate:run:<run_id>
    H2->>DB: SELECT ... WHERE run_id=:id AND is_stale=FALSE AND run_seq > K ORDER BY run_seq ASC
    loop SSE 推流 + 兜底扫表和解
        Red-->>H2: notify(run_id) -> 查 DB run_seq > last_sent
        H2->>DB: 每 SSE_RECONCILE_INTERVAL_SEC (默认5s) 增量扫表兜底
        H2-->>W: id: rseq:<run_seq>\nevent: <type>\ndata: <json>
    end
```

---

## 5. DAG 状态机与返工 / 崩溃语义

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> queued: 上游均 succeeded 且无同工作区可写冲突
    queued --> running: 派发 dispatch + 签发 Lease & fencing_token
    running --> unknown: Lease+Grace 超时（UPDATE 原子校验 state + fencing_token + lease_expires_at < cutoff）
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

> 进入 `unknown` 后 Hub 不自动重派。若原 Runner 持匹配的 `dispatch_id` 和 `fencing_token` 上报事件或结果，Hub 暂存隔离事件，不确认事件或结果，并关闭连接以触发重新认领。认领成功后，Runner 从本地 Spool 重放未确认数据。已被取代、取消或归属不符的派发仍会收到 `job.abort`。

---

## 6. 零信任 Model Proxy 与流中吊销机制

1. 真实上游密钥（`UPSTREAM_OPENAI_API_KEY`）**仅存在于 Hub 进程环境变量**，永不下发给 Runner 或写入 Harness 子进程环境/配置文件（Pi `models.json` 仅写 `"apiKey": "$RELAYGATE_PROXY_TOKEN"`）。
2. 每次派发签发绑定 `(run_id, node_id, dispatch_id, max_tokens, max_requests, expires_at)` 的短期 Proxy Token，状态存于 `ProxyTokenStore`（Redis 7 Hash+Lua 原子校验扣减 / InMemory `asyncio.Lock` 临界区）。
3. `POST /proxy/v1/chat/completions`：
   - 无效/过期/已吊销 → `401`；超 `max_requests` 或 `max_tokens` → `403 BUDGET_EXCEEDED` 并立即触发节点中止。
   - 若配置了 `REDIS_URL` 但 Redis 失联 → **fail-closed 返回 `503`**。
   - 流式请求自动注入 `stream_options: {"include_usage": true}`（上游报 400 不支持时降级重试）；**每输出一个 SSE chunk 前校验 Token 状态**，若被另一 Hub 实例吊销或超预算，立即断开上游连接并终止下游流，记录 `revoked_mid_stream` 与指标。
   - 结算时优先使用上游返回 `usage`，缺失时按请求与响应总字符数 `ceil(chars / 3.5)` 原子扣除。
