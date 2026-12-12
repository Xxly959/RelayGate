# RelayGate 架构与协议设计文档

[返回首页](../README.md) · [运行与配置](SETUP.md) · [故障演练](RELIABILITY.md)

## 1. 系统整体架构

本地演示使用一个 Hub、SQLite 和内存通知。下图展示 [Docker Compose](../docker-compose.yml) 的双实例拓扑。两个 Hub 共享工作流与事件记录，浏览器和执行端可连接不同实例。

```mermaid
flowchart TB
    Web["浏览器 · React"] <-->|"REST / SSE"| Proxy["Nginx"]
    Runner["Runner · 本地事件日志"] <-->|"WebSocket / 模型请求"| Proxy
    Proxy --> H1["Hub 1 · FastAPI"]
    Proxy --> H2["Hub 2 · FastAPI"]
    H1 --> DB[("MySQL 8.4")]
    H2 --> DB
    H1 <--> Redis[("Redis 7")]
    H2 <--> Redis
    H1 --> Model["上游模型 API"]
    H2 --> Model
```

- **浏览器**通过 REST 创建和审批任务。写请求携带 `Idempotency-Key`，SSE 重连时使用 `Last-Event-ID: rseq:N`。
- **执行端**通过 WebSocket 认领任务、发送心跳和上报结果，通过 `POST /proxy/v1/chat/completions` 请求模型。Pi、DeepSeek ACP 和 Mock 适配器运行在执行端。校验命令可选本地或 Docker 执行。
- **两个 Hub** 将状态和事件写入 MySQL，通过 Redis 通知其他实例并协调模型配额。Nginx 对事件流关闭响应缓冲，并为 WebSocket 转发升级请求。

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
    participant R as Runner
    participant A as Hub 1
    participant D as 数据库
    participant B as Hub 2
    participant W as 浏览器
    R->>A: hello · 上报执行中的派发
    A->>D: 核对执行权和租约
    alt 允许原执行端认领
        A-->>R: claim · 返回 ack_seq
        R->>A: event.batch · 补发未确认事件
        A->>D: 去重并分配 run_seq
        A-->>R: event.ack
        R->>A: job.result
        A->>D: 提交状态、接收凭据和完成事件
        A-->>B: 通过 Redis 通知有新事件
        A-->>R: job.result.ack
    else 派发已失效
        A-->>R: job.abort
    end
    W->>B: SSE 重连 · 携带上次游标
    loop 收到通知或定时补查
        B->>D: 按 run_seq 补读可见事件
        D-->>B: 已提交的增量事件
        B-->>W: SSE 事件和新游标
    end
```

---

## 5. DAG 状态机与返工 / 崩溃语义

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> running: 依赖满足并派发
    pending --> waiting_human: 审批节点就绪
    running --> unknown: 租约过期
    unknown --> running: 原执行端认领
    unknown --> queued: 人工重派
    queued --> running: 重新派发
    unknown --> failed: 人工标记失败
    unknown --> cancelled: 人工取消
    running --> succeeded: 执行成功
    running --> failed: 执行失败
    running --> rework: 复核退回
    waiting_human --> succeeded: 签收
    waiting_human --> rework: 驳回
    rework --> pending: 重置受影响节点
    rework --> blocked: 达到返工上限
```

图中 `rework` 表示返工决策。默认最多返工 3 轮，可通过模板指定 `rework_target`。同一工作区内的写入步骤必须依次执行，显式使用互不重叠子目录的步骤可以并行。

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
