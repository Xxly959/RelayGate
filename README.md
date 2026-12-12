# RelayGate

轻量级、生产级工程风格的分布式多 Harness Agent 编排引擎。系统严格拆分为**控制面（`hub/`）**、**独立执行面（`runner/`）**与**极薄单页控制台（`web/`）**三层，支持零外部依赖单机开发（SQLite WAL + InMemory + Mock）与多实例高可用部署（MySQL 8.4 + Redis 7 + Nginx）。

---

## 快速启动（零 API Key 本地 Mock）

### 1. 干净 Checkout 启动本地控制台与 Runner

```bash
# 安装后端依赖（Python 3.12）
uv venv --python python3.12 .venv
uv pip install --python .venv/bin/python -e ".[dev]"

# 可选：构建 Web 控制台静态产物（不构建也可直接调用 API/WS 与故障演示脚本）
cd web && npm install && npm run build && cd ..

# 一键启动 Hub + 本地 Mock Runner（默认仅注册 mock，访问 http://127.0.0.1:8000）
.venv/bin/python start.py
```

### 2. 一键故障恢复演示（无需 API Key / 无需 Docker）

直接运行 [scripts/demo_fault_recovery.py](scripts/demo_fault_recovery.py)，可在 5 秒内看到完整故障时序：**提交任务 → Runner 断线 + ACK 丢失 → 租约过期进入 `unknown` → 重连认领补发 Spool & `job.result.ack` → 人工幂等签收 & SSE 无损续传**：

```bash
.venv/bin/python scripts/demo_fault_recovery.py
```

```text
==> 1. 提交任务（零 API Key · standard-delivery · Mock Harness）
   SSE 已收到前 3 帧，当前游标 cursor=rseq:3 (events=['run.created', 'node.dispatched', 'node.text_delta'])
==> 2. 注入故障：丢弃 event.ack + 强断 Runner WebSocket（本地不中断，持续写入 JSONL Spool）
   节点 draft 已转入 state=unknown (dispatch_id=..., fencing_token=1)
==> 3. 恢复网络：Runner 携 fencing_token 认领重连 -> 补发 Spool -> job.result.ack 确认
   验证指标：ws_reconnects=1, spool_replayed_frames=2, draft_execution_count=1 (严格不重跑), result_acked=True
==> 4. 人工幂等签收（POST /api/runs/{id}/nodes/signoff/approve）与 SSE 无损续传校验
   SSE 断连续传完整一致：收到 run_seq 1..16（共 16 帧，0 丢帧，0 重复）
```

### 3. 多实例生产拓扑启动（Nginx + 2× Hub + MySQL 8.4 + Redis 7 + Runner）

```bash
cp .env.example .env
# 按需编辑 .env 填入 UPSTREAM_OPENAI_API_KEY 等真实上游配置（.env 已被 .gitignore 忽略）
docker compose up --build -d
```

健康检查与指标端点：`GET /healthz`（存活）、`GET /readyz`（DB/Redis/在线 Runner）、`GET /metrics`（Prometheus 指标）。

---

## 系统架构

```mermaid
flowchart TB
    Browser["Web SPA (React + TypeScript + Tailwind)"] -->|REST + Idempotency-Key / SSE Last-Event-ID (rseq:N)| Nginx["Nginx (SSE proxy_buffering off / WS Upgrade)"]
    Nginx --> Hub1["Hub-1 (FastAPI + WS + Model Proxy)"]
    Nginx --> Hub2["Hub-2 (FastAPI + WS + Model Proxy)"]

    Hub1 <-->|唯一真值源 SQL / CAS / run_event_cursors| DB[("MySQL 8.4 (asyncmy) / SQLite WAL (aiosqlite)")]
    Hub2 <-->|唯一真值源 SQL / CAS / run_event_cursors| DB

    Hub1 <-->|Pub/Sub 广播 + schedule.wake + Proxy Token Lua| Redis[("Redis 7 / InMemory Fallback")]
    Hub2 <-->|Pub/Sub 广播 + schedule.wake + Proxy Token Lua| Redis

    Runner["独立 Runner CLI (JSONL Spool WAL + job.result.ack)"] <-->|WS Control + Claim Handshake| Nginx
    Runner -->|POST /proxy/v1/chat/completions (短 TTL Token)| Nginx
    Hub1 -->|UPSTREAM_OPENAI_API_KEY (仅 Hub 持有)| Upstream["Upstream LLM API"]
    Hub2 -->|UPSTREAM_OPENAI_API_KEY (仅 Hub 持有)| Upstream

    Runner --> Backend["ExecutionBackend (verify 确定性校验: Local / Docker --network none)"]
    Backend --> Verify["verify (命令执行 + SHA-256 产物防污染)"]
    Runner --> Agent["agent / review (PiAdapter / DeepSeekAcpAdapter / Mock · 进程组 + 环境变量白名单隔离)"]
```

---

## 关键工程决策与复现

在吸收基础编排与隔离模式（详见 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)）之上，以下三个核心分布式一致性问题在双 Hub + MySQL 8.4 实测中被定位并闭环修复：

1. **双 Hub 滚动重启防误杀与租约过期条件 CAS**（[hub/app.py](hub/app.py#L56-L75)、[hub/engine.py](hub/engine.py#L354-L396)）
   - **原始问题**：早期单个 Hub 启动时会全局扫描 `node_runs WHERE state='running'` 并统一改写为 `unknown`；在双 Hub 环境中，重启 Hub B 会把健康 Hub A 上正在执行的任务标为 `unknown`，导致下一帧 `event.batch` 被判 `is_stale` 并立刻下发 `job.abort` 误杀健康任务。同时 `expire_stale_leases` 的 `UPDATE` 未复核 `lease_expires_at < cutoff`，与并发 `renew_lease` 存在 TOCTOU 覆盖竞态。
   - **实现取舍**：移除启动期全局节点清理（启动时仅重置本实例 `hub_instance_id` 残留的 `runners.online` 标记），所有失联任务统一交由租约+宽限期过期流程处理；`expire_stale_leases` 通过 `transition_node_cas(..., extra_where=(lease_expires_at < cutoff,))` 在单条 SQL 内原子校验 `state`、`fencing_token` 与租约截止时间（依赖 InnoDB `UPDATE` 当前读防覆盖刚续约节点）。
   - **复现与结果**：`.venv/bin/pytest tests/test_phase5_fault_drills.py -k test_drill_6 -v`（已接入 MySQL 8.4 + Redis 7 CI）。重启 Hub B 时 Hub A 长任务无中断完成且 `execution_counts == 1`；Runner 真失联时仅在租约+宽限期后进入 `unknown` 并可凭匹配派发认领恢复。

2. **MySQL 8.4 InnoDB 并发事务下 SSE 漏帧与同派发并发重放根治（统一锁序 + 负值哨兵幂等 `run_seq`）**（[hub/models.py](hub/models.py#L135-L163)、[hub/events.py](hub/events.py#L103-L410)、[web/src/api.ts](web/src/api.ts#L171-L260)）
   - **原始问题**：此前 SSE 直接用全局 `AUTO_INCREMENT` 主键 `event_id` 做游标，并发事务下先拿小 ID 后提交会导致永久漏帧；此外同一 `Dispatch` 并发重放时，若事务已建立旧 MVCC 快照与 ORM 缓存，普通 `SELECT` 查重漏检会错误消耗 `run_event_cursors.last_seq`（造成 `run_seq` 跳号）并使 `ack_seq` 回退为 `0`。
   - **实现取舍**：引入独立计数表 `run_event_cursors(run_id PK, last_seq)` 并与状态机统一跨表锁序（`WorkflowRun → NodeRun → Dispatch → RunEventCursor → RunEvent`）；事件写入先锁定 `Dispatch`（当前读 + `populate_existing=True`）与 `RunEventCursor`，采用负值临时哨兵 `run_seq = -(idx + 1)` 配合无副作用唯一键冲突忽略，仅对本事务真实新增行分配连续正值 `run_seq` 并以带上限 `FOR SHARE` 当前读计算增量 `ack_seq`。
   - **复现与结果**：`.venv/bin/pytest tests/test_phase5_fault_drills.py -k 'test_drill_7 or test_drill_10' -v` 在真实 MySQL 8.4（`REPEATABLE-READ`）上分别复现旧版漏帧与同派发重放 `ACK 1→0→2` / `run_seq=[1,3]`，修复后验证 1,500 次并发重叠投递（1,000 唯一 + 500 重复 + 20 stale + 250 次丢发布 + 2 次 SSE 断线重连）下 0 丢帧、0 重复、`run_seq` 严格连续 `1..1001` 且 `ack_seq=max_seq=1000`。

3. **并行双审汇合串行化、原子完成事件与 `job.result.ack` 闭环**（[hub/engine.py](hub/engine.py)、[hub/runner_hub.py](hub/runner_hub.py)、[runner/ws_client.py](runner/ws_client.py)、[runner/spool.py](runner/spool.py)）
   - **原始问题**：一是 `parallel-review` 两个只读复核在 `REPEATABLE-READ` 下并发提交 `pass` 时各自读取旧快照导致写偏斜，`signoff` 仍为 `pending` 且 `schedule_once` 跳过审批节点无法自愈；二是结果提交与完成事件写入分属两个事务，中间崩溃后重放会直接命中 `duplicate` 分支导致永久缺失 `node.succeeded`/`node.rework` 等完成事件。
   - **实现取舍**：同一 Run 的状态机决策通过 `WorkflowRun → NodeRun(id ASC) → Dispatch(id ASC) → RunEventCursor → RunEvent` 单事务串行化（跨 Run 零全局阻塞），并增加维护期有界游标扫描 `reconcile_stuck_runs` 恢复历史卡住 Run；`process_node_completion` 在同一事务内原子落库节点状态、Run 状态、返工重置、`dispatches` 接收凭据以及确定性合成 ID（`hubres:<dispatch_id>:<token>`）的完成事件，提交后再吊销凭证、广播事件并下发 `job.result.ack`，Runner 仅在校验匹配 `fencing_token` 后确认 `result_acked=true`。
   - **复现与结果**：`.venv/bin/pytest tests/test_phase5_fault_drills.py -k 'test_drill_8 or test_drill_9 or test_drill_11' -v` 在真实 MySQL 8.4 + Redis 7 上验证并行双审 100/100 独立 Run 直接进入 `waiting_human`（审批后全部 `succeeded`）、7 类结果故障注入矩阵与 5 种 outcome 分支均原子提交/回滚且重复投递仅产生 1 条完成事件、故障实验中单次派发实际执行计数均为 1。

---

## 核心设计不变量

1. **DAG 静态并发与返工边界**
   - 节点类型收敛为 `agent`、`verify`、`review`、`approval`，模板不可变版本化（`UNIQUE(name, version)`）。
   - 同工作区内的可写节点（`agent` / `verify`）不得无先后依赖地并行运行；仅当显式声明互不重叠的 `workdir_subdir` 时允许并行，否则静态校验返回 `422`。只读 `review` 节点允许扇出并行。
   - `review` 返回 `block` 或 `approval` 人工驳回时自动回退至拓扑距离最近的上游 `agent`（支持 `rework_target` 显式覆盖），重置路径下游状态并递增 `rework_round`，默认上限 `max_rework_rounds = 3`（可配置 `0..5`），超限转入 `blocked` 终态等待人工接管。

2. **租约、`fencing_token` 与 `unknown` 隔离认领语义**
   - 每次派发递增单调 `fencing_token` 并签发租约 TTL；单个 Hub 滚动重启不触发全局清理，仅在租约过宽限期且条件 CAS 校验 `state`、`fencing_token` 与 `lease_expires_at < cutoff` 通过后才转入 `unknown`，**绝不自动重跑有副作用任务**。
   - Runner 重连携带 `active_dispatches` 握手：若仍为 `unknown`/`running` 且 `fencing_token` 精确匹配则认领恢复并补发 Spool 及未确认 `job.result`；若已被人工重派（库内 `fencing_token` 更大）或取消/失败，Hub 立即拒收并下发 `job.abort`，延迟旧帧标记 `is_stale=true`（`run_seq=NULL`）仅记审计。

3. **物理隔离只读复核与 `HandoffContext`**
   - `review` 节点必启全新独立子进程与独立会话目录，仅接收任务目标、验收标准、产物路径与结构化 `HandoffContext`，**严禁传入上游 `agent` 原始对话 transcript**。
   - `readonly` 在 `HarnessAdapter` 层确定性拦截写入/删除/非白名单写命令，且执行器在节点前后核验工作区 SHA-256 快照一致性。`verify` 与 `agent` 共享同一 `ExecutionBackend`，并在校验前后比对声明产物 SHA-256 防止命令污染产物。

4. **两段式可靠事件流、按 Run `run_seq` 游标与 5 秒兜底和解**
   - **Runner → Hub**：Runner 先落盘本地 JSONL WAL Spool 并按 `ack_seq` 补发事件、按 `job.result.ack` 确认终态结果；Hub 统一经 `run_event_cursors` 行锁同事务分配连续 `run_seq`，并通过 `UNIQUE(dispatch_id, seq)` 幂等入库与覆盖索引增量计算 `ack_seq`。
   - **Hub → 前端**：数据库落库为唯一真值源，Redis Pub/Sub 仅做低延迟广播；SSE 使用版本化游标 `id: rseq:<run_seq>` 作为 `Last-Event-ID`（兼容旧 `event_id` 游标自动转换），并在推流循环内每 `SSE_RECONCILE_INTERVAL_SEC`（默认 `5.0s`）执行数据库增量扫表兜底，确保并发写、跨实例或 `PUBLISH` 丢失时 0 丢帧、0 重复、顺序一致。

5. **零信任 Model Proxy、双层租户配额与流中吊销**
   - `UPSTREAM_OPENAI_API_KEY` 仅存于 Hub 环境变量，Runner 与 Harness 子进程环境采用严格白名单隔离（Pi `models.json` 仅写 `$RELAYGATE_PROXY_TOKEN`）。
   - 流式代理默认注入 `stream_options: {"include_usage": true}`（上游不支持自动降级），优先按标准 `usage` 结算，缺失时按 `ceil(chars / 3.5)` 原子扣减；同一套 Redis Hash + Lua 原子脚本同时支持 **dispatch 预算 + 租户配额双层校验/结算**；每个流式 chunk 输出前校验 Token 与租户状态，被吊销或超限立即切断上游并终止下游流（`revoked_mid_stream`）。已配 `REDIS_URL` 但 Redis 失联时坚持 fail-closed 返回 `503`。

6. **事件驱动调度、原子幂等与可选多租户 RBAC**
   - **事件驱动调度 + 轮询兜底**：创建 Run、节点完成、审批/重派与 Runner 上线时，通过本地 `asyncio.Event` + 跨 Hub Redis Control 通道广播 `schedule.wake` 立即触发派发，同时保留 `POLL_INTERVAL_SEC` 轮询兜底；调度循环内批量加载模板与节点消除 N+1。
   - **原子先占位 `Idempotency-Key`**：写接口通过 `idempotency_keys` 主键唯一约束先原子插入 `processing` 占位行，并发重复请求短轮询重放同一响应、参数冲突返回 `409`、异常自动清理占位。
   - **可选 JWT + RBAC + 多租户隔离**：开启 `AUTH_ENABLED=true` 后启用 HS256 JWT 登录、`admin / operator / viewer` 角色控制、租户级 Run 隔离与配额管理，并提供 `GET /api/runs/{run_id}/usage`、`GET /api/runs/{run_id}/artifacts` 与可选 `RUNNER_SHARED_SECRET` WS 握手鉴权。

---

## 目录结构

- `hub/`：控制面（FastAPI、双驱动 SQLAlchemy、DAG 引擎、按 Run 序列化事件仓、EventBus、ProxyTokenStore、Model Proxy、WS Hub、可观测性）
- `runner/`：独立执行面（JSONL Spool WAL、`job.result.ack` 客户端、ExecutionBackend、VerifyExecutor、ACP 桥接与进程组回收、`MockHarnessAdapter` / `PiAdapter` / `DeepSeekAcpAdapter`）
- `web/`：单页控制台（Vite + React + TypeScript + Tailwind，`fetch + ReadableStream` `rseq:` SSE 续传与旧游标迁移、交互式拓扑分层 DAG 实时状态图、Unified Diff 查看器与行级 Review 证据定位、Token/租户预算成本面板及可选 JWT 登录）
- `scripts/`：零 API Key 故障恢复一键演示脚本（`scripts/demo_fault_recovery.py`）
- `tests/`：分阶段单元测试、适配器隔离测试、端到端冒烟测试、8 个自动化故障演练（含真实 MySQL 8.4 + Redis 7 回归）与 Phase 7 加固测试
- `docs/ARCHITECTURE.md`：架构图、表结构、`HandoffContext` Schema、WS/SSE 协议与状态机说明
- `docs/benchmarks/`：可复现的真实 MySQL 8.4 + Redis 7 + 双 Hub 基准报告与原始 JSON（见 [docs/benchmarks/README.md](docs/benchmarks/README.md)）
- `.github/workflows/ci.yml`：GitHub Actions CI（`ruff` + 无 Docker 单测 + **真实 `mysql:8.4` + `redis:7-alpine` 故障回归作业** + 前端构建校验）

---

## 真实 Pi 与 DeepSeek Harness 接入指南

1. **在 Hub 侧配置上游模型网关**（真实 Key 仅保存在 Hub 环境）：
   ```bash
   export UPSTREAM_OPENAI_BASE_URL="https://api.openai.com/v1"
   export UPSTREAM_OPENAI_API_KEY="sk-your-real-key"
   export UPSTREAM_DEFAULT_MODEL="gpt-4o-mini"
   ```

2. **在 Runner 所在机器安装两个受支持的 Harness CLI**：
   ```bash
   # Pi Coding Agent
   npm install -g @earendil-works/pi-coding-agent
   # DeepSeek Harness ACP
   npm install -g @openma/deepseek-harness-acp
   ```

3. **启动 Runner（可选为 `verify` 确定性校验开启 Docker 无网络沙箱）**：
   ```bash
   .venv/bin/python -m runner.cli \
     --hub-url ws://127.0.0.1:8000/ws/runners \
     --harnesses mock,pi,dsh \
     --sandbox local   # 或 --sandbox docker（仅作用于 verify 校验命令：--network none --user 65532）
   ```
   - `PiAdapter` 在独立 `PI_CODING_AGENT_DIR` 写入仅含 `"apiKey": "$RELAYGATE_PROXY_TOKEN"` 的 `models.json`，`readonly` 模式下启用 `--no-extensions --tools read,grep,find,ls` 与 tool-hook 扩展拦截写操作（需连接 Hub Proxy，运行在隔离进程组与环境变量白名单中）。
   - `DeepSeekAcpAdapter` 分配独立 `DSH_HOME` 并通过 ACP v1 stdio JSON-RPC 与 `dsh-acp` 通信，`readonly` 模式下确定性拒绝 `fs/write_text_file` 与非只读权限请求，并在中止时回收整棵 POSIX 进程组。

---

## 故障演练复现命令与实测结果

在本地运行全部测试与 8 个硬核故障演练（场景 5–8 会自动拉起并复用一组临时 `mysql:8.4` 与 `redis:7-alpine` Docker 容器；CI 中通过 GitHub Actions `services` 直接执行）：

```bash
# 运行除真模型实环境外全部测试（含单元测试、适配器隔离、冒烟与 8 个故障演练）
.venv/bin/pytest tests/ --ignore=tests/test_phase6_real_env.py -v

# 单独运行 8 个自动化故障演练
.venv/bin/pytest tests/test_phase5_fault_drills.py -v
```

### 实测覆盖矩阵

| 演练场景 | 验证目标 | 实测结果 |
| --- | --- | --- |
| **场景一**：WS 断线 + ACK 丢失 | 断网不中断本地执行；重连从 `ack_seq` 补发；`(dispatch_id, seq)` 幂等入库 0 重复 0 丢帧；`execution_counts == 1` 不重跑 | `PASSED` |
| **场景二**：租约过期 `unknown` 认领 vs 人工重派 + SSE 续传 | 未重派时匹配 `fencing_token` 安全 `claim` 恢复；已人工重派（token 递增）时旧 Runner 被拒收并收 `abort`、旧帧标 `is_stale`；SSE 携 `rseq:` 无损续传 | `PASSED` |
| **场景三**：造假交付拦截 + 隔离只读复核 + 返工 3 轮上限 + 人工签收 | 造假经 `verify` + 物理隔离 `review`（零 transcript + `tool_blocked` + SHA-256 不变）结构化 `block`；返工回退最近上游 `agent`；修正后 `pass` 并幂等 `approve`；持续造假 3 轮后转入 `blocked` | `PASSED` |
| **场景四**：零信任 Model Proxy 与预算熔断 | Runner/Spool/子进程零暴露真实 `UPSTREAM_OPENAI_API_KEY`；超 `max_requests` 返回 `403 BUDGET_EXCEEDED` 并中止节点；完成后旧 Token 重放返回 `401` | `PASSED` |
| **场景五**：`MySQL 8.4 + Redis 7 + 2× Hub` 跨实例穿透与流中吊销 | Runner 连 `hub-1`、SSE 连 `hub-2` 实时穿透；丢弃 `PUBLISH` 后依靠扫表和解 0 丢帧到达；`hub-1` 吊销 Token 后 `hub-2` `<= 1s` 返回 `401` 且进行中的流式响应在下一个 chunk 被主动切断 | `PASSED` |
| **场景六（CI 门槛）**：双 Hub 滚动重启 + 租约过期 TOCTOU | 重启 Hub B 时连接 Hub A 的长任务继续完成且 `execution_counts == 1`；Runner 真失联时仅过租约+宽限期才进入 `unknown` 并可认领恢复；并发 `renew_lease` 不被过期更新覆盖 | `PASSED` |
| **场景七（CI 门槛）**：MySQL 并发写事务 SSE 漏帧复现 + `run_seq` 零漏帧与旧游标迁移 | 在真实 MySQL 8.4 上先稳定复现旧 `event_id` 漏帧，再验证按 Run 行锁 `run_seq` 在并发双写 + Redis 丢包 + 断连重连下完整无缺无重、顺序一致，并验证存量回填与旧 `event_id` 游标续传 | `PASSED` |
| **场景八（CI 门槛）**：Runner `job.result.ack`（落库前断线 + 返工 ACK 丢失） | 落库前断线时重连只重发结果不重跑 Agent；`review(block)` 返工已落库但 `job.result.ack` 丢失时，重发结果幂等 ACK、返工仅触发 1 次、过期 `fencing_token` 仍被拒收 | `PASSED` |
| **场景九（CI 门槛 · P0）**：并行双审并发汇合 + 混合返工 + 历史和解 + 跨 Run 隔离 | 双 Hub + MySQL 8.4 `REPEATABLE-READ` 下 100/100 并发双 pass 直接进入 `waiting_human` 且审批后 `succeeded`；`pass+block` / `block+block` 每轮最多返工 1 次；无 Runner 维护批次可恢复历史卡住 Run；Run A 持锁不阻塞 Run B | `PASSED` |
| **场景十（CI 门槛 · P1-A）**：同一 Dispatch 并发重放 + 1,500 次投递压测 + 回滚无空洞 | 旧快照会话重放返回单调 `ACK 1→1→2`、`run_seq=[1,2]`；1,500 次并发重叠投递对应恰好 1,000 条唯一业务事件且 payload 全量一致、`stale` 帧不入 SSE、提交前异常回滚不留序号空洞 | `PASSED` |
| **场景十一（CI 门槛 · P1-B）**：节点结果、接收凭据与完成事件原子提交（MySQL + SQLite） | 覆盖 7 类故障注入矩阵、5 种 outcome 分支、10 次并发重投、`event.ack` 与 `job.result.ack` 同时丢失、同派发 `event.batch`/`job.result` 并发无死锁、旧版凭据兼容与跨 Hub SSE 补扫 | `PASSED` |
| **实环境验收**：真 `Pi 0.84.3` + 真 `dsh-acp 0.4.43` + `--sandbox docker` + `Compose/Nginx` + 浏览器 UI | 本机真实 `pi 0.84.3` 与 `dsh-acp 0.4.43` 经 Hub Proxy 实跑、Docker `--network none --user 65532` 断网与产物防污染、`docker compose up --build` 经 Nginx SSE/WS 跑通、浏览器中文工作台强刷续传与人工签收实操 | `PASSED` |

### 双 Hub 基准实测摘要（`MySQL 8.4 + Redis 7 + 2× Hub`）

完整原始 JSON 报告与复现命令见 [docs/benchmarks/README.md](docs/benchmarks/README.md)（P0 修复后最新实测，记录 `git_commit` 与正确性断言）：

- **事件驱动跨 Hub 派发延迟（`hub-1` 写请求 → `hub-2` Runner 派发，`poll_interval=1.0s`，`n=30`）**：`p50` 由 `993.7ms` 降至 **`31.9ms`**（**`31.2×`**），`p95` 由 `1,012.9ms` 降至 **`43.8ms`**（**`23.2×`**；历史 `n=10` 基线 `1,080.0ms → 64.7ms`）。
- **两段式事件流 + 同 Run 并发双写（`500` 唯一事件 + `121` 并发双写事件，叠加 20–25% Redis 丢包与多次强制 SSE 断连）**：纯 Pub/Sub 丢失 `20.0%`，RelayGate **`0` 丢帧、`0` 重复、`exact_db_order_match = true`**，快路径 `p50 = 19.43ms / p95 = 33.36ms`；`500,622` 行 `run_events` 下 `run_seq` 索引续传 `p95` 由 `103.39ms` 降至 **`1.16ms`**（**`89.0×`**）。
- **多 Runner 并发容量（`4 Runner × 4 槽位 = 16 并发`，`32` 并发 3 节点 Run，`96` 次派发、`704` 条事件）**：`3.916s` 全部完成（**`8.17 runs/s` / `24.52 dispatches/s` / `179.8 events/s`**），`duplicate_executions = 0`、全部 `Dispatch` 持结果接收凭据、全部 Run 的 `run_seq` 连续无缺口。
- **并发 `Idempotency-Key` 竞态（32 并发跨双 Hub）**：`32 / 32` 返回 `201`，`0` 次 `5xx`，数据库实际仅创建 **`1`** 个 Run（`132.38ms`）。
- **双 Hub `k6` 混合压测（40 VU / 30s，Nginx + 2× Hub + MySQL 8.4 + Redis 7）**：`17,515` 次请求（`575.87 req/s`），`20,369 / 20,369` 断言通过，`http_req_failed = 0.00%`，全局 `p95 = 11.10ms`。

---

## 开源许可与致谢

本项目采用 [MIT License](LICENSE)。部分协议设计、本地 Outbox、ACP 进程组清理与双 Harness 隔离思路参考自 MIT 开源项目 SoduWork，详见 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)。
