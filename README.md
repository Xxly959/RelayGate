# RelayGate

轻量级、生产级工程风格的分布式多 Harness Agent 编排引擎。系统严格拆分为**控制面（`hub/`）**、**独立执行面（`runner/`）**与**极薄单页控制台（`web/`）**三层，支持零外部依赖单机开发（SQLite WAL + InMemory）与多实例高可用部署（MySQL 8.4 + Redis 7 + Nginx）。

---

## 系统架构

```mermaid
flowchart TB
    Browser["Web SPA (React + TypeScript + Tailwind)"] -->|REST + Idempotency-Key / SSE Last-Event-ID| Nginx["Nginx (SSE proxy_buffering off / WS Upgrade)"]
    Nginx --> Hub1["Hub-1 (FastAPI + WS + Model Proxy)"]
    Nginx --> Hub2["Hub-2 (FastAPI + WS + Model Proxy)"]

    Hub1 <-->|唯一真值源 SQL / fencing_token CAS| DB[("MySQL 8.4 (asyncmy) / SQLite WAL (aiosqlite)")]
    Hub2 <-->|唯一真值源 SQL / fencing_token CAS| DB

    Hub1 <-->|Pub/Sub 广播 + Proxy Token Lua| Redis[("Redis 7 / InMemory Fallback")]
    Hub2 <-->|Pub/Sub 广播 + Proxy Token Lua| Redis

    Runner["独立 Runner CLI (JSONL Spool WAL + ExecutionBackend)"] <-->|WS Control + Claim Handshake| Nginx
    Runner -->|POST /proxy/v1/chat/completions (短 TTL Token)| Nginx
    Hub1 -->|UPSTREAM_OPENAI_API_KEY (仅 Hub 持有)| Upstream["Upstream LLM API"]
    Hub2 -->|UPSTREAM_OPENAI_API_KEY (仅 Hub 持有)| Upstream

    Runner --> Backend["ExecutionBackend (verify 确定性校验: Local / Docker --network none)"]
    Backend --> Verify["verify (命令执行 + SHA-256 产物防污染)"]
    Runner --> Agent["agent / review (PiAdapter / DeepSeekAcpAdapter / Mock · 进程组 + 环境变量白名单隔离)"]
```

---

## 核心设计不变量

1. **DAG 静态并发与返工边界**
   - 节点类型收敛为 `agent`、`verify`、`review`、`approval`，模板不可变版本化（`UNIQUE(name, version)`）。
   - 同工作区内的可写节点（`agent` / `verify`）不得无先后依赖地并行运行；仅当显式声明互不重叠的 `workdir_subdir` 时允许并行，否则静态校验返回 `422`。只读 `review` 节点允许扇出并行。
   - `review` 返回 `block` 或 `approval` 人工驳回时自动回退至拓扑距离最近的上游 `agent`（支持 `rework_target` 显式覆盖），重置路径下游状态并递增 `rework_round`，默认上限 `max_rework_rounds = 3`（可配置 `0..5`），超限转入 `blocked` 终态等待人工接管。

2. **租约、`fencing_token` 与 `unknown` 隔离认领语义**
   - 每次派发递增单调 `fencing_token` 并签发租约 TTL；Hub 重启或租约过宽限期未续约一律转入 `unknown`，**绝不自动重跑有副作用任务**。
   - Runner 重连携带 `active_dispatches` 握手：若仍为 `unknown` 且 `fencing_token` 精确匹配则认领恢复并补发 Spool；若已被人工重派（库内 `fencing_token` 更大）或取消/失败，Hub 立即拒收并下发 `job.abort`，延迟旧帧标记 `is_stale=true` 仅记审计。

3. **物理隔离只读复核与 `HandoffContext`**
   - `review` 节点必启全新独立子进程与独立会话目录，仅接收任务目标、验收标准、产物路径与结构化 `HandoffContext`，**严禁传入上游 `agent` 原始对话 transcript**。
   - `readonly` 在 `HarnessAdapter` 层确定性拦截写入/删除/非白名单写命令，且执行器在节点前后核验工作区 SHA-256 快照一致性。`verify` 与 `agent` 共享同一 `ExecutionBackend`，并在校验前后比对声明产物 SHA-256 防止命令污染产物。

4. **两段式可靠事件流、增量 `ack_seq` 与 5 秒兜底和解**
   - **Runner → Hub**：Runner 先落盘本地 JSONL WAL Spool 并按 `ack_seq` 补发；Hub 通过 `UNIQUE(dispatch_id, seq)` 幂等入库（MySQL 使用 `ON DUPLICATE KEY UPDATE seq=VALUES(seq)`，SQLite 使用 `ON CONFLICT DO NOTHING`），基于覆盖索引按 `seq > base_ack` 增量计算连续 `ack_seq`（避免长任务退化为 `O(N²)`）。
   - **Hub → 前端**：数据库落库为唯一真值源，Redis Pub/Sub 仅做低延迟广播；SSE 使用单调自增主键 `event_id` 作为 `Last-Event-ID`，并在推流循环内每 `SSE_RECONCILE_INTERVAL_SEC`（默认 `5.0s`）执行数据库增量扫表兜底，确保跨实例或 `PUBLISH` 丢失时 0 丢帧、0 重复。

5. **零信任 Model Proxy、双层租户配额与流中吊销**
   - `UPSTREAM_OPENAI_API_KEY` 仅存于 Hub 环境变量，Runner 与 Harness 子进程环境采用严格白名单隔离（Pi `models.json` 仅写 `$RELAYGATE_PROXY_TOKEN`）。
   - 流式代理默认注入 `stream_options: {"include_usage": true}`（上游不支持自动降级），优先按标准 `usage` 结算，缺失时按 `ceil(chars / 3.5)` 原子扣减；同一套 Redis Hash + Lua 原子脚本当中同时支持 **dispatch 预算 + 租户配额双层校验/结算**（超限返回 `403 BUDGET_EXCEEDED` / `TENANT_QUOTA_EXCEEDED` 并立即中止节点）；每个流式 chunk 输出前校验 Token 与租户状态，被吊销或超限立即切断上游并终止下游流（`revoked_mid_stream`）。已配 `REDIS_URL` 但 Redis 失联时坚持 fail-closed 返回 `503`（`/readyz` 在 DB 正常、Redis 异常时返回 `200` 并标记 `status: "degraded"`）。

6. **事件驱动调度、原子幂等与可选多租户 RBAC**
   - **事件驱动调度 + 轮询兜底**：创建 Run、节点完成、审批/重派与 Runner 上线时，通过本地 `asyncio.Event` + 跨 Hub Redis Control 通道广播 `schedule.wake` 立即触发派发，同时保留 `POLL_INTERVAL_SEC` 轮询兜底；调度循环内批量加载模板与节点消除 N+1。
   - **原子先占位 `Idempotency-Key`**：写接口通过 `idempotency_keys` 主键唯一约束先原子插入 `processing` 占位行，并发重复请求短轮询重放同一响应、参数冲突返回 `409`、异常自动清理占位，彻底消除并发竞态 `500`。
   - **可选 JWT + RBAC + 多租户隔离**：开启 `AUTH_ENABLED=true` 后启用 HS256 JWT 登录（`POST /api/auth/login`、`GET /api/auth/me`）、`admin / operator / viewer` 角色控制、租户级 Run 隔离与配额管理（`GET/POST /api/tenants`、`POST /api/users`），并提供 `GET /api/runs/{run_id}/usage` 节点级用量聚合与可选 `RUNNER_SHARED_SECRET` WS 握手鉴权。

---

## 目录结构

- `hub/`：控制面（FastAPI、双驱动 SQLAlchemy、DAG 引擎、EventBus、ProxyTokenStore、Model Proxy、WS Hub、可观测性）
- `runner/`：独立执行面（JSONL Spool WAL、WS 客户端、ExecutionBackend、VerifyExecutor、ACP 桥接与进程组回收、`MockHarnessAdapter` / `PiAdapter` / `DeepSeekAcpAdapter`）
- `web/`：单页控制台（Vite + React + TypeScript + Tailwind，`fetch + ReadableStream` SSE 续传、交互式拓扑分层 DAG 实时状态图与返工回退动画、Unified Diff 查看器与行级 Review 证据定位、Token/租户预算成本面板及可选 JWT 登录）
- `tests/`：分阶段单元测试、适配器隔离测试、端到端冒烟测试、5 个自动化故障演练与 Phase 7 加固测试（并发幂等、增量 ack、事件驱动调度、JWT RBAC 与 Redis Lua 双层租户配额）
- `docs/ARCHITECTURE.md`：架构图、表结构、`HandoffContext` Schema、WS/SSE 协议与状态机说明
- `docs/benchmarks/`：可复现的真实 MySQL 8.4 + Redis 7 + 双 Hub 基准报告与原始日志（见 [docs/benchmarks/README.md](docs/benchmarks/README.md)）
- `.github/workflows/ci.yml`：GitHub Actions CI（`ruff` 代码检查 + 无 Docker 依赖 `pytest` 全量套件 + 前端构建校验）

---

## 快速启动

### 1. 零 API Key 本地单机模式（SQLite WAL + InMemory + Mock Harness）

```bash
# 创建 Python 3.12 虚拟环境并安装依赖
uv venv --python python3.12 .venv
uv pip install --python .venv/bin/python -e ".[dev]"

# 构建前端静态产物（首次或修改 web/ 后执行）
cd web && npm install && npm run build && cd ..

# 一键启动 Hub + 本地 Runner（Web UI 默认运行在 http://127.0.0.1:8000）
.venv/bin/python start.py
```

### 2. 多实例生产拓扑启动（Nginx + 2× Hub + MySQL 8.4 + Redis 7 + Runner）

```bash
cp .env.example .env
# 按需编辑 .env 填入 UPSTREAM_OPENAI_API_KEY 等真实上游配置（.env 已被 .gitignore 忽略）
docker compose up --build -d
```

访问 `http://127.0.0.1:8000` 打开控制台，健康检查与指标端点：
- `GET /healthz`（存活检查）
- `GET /readyz`（DB 连通、Redis 状态与在线 Runner 数）
- `GET /metrics`（Prometheus 文本指标）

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

在本地运行全部测试与 5 个硬核故障演练（场景五会自动拉起并清理临时 `mysql:8.4` 与 `redis:7-alpine` Docker 容器）：

```bash
# 运行全部 5 个阶段测试（含单元测试、适配器隔离测试、冒烟测试与 5 个故障演练）
.venv/bin/pytest tests/ -v

# 单独运行 5 个自动化故障演练
.venv/bin/pytest tests/test_phase5_fault_drills.py -v
```

### 实测覆盖矩阵

| 演练场景 | 验证目标 | 实测结果 |
| --- | --- | --- |
| **场景一**：WS 断线 + ACK 丢失 | 断网不中断本地执行；重连从 `ack_seq` 补发；`(dispatch_id, seq)` 幂等入库 0 重复 0 丢帧；`execution_counts == 1` 不重跑 | `PASSED` |
| **场景二**：租约过期 `unknown` 认领 vs 人工重派 + SSE 续传 | 未重派时匹配 `fencing_token` 安全 `claim` 恢复；已人工重派（token 递增）时旧 Runner 被拒收并收 `abort`、旧帧标 `is_stale`；SSE 携 `Last-Event-ID` 无损续传 | `PASSED` |
| **场景三**：造假交付拦截 + 隔离只读复核 + 返工 3 轮上限 + 人工签收 | 造假经 `verify` + 物理隔离 `review`（零 transcript + `tool_blocked` + SHA-256 不变）结构化 `block`；返工回退最近上游 `agent`；修正后 `pass` 并幂等 `approve`；持续造假 3 轮后转入 `blocked` | `PASSED` |
| **场景四**：零信任 Model Proxy 与预算熔断 | Runner/Spool/子进程零暴露真实 `UPSTREAM_OPENAI_API_KEY`；超 `max_requests` 返回 `403 BUDGET_EXCEEDED` 并中止节点；完成后旧 Token 重放返回 `401` | `PASSED` |
| **场景五**：`MySQL 8.4 + Redis 7 + 2× Hub` 跨实例穿透与流中吊销 | Runner 连 `hub-1`、SSE 连 `hub-2` 实时穿透；丢弃一次 `PUBLISH` 后依靠 `0.2s` 扫表和解 0 丢帧到达；`hub-1` 吊销 Token 后 `hub-2` `<= 1s` 返回 `401` 且进行中的流式响应在下一个 chunk 被主动切断 | `PASSED` |
| **实环境验收**：真 `Pi 0.84.3` + 真 `dsh-acp 0.4.43` + `--sandbox docker` + `Compose/Nginx` + 浏览器 UI | 本机真实 `pi 0.84.3` 与 `dsh-acp 0.4.43`（`@deepseek-ai/dsh 0.2.2-rc.5`）经 Hub Proxy 实跑（含公网 `deepseek-chat` 端到端交付复核）、Docker `--network none --user 65532` 断网与产物防污染、`docker compose up --build` 经 Nginx SSE/WS 跑通、浏览器中文工作台 `F5` 强刷续传与人工签收实操 | `PASSED` |

### 双 Hub 高并发压测（`k6`）

通过 `grafana/k6` 对完整双 Hub 拓扑（`Nginx + 2× Hub + MySQL 8.4 + Redis 7 + Runner`）执行 40 VU、30 秒混合并发压测（健康探活、跨 Hub `Idempotency-Key` 写入/重放/409 冲突、列表读取与 Redis 7 Lua Proxy 401 鉴权）：

```bash
docker compose up -d
COMPOSE_NET=$(docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}' $(docker compose ps -q nginx))
docker run --rm --network "$COMPOSE_NET" -e BASE_URL=http://nginx \
  -v $(pwd)/tests/load:/scripts:ro grafana/k6:latest run /scripts/k6_dual_hub.js
docker compose down -v
```

- **压测实测指标（消除 `GET /api/runs` N+1 并引入分页后）**：
  - 总请求 **`17,515` 次**（**`575.87 req/s`**），`20,369 / 20,369` 断言通过（`100.00%`），`http_req_failed = 0.00%`，`unexpected_5xx = 0`。
  - 全局 `avg = 3.69ms`、`p95 = 11.10ms`；其中 `console_reads` `p95` 由优化前的 `1,292.54ms` 降至 **`10.42ms`**（`124×` 提升），`write_and_idempotency`（创建 `884` Run + `884` 跨 Hub 幂等重放 + `884` `409` 冲突）`p95 = 22.60ms`，`proxy_redis_lua`（`5,794` 次）`p95 = 2.91ms`。
  - 探活流量经 Nginx 均衡分发至 `hub-1`（`781` 次）与 `hub-2`（`646` 次），双 Hub 容器日志零报错。

### 后端加固与多 Runner 容量实测（`MySQL 8.4 + Redis 7 + 2× Hub`）

完整原始 JSON 报告已入库至 [docs/benchmarks/hardening_capacity_report.json](docs/benchmarks/hardening_capacity_report.json)（摘要与复现命令见 [docs/benchmarks/README.md](docs/benchmarks/README.md)）：

- **`ack_seq` 增量索引优化（10,000 事件，每批 10 条）**：总入库耗时由 `6,532.0ms` 降至 **`4,167.4ms`**（`1.57×`），尾部 20 批均值由 `8.29ms` 降至 **`4.14ms`**（`2.0×`），MySQL `EXPLAIN` 扫描行由 **`10,959` 降至 `10`**（`Using where; Using index`）。
- **并发 `Idempotency-Key` 竞态（32 并发跨双 Hub）**：`32 / 32` 返回 `201`，`0` 次 `5xx`，数据库实际仅创建 **`1`** 个 Run（总耗时 `101.95ms`）。
- **事件驱动跨 Hub 派发延迟（`hub-1` 写请求 → `hub-2` Runner 派发，`poll_interval=1.0s`）**：`p50` 由 `979.1ms` 降至 **`29.3ms`**（**`33.5×`**），`p95` 由 `1,080.0ms` 降至 **`64.7ms`**（**`16.7×`**）。
- **多 Runner 并发容量（4 Runner × 4 槽位 = 16 并发，32 并发 3 节点 Run）**：`2.505s` 完成全部 32 个 Run（`96` 次派发、`704` 条事件，**`12.78 runs/s` / `38.33 dispatches/s` / `281.07 events/s`**），`0` 重复执行。

---

## 开源许可与致谢

本项目采用 [MIT License](LICENSE)。部分协议设计、本地 Outbox、ACP 进程组清理与双 Harness 隔离思路参考自 MIT 开源项目 SoduWork，详见 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)。
