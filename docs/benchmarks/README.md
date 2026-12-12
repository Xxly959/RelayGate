# RelayGate Benchmarks & Verification Artifacts

本目录保存可复现的实测基准报告（均在真实 `MySQL 8.4` + `Redis 7` + 双 Hub 拓扑下采集，无模拟数据；JSON 报告内自动记录 `git_commit`、采集时间、拓扑、样本量与正确性断言）。

## 1. 后端加固、双 Hub 派发与多 Runner 容量压测

- **原始报告**：[hardening_capacity_report.json](hardening_capacity_report.json)（基于提交 `2c7156f5c195` + P0 可靠性修复后重跑，见 JSON 中 `git_commit` / `correctness_assertions`）
- **复现命令**：
  ```bash
  .venv/bin/python tests/load/bench_capacity_and_fixes.py --out docs/benchmarks/hardening_capacity_report.json
  ```

### 核心实测结果（MySQL 8.4 + Redis 7 + 2× Hub · 修复后最新实测）

| 实验项 | 拓扑 / 并发 / 样本量 | 关键实测指标与正确性断言 |
| --- | --- | --- |
| **A. `ack_seq` 增量索引扫描（含按 Run `run_seq` 锁）** | `10,000` 事件（每批 `10` 条，共 `1,000` 批）：全量扫描 `O(N)` vs `seq > base_ack` 覆盖索引增量扫描 | 总耗时 `7,237.0ms → 6,020.1ms`（`1.20×`）；单批 `p50 = 6.63ms → 4.73ms`，`p95 = 11.01ms → 10.45ms`；尾部 20 批均值 `7.57ms → 5.23ms`；MySQL `EXPLAIN` 扫描行 **`10,955 → 10`**（`Using where; Using index`） |
| **B. 并发 `Idempotency-Key` 竞态** | `32` 并发相同 Key（`16` 打 `hub-1` + `16` 打 `hub-2`） | `32 / 32` 返回 `201`，`5xx = 0`，唯一 `run_id = 1`，数据库实际创建 Run 数 **`1`**，总耗时 `132.38ms` |
| **C. 跨 Hub 派发延迟** | `POST /api/runs` 打向无 Runner 的 `hub-1`，Runner 连在 `hub-2`（`poll_interval_sec=1.0s`，各 **`30` 样本**） | 纯轮询 `p50 = 993.7ms` / `p95 = 1,012.9ms` → Redis Control `schedule.wake` 事件驱动 **`p50 = 31.9ms`** / **`p95 = 43.8ms`**（**`p50` 加速 `31.2×`，`p95` 加速 `23.2×`**）<br>_历史对照（P0 修复前 `n=10` 版本）：纯轮询 `p95 = 1,080.0ms` → 事件驱动 `p95 = 64.7ms`_ |
| **D. 多 Runner 并发容量** | `4 Runner × 4 槽位`（`16` 并发）× `2 Hub` × `32` 并发 3 节点 Run（`96` 次派发、`704` 条事件） | `3.916s` 全部完成（**`8.17 runs/s`**、**`24.52 dispatches/s`**、**`179.8 events/s`**）；正确性断言全过：`completed = 32/32`、`duplicate_executions = 0`、`all_dispatches_result_receipted = true`、`all_run_seqs_contiguous = true` |

## 2. MySQL 8.4 大表扩展性、事件可靠性（含并发双写）与 Redis 故障 A/B 基准

- **原始报告**：[ab_scale_report.json](ab_scale_report.json)（P0 `run_seq` 修复后重跑，记录 `git_commit` 与并发双写正确性断言）
- **复现命令**：
  ```bash
  .venv/bin/python tests/load/bench_ab_comparisons.py --out docs/benchmarks/ab_scale_report.json
  ```

### 核心实测结果（10,002 Runs / 40,008 Nodes / 500,622 Events，MySQL 8.4 + Redis 7 + 2× Hub）

| 实验项 | 拓扑 / 并发 / 样本量 | 关键实测指标与正确性断言 |
| --- | --- | --- |
| **Exp 1. 两段式事件流可靠性 + 同 Run 双写并发** | `500` 唯一事件 + `20%` Redis PUBLISH 丢包（`100` 条）+ `15%` 重复重放（`75` 条）+ `3` 次强制 SSE 断连（`rseq:` 游标）；叠加 `2` 并发写者同 Run `121` 帧 + `30` 次丢包 + 断连重连 | 纯 Redis Pub/Sub 丢失 **`100/500`（`20.0%`）** → RelayGate **`0/500` 丢帧（`0.0%`）**、`0` 重复、`exact_db_order_match = true`，快路径 `p50 = 19.43ms / p95 = 33.36ms`，尾包扫表兜底 `p50 = 479.21ms`（`0.5s` 轮询间隔）；并发双写子校验 **`concurrent_dual_writers_exact_match = true`**（`155.4ms`） |
| **Exp 2C. Redis 停服 Fail-Closed** | 运行中停止 Redis 7 容器 | `POST /proxy/v1/chat/completions` 返回 **`503 PROXY_STORE_UNAVAILABLE`**；`GET /readyz` 返回 `200` 且 `status = degraded` |
| **Exp 3A. 50 万事件 SSE 续传查询（`run_seq` 索引）** | `500,622` 行 `run_events`：全表扫描（`IGNORE INDEX`）vs `run_seq` 索引（`30` 次） | `EXPLAIN` 预估扫描行 **`496,281 → 24`**；延迟 `p50 = 96.17ms → 0.74ms`，`p95 = 103.39ms → 1.16ms`（**`89.0×`**） |
| **Exp 3B. 万级 Run 列表查询（limit=50）** | `10,002` 行 `workflow_runs` + `40,008` 行 `node_runs`：N+1（`101` SQL）vs 批量 `IN`（`3` SQL）（`30` 次） | `p50 = 26.23ms → 3.58ms`，`p95 = 31.99ms → 4.15ms`（**`7.7×`**） |
| **Exp 3C/3D. 深分页退化与 Keyset 对比** | `10,002` 行 `workflow_runs`：`OFFSET 0` vs `OFFSET 9000` vs Keyset 游标（`30` 次 SQL / `20` 次 HTTP） | SQL `p50`：`OFFSET 0` `0.24ms` → `OFFSET 9000` `1.09ms`（退化 `4.5×`），Keyset 游标保持 **`0.25ms`**；HTTP `GET /api/runs?limit=50` `p95 = 10.61ms`（offset=0）/ `10.11ms`（offset=9000） |

## 3. 并发有效 Token 配额防超卖与流中检查频率 Trade-off

- **原始报告**：[proxy_quota_tradeoff_report.json](proxy_quota_tradeoff_report.json)
- **复现命令**：
  ```bash
  .venv/bin/python tests/load/bench_proxy_quota_and_tradeoff.py --out docs/benchmarks/proxy_quota_tradeoff_report.json
  ```

### 核心实测结果（MySQL 8.4 + Redis 7 + 2× Hub）

| 实验项 | 场景 | 关键实测指标 |
| --- | --- | --- |
| **P1a. 50 并发租户配额防超卖** | 10 个有效 Token、200 请求跨双 Hub（100 hub-1 + 100 hub-2），租户上限 `100` | 严格放行 **`100/100`**（`upstream_hits = 100`，**`oversell = 0`**，`5xx = 0`）；修复 `_record_usage_audit` 并发丢更新后（原 ORM 读改写仅记入 `5/100`），MySQL 与 Redis 计数一致（`100` 请求 / `2,000` Tokens） |
| **P1b. 40 并发单 Token 预算防超卖** | 1 个有效 Token 并发 40 请求跨双 Hub，节点上限 `20` | 严格放行 `20/20`、`403 BUDGET_EXCEEDED` `20/20`，**`oversell = 0`** |
| **P2. 流中吊销检查频率 Trade-off** | 200 chunk 流（开销测 20 次 @ 0ms；止损测 15 次 @ 20ms/chunk，吊销扫过第 `11..25` 块消除相位偏差） | `every_1_chunk`（默认）：`+0.249ms/chunk`（201 Lua/流）、漏出 **`0.0` 块**（止损 `p50 = 10.9ms`，拦截 `100.0%`）<br>`every_100ms`：`~0ms/chunk`（突发 1 Lua/流）、均值漏出 **`1.8` 块**（`max = 4`，拦截 `99.02%`）<br>`every_10_chunks`：`+0.022ms/chunk`（21 Lua/流）、均值漏出 **`5.13` 块**（`max = 9`，拦截 `97.18%`）<br>`no_mid_stream_check`（基线）：`0` Lua/流、均值漏出 **`181.53` 块**（拦截 `0.0%`） |

## 4. 其他压测与评测脚本

- **双 Hub `k6` 混合压测脚本**：`tests/load/k6_dual_hub.js`
- **真模型 EvilGenie / HumanEval+ 评测结果**：[summary_formal_20eg_20he_20261209T044535Z.json](../../tests/load/eval_results/summary_formal_20eg_20he_20261209T044535Z.json)
