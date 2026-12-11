# RelayGate Benchmarks & Verification Artifacts

本目录保存可复现的实测基准报告（均在真实 `MySQL 8.4` + `Redis 7` + 双 Hub 拓扑下采集，无模拟数据）。

## 1. 后端加固与多 Runner 容量压测

- **原始报告**：[hardening_capacity_report.json](hardening_capacity_report.json)
- **复现命令**：
  ```bash
  .venv/bin/python tests/load/bench_capacity_and_fixes.py --out docs/benchmarks/hardening_capacity_report.json
  ```

### 核心实测结果（MySQL 8.4 + Redis 7 + 2× Hub）

| 实验项 | 对比 / 场景 | 关键实测指标 |
| --- | --- | --- |
| **A. `ack_seq` 增量索引扫描** | 10,000 事件（每批 10 条）：全量扫描 `O(N)` vs `seq > base_ack` 覆盖索引增量扫描 | 总耗时 `6,532.0ms → 4,167.4ms`（`1.57×`）；单批 `p95` `9.06ms → 5.76ms`；尾部 20 批均值 `8.29ms → 4.14ms`（`2.0×`）；MySQL `EXPLAIN` 扫描行 **`10,959 → 10`**（`Using where; Using index`） |
| **B. 并发 `Idempotency-Key` 竞态** | 32 并发相同 Key（16 请求打 `hub-1` + 16 请求打 `hub-2`） | `32 / 32` 返回 `201`，`5xx = 0`，唯一 `run_id = 1`，数据库实际创建 Run 数 **`1`**，总耗时 `101.95ms` |
| **C. 跨 Hub 派发延迟** | `POST /api/runs` 打向无 Runner 的 `hub-1`，Runner 连在 `hub-2`（`poll_interval_sec=1.0s`） | 纯轮询 `p50 = 979.1ms` / `p95 = 1,080.0ms` → Redis Control `schedule.wake` 事件驱动 **`p50 = 29.3ms`** / **`p95 = 64.7ms`**（**`p50` 加速 `33.5×`，`p95` 加速 `16.7×`**） |
| **D. 多 Runner 并发容量** | `4 Runner × 4 槽位`（16 并发）× `2 Hub` × `32` 并发 3 节点 Run（96 次派发、704 条事件） | `2.505s` 全部完成（**`12.78 runs/s`**、**`38.33 dispatches/s`**、**`281.07 events/s`**），`duplicate_executions = 0` |

## 2. 其他基准与评测脚本

- **MySQL 索引 / N+1 / 流中吊销 / 故障注入 A/B**：`tests/load/bench_ab_comparisons.py`
- **双 Hub `k6` 混合压测脚本**：`tests/load/k6_dual_hub.js`
- **真模型 EvilGenie / HumanEval+ 评测结果**：[summary_formal_20eg_20he_20261209T044535Z.json](../../tests/load/eval_results/summary_formal_20eg_20he_20261209T044535Z.json)
