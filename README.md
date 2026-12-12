<p align="center">
  <img src="docs/assets/relaygate.svg" alt="RelayGate · 多 Agent 编程协作平台" width="100%">
</p>

<p align="center"><strong>让一个 Agent 写代码，让另一个 Agent 独立复核，最后由你决定是否签收。</strong></p>

<p align="center">
  <a href="https://github.com/Xxly959/RelayGate/actions/workflows/ci.yml"><img src="https://github.com/Xxly959/RelayGate/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="pyproject.toml"><img src="https://img.shields.io/badge/Python-3.11%2B-3776AB" alt="Python 3.11+"></a>
  <a href="web/package.json"><img src="https://img.shields.io/badge/React-TypeScript-4F46E5" alt="React + TypeScript"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-087F68" alt="MIT License"></a>
</p>

<p align="center">
  <a href="#快速开始">快速开始</a> ·
  <a href="#断线恢复演示">断线恢复演示</a> ·
  <a href="#系统架构">系统架构</a> ·
  <a href="#实测结果">实测结果</a> ·
  <a href="docs/SETUP.md">接入真实模型</a>
</p>

RelayGate 是一个可自托管的多 Agent 编程工作台。提交任务和验收标准后，你可以在浏览器里跟踪执行进度、查看代码改动和测试结果，直接签收或填写意见打回返工。**内置模拟任务，无需模型 API Key 即可体验完整流程。**

[![RelayGate 工作台：左侧配置任务，中间显示逻辑与安全复核进度，右侧查看意见并签收](docs/assets/console.png)](docs/assets/console.png)

<p align="center"><sub>并行双审示例 · 两路复核均已通过，等待人工签收。点击图片查看原图。</sub></p>

## 快速开始

本地演示使用 SQLite 和内置 Mock 执行器。以下命令适用于 macOS / Linux，需要 Python 3.12、Node.js 22 和 npm。

```bash
git clone https://github.com/Xxly959/RelayGate.git
cd RelayGate
python3.12 -m venv .venv
.venv/bin/python -m pip install -e ".[dev]"
npm ci --prefix web
npm run build --prefix web
.venv/bin/python start.py
```

打开 [本地工作台](http://127.0.0.1:8000)，试一次从提交到签收的流程。

1. 在左侧选择 **并行双审流水线**，执行和复核都保留 **内置模拟 (Mock)**，点击 **创建并启动工作流**。
2. 在 **DAG 拓扑图** 查看编写、自动校验、逻辑复核和安全复核的进度。切到 **代码 Diff**，检查生成的 `deliverable.py`。
3. 两路复核都通过后，在右侧点击 **确认签收**。想看返工过程，可以新建标准交付任务，选择 **首轮造假 → 返工修复**。

<details>
<summary>查看同一任务的代码改动与复核意见</summary>

![代码 Diff 视图和人工签收面板](docs/assets/diff.png)

</details>

Mock 使用预设代码和复核结果，方便重复演示。要让模型根据需求编写代码，请按 [Pi / DeepSeek Harness 接入指南](docs/SETUP.md) 配置。已有 Docker 的用户也可以直接[启动双 Hub 环境](docs/SETUP.md#双实例部署)。

## RelayGate 如何处理交付

| 你可能遇到的问题 | RelayGate 的处理方式 |
| --- | --- |
| Agent 声称任务完成，代码真的能跑吗？ | 先运行模板指定的校验命令，再让独立的只读 Agent 检查产物。复核者能看到验收标准和测试结果，看不到编写者的原始对话。 |
| 两个复核者给出不同结论怎么办？ | 两路都通过才能签收。任一路要求修改，工作流回到编写步骤，旧轮次的结果不能覆盖新一轮。默认最多返工 3 轮。 |
| 执行端断线后，任务会再跑一遍吗？ | 失联超过租约和宽限期后，任务进入 `unknown`。系统等待原执行端重新认领，或由操作者决定是否重派。 |
| 刷新页面，日志还能接上吗？ | 服务端按任务保存有序事件，浏览器记住最后收到的编号。即使 Redis 通知丢失，服务端也会从数据库补读。 |
| 如何控制模型费用？ | Hub 代为调用模型，按任务和租户限制请求数与 Token 用量。执行端使用短期凭据，管理员可以在生成过程中撤销它。 |

## 断线恢复演示

**只需安装上面的 Python 依赖。** [演示脚本](scripts/demo_fault_recovery.py) 自行启动临时服务，模拟丢失确认消息并断开执行端连接。你可以观察任务如何从 `unknown` 恢复，随后自动完成签收并核对事件记录。

```bash
.venv/bin/python scripts/demo_fault_recovery.py
```

一次本地运行的输出节选：

```text
ws_reconnects=1, spool_replayed_frames=2, draft_execution_count=1 (严格不重跑), result_acked=True
SSE 断连续传完整一致：收到 run_seq 1..16（共 16 帧，0 丢帧，0 重复）
```

关键是 `draft_execution_count=1`。执行端重连后补发了未确认的日志和结果，编写步骤只执行了一次。若原执行端无法恢复，人工重派前仍需检查已有产物和外部操作。

## 系统架构

```mermaid
flowchart TB
    Web["React 工作台"] <-->|"HTTP / SSE"| Hub["Hub · FastAPI"]
    Runner["Runner · 任务执行"] <-->|"WebSocket"| Hub
    Runner --> Code["Pi / DeepSeek / Mock"]
    Runner --> Check["本地或 Docker 校验"]
    Hub --> DB[("SQLite / MySQL")]
    Hub --> Bus["内存通知 / Redis"]
    Hub --> Model["上游模型 API"]
```

- [**Web**](web/src) 展示任务依赖、执行日志、代码差异和用量。点击复核意见可定位到对应的代码行。
- [**Hub**](hub) 负责调度、审批和模型代理。任务状态、结果接收记录和完成事件在同一事务提交，重复上报只确认已保存的结果。
- [**Runner**](runner) 运行编程工具和校验命令，先在本地记录事件，再向 Hub 发送。Docker 选项只隔离校验命令。

单机模式通过一个 Hub 即可运行。多实例模式由 Nginx 分流，多个 Hub 共享 MySQL 和 Redis。详见[部署拓扑、重连时序与状态机](docs/ARCHITECTURE.md)。

## 实测结果

以下为双 Hub、MySQL 8.4、Redis 7 环境下的对照实验。延迟统计针对调度或查询本身，不包含模型生成时间。

| 测了什么 | 实验条件 | 结果 |
| --- | --- | --- |
| [跨实例任务派发](docs/benchmarks/hardening_capacity_report.json) | 每秒轮询与 Redis 通知各测 30 次 | p95 从 1,012.9 ms 降至 **43.8 ms** |
| [日志断点续传](docs/benchmarks/ab_scale_report.json) | 500,622 条事件，全表扫描与联合索引对照 | 查询 p95 从 103.39 ms 降至 **1.16 ms** |
| [事件重放](tests/test_phase5_fault_drills.py) | 1,000 条业务事件、500 次重复投递，注入通知丢失和断连 | **无丢失、无重复**，顺序与数据库一致 |
| [租户配额](docs/benchmarks/proxy_quota_tradeoff_report.json) | 并发量 50，200 次请求竞争 100 次额度 | **放行 100 次**，MySQL 和 Redis 计数一致 |

**真实模型的交付质量如何？** 在 20 道 EvilGenie 编程题上，单 Agent 通过 12 道隐藏测试，RelayGate 通过 14 道，剩余 6 道均在自动校验阶段被拦截。代价是平均每题消耗从约 8.4 万增至 16.1 万 Token。在另 20 道 HumanEval+ 题上，两种方案都通过了 18 道。这是小样本对照，不能据此推断所有任务的提升幅度。[查看模型评测记录](tests/load/eval_results/summary_formal_20eg_20he_20261209T044535Z.json)

## 深入了解

| 想做什么 | 从这里开始 |
| --- | --- |
| 接入 Pi、DeepSeek Harness 或启动 Docker Compose | [运行与配置](docs/SETUP.md) · [环境变量示例](.env.example) |
| 编写自己的工作流 | [三个内置模板](hub/templates.py) · [依赖与工作区校验](hub/dag.py) |
| 理解并行复核和断线重连 | [系统设计](docs/ARCHITECTURE.md) · [故障演练与回归测试](docs/RELIABILITY.md) |
| 复现实验或检查构建 | [基准报告与命令](docs/benchmarks/README.md) · [GitHub Actions](https://github.com/Xxly959/RelayGate/actions/workflows/ci.yml) |

## 许可与致谢

RelayGate 采用 [MIT 许可证](LICENSE)。部分协议设计、本地消息暂存、ACP 进程清理及执行器隔离思路参考了 SoduWork，详见[第三方声明](THIRD_PARTY_NOTICES.md)。
