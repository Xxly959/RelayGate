# 故障演练与回归测试

[返回首页](../README.md) · [架构与协议](ARCHITECTURE.md) · [性能对照实验](benchmarks/README.md)

先按[快速开始](../README.md#快速开始)安装 Python 依赖。以下命令均在仓库根目录执行，无需构建网页。

## 从一次丢失确认开始

```bash
.venv/bin/python scripts/demo_fault_recovery.py
```

执行端已写好代码，Hub 的确认消息却没有送达。此时直接重试编程步骤，可能覆盖已有文件或重复执行外部操作。[演示脚本](../scripts/demo_fault_recovery.py) 主动断开 WebSocket，等待租约过期，再恢复连接。

| 阶段 | 观察点 |
| --- | --- |
| 断开连接 | Runner 将事件写入本地 JSONL，浏览器保留上次收到的事件游标 |
| 租约过期 | 节点变为 `unknown`，Hub 不会把同一步骤自动交给另一台执行机 |
| 重新认领 | Hub 校验执行机、派发 ID 与轮次令牌。仍有执行权的 Runner 补发未确认事件与结果 |
| 人工签收 | 脚本调用签收接口，核对编写步骤执行次数、结果确认状态，以及浏览器与数据库的事件序列 |

这个演练覆盖连接中断时的恢复。若执行机磁盘和工作区一起丢失，必须先核对外部操作，再决定是否人工重派。

## 运行测试

**快速检查**使用 SQLite 和内存组件，覆盖单元、适配器、冒烟及故障恢复测试。

```bash
.venv/bin/python -m pytest -q --ignore=tests/test_phase6_real_env.py \
  -k "not mysql8_redis7 and not test_redis_lua_dual_layer_tenant_quota"
```

**双 Hub 集成测试**需要 MySQL 8.4 和 Redis 7。若未提供测试服务地址，测试会通过 Docker 启动临时容器。也可以像 [CI](../.github/workflows/ci.yml) 一样，设置 `RELAYGATE_TEST_MYSQL_URL` 与 `RELAYGATE_TEST_REDIS_URL`。请使用独立测试环境，测试会创建和删除临时数据库。

```bash
.venv/bin/python -m pytest -v tests/test_phase5_fault_drills.py \
  tests/test_phase7_hardening.py tests/test_reliability_regressions.py \
  -k "mysql8_redis7 or test_redis_lua_dual_layer_tenant_quota"
```

**重复并发双审实验**时，下面的命令把并发通过场景从默认的 5 次提高到 100 次。

```bash
RELAYGATE_P0_CONCURRENT_RUNS=100 .venv/bin/python -m pytest -v \
  tests/test_phase5_fault_drills.py -k test_drill_9
```

[真实工具测试](../tests/test_phase6_real_env.py) 另行检查 Pi、DeepSeek ACP 和 Docker，未安装相应程序时会跳过对应测试。

## 十一组故障演练

在 [test_phase5_fault_drills.py](../tests/test_phase5_fault_drills.py) 中搜索 `test_drill_编号` 可以定位场景。表中列出每组测试要验证的行为。

| 编号 | 注入的故障或竞争 | 预期行为 |
| --- | --- | --- |
| 1 | WebSocket 断开，事件确认丢失 | 重连后补发事件，编写步骤只执行一次 |
| 2 | 超过租约后重连，或操作者已重派 | 只有仍持有执行权的 Runner 可以恢复，旧派发被拒绝 |
| 3 | 模拟提交占位代码、复核尝试修改文件 | 复核保持只读，问题交付触发返工，到达上限后停止 |
| 4 | 模型请求超过预算 | 当前派发中止，失效凭据无法继续使用 |
| 5 | 请求与 Runner 位于不同 Hub，生成中途撤销凭据 | 跨实例调度生效，流式生成中止 |
| 6 | 另一台 Hub 启动，或续租与过期检查同时发生 | 已经续租的任务不会被误判为失联 |
| 7 | 并发事务提交顺序颠倒，浏览器断线 | 按每个工作流的事件序号续传，兼容旧游标 |
| 8 | 结果入库前断线，或返工后确认丢失 | 重发结果不会重复触发返工 |
| 9 | 并行复核同时给出通过或退回意见 | 两路通过后进入人工签收，同一轮最多返工一次 |
| 10 | 1,000 条业务事件加 500 次重复投递，伴随通知丢失和断线 | 内容与数据库逐条一致，隔离事件不进入可见序列 |
| 11 | 状态更新、完成事件写入和确认之间分别中断 | 提交前一起回滚，提交后重发只得到确认，不重复产生完成事件 |

## 三个容易忽略的边界

### 为什么不直接用数据库自增 ID 续传？

事务 A 先取得较小的 ID，事务 B 却可能先提交。如果浏览器先收到 B，并用它的 ID 续传，就会跳过随后提交的 A。RelayGate 在同一工作流内锁定游标行，为首次可见的事件分配连续的 `run_seq`。不同工作流使用各自的游标。

Runner 的 `ack_seq` 只确认本次派发内已连续收到的事件。浏览器的 `Last-Event-ID` 使用整个工作流的 `rseq:N`。同一事件重放时，两端都不需要重新执行任务。

### 复核通过与返工同时到达会怎样？

先锁定工作流，再按固定顺序处理节点和派发。调度器在取得锁后重新检查依赖和轮次，发送前再次确认派发仍然有效。旧轮次即使在模型凭据签发期间失效，也不会作为新任务发送。迟到的预算超限回调只能终止仍匹配的派发。

### 提交后进程退出，如何取消其他执行中的任务？

结果、状态和完成事件在同一事务中提交。需要取消的并行派发也在事务中登记。若 Hub 在提交后退出，其他 Hub 可以通过调度维护任务或重复结果继续处理，执行机的下一次心跳还会补发遗漏的取消通知。

以上边界可在 [专项回归测试](../tests/test_reliability_regressions.py) 中复现。相关实现见 [工作流引擎](../hub/engine.py)、[执行机通信](../hub/runner_hub.py)、[事件仓库](../hub/events.py) 和 [模型代理](../hub/proxy.py)。
