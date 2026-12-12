# 运行与配置

[返回首页](../README.md) · [系统架构](ARCHITECTURE.md) · [故障演练](RELIABILITY.md)

| 目标 | 运行方式 | 额外依赖 |
| --- | --- | --- |
| 体验编程到签收 | [本地工作台](../README.md#快速开始) | Node.js 和 npm |
| 观察丢失确认后的恢复过程 | `.venv/bin/python scripts/demo_fault_recovery.py` | 只需 Python 项目依赖 |
| 让模型实际完成编程任务 | [接入编程工具](#接入编程工具) | 对应 CLI 和兼容的模型服务 |
| 演练跨实例派发 | [双实例部署](#双实例部署) | Docker Compose |

## 接入编程工具

先完成[快速开始](../README.md#快速开始)中的依赖安装和前端构建。如已启动 `start.py`，先按 Ctrl+C 停止它，避免重复启动 Hub。

### 1. 在执行机安装需要的 CLI

可以只选一种。Pi 使用 `pi` 命令，DeepSeek Harness 通过 `dsh-acp` 连接。

```bash
npm install -g @earendil-works/pi-coding-agent
npm install -g @openma/deepseek-harness-acp
```

### 2. 启动 Hub

在第一个终端中配置上游服务。示例使用 OpenAI 兼容的接口，按实际服务替换地址和模型名。请通过本地环境单独提供 `UPSTREAM_OPENAI_API_KEY`，不要把密钥写进代码或提交到仓库。

```bash
export UPSTREAM_OPENAI_BASE_URL="https://api.openai.com/v1"
export UPSTREAM_DEFAULT_MODEL="gpt-4o-mini"
.venv/bin/python -m uvicorn hub.app:create_app --factory --host 127.0.0.1 --port 8000
```

### 3. 启动 Runner

在第二个终端进入同一项目目录，按已安装的工具调整 `--harnesses`。例如只安装 Pi 时填写 `mock,pi`。

```bash
.venv/bin/python -m runner.cli \
  --hub-url ws://127.0.0.1:8000/ws/runners \
  --harnesses mock,pi,dsh \
  --sandbox local
```

打开 [工作台](http://127.0.0.1:8000)，分别选择执行和复核工具。标准交付模板检查 `deliverable.py`，可以用以下需求做第一次试跑。

> 在工作区根目录创建 deliverable.py，实现两个整数相加的函数。运行 python3 deliverable.py --check 时测试正数、负数和零，全部通过后退出码为 0。

真实模型调用会产生费用。请在工作台核对实际调用和用量。默认用量限制见 [Hub 配置](../hub/config.py)。

- **模型代理**。Hub 负责与上游通信，执行端按派发获得短期凭据。远程 Runner 需要能访问 `PROXY_PUBLIC_BASE_URL`，且 Hub 与 Runner 必须能以相同路径访问工作区。
- **执行范围**。本地模式在宿主机执行校验命令。安装 Docker 后可选 `--sandbox docker`，以无网络、非 root 用户运行 `verify`。此选项只影响校验命令，编程工具仍在 Runner 环境运行。请在隔离的开发环境中试用。
- **独立复核**。复核进程只收到结构化交接信息和验收要求。实现见 [Pi 适配器](../runner/adapters/pi_adapter.py)、[DeepSeek ACP 适配器](../runner/adapters/dsh_adapter.py) 和 [执行器](../runner/executor.py)。

## 双实例部署

[Compose 示例](../docker-compose.yml) 启动 Nginx、两个 Hub、一个 Runner、MySQL 8.4 和 Redis 7，使用共享卷保存工作区。先关闭占用本机 8000 端口的服务。

```bash
cp -n .env.example .env
# 首次启动前编辑 .env，设置 MYSQL_ROOT_PASSWORD 和 MYSQL_APP_PASSWORD
docker compose up --build -d
docker compose ps
```

打开 [工作台](http://127.0.0.1:8000)，首先用 Mock 检查工作流。结束后使用 `docker compose down` 停止服务，默认保留数据卷。

> [!IMPORTANT]
> 示例面向本地或受控网络，默认关闭登录。部署到共享环境前需自行设置访问控制。若使用内置登录，需在两个 Hub 的 Compose 环境中显式传入 `AUTH_ENABLED`、`JWT_SECRET` 和初始化管理员配置。Runner 连接校验需在两个 Hub 和 Runner 中配置相同的 `RUNNER_SHARED_SECRET`。仅修改本地 `.env` 不会自动把所有变量传给容器。

### 排查启动问题

| 现象 | 检查方式 |
| --- | --- |
| 能访问 API，首页没有工作台 | 确认 `web/dist/index.html` 存在，构建前端后重启 Hub |
| 任务一直等待 | 查看 `GET /readyz` 和工作台的在线执行机，核对执行机注册的工具是否与模板一致 |
| 需要检查服务状态 | `GET /healthz` 检查进程，`GET /readyz` 查看依赖，`GET /metrics` 查看 Prometheus 指标 |
| 需要定位容器错误 | `docker compose logs --tail=100 hub-1 hub-2 runner` |

更多配置见 [环境变量示例](../.env.example)、[Hub 设置](../hub/config.py) 和 [Runner 设置](../runner/config.py)。
