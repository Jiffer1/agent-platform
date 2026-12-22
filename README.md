# Agent Platform

云端 Agent 平台，提供异步任务提交、执行状态跟踪和结果查询。

## MVP

- 提交任务并创建 Run。
- 查询 Run 状态：`queued`、`running`、`retrying`、`blocked`、`succeeded`、`failed`。
- 在后台执行一个可重复验证的任务。
- 持久化执行结果或失败信息，供客户端查询。

第一版先验证任务执行完整链路。模型接入、工具调用、权限体系、多租户及分布式部署根据后续需求逐步设计。

## 开发

使用 Python 3.12 和独立 Git worktree 开发各模块，以 `main` 为集成分支。

在 PowerShell 中从仓库根目录执行：

```powershell
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.lock
Copy-Item .env.example .env
.venv\Scripts\python.exe -m uvicorn agent_platform.api.main:app --host 127.0.0.1 --port 8000
```

另开终端验证健康检查和运行测试：

```powershell
Invoke-RestMethod http://127.0.0.1:8000/health
.venv\Scripts\python.exe -m pytest -q
```

健康检查返回 HTTP 200 和 `{"status":"ok"}`，表示 API 进程正常。T01 健康检查及契约测试无需启动 PostgreSQL 或 Redis。后续模块使用 .env 配置各自的测试数据库及 Redis Stream。

依赖由 `pyproject.toml` 声明，`requirements.lock` 固定含测试依赖的完整安装版本。Linux/macOS 使用 `.venv/bin/python` 和 `cp .env.example .env`。

架构选项、开发顺序与依赖见 [MVP 实施计划](tasks/plan.md)，每个模块的验收标准见 [任务清单](tasks/todo.md)，API、Run 生命周期和存储接口见 [T01 共享契约](tasks/contracts.md)。

本地配置、访问令牌、运行数据及生成文件不得提交。示例配置只使用占位值。
