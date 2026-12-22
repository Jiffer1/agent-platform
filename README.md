# Agent Platform

异步对话平台，提供用户名密码登录、独立会话、实时模型与工具输出、执行记录、安全恢复和额度管理。

## 开发

使用 Python 3.12 和独立 Git worktree 开发各模块，以 `main` 为集成分支。

### 从干净 worktree 启动 MVP

准备 Python 3.12、PostgreSQL 16 和 Redis 7 或更高版本，三个应用进程共享数据库和 Redis Stream。以下 PowerShell 命令从仓库根目录执行。

创建独立 Python 环境并安装锁定的依赖：

```powershell
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.lock
Copy-Item .env.example .env
```

使用 Docker 启动本地数据库和消息队列（也可通过 .env 配置已有的独立 PostgreSQL、Redis 实例）。示例密码仅为本地占位值。

```powershell
docker run -d --name agent-platform-postgres -e POSTGRES_USER=agent -e POSTGRES_PASSWORD=placeholder -e POSTGRES_DB=agent -p 127.0.0.1:5432:5432 postgres:16
docker run -d --name agent-platform-redis -p 127.0.0.1:6379:6379 redis:7.4
docker exec agent-platform-postgres pg_isready -U agent -d agent
docker exec agent-platform-redis redis-cli ping
```

待 PostgreSQL 返回 accepting connections、Redis 返回 PONG 后，执行数据库迁移：

```powershell
.venv\Scripts\python.exe -m alembic upgrade head
.venv\Scripts\python.exe -m alembic current
```

另开三个 PowerShell 终端，从同一 worktree 根目录分别启动 API、Outbox 投递器和 Worker：

```powershell
.venv\Scripts\python.exe -m uvicorn agent_platform.api.main:app --host 127.0.0.1 --port 8000
```

```powershell
.venv\Scripts\python.exe -m agent_platform.dispatcher
```

```powershell
.venv\Scripts\python.exe -m agent_platform.worker
```

三个进程均读取 .env 中的连接、Stream 和消费组设置。退出时可在各终端按 Ctrl+C 停止进程。

## 身份与访问

先注册或登录，再调用下文的业务接口。详见 [账户与管理操作](tasks/auth.md)。在同一 PowerShell 终端执行以下示例，后续 Invoke-RestMethod 自动携带会话和防伪请求头。仅在专用开发终端设置这些默认参数，避免将凭据用于其他请求。

```powershell
$base = 'http://127.0.0.1:8000'
$headers = @{'X-CSRF-Protection'='1'}
$credentials = Get-Credential -Message '使用开发账户'
$body = @{username=$credentials.UserName; password=$credentials.GetNetworkCredential().Password} | ConvertTo-Json
Invoke-RestMethod "$base/auth/register" -Method Post -ContentType application/json -Body $body -Headers $headers -SessionVariable login
# 已有用户将 register 改为 login
$login.Headers['X-CSRF-Protection'] = '1'
$PSDefaultParameterValues['Invoke-RestMethod:WebSession'] = $login
```

下文 curl.exe 订阅 SSE 时额外传入 `-b $login.Cookies.GetCookieHeader([uri]$base)`，请勿共享 Cookie。结束后执行 `Invoke-RestMethod "$base/auth/logout" -Method Post`。

### 提交、查询和重试任务

在第四个终端验证健康检查（HTTP 200，返回 `{"status":"ok"}`），并提交确定性成功任务：

```powershell
Invoke-RestMethod http://127.0.0.1:8000/health
$body = @{ task = "echo"; payload = @{ message = "hello" } } | ConvertTo-Json
$run = Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8000/runs -ContentType 'application/json' -Body $body
$run
```

提交返回 HTTP 202 和初始 queued 状态。重复查询直至终态：

```powershell
Invoke-RestMethod "http://127.0.0.1:8000/runs/$($run.id)" | ConvertTo-Json -Depth 10
```

echo 成功时状态为 succeeded，result 与输入 payload 相同。可提交 fail 任务验证失败状态与 error：

```powershell
$failed = Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8000/runs -ContentType 'application/json' -Body '{"task":"fail"}'
Invoke-RestMethod "http://127.0.0.1:8000/runs/$($failed.id)" | ConvertTo-Json -Depth 10
```

待该 Run 状态为 failed 后，使用幂等键创建关联的新 Run。原 Run 保留执行历史：

```powershell
$key = [guid]::NewGuid().ToString()
Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8000/runs/$($failed.id)/retry" -Headers @{ 'Idempotency-Key' = $key }
```

依赖由 `pyproject.toml` 声明，`requirements.lock` 固定含测试依赖的完整安装版本。Linux/macOS 使用 `.venv/bin/python` 和 `cp .env.example .env`。

### 完整测试套件

准备独立的 PostgreSQL 测试数据库和 Redis 测试连接。使用上述容器时，可创建单独的测试数据库：

```powershell
docker exec agent-platform-postgres createdb -U agent agent_test
```

存储和模块集成测试使用随机 schema，端到端测试使用随机名称的临时数据库并启动真实的三个应用进程。测试用户需拥有创建 schema 和数据库（CREATEDB）的权限。测试结束时会关闭启动的进程，清理各自创建的数据库、schema 和 Redis Stream。

```powershell
$env:AGENT_TEST_DATABASE_URL = "postgresql+psycopg://agent:placeholder@localhost:5432/agent_test"
$env:AGENT_TEST_REDIS_URL = "redis://localhost:6379/0"
.venv\Scripts\python.exe -m pytest -q
.venv\Scripts\python.exe -m pip check
```

未设置相应测试连接时，该模块集成测试会跳过。完整验收应同时配置两个连接。仅运行端到端测试：

```powershell
.venv\Scripts\python.exe -m pytest tests/test_e2e.py -q
```

端到端测试覆盖提交及查询、成功及失败、非法输入、未知 Run、自动重试、blocked 恢复、运行中查询、服务重启、Worker 中断及人工重试，以及 Redis 不可用和 Outbox 重复投递恢复。测试将故障注入限制在专用子进程中。

本地验证结束后，停止应用终端及本次启动的 Docker 容器：

```powershell
docker stop agent-platform-postgres agent-platform-redis
```

架构选项、开发顺序与依赖见 [MVP 实施计划](tasks/plan.md)，每个模块的验收标准见 [任务清单](tasks/todo.md)，API、Run 生命周期和存储接口见 [T01 共享契约](tasks/contracts.md)。

本地配置、访问令牌、运行数据及生成文件不得提交。示例配置只使用占位值。

## T06 模型流式调用

在 `.env` 中配置 OpenAI-compatible 服务，`BASE_URL` 指向 API 根路径（例如 `https://api.openai.com/v1`）。适配器自动追加 `/chat/completions`。

```dotenv
AGENT_MODEL_BASE_URL=https://api.openai.com/v1
AGENT_MODEL_API_KEY=
AGENT_MODEL_MODEL=
AGENT_MODEL_TIMEOUT_SECONDS=60
AGENT_MODEL_INCLUDE_USAGE=true
```

设置真实密钥和服务支持的模型名后，可以独立验证模型流式输出（会产生真实模型请求及潜在费用）：

```powershell
.venv\Scripts\python.exe -m agent_platform.models "请用一句话介绍你自己"
```

默认配置缺少密钥或模型名时，命令会报告配置错误。离线测试不依赖真实模型或密钥：

```powershell
.venv\Scripts\python.exe -m pytest tests/test_model_provider.py -q
```

模型契约和失败分类见 [T06 模型接口](tasks/t06-model-provider.md)。

## T07 Agent Run

在 Worker 的 `.env` 中设置上一节的模型服务地址、API key 和模型名，再按 MVP 启动步骤运行 API、Outbox 投递器、Worker。如果 Worker 已运行，修改配置后需重启 Worker。

在 PowerShell 中提交一个真实模型任务（会产生模型请求及潜在费用）：

```powershell
$body = @{ task = 'agent'; payload = @{ messages = @(
    @{ role = 'system'; content = 'Be concise' },
    @{ role = 'user'; content = '请用一句话介绍你自己' }
) } } | ConvertTo-Json -Depth 5
$run = Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8000/runs -ContentType 'application/json' -Body $body
Invoke-RestMethod "http://127.0.0.1:8000/runs/$($run.id)" | ConvertTo-Json -Depth 10
```

重复查询至终态。成功时 `result` 包含 `text`、`finish_reason` 和可空的 `usage`；失败时 `error` 给出分类错误、`result` 为 null。缺少模型配置的 agent Run 会以 `configuration_error` 失败，echo、fail、retry、block 仍可照常运行。明确限流等安全故障沿用自动重试规则，部分输出断流进入 failed 后可通过已有人工重试接口提交关联 Run。

无需真实 API key 的 Runtime 单元测试，以及使用本地可控流式模型服务的完整链路测试：

```powershell
.venv\Scripts\python.exe -m pytest tests/test_agent_runtime.py -q
# 设置前述 AGENT_TEST_DATABASE_URL 和 AGENT_TEST_REDIS_URL 后执行
.venv\Scripts\python.exe -m pytest tests/test_e2e.py -k agent_run_lifecycle -q
```

Agent 的请求、结果及失败契约见 [共享契约](tasks/contracts.md) 中的 T07 Agent 任务。

## T07a 实时 Run 事件与 SSE

启动 API、Outbox 投递器和 Worker 后，在提交 agent Run 后立即打开 SSE 观察其文本增量、模型结束与 Run 状态。PowerShell 中使用 `curl.exe` 关闭输出缓冲：

```powershell
curl.exe -N "http://127.0.0.1:8000/runs/$($run.id)/events"
```

多个终端可独立读取同一个 Run。每条普通 SSE 事件包含 `id`、`event` 和 JSON `data`，记录最近接收的 `id` 后可重新连接（示例 ID 替换为实际收到的值）：

```powershell
$lastId = '1760000000000-0'
curl.exe -N -H "Last-Event-ID: $lastId" "http://127.0.0.1:8000/runs/$($run.id)/events"
```

收到 `run.completed` 或 `run.failed` 后查询 Run 的完整结果。收到 `stream.reset` 表示回放可能不完整，应重新查询；收到 `stream.unavailable` 或 HTTP 503 后可先轮询查询接口，Redis 恢复后再重连。

```powershell
Invoke-RestMethod "http://127.0.0.1:8000/runs/$($run.id)" | ConvertTo-Json -Depth 10
```

实时事件可能在 Redis 故障、裁剪或过期时缺失。已领取 Agent Run 继续执行，PostgreSQL 保存完整最终结果；未投递任务通过原有 Outbox 等待 Redis 恢复。可通过 `.env` 配置事件保留和读取批量（修改后重启对应进程）：

```dotenv
AGENT_EVENT_RETENTION_SECONDS=86400
AGENT_EVENT_MAX_LENGTH=10000
AGENT_EVENT_READ_BATCH=100
```

设置 PostgreSQL 和 Redis 测试连接后，可运行 T07a 的事件及断网验收：

```powershell
.venv\Scripts\python.exe -m pytest tests/test_run_events.py tests/test_e2e.py -k 'event or sse or redis_outage' -q
```

端到端断网用例只切断专用测试栈的 Redis TCP 连接，验证模型在 Redis 不可用时完整完成、故障恢复后没有重复模型调用、终态通知可由 PostgreSQL 兜底，并修复遗漏的终态事件 TTL。详细事件结构及恢复规则见 [T07a 共享契约](tasks/contracts.md#t07a-run-实时事件与-sse)。

## T08a 工具并发执行基础

运行独立工具示例和测试，无需模型凭据、PostgreSQL 或 Redis。

```powershell
.venv\Scripts\python.exe -m agent_platform.tools
.venv\Scripts\python.exe -m pytest tests/test_tools.py -q
```

示例运行两次 `add`，按请求顺序返回调用 ID 和计算结果 5、30。应用代码可通过静态注册表加入其他可信工具。

```python
from agent_platform.tools import ToolCall, ToolExecutor, create_default_registry

executor = ToolExecutor(create_default_registry(), max_concurrency=4, timeout_seconds=10)
results = executor.execute_batch_sync([
    ToolCall(id="sum-1", name="add", arguments={"a": 2, "b": 3}),
    ToolCall(id="sum-2", name="add", arguments={"a": 10, "b": 20}),
])
```

异步调用方使用 `await executor.execute_batch(calls)`。并发上限和每次工具调用的超时通过构造参数配置。同步工具超时后等待后台线程结束并返回 `execution_uncertain`，因此同步调用的实际等待时间可能超过配置的截止时间。完整注册、错误及取消契约见 [T08a 共享契约](tasks/contracts.md#t08a-工具执行)。

## T08b 流式 Function Calling

独立验证模型协议，无需 Redis、PostgreSQL 或真实模型凭据。

```powershell
.venv\Scripts\python.exe -m agent_platform.models --tool-demo --mock 'Please call add with a=2 and b=3'
.venv\Scripts\python.exe -m pytest tests/test_model_provider.py -q
```

模拟示例在收到完整流结束后输出 `ModelCompleted`，包含 `reason: tool_calls`、调用 ID `demo-call`、名称 `add` 和参数 `{"a":2,"b":3}`。工具结果历史消息可由内部代码构造后发送给模型，当前示例仅验证协议。

若已按照 T06 配置真实的 OpenAI-compatible 模型，可以运行以下可选验证命令。模型需支持原生 Function Calling，输出取决于模型是否选择调用工具。

```powershell
.venv\Scripts\python.exe -m agent_platform.models --tool-demo 'Please call add with a=2 and b=3'
```

模型请求、流式增量、结果历史及公共 Run 输入约束见 [T08b 共享契约](tasks/contracts.md#t08b-模型流式工具调用)。

## 许可证

本项目采用 [MIT License](LICENSE)。

## T08c 多轮执行与工具事件

Worker 启动时自动注册服务端的 `add` 工具。按 T07 的方式提交用户消息，例如“请并行调用 add 计算 2+3 和 5+7，再说明结果”，按 T07a 订阅 SSE。模型是否选择调用工具取决于兼容服务。使用本地受控模型验证多工具、限流及结果回填，需先设置测试数据库和 Redis 连接。

```powershell
.venv\Scripts\python.exe -m pytest tests/test_e2e.py::test_tool_loop tests/test_tool_loop.py -q
```

`.env.example` 的 `AGENT_RUNTIME_` 配置分别控制逻辑轮数、工具总调用数、后续每轮额外重试次数、运行秒数、线性退避基数（秒）、工具并发与单工具超时（秒）。修改后重启 Worker。运行预算按单调时钟检查，已开始的同步调用可能晚于截止时间退出。客户端按 attempt、round 区分中间文本与最终回答，完整结果通过 Run 查询校正。

## 连续对话

登录后使用同一个 WebSession，等待 Run 成功再向相同会话提交下一条。独立会话可并行执行。详见 [上下文及分页](tasks/contracts.md#t08d-会话)。

```powershell
$chat = Invoke-RestMethod "$base/conversations" -Method Post -ContentType application/json -Body '{}'
$run = Invoke-RestMethod "$base/conversations/$($chat.id)/runs" -Method Post -ContentType application/json -Body '{"content":"Calculate 2+3"}'
Invoke-RestMethod "$base/runs/$($run.id)"
Invoke-RestMethod "$base/conversations/$($chat.id)/messages"
```

使用 `Invoke-RestMethod "$base/runs/$($run.id)/steps?offset=0&limit=50"` 查询模型各轮、重试及工具记录。详见 [Trace 字段](tasks/contracts.md#t09-执行记录)。

Worker 自动扫描过期租约，按 [Checkpoint 契约](tasks/contracts.md#t10-断点恢复) 接续。可用 `python -m pytest tests/test_checkpoint.py -q` 验证真实 Worker 中断、部分工具完成和终态前恢复。通过 AGENT_RUNTIME_MAX_RECOVERIES 限制自动恢复次数。

使用 `Invoke-RestMethod "$base/quota"` 查看个人可用额度，`/quota/ledger` 查看每次模型调用的预占、结算及成本来源。管理员配置、估算与校正方法见 [额度说明](tasks/quota.md)。示例价格仅为占位值。新用户默认每天 10 万 Token，最多同时保留 20 个活跃任务。
