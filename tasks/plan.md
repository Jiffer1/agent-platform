# Agent Platform MVP 实施计划

## 目标

让调用方提交一个任务，立即获得 Run ID，通过查询接口观察状态，并在执行结束后获得结果或失败信息。使用确定性的示例任务验证链路，以便开发和测试无需模型 API 密钥。

## 建议的领域模型与接口

- Task 描述任务输入，Run 代表一次实际执行。MVP 的每次提交创建一个 Run，可以先将输入保存在 Run 记录中。
- Run 保存 `id`、`input`、`status`、`created_at`、`started_at`、`finished_at`、`result`、`error`、可空的 `retry_of_run_id`。
- `POST /runs` 接受任务输入，返回 HTTP 202、Run ID 和初始状态 `queued`。
- `GET /runs/{id}` 返回状态、时间戳和结果或简要错误；未知 ID 返回 404。
- `POST /runs/{id}/retry` 为失败的 Run 创建关联的新 Run，复制任务输入并原子写入新的 Outbox 事件，原 Run 保留其终态和执行历史。具体请求幂等性及错误响应在 T01 确定。
- Run 使用六种状态：`queued`、`running`、`retrying`、`blocked`、`succeeded`、`failed`。终态不可被普通更新覆盖，领取任务必须保持原子性。
- 后台执行器通过明确的输入和输出契约调用任务处理逻辑。初期提供确定性成功及失败任务。

这些是待设计评审的提案，评审后将接口及存储操作写入可供各 worktree 共享的契约。

## 架构决策

| 决策 | 选项 | 建议与取舍 |
| --- | --- | --- |
| 后端技术栈 | Python + FastAPI | 已由使用者确认，便于接入后续 Agent 框架和模型 SDK。依赖管理、数据库驱动和迁移工具在 T01 确定。 |
| API、Worker 与任务分发 | C：独立 API、Worker 和消息队列 | 已由使用者确认。数据库保存 Run 的持久状态，消息队列负责分发待执行任务。 |
| 消息队列 | Redis（拟采用 Redis Streams） | 已由使用者确认 Redis。MVP 并发量较低，优先选择轻量方案；具体 Stream、消费组、可靠投递与确认语义待评审。 |
| Run 持久化 | PostgreSQL | 已由使用者确认。未来 Agent 涉及多种 JSON 数据，拟使用 JSONB 保存可变结构的输入和结果，Run ID、状态与时间戳使用明确类型的字段。具体表结构和事务边界待评审。 |
| 数据库与 Redis 的可靠投递 | Transactional Outbox | 已由使用者确认。提交任务时在一个 PostgreSQL 事务中创建 Run 和待投递事件；独立投递器发送 Redis 消息，失败后重试。Worker 通过原子领取防止重复消息造成重复执行。 |
| Worker 中断语义 | 调用结果无法确认时标记失败并由用户主动重试 | 已由使用者确认。前端提供重试按钮，由用户决定是否再次执行；何时允许自动恢复仍待评审。 |
| 人工重试的 Run 身份 | 创建新 Run 并通过 `retry_of_run_id` 关联原 Run | 已由使用者确认。每次执行保留独立的状态、时间戳及结果，原 Run 保留终态。 |
| Run 生命周期 | `queued`、`running`、`retrying`、`blocked`、`succeeded`、`failed` | 已由使用者确认六种状态；具体安全重试条件、重试上限及 blocked 的恢复方式在 T01 评审。 |

## Run 生命周期

| 状态 | 含义 |
| --- | --- |
| `queued` | 等待后台执行。 |
| `running` | Worker 已领取并正在执行。 |
| `retrying` | 发生允许自动重试的暂时性故障，等待再次调度。 |
| `blocked` | 等待外部条件恢复，例如余额不足。 |
| `succeeded` | 执行成功，结果已保存。 |
| `failed` | 执行最终失败，或外部调用结果无法确认；允许用户主动创建新的 Run。 |

拟定的合法转换：`queued -> running`；`running -> succeeded | failed | retrying | blocked`；`retrying -> queued | failed`；`blocked -> queued | failed`。`succeeded` 和 `failed` 为终态。自动重试仅用于能够安全重试的故障，重新调度需与相应状态更新可靠地持久化。外部调用结果无法确认时进入 `failed`，由用户选择是否创建新的 Run。恢复 `blocked` Run 的触发方式待评审。

## 执行路径

1. 客户端向 API 提交任务。
2. API 在同一 PostgreSQL 事务中持久化 `queued` Run 和 Outbox 记录，提交成功后返回 ID。
3. Outbox 投递器发送 Run ID 到 Redis，成功后记录已投递；重复投递由 Worker 原子领取处理。
4. Worker 消费消息，按 Run ID 原子领取任务，将其转换为 `running`。
5. Worker 执行任务并持久化结果或错误，将 Run 转换为终态。
6. 客户端查询 Run，得到最新状态与结果。

## Worktree 开发顺序

| 任务 | 分支建议 | 依赖 | 并行方式 |
| --- | --- | --- | --- |
| T01 项目基础与契约 | `feat/foundation` | 架构评审 | 先合并 |
| T02 Run 持久化 | `feat/run-store` | T01 | 先合并共享状态层 |
| T03 任务提交与查询 | `feat/run-api` | T02 | 与 T04 并行 |
| T04 后台领取与执行 | `feat/worker` | T02 | 与 T03 并行 |
| T04a Outbox 消息投递器 | `feat/outbox-dispatcher` | T02 | 与 T03、T04 并行 |
| T05 端到端与故障验证 | `feat/mvp-integration` | T03、T04、T04a | 集成后执行 |

并行开发从同一个已合并的 `main` 提交创建各分支，API 和 Worker 分别维护自己的入口、实现及测试。共享存储契约变更先协商并合并到 `main`，再同步各分支。

在 T01/T02 合并后，可以从主工作区执行如下命令创建独立 worktree（示例路径在仓库内的忽略目录中）。

```powershell
git worktree add .worktrees/run-api -b feat/run-api main
git worktree add .worktrees/worker -b feat/worker main
git worktree add .worktrees/outbox-dispatcher -b feat/outbox-dispatcher main
git worktree list
```

每个 worktree 使用独立的本地配置和测试数据库，避免会话间争用。提交只包含本任务的代码和测试，经过验证后合并到 `main`。

## 风险与验证边界

| 风险 | MVP 应对 |
| --- | --- |
| 多 Worker 同时领取同一任务 | 原子领取；并发测试验证只有一个领取成功。 |
| 数据库写入与队列投递之间发生故障 | 采用事务 Outbox，覆盖消息未投递及重复投递的场景。 |
| Worker 中断导致 Run 卡在 running | 评审确定超时和恢复策略，并覆盖相应故障测试。 |
| 状态与结果不一致 | 事务内完成终态和结果更新；查询测试验证。 |
| 用户任务输入或密钥进入日志 | 使用结构化错误摘要，避免记录原始敏感输入及凭据。 |
| 多会话修改共享接口 | T01/T02 先行，合并后再基于同一版本并行开发。 |

首版在本地或受控环境中验证。公开云端接入需要先确定身份认证、授权及隔离方案。模型连接、Agent 工具系统、流式事件、取消、自动重试、租户、计费、UI 和部署平台均在后续评审中按进度决定。

## 开发检查点

- [ ] T01/T02 合并：环境可启动，契约明确，持久化和状态转换通过验证。
- [ ] T03/T04/T04a 合并：提交、查询、投递、领取和执行各自通过测试。
- [ ] T05 完成：完整链路在干净环境中可运行，成功与失败用例均可验证，README 包含启动及操作命令。

详细任务与验收见 [todo.md](todo.md)。
