# Agent Platform MVP 实施计划

## 目标

让调用方提交一个任务，立即获得 Run ID，通过查询接口观察状态，并在执行结束后获得结果或失败信息。使用确定性的示例任务验证链路，以便开发和测试无需模型 API 密钥。

## 建议的领域模型与接口

- Task 描述任务输入，Run 代表一次实际执行。MVP 的每次提交创建一个 Run，可以先将输入保存在 Run 记录中。
- Run 保存 `id`、`input`、`status`、`created_at`、`started_at`、`finished_at`、`result`、`error`。
- `POST /runs` 接受任务输入，返回 HTTP 202、Run ID 和初始状态 `queued`。
- `GET /runs/{id}` 返回状态、时间戳和结果或简要错误；未知 ID 返回 404。
- 状态转换为 `queued -> running -> succeeded | failed`。终态不可被普通更新覆盖，领取任务必须保持原子性。
- 后台执行器通过明确的输入和输出契约调用任务处理逻辑。初期提供确定性成功及失败任务。

这些是待设计评审的提案，评审后将接口及存储操作写入可供各 worktree 共享的契约。

## 架构决策（待确认）

| 决策 | 选项 | 建议与取舍 |
| --- | --- | --- |
| 后端技术栈 | Python/FastAPI 或 Node.js/TypeScript 或其他 | 推荐 Python/FastAPI，便于未来接入 Agent SDK；技术栈由使用者决定。 |
| API 与 Worker 的进程边界 | 单进程后台执行、独立 Worker 进程 | 推荐同一代码仓库中的独立 API 和 Worker 进程，学习进程边界与任务生命周期，便于独立扩容；单进程更容易快速启动。 |
| Run 持久化和任务分发 | SQLite 轮询、PostgreSQL 任务表、PostgreSQL + Redis 队列 | 推荐 PostgreSQL 任务表作为云端 MVP 的起点，避免引入第二套持久化系统；SQLite 的本地开发门槛更低；Redis 增加队列能力，也带来双写一致性和运维成本。 |
| Worker 中断语义 | 启动后检测超时并标记失败、带租约的恢复与重试 | MVP 推荐有界租约，超时后标记失败，人工重新提交；自动重试需要进一步确定幂等性和副作用语义。 |

## 执行路径

1. 客户端向 API 提交任务。
2. API 持久化一条 `queued` Run，返回 ID。
3. Worker 领取 Run，将其原子地转换为 `running`。
4. Worker 执行任务并持久化结果或错误，将 Run 转换为终态。
5. 客户端查询 Run，得到最新状态与结果。

## Worktree 开发顺序

| 任务 | 分支建议 | 依赖 | 并行方式 |
| --- | --- | --- | --- |
| T01 项目基础与契约 | `feat/foundation` | 架构评审 | 先合并 |
| T02 Run 持久化 | `feat/run-store` | T01 | 先合并共享状态层 |
| T03 任务提交与查询 | `feat/run-api` | T02 | 与 T04 并行 |
| T04 后台领取与执行 | `feat/worker` | T02 | 与 T03 并行 |
| T05 端到端与故障验证 | `feat/mvp-integration` | T03、T04 | 集成后执行 |

并行开发从同一个已合并的 `main` 提交创建各分支，API 和 Worker 分别维护自己的入口、实现及测试。共享存储契约变更先协商并合并到 `main`，再同步各分支。

在 T01/T02 合并后，可以从主工作区执行如下命令创建独立 worktree（示例路径在仓库内的忽略目录中）。

```powershell
git worktree add .worktrees/run-api -b feat/run-api main
git worktree add .worktrees/worker -b feat/worker main
git worktree list
```

每个 worktree 使用独立的本地配置和测试数据库，避免会话间争用。提交只包含本任务的代码和测试，经过验证后合并到 `main`。

## 风险与验证边界

| 风险 | MVP 应对 |
| --- | --- |
| 多 Worker 同时领取同一任务 | 原子领取；并发测试验证只有一个领取成功。 |
| Worker 中断导致 Run 卡在 running | 评审确定超时和恢复策略，并覆盖相应故障测试。 |
| 状态与结果不一致 | 事务内完成终态和结果更新；查询测试验证。 |
| 用户任务输入或密钥进入日志 | 使用结构化错误摘要，避免记录原始敏感输入及凭据。 |
| 多会话修改共享接口 | T01/T02 先行，合并后再基于同一版本并行开发。 |

首版在本地或受控环境中验证。公开云端接入需要先确定身份认证、授权及隔离方案。模型连接、Agent 工具系统、流式事件、取消、自动重试、租户、计费、UI 和部署平台均在后续评审中按进度决定。

## 开发检查点

- [ ] T01/T02 合并：环境可启动，契约明确，持久化和状态转换通过验证。
- [ ] T03/T04 合并：提交、查询、领取和执行各自通过测试。
- [ ] T05 完成：完整链路在干净环境中可运行，成功与失败用例均可验证，README 包含启动及操作命令。

详细任务与验收见 [todo.md](todo.md)。
