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

T01 已将具体接口、存储操作、Redis Streams 投递和恢复规则写入 [共享契约](contracts.md)，供后续 worktree 使用。

## 架构决策

| 决策 | 选项 | 建议与取舍 |
| --- | --- | --- |
| 后端技术栈 | Python + FastAPI | 已由使用者确认，便于接入后续 Agent 框架和模型 SDK。依赖管理、数据库驱动和迁移工具在 T01 确定。 |
| API、Worker 与任务分发 | C：独立 API、Worker 和消息队列 | 已由使用者确认。数据库保存 Run 的持久状态，消息队列负责分发待执行任务。 |
| 消息队列 | Redis Streams | 已由使用者确认 Redis。T01 确定 Stream、消费组、可靠投递与确认语义，见共享契约。 |
| Run 持久化 | PostgreSQL | 已由使用者确认。未来 Agent 涉及多种 JSON 数据，拟使用 JSONB 保存可变结构的输入和结果，Run ID、状态与时间戳使用明确类型的字段。具体表结构和事务边界待评审。 |
| 数据库与 Redis 的可靠投递 | Transactional Outbox | 已由使用者确认。提交任务时在一个 PostgreSQL 事务中创建 Run 和待投递事件；独立投递器发送 Redis 消息，失败后重试。Worker 通过原子领取防止重复消息造成重复执行。 |
| Worker 中断语义 | 调用结果无法确认时标记失败并由用户主动重试 | 已由使用者确认。T01 确定执行租约及过期失败策略。 |
| 人工重试的 Run 身份 | 创建新 Run 并通过 `retry_of_run_id` 关联原 Run | 已由使用者确认。每次执行保留独立的状态、时间戳及结果，原 Run 保留终态。 |
| Run 生命周期 | `queued`、`running`、`retrying`、`blocked`、`succeeded`、`failed` | 已由使用者确认六种状态；T01 确定安全重试条件、重试上限及 blocked 的恢复方式，见共享契约。 |

## Run 生命周期

| 状态 | 含义 |
| --- | --- |
| `queued` | 等待后台执行。 |
| `running` | Worker 已领取并正在执行。 |
| `retrying` | 发生允许自动重试的暂时性故障，等待再次调度。 |
| `blocked` | 等待外部条件恢复，例如余额不足。 |
| `succeeded` | 执行成功，结果已保存。 |
| `failed` | 执行最终失败，或外部调用结果无法确认；允许用户主动创建新的 Run。 |

合法转换：`queued -> running`；`running -> succeeded | failed | retrying | blocked`；`retrying -> queued | failed`；`blocked -> queued | failed`。`succeeded` 和 `failed` 为终态。自动重试仅用于能够安全重试的故障，重新调度需与相应状态更新可靠地持久化。外部调用结果无法确认时进入 `failed`，由用户选择是否创建新的 Run。恢复 `blocked` Run 由运维显式触发，见共享契约。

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

- [x] T01/T02 合并：环境可启动，契约明确，持久化和状态转换通过验证。
- [x] T03/T04/T04a 合并：提交、查询、投递、领取和执行各自通过测试。
- [x] T05 完成：完整链路在干净环境中可运行，成功与失败用例均可验证，README 包含启动及操作命令。

详细任务与验收见 [todo.md](todo.md)。

## 下一阶段：Agent 核心层

已由使用者确认自研 Agent Runtime。保留现有 FastAPI、PostgreSQL、Redis Streams、Outbox、Worker 和六状态 Run 生命周期，复用 `TaskExecutor` 作为执行集成边界。真实 Agent 执行从模型接入逐步扩展到工具调用与执行记录。

下列为下一阶段的开发顺序提案。已由使用者确认采用统一 `ModelProvider` 接口与独立服务商适配器，Agent Runtime 通过该接口调用模型。T06 首先接入 OpenAI-compatible API，使用流式 Chat Completions，服务地址、凭据和模型由配置提供；具体 SDK 及兼容性验证在实现时确定。T06 定义模型请求、流式增量事件、正常结束与错误，以及可选使用量契约；消费方可逐步处理事件，不能把流中断当作成功完成。模型调用结果无法确认（包括已开始输出后断流）时沿用已确认的人工重试策略。保留确定性执行器用于离线回归，已有 Run 输入和状态兼容性应覆盖测试。已由使用者确认 API 采用 SSE 向客户端推送 Run 事件，Worker 与 API 通过 Redis Streams 传递事件。拟为每个 Run 建立独立事件流，使用事件 ID 读取后续记录以支持客户端断线接续；与现有任务调度 Stream 分离。PostgreSQL 持久化 Run 状态、最终结果及后续重要执行记录。具体事件格式、编号映射、保留周期及过期后的行为待评审。

| 任务 | 分支建议 | 依赖 | 可验证结果 |
| --- | --- | --- | --- |
| T06 模型接入层 | `feat/model-provider` | T05 | 模型契约及一个模型适配器，使用替身测试验证请求、响应及失败分类。 |
| T07 Agent 执行核心 | `feat/agent-runtime` | T06 | 通过现有 API 和 Worker 提交真实模型任务，保存结果并查询。 |
| T07a 实时事件与 SSE | `feat/run-events` | T07 及事件契约评审 | 通过 Redis Streams 和 SSE 查询指定 Run 的增量输出及状态事件；验证断线接续及连接中断不会影响后台执行。 |
| T08a 工具并发执行基础 | `feat/tool-execution` | T07a | 统一工具契约、静态注册、有界并发执行及独立验证。 |
| T08b 流式 Function Calling | `feat/model-tool-calling` | T08a | 模型接口及 OpenAI-compatible 适配器支持结构化工具调用与结果消息。 |
| T08c Agent 多轮执行 | `feat/agent-tool-loop` | T08a、T08b | 单 Run 支持限步的模型与工具多轮交互，并发布工具执行事件。 |
| T08d 会话与上下文管理 | `feat/conversation-context` | T08c | 支持多个独立对话、跨 Run 的历史消息持久化、Token 滑动窗口及 Run 内动态上下文控制。 |
| T09 执行记录 | `feat/agent-run-trace` | T08c、T08d 的会话关联契约 | 查询执行步骤、模型使用量及工具结果，保留失败记录。 |
| T10 Checkpoint | `feat/agent-checkpoint` | T08c、T09 | 持久化可恢复的执行进度；不确定的外部调用继续遵循人工重试策略。 |

### T07 Agent Runtime 执行契约

T06 的 `ModelProvider.stream(ModelRequest)` 返回同步流，逐步产生 `TextDelta`，正常结束产生 `ModelCompleted`，失败抛出 `ModelError`。T07 复用此接口和现有同步 `TaskExecutor`，在 `agent_platform/agent/` 中实现服务商无关执行核心，在 Worker 入口完成依赖组装与任务分发。

首版建议使用现有 `POST /runs` 接口，新增 `task: agent` 类型，其 payload 包含非空、有序的 `messages`（复用 T06 的角色和内容约束）。API 在写入 Run 前验证 agent payload，原有 echo、fail、retry、block 任务及已保存记录保持兼容。模型由 Worker 的 `ModelSettings` 配置决定，Run 输入不保存模型 API key。

执行时按顺序消费流式文本增量，收到唯一正常完成事件后形成最终 JSON 结果（`text`、`finish_reason`、可空 `usage`）。`length` 完成原因如实保留，表示模型输出达到长度限制。将 `ModelError` 分类映射到既有 `ExecutionFailure`，部分输出后断流不得返回成功，也不得自动重试结果不确定的调用。Worker 继续负责租约、状态转换、重试和结果的原子持久化；模型流消费确保在结束或异常时关闭。

T07 使用一个模型调用完成一个 Agent Run，通过现有运行入口实现从任务提交到结果查询的纵向链路。T07a 在此基础上接入运行事件的 Redis Streams 和 SSE，T08 扩展多轮工具调用。可独立测试的 Runtime 应通过注入 `ModelProvider` 使用模拟流，便于复用现有测试环境。

### Run 实时事件保留

已由使用者确认 Run 终态后限时保留 Redis 事件流，再自动清理。建议默认 24 小时，可通过配置调整；仅在 `succeeded` 或 `failed` 终态持久化后开始计时，运行中、重试中及阻塞中的 Run 继续保留事件。完整 Run 结果及后续重要执行记录存于 PostgreSQL。

### T07a 实时事件与 SSE 契约

已由使用者确认：正常情况下使用 Redis Streams + SSE 实时展示 Agent 输出；Redis 不可用时，客户端轮询既有 Run 查询接口，Redis 恢复后可重建 SSE 连接。PostgreSQL 是 Run 状态和完整最终结果的权威存储。MVP 允许实时增量事件丢失，事件传输失败不应导致模型任务失败、增加模型执行次数或阻止最终结果持久化。

- **事件生产边界：** 在 T07 `AgentRuntime` 消费模型增量时，通过注入的执行范围事件发布接口发送事件；由 Worker 传递 `run_id` 与 `attempt`。Runtime 保证模型结果与错误的处理不依赖 Redis。事件发布采用有界等待和尽力投递，发布失败记录安全摘要，继续执行；完成事件只能在相应 PostgreSQL 状态写入成功后发布。模型正常结束不代表 Run 已持久化成功。
- **事件格式：** 每个 Run 独立 Stream，建议 key 为 `agent:run:{run_id}:events`。事件包含 `type`、`run_id`、`attempt`、UTC `timestamp` 和 `data`；使用 Redis Stream ID 作为 SSE `id`。首版类型为 `run.status_changed`（已提交的状态）、`model.text_delta`（文本增量）、`model.completed`（模型正常结束）、`run.completed` 和 `run.failed`（已持久化终态）。事件按 Stream 顺序读取；客户端根据 `attempt` 区分同一 Run 的不同执行尝试，并忽略旧尝试的输出。后续工具事件复用此结构。租约失效或已终止的 Run 不得通过迟到的事件覆盖已确认状态。
- **读取接口：** `GET /runs/{run_id}/events`，返回 `text/event-stream`。先通过 PostgreSQL 验证 Run 存在，未知 ID 返回 404。首次连接从 `0-0` 开始，重连使用 `Last-Event-ID` 读取其后的事件。每个连接通过有限阻塞时间的 `XREAD` 独立读取，同一 Run 可有多个观察者。不与任务调度 Stream 共用消费组。使用心跳及断开检测，释放连接资源；客户端断线不影响执行。
- **降级和终态：** SSE 建立前 Redis 不可用可返回 503；连接中 Redis 故障发送可处理的 `stream.unavailable` 控制事件（连接仍可写时），随后关闭。客户端继续使用 `GET /runs/{run_id}` 查询，Redis 恢复后可以用最近的事件 ID 重连。SSE 读取端在空闲或终止时查询 PostgreSQL，以处理 Worker 宕机或数据库提交后事件发布失败等情况；即便没有终态事件也能通知客户端 Run 已结束。客户端收到终态通知后查询并用 PostgreSQL 完整结果校正可能不完整的流式文本。终态已确认后结束 SSE，客户端主动关闭连接。非法游标返回明确 4xx；对已过期、裁剪或无法续读的历史提示客户端重新查询，避免把不完整的回放当成完整输出。
- **资源控制：** 支持可配置的终态事件保留时间（默认 24 小时）、读取批量和单 Run 事件量上限；允许为控制内存裁剪旧事件。清理可安全重复执行，并考虑终态持久化后 Redis 暂时不可用导致未设置过期时间的情形。终态检查和过期设置必须以持久化终态为依据；不会因客户端断开而清理进行中的 Run。前端具体展示将在后续 UI 模块实现，本模块通过接口及测试示例验证降级流程。

### T08 工具系统与多轮执行

已由使用者确认工具调用采用模型原生 Function Calling。扩展现有 `ModelProvider` 的服务商无关工具定义、工具调用及工具结果消息；OpenAI-compatible 适配器负责解析流式工具调用增量，在确认模型调用正常结束后将完整调用交给 Agent Runtime。Runtime 通过工具注册与执行接口进行工具选择校验、执行并回填结果，在同一个 Run 中继续调用模型。现有 Run 生命周期、执行租约、安全重试与 SSE 发布边界保持适用。执行顺序、失败策略、执行上限及权限边界待后续架构评审确认。

已由使用者确认首版静态注册工具，同时要求后续可扩展至动态注册、MCP 和自定义工具。工具描述（名称、描述、参数 JSON Schema）与执行实现使用统一契约；Runtime 通过注入的 Tool Registry 查询允许的工具，通过统一执行入口获得结果。首版由代码显式组装一个无外部副作用的计算工具。增加工具时复用工具调用和执行循环，注册来源与具体执行实现保持独立；动态加载、MCP 和自定义工具的持久化、授权与隔离按后续任务设计，不提前引入相应基础设施。

已由使用者确认并发目标及改造方向：每个 Worker 同时执行一个 Run，通过 Worker 进程数量调节 Run 间并发；单个 Run 必须支持并行执行多个相互独立的工具调用，以缩短用户等待时间。保留现有同步 Worker、ModelProvider 和存储层，在 Runtime 的工具执行阶段引入有界异步批次，支持原生异步工具及受控的同步工具适配。工具结果按调用 ID 与原请求关联，依赖工具顺序执行，Run 租约覆盖整个模型与工具循环。

#### T08a 并发执行基础契约（先行任务）

- 建议新建 `agent_platform/tools/`，定义 ToolDefinition（名称、描述、参数 Schema）、ToolCall（ID、名称、参数）、ToolResult（关联 ID、成功数据或结构化错误），提供静态 Tool Registry 与独立的参数校验执行入口。具体类型及文件组织在实现中保持一致、简单，可供 T08b/T08c 复用。
- 提供可独立调用的异步批次执行接口，以及从现有同步运行路径进入该批次的清晰边界。原生异步工具由协程执行，同步工具通过有界线程池适配。每个 Run 的工具并发上限可配置；明确声明允许并行且互相独立的工具才能并发，其他调用顺序处理。按原批次顺序返回与调用 ID 对应的结果，而非按完成顺序错配。
- 支持明确的每次工具调用超时及参数、未知工具、执行异常等结构化结果。超时不得隐式重启工具；同步线程不能强制停止时不得声称已取消完成，也不得立即重试结果不确定的调用。首版仅注册无外部副作用的受控计算工具，其他类型的权限、隔离与恢复策略在后续扩展时确认。
- 先验证工具执行基础可独立运行，包括并发限制、同步/异步工具共存、错误与顺序映射，以及同步调用方接入；不在 T08a 修改模型流式协议或引入 Agent 多轮执行。T08c 将接入现有 SSE 事件发布器，避免同步事件发送阻塞异步工具执行。

#### T08b 流式 Function Calling 契约

已由使用者确认在 ModelProvider 适配器内部组装工具调用，Runtime 接收完整的服务商无关 `ToolCall`。保留 T06 同步流接口与 `TextDelta`，复用 T08a 已有的 `ToolDefinition`、`ToolCall`、`ToolResult`，不再建立重复的领域类型。

- **请求与历史消息：** 内部 `ModelRequest` 支持可选工具定义列表，并支持附带 `tool_calls` 的 assistant 历史消息及关联 `ToolResult.call_id` 的 tool 结果消息。OpenAI-compatible 适配器负责将定义映射为 `tools`、调用参数序列化为 JSON 字符串、结果映射为 `role: tool`、`tool_call_id` 和 JSON 内容；工具定义由服务端 Registry 在后续 T08c 注入。原有公开 `POST /runs` agent payload 仍接受原有文本消息，内部新增工具定义、工具调用及工具结果字段不得通过公共输入冒充执行历史或绕过注册授权。
- **增量组装：** 按服务商返回的调用 `index` 分组累积名称、ID 与参数片段；保留不同调用的原始顺序及文本实时输出。仅当收到 `finish_reason=tool_calls` 和完整 `[DONE]`，并完成全部调用的格式校验后，才将完整调用列表附于 `ModelCompleted`。`stop`、`length`、可选使用量等原有文本语义保持兼容。缺少结束标志、工具参数不完整或非 JSON 对象、冲突的索引/ID、重复调用 ID 或带未完成调用的其他结束原因均报告模型失败，不交付工具调用。合法 JSON 对象的工具名称及参数 Schema 校验仍由 T08a Executor 负责。
- **边界与验证：** T08b 只扩展模型契约及协议适配，不执行工具、不改变 Worker 与 Runtime 的执行循环。T08c 再由 Runtime 将完整工具调用交给 Executor 并把工具结果追加至下一轮历史。没有工具定义的既有文本调用必须保持兼容；流中断后的不确定结果遵循既有失败与人工重试策略。

#### T08c 工具失败与分层重试

已由使用者确认对于可明确处理的工具失败，将结构化 ToolResult 错误反馈给模型，由模型在后续轮次调整参数、改变工具选择或给出回答。批次中其他工具按既有执行器契约完成；不由 Runtime 隐式重试失败工具。工具执行结果不确定时结束 Run，以既有失败后人工重试策略处理。

多轮 Runtime 中，后续模型调用遭遇明确可安全重试的限流或请求前连接故障时，仅在当前轮次用同一份完整历史及工具结果重新发起该模型请求；已执行的工具和已完成的模型轮次不重放。采用有界的轮内重试和退避等待，Run 保持 `running`，Worker 心跳持续续约，并通过 SSE 暴露模型调用重试进度。当前轮已经输出文本、收到调用增量或无法确认请求未执行时，沿用保守失败策略。

首次模型调用尚无已完成轮次或外部执行进度时，可继续使用既有 Run 级 `safe_retry` 机制；一旦有执行进度，就不得因后续模型限流、阻塞或超时将 Run 重新排队从原始输入重放。若轮内重试耗尽或 Worker 中断，当前阶段进入失败，由用户决定是否创建新 Run；T10 持久化 Checkpoint 后再评审跨进程的安全恢复。

#### T08c 多轮 Runtime 与执行预算

已由使用者确认执行预算全部可配置，并独立统计模型轮数、工具调用次数及单轮模型主动重试次数。建议首版默认值：最大模型轮数 10、最大工具调用次数 20、每模型轮额外安全重试次数 3、单次 Run 执行尝试的整体时间预算 300 秒。轮内重试退避、工具并发上限及工具超时均可配置。执行时间使用单调时钟覆盖模型、工具和重试等待；在已有模型流和同步线程不能立即中断的限制下，以可安全取消、检查截止时间及停止发起新操作的方式落实时间预算，不能保证强制终止尚未结束的同步外部操作。

- **计数：** 每次开始新的逻辑模型轮次增加轮数；对同一轮相同请求的 Runtime 安全重试只增加该轮重试次数。工具批次执行前检查剩余预算，每个被允许进入批次的结构化调用占用一个名额（包含未知工具、参数错误以及执行失败）。模型下一轮主动再次调用相同工具或相同参数属于新的独立调用，不根据名称、参数或模型意图推断自动重试。剩余工具预算不足以覆盖整个批次时，整个批次不启动，Run 记录明确的预算超限错误。达到任一执行上限时停止后续调用并转 `failed`；最后一次允许的模型轮次可以正常返回最终答案。
- **执行循环：** Worker 入口组装静态 Registry、ToolExecutor 与 ModelProvider，Runtime 创建 Run 级内存历史，向模型传入 Registry 提供的工具定义；完整收到 `ModelCompleted(tool_calls)` 后检查预算，调用既有 `ToolExecutor.execute_batch_sync` 执行有界并发批次。按原顺序追加 `AssistantToolMessage` 及所有关联 `ToolResultMessage`，进入下一模型轮。无工具的最终模型完成结束 Run。保留原有文本 Run 输入约束、Worker 持久化职责、心跳及租约语义。
- **结果：** 最终结果继续保留 `text`、`finish_reason`、`usage`。`text` 建议使用最终回答轮次的完整文本，模型中间轮次的增量可通过 `round` 字段区分。对所有已正常完成的模型轮累加已知的 Token 使用量；任何轮的用量缺失时总 `usage` 返回 null，避免将不完整的用量误认为总消耗。ToolResult 历史及审计持久化在 T09 实现。
- **实时事件：** 复用现有 EventSink 的尽力投递语义，模型增量及完成事件包含逻辑 `round`，轮内主动重试新增 `model.retrying`；工具事件包括 `tool.requested`、`tool.completed`、`tool.failed`，包含轮次、调用 ID、名称及安全结果摘要。`tool.requested` 表示已接纳到批次，并不表示已开始执行。发布事件可由同步 Runtime 在批次边界处理，避免同步 Redis 访问阻塞工具协程。延续 SSE 断线、Redis 故障和 PostgreSQL 终态兜底，旧 attempt 的模型、工具及重试事件不能覆盖当前执行输出。

#### T08d 会话与跨 Run 上下文（待架构评审）

已确认平台需要支持一个用户拥有多个独立会话，并在多次 Run 之间保留对话上下文。当前 AgentRunPayload 由调用者传入消息，T08c 只维护单一 Run 内的执行历史；新增 Conversation 上下文管理模块，为新 Run 组装历史与本次输入的固定快照，复用现有执行链路。

已由使用者确认 PostgreSQL 保存 Conversation 元数据、有序 Message 记录以及 Conversation 与 Run 的关联；每条完整消息实时持久化，Redis 作为读取热会话历史的缓存。缓存缺失从 PostgreSQL 加载，消息写入以数据库提交为准，成功后更新或失效缓存，长时间不访问时可清理缓存。Redis 不可用时从 PostgreSQL 查询，用户关闭会话或缓存过期不影响持久化历史。模型流式增量继续通过现有 Run 事件通道传递，完整助手回答在 Run 正常结束后持久化。具体消息与 Run 的原子提交规则、缓存版本策略以及同一会话并发提交语义待评审。数据库中的对话历史、单次 Run 的模型输入快照及 T10 的执行 Checkpoint 需要各自明确持久化边界。

已由使用者确认首版 Context Manager 采用基于 Token 预算的滑动窗口，未来需要扩展摘要和长期记忆检索。建议将历史读取、模型上下文选择与 Runtime 执行分开；Context Manager 根据目标模型的上下文预算，预留系统提示词、当前输入、工具定义及输出空间，再选择能够容纳的最近完整历史消息，按原时间顺序组装。使用可替换的 Token 计数与上下文选择边界，未来可加入摘要和检索得到的内容，完整历史始终保存在 PostgreSQL。新 Run 持久化其当时的输入快照；同一 Run 多轮执行还需考虑新增工具消息占用的预算。最大上下文、输出预留、Token 估算策略以及输入超预算时的返回行为在实现契约中明确。

已由使用者确认同一个 Conversation 只允许一个未结束的 Run（queued、running、retrying、blocked）；不同 Conversation 可以并发执行。提交或人工重试前需通过 PostgreSQL 原子约束或事务锁验证该 Conversation 不存在其他活跃 Run，并与新增消息、Run、Outbox 的持久化协调。发生争用时返回明确的 HTTP 409，拒绝的请求不得产生多余消息或任务。活跃 Run 进入 succeeded 或 failed 后才允许下一次提交；缓存或 SSE 连接状态不能作为是否允许提交的判断依据。

已由使用者确认会话内人工重试复用原用户消息，创建新的 Run，用 `retry_of_run_id` 关联原 Run，保留原执行历史。新 Run 复用原用户消息引用及原模型输入快照，不重复写入用户消息。成功的 Run 写入关联的助手消息，失败的 Run 保留错误及执行记录。只允许对 Conversation 最后一条尚未成功回答的用户消息创建新重试 Run；如果已经有后续用户消息或成功回答，拒绝新重试并返回 HTTP 409。同一原 Run 与同一幂等键已有的重试记录仍按原契约返回已创建 Run，避免因后续状态变化破坏幂等响应。任意历史消息的重新执行和对话分支后续另行设计。

已由使用者确认 Context Manager 只将成功完成的历史用户/助手对话轮次及当前用户输入作为滑动窗口候选。尚未获得成功回答的历史用户消息、失败 Run 和部分流式输出继续保存或按现有事件保留策略供查询，但不作为后续独立 Run 的模型上下文。窗口按完整对话轮次裁剪，避免拆散提问及其对应回答。对最后一条未成功回答用户消息的重试继续使用原输入快照。

已由使用者确认在 API 接受新会话任务时组装上下文快照，并与新 Run 一起持久化；Worker 从 Run 读取固定输入执行。建议在单一 PostgreSQL 事务中校验会话活跃 Run 和历史版本、追加用户消息、创建携带上下文快照的 Run 及 Outbox 事件；缓存可以加速历史读取，但快照提交必须校验数据库中的会话版本。完成 Run 并写入完整助手消息也应在同一事务中完成，防止 Run 成功但会话历史缺少回答。缓存更新或失效应发生在提交后；人工重试复用已有快照。

已由使用者确认 Run 内每轮模型调用前再次检查上下文预算。优先移除较早的完整历史对话轮次，保留系统提示词、当前用户输入、当前 Run 已生成的 assistant 工具调用和对应工具结果的完整关联。若必要的当前 Run 上下文仍超出预算，停止发起新的模型请求并以 `context_limit_exceeded` 失败；不因此重新执行已完成工具。原始 Run 输入快照保持不可变，Runtime 对执行期间的上下文使用内存副本进行裁剪。后续摘要与长期记忆可通过 Context Manager 统一选择。

T08d 建议新增 Conversation 与 Message 领域模型、迁移及独立存储接口，并使用现有 Run 持久化链路。首版 HTTP 提案为 `POST /conversations`、`GET /conversations`、`GET /conversations/{id}`、`GET /conversations/{id}/messages` 和 `POST /conversations/{id}/runs`（提交当前用户消息），分别返回有序分页历史及现有 RunAccepted/RunRecord 语义。独立 `POST /runs` 保持原有契约。Redis 历史缓存使用独立 key 和可配置 TTL，以会话版本或等价机制验证有效性，缓存错误退化为 PostgreSQL 查询。Token 计数接口采用可替换实现，应明确目标模型配置、工具定义/消息开销、输出预留及估算误差；当前用户输入连同必要内容已超预算时接受任务前返回明确 4xx，避免持久化无效 Run。鉴权和所有者归属在后续公网访问控制任务完成，T08d 接口只在受控环境验收。

### T09 Agent 执行记录（待完善契约）

已由使用者确认执行步骤采用增量持久化：每次模型调用或工具执行开始前，在 PostgreSQL 创建对应的 Step 记录；完成或确认失败后及时保存状态、结果、使用量及安全错误摘要。记录关联 Run、执行 attempt、逻辑模型轮次或工具调用 ID；并行工具各自独立记录，并区分同一个模型轮内的多次实际模型请求。Redis Streams 继续负责实时增量传输，PostgreSQL 保存重要步骤及完整结果，以供执行历史查询及后续 Checkpoint 恢复。尚未完成的步骤保留其执行进度，不因缺少结果推断外部调用未发生。具体状态、敏感数据边界和查询接口待评审。

已由使用者确认关键 Step 记录采用持久化先行策略：未确认步骤创建事务成功时不得发起该外部调用；外部调用结束但结果写入失败时，只对同一 Step 的结果进行有界、幂等的数据库写入重试，不重新发起模型或工具调用。若无法恢复数据库写入，停止后续外部操作并按既有 Run 故障语义处理；进程中断后不得把没有结果的 Step 当成尚未执行。并行工具每个调用具有独立持久化边界；进入下一模型轮前需要确认必要的工具结果已持久化。SSE 事件仍采用尽力投递，不改变上述持久化约束。

T06/T07 顺序开发。T08a 先行并独立验收后，T08b 基于统一工具契约实现模型协议；T08c 集成多轮执行及工具事件。T08d 明确会话及 Run 关联后推进 T09；T10 在工具执行及记录完成后再评审具体恢复语义。每个阶段的测试及接口验收在开始编码前进一步细化。

## 首个对外交付目标：公网多用户 Agent 平台

已由使用者确认首个对外交付目标为公网多用户平台。当前已完成的本地基础设施和 Agent 执行能力继续作为基础；公网发布前必须具备身份认证、用户资源授权与数据隔离、模型凭据保护、用户资源限额、受控工具执行以及可部署与验证的服务。后续实现前集中评审架构契约，再按依赖拆分独立 worktree。

使用者要求先评审 Agent Conversation 与上下文管理，暂缓用户权限讨论。后续仍需评审身份认证与登录会话方式；租户模型及各 Run、执行记录、Checkpoint、Redis 实时事件的资源归属；平台模型凭据或用户自带密钥及调用限额；首版部署拓扑与客户端交付范围。T09/T10 的持久化设计需要考虑用户归属模型，避免后续重复迁移。具体开发清单及依赖在这些决策确定后完善。
