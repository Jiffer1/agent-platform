# T01 共享契约

## 技术与文件边界

Python 3.12、FastAPI、Pydantic、SQLAlchemy 2 同步接口、psycopg 3、Alembic 和 redis-py。依赖使用 pip 与全量版本锁定。PostgreSQL 使用 UUID、TIMESTAMPTZ、JSONB 和带约束的状态字段。所有时间使用 UTC。

- `agent_platform/contracts.py` 为 API、Worker、Outbox 投递器共享接口，由 T01/T02 维护。
- `agent_platform/config.py` 为共享环境配置。
- `agent_platform/api/` 由 T03 维护，T01 仅提供进程健康检查。
- T02 在 `agent_platform/storage/` 和 `migrations/` 实现数据库存储和迁移。
- T04 在 `agent_platform/worker/` 实现消费与执行，T04a 在 `agent_platform/dispatcher/` 实现投递，各进程独立运行。

T02 提供 `agent_platform.storage.create_storage_engine()`、`PostgresRunStore(engine)` 和 `PostgresOutboxStore(engine)`，各进程可复用自己的 SQLAlchemy Engine。每次存储调用自行管理事务，返回时已提交。进程退出时调用 `engine.dispose()`。迁移采用 Alembic（`python -m alembic upgrade head`），并由部署方先行执行。

## HTTP 契约

以下早期示例省略认证头与后续新增的响应字段。所有业务请求遵循 T11 登录契约，租约恢复以 T10 为准，额度阻塞以 T12 为准。

`POST /runs` 接受 JSON，例如：

```json
{"task":"echo","payload":{"message":"hello"}}
```

允许任务类型 echo、fail、retry、block、agent。payload 为 JSON 对象，确定性任务可省略，默认空对象。未知字段、任务类型或非法输入统一返回 FastAPI 422。成功返回 202：

```json
{"id":"d3c0887b-c1c0-4317-8353-699810d650d5","status":"queued"}
```

`GET /runs/{id}` 返回 200 及 RunRecord，例如：

```json
{
  "id":"d3c0887b-c1c0-4317-8353-699810d650d5",
  "input":{"task":"echo","payload":{"message":"hello"}},
  "status":"succeeded",
  "created_at":"2026-12-22T10:00:00Z",
  "started_at":"2026-12-22T10:00:01Z",
  "finished_at":"2026-12-22T10:00:02Z",
  "result":{"message":"hello"},
  "error":null,
  "retry_of_run_id":null,
  "attempt":1
}
```

未知 UUID 返回 404，非法 UUID 返回 422。失败记录提供 error（code、message），result 为 null。非终态 finished_at 为 null，succeeded 清除 error。错误摘要仅使用预定义安全信息。

### T07 Agent 任务

提交一个模型任务使用同一个接口：

```json
{"task":"agent","payload":{"messages":[{"role":"system","content":"Be concise"},{"role":"user","content":"Hello"}]}}
```

`payload.messages` 是非空、有序的消息数组，消息仅允许 `role` 和 `content`，角色为 `system`、`user`、`assistant`，内容为字符串。未知消息字段、额外 payload 字段（包括模型配置与 API key）均返回 422，校验通过后才创建 Run 和 Outbox 事件。模型名、服务地址、凭据及超时由 Worker 的本地 `ModelSettings` 决定。

成功时 `GET /runs/{id}` 的 `result` 结构如下：

```json
{"text":"Hello world","finish_reason":"stop","usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5}}
```

`finish_reason` 为 `stop` 或 `length`，后者表示达到输出长度限制。模型未返回用量时 `usage` 为 null。Runtime 使用 T06 模型接口累积文本，仅在流完整正常结束时提交结果，并映射 `ModelError` 到现有 `ExecutionFailure`。部分输出后断流属于失败，result 为 null，保留 `error` 及人工重试能力；只有调用结果明确可安全重试时，使用现有自动重试机制。人工重试复制消息并创建关联的新 Run。

`POST /runs/{id}/retry` 无请求体，必须携带 UUID 格式的 `Idempotency-Key` 请求头（缺失或非法返回 422）。原 Run 必须为 failed，否则返回 409。未知 ID 返回 404。返回 202 及新 Run 的 RunAccepted。相同原 Run 与相同 key 永远返回同一新 Run；并发重复请求通过唯一约束处理。不同 key 可创建独立尝试。普通提交每次创建新 Run。404/409 采用 `{"detail":"run not found"}` / `{"detail":"run is not failed"}`。

## 状态及事务

合法状态转换以 TRANSITIONS 为准。

- create / retry 在单一事务内创建 queued Run 和唯一 Outbox 事件。人工重试复制 input，关联 retry_of_run_id，attempt 初始化为 0。
- claim 原子变更 queued 为 running，增加 attempt，首次记录 started_at，生成唯一执行令牌与租约到期时间。重复领取返回 None。renew 仅针对尚未过期的匹配令牌延长租约。所有租约判断使用数据库时钟。
- finish 仅允许持有未到期令牌的 running 记录更新。success 保存 result；failure 保存 error；二者原子写入 finished_at 并清除租约。返回 False 表示领取已失效。终态不可被覆盖。
- safe_retry 仅用于明确尚未产生外部副作用的暂时性故障，默认最多 3 次执行（含首次）。达到上限转 failed，否则原子转 retrying 并记录下次执行时间（默认 30 秒）。schedule_retries 定期扫描到期记录，原子转 queued 并产生新的 Outbox 事件，每个事件有独立 UUID。
- blocked 保存原因并清除租约。MVP 由受信任的运维调用 resume 明确确认外部条件恢复，原子转 queued 并生成 Outbox 事件。无需公开恢复 HTTP 接口。重复恢复或其他非法状态转换抛 RunConflict，未知记录抛 RunNotFound。blocked 和 retrying 也可通过 fail_waiting 结束为 failed。
- Worker 在执行中每隔租约时长的三分之一续约。expire_claims 定期扫描过期 running，原子转 failed，记录 error.code 为 execution_uncertain，由用户人工重试。过期 Worker 的写入被拒绝。无论是否实际发出外部调用，过期 running 均保守处理。
- echo 返回 payload，fail 返回确定性失败，retry 首次返回 safe_retry、后续成功，block 首次返回 blocked、运维恢复后成功。agent 由 Agent Runtime 通过 `ModelProvider` 执行多轮模型请求。TaskExecutor 输入为 RunInput 和当前 attempt，输出为成功 JSON 值或带分类的错误。

## Redis Streams

默认 stream 为 agent:runs，消费组为 agent-workers；消息字段为 run_id、event_id（UUID 字符串）。消费组从 0 创建，Worker 使用独立 consumer 名称，XREADGROUP 领取新消息，XAUTOCLAIM 回收超过租约时长的 pending 消息。

投递器通过 claim_pending 原子获取未投递或租约过期的 Outbox 事件，使用 XADD 发布。仅收到成功响应后调用 mark_published 持久化发布时间；失败调用 release 或等待租约到期。两个操作都校验未过期的投递令牌，返回 False 代表失效。发布成功而数据库更新失败可重复投递，RunStore.claim 保证重复消息不重复领取 running 或终态记录。

Worker 在数据库领取成功并持久化处理结果后 XACK。若 claim 返回 None（Run 已被领取、终止或不存在），可确认重复或无效消息。数据库暂时不可用时保留 pending。租约超时恢复通过数据库独立扫描实现，避免依赖消息是否仍在 pending。MVP 不主动裁剪未确认消息。

## T07a Run 实时事件与 SSE

每个 Run 使用独立 Redis Stream `agent:run:{run_id}:events`。Run 状态、执行次数、最终结果及错误以 PostgreSQL 为准。事件流采用尽力投递，允许增量缺失。Worker 已领取的任务在事件 Redis 不可用时仍续约、消费模型流并持久化完整结果；任务确认丢失导致的消息重投由原子领取防重。Redis 在任务投递阶段不可用时，Outbox 保留待投递事件。

### 事件格式与状态提交边界

普通事件使用统一 JSON 对象，例如：

```json
{"type":"model.text_delta","run_id":"d3c0887b-c1c0-4317-8353-699810d650d5","attempt":1,"timestamp":"2026-12-22T10:00:01Z","data":{"text":"Hello "}}
```

| type | data |
| --- | --- |
| `run.status_changed` | `status`（queued、running、retrying 或 blocked） |
| `model.text_delta` | `text` |
| `model.completed` | `finish_reason`、可空 `usage` |
| `run.completed` | `status: succeeded` |
| `run.failed` | `status: failed` |

状态事件在相应 PostgreSQL 事务提交后发布。Worker 在启动租约续约后发布 running，按当前 claim 注入 Runtime 增量事件发布接口；模型结束后发送 `model.completed`，随后继续持久化 Run，持久化终态后才发送 Run 终态事件。Redis 发布使用独立连接和短超时，无隐式重试，故障期间短暂跳过后续事件并记录安全摘要。发布前检查执行令牌及租约，Redis 原子比较最近保留事件的 attempt 和状态阶段以拒绝过时发布。客户端通过 attempt 跟踪当前执行，忽略旧尝试输出并在终态时通过 GET Run 校正。

### SSE 读取与降级

`GET /runs/{run_id}/events` 返回 `text/event-stream`。未知 Run 返回 404；首次连接从 `0-0` 开始，重连使用 `Last-Event-ID` 请求头传递最近收到的 Redis Stream ID。非法格式或超出 Redis ID 数值范围的游标返回 422。独立观察者各自使用有限阻塞的 XREAD（不使用消费组），空闲时发送 `: heartbeat` 注释。客户端断线只结束该读取连接。

SSE 普通事件的 `id` 为 Redis Stream ID，`event` 为事件类型，`data` 为上述 JSON 对象。已被裁剪、过期、超出当前历史或其他无法续读的游标会收到无 ID 的 `stream.reset` 控制事件，`data.reason` 为 `history_unavailable`，随后从可用历史开始读取。客户端应重新查询 Run 并把当前输出视为可能不完整。无效存储事件也发送 `stream.reset`，reason 为 `invalid_event`。

服务建立 SSE 前发现 Redis 不可用时返回 503；连接期间发生 Redis 错误则尝试发送无 ID 的 `stream.unavailable`（`data.reason` 为 `redis_unavailable`）后关闭连接。客户端继续轮询 `GET /runs/{run_id}`，Redis 恢复后使用最近接收的有效事件 ID 重新连接。所有控制事件包含 `type`、`run_id` 和 `data`，控制事件不会推进 Last-Event-ID。

SSE 在读取过程中检查 PostgreSQL 当前状态。收到有效 Run 终态事件后结束连接；若终态事件缺失、被裁剪或已过期，读取端通知与 PostgreSQL 一致的 `run.completed` 或 `run.failed`（无 Redis ID）并结束连接。客户端应查询 GET Run 获得完整最终结果并主动关闭 SSE。`model.completed` 只说明模型流正常结束，客户端应继续等待 Run 终态确认。

### 保留与清理

默认每个 Run 最多保留 10000 个事件，按精确长度限制裁剪最早事件。终态保留时间默认 86400 秒，自 PostgreSQL `finished_at` 起计算绝对过期时间。三项配置 `AGENT_EVENT_RETENTION_SECONDS`、`AGENT_EVENT_MAX_LENGTH`、`AGENT_EVENT_READ_BATCH`（默认 100）分别控制终态保留、事件量和读取批量。运行中、重试中及阻塞中的 Run 无终态 TTL。Worker 定期分批扫描已有事件 Stream，根据 PostgreSQL 记录修复 Redis 故障期间遗漏的终态 TTL；反复执行不会延长保留时间。过期只删除 Redis 增量事件，完整结果仍可从 PostgreSQL 查询。

## T08a 工具执行

`agent_platform.tools` 提供服务商无关的 `ToolDefinition(name, description, parameters)`、`ToolCall(id, name, arguments)` 和 `ToolResult(call_id, data, error)`。参数为 JSON 对象，使用 JSON Schema Draft 2020-12 验证。成功结果的 `error` 为 null，`data` 为 JSON 值（允许 null）；失败结果的 `data` 为 null，`error` 包含 `code` 和安全的 `message`。批次内调用 ID 必须唯一，重复 ID 在执行任何工具前拒绝整个批次。

`ToolRegistry.register` 由应用代码显式注册定义和接受关键字参数的执行函数。`is_async=True` 声明原生协程工具，`parallel_safe=True` 声明调用允许与其他独立工具重叠，二者默认 False。`definitions()` 提供可用于模型协议的工具定义。默认注册表只包含 `add`，接受范围在 ±1000000 内的两个整数 `a`、`b`，返回整数和。

`ToolExecutor.execute_batch(calls)` 是异步入口，`execute_batch_sync(calls)` 可供同步 Worker 路径调用。每个 Run 一次执行一个批次，构造时配置 `max_concurrency`（默认 4）和 `timeout_seconds`（默认 10）。并发限制同时适用于协程与线程，超时从获得执行名额后开始计算。调用方应将依赖前序结果的工具放入后续批次。未声明并行安全的调用与前后调用互斥，所有结果按原输入顺序返回。

| 错误代码 | 含义 |
| --- | --- |
| `unknown_tool` | 工具未注册 |
| `invalid_arguments` | 参数未通过 Schema 校验 |
| `execution_error` | 工具执行或结果验证失败 |
| `timeout` | 协程工具超过截止时间，已等待协程退出 |
| `cancelled` | 工具自身取消 |
| `execution_uncertain` | 同步工具超过截止时间，等待线程实际退出后返回 |

单个调用失败仍返回对应的结构化结果，其他调用继续执行。外部取消批次时取消协程、等待已启动的线程退出，再向调用方传播取消异常。同步工具必须由可信代码实现并保证能够结束，线程无法强制停止，因此同步超时可能延长整个批次的返回时间。任何错误均不会自动重试工具。工具执行模块在 T08a 独立运行，后续由 T08b 和 T08c 接入模型协议及 Agent Runtime。

## T08b 模型流式工具调用

内部 `ModelRequest` 增加可选 `tools: list[ToolDefinition]`，默认空列表。历史消息仍支持 `ModelMessage(role, content)`，并支持 `AssistantToolMessage(content, tool_calls)` 和 `ToolResultMessage(result)`，分别表示 assistant 发起的一组调用以及单个工具结果。两个新消息类型固定角色为 assistant 和 tool，复用 T08a 的 `ToolCall` 和 `ToolResult`。assistant 调用列表非空且 ID 唯一，文本内容可为 null。

OpenAI-compatible 适配器将定义转换为 `{"type":"function","function":{...}}`，空工具列表省略 `tools` 字段。assistant 历史消息的每个调用携带原调用 ID、`type: function`、名称及 JSON 字符串形式的参数。tool 消息携带 `tool_call_id`，其 `content` 为 JSON 字符串，内容为工具结果的 `data` 和 `error` 字段。公开 `POST /runs` 的 agent payload 继续使用 `AgentRunPayload` 校验，仍仅接受文本消息，任何工具定义、assistant 调用历史或 tool 结果消息均返回 422，且不会创建 Run 或 Outbox 记录。

流式 `TextDelta` 仍按到达顺序交付。适配器按非负整数调用 index 分组累积 ID、名称和参数字符串片段，显式重复引入同一 index 或单帧重复 index 均拒绝。只有在收到 `finish_reason=tool_calls` 和完整 SSE `[DONE]` 后才交付 `ModelCompleted(reason="tool_calls", tool_calls=[...], usage=...)`，调用按连续 index 升序排列。每个调用必须具备非空、唯一 ID，非空名称及可解析为 JSON 对象的完整参数。调用名称及参数 Schema 的业务合法性由 T08a 执行器校验。`stop`、`length` 完成时调用列表为空，原文本流序列化保持兼容。

无工具定义的请求不接受工具调用响应。缺失正常完成、调用未完成、重复或冲突的 index/ID、非法参数或其他不一致的完成原因都报告 `ModelError(kind="failure")`，不交付完整调用事件。传输错误、断流和超时遵循 T06 原有错误契约，不自动重试结果不确定的调用。T08b 的独立验证仅检查模型协议，工具执行及多轮 Runtime 集成留待 T08c。

## T08c 多轮 Agent

Worker 为每个 agent Run 注入静态工具定义。每轮完整收到工具请求后，按 ID 和原始顺序追加 assistant 调用及 tool 结果，再开始新一轮。最终 `result.text` 仅包含回答轮文本，`usage` 汇总全部正常完成轮次，缺任一轮则为 null。公共输入保持 T08b 约束。

模型事件的 data 新增从 1 开始的 `round`。后续轮次限流等明确安全错误仅重试当前请求，事件 `model.retrying` 携带 round、retry（从 1 开始）、code、delay_seconds。首次请求沿用 Run 级安全重试。部分输出、结果不确定及后续轮重试耗尽时失败，人工重试仍创建新 Run。

`tool.requested` 表示批次接纳，`tool.completed` 和 `tool.failed` 在批次结束发布。三者携带 round、call_id 和 name，成功时 result 为内置 add 的整数或 null，失败时 code 为工具错误码。执行不确定停止后续模型请求，其他工具错误回填模型。事件发布均为尽力投递，沿用租约与 attempt 检查。

默认 10 轮、20 次工具、后续每轮 3 次额外重试、300 秒，退避 1、2、3 秒，工具并发 4、单次超时 10 秒。最后允许轮次仍请求工具、整个批次超出剩余额度、到达运行截止时间时分别以 `round_limit_exceeded`、`tool_limit_exceeded`、`run_timeout` 终止，不再启动后续操作。

## T11 登录与所有权

[认证契约](auth.md) 适用于全部业务接口。POST /auth/register 和 /auth/login 设置 HttpOnly Cookie，GET /auth/me 返回 id、username、role，POST /auth/logout 撤销。写请求必须带 X-CSRF-Protection: 1。同源浏览器自动携带 Cookie。未登录返回 401，其他用户资源与无归属历史记录返回 404。管理员也受内容归属约束。RunRecord 增加 user_id，服务端从登录会话确定，派生资源通过父 Run 或 Conversation 授权。

## T08d 会话

登录后 POST /conversations 传 {"title":"可选标题"} 创建会话（201）。GET /conversations 按创建时间倒序，GET /conversations/{id} 返回 id、title、created_at、version。GET /conversations/{id}/messages 按 seq 升序返回 role、content、created_at、最新 run_id、status、error 和 original_run_id。列表均为数组，offset 从 0 开始，limit 默认 50，最大 100。POST /conversations/{id}/runs 传 {"content":"提问"} 返回 202 RunAccepted。未授权资源返回 404。

同一会话只允许一个活跃任务（冲突 409）。提交锁定会话，在同一事务内保存用户消息、快照、Run 与 Outbox。完成事务原子追加助手回答。RunRecord 包含 conversation_id 和 message_no。仅允许重试最后未成功回答的问题，复用原快照和用户消息。相同幂等键优先返回已有重试。历史接口读取数据库，按用户、会话与消息版本预热 Redis 成功轮次缓存，版本变更立即失效，TTL 默认 900 秒，缓存故障回源。

API 固定初始快照，Runtime 在各轮动态移除最早的完整问答对，保留系统提示、当前输入及工具链。输入按序列化 UTF-8 字节数（含工具定义）加每条消息及工具 16、固定 32 估算，预留输出 2048，总窗口默认 32768。估算可能偏离实际分词，按模型调整 API 与 Worker 一致的 AGENT_CONTEXT_*。必要内容超限返回 422，执行中超限以 context_limit_exceeded 失败。

## T09 执行记录

GET /runs/{id}/steps 返回本人 Run 的步骤数组，按 seq 升序，offset 默认 0，limit 默认 50、上限 100。每条含稳定 id、attempt、round、kind、name、provider、request_no 或 call_id、started_at、finished_at、status、request、result、usage、error。并行工具以登记顺序编号，使用轮次和调用 ID 关联结果。模型 request 是当轮裁剪后的完整 ModelRequest 快照，含系统消息、工具定义及前序结果，可直接反序列化，不需要读取已变更的会话。未包含连接凭据。模型 result 含 text 和完成事件，失败时可能只有部分文本；工具 result 为 ToolResult。running 表示已登记但尚无权威结果，不能直接重放。结果持久化最多尝试三次，按 Step ID 和有效租约校验幂等性。

## T10 断点恢复

仅在租约过期、有有效 Checkpoint、全部 Step 已确认且预算允许时，扫描器才可将 running 原子转 queued 并写 Outbox。无可靠进度或存在未确认外部调用时仍按 execution_uncertain 失败。Checkpoint 引用初始 Run 及已完成 Step ID，记录阶段、待调用、轮次、重试、工具计数、配置和原始截止时间。工具结果以 Run 行锁串行合并。新 Worker 校验配置，用确定性历史选择和已保存结果重建上下文，只发起剩余操作。工具实现或上下文算法不兼容变动需提升 checkpoint 配置版本。人工重试创建新 Run。

RunRecord.recovery_count 是累计自动恢复次数。新领取后发送 run.recovered，客户端按 attempt 丢弃旧事件，重新查询 steps，按轮次和调用 ID 去重。终态仍以 Run 为准。默认允许两次自动恢复，等待时间计入 deadline。

## T12 额度

[额度接口与账本](quota.md) 记录使用和校正。限制包括全部非终态任务，满额提交返回 429。每次模型请求原子预占与写入 Step，max_tokens 与上下文预留一致。余额不足时同一事务保存剩余时间、所需额度和 blocked 状态（quota_exhausted），不产生模型 Step。Worker 扫描符合条件的记录，恢复截止时间并原子入队，实际请求前再次核对。累计等待超过 AGENT_QUOTA_MAX_BLOCK_SECONDS（默认 86400）转 failed，错误 quota_wait_timeout。额度阻塞不允许直接运维 resume。恢复后的 attempt 增加，recovery_count 只统计租约故障恢复。
