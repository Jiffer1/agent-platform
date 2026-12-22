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
- echo 返回 payload，fail 返回确定性失败，retry 首次返回 safe_retry、后续成功，block 首次返回 blocked、运维恢复后成功。agent 由 Agent Runtime 通过 `ModelProvider` 执行一次模型请求。TaskExecutor 输入为 RunInput 和当前 attempt，输出为成功 JSON 值或带分类的错误。

## Redis Streams

默认 stream 为 agent:runs，消费组为 agent-workers；消息字段为 run_id、event_id（UUID 字符串）。消费组从 0 创建，Worker 使用独立 consumer 名称，XREADGROUP 领取新消息，XAUTOCLAIM 回收超过租约时长的 pending 消息。

投递器通过 claim_pending 原子获取未投递或租约过期的 Outbox 事件，使用 XADD 发布。仅收到成功响应后调用 mark_published 持久化发布时间；失败调用 release 或等待租约到期。两个操作都校验未过期的投递令牌，返回 False 代表失效。发布成功而数据库更新失败可重复投递，RunStore.claim 保证重复消息不重复领取 running 或终态记录。

Worker 在数据库领取成功并持久化处理结果后 XACK。若 claim 返回 None（Run 已被领取、终止或不存在），可确认重复或无效消息。数据库暂时不可用时保留 pending。租约超时恢复通过数据库独立扫描实现，避免依赖消息是否仍在 pending。MVP 不主动裁剪未确认消息。
