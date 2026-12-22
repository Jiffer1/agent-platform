# T06 模型接口

`agent_platform.models` 定义与提供商无关的同步 `ModelProvider` 接口，符合当前 Worker 的同步执行方式。

```python
from contextlib import closing

from agent_platform.config import ModelSettings
from agent_platform.models import ModelMessage, ModelRequest, TextDelta
from agent_platform.models.openai import OpenAICompatibleProvider

provider = OpenAICompatibleProvider(ModelSettings())
request = ModelRequest(messages=[ModelMessage(role="user", content="Hello")])
with closing(provider.stream(request)) as events:
    for event in events:
        if isinstance(event, TextDelta):
            print(event.text, end="", flush=True)
        else:
            print(event.reason, event.usage)
```

`ModelRequest` 包含按顺序排列的消息，支持 `system`、`user` 和 `assistant` 角色。`TextDelta` 携带新增文本，消费方按顺序拼接。成功流以唯一的 `ModelCompleted` 结束，包含结束原因 `stop` 或 `length`，后者表示因输出长度限制结束。`ModelUsage` 包含输入、输出及总 token 数，缺少用量时为 `None`。

`ModelEvent` 是有类型的事件联合，后续工具调用可以新增专用增量事件及相关消息结构。T06 支持单候选文本输出，工具调用、拒答及其他结束原因视为不支持的响应。T07 负责通过 `TaskExecutor` 消费事件并持久化 Run。

## 响应与连接语义

- 使用 HTTP POST 和 SSE，忽略注释、空事件、角色增量和空文本。允许分段到达的 UTF-8 数据及独立用量事件。
- 成功需要支持的 `finish_reason` 和完整的 SSE `[DONE]`，消费方收到完成事件前连接已关闭。只有结束原因、EOF 或部分文本均无法证明完整成功。
- 默认请求 `stream_options.include_usage`；不支持此参数的兼容服务可配置 `AGENT_MODEL_INCLUDE_USAGE=false`。服务未返回用量时允许正常结束。
- `AGENT_MODEL_TIMEOUT_SECONDS` 为连接、读、写及连接池等待的单次超时，流式读取每次等待适用该值，模型调用累计时长可以超过该值。
- 每次调用建立独立 HTTP 客户端，未隐式重试，也不跟随重定向。消费方提前退出时使用 `closing` 或显式 `close()` 释放连接。
- API key 使用 `SecretStr` 配置，仅进入 Authorization 请求头；错误摘要使用固定文字及 HTTP 状态码，不包含响应正文、原始异常或凭据。

## 失败分类

异常 `ModelError` 包含与现有执行结果匹配的 `kind`、稳定的 `code` 和简要消息。后续 Runtime 可以按此转换为 `ExecutionFailure`。

| 场景 | kind | code |
| --- | --- | --- |
| 请求前连接建立失败、连接或连接池超时 | `safe_retry` | `connection_failed` |
| HTTP 429，服务明确拒绝请求 | `safe_retry` | `rate_limited` |
| HTTP 401 / 403 | `failure` | `authentication_failed` |
| 其他 HTTP 错误，包括 5xx | `failure` | `http_error` |
| 读写超时，调用结果无法确认 | `failure` | `timeout` |
| EOF 缺少结束事件或响应后连接失败 | `failure` | `stream_interrupted` |
| 非法 SSE 数据、非流式响应、不支持的结束原因 | `failure` | `invalid_response` |
| 其他 HTTP 传输异常 | `failure` | `transport_error` |
| 缺少密钥、模型或无效服务地址 | `failure` | `configuration_error` |

收到部分输出后发生故障必须报告失败。`safe_retry` 仅提供给上层现有重试机制使用。`blocked` 分类保留给后续能明确识别的外部条件。

## 验收结果

使用 PostgreSQL 16、Redis 7.4 和 Python 3.12 执行完整测试套件，74 项全部通过，无跳过项。覆盖模型替身测试、确定性任务、存储、API、投递器、Worker 及端到端故障恢复。`pip check` 通过。真实模型验证命令作为可选项，未在本次离线验收中执行。
