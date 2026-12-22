# T12 用户额度和执行成本

## 接口

沿用登录 Cookie 和写操作的 `X-CSRF-Protection: 1`。表中为 FastAPI 路径，Compose 入口加 `/api`。

| 请求 | 权限与结果 |
| --- | --- |
| GET /quota | 当前用户的 tokens、period、period_start、period_end、max_active、active、reserved、actual、estimated、used、remaining 和 overage |
| GET /quota/ledger?limit=50&offset=0 | 本人模型请求账本，按预占时间倒序，limit 范围 1–100。含 Run、Step、模型、预占、结算依据、输入输出用量、价格快照与估算成本 |
| PUT /admin/users/{user_id}/quota | 管理员提交 `{"tokens":100000,"period":"daily","max_active":20}`，返回更新后的用户额度快照 |
| PUT /admin/usage/{step_id} | 管理员依据可信记录提交 `{"input_tokens":12,"output_tokens":5}`，修正估算用量。重复提交同一结果成功，冲突或修正非估算项返回 409。账本记录修正人及时间，沿用原价 |

登录缺失返回 401，普通用户访问管理接口返回 403。管理员管理配额不获得会话内容读取权限。公开注册只使用默认值。管理员可将 tokens 或 max_active 设为 0，分别暂停新模型请求或新建 Run。

## 计量规则

- 活跃 Run 包括 queued、running、retrying、blocked。达到用户或平台上限时提交和新建重试返回 429，原事务回滚。修改上限立即生效，不中断已开始的操作。
- 用户周期可选 daily（UTC 日）、monthly（UTC 自然月）、fixed（累计、无起止时间）。平台按 UTC 日计量。每笔账以 PostgreSQL 预占时间为准，跨周期结算仍归原周期。变更周期立即按新窗口汇总已有账本，避免切换后清空历史。账本保留当时的周期边界。
- 每次实际模型请求包括重试均按 Step ID 独立预占。预占量为 Context Manager 的输入估算（含工具定义和消息开销）加服务端最大输出及 64 Token 余量。预占与 Step 开始同事务，结算与结果、Checkpoint 同事务。用户和全局限额检查使用同一 PostgreSQL 事务级 advisory lock 串行化，在调用外部服务前释放。MVP 直接汇总账本，随着历史规模增长需监控锁等待与查询耗时。
- 账本 reserved 字段保留原始预占值，只有 source=reserved 占用未结算额度。actual 使用模型返回的输入加输出，estimated 在完整结束但缺少 Usage 时按输入估算和文本、工具调用的 UTF-8 字节量估算输出，断流、中断或结果未知时使用整笔预占。released 表示确认未调用或明确拒绝，不计用量。corrected 归入 actual。实际超额照实记录。used 为 actual 与 estimated 之和，remaining 扣除 used 和未结算预占后最低为 0。
- 额度不足进入 blocked，错误码 quota_exhausted。Worker 扫描到刷新或提额后按原 Run ID 重新入队，实际发起请求前再次检查。暂停期间保留模型、工具和重试计数，累计等待达到上限以 quota_wait_timeout 失败。恢复与清算均不重放已完成的工具。

## 服务端配置

Compose 可写入 deploy/settings.env，所有进程使用相同配置。下列价格按当前固定模型每百万输入、输出 Token 的美元数记录，仅为测试示例，实际接入前需按服务商报价设置并更新版本。费用用于估算，无扣款行为。

```dotenv
AGENT_QUOTA_DEFAULT_TOKENS=100000
AGENT_QUOTA_DEFAULT_ACTIVE=20
AGENT_QUOTA_GLOBAL_TOKENS=10000000
AGENT_QUOTA_GLOBAL_ACTIVE=1000
AGENT_QUOTA_MAX_BLOCK_SECONDS=86400
AGENT_QUOTA_INPUT_PRICE=1
AGENT_QUOTA_OUTPUT_PRICE=2
AGENT_QUOTA_PRICE_VERSION=example-v1
```

在独立数据库与 Redis 环境下运行 `python -m pytest tests/test_quota.py -q`。可控服务默认上下文配置、无系统提示下，给新用户设置 2650 Token 并发送 calculate，核对完成工具调用后等待额度。将额度升到 100000，核对相同 Run 最终成功，工具步骤仅两条。
