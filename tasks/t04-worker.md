# T04 后台执行器

## 启动

先完成 PostgreSQL 迁移，启动 Redis，在 worktree 的 `.env` 中设置数据库和 Redis 连接、Stream、消费组及租约参数。使用 Python 3.12 和锁定依赖执行：

```powershell
python -m agent_platform.worker
```

每个进程使用独立消费名称，自动从 Stream ID 0 创建消费组，并在退出时关闭 Redis 连接与数据库 Engine。

## 执行与恢复

- Worker 通过 Redis Streams 读取新消息，并使用 XAUTOCLAIM 回收超过配置租约时长的 pending 消息。
- PostgreSQL 原子领取 Run，只有领取成功的 Worker 执行任务。执行期间每隔租约时长的三分之一续约。
- 成功、失败、安全重试和阻塞均使用共享 RunStore 持久化；成功保存结果后确认 Redis 消息，重复、无效消息也可确认。数据库异常时保留 pending。
- 每轮消费前扫描过期 running 与到期 retrying。过期任务标记 execution_uncertain，禁止自动再次执行；到期重试任务由存储重新调度到 Outbox。
- 运维确认阻塞原因消除后，可通过 `PostgresRunStore(engine).resume(run_id)` 恢复；恢复任务原子生成新 Outbox 事件。

支持的确定性任务是 echo（返回 payload）、fail（失败）、retry（首次安全重试，后续成功）及 block（首次阻塞，恢复后成功）。

## 验证

配置独立 PostgreSQL 测试数据库及 Redis 测试实例：

```powershell
$env:AGENT_TEST_DATABASE_URL = "postgresql+psycopg://agent:placeholder@localhost:5432/agent_test"
$env:AGENT_TEST_REDIS_URL = "redis://127.0.0.1:6379/0"
python -m pytest -q tests/test_worker.py
```

集成测试在独立随机数据库 schema 和 Redis Stream 中运行，完成后自动清理测试资源。
