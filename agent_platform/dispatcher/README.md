# Outbox 投递器

先按项目 README 安装依赖、配置 `.env` 并执行数据库迁移。启动 Redis 后，从项目根目录独立启动投递器。

```powershell
.venv\Scripts\python.exe -m agent_platform.dispatcher
```

投递器按照共享配置使用 `AGENT_DATABASE_URL`、`AGENT_REDIS_URL`、`AGENT_REDIS_STREAM` 和 `AGENT_LEASE_SECONDS`。每次原子领取一个 Outbox 事件，通过 XADD 发送 run_id 和 event_id，收到成功响应后才标记已投递。

Redis 请求失败时释放领取；数据库故障或进程中断导致领取无法释放时，租约过期后重新领取。空闲或发生暂时故障时等待一秒后继续。投递语义为至少一次，Worker 通过 RunStore 原子领取避免重复执行。

验收测试需配置独立的 PostgreSQL 与 Redis 测试连接。

```powershell
$env:AGENT_TEST_DATABASE_URL = "postgresql+psycopg://agent:placeholder@localhost:5432/agent_test"
$env:AGENT_TEST_REDIS_URL = "redis://localhost:6379/0"
.venv\Scripts\python.exe -m pytest -q tests/test_dispatcher.py
```

各用例使用独立的 PostgreSQL schema 和 Redis Stream，测试结束后清理。
