# Docker Compose 部署

## 本地可控模型

在仓库根目录运行，使用 Docker Desktop 的 Linux 容器模式，Docker Engine 25+ 及 Compose 2.24+。下列 PowerShell 命令创建独立项目。首次启动前用密码管理器生成并保存随机数据库密码（建议 32 位以上的字母和数字，须可直接放入 URL），每次操作使用相同密码和项目名。已有卷中的数据库密码不会随环境变量自动变更。

```powershell
$env:POSTGRES_PASSWORD = [System.Net.NetworkCredential]::new('', (Read-Host 'Database password' -AsSecureString)).Password
$dc = @('compose','-p','agent-mvp','-f','compose.yaml','-f','compose.mock.yaml')
docker @dc up -d --build --scale worker=2 --wait
docker @dc ps -a
Invoke-RestMethod http://127.0.0.1:57880/api/health
Invoke-RestMethod http://127.0.0.1:57880/api/ready
```

打开 [Web 对话](http://127.0.0.1:57880)，注册后创建会话。Nginx 提供构建后的 Web 静态文件，将 `/api/` 下的请求去掉前缀转发给 FastAPI，关闭 SSE 缓冲。只有网关绑定本机端口，可用 WEB_PORT 改端口。数据库与 Redis 使用项目独立网络和命名卷。独立 migrate 服务等待数据库就绪并执行 Alembic，成功退出后才启动 API、Dispatcher、Worker。migrate 与三个进程共享同一后端镜像。进程存活检查 /api/health 和 PostgreSQL、Redis 就绪检查 /api/ready 分离。Redis 故障时后者返回 503，保留 API 的 PostgreSQL 查询与任务提交能力。就绪探针不执行付费模型请求，也不代表后台消费已成功，部署后应实际发送消息并查询结果。

| 以此开头的输入 | 可控模型行为 |
| --- | --- |
| calculate | 发出两次 add，读取两个实际工具结果后回复 Results: 5, 30 |
| interrupted | 同一完整输入第一次输出 Partial 后断流，手动重试将成功。重复测试请附加唯一后缀，模型容器重启会清除该记录 |
| slow | 输出 Echo: 后等待 6 秒再输出原文，便于验证流式展示 |
| 其他 | Echo: 后接输入原文 |

模拟服务仅供隔离测试，成功请求固定报告输入 10、输出 4 Token，多轮分别计量。真实模型使用独立项目名和独立卷。外部配置 AGENT_MODEL_BASE_URL、AGENT_MODEL_MODEL、AGENT_MODEL_API_KEY 后去掉模拟覆盖文件再启动，示例如下。真实请求可能产生费用。仅 Worker 注入模型凭据。

```powershell
$dc = @('compose','-p','agent-live','-f','compose.yaml')
docker @dc up -d --build --scale worker=2 --wait
```

切换项目时确保旧项目已停止或使用其他 WEB_PORT。根目录 .env 或进程环境配置 Compose 引用的变量，包括 POSTGRES_PASSWORD、WEB_PORT、AGENT_REDIS_STREAM、AGENT_LEASE_SECONDS、AGENT_COOKIE_SECURE 及上述三个模型变量。容器内的数据库和 Redis 地址固定解析到内部服务。其他通用进程配置（如上下文、执行预算、价格、限额）放入可选的 deploy/settings.env，每行 KEY=VALUE，API、Worker、Dispatcher 共用，不在其中放置任何秘密。修改后重新执行 up。禁止提交本地配置或对外发送包含凭据的 Compose 展开配置和容器检查输出。

以下命令使用当前 $dc 指定的项目。管理员初始化仅在需要时执行一次。down 保留数据卷，禁止对需要保留数据的实例使用 down -v。调整 Worker 数量前先让在途任务完成，以免中断正在调用的模型。

```powershell
docker @dc exec api python -m agent_platform.admin
docker @dc logs --tail 80 api dispatcher worker
docker @dc down
```

## HTTPS 入口

实际公网发布等待确认服务器和域名。在目标机使用可信 HTTPS 入口代理到本机 127.0.0.1:57880，配置域名证书及续期、HTTP 到 HTTPS 重定向和 HSTS。保留原 Host、Cookie、Last-Event-ID、CSRF 请求头和同源路径，关闭缓存、响应缓冲和自动重试，读取超时大于心跳间隔。设置 AGENT_COOKIE_SECURE=true 后再启动。不要打开跨域凭证访问或发布 API、数据库、Redis 和模型服务端口。内置网关覆写客户端传来的转发地址，API 只应由受信任的项目内部网络访问。外层代理下需在入口按真实来源限速，并为内置网关配置仅信任该代理地址的 real_ip 设置，否则多个用户共享代理地址限额。

## 一致性备份与隔离恢复

安排维护窗口，关闭写入口并等未结束的 Run 全部处理完成，确认没有需要重投的排队任务。数据库包含认证数据及私人对话，备份须加密并存放在受限目录。以下命令将 PostgreSQL 自定义格式备份复制到仓库外的专用目录，避免通过终端转换二进制数据。

```powershell
docker @dc stop web api
docker @dc exec -T db psql -U agent -d agent -c "SELECT status,count(*) FROM runs GROUP BY status"
# 确认只剩 succeeded 和 failed 后继续
docker @dc stop worker dispatcher
docker @dc exec -T db pg_dump -U agent -d agent -Fc -f /tmp/agent.dump
docker @dc cp db:/tmp/agent.dump ../agent.dump
docker @dc exec -T db rm /tmp/agent.dump
docker @dc start dispatcher worker api web
```

恢复到全新且从未使用的 Compose 项目和空数据库卷，保留原项目。以下演练使用可控模型。恢复前后核对数据库备份和实际版本，不把旧 Redis Stream 作为恢复依据。若备份包含未完成任务，先隔离 Worker 并逐条核对 Step、Checkpoint、Outbox 和外部调用事实，避免重放不确定操作。

```powershell
$restore = @('compose','-p','agent-restore','-f','compose.yaml','-f','compose.mock.yaml')
$env:WEB_PORT = '57881'
docker @restore up -d db --wait
docker @restore cp ../agent.dump db:/tmp/agent.dump
docker @restore exec -T db pg_restore --exit-on-error --single-transaction --no-owner -U agent -d agent /tmp/agent.dump
docker @restore exec -T db rm /tmp/agent.dump
docker @restore exec -T db psql -U agent -d agent -c "DELETE FROM sessions"
docker @restore up -d --build --wait
Invoke-RestMethod http://127.0.0.1:57881/api/ready
```

在演练实例重新登录并抽查消息、执行历史及额度记录。演练结束后停止该项目，清除临时端口变量，按数据保留要求处置备份及演练卷。
