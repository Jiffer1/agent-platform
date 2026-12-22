# T11 身份与资源隔离

先安装 requirements.lock 并迁移到 head。通过服务端交互命令 `python -m agent_platform.admin` 输入新用户名和密码创建管理员。该入口不会提升已注册账户的权限。管理员使用普通登录接口。

注册、登录及其他写操作必须提供 `X-CSRF-Protection: 1`。浏览器跨源无法通过该自定义请求头的预检，反向代理不得开启跨源访问或代填请求头。浏览器发送的跨站和同站不同源写请求也会被拒绝。HTTPS 环境必须设置 `AGENT_COOKIE_SECURE=true`，本地 HTTP 默认 false。不要将 Cookie、密码、请求体写入访问日志。代理转发地址只信任受控网关。

| 方法 | 路径 | 行为 |
| --- | --- | --- |
| POST | /auth/register | JSON username、password，成功 201 并登录，用户名冲突 409 |
| POST | /auth/login | 同上，成功 200，认证失败 401 |
| GET | /auth/me | 当前账户，未登录 401 |
| POST | /auth/logout | 当前 Session 作废并清除 Cookie，204 |
| PATCH | /admin/users/{user_id} | 仅管理员，JSON active 布尔值，204。禁用账户撤销全部会话，禁止修改自身状态 |

注册、登录及 me 返回 id、username、role。用户名去除首尾空白并经 NFKC 和大小写折叠后允许 3–64 个字母、数字、点、下划线或连字符，密码 8–128 字符。密码使用 Argon2id，注册只创建 user。注册和登录共用每分钟每个用户名 10 次、每个地址 60 次的 PostgreSQL 限制，超限 429。登录生成 256 位随机凭据，以 HttpOnly、SameSite=Strict 的 agent_session Cookie 传递，数据库只保存其 SHA-256 摘要。有效期 `AGENT_SESSION_SECONDS` 默认 86400 秒，固定到期，退出登录删除对应记录。再次登录会替换本浏览器原 Session。

PowerShell 示例使用测试账户，本地 HTTP 服务先按 README 启动。

```powershell
$base = 'http://127.0.0.1:8000'
$headers = @{ 'X-CSRF-Protection' = '1' }
$login = @{ username = 'tester'; password = 'local-example-only' } | ConvertTo-Json
Invoke-RestMethod -Method Post "$base/auth/register" -ContentType application/json -Headers $headers -Body $login -SessionVariable session
$run = Invoke-RestMethod -Method Post "$base/runs" -ContentType application/json -Headers $headers -Body '{"task":"echo"}' -WebSession $session
Invoke-RestMethod "$base/runs/$($run.id)" -WebSession $session
Invoke-RestMethod -Method Post "$base/auth/logout" -Headers $headers -WebSession $session
```

Run 创建、查询、重试及 SSE 均需登录，未认证 401，无权访问的资源与不存在的资源统一返回 404。用户仅可访问本人资源，管理员亦同。历史无主 Run 保持 NULL。每个 SSE 帧发送前重新查询 Session，过期、注销或账户禁用时结束连接。Redis 缺失不影响认证及权威 Run 查询。API 路由从 `CurrentUser` 或 `Admin` 依赖取得用户，在存储查询中带上 `user_id=user.id`。没有传入用户的存储接口仅限 Worker 等可信内部路径，Worker 从 PostgreSQL RunRecord 获取归属。
