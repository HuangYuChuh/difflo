# 可灵官方 Remote MCP 接口样本

中国站使用 `https://klingai.com/mcp`，默认直连。海外站使用 `https://kling.ai/mcp`。两个区域的授权服务器和资源地址各自独立。

## 只读登录

```sh
difflo auth kling-login --account studio --region cn --browser
difflo auth kling-login --account studio --region cn --check
```

`studio` 是本地账号名。第一条命令在浏览器打开可灵官方授权页，回调只监听本机随机端口，15 分钟内有效。第二条从加密凭据库读取授权，返回会员类型、剩余积分、各工具可用模型和默认模型。重复绑定时，`duplicate_logins` 会列出同一区域共享积分的其他本地账号。

省略 `--region` 时使用中国站。海外站使用 `--region global`，默认遵循 `HTTPS_PROXY` 和 `NO_PROXY`。两站都可以用配置项 `providers.kling.bypass_proxy` 覆盖默认代理设置。两个区域的登录互不通用。

分步登录时，先运行 `difflo auth kling-login --account studio`，打开返回的 `authorize_url`。授权后浏览器会跳转到 `http://127.0.0.1:3427/oauth/callback`。分步模式不启动本机监听器，浏览器可能显示连接失败。保留完整回调网址，在同一数据目录下运行 `difflo auth kling-login --account studio --callback-stdin`，通过标准输入传入该网址。回调含一次性授权码，请勿写入命令行参数或日志。

`difflo auth list` 只列出凭据名称。用 `difflo auth delete --key kling/oauth/cn/studio` 删除这个账号在本地保存的授权。

## 样本内容

| 样本 | 验证范围 |
| --- | --- |
| `cn/oauth_discovery.json`、`global/oauth_discovery.json` | 未登录时向两个路径发送 `tools/list`，保留 401 挑战、受保护资源和授权服务器的公开元数据 |
| `cn/tools_list.json` | 中国站登录后返回的 20 项工具名称与输入结构，按名称排序，省去工具说明 |
| `cn/who_am_i.json` | 模型能力的字段类型，每个非空数组只保留首项的结构 |
| `cn/models.json` | 7 类工具的默认模型、14 个不同模型的正式名称、参数和素材要求，取自同一中国站账号 |
| `cn/query_membership_and_credits.json` | 会员和积分的字段类型 |

中国站通过动态客户端注册、S256 PKCE 和本机回调完成授权。只申请 `generation.read` 和 `account.credit.read`。直接查询和先发送 `initialize` 再查询均返回相同的工具名称。工具目录只表示服务端公开的接口，调用权限由授权范围单独决定。

能力和积分样本中的 `float64` 表示 JSON 数值经 Go 解码后的类型。代码将用户编号直接解码为整数，避免精度损失。样本没有保留账号编号、余额、会员等级或令牌。模型权限以账号的实时查询为准。

`query_tasks` 要求字符串 `generationId`，`taskTraceId` 为可选字段。没有验证真实的上传响应、生成回执、终态作品地址和扣费错误。海外站只验证了公开授权元数据。

## 离线验证范围

可灵客户端只允许查询账号和积分。网关尚未注册可灵生成通道。

- `ModelCatalog.PlanTool` 按账号模型清单校验文生图、图生图、文生视频、图生视频、全能参考视频和动作控制的参数名、必填项及素材槽位。参数值的取值范围与实际计费需另行验证。
- `BuildUploadForm` 按 `ticket`、`file` 的顺序组装表单并计算正文长度。它不会申请上传凭据或发送文件。
- `SubmitJournal` 在 SQLite 中以请求标识的 SHA-256 摘要防止重复提交。同一请求只有一个写入者，收到任务编号后只能由原区域的原账号查回。没有回执时保留记录并阻止重发。只有确认未建单的同步拒绝才能释放正在提交的记录。使用 `:memory:` 时记录仅在当前进程内有效。

本地测试覆盖并发抢占、写入后进程退出、回执迟到和费用未知等情况。线上调用仍需核实实际上传和作品域名、扣费字段以及明确未建单的错误类型。

## 验证

默认测试只使用本地样本。以下两条命令分别检查双区公开授权信息和已登录的中国站账号。账号检查需要先设置 `DIFFLO_KLING_DATA_DIR` 为已有凭据目录的绝对路径、`DIFFLO_KLING_ACCOUNT` 为本地账号名。检查只读取模型和积分，必要时刷新本地授权。

```sh
go test -count=1 -tags klinglive -run '^TestLivePublicDiscovery$' ./internal/adapter/kling
go test -count=1 -tags klinglive -run '^TestLiveKlingReadOnly$' ./internal/adapter/kling
```
