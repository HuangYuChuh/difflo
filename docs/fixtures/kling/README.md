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

## 中国站生成授权

默认登录申请 `generation.read` 和 `account.credit.read`。生成还需要 `generation.create`。可灵授权页会显示应用名称 `Difflo Media`。以下两条命令只登录并核验授权和余额。

```sh
difflo auth kling-login --account studio --region cn --allow-generation --browser
difflo auth kling-login --account studio --region cn --allow-generation --check
```

分步登录时，申请和接收回调的命令都要指定 `--allow-generation`。程序会同时核对首次申请的范围和当前凭据的权限。只读登录和令牌刷新都不能扩大用户同意的范围。`can_generate` 只描述账号授权。网关还会检查区域的媒体域名。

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

## 网关配置和验证范围

`difflo init` 创建默认关闭的 `kling-example` 账号。账号名要和登录命令一致。中国站使用 `region: cn`，海外站使用 `region: global`。端点按区域固定。启用账号后运行 `difflo quota --sync=true`，把官方返回的可用总积分记入 `monthly_sub`。这个名称是 Difflo 的账本分类，不代表积分的实际有效期。

网关已注册可灵适配器。两个区域都需要实测媒体域名才能开放生成。目前区域域名清单为空，任务会在申请上传凭据和扣费前结束。默认优先使用有效的无水印作品。账号配置 `prefer_watermark_free: false` 选择普通作品。

文字任务按媒体类型选择工具。有图片时使用图生图或图生视频，有视频参考时选择全能参考视频，指定动作方向时选择动作控制。`extra.kling_tool` 可显式指定下列六种工具之一。素材仅接受已存入 Difflo 的 `reference_ids`。

- `ModelCatalog.PlanTool` 按账号模型清单校验 `text_to_image`、`image_to_image`、`text_to_video`、`image_to_video`、`omni_ref_video` 和 `motion_control` 的参数名、必填项及素材槽位。参数值的取值范围与实际计费需另行验证。
- `BuildUploadForm` 按 `ticket`、`file` 的顺序组装表单并计算正文长度。它不会申请上传凭据或发送文件。
- `SubmitJournal` 在 SQLite 中以请求标识的 SHA-256 摘要防止重复提交。同一请求只有一个写入者，收到任务编号后只能由原区域的原账号查回。没有回执时保留记录并阻止重发。只有确认未建单的同步拒绝才能释放正在提交的记录。使用 `:memory:` 时记录仅在当前进程内有效。

当提交结果未知时，事件流和 REST 返回 `submit_uncertain`、`retryable=false`。保留原幂等键，核实原账号的任务和扣费。换键提交会被视作新任务。重启恢复测试覆盖 SQLite 写入后中断、原任务查回和重复请求。

充足余额并不保证单次任务所需积分。只有可灵明确返回 `TASK.PointNotEnough` 且没有受理或扣费信号时，网关才允许尝试下一个账号。该拒绝条件取自官方客户端的错误约定，尚未用真实扣费请求验证。

## 验证

默认测试只使用本地样本。以下两条命令分别检查双区公开授权信息和已登录的中国站账号。账号检查需要先设置 `DIFFLO_KLING_DATA_DIR` 为已有凭据目录的绝对路径、`DIFFLO_KLING_ACCOUNT` 为本地账号名。检查只读取模型和积分，必要时刷新本地授权。

```sh
go test -count=1 -tags klinglive -run '^TestLivePublicDiscovery$' ./internal/adapter/kling
go test -count=1 -tags klinglive -run '^TestLiveKlingReadOnly$' ./internal/adapter/kling
```
