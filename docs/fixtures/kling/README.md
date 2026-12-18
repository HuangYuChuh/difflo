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

删除授权会保留加密的身份绑定。原用户可用原名再次登录，其他用户须使用新名称。提交日志、回执和账本通过由主密钥派生的身份摘要核对原用户。更换主密钥会改变摘要。请将原主密钥、凭据库与任务数据库配套保管。

同一区域的同一用户只启用一个本地账号。首次启动按配置顺序选择，重启优先沿用仍启用的原账号。首次绑定新账号后重启服务以重新核对别名。中国站与海外站分别记账。

## 中国站生成授权

默认登录申请 `generation.read` 和 `account.credit.read`。生成还需要 `generation.create`。可灵授权页会显示应用名称 `Difflo Media`。以下两条命令只登录并核验授权和余额。

```sh
difflo auth kling-login --account studio --region cn --allow-generation --browser
difflo auth kling-login --account studio --region cn --allow-generation --check
```

分步登录时，申请和接收回调的命令都要指定 `--allow-generation`。程序会同时核对首次申请的范围和当前凭据的权限。只读登录和令牌刷新都不能扩大用户同意的范围。`can_generate` 只描述账号授权。网关还会检查区域的媒体域名。

## 查账与恢复

同一份本地 SQLite 任务库由一个 `serve` 或 `mcp` 进程执行。另一个服务须等原服务退出。`doctor` 和 `quota --sync=false` 只读取任务之外的配置与余额。`quota --sync=true` 通过变更序号和账号身份核对后写入余额，遇到过期快照会返回 `skipped_stale`。

预占可以退回。取消或租约过期只释放名额和预占，已确认的扣款保留。提交与查账重叠时，账本用余额下降抵扣当时在途任务的费用，同一笔下降只计算一次。若同时存在站外消费，余额归属无法从总数确定。`known_exact=false` 表示仍需查账。明确的零积分和未知费用分开记录。

服务启动时先在本地恢复原回执。可灵排队中的视频使用正常视频查询时限，默认 15 分钟。查询、结算或下载中断时，任务进入 `reconciling`，每 30 秒尝试恢复原任务。下载失败会重新查询作品地址，账本按同一个预约结算一次。

| 状态码 | 后续动作 |
| --- | --- |
| `authorization_pending` | 为原区域和原账号重新授权，服务会重新读取授权 |
| `identity_pending` | 核实原身份。缺少身份摘要的旧回执仍保留费用，程序不会猜测原用户 |
| `adapter_pending` | 恢复原渠道配置并重启服务 |
| `receipt_pending`、`settlement_pending` | 核实提交日志、任务库及账本是否可用 |
| `query_pending`、`media_pending` | 等待服务重新查询原任务或取回作品 |

## 样本内容

| 样本 | 验证范围 |
| --- | --- |
| `cn/oauth_discovery.json`、`global/oauth_discovery.json` | 未登录时向两个路径发送 `tools/list`，保留 401 挑战、受保护资源和授权服务器的公开元数据 |
| `cn/tools_list.json` | 中国站登录后返回的 20 项工具名称与输入结构，按名称排序，省去工具说明 |
| `cn/who_am_i.json` | 模型能力的字段类型，每个非空数组只保留首项的结构 |
| `cn/models.json` | 7 类工具的默认模型、14 个不同模型的正式名称、参数和素材要求，取自同一中国站账号 |
| `cn/query_membership_and_credits.json` | 会员和积分的字段类型 |
| `cn/file_upload.json`、`cn/upload_result.json` | 上传凭据、到期时间、接收文件的域名和上传后的 `data.url` |
| `cn/submit_image_to_*.json` | 图生图和图生视频回执中的任务编号、扣费字段及类型 |
| `cn/query_image_to_*.json` | 排队、生成中和完成时返回的状态、作品类型与域名 |

中国站通过动态客户端注册、S256 PKCE 和本机回调完成授权。直接查询和先发送 `initialize` 再查询均返回相同的工具名称。工具目录只表示服务端公开的接口，调用权限由授权范围单独决定。

能力和积分样本中的 `float64` 表示 JSON 数值经 Go 解码后的类型。代码将用户编号直接解码为整数，避免精度损失。样本没有保留账号编号、余额、会员等级或令牌。模型权限以账号的实时查询为准。

`query_tasks` 要求字符串 `generationId`，`taskTraceId` 为可选字段。样本只保留字段类型、公开域名、状态和媒体类型。未保留上传凭据、签名参数、作品路径或任务编号。海外站只验证了公开授权元数据。

## 网关配置和验证范围

`difflo init` 创建默认关闭的 `kling-example` 账号。账号名要和登录命令一致。中国站使用 `region: cn`，海外站使用 `region: global`。端点按区域固定。启用账号后运行 `difflo quota --sync=true`，把官方返回的可用总积分记入 `monthly_sub`。这个名称是 Difflo 的账本分类，不代表积分的实际有效期。

中国站支持生成。海外站仅可登录和查账。中国站通过 `klingai.com` 上传，仅接受实测的 `p2-fdl.klingai.com` 和 `p4-fdl.klingai.com` 图片域名，以及 `v2-fdl.kechuangai.com` 和 `v4-fdl.kechuangai.com` 视频域名。重复查询同一个任务时域名可能轮换。新域名需要先核实。下载失败时保留原任务，不重新生成。

默认优先选择可信的 `urlWithoutWatermark`，缺失时取 `url`。账号设置 `"prefer_watermark_free": false` 会选择普通作品。可灵的「AI 生成」标识由官网账号设置独立控制。官方作品链接有效期为 24 小时，网关下载后返回本地素材地址。

文字任务按媒体类型选择工具。有图片时使用图生图或图生视频，有视频参考时选择全能参考视频，指定动作方向时选择动作控制。`extra.kling_tool` 可显式指定下列六种工具之一。素材仅接受已存入 Difflo 的 `reference_ids`。

- `ModelCatalog.PlanTool` 按账号模型清单校验 `text_to_image`、`image_to_image`、`text_to_video`、`image_to_video`、`omni_ref_video` 和 `motion_control` 的参数名、必填项及素材槽位。参数值的取值范围与实际计费需另行验证。
- `file_upload` 返回一次性上传票据。独立客户端依次发送 `ticket`、`file`，不携带 OAuth 授权头，禁止重定向。回包中的 `data.fileSize` 和 `data.fileType` 必须与原文件一致。支持 PNG、JPEG 和 MP4。图片宽高比须在 1∶2 到 2∶1 之间，长边小于 4096 像素。
- `SubmitJournal` 在 SQLite 中以请求标识的 SHA-256 摘要防止重复提交。同一请求只有一个写入者，收到任务编号后只能由原区域的原账号查回。没有回执时保留记录并阻止重发。只有确认未建单的同步拒绝才能释放正在提交的记录。使用 `:memory:` 时记录仅在当前进程内有效。

当提交结果未知时，事件流和 REST 返回 `submit_uncertain`、`retryable=false`。保留原幂等键，核实原账号的任务和扣费。换键提交会被视作新任务。重启恢复测试覆盖 SQLite 写入后中断、原任务查回和重复请求。

充足余额并不保证单次任务所需积分。只有可灵明确返回 `TASK.PointNotEnough` 且没有受理或扣费信号时，网关才允许尝试下一个账号。该拒绝条件取自官方客户端的错误约定，尚未用真实扣费请求验证。

## 中国站实测

本次图生图使用一张 1280 × 800 的 PNG。图生视频直接引用可灵返回的图片网址。两次请求均设置 `imageCount=1`。表中积分来自提交回执，并与每次提交前后的可用余额差额一致。价格和可用模型以当前账号为准。

| 工具 | 模型 | 请求规格 | 下载结果 | 消耗积分 |
| --- | --- | --- | --- | ---: |
| 图生图 | `kling-image-v3_0_omni` | `1k` | PNG，880 × 1168 | 1 |
| 图生视频 | `kling-video-v3_0_turbo` | `720p`，3 秒 | H.264，832 × 1104，24 帧/秒，共 73 帧 | 24 |

两件作品都只返回普通地址。没有验证该账号的无水印下载。未设置画幅时，生成图片的宽高比可能改变。需要固定画幅时，请选择支持 `aspect_ratio` 的模型并传入该参数。

## 验证

默认测试只使用本地样本。以下两条命令分别检查双区公开授权信息和已登录的中国站账号。账号检查需要先设置 `DIFFLO_KLING_DATA_DIR` 为已有凭据目录的绝对路径、`DIFFLO_KLING_ACCOUNT` 为本地账号名。检查只读取模型和积分，必要时刷新本地授权。

```sh
go test -count=1 -tags klinglive -run '^TestLivePublicDiscovery$' ./internal/adapter/kling
go test -count=1 -tags klinglive -run '^TestLiveKlingReadOnly$' ./internal/adapter/kling
```

设置 `DIFFLO_KLING_REQUEST_KEY` 为已完成任务的幂等键后，可以只查原任务并下载验证。若提交日志使用自定义路径，另设 `DIFFLO_KLING_JOURNAL` 为数据库绝对路径。

```sh
go test -count=1 -tags klinglive -run '^TestLiveKlingReconcile$' ./internal/e2e
```
