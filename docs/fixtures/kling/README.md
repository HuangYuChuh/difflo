# 可灵官方 Remote MCP 接口样本

新登录使用可灵官方插件地址。中国站为 `https://klingai.com/mcp/plugin`，默认直连。海外站为 `https://kling.ai/mcp/plugin`。两个区域的授权服务器和凭据各自独立。

原有的 `/mcp` 授权和未过期的登录请求继续使用原地址。无需重新登录。两个地址分别维护 MCP 会话，共用同一客户端的请求间隔。登录、刷新、查账、上传、提交和查询均核对原始授权资源，失败不切换地址重发。

## 只读登录

```sh
difflo auth kling-login --account studio --region cn --browser
difflo auth kling-login --account studio --region cn --check
```

`studio` 是本地账号名。第一条命令只在本机随机端口监听，浏览器先打开 Difflo 页面。若页面未显示，在同一台电脑打开终端打印的本机地址。请在 15 分钟内点击「前往可灵官网授权」，确认应用名称为 `Difflo Read Only`。可灵授权请求自注册后 15 分钟内有效。重复点击沿用同一请求，不延长有效期。

本机页顶部显示站点和域名。官网会在新标签页打开，请保留两个页面直到核验结束。本机页显示「等待授权」时，登录尚未完成。只有写入凭据并读回核实后，本机页才显示「授权已保存」。

1. 在可灵官网核对应用和权限，确认后点击「同意授权」。Difflo 只申请查询权限，官网的权限说明可能也列出创建任务。
2. 若官网停在「可灵已连接」，请点击 **「打开 Difflo Read Only」**。即使官网提示可以关闭，Difflo 也可能仍在等待这一步。
3. 等 Difflo 显示账号、可用积分和模型数量。此时 Difflo 已核对两次查询的用户身份，加密保存授权并读回。

若提前关闭官网，可在本机页点击「重新打开本次授权」。若官网已自动跳回本机，直接等待核验结果。

同一份凭据库中，每个区域的每个本地账号只能有一个待授权请求。原窗口仍在等待时，继续使用原窗口。若终端意外退出，请在原电脑以同一账号、区域、权限和数据目录重新运行登录命令。程序会在剩余有效期内重新监听原端口。重启不会延长原来的 15 分钟。已过期或已使用的请求无法恢复。

如果官网已跳到本机页面并提示无法连接，重启登录命令后先刷新原来连接失败的页面。仍无法连接时，可以在本机进度页展开「已跳回本机，但页面无法连接」，仅在这里提交浏览器里的完整本机回调地址。地址含一次性授权码，请勿发送给任何人。仅有官网成功提示且没有跳回本机时，无法通过补交完成授权。

第二条命令可独立核验，返回授权地址 `resource`、会员类型、剩余积分、各工具可用模型和默认模型。`generation_tools` 是服务端工具清单与当前账号可见模型的交集。显示在这里的工具仍需本地适配和生成授权。重复绑定时，`duplicate_logins` 会列出同一区域共享积分的其他本地账号。

登录和复查的终端都会显示本机数据目录。若看到过成功页，但复查时找不到账号，请先比较目录、区域和本地账号名。复查遇到等待中的请求，会提示原截止时间。只在本机核对目录，无需分享完整路径。

若希望自己选择浏览器，把 `--browser` 换成 `--listen`。它启动相同的本机入口并打印地址，不弹出窗口。请在运行 Difflo 的电脑上打开该地址。浏览器登录的进度写入标准错误，标准输出保留 JSON。排查时只需记录时间和阶段名，请勿分享回调地址。

| 阶段 | 含义 |
| --- | --- |
| `page_not_opened` | 本机入口未收到访问请求，检查是否在运行 Difflo 的电脑上打开了页面 |
| `not_started` | 已访问本机入口，未收到有效的授权按钮请求 |
| `progress_opened`、`progress_closed` | 本机进度页已连接或断开，无法据此判断官网页面的状态 |
| `redirect_reused` | 重新打开原来的请求，截止时间不变 |
| `unexpected_path` | 本机收到未知路径的访问，未记录网址 |
| `clock_skew` | 本机时间早于请求创建时间，校准时间后可尝试恢复未到期的请求 |
| `login_pending`、`resumed` | 原授权尚在等待，或已在原端口恢复等待 |
| `canceled` | 等待回调时中断终端，在原截止时间前重新运行同一登录命令即可恢复 |
| `manual_callback` | 本机页面收到手动补交且与当前请求匹配的回调 |
| `discovery`、`registration`、`pending_save` | 查询官方配置、注册应用或加密保存待授权请求时失败 |
| `redirect_sent`、`redirect_failed` | 本机向浏览器写入跳转响应成功或失败。若失败，重新打开当前本机入口 |
| `callback_missing` | 等待超时，未收到回调。仅凭此项无法判断官网是否已打开。下次只读登录若停在「可灵已连接」，请点击「打开 Difflo Read Only」 |
| `callback_rejected` | 收到回调，主机、路径、方法、参数或本次请求标识未通过校验 |
| `callback_received` | 回调已通过本次请求的校验，开始核验授权与账号 |
| `pending_load`、`superseded`、`callback_mismatch`、`expired` | 检查是否换了数据目录、重复登录或超过有效期 |
| `denied`、`missing_code`、`exchange` | 官方回调返回错误、缺少唯一授权码或换取凭据失败 |
| `permissions` | 两次命令申请的权限不一致，或官网授予的权限不足 |
| `who_am_i`、`query_membership_and_credits`、`tools_list` | 身份与模型、会员与积分或工具目录查询失败 |
| `account_binding` | 核对同一地区已绑定的账号时失败 |
| `save`、`readback`、`verified` | 保存失败、读回失败或已完成核验 |

省略 `--region` 时使用中国站。海外站使用 `--region global`，默认遵循 `HTTPS_PROXY` 和 `NO_PROXY`。两站都可以用配置项 `providers.kling.bypass_proxy` 覆盖默认代理设置。两个区域的登录互不通用。

### 只读核验已有任务

```sh
difflo auth kling-login --region global --account studio-global --browser
difflo auth kling-login --region global --account studio-global --check
difflo auth kling-login --region global --account studio-global --check-task-stdin
```

最后一条命令等待一行输入。在本机输入该账号已有任务的可灵 `generationId` 并回车。不要粘贴网址、作品引用或 Difflo 本地任务编号。中国站请替换区域和账号名。

命令只调用 `query_tasks`。它返回区域、授权资源、状态，以及每件作品的类型和域名。`trusted` 表示存在符合该区域下载规则的链接。`can_finalize` 仅反映可灵返回的草稿状态。实际成片还需本地原始回执、生成授权和明确确认。

核验不下载作品，不改变可信域名清单。任务编号、作品引用和签名地址不会写入报告。

网关按[可灵官方查询频率](https://github.com/klingai-dev/chatgpt-plugin/blob/8c11b86ba48d6af0fac26ed951fcffb6ff47da24/plugins/Kling%20AI/skills/kling-ai/references/tool-workflows.md)自动查回已提交的任务。图片和音频至少间隔 5 秒，视频至少间隔 15 秒。首次查询从收到回执时计时。重启后沿用原提交时间。

### 分步登录和账号绑定

分步登录时，先运行 `difflo auth kling-login --account studio`，打开返回的 `authorize_url`。在官网按上述步骤授权并打开 Difflo，浏览器会跳转到 `http://127.0.0.1:3427/oauth/callback`。分步模式不启动本机监听器，浏览器可能显示连接失败。保留完整回调网址，在同一数据目录下运行 `difflo auth kling-login --account studio --callback-stdin`，通过标准输入传入该网址。回调含一次性授权码，请勿写入命令行参数或日志。

`difflo auth list` 只列出凭据名称。用 `difflo auth delete --key kling/oauth/cn/studio` 删除这个账号在本地保存的授权。

删除授权会保留加密的身份绑定。原用户可用原名再次登录，其他用户须使用新名称。提交日志、回执和账本通过由主密钥派生的身份摘要核对原用户。更换主密钥会改变摘要。请将原主密钥、凭据库与任务数据库配套保管。

同一区域的同一用户只启用一个本地账号。首次启动按配置顺序选择，重启优先沿用仍启用的原账号。首次绑定新账号后重启服务以重新核对别名。中国站与海外站分别记账。

## 生成授权

默认登录申请 `generation.read` 和 `account.credit.read`。生成还需要 `generation.create`。可灵授权页会显示应用名称 `Difflo Media`。若官网停在「可灵已连接」，请点击「打开 Difflo Media」。以下两条命令只登录并核验授权和余额（海外站将 `--region cn` 换为 `--region global`）。

```sh
difflo auth kling-login --account studio --region cn --allow-generation --browser
difflo auth kling-login --account studio --region cn --allow-generation --check
```

分步登录时，申请和接收回调的命令都要指定 `--allow-generation`。程序会同时核对首次申请的范围和当前凭据的权限。只读登录和令牌刷新都不能扩大用户同意的范围。`can_generate` 只描述账号授权。网关还会对官方 MCP 返回的媒体地址执行 HTTPS、禁重定向与防 SSRF 校验。

## 查账与恢复

同一份本地 SQLite 任务库由一个 `serve` 或 `mcp` 进程执行。另一个服务须等原服务退出。`doctor` 和 `quota --sync=false` 只读取任务之外的配置与余额。`quota --sync=true` 通过变更序号和账号身份核对后写入余额，遇到过期快照会返回 `skipped_stale`。

预占可以退回。取消或租约过期只释放名额和预占，已确认的扣款保留。提交与查账重叠时，账本用余额下降抵扣当时在途任务的费用，同一笔下降只计算一次。若同时存在站外消费，余额归属无法从总数确定。`known_exact=false` 表示仍需查账。明确的零积分和未知费用分开记录。

### 逐笔积分核算状态

通过 REST `GET /v1/media/jobs/{job_id}`、SSE 事件、MCP `get_media_job` 或 `generate_image` 的 `accounting` 字段查看可灵任务的积分消耗。

| 状态 (`accounting.status`) | 含义与判定条件 | `amount` / `source` / `reason` |
| --- | --- | --- |
| `official` | 可灵回执的 `creditsConsumed` 或 `credits_consumed` 明确给出金额 | `amount` 保留官方金额，包括 `0`。`source` 为 `receipt_credits_consumed` |
| `estimated` | 回执未给金额。同一区域、同一身份在两次查余额期间只运行这一笔任务，余额减少 | `amount` 为减少的积分数。`source` 为 `balance_delta_single_task` |
| `pending_review` | 证据不足、冲突或无法判断归属 | 省略 `amount`，由 `reason` 说明原因 |

| 待核对原因 `reason` | 含义 |
| --- | --- |
| `awaiting_completion`、`task_interrupted`、`submit_uncertain` | 任务尚未结束、任务中断或未确认提交 |
| `concurrent_activity`、`identity_unverified` | 同一身份有其他任务重叠，或无法核对身份 |
| `missing_balance_before`、`missing_balance_after`、`balance_query_failed` | 缺少提交前或完成后的余额，或余额查询失败 |
| `balance_not_decreased`、`balance_increased` | 余额未减少或回升，无法确认单笔扣费 |
| `conflicting_evidence`、`evidence_unavailable`、`legacy_missing_evidence` | 扣费证据冲突、存储不可用或旧记录缺少证据 |

估算只供展示，不改变实扣、余额或路由。可灵网页、客户端、其他数据库的消费，以及延迟扣款、充值、退款、赠送或积分到期都可能影响余额差额。

Difflo 从准备阶段查余额前开始观察。同一区域共享身份的多个本地账号合并判断。素材上传期间已有其他任务提交或结束也算重叠。仅在缺少官方金额且具备估算条件时，任务成功后再查询一次余额，最多等待 5 秒。查账失败不会改变生成结果。

SQLite 的 `kling_credit_observations` 表保存前后余额与重叠记录。`engine_jobs.accounting_json` 保存核算结果。任务查询不返回账号余额。旧任务缺少观测时保留待核对状态。重启、重复查询或重新下载作品均不能用更晚的余额覆盖已结束的观测。

取消、失败和未确认提交的任务结束本地观测，提交日志仍保留防重发记录。未确认提交或已受理但费用未知时，释放名额后余额保持 `known_exact=false`，待下次成功同步官方余额后再核实。

### 任务恢复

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

`query_tasks` 要求字符串 `generationId`，`taskTraceId` 为可选字段。样本只保留字段类型、公开域名、状态和媒体类型。未保留上传凭据、签名参数、作品路径或任务编号。海外站已验证公开授权元数据、只读应用注册、授权跳转和本机拒绝回调，尚未完成登录后的账号与任务核验。

## 网关配置和验证范围

`difflo init` 创建默认关闭的 `kling-example` 账号。账号名要和登录命令一致。中国站使用 `region: cn`，海外站使用 `region: global`。端点按区域固定。启用账号后运行 `difflo quota --sync=true`，把官方返回的可用总积分记入 `monthly_sub`。这个名称是 Difflo 的账本分类，不代表积分的实际有效期。

中国站与海外站均支持生成、查账和核验已有任务。MCP 与 OAuth 请求严格固定在区域主域名（中国站 `klingai.com`，海外站 `kling.ai`）。上传预签名地址、参考素材与生成结果可能使用动态扩展的多区域 CDN 域名，网关信任官方 MCP 回包中的媒体地址，并强制校验 HTTPS、合法公网 DNS 主机名、无用户信息、无自定义端口、无片段、非本地素材路径、零重定向及连接期 DNS 防 SSRF（拦截回环、私网、链路本地、CGNAT、组播与保留地址段）。`bypass_proxy` 未显式配置时，中国站官方域名（`klingai.com`、`kechuangai.com` 及 `extra_media_domains`）默认直连。下载失败时保留原任务，不重新生成。

默认优先选择可信的 `urlWithoutWatermark`，缺失时取 `url`。账号设置 `"prefer_watermark_free": false` 会选择普通作品。可灵的「AI 生成」标识由官网账号设置独立控制。官方作品链接有效期为 24 小时，网关下载后返回本地素材地址。

文字任务按媒体类型选择工具。有图片时使用图生图或图生视频，有视频参考时选择全能参考视频，指定动作方向时选择动作控制。`extra.kling_tool` 可显式指定下列七种工具之一。素材仅接受已存入 Difflo 的 `reference_ids`。

- `ModelCatalog.PlanTool` 按账号模型清单校验 `text_to_image`、`image_to_image`、`text_to_video`、`image_to_video`、`omni_ref_video`、`text_to_audio` 和 `motion_control` 的参数名、必填项及素材槽位。参数值的取值范围与实际计费需另行验证。
- `file_upload` 返回一次性上传票据。独立客户端依次发送 `ticket`、`file`，不携带 OAuth 授权头，禁止重定向。回包中的 `data.fileSize` 和 `data.fileType` 必须与原文件一致。支持 PNG、JPEG 和 MP4。图片宽高比须在 1∶2 到 2∶1 之间，长边小于 4096 像素。
- `SubmitJournal` 在 SQLite 中以请求标识的 SHA-256 摘要防止重复提交。同一请求只有一个写入者，收到任务编号后只能由原区域的原账号查回。没有回执时保留记录并阻止重发。只有确认未建单的同步拒绝才能释放正在提交的记录。使用 `:memory:` 时记录仅在当前进程内有效。

当提交结果未知时，事件流和 REST 返回 `submit_uncertain`、`retryable=false`。保留原幂等键，核实原账号的任务和扣费。换键提交会被视作新任务。重启恢复测试覆盖 SQLite 写入后中断、原任务查回和重复请求。

充足余额并不保证单次任务所需积分。只要回包中出现任何任务标识（`generationId`、`generation_id`、`taskId`、`task_id`）或非零 `creditsConsumed`/`credits_consumed`，网关绝不释放提交日志切换账号（存在任务编号则持久化回执，否则锁定 `submit_uncertain`）。超时、连接断开、HTTP `5xx`、服务暂时不可用或未识别错误一律进入 `submit_uncertain`（`retryable=false`）。仅在明确无任务编号且无扣费信号时，以下五类官方前置未建单拒绝才会释放提交日志：`TASK.PointNotEnough`（换号重试）、HTTP `401`（清理账号能力缓存并换号）、HTTP `403` 或账号权益/会员/能力未开通前置拦截（清理账号能力缓存并换号）、HTTP `429` 前置限流（当前账号进入冷却并换号），以及 JSON-RPC `-32602` 或参数结构校验前置失败（释放日志并直接返回 `invalid_parameter`，不跨账号重复提交错误参数）。

## Kling 4.5 Preview 草稿转成片

通过 `POST /v1/media/jobs` 或 MCP `submit_video_job` 提交一条 `kling-video-v4_5_preview` 视频。明确指定 `resolution` 为 `480p` 以申请草稿。省略分辨率时可灵可能默认生成 1080p。用本地任务编号查询并预览作品。

草稿和成片是两次独立计费的生成。查询、下载和恢复草稿都不会生成成片。只有确认愿意支付成片费用后，才调用下列接口之一。

| 接口 | 参数 |
| --- | --- |
| REST `POST /v1/media/jobs/{job_id}/finalize` | 请求体 `{"confirm":true}`，路径使用本地草稿任务编号 |
| MCP `finalize_video_job` | `{"job_id":"本地草稿任务编号","confirm":true}` |

仅接受当前网关中已完成、只有一件作品的文生或图生草稿。Difflo 核对提交日志和原账号身份，再查询可灵的当前作品。只有明确标记为草稿、未过期、允许升级且有最新作品引用时，才按原账号检查积分并申请 1080p 成片。需要可灵会员及相应权限。

成片接口返回新的本地任务编号。重复确认返回同一成片任务，两个接口共用去重记录。请通过成片编号查询其进度和单笔费用。程序仅在准备时使用最新 `workRef` 生成 `source_work`，不接受外部传入的作品引用、提示词或素材。

若原账号当时不可用、准备失败或可灵已明确拒绝建单，解决问题后可再次确认。Difflo 会保留原成片任务编号和尝试记录。已经提交、提交结果不明或已取消时，再次确认只返回原任务。生产回包中 480p 草稿的 `sampleInfo` 返回 `isExpired: false` 与 `expireTip`（不强制包含 `isSample`），配合 `canUpscaleFinal: true` 与有效 `workRef` 判定可精修；已在海外站实测跑通 480p 草稿到 1080p 成片全链路。

## 文生音频

先执行 `difflo auth kling-login --account studio --check`。需要 `can_generate=true`、`generation_tools` 包含 `text_to_audio`，且 `available_models.text_to_audio.models` 包含所选模型。可灵按账号开放音频。Difflo 每次准备任务时重新查询工具和模型。没有权限时不会上传文件或发送生成请求。路由报价只检查本地配置与余额。

以下 REST 请求会提交一次付费生成。使用 `POST /v1/media/jobs`，通过 `GET /v1/media/jobs/{job_id}` 查看作品和积分。请为每次新创作指定独立的 `idempotency_key`，重试沿用原值。

```json
{
  "kind": "audio",
  "model": "kling-audio-v1_0",
  "prompt": "轻雨落在屋檐上，远处偶尔传来鸟叫。",
  "extra": { "mode": "fast" },
  "idempotency_key": "rain-001"
}
```

MCP 使用 `submit_audio_job`，参数为 `model`、`prompt` 和可选的 `mode`、`route_mode`、`idempotency_key`，通过 `get_media_job` 查询。

每次生成一条混音。模式可选 `fast`（默认）或 `pro`，须符合账号实时参数。从 `contentType=audio` 的作品读取 `audio_mp3` 或 `audio_wav`。下载内容必须通过 MP3 或 WAV 文件签名校验，最大 100 MiB。只接受官方 MCP 回包中通过严格 HTTPS、公网 DNS 主机名、禁重定向及连接期防 SSRF 校验的地址。无权访问的账号可用 `TestLiveKlingAudioPrepare` 验证提交前拦截。未接入分轨压缩包下载。

## 扩展创作工具（主体库、动作库、音色与音频编辑）

网关在不污染通用 `domain.JobSpec` 的前提下，通过专属 REST 子路由与 MCP 工具暴露可灵扩展创作能力，并以各账号实时或 60 秒缓存的 `tools/list`（含 `inputSchema`）作为唯一工具可用性依据（缓存未命中该工具时刷新一次，仍未开放则返回 `403 tool_unavailable`）。

- **账号选择规则**：传入 `account_id` 时使用该已启用账号；省略 `account_id` 时，若当前仅启用 1 个可灵账号则自动选中，0 个返回 `503 service_unavailable`，多于 1 个返回 `400 invalid_request` 并要求显式指定 `account_id`。调用统一记入 SQLite 请求日志（`provider: "kling"`，`source: "api"` 或 `"mcp"`）。
- **工具目录查询**：REST `GET /v1/providers/kling/tools`（可选 `?account_id=...`）返回当前账号脱敏后的 `name`、`description` 与 `inputSchema`。
- **只读工具（需 `generation.read`，支持 404 会话过期单次重握手）**：
  - 主体库查询：REST `GET /v1/providers/kling/elements`、`GET /v1/providers/kling/elements/{element_id}`；MCP `element_list`、`element_get`。
  - 动作库查询：REST `GET /v1/providers/kling/motions`；MCP `motion_library_list`。
  - 音色库查询（按账号开放）：REST `GET /v1/providers/kling/voices`；MCP `voice_list`。
- **写入与计费工具（需 `generation.create`，绝不加入 `IdempotentTools`，网络超时或 404 均不自动重放）**：
  - 主体库增删改：REST `POST /v1/providers/kling/elements`、`PATCH|PUT /v1/providers/kling/elements/{element_id}`、`DELETE /v1/providers/kling/elements/{element_id}`；MCP `element_create`、`element_update`、`element_delete`。支持暂存 `reference_ids` / `voice_reference_id` 经 `file_upload` 安全上传，或经 `validReferenceURL` 校验的 HTTPS 地址。
  - 音色创建（按账号开放）：REST `POST /v1/providers/kling/voices`；MCP `voice_create`。支持暂存音频 `reference_id` 上传、受信任 HTTPS 地址或按上游实时 `inputSchema` 传入的参数。
  - 音频编辑（按账号开放）：REST `POST /v1/providers/kling/audio-edit`；MCP `audio_edit`。通过 `SubmitJournal` 防重复扣费并套用提交前错误分级；若上游返回 `generationId` / `taskId`，持久化回执并返回标准化任务标识以便后续通过 `query_tasks` 跟踪，超时或 `5xx` 锁定 `submit_uncertain` 阻止盲目重提。
- **请求追踪标识**：未显式传入 `taskTraceId` 时自动补充符合 RFC 4122 的 UUIDv7。

## 双区实测

中国站与海外站均已通过官方 `/mcp/plugin` 网页 OAuth 热生效授权并完成实机生成、下载与核算验证。中国站文生图回执未返回 `creditsConsumed` 时，余额差额核算自动记录单笔消耗；海外站各项生成均返回官方 `creditsConsumed` 回执，与余额实扣一致。价格与可用模型以当前账号实时查询为准。

| 区域 | 工具 | 模型 | 请求规格 | 成品主机 | 下载结果 | 消耗积分（来源） |
| --- | --- | --- | --- | --- | --- | --- |
| 中国站 (`cn`) | 文生图 (`text_to_image`) | `kling-image-v3_0_omni` | `1:1`，`1k` | `p4-fdl.klingai.com` | PNG，1.49 MB | `1`（余额差额估算） |
| 中国站 (`cn`) | 图生图 (`image_to_image`) | `kling-image-v3_0_omni` | `1k` | `p2/p4-fdl.klingai.com` | PNG，880 × 1168 | `1`（官方回执） |
| 中国站 (`cn`) | 图生视频 (`image_to_video`) | `kling-video-v3_0_turbo` | `720p`，3 秒 | `v2/v4-fdl.kechuangai.com` | MP4，832 × 1104 | `24`（官方回执） |
| 海外站 (`global`) | 图生图 (`image_to_image` + `file_upload`) | `kling-image-v3_0_omni` | `1:1`，`1k` | `s15-kling.klingai.com` | PNG，1.18 MB | `1`（官方回执） |
| 海外站 (`global`) | 文生视频 (`text_to_video`) | `kling-video-v4_5_preview` | `16:9`，5 秒（默认 `1080p`） | `v15-kling.klingai.com` | MP4，4.57 MB | `50`（官方回执） |
| 海外站 (`global`) | 草稿视频 (`text_to_video`) | `kling-video-v4_5_preview` | `16:9`，5 秒，`480p` | `v15-kling.klingai.com` | MP4，2.17 MB | `20`（官方回执） |
| 海外站 (`global`) | 草稿转成片 (`draft_to_final_video`) | `kling-video-v4_5_preview` | `source_work` 升 `1080p` | `v15-kling.klingai.com` | MP4，7.50 MB | `40`（官方回执） |

海外站 OAuth 授权完成页若停在「Kling connected」，点击页面中的 **「Open」** 按钮即可跳回本机回调地址。双区扩展只读工具（`element_list`、`motion_library_list`）与未开通音频权限时的 `403 tool_unavailable` 前置门控均已实机验证通过。海外站脱敏工具目录、模型清单与 480p 草稿回执样本见 `docs/fixtures/kling/global/`。

## 验证

默认测试只在本地运行。第一条命令检查双区公开授权信息。第二条向中国站和海外站分别注册只读应用，核对插件地址、权限范围、本机跳转和拒绝授权后的清理。中国站还检查回调连接提前关闭、重复登录、中断恢复和本机补交。测试使用独立凭据库，不打开浏览器，也不核验当前账号。

```sh
go test -count=1 -tags klinglive -run '^TestLivePublicDiscovery$' ./internal/adapter/kling
go test -count=1 -tags klinglive -run '^TestLiveKling(BrowserHandshake|BrowserDisconnect|SecondLoginKeepsOriginal|ManualReturn|CancelKeepsPending)$' ./cmd/difflo
```

核验已登录的账号前，将 `DIFFLO_KLING_DATA_DIR` 设为已有凭据目录的绝对路径，将 `DIFFLO_KLING_ACCOUNT` 设为本地账号名。默认核验中国站，海外站需设置 `DIFFLO_KLING_REGION=global`。以下命令只查询身份、工具、模型和积分，必要时刷新本地授权。

```sh
go test -count=1 -tags klinglive -run '^TestLiveKlingReadOnly$' ./internal/adapter/kling
go test -count=1 -tags klinglive -run '^TestLiveKling(AudioPrepare|DraftContract)$' ./internal/adapter/kling
```

设置 `DIFFLO_KLING_REQUEST_KEY` 为已完成任务的幂等键后，可以只查原任务并下载验证。若提交日志使用自定义路径，另设 `DIFFLO_KLING_JOURNAL` 为数据库绝对路径。

```sh
go test -count=1 -tags klinglive -run '^TestLiveKlingReconcile$' ./internal/e2e
```

## 全球站生成、动态账号与短时缓存

- **官方 MCP 回包媒体校验与防 SSRF**：MCP 与 OAuth 固定区域主源（`klingai.com`、`kling.ai`）。上传、参考与成品媒体地址支持官方 MCP 动态返回的公网 CDN 域名，强制 HTTPS、合法公网 DNS 主机名、拒绝 IP 字面量与内网后缀（`localhost`、`*.localhost`、`*.local`、`*.internal`）、拒绝用户信息/自定义端口/fragment/空或根路径/`/v1/media/assets/...`、禁止重定向且不携带 OAuth 授权头，并在连接期通过 `mcpclient.NewSafeMediaHTTPClient` 拦截回环、私网、链路本地、CGNAT（`100.64.0.0/10`）、组播及保留 IP。`providers.kling.extra_media_domains` 保持向后兼容，与中国站官方域名一同在 `bypass_proxy` 未配置时保持直连。
- **提交前未扣费错误分级**：仅在无任务标识且无非零扣费时，`TASK.PointNotEnough`、HTTP `401`、HTTP `403`/权益前置拒绝、HTTP `429`（触发冷却换号）和 JSON-RPC `-32602`/参数校验失败（快速失败不跨号重试）释放 `SubmitJournal`；超时、断连、HTTP `5xx`、未知错误或含任务编号/扣费信号的响应始终锁定原账号。
- **海外站生成**：`global` 与 `cn` 均支持 `Prepare` / `Submit` / `Poll` / `Reconcile`；中国站默认直连，海外站默认跟随代理（尊重 `bypass_proxy`）。
- **加密动态账号目录与热加载**：动态账号以 AES-256-GCM 加密写入 `data_dir/kling_accounts.enc`（`data_dir` 为空时退回内存），启动时与 `config.json` 合并而不改写 `config.json`。`Runtime.KlingConsole`（`KlingConsoleService`）支持免重启增删改、启停及绑定/配额刷新，保护存在在途 `ActiveSlots` 或未决提交的账号。
- **短时能力缓存**：`who_am_i`（用户 ID 与模型目录）和 `tools/list` 按 `(account, binding, region, resource)`（`who_am_i` 另含排序后的工具筛选）在内存中缓存（默认 60 秒，可注入时钟），并在显式刷新/失效、OAuth 绑定/资源变更、令牌刷新、身份不一致或上游工具/模型拒绝时失效。
- **多提供商本地控制台（`/console`）**：`/console/api/kling/accounts*` 与 `/console/api/kling/accounts/{account_id}/oauth/*` 支持免重启账号增删改、启停、刷新和网页端 OAuth 授权（回环监听 + 手动回调补交 fallback，脱敏一次授权码与 PKCE 验证器）；`/console/api/kling/test-*` 支持固定账号生图、生视频、4.5 Preview 草稿确认成片和文生音频；`/console/api/request-logs` 提供 Flow 与 Kling 统一的 SQLite 请求日志（上限 1000 条，保留 `/console/api/flow/request-logs` 兼容视图）。
