<div align="center">

[English](README.md) | [简体中文](README.zh-CN.md) | [日本語](README.ja.md) | [繁體中文](README.zh-TW.md) | [한국어](README.ko.md) | [Español](README.es.md)

</div>

> [!NOTE]
> This translation is maintained by the community. If you find errors, PRs are welcome!
> Synced with [`README.md`](README.md) (`v0.1.0`).

<!--
  Social Preview / Theme-Aware Banner Slot:
  Once light/dark SVG banners are added under .github/assets/, uncomment below:
  <div align="center">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset=".github/assets/banner-dark.svg">
      <source media="(prefers-color-scheme: light)" srcset=".github/assets/banner-light.svg">
      <img alt="Difflo — AI Image & Video Smart Routing Gateway" src=".github/assets/banner-light.svg" width="100%">
    </picture>
  </div>
-->

<div align="center">

# Difflo

**One flow for every image and video model.**

[![Release v0.1.0](https://img.shields.io/github/v/release/HuangYuChuh/difflo?color=blue)](https://github.com/HuangYuChuh/difflo/releases/tag/v0.1.0)
[![Go 1.26+](https://img.shields.io/badge/Go-00ADD8.svg?logo=go&logoColor=white)](go.mod)
[![MCP Server](https://img.shields.io/badge/MCP-Model_Context_Protocol-purple.svg?logo=plug&label=MCP)](internal/mcp/)
[![Pure-Go SQLite](https://img.shields.io/badge/SQLite-003B57?style=flat&logo=sqlite&logoColor=white)](internal/ledger/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

</div>

**Difflo** 是一款开源、自托管的 AI 图像与视频生成网关，面向 AI Agent、创意工作室与内部内容平台，将多账号官方创作订阅与按量付费 API 池化收敛到统一的异步 REST、OpenAI 兼容接口及 Model Context Protocol (MCP) 服务之后。项目基于 Go 构建为零 CGO 依赖的单二进制可执行文件，通过两阶段异步任务状态机从根源杜绝超时重试导致的重复扣费，并借助确定性的额度感知智能路由最大化订阅积分利用率。

## 快速开始

### 方式一：下载预编译单二进制（`v0.1.0`，零依赖开箱即用）

前往 [GitHub Releases (`v0.1.0`)](https://github.com/HuangYuChuh/difflo/releases/tag/v0.1.0) 下载对应平台包（`darwin/arm64`、`darwin/amd64`、`windows/amd64`、`linux/amd64`、`linux/arm64`），使用 `SHA256SUMS.txt` 校验后初始化并启动：

```bash
./difflo init
./difflo doctor
./difflo serve
```

`difflo init` 会在 `~/.difflo/` 自动生成 `difflo.json` 与 `0600` 权限的 AES-256 `master.key`，后续命令会自动发现该配置目录。

### 方式二：从源码编译

需 **Go 1.26.3+**（零 CGO 与外部运行时依赖）：

```bash
git clone https://github.com/HuangYuChuh/difflo.git
cd difflo
go build -o difflo ./cmd/difflo
./difflo version
```

启动统一 HTTP 网关（同时暴露 `REST` + `SSE` + `OpenAI` + `Streamable HTTP MCP`），并启用基于 SQLite WAL 的持久化存储（同时承载影子账本与防崩溃任务状态）：

```bash
./difflo serve --addr 127.0.0.1:3426 --db ./difflo.db
```

在另一个终端验证网关健康检查接口：

```bash
curl -s 127.0.0.1:3426/healthz
```

也可以直接以本地 `stdio` 模式启动 MCP Server，供 Claude Desktop、Cursor、Windsurf 或自定义编码/设计 Agent 调用：

```bash
./difflo mcp --db ./difflo.db
```

## 核心特性

- **纯官方渠道号池化（零网页爬虫与逆向）**：仅通过官方 Remote HTTP MCP 服务（`OAuth 2.1` RFC 9728 自动发现 + DCR + PKCE）、运行在单账号独立配置沙箱中的官方 CLI 工具，以及官方按量付费兜底 API 接入上游。`v0.1.0` 已内置 **Dreamina（即梦官方 CLI）**、**LibTV（官方 Remote HTTP MCP：`mcp.liblib.tv/mcp`）** 与 **按量付费 OpenAI 兼容 API** 三个官方适配器（国内官方端点默认直连 `bypass_proxy`）；**Kling（可灵）** 与 **Vidu** 位于后续规划。
- **两阶段防双扣异步状态机与 SQLite 崩溃恢复**：严格隔离可跨号重试的预检与素材暂存阶段（`preparing`，零上游扣费风险）与上游任务确认阶段（`committed`，强绑定 `(provider, account_id)`）。任务快照、`SubmitAttempted` 标记与上游回执 `UpstreamReceipt` 同步落盘到 SQLite（`engine_jobs` 表）；网关重启后 `Engine.Recover` 自动对未终态任务发起原号对账恢复，绝不丢单或重复扣费。
- **额度感知的确定性智能路由**：纯函数、零 I/O 的路由规划器（`internal/router`）在四类衰减周期积分桶（`daily_free`、`monthly_sub`、`relax_free`、`payg_cash`）上内置四种调度策略：
  - `smart_burn` *（默认）*：优先消耗 24 小时过期的 `daily_free` 每日免费额度，其次按烧卡紧迫度（`remaining / hours_until_reset`）消耗 `monthly_sub` 月度订阅积分，随后使用零积分闲时队列 `relax_free`，最后兜底至按量付费 `payg_cash`。
  - `smart_value`：面向批量后台任务，优先调度零成本闲时队列 `relax_free` 与 `daily_free`，最大限度节省月度订阅与现金余额。
  - `smart_fast`：基于 `(success_rate^2 * (60 / ewma_latency_sec)) / (1 + 0.25 * queue_depth)` 综合成功率、EWMA 延迟与队列深度，优先路由最快可用渠道。
  - `order`：严格按运维配置的账号 `priority` 优先级顺序路由并自动故障转移。
- **媒体暂存、干跑预估与本地持久化**：基于内容寻址的 `internal/staging` 存储支持参考素材上传与魔数校验（`POST /v1/media/assets`）、生成结果媒体本地持久化与下载（`GET /v1/media/assets/{asset_id}`，内置后台 GC 清理），以及无扣费能力/成本预估（`POST /v1/media/quote`）。
- **REST + SSE + OpenAI + 双模 MCP 统一协议面**：一套服务同时提供异步媒体任务编排（`POST /v1/media/jobs` + 实时 SSE `/events`）、开箱即用的 OpenAI 同步生图兼容端点（`POST /v1/images/generations`）、非环回监听强制 Bearer 鉴权，以及支持 `stdio` 与 Streamable HTTP（`POST /mcp`）的抗超时 MCP Server。
- **影子积分账本与并发熔断保护**：内置 `MemoryLedger` 与纯 Go 实现的 `SQLiteLedger`（WAL 模式），统一管理单账号并发槽位锁、EWMA 延迟健康度、实时余额同步、额度耗尽冷却熔断以及半开单槽位探测恢复。
- **AES-256-GCM 加密凭据库与统一脱敏**：静态凭据采用 `AES-256-GCM` 认证加密存储（支持内存 `MemoryVault` 与 `0600` 权限原子落盘的 `FileVault`，12 字节随机 Nonce + 绑定条目键名的 AAD），结合 `SecretString` 内存清零与全仓统一的 `vault.Redact` 脱敏，确保日志、错误与接口响应零明文泄露。

## 架构与工作原理

```mermaid
flowchart LR
    subgraph Callers["Callers & AI Agents"]
        A1["Backend Apps & Scripts (REST / SSE)"]
        A2["OpenAI SDK Clients (/v1/images/generations)"]
        A3["MCP Agents (Stdio / Streamable HTTP)"]
    end

    subgraph Difflo["Difflo Single Binary (Go)"]
        GW["Unified Gateway & Dual-Mode MCP"]
        RT["Deterministic Router (smart_burn / value / fast / order)"]
        ENG["Two-Phase Job Engine (preparing -> committed -> reconciling)"]
        LDG["Shadow Credit Ledger (Memory / Pure-Go SQLite WAL)"]
        VLT["Encrypted Vault (AES-256-GCM + Secret Redaction)"]
    end

    subgraph Channels["Official Upstream Channels"]
        C1["Official Remote MCP (OAuth 2.1: LibTV, Kling)"]
        C2["Official CLI Sandboxes (Dreamina, Kling, Vidu)"]
        C3["Pay-as-you-go Fallback APIs"]
    end

    A1 --> GW
    A2 --> GW
    A3 --> GW
    GW --> ENG
    ENG --> RT
    RT <--> LDG
    ENG <--> LDG
    ENG --> Channels
    VLT --> Channels
```

### 两阶段任务生命周期

| 阶段 (`Phase`) | 计费影响 | 故障转移与超时恢复行为 |
| :--- | :--- | :--- |
| `queued` | 无 | 任务已受理，等待分配候选账号与并发槽位。 |
| `preparing` | **零扣费** | 参数校验与参考素材上传预检；若失败则立即释放槽位并自动切换至下一个候选账号重试。 |
| `committed` | **账号锁定** | 已获取上游回执/任务 ID，任务强绑定至 `(provider, account_id)`，禁止跨账号重复提交。 |
| `running` | 账号锁定 | 在原账号上执行亲和轮询，实时推送 `0–100` 进度更新。 |
| `reconciling` | 账号锁定 | 提交后若发生网络或 CLI 超时，自动在同一账号上查询上游任务列表完成对账，防止双扣。 |
| `succeeded` / `failed` / `canceled` | 已结算 | 终态；释放账号并发槽位并在影子账本中完成积分扣减或回滚结算。 |

## 安装与部署使用

### 源码测试与构建

```bash
# 运行完整单元测试与进程内端到端集成测试
go test -v ./...

# 编译独立单二进制文件
go build -o difflo ./cmd/difflo
```

### CLI 命令参考

所有子命令与参数均基于 [`cmd/difflo/main.go`](cmd/difflo/main.go) 核实：

| 子命令 | 参数选项 | 说明 |
| :--- | :--- | :--- |
| `difflo init` | `--data-dir <dir>`<br>`--force` | 在 `~/.difflo`（或 `--data-dir`）初始化 `difflo.json` 与 `0600` 权限的 AES-256 `master.key`。 |
| `difflo serve` | `--addr 127.0.0.1:3426`<br>`--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--reclaim-interval 30s`<br>`--quota-sync-interval 5m` | 启动统一 HTTP 网关（REST、SSE、OpenAI、`POST /mcp`），开启后台租约回收、实时额度同步与重启任务恢复。非环回地址监听必须配置 `api_token` 或 `DIFFLO_API_TOKEN`。 |
| `difflo mcp` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | 通过标准输入输出（`stdio`）运行 JSON-RPC 2.0 MCP Server。 |
| `difflo auth` | `set-key` / `list` / `delete` / `libtv-login` | 管理加密凭据库中的 API Key（支持 `--value-env` / `--stdin`）及 LibTV OAuth 2.1 PKCE 登录。 |
| `difflo doctor` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | 检查运行时就绪状态、已加载适配器、主密钥来源与账号池数量。 |
| `difflo quota` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--sync=true` | 从支持实时余额的渠道同步额度并输出脱敏后的账号积分快照。 |
| `difflo version` | *（无）* | 输出当前 Difflo 构建版本号（如 `difflo 0.1.0`）。 |

### MCP 客户端配置（`stdio` 模式）

在 MCP 客户端配置文件（如 `claude_desktop_config.json` 或 `.cursor/mcp.json`）中添加 Difflo：

```json
{
  "mcpServers": {
    "difflo": {
      "command": "/ABSOLUTE/PATH/TO/difflo",
      "args": ["mcp", "--db", "/ABSOLUTE/PATH/TO/difflo.db"]
    }
  }
}
```

若已运行 `difflo serve`，也可直接将支持 Streamable HTTP 的 MCP 客户端连接至 `127.0.0.1:3426/mcp`。

## API 与 MCP 接口概览

### HTTP 端点

实现位于 [`internal/gateway/server.go`](internal/gateway/server.go) 与 [`internal/gateway/openai.go`](internal/gateway/openai.go)：

| 方法与路径 | 说明 |
| :--- | :--- |
| `GET /healthz` | 服务存活与版本健康检查（返回 `200 OK`，免 Bearer 鉴权）。 |
| `POST /v1/media/assets` | 上传或登记参考图片/视频，执行魔数与体积校验并返回 `asset_id`。 |
| `GET /v1/media/assets/{asset_id}` | 读取已暂存的参考素材或本地持久化的生成结果媒体。 |
| `POST /v1/media/quote` | 无扣费干跑路由评估，返回可用候选账号与预估成本排序。 |
| `POST /v1/media/jobs` | 提交异步 `image` 或 `video` 生成任务（返回 `202 Accepted`），支持 `route_mode`、`allow_relax`、`reference_ids` 与 `Idempotency-Key`。 |
| `GET /v1/media/jobs/{job_id}` | 查询标准化任务阶段、`0–100` 进度、渠道/账号归属与生成产物 `media_urls`（支持重启后持久化查询）。 |
| `GET /v1/media/jobs/{job_id}/events` | 订阅实时 `job.update` Server-Sent Events（`text/event-stream`）进度流，内置 `: keepalive` 心跳保活。 |
| `POST /v1/media/jobs/{job_id}/cancel` | 取消运行中的任务并释放对应账号并发槽位。 |
| `POST /v1/images/generations` | OpenAI 兼容同步图像生成端点（自动将 `size` 解析映射为标准化 `aspect_ratio` 与 `resolution`）。 |
| `POST /mcp` | Streamable HTTP MCP 端点，支持 JSON-RPC 2.0 调用与 SSE `notifications/progress` 实时进度通知。 |

> 当配置了 `api_token`（或环境变量 `DIFFLO_API_TOKEN`），或 `--addr` 监听非环回地址时，除 `GET /healthz` 外的所有端点均强制要求 `Authorization: Bearer <token>`。

#### 示例：提交异步视频生成任务

```bash
curl -X POST 127.0.0.1:3426/v1/media/jobs \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: shot-001-v1" \
  -d '{
    "kind": "video",
    "model": "kling-v2",
    "prompt": "Aerial tracking shot over neon-lit wet streets at dusk, 35mm cinema lens",
    "aspect_ratio": "16:9",
    "resolution": "1080p",
    "duration_sec": 5,
    "route_mode": "smart_burn",
    "allow_relax": true
  }'
```

#### 示例：OpenAI 兼容同步生图请求

```bash
curl -X POST 127.0.0.1:3426/v1/images/generations \
  -H "Content-Type: application/json" \
  -d '{
    "model": "auto",
    "prompt": "Minimalist isometric glass server rack glowing with cyan light",
    "size": "1024x1024",
    "route_mode": "smart_fast"
  }'
```

### MCP Tools（抗超时拆分设计）

实现位于 [`internal/mcp/tools.go`](internal/mcp/tools.go)：

| MCP 工具名 | 执行模型 | 必填参数 | 用途说明 |
| :--- | :--- | :--- | :--- |
| `generate_image` | 同步等待 + `notifications/progress` | `prompt` | 同步生成图像，并在等待期间持续推送 `0–100` MCP 进度通知以保持客户端连接活跃。 |
| `submit_video_job` | 异步立即返回 | `prompt`, `model` | 提交耗时 1–5 分钟的视频生成任务并立即返回 `job_id`，避免触发 MCP 客户端常见的 60 秒工具调用超时。 |
| `get_media_job` | 即时状态查询 | `job_id` | 轮询指定任务的标准化阶段、进度百分比、`media_urls` 及结构化错误信息。 |

## 文档索引

- [架构设计规范 (`docs/architecture.md`)](docs/architecture.md) — 系统拓扑、统一协议契约、两阶段状态机、影子积分账本与官方渠道适配器矩阵。
- [仓库工程守则 (`AGENTS.md`)](AGENTS.md) — 不可妥协的架构约束（禁绝网页逆向、防重复扣费、凭据脱敏与纯函数确定性路由）。
- [官方渠道契约样本 (`docs/fixtures/`)](docs/fixtures/) — 实测采集的上游协议契约说明，涵盖 [LibTV 官方 Remote MCP](docs/fixtures/libtv/README.md) 与 [Dreamina（即梦）官方 CLI](docs/fixtures/dreamina/README.md)。
- [LLM 上下文索引 (`llms.txt`)](llms.txt) — 面向 AI 编程助手与生成式搜索引擎的结构化项目索引。

## 参与贡献与开源许可

### 参与贡献

欢迎提交 Issue 与 Pull Request！在提交代码变更前，请先阅读 [`AGENTS.md`](AGENTS.md) 并确保满足以下准则：

1. **严守纯官方渠道**：禁止引入浏览器自动化、Cookie 抓取或私有网页接口逆向逻辑。
2. **严防重复扣费**：在所有适配器与执行引擎路径中严格保持 `preparing` 与 `committed`/`reconciling` 的两阶段边界。
3. **凭据安全与脱敏**：严禁在日志、测试用例或错误响应中暴露明文 OAuth 令牌、API Key 或敏感凭据。
4. **测试验证**：提交前运行 `go test -v ./...` 确保全量测试通过，并保持 `internal/router` 无任何网络或磁盘 I/O。

### 许可证（License）

本项目基于 [MIT License](LICENSE) 开源。
