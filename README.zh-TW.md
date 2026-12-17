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

**Difflo** 是一款開源、可自架（Self-hosted）的 AI 圖像與影片生成閘道器，專為 AI Agent、創意設計工作室與企業內部媒體平台打造，能將多組官方創作訂閱帳號與隨用隨付（Pay-as-you-go）API 匯聚於單一的非同步 REST、相容 OpenAI 介面及 Model Context Protocol (MCP) 服務之後。Difflo 以 Go 語言編譯為零 CGO 相依性的單一執行檔，透過雙階段非同步工作狀態機杜絕逾時重試造成的重複扣點，並藉由具備點數感知能力的確定性智慧路由，將訂閱額度效益發揮到最大。

## 快速開始

### 方式一：下載預編譯單一執行檔（`v0.1.0`，零相依開箱即用）

前往 [GitHub Releases (`v0.1.0`)](https://github.com/HuangYuChuh/difflo/releases/tag/v0.1.0) 下載對應平台壓縮包（`darwin/arm64`、`darwin/amd64`、`windows/amd64`、`linux/amd64`、`linux/arm64`），以 `SHA256SUMS.txt` 驗證後初始化並啟動：

```bash
./difflo init
./difflo doctor
./difflo serve
```

`difflo init` 會在 `~/.difflo/` 自動建立 `difflo.json` 與 `0600` 權限的 AES-256 `master.key`，後續執行將自動探索該設定目錄。

### 方式二：從原始碼編譯

需 **Go 1.26.3+**（零 CGO 與外部執行期相依套件）：

```bash
git clone https://github.com/HuangYuChuh/difflo.git
cd difflo
go build -o difflo ./cmd/difflo
./difflo version
```

啟動整合式 HTTP 閘道器（同時提供 `REST` + `SSE` + `OpenAI` + `Streamable HTTP MCP`），並掛載 SQLite WAL 持久化儲存（同時承載影子點數帳本與防崩潰任務狀態）：

```bash
./difflo serve --addr 127.0.0.1:3426 --db ./difflo.db
```

在另一個終端機視窗驗證健康檢查端點：

```bash
curl -s 127.0.0.1:3426/healthz
```

或直接以本機 `stdio` 模式啟動 MCP Server，供 Claude Desktop、Cursor、Windsurf 或自訂程式開發／設計 Agent 串接：

```bash
./difflo mcp --db ./difflo.db
```

## 核心特色

- **純官方管道帳號池化（零網頁爬蟲與逆向工程）**：僅透過官方 Remote HTTP MCP 伺服器（`OAuth 2.1` RFC 9728 自動探索 + DCR + PKCE）、在單一帳號獨立設定沙盒中執行的官方 CLI 工具，以及官方隨用隨付備援 API 串接上游服務。`v0.1.0` 已內建 **Dreamina（即夢官方 CLI）**、**LibTV（官方 Remote HTTP MCP：`mcp.liblib.tv/mcp`）** 與 **隨用隨付 OpenAI 相容 API**（國內官方端點預設直連 `bypass_proxy`）；**Kling（可靈）** 與 **Vidu** 列於後續路線圖。
- **防重複扣點雙階段狀態機與 SQLite 崩潰恢復**：嚴格區分可跨帳號重試的前置檢查與參考素材暫存階段（`preparing`，對上游零扣費影響），以及上游任務確認階段（`committed`，強制綁定 `(provider, account_id)`）。任務快照、`SubmitAttempted` 標記與上游回執 `UpstreamReceipt` 同步寫入 SQLite（`engine_jobs` 資料表）；重啟時 `Engine.Recover` 會自動於原帳號進行對帳恢復，不遺失結果、不重複扣點。
- **點數感知的確定性智慧路由**：純函式、零 I/O 的路由規劃器（`internal/router`）針對四種不同到期週期的點數桶（`daily_free`、`monthly_sub`、`relax_free`、`payg_cash`）內建四種調度策略：
  - `smart_burn` *（預設）*：優先消耗 24 小時內到期的 `daily_free` 每日免費額度，接著依到期緊迫度（`remaining / hours_until_reset`）消耗 `monthly_sub` 月租訂閱點數，再使用零扣點的離峰佇列 `relax_free`，最後才動用隨用隨付 `payg_cash`。
  - `smart_value`：適合批次背景任務，優先排入零成本離峰佇列 `relax_free` 與 `daily_free`，保留寶貴的月租點數與現金餘額。
  - `smart_fast`：依據 `(success_rate^2 * (60 / ewma_latency_sec)) / (1 + 0.25 * queue_depth)` 綜合評估成功率、EWMA 延遲與佇列深度，自動挑選回應最快的可用帳號。
  - `order`：嚴格依照管理者設定的帳號 `priority` 優先順序路由，並在異常時自動容錯移轉（Failover）。
- **媒體暫存、乾跑估價與本機持久化**：內容定址的 `internal/staging` 儲存支援參考素材上傳與魔數驗證（`POST /v1/media/assets`）、生成結果媒體本機持久化與讀取（`GET /v1/media/assets/{asset_id}`，含背景 GC 清理），以及無扣費能力／成本預估（`POST /v1/media/quote`）。
- **REST、SSE、相容 OpenAI 與雙模 MCP 統一介面**：單一服務同時涵蓋非同步媒體工作編排（`POST /v1/media/jobs` + 即時 SSE `/events`）、可直接套用現有 SDK 的 OpenAI 同步生圖相容端點（`POST /v1/images/generations`）、非本機監聽強制 Bearer 驗證，以及支援 `stdio` 與 Streamable HTTP（`POST /mcp`）的抗逾時 MCP Server。
- **影子點數帳本與並行熔斷保護**：內建記憶體 `MemoryLedger` 與純 Go 實作的 `SQLiteLedger`（WAL 模式），統一控管單一帳號並行插槽鎖定、EWMA 延遲健康指標、即時餘額同步、額度耗盡冷卻熔斷，以及半開（Half-open）單插槽探測恢復。
- **AES-256-GCM 加密憑證保險箱與統一遮罩**：靜態憑證皆以 `AES-256-GCM` 驗證加密存放（提供 `MemoryVault` 與 `0600` 權限原子寫入的 `FileVault`，搭配 12 位元組隨機 Nonce 與綁定鍵名的 AAD），結合 `SecretString` 記憶體清零與全倉統一的 `vault.Redact` 遮罩，確保金鑰與 Token 零外洩。

## 系統架構與運作原理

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

### 雙階段工作生命週期

| 階段 (`Phase`) | 計費影響 | 容錯移轉與逾時處理行為 |
| :--- | :--- | :--- |
| `queued` | 無 | 工作已受理，等待取得候選帳號與並行插槽。 |
| `preparing` | **零扣點** | 參數驗證與參考素材暫存預檢；若失敗會立即釋放插槽，並自動切換至下一組候選帳號重試。 |
| `committed` | **鎖定帳號** | 已取得上游回執／任務 ID，工作強制鎖定於 `(provider, account_id)`，絕不跨帳號重複送出。 |
| `running` | 鎖定帳號 | 於同一帳號執行親和輪詢（Affinity Polling），即時推送 `0–100` 進度。 |
| `reconciling` | 鎖定帳號 | 送出確認後若發生網路或 CLI 逾時，會向同一帳號查詢上游任務清單進行對帳，徹底避免重複扣款。 |
| `succeeded` / `failed` / `canceled` | 完成結算 | 終端狀態；釋放並行插槽，並於影子帳本完成點數扣減或退回結算。 |

## 安裝與使用指南

### 從原始碼測試與建置

```bash
# 執行完整單元測試與行程內端對端整合測試
go test -v ./...

# 編譯獨立單一執行檔
go build -o difflo ./cmd/difflo
```

### CLI 指令參考

所有子指令與旗標皆對應 [`cmd/difflo/main.go`](cmd/difflo/main.go) 實作：

| 指令 | 旗標選項 | 說明 |
| :--- | :--- | :--- |
| `difflo init` | `--data-dir <dir>`<br>`--force` | 於 `~/.difflo`（或 `--data-dir`）初始化 `difflo.json` 與 `0600` 權限的 AES-256 `master.key`。 |
| `difflo serve` | `--addr 127.0.0.1:3426`<br>`--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--reclaim-interval 30s`<br>`--quota-sync-interval 5m` | 啟動整合 HTTP 伺服器（REST、SSE、OpenAI、`POST /mcp`），含背景租約回收、即時餘額同步與重啟恢復。非本機監聽須設定 `api_token` 或 `DIFFLO_API_TOKEN`。 |
| `difflo mcp` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | 透過標準輸入／輸出（`stdio`）執行 MCP JSON-RPC 2.0 伺服器。 |
| `difflo auth` | `set-key` / `list` / `delete` / `libtv-login` | 管理加密憑證庫金鑰（`--value-env` / `--stdin`）與 LibTV OAuth 2.1 PKCE 登入。 |
| `difflo doctor` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | 檢查執行期就緒狀態、已載入的 Adapter、主金鑰來源與帳號數量。 |
| `difflo quota` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--sync=true` | 同步支援即時查詢的供應商餘額並輸出遮罩後的帳號額度快照。 |
| `difflo version` | *（無）* | 顯示目前 Difflo 建置版本（如 `difflo 0.1.0`）。 |

### MCP 用戶端設定（`stdio` 模式）

在您的 MCP 用戶端設定檔（例如 `claude_desktop_config.json` 或 `.cursor/mcp.json`）加入 Difflo：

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

當 `difflo serve` 執行時，支援 Streamable HTTP 的 MCP 用戶端亦可直接連線至 `127.0.0.1:3426/mcp`。

## API 與 MCP 介面總覽

### HTTP 端點

實作位於 [`internal/gateway/server.go`](internal/gateway/server.go) 與 [`internal/gateway/openai.go`](internal/gateway/openai.go)：

| 方法與路徑 | 說明 |
| :--- | :--- |
| `GET /healthz` | 服務健康狀態與版本檢查（回傳 `200 OK`，免 Bearer 驗證）。 |
| `POST /v1/media/assets` | 上傳或登錄參考圖片／影片並執行魔數與大小驗證，回傳 `asset_id`。 |
| `GET /v1/media/assets/{asset_id}` | 讀取已暫存參考素材或本機持久化後的生成結果媒體。 |
| `POST /v1/media/quote` | 無扣費乾跑路由評估，回傳符合條件的候選帳號與成本排序。 |
| `POST /v1/media/jobs` | 送出非同步 `image` 或 `video` 生成工作（回傳 `202 Accepted`），支援 `route_mode`、`allow_relax`、`reference_ids` 與 `Idempotency-Key`。 |
| `GET /v1/media/jobs/{job_id}` | 查詢正規化工作階段、`0–100` 進度百分比、供應商／帳號歸屬及輸出 `media_urls`（重啟後仍可持久化查詢）。 |
| `GET /v1/media/jobs/{job_id}/events` | 串流接收即時 `job.update` Server-Sent Events（`text/event-stream`），內建 `: keepalive` 心跳保活。 |
| `POST /v1/media/jobs/{job_id}/cancel` | 取消執行中的工作並釋放該帳號的並行插槽。 |
| `POST /v1/images/generations` | 相容 OpenAI 的同步圖像生成端點（自動將 `size` 轉換對應為正規化 `aspect_ratio` 與 `resolution`）。 |
| `POST /mcp` | Streamable HTTP MCP 端點，支援 JSON-RPC 2.0 請求與 SSE `notifications/progress` 進度推播。 |

> 設定 `api_token`（或 `DIFFLO_API_TOKEN`），或 `--addr` 監聽非本機迴路位址時，除 `GET /healthz` 外所有端點皆須攜帶 `Authorization: Bearer <token>`。

#### 範例：送出非同步影片生成工作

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

#### 範例：相容 OpenAI 的同步生圖請求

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

### MCP 工具（抗逾時拆分設計）

實作位於 [`internal/mcp/tools.go`](internal/mcp/tools.go)：

| MCP 工具名稱 | 執行模型 | 必填參數 | 用途說明 |
| :--- | :--- | :--- | :--- |
| `generate_image` | 同步等待 + `notifications/progress` | `prompt` | 同步生成圖像，等待期間持續串流傳送 `0–100` 進度通知以維持 MCP 連線不中斷。 |
| `submit_video_job` | 非同步立即回傳 | `prompt`, `model` | 將需時 1–5 分鐘的影片生成任務排入佇列並立刻回傳 `job_id`，避免觸發 MCP 用戶端常見的 60 秒呼叫逾時。 |
| `get_media_job` | 即時狀態查詢 | `job_id` | 輪詢工作階段、進度百分比、`media_urls` 以及包含可否重試標記的結構化錯誤資訊。 |

## 文件索引

- [系統架構規格書 (`docs/architecture.md`)](docs/architecture.md) — 系統拓樸、統一通訊協定契約、雙階段狀態機、影子點數帳本與官方供應商介面矩陣。
- [專案工程守則 (`AGENTS.md`)](AGENTS.md) — 不可妥協的設計約束（禁止網頁爬蟲逆向、防止重複扣點、機密憑證衛生與純函式確定性路由）。
- [官方供應商契約樣本 (`docs/fixtures/`)](docs/fixtures/) — 實測擷取的上游整合紀錄，包含 [LibTV 官方 Remote MCP](docs/fixtures/libtv/README.md) 與 [Dreamina（即夢）官方 CLI](docs/fixtures/dreamina/README.md)。
- [LLM 語意索引 (`llms.txt`)](llms.txt) — 提供 AI 程式開發助手與生成式搜尋引擎讀取的結構化專案索引。

## 參與貢獻與授權條款

### 參與貢獻

歡迎提交 Issue 與 Pull Request！送出修改前，請先詳閱 [`AGENTS.md`](AGENTS.md) 並確認符合下列規範：

1. **僅限官方管道**：不得引入瀏覽器自動化、Cookie 擷取或逆向破解的私有網頁 API。
2. **零重複扣點**：在所有 Adapter 與執行引擎路徑中，嚴格維持 `preparing` 與 `committed`/`reconciling` 的雙階段邊界。
3. **機密憑證防護**：切勿在日誌、測試或錯誤回應中輸出明文 OAuth Token、API Key 或敏感憑證。
4. **測試驗證**：確保 `go test -v ./...` 全數通過，且 `internal/router` 保持純粹、無 I/O 的確定性邏輯。

### 授權條款（License）

本專案採用 [MIT License](LICENSE) 授權釋出。
