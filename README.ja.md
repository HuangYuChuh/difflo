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

**Difflo** は、公式クリエイティブ AI サブスクリプションと従量課金 API をプールし、AI エージェント・制作スタジオ・社内メディア基盤向けに統一された非同期 REST API、OpenAI 互換エンドポイント、および Model Context Protocol (MCP) インターフェースとして公開する、オープンソースかつセルフホスト型の AI 画像・動画生成ゲートウェイです。Go 製の CGO フリーな単一バイナリとして動作し、二段階の非同期ジョブステートマシンによってタイムアウト時のクレジット二重消費を防ぎながら、クレジット残高と期限を考慮した決定論的スマートルーティングでサブスクリプションの ROI を最大化します。

## クイックスタート

### 方法 1：ビルド済み単一バイナリのダウンロード（`v0.1.0`、依存関係ゼロ）

[GitHub Releases (`v0.1.0`)](https://github.com/HuangYuChuh/difflo/releases/tag/v0.1.0) から対象プラットフォームの CGO フリーアーカイブ（`darwin/arm64`、`darwin/amd64`、`windows/amd64`、`linux/amd64`、`linux/arm64`）を取得し、`SHA256SUMS.txt` で検証後に初期化・起動します：

```bash
./difflo init
./difflo doctor
./difflo serve
```

`difflo init` は `~/.difflo/difflo.json` と権限 `0600` の AES-256 `master.key` を自動生成し、以降のコマンドで設定を自動検出します。

### 方法 2：ソースからビルド

**Go 1.26.3 以上**が必要です（CGO や外部ランタイムへの依存はゼロです）：

```bash
git clone https://github.com/HuangYuChuh/difflo.git
cd difflo
go build -o difflo ./cmd/difflo
./difflo version
```

永続化された SQLite WAL ストレージ（クレジット台帳とクラッシュ安全なジョブ状態の両方を保存）を指定して、統合 HTTP ゲートウェイ（`REST` + `SSE` + `OpenAI` + `Streamable HTTP MCP`）を起動します：

```bash
./difflo serve --addr 127.0.0.1:3426 --db ./difflo.db
```

別のターミナルからヘルスチェックエンドポイントを確認します：

```bash
curl -s 127.0.0.1:3426/healthz
```

または、コーディング／デザインエージェント（Claude Desktop、Cursor、Windsurf、カスタム MCP ホストなど）向けのローカル `stdio` MCP サーバーとして直接起動することもできます：

```bash
./difflo mcp --db ./difflo.db
```

## 主な機能

- **公式チャネル限定のアカウントプール（スクレイピング一切なし）**：公式 Remote HTTP MCP サーバー（`OAuth 2.1` RFC 9728 自動検出 + DCR + PKCE）、アカウントごとに隔離された認証サンドボックス内で動作する公式ベンダー CLI、および公式の従量課金フォールバック API のみを経由して接続します。`v0.1.0` では **Dreamina（即夢公式 CLI）**、**LibTV（公式 Remote HTTP MCP：`mcp.liblib.tv/mcp`）**、**従量課金 OpenAI 互換 API**（国内エンドポイントは `bypass_proxy` 直結デフォルト）を標準搭載しており、**Kling（可霊）** と **Vidu** は今後のロードマップです。
- **二重課金を防ぐ二段階ステートマシンと SQLite クラッシュリカバリ**：アカウント間のフェイルオーバーが可能な事前検証・アセットステージング段階（`preparing`：上流課金ゼロ）と、上流タスク確定段階（`committed`：`(provider, account_id)` に厳密固定）を明確に分離します。ジョブスナップショット、`SubmitAttempted` フラグ、上流レシート `UpstreamReceipt` を SQLite（`engine_jobs`）へ永続化し、再起動時に `Engine.Recover` が元のアカウント上で自動的に照合リカバリを行うため、ジョブ消失や二重課金を防ぎます。
- **クレジット期限を考慮した決定論的スマートルーティング**：I/O を一切持たない純粋関数ルーター（`internal/router`）が、失効サイクルの異なる 4 種類のクレジットバケット（`daily_free`、`monthly_sub`、`relax_free`、`payg_cash`）を以下の 4 モードで最適にルーティングします：
  - `smart_burn` *（デフォルト）*：24 時間で失効する `daily_free` を最優先で消化し、次にリセットまでの消化緊急度（`remaining / hours_until_reset`）が高い `monthly_sub`、続いてゼロクレジットのオフピークキュー `relax_free`、最後に従量課金 `payg_cash` へフォールバックします。
  - `smart_value`：バッチ処理向けにゼロコストの `relax_free` と `daily_free` を優先し、`monthly_sub` や `payg_cash` の消費を温存します。
  - `smart_fast`：`(success_rate^2 * (60 / ewma_latency_sec)) / (1 + 0.25 * queue_depth)` のスコアに基づき、成功率と応答速度が最も優れたアカウントを選択します。
  - `order`：運用者が定義した `priority`（優先順位）に従って厳密にルーティングし、障害時のみ自動フェイルオーバーします。
- **メディアステージング・ドライラン見積もり・ローカル永続化**：コンテンツアドレス方式の `internal/staging` ストアにより、マジックバイト検証付き参照アセットアップロード（`POST /v1/media/assets`）、生成メディアのローカル永続化と配信（`GET /v1/media/assets/{asset_id}`、バックグラウンド GC 対応）、および無課金の能力・コスト見積もり（`POST /v1/media/quote`）を提供します。
- **REST・SSE・OpenAI 互換・デュアルモード MCP の統合インターフェース**：非同期ジョブ管理（`POST /v1/media/jobs` + リアルタイム SSE `/events`）、OpenAI 同期画像生成ラッパー（`POST /v1/images/generations`）、非ループバック待受時の必須 Bearer 認証、さらに `stdio` と Streamable HTTP（`POST /mcp`）両対応の MCP サーバーを単一プロセスで提供します。
- **シャドウクレジット台帳と同時実行制御**：インメモリの `MemoryLedger` と Pure Go 製 SQLite WAL ベースの `SQLiteLedger` を内蔵し、同時実行スロットロック、EWMA レイテンシ計測、リアルタイム残高同期、クールダウン遮断、ハーフオープン単一スロットプローブを管理します。
- **AES-256-GCM 暗号化ボールトと統一機密情報マスキング**：保存時の認証情報を `AES-256-GCM`（12 バイト乱数 Nonce + キー束縛 AAD）で暗号化し（`MemoryVault` および `0600` アトミック書込の `FileVault`）、`SecretString` ゼロクリアと全パッケージ統一の `vault.Redact` によりログ・エラー・API レスポンスからの漏洩を防ぎます。

## アーキテクチャと仕組み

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

### 二段階ジョブライフサイクル

| フェーズ (`Phase`) | 課金への影響 | エラー・タイムアウト時の挙動 |
| :--- | :--- | :--- |
| `queued` | なし | ジョブを受け付け、アカウントと同時実行スロットの確保を待機します。 |
| `preparing` | **ゼロ** | パラメータ検証および参照アセットのステージング。失敗時はスロットを解放し、次の候補アカウントへ自動フェイルオーバーします。 |
| `committed` | **アカウント固定** | 上流のタスク ID／レシート発行済み。`(provider, account_id)` に固定され、別アカウントへの再送信は一切行いません。 |
| `running` | アカウント固定 | 同一アカウントに対するポーリングとリアルタイム進捗（`0–100`）の配信を行います。 |
| `reconciling` | アカウント固定 | コミット後のネットワーク／CLI タイムアウト時に遷移し、同一アカウントの上流タスク履歴を照合して二重課金を防止します。 |
| `succeeded` / `failed` / `canceled` | 精算完了 | 終端フェーズ。同時実行スロットを解放し、シャドウ台帳のクレジット消費を確定またはロールバックします。 |

## インストールとデプロイ・使い方

### ソースからのビルドとテスト検証

```bash
# 全ユニットテストおよびインプロセス統合テストの実行
go test -v ./...

# スタンドアロンバイナリのビルド
go build -o difflo ./cmd/difflo
```

### CLI リファレンス

すべてのサブコマンドとフラグは [`cmd/difflo/main.go`](cmd/difflo/main.go) の実装に基づいています：

| コマンド | フラグ | 説明 |
| :--- | :--- | :--- |
| `difflo init` | `--data-dir <dir>`<br>`--force` | `~/.difflo`（または `--data-dir`）に `difflo.json` と権限 `0600` の AES-256 `master.key` を初期化します。 |
| `difflo serve` | `--addr 127.0.0.1:3426`<br>`--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--reclaim-interval 30s`<br>`--quota-sync-interval 5m` | REST、SSE、OpenAI、`POST /mcp` を公開する統合 HTTP サーバーを起動し、リース回収・残高同期・再起動リカバリを実行します。非ループバック待受時は `api_token` または `DIFFLO_API_TOKEN` が必須です。 |
| `difflo mcp` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | `stdio`（`stdin`/`stdout`）経由で MCP JSON-RPC 2.0 サーバーを起動します。 |
| `difflo auth` | `set-key` / `list` / `delete` / `libtv-login` | 暗号化ボールト内の API キー管理（`--value-env` / `--stdin`）および LibTV OAuth 2.1 PKCE ログインを実行します。 |
| `difflo doctor` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | ランタイム準備状態、読み込み済みアダプタ、マスターキー参照元、アカウント数を診断します。 |
| `difflo quota` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--sync=true` | 対応プロバイダからリアルタイム残高を同期し、マスク済みのアカウントクォータ一覧を出力します。 |
| `difflo version` | *（なし）* | Difflo のビルドバージョン（例：`difflo 0.1.0`）を表示します。 |

### MCP クライアント設定（`stdio`）

お使いの MCP クライアント設定ファイル（`claude_desktop_config.json` や `.cursor/mcp.json` など）に以下を追加します：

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

`difflo serve` の起動中は、Streamable HTTP 対応の MCP クライアントから `127.0.0.1:3426/mcp` へ直接接続することも可能です。

## API・MCP リファレンス

### HTTP エンドポイント

[`internal/gateway/server.go`](internal/gateway/server.go) および [`internal/gateway/openai.go`](internal/gateway/openai.go) で実装されているエンドポイント一覧：

| メソッドとパス | 説明 |
| :--- | :--- |
| `GET /healthz` | ヘルスチェックおよびバージョン確認（`200 OK`、Bearer 認証対象外）。 |
| `POST /v1/media/assets` | マジックバイト・サイズ検証付きで参照画像／動画をアップロード登録し、`asset_id` を返却。 |
| `GET /v1/media/assets/{asset_id}` | ステージング済み参照アセットまたはローカル永続化された生成メディアを配信。 |
| `POST /v1/media/quote` | クレジット消費なしで対応可否と候補アカウントのコスト見積もりをドライラン実行。 |
| `POST /v1/media/jobs` | 非同期の `image` または `video` 生成ジョブを投入（`202 Accepted`）。`route_mode`、`allow_relax`、`reference_ids`、`Idempotency-Key` に対応。 |
| `GET /v1/media/jobs/{job_id}` | 正規化されたジョブフェーズ、`0–100` の進捗率、プロバイダ／アカウント情報、出力 `media_urls` を取得（再起動後も永続照会可能）。 |
| `GET /v1/media/jobs/{job_id}/events` | `: keepalive` ハートビート付きで `job.update` Server-Sent Events（`text/event-stream`）をリアルタイム配信。 |
| `POST /v1/media/jobs/{job_id}/cancel` | 実行中のジョブをキャンセルし、アカウントの同時実行スロットを解放。 |
| `POST /v1/images/generations` | OpenAI 互換の同期画像生成エンドポイント（`size` から正規化された `aspect_ratio` と `resolution` へ自動変換）。 |
| `POST /mcp` | JSON-RPC 2.0 および SSE `notifications/progress` ストリーミングに対応した Streamable HTTP MCP エンドポイント。 |

> `api_token`（または `DIFFLO_API_TOKEN`）設定時、あるいは `--addr` が非ループバックアドレスの場合は、`GET /healthz` 以外の全エンドポイントで `Authorization: Bearer <token>` が必須になります。

#### リクエスト例：非同期動画生成ジョブの投入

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

#### リクエスト例：OpenAI 互換の同期画像生成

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

### MCP ツール（タイムアウト回避設計）

[`internal/mcp/tools.go`](internal/mcp/tools.go) で定義されているツール一覧：

| MCP ツール名 | 実行モデル | 必須引数 | 用途 |
| :--- | :--- | :--- | :--- |
| `generate_image` | 同期完了待機 + `notifications/progress` | `prompt` | 進捗通知（`0–100`）をストリーミング送信して MCP セッションを維持しながら、画像を同期生成します。 |
| `submit_video_job` | 非同期即時返却 | `prompt`, `model` | 1〜5 分を要する動画生成ジョブをキューへ登録し、MCP クライアントの 60 秒タイムアウトを回避するため直ちに `job_id` を返します。 |
| `get_media_job` | 即時ステータス照会 | `job_id` | 正規化フェーズ、進捗率、`media_urls`、および再試行可否を含む構造化エラー情報を取得します。 |

## ドキュメント

- [アーキテクチャ仕様書 (`docs/architecture.md`)](docs/architecture.md) — システムトポロジー、統一プロトコル契約、二段階ステートマシン、シャドウクレジット台帳、プロバイダアダプタ設計。
- [リポジトリ規約 (`AGENTS.md`)](AGENTS.md) — 厳守すべき設計制約（スクレイピング禁止、二重課金防止、機密情報保護、純粋関数ルーティング）。
- [公式プロバイダ契約フィクスチャ (`docs/fixtures/`)](docs/fixtures/) — [LibTV 公式 Remote MCP](docs/fixtures/libtv/README.md) および [Dreamina 公式 CLI](docs/fixtures/dreamina/README.md) の実測プロトコル検証記録。
- [LLM コンテキストインデックス (`llms.txt`)](llms.txt) — AI コーディングアシスタントおよび生成 AI 検索エンジン向けの構造化プロジェクト索引。

## コントリビューションとライセンス

### コントリビューション

Issue や Pull Request を歓迎します！変更を提案する前に [`AGENTS.md`](AGENTS.md) を確認し、以下の原則を守ってください：

1. **公式チャネル限定**：ブラウザ自動操作、Cookie スクレイピング、非公開 Web API のリバースエンジニアリングを含めないこと。
2. **二重課金の防止**：すべてのアダプタおよびエンジン経路で `preparing` と `committed`/`reconciling` の境界を維持すること。
3. **機密情報の保護**：生の OAuth トークン、API キー、認証情報をログ、テスト、エラーレスポンスに出力しないこと。
4. **テスト検証**：`go test -v ./...` がすべてパスし、`internal/router` が I/O を持たない決定論的な実装のままであること。

### ライセンス

[MIT License](LICENSE) の下で公開されています。
