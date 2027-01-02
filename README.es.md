<div align="center">

[English](README.md) | [简体中文](README.zh-CN.md) | [日本語](README.ja.md) | [繁體中文](README.zh-TW.md) | [한국어](README.ko.md) | [Español](README.es.md)

</div>

> [!NOTE]
> This translation is maintained by the community. If you find errors, PRs are welcome!
> [English documentation](README.md)

<div align="center">
  <img src=".github/assets/difflo-banner.gif" alt="Difflo — AI Image & Video Smart Routing Gateway" width="100%" />
</div>

<div align="center">

# Difflo

**One flow for every image and video model.**

[![Latest release](https://img.shields.io/github/v/release/HuangYuChuh/difflo?color=blue)](https://github.com/HuangYuChuh/difflo/releases/latest)
[![Go 1.26+](https://img.shields.io/badge/Go-00ADD8.svg?logo=go&logoColor=white)](go.mod)
[![MCP Server](https://img.shields.io/badge/MCP-Model_Context_Protocol-purple.svg?logo=plug&label=MCP)](internal/mcp/)
[![Pure-Go SQLite](https://img.shields.io/badge/SQLite-003B57?style=flat&logo=sqlite&logoColor=white)](internal/ledger/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

</div>

**Difflo** es una pasarela (gateway) de código abierto y autoalojada para la generación de imágenes, videos y audio con IA que agrupa canales creativos oficiales, un grupo integrado de sesiones de Google Flow y APIs de pago por uso detrás de una interfaz unificada REST asíncrona, un endpoint compatible con OpenAI, una consola web local multiproveedor `/console` y un servidor Model Context Protocol (MCP) de modo dual. Compilada en Go como un binario único sin CGO, evita cobros duplicados mediante una máquina de estados de dos fases y planifica créditos con caducidad mediante enrutamiento inteligente determinista.

## Inicio Rápido

### Opción 1 · Descargar el binario precompilado

Descarga desde [GitHub Releases](https://github.com/HuangYuChuh/difflo/releases/latest) el archivo de tu plataforma (`darwin/arm64`, `darwin/amd64`, `windows/amd64`, `linux/amd64`, `linux/arm64`). Compruébalo con `SHA256SUMS.txt` y descomprímelo. Si es tu primera instalación, ejecuta estos comandos para inicializar e iniciar el servicio.

```bash
./difflo init
./difflo doctor
./difflo serve
```

`difflo init` crea automáticamente `~/.difflo/difflo.json` y una clave AES-256 `master.key` con permisos `0600`, que los comandos posteriores descubren automáticamente.

Para actualizar, detén Difflo y haz una copia de seguridad del directorio de datos (incluidos `master.key`, `vault.enc`, `flow_accounts.enc` y `kling_accounts.enc`) y de cualquier base de datos SQLite (`difflo.db`) antes de sustituir el ejecutable. Conserva tu `difflo.json` actual. Para añadir Google Flow o Kling a una configuración anterior, copia `providers.flow` o `providers.kling` desde `difflo.example.json` (las cuentas de ejemplo están desactivadas por defecto), o gestiona las cuentas directamente desde `/console`.

### Opción 2 · Compilar desde el código fuente

Requiere **Go 1.26.3+** (sin CGO ni dependencias externas en tiempo de ejecución):

```bash
git clone https://github.com/HuangYuChuh/difflo.git
cd difflo
go build -o difflo ./cmd/difflo
./difflo version
```

Inicia la pasarela HTTP unificada (`REST` + `SSE` + `OpenAI` + `Streamable HTTP MCP`) con almacenamiento persistente en SQLite WAL (tanto para el libro mayor de créditos como para el estado de trabajos resistente a reinicios):

```bash
./difflo serve --addr 127.0.0.1:3426 --db ./difflo.db
```

Verifica el estado del servicio desde otra terminal:

```bash
curl -s 127.0.0.1:3426/healthz
```

O ejecuta Difflo directamente como servidor MCP local por `stdio` para agentes de programación y diseño (Claude Desktop, Cursor, Windsurf o hosts MCP personalizados):

```bash
./difflo mcp --db ./difflo.db
```

## Características Principales

- **Agrupación Multicanal y Kling en Doble Región**: Conecta **Dreamina** mediante su CLI oficial `dreamina` (`official_cli`), **LibTV** y [**Kling**](docs/fixtures/kling/README.md) mediante Remote MCP oficial (`official_mcp`, OAuth 2.1 DCR + PKCE), [**Google Flow**](docs/fixtures/flow/README.md) mediante el grupo integrado `web_session`, y **APIs compatibles con OpenAI de pago por uso** (`official_api`). Kling admite generación tanto en China (`https://klingai.com/mcp/plugin`, conexión directa por defecto) como en Global (`https://kling.ai/mcp/plugin`, compatible con proxy por defecto) conservando las concesiones `/mcp` existentes, con consentimiento OAuth explícito para generar, descargas dinámicas desde CDN protegidas contra SSRF en tiempo de conexión, clasificación previa sin cobro (`TASK.PointNotEnough`, HTTP `401`, HTTP `429`, HTTP `403`/permisos, fallo rápido JSON-RPC `-32602`), recarga en caliente sin reinicio de `kling_accounts.enc` cifrado y caché de 60 segundos para `who_am_i`/`tools/list`.
- **Grupo de Sesiones de Google Flow (`provider: flow`, `channel: web_session`)**: Grupo multicuenta con sincronización de cuota al iniciar y cada 5 minutos, enrutamiento por nivel de suscripción (`Free`, `Plus`, `Ult`, `Ultra`, con contabilidad de cero créditos para imágenes en `Ult`/`Ultra`), rotación de cookies en segundo plano con estado en vivo y registros de auditoría redactados, grupo de balanceo y conmutación por error de captcha con 4 proveedores (`yescaptcha`, `capsolver`, `captcha.run`, `2captcha`) que respeta el proxy de cada cuenta, generación de imágenes (`n` / `extra.image_count`, hasta 14 imágenes de referencia y escalado 2K/4K/8K), generación de video (`omni-1.2-flash`, `omni-1.2-flash-extend`, `veo-3.1-lite`), `difflo auth flow-login` y contratos en [`docs/fixtures/flow/README.md`](docs/fixtures/flow/README.md).
- **Consola Web Local Multiproveedor (`/console`)**: Interfaz web protegida por Bearer auth para gestionar cuentas de Flow y Kling (respaldadas por `flow_accounts.enc` y `kling_accounts.enc` cifrados sin reescribir `difflo.json`), inicio de sesión OAuth de Kling desde el navegador con recarga en caliente sin reinicio, página unificada de prueba de generación (imagen, video, finalización de borrador Kling 4.5 Preview y audio), estado de solo lectura de captcha y rotación de cookies de Flow, y registros unificados de solicitudes en SQLite (`/console/api/request-logs`).
- **Herramientas Extendidas de Creación de Kling**: Subrutas REST dedicadas (`/v1/providers/kling/tools`, `/elements`, `/motions`, `/voices`, `/audio-edit`) y 9 herramientas MCP equivalentes (`element_list`, `element_get`, `element_create`, `element_update`, `element_delete`, `motion_library_list`, `voice_list`, `voice_create`, `audio_edit`) habilitadas dinámicamente según `tools/list` en vivo o en caché de cada cuenta.
- **Máquina de Estados de Dos Fases y Recuperación ante Caídas en SQLite**: Separa la validación previa reintentable (`preparing`, sin impacto de facturación) de la confirmación del trabajo en origen (`committed`, fijado estrictamente a `(provider, account_id)`). Las instantáneas de trabajos, `SubmitAttempted` y `UpstreamReceipt` se persisten en SQLite (`engine_jobs`); al reiniciar, `Engine.Recover` concilia automáticamente los trabajos en curso en su cuenta original sin cobros duplicados.
- **Enrutamiento Inteligente Determinista y Consciente de Créditos**: Un planificador puro y sin operaciones de E/S (`internal/router`) clasifica las cuentas en cuatro niveles de cubetas de créditos con caducidad (`daily_free`, `monthly_sub`, `relax_free`, `payg_cash`) mediante cuatro estrategias integradas:
  - `smart_burn` *(predeterminado)*: Consume primero los créditos diarios gratuitos que expiran en 24h (`daily_free`), luego los créditos mensuales (`monthly_sub`) ordenados por urgencia de consumo (`remaining / hours_until_reset`), después las colas lentas sin costo (`relax_free`) y finalmente el saldo de pago por uso (`payg_cash`).
  - `smart_value`: Prioriza las colas fuera de hora punta sin costo (`relax_free`) y las cuotas `daily_free` para trabajos por lotes antes de gastar `monthly_sub` o `payg_cash`.
  - `smart_fast`: Optimiza la velocidad de respuesta evaluando `(success_rate^2 * (60 / ewma_latency_sec)) / (1 + 0.25 * queue_depth)` entre las cubetas activas.
  - `order`: Aplica estrictamente el orden de prioridad (`priority`) definido por el operador con conmutación por error automática.
- **Staging Multimedia, Cotización Dry-Run y Persistencia Local**: El almacén direccionado por contenido (`internal/staging`) valida referencias por magic bytes (`POST /v1/media/assets`), sirve resultados generados persistidos (`GET /v1/media/assets/{asset_id}`) con limpieza GC en segundo plano y ofrece cotizaciones sin costo (`POST /v1/media/quote`).
- **Superficie Unificada REST, SSE, OpenAI y MCP de Modo Dual**: Expone orquestación asíncrona de trabajos (`POST /v1/media/jobs` + eventos SSE `/events`), un endpoint síncrono compatible con OpenAI (`POST /v1/images/generations`), autenticación Bearer obligatoria para direcciones no-loopback y servidor MCP tanto por `stdio` como por Streamable HTTP (`POST /mcp`).
- **Libro Mayor de Créditos en Sombra y Control de Concurrencia**: Incluye `MemoryLedger` y `SQLiteLedger` en modo WAL (100% Go puro) para gestionar bloqueos de ranuras, métricas EWMA, sincronización en vivo de cuotas, enfriamiento por cuota agotada y sondeos half-open.
- **Bóveda Cifrada con AES-256-GCM y Redacción Unificada de Secretos**: Cifra credenciales en reposo (`MemoryVault` y `FileVault` atómico `0600` con nonces GCM aleatorios de 12 bytes y AAD vinculado a la clave), limpia texto plano con `SecretString` y centraliza toda la redacción de logs, errores y respuestas en `vault.Redact`.

## Arquitectura y Funcionamiento

```mermaid
flowchart LR
    subgraph Callers["Callers & AI Agents"]
        A1["Backend Apps & Scripts (REST / SSE)"]
        A2["OpenAI SDK Clients (/v1/images/generations)"]
        A3["MCP Agents (Stdio / Streamable HTTP)"]
        A4["Operators (/console Web UI)"]
    end

    subgraph Difflo["Difflo Single Binary (Go)"]
        GW["Unified Gateway, /console & Dual-Mode MCP"]
        RT["Deterministic Router (smart_burn / value / fast / order)"]
        ENG["Two-Phase Job Engine (preparing -> committed -> reconciling)"]
        LDG["Shadow Credit Ledger (Memory / Pure-Go SQLite WAL)"]
        VLT["Encrypted Vault (AES-256-GCM + Secret Redaction)"]
    end

    subgraph Channels["Upstream Channels"]
        C1["Official Remote MCP (OAuth 2.1: LibTV, Kling CN & Global)"]
        C2["Official CLI (Dreamina)"]
        C3["Pay-as-you-go Fallback APIs"]
        C4["Web Session Pool (Google Flow)"]
    end

    A1 --> GW
    A2 --> GW
    A3 --> GW
    A4 --> GW
    GW --> ENG
    ENG --> RT
    RT <--> LDG
    ENG <--> LDG
    ENG --> Channels
    VLT --> Channels
```

### Ciclo de Vida del Trabajo en Dos Fases

| Fase (`Phase`) | Impacto en Facturación | Comportamiento ante Fallos y Timeouts |
| :--- | :--- | :--- |
| `queued` | Ninguno | Trabajo aceptado a la espera de adquirir cuenta y ranura de concurrencia. |
| `preparing` | **Cero** | Validaciones previas y carga de referencias; los errores liberan la ranura y conmutan a la siguiente cuenta candidata. |
| `committed` | **Fijado a cuenta** | Recibo/ID de tarea emitido por el proveedor; el trabajo queda anclado a `(provider, account_id)` y nunca se reenvía a otra cuenta. |
| `running` | Fijado a cuenta | Sondeo con afinidad de cuenta y emisión de progreso en tiempo real (`0–100`). |
| `reconciling` | Fijado a cuenta | Se activa ante un timeout de red o CLI tras confirmar; consulta el historial del proveedor en la misma cuenta para evitar cobros dobles. |
| `succeeded` / `failed` / `canceled` | Liquidado | Estado terminal; se libera la ranura de concurrencia y se liquida el consumo en el libro mayor en sombra. |

## Instalación y Uso

### Compilación y Verificación desde el Código Fuente

```bash
# Ejecutar toda la suite de pruebas unitarias y de integración en proceso
go test -v ./...

# Compilar el binario independiente
go build -o difflo ./cmd/difflo
```

### Referencia de CLI

Todos los subcomandos y opciones están implementados en [`cmd/difflo/main.go`](cmd/difflo/main.go):

| Comando | Opciones | Descripción |
| :--- | :--- | :--- |
| `difflo init` | `--data-dir <dir>`<br>`--force` | Inicializa `difflo.json` y una clave AES-256 `master.key` (`0600`) en `~/.difflo` (o `--data-dir`). |
| `difflo serve` | `--addr 127.0.0.1:3426`<br>`--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--reclaim-interval 30s`<br>`--quota-sync-interval 5m` | Inicia el servidor HTTP unificado (REST, SSE, OpenAI, `POST /mcp`, `/console`) con recuperación de trabajos, liberación de concesiones, rotación de cookies y sincronización de cuotas en segundo plano. Escuchar en direcciones no-loopback requiere `api_token` o `DIFFLO_API_TOKEN`. |
| `difflo mcp` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | Ejecuta el servidor MCP JSON-RPC 2.0 sobre `stdio` (`stdin`/`stdout`). |
| `difflo auth` | `set-key` / `list` / `delete` / `libtv-login` / `kling-login` / `flow-login` | Gestiona claves de API cifradas (`--value-env` / `--stdin`), inicia sesión en LibTV o Kling (CN y Global) mediante OAuth e importa o valida cookies de sesión de Google Flow. |
| `difflo doctor` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>` | Inspecciona la disponibilidad del runtime, adaptadores cargados, origen de la clave maestra y cuentas configuradas. |
| `difflo quota` | `--config <path>`<br>`--data-dir <dir>`<br>`--db <path>`<br>`--sync=true` | Sincroniza saldos en vivo con proveedores compatibles y muestra una instantánea redactada de cuotas. |
| `difflo version` | *(ninguna)* | Muestra la versión instalada. |

### Configuración del Cliente MCP (`stdio`)

Añade Difflo al archivo de configuración de tu cliente MCP (por ejemplo, `claude_desktop_config.json` o `.cursor/mcp.json`):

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

También puedes conectar clientes MCP compatibles con Streamable HTTP directamente a `127.0.0.1:3426/mcp` mientras `difflo serve` esté en ejecución.

## Resumen de API y MCP

### Endpoints HTTP

Implementados en [`internal/gateway/`](internal/gateway/):

| Método y Ruta | Descripción |
| :--- | :--- |
| `GET /healthz` | Comprobación de salud y versión del servicio (`200 OK`, exento de autenticación Bearer). |
| `POST /v1/media/assets` | Sube o registra imágenes/videos de referencia con validación de magic bytes y tamaño; devuelve `asset_id`. |
| `GET /v1/media/assets/{asset_id}` | Sirve referencias en staging o archivos multimedia generados persistidos localmente. |
| `POST /v1/media/quote` | Ejecuta una verificación de capacidades y cotización ordenada entre cuentas elegibles sin descontar créditos. |
| `POST /v1/media/jobs` | Envía un trabajo asíncrono de `image`, `video` o `audio` (`202 Accepted`). Admite `route_mode`, `allow_relax`, `reference_ids` e `Idempotency-Key`. |
| `POST /v1/media/jobs/{job_id}/finalize` | Confirma la finalización de pago a `1080p` de un borrador `480p` de Kling 4.5 Preview con su ID local y `{"confirm":true}`. |
| `GET /v1/media/jobs/{job_id}` | Obtiene la fase normalizada del trabajo, progreso `0–100`, atribución de proveedor/cuenta, contabilidad `accounting` y `media_urls` (persistido entre reinicios). |
| `GET /v1/media/jobs/{job_id}/events` | Transmite eventos `job.update` mediante Server-Sent Events (`text/event-stream`) con latidos `: keepalive`. |
| `POST /v1/media/jobs/{job_id}/cancel` | Cancela un trabajo activo y libera la ranura de concurrencia de su cuenta. |
| `POST /v1/images/generations` | Endpoint síncrono de generación de imágenes compatible con OpenAI (`size` se traduce automáticamente a `aspect_ratio` y `resolution` normalizados). |
| `GET /v1/providers/kling/tools`<br>`GET, POST /v1/providers/kling/elements`<br>`GET, PATCH, PUT, DELETE /v1/providers/kling/elements/{element_id}`<br>`GET /v1/providers/kling/motions`<br>`GET, POST /v1/providers/kling/voices`<br>`POST /v1/providers/kling/audio-edit` | Subrutas extendidas de creación de Kling controladas por cuenta según `tools/list` en vivo o en caché (60 s) y alcances OAuth (`generation.read` / `generation.create`), con protección `SubmitJournal` contra cobro doble en `audio-edit`. |
| `POST /mcp` | Endpoint Streamable HTTP MCP compatible con JSON-RPC 2.0 y notificaciones SSE `notifications/progress`. |
| `GET /console`<br>`/console/api/flow/*`<br>`/console/api/kling/*`<br>`GET /console/api/request-logs` | Consola web local multiproveedor para gestión de cuentas Flow y Kling (`flow_accounts.enc` / `kling_accounts.enc`), inicio de sesión OAuth web de Kling con recarga en caliente, prueba unificada de generación, estado de solo lectura de captcha y rotación de cookies de Flow, y registros unificados en SQLite. |

> Cuando `api_token` (o `DIFFLO_API_TOKEN`) está configurado, o si `--addr` escucha en una dirección no-loopback, todos los endpoints excepto `GET /healthz` requieren `Authorization: Bearer <token>`.

#### Ejemplo: Enviar un Trabajo Asíncrono de Video

```bash
curl -X POST 127.0.0.1:3426/v1/media/jobs \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: shot-001-v1" \
  -d '{
    "kind": "video",
    "model": "kling-video-v3_0_turbo",
    "prompt": "Aerial tracking shot over neon-lit wet streets at dusk, 35mm cinema lens",
    "aspect_ratio": "16:9",
    "resolution": "1080p",
    "duration_sec": 5,
    "route_mode": "smart_burn",
    "allow_relax": true
  }'
```

#### Ejemplo: Generación Síncrona de Imagen Compatible con OpenAI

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

### Herramientas MCP (Diseño Anti-Timeout)

Las [herramientas MCP](internal/mcp/) comparten el mismo almacén de trabajos, pipeline de staging y claves de idempotencia que REST:

| Herramienta MCP | Modelo de Ejecución | Argumentos Requeridos | Propósito |
| :--- | :--- | :--- | :--- |
| `generate_image` | Bloqueante + `notifications/progress` | `prompt` | Genera imágenes de forma síncrona transmitiendo el progreso (`0–100`) para mantener vivas las sesiones del cliente MCP. |
| `submit_video_job` | Retorno asíncrono inmediato | `prompt`, `model` | Encola un trabajo de video y devuelve `job_id` al instante. Usa `kling-video-v4_5_preview` con `resolution=480p` para solicitar un borrador. |
| `finalize_video_job` | Retorno asíncrono inmediato | `job_id`, `confirm=true` | Confirma en la cuenta original la actualización de pago a `1080p` (`draft_to_final_video`) de un borrador `480p` elegible. |
| `submit_audio_job` | Retorno asíncrono inmediato | `prompt`, `model` | Solicita una mezcla de audio asíncrona (`kling-audio-v1_0` en modo `fast` o `pro`) en cuentas con `text_to_audio` habilitado. |
| `get_media_job` | Consulta instantánea de estado | `job_id` | Consulta la fase normalizada, porcentaje de progreso, `media_urls`, contabilidad `accounting` y detalles estructurados de error. |
| `element_list`, `element_get`, `motion_library_list`, `voice_list` | Lectura síncrona | `id` (`element_get`); opcional `account_id`, `taskTraceId` | Consulta elementos de sujeto, biblioteca de movimiento y voces personalizadas de Kling (requiere `generation.read` y disponibilidad en `tools/list`). |
| `element_create`, `element_update`, `element_delete`, `voice_create`, `audio_edit` | Mutación síncrona / con recibo | `name` (`element_create`), `id` (`element_update` / `element_delete`); según esquema | Crea, actualiza o elimina elementos y voces de Kling o envía `audio_edit` con protección `SubmitJournal` contra cobro doble (requiere `generation.create` y disponibilidad en `tools/list`). |

Los nuevos inicios de sesión de Kling en China (`https://klingai.com/mcp/plugin`) y Global (`https://kling.ai/mcp/plugin`) usan el endpoint regional `/mcp/plugin`, conservando las concesiones `/mcp` existentes en su endpoint original. La finalización de pago de borradores `480p` a `1080p` en Kling 4.5 Preview y la generación, subida y descarga desde CDN con protección SSRF en ambas regiones están verificadas en vivo. Audio 1.0 (`text_to_audio`) y las herramientas extendidas de creación se habilitan dinámicamente por cuenta según `tools/list` y `who_am_i`. Consulta la [guía de contratos de Kling](docs/fixtures/kling/README.md).

Los trabajos de Kling informan el [consumo de créditos por tarea](docs/fixtures/kling/README.md#逐笔积分核算状态) en `accounting.status` como `official`, `estimated` o `pending_review` (omitiendo `amount` cuando está pendiente). Si cambia la dirección de la pasarela, vuelve a consultar el trabajo original para obtener el enlace multimedia local actualizado.

## Documentación

- [Especificación de Arquitectura (`docs/architecture.md`)](docs/architecture.md): Topología del sistema, contratos de protocolo unificados, máquina de estados de dos fases, libro mayor en sombra y matriz de adaptadores.
- [Reglas del Repositorio (`AGENTS.md`)](AGENTS.md): Restricciones arquitectónicas (límites de canales aprobados, cero cobro doble, higiene de secretos y enrutamiento puro y determinista).
- [Contratos de Proveedores (`docs/fixtures/`)](docs/fixtures/): Notas verificadas de integración para [Kling Official Remote MCP](docs/fixtures/kling/README.md), [Google Flow (`web_session`)](docs/fixtures/flow/README.md), [LibTV Official Remote MCP](docs/fixtures/libtv/README.md) y [Dreamina Official CLI](docs/fixtures/dreamina/README.md).
- [Índice de Contexto para LLMs (`llms.txt`)](llms.txt): Resumen estructurado legible por máquina para asistentes de código con IA y motores de búsqueda.

## Contribución y Licencia

### Contribución

¡Los Issues y Pull Requests son bienvenidos! Antes de enviar cambios, revisa [`AGENTS.md`](AGENTS.md) y asegúrate de cumplir con lo siguiente:

1. **Solo canales oficiales**: Prohibido incorporar automatización de navegadores, extracción de cookies o ingeniería inversa de APIs web privadas.
2. **Cero cobros duplicados**: Preserva estrictamente la frontera entre `preparing` y `committed`/`reconciling` en todos los adaptadores y rutas del motor.
3. **Higiene de secretos**: Nunca expongas tokens OAuth sin cifrar, claves de API ni credenciales en logs, pruebas o respuestas de error.
4. **Verificación**: Todas las pruebas deben pasar con `go test -v ./...` y `internal/router` debe mantenerse puro y determinista.

### Licencia

Publicado bajo la licencia [MIT License](LICENSE).
