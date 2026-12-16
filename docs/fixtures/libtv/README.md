# LibTV Official Remote MCP Contract Fixtures

Extracted from MuseFlow's verified production LibTV Remote HTTP MCP integration (`app/integration/ai_providers/libtv/`).

## Protocol & OAuth 2.1
- **Endpoint**: Official Remote HTTP MCP endpoint `https://mcp.liblib.tv/mcp`.
- **Transport**: Streamable HTTP MCP (`MCP_PROTOCOL_VERSION = "2025-03-26"`), supporting both `application/json` and `text/event-stream` JSON-RPC 2.0 responses.
- **Auth**: MCP OAuth 2.1 Protected Resource Metadata (`/.well-known/oauth-protected-resource/mcp` / `/.well-known/oauth-protected-resource`, RFC 9728) -> Authorization Server Metadata (`/.well-known/oauth-authorization-server`, RFC 8414), Dynamic Client Registration (DCR), PKCE S256, and RFC 8707 `resource` binding (`https://mcp.liblib.tv/mcp`).
- **Scopes**: `libtv:account:read libtv:project:read libtv:project:write libtv:media:write libtv:task:write libtv:export:write`.
- **Quota**: Black-box (`adapter.ErrQuotaUnsupported`); track via optimistic shadow ledger + `daily_soft_limit` + quota-error circuit breaking.

## Security Tool Whitelist
Allowed MCP tools only:
`doctor`, `get_model`, `list_projects`, `create_project`, `upload_ticket`, `upload_complete`, `upload_media`, `create_node`, `task_status`, `read_node`, `task_cancel`.

## Two-Phase Lifecycle Mapping
1. **Prepare (retryable across accounts)**:
   - Call `doctor` to verify `status == "ready"`, `executionAdmission.canvasRun`, and active membership.
   - Resolve or create weekly workspace via `list_projects` / `create_project`.
   - Upload reference images via `upload_ticket` -> bare OSS multipart upload -> `upload_complete` / `upload_media` to obtain reference node IDs (`{{Node <id>}}`).
2. **Submit (transitions to Committed)**:
   - Call `create_node` with client idempotency key matching `^[A-Za-z0-9._:-]{8,255}$`.
   - Encode immutable upstream receipt as `<project_uuid>:<task_id>` (plus created `nodeId`).
3. **Poll & Read (account-affine)**:
   - Poll `task_status`; when terminal `SUCCEEDED`, call `read_node` and strictly validate HTTPS URLs against host whitelist `libtv-res.liblib.art`.
4. **Error Classification**:
   - **Account Quota** (triggers account cooldown/exhaustion): `积分不足`, `余额不足`, `额度不足`, `会员已过期`, `insufficient balance`, `insufficient credit` (excluding downstream `resource_exhausted` / `api_call_error`).
   - **Downstream Capacity** (short transient backoff, not account balance exhaustion): `resource_exhausted`, `api_call_error`, `渠道请求失败`.
   - **Hard Moderation** (non-retryable): `content_policy`, `nsfw`, `违禁`, `违规`, `安全策略`.
