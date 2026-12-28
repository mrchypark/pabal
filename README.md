# pabal

**pabal** is a collaborative real-time chat backend written in Go, built on:

- **[Rhiza](https://github.com/mrchypark/rhiza)** for replicated SQL state (`RETURNING`, `SQLStatementOutputRef`, `ExpectedRowsAffected`), table change notifications (`WatchTables`), and non-replicated cross-pod ephemeral pub/sub (`EphemeralPublish` / `EphemeralSubscribe`).
- **[daramjwee](https://github.com/mrchypark/daramjwee)** for stream-through pod-local caching (`MemStore` + SIEVE eviction) of cold archived segments, coordinated across sibling pods via Rhiza ephemeral hints.
- A pluggable **`BlobStore`** interface for immutable NDJSON cold segment archives and file attachments.

## Scope & Explicit Non-Goals

`pabal` focuses strictly on chat state, real-time fanout, room/message lifecycle, cold archiving, and tiered caching.

**Out of scope (delegated to your external gateway / authz layer):**
- User authentication (OIDC/OAuth2/JWT verification)
- Workspace & role-based authorization policy evaluation
- Public/internal network boundary enforcement and header sanitization

Workspace requests are authorized through the pluggable `Authorizer` interface before any room state is read or mutated.

## Key Features

- **Room scopes**: `external` (guest invite links), `internal_open` (workspace members), `internal_private` (explicit member list / 1:1 DMs).
- **Atomic sequencing**: Single-transaction `UPDATE ... RETURNING last_seq` piped via Rhiza `SQLStatementOutputRef` — no process-local locks or CAS retry loops.
- **Real-time SSE**: Local hub + Rhiza `WatchTables` cross-pod wakeups + Rhiza `EphemeralPublish`/`EphemeralSubscribe` for typing indicators and immediate revocation.
- **Cold segment archiving & passthrough cache**:
  - Automatic background segment sealing by event count or age while keeping a configurable hot window in Rhiza.
  - Archived history reads stream through `daramjwee` Tier-0 cache → sibling pod cache (discovered via Rhiza ephemeral directory) → cold `BlobStore` passthrough.
- **Strict archive & deletion semantics**:
  - **Edit lock**: Once a message is included in any sealed archive segment, it can never be edited (`409 Conflict`).
  - **Soft delete**: Both hot and archived messages support soft deletion (overlayed via tombstones on archive reads).
  - **Room archive / unarchive**: Archiving seals remaining events, evicts hot rows, and makes the room completely read-only. Unarchiving reopens the room and rotates `session_epoch` for external agent hooks while keeping previously archived messages non-editable.
  - **Room delete**: Soft-deleted in storage (`status = 'deleted'`), hidden from all APIs, with invites and guest sessions revoked immediately.

## Configuration

| Environment Variable | Default | Description |
| --- | --- | --- |
| `PABAL_ADDR` | `0.0.0.0:8082` | HTTP listen address |
| `PABAL_DATA_DIR` | `.pabal/rhiza` | Local Rhiza data directory |
| `PABAL_ARCHIVE_MIN_EVENTS` | `500` | Unsealed event threshold for auto-sealing |
| `PABAL_ARCHIVE_MAX_AGE` | `168h` | Unsealed age threshold for auto-sealing |
| `PABAL_ARCHIVE_HOT_WINDOW` | `100` | Recent events retained hot in Rhiza after sealing |
| `PABAL_ARCHIVE_SWEEP_INTERVAL` | `5m` | Auto-archive sweep interval |
| `PABAL_CACHE_MAX_BYTES` | `67108864` (64 MiB) | `daramjwee` `MemStore` Tier-0 capacity |
| `PABAL_CACHE_DISK_DIR` | _(empty)_ | Optional `daramjwee` Tier-1 local disk cache directory |
| `PABAL_CACHE_DISK_MAX_BYTES` | `268435456` (256 MiB) | `daramjwee` Tier-1 local disk cache capacity |
| `PABAL_CACHE_TTL` | `15m` | `daramjwee` cache freshness TTL |
| `PABAL_ARTIFACT_URL` | _(empty)_ | External HTTP content-addressed blob/artifact service base URL (falls back to in-memory `MemBlobStore` when empty) |
| `PABAL_ARTIFACT_COLLECTION` | _(empty)_ | Optional collection namespace for `/api/v1/artifact/workspaces/{ws}/collections/{col}/blobs` (uses `/api/v1/blobs/workspaces/{ws}` when empty) |
| `PABAL_ARTIFACT_TIMEOUT` | `30s` | HTTP timeout for external blob/artifact store requests |
| `PABAL_INVITE_URL_PREFIX` | _(empty)_ | Optional URL prefix prepended to generated `invite_url` responses |
| `PABAL_GUEST_COOKIE_NAME` | `pabal_chat_guest` | Cookie name used for guest session authentication |
| `PABAL_GUEST_TOKEN_HEADER` | `X-Pabal-Guest-Token` | Header name used for guest session authentication |
| `PABAL_STREAM_TICKET_SECRET` | _(random per process)_ | Shared HMAC-SHA256 secret for short-lived single-use SSE stream tickets (required across multi-replica deployments) |
| `PABAL_STREAM_TICKET_TTL` | `45s` | Lifetime of issued SSE stream tickets (`5s..5m`) |
| `PABAL_STREAM_URL_PREFIX` | _(empty)_ | Optional origin prefix prepended to `stream_url` returned by `POST .../stream-ticket` |
| `PABAL_AGENT_URL` | _(empty)_ | Optional external HTTP agent runtime endpoint for `POST .../agent` |
| `PABAL_AGENT_TOKEN` | _(empty)_ | Optional bearer token sent to `PABAL_AGENT_URL` |
| `PABAL_AGENT_TIMEOUT` | `60s` | HTTP timeout for external agent invocations |
| `PABAL_ADVERTISE_URL` | auto (`POD_IP`) | Peer-reachable HTTP base URL for cross-pod cache reuse |
| `PABAL_INTERNAL_TOKEN` | _(empty)_ | Shared token for `/api/v1/internal/cache/` |
| `PABAL_ALERT_WEBHOOK_URL` | _(empty)_ | Optional webhook for alert metadata notifications |

## Running Locally

```bash
go run ./cmd/pabal
```

## Docker Images (GHCR)

Multi-architecture (`linux/amd64`, `linux/arm64`) versioned images are published to `ghcr.io/mrchypark/pabal` on GitHub Release with separate Rhiza object-storage backend variants (no `latest` tag):

| Variant | Build Tags | Image Tag Example (`v0.1.0`) |
| --- | --- | --- |
| Local / No object storage | _(none)_ | `ghcr.io/mrchypark/pabal:v0.1.0` |
| S3 | `-tags s3` | `ghcr.io/mrchypark/pabal:v0.1.0-s3` |
| GCS | `-tags gcs` | `ghcr.io/mrchypark/pabal:v0.1.0-gcs` |
| Azure Blob | `-tags azure` | `ghcr.io/mrchypark/pabal:v0.1.0-az` |

## License

MIT
