# Nectere HTTPS MCP Relay (`nectere-relay`) Guide

`nectere-relay` (`cmd/nectere-relay`, `internal/relay`) is Nectere's self-hostable **HTTPS Streamable HTTP MCP + OAuth 2.1 relay** for **`claude.ai` Web** and other remote MCP clients. It bridges OAuth-authenticated remote connectors to your Nectere swarm daemons over **Comlink v3 E2EE** (default) or a direct HTTPS/loopback Nectere sidecar (`--upstream`).

```text
claude.ai Web / Remote MCP Client
  │
  │ HTTPS (OAuth 2.1 + PKCE S256, RFC 9728 PRM, RFC 8414, RFC 7591 DCR)
  │ Streamable HTTP POST|GET|DELETE /mcp or /peers/{peer}/mcp (SSE + SEP-1865 ui://)
  ▼
Caddy / TLS Proxy (flush_interval -1)  ──►  nectere-relay (127.0.0.1:8787)
                                               │
                 ┌─────────────────────────────┴─────────────────────────────┐
                 │ Default: Comlink v3 Upstream                              │ Opt-in: Direct --upstream
                 ▼                                                           ▼
   Comlink FederationBridge (HostKind="claude-web")              Single Nectere HTTP /mcp
   OpSwarmList / OpSwarmInit / OpSwarmJoin / OpSwarmRPC          (X-Sidecar-Token + HMAC
   OpOperatorRead (9 allowlisted reads) + OpMemberWake SSE        X-Nectere-Conv-ID / Sig)
                 │
                 ▼
   Remote Nectere Daemon (NECTERE_COMLINK_ALLOWED_OPERATORS pinned)
```

---

## 1. HTTP Surface & CLI Flags

### Exposed Endpoints

| Path | Protocol / Purpose |
| --- | --- |
| `GET /healthz` | Liveness check (`{"ok":true}`) |
| `GET /.well-known/oauth-protected-resource` | RFC 9728 Protected Resource Metadata (PRM) for `/mcp` |
| `GET /.well-known/oauth-protected-resource/mcp` | RFC 9728 PRM for `/mcp` |
| `GET /.well-known/oauth-protected-resource/peers/{peer}/mcp` | RFC 9728 PRM scoped to a specific Comlink peer |
| `GET /.well-known/oauth-authorization-server` | RFC 8414 Authorization Server Metadata (PKCE `S256`, `authorization_code`, `refresh_token`) |
| `POST /oauth/register` | RFC 7591 Dynamic Client Registration (IP rate-limited, strict `allowed_redirect_uris`) |
| `GET /oauth/authorize` | OAuth 2.1 + PKCE `S256` + RFC 8707 `resource` binding; renders IdP picker |
| `GET /oauth/login/{provider}` | Initiates upstream OIDC or GitHub OAuth 2.0 login bound to `__Host-nectere_tx` cookie |
| `GET /oauth/callback/{provider}` | Verifies upstream IdP response, matches `users[]` allowlist, renders scope-downgrade consent form |
| `POST /oauth/consent` | Validates CSRF + live `PolicyStore`, mints 60s single-use authorization code |
| `POST /oauth/token` | Exchanges auth code (+ PKCE `code_verifier`) or rotates `refresh_token` |
| `POST /oauth/revoke` | RFC 7009 token / family revocation |
| `POST\|GET\|DELETE\|OPTIONS /mcp` | Streamable HTTP MCP endpoint (`Mcp-Session-Id`, `MCP-Protocol-Version`, SSE keepalives & `OpMemberWake` push notifications, SEP-1865 `ui://`) |
| `POST\|GET\|DELETE\|OPTIONS /peers/{peer}/mcp` | Peer-pinned Streamable HTTP MCP endpoint (Comlink v3 mode) |

### CLI Flags (`cmd/nectere-relay`)

```text
--config PATH                 Path to relay JSON or YAML policy file (required)
--state-db PATH               Path to SQLite state DB (defaults to db_path or <config_dir>/nectere-relay.db)
--listen ADDR                 Listen address (defaults to listen_addr or 127.0.0.1:8787)
--tls-cert PATH               PEM TLS certificate for native TLS 1.2+
--tls-key PATH                PEM TLS private key for native TLS 1.2+
--trust-proxy CIDR[,CIDR...]  Trusted reverse-proxy IP/CIDR list (repeatable or comma-separated)
--upstream URL                Direct HTTP Nectere sidecar base URL (mutually exclusive with --comlink-*)
--upstream-token-file PATH    File containing upstream X-Sidecar-Token
--upstream-hmac-key-file PATH File containing upstream conversation HMAC key
--comlink-bin PATH            Path to Comlink handset binary for Comlink v3 upstream
--comlink-state-dir PATH      Directory for Comlink bridge state (defaults to <dir(state-db)>/comlink-state)
--comlink-endpoint URL        Comlink v3 MCP endpoint override
--insecure-dev-loopback       Allow HTTP loopback public_url in local development only
--check-config                Validate configuration, TLS keypair, proxies, and upstream flags, then exit
--version                     Print nectere-relay version and exit
```

---

## 2. Identity Provider Setup (Google OIDC & GitHub OAuth App)

`nectere-relay` constructs per-provider upstream callback URLs dynamically from `public_url` and each provider's `id`:

```text
https://<your-relay-domain>/oauth/callback/<provider.id>
```

### Google OIDC (`/oauth/callback/google`)

1. Open **Google Cloud Console -> APIs & Services -> Credentials -> Create Credentials -> OAuth client ID**.
2. Choose **Web application** and configure:
   - **Authorized redirect URI:** `https://<your-relay-domain>/oauth/callback/google`
3. Copy the **Client ID** into `providers.oidc[0].client_id` in `policy.json`, and store the **Client Secret** in an environment variable referenced by `client_secret_env` (for example `NECTERE_RELAY_GOOGLE_CLIENT_SECRET`), never in git.
4. In `policy.json`:
   - Set `"id": "google"` and `"issuer": "https://accounts.google.com"`.
   - Default `"scopes"` normalize to `["openid", "email", "profile"]`.
   - Default `"allowed_algs"` are `["RS256", "ES256", "EdDSA"]` (RSA keys `< 2048` bits, `none`, and symmetric `HS*` algorithms are rejected).
   - **Optional Google Workspace restriction:** Set `"hosted_domain": "yourdomain.com"` to send `hd=yourdomain.com` and strictly require a matching `hd` claim in the verified Google ID token.
5. **Pinning your immutable Google `sub`:**
   - Google `sub` is a stable numeric string per Google account; email addresses can be reassigned.
   - To discover your `sub`, temporarily allowlist your verified `"email"` (omitting `"sub"` for that rule) during initial sign-in: the `/oauth/callback/google` consent screen prints `email (<sub>)` directly under **Signed in as**. Copy `<sub>` into `"sub"` in `policy.json` and send `SIGHUP` to reload.

### GitHub OAuth App (`/oauth/callback/github`)

1. Open **GitHub -> Settings -> Developer settings -> OAuth Apps -> New OAuth App**.
2. Configure:
   - **Homepage URL:** `https://<your-relay-domain>`
   - **Authorization callback URL:** `https://<your-relay-domain>/oauth/callback/github`
3. Copy the **Client ID** into `providers.github.client_id`, generate a **Client Secret**, and export it via `client_secret_env` (for example `NECTERE_RELAY_GITHUB_CLIENT_SECRET`).
4. `nectere-relay` defaults `providers.github.id` to `"github"` and `scopes` to `["read:user", "user:email"]`.
   - During callback verification, `GitHubProvider` exchanges the authorization code at `/login/oauth/access_token`, fetches the immutable numeric user ID from `GET /user` (`Subject = strconv.FormatInt(user.ID, 10)`), and queries `GET /user/emails` requiring `verified == true` (preferring `primary == true`).
   - For **GitHub Enterprise Server**, set HTTPS `base_url` and `api_base_url` (for example `https://github.corp.example.com` and `https://github.corp.example.com/api/v3`).
5. **Pinning your immutable GitHub numeric `sub`:**
   - Look up your numeric user ID via `curl -fsSL https://api.github.com/users/<username>` (field `"id"`, serialized as a string in `policy.json`, e.g. `"12345678"`), or read it from the consent page during initial email-verified bootstrap.

---

## 3. `policy.json` Configuration Reference

`nectere-relay` parses JSON or YAML strictly using `KnownFields(true)` (`internal/relay/config.go`). Unknown keys fail validation, and file permissions looser than `0600` emit a startup security warning.

Start from [`deploy/relay/policy.example.json`](../deploy/relay/policy.example.json):

```json
{
  "public_url": "https://relay.example.com",
  "listen_addr": "127.0.0.1:8787",
  "db_path": "/var/lib/nectere-relay/nectere-relay.db",
  "trusted_proxies": ["127.0.0.1/32", "::1/128"],
  "allowed_redirect_uris": [
    "https://claude.ai/api/mcp/auth_callback",
    "https://claude.com/api/mcp/auth_callback"
  ],
  "providers": {
    "oidc": [
      {
        "id": "google",
        "display_name": "Google",
        "issuer": "https://accounts.google.com",
        "client_id": "REPLACE_WITH_GOOGLE_CLIENT_ID.apps.googleusercontent.com",
        "client_secret_env": "NECTERE_RELAY_GOOGLE_CLIENT_SECRET",
        "scopes": ["openid", "email", "profile"]
      }
    ],
    "github": {
      "id": "github",
      "display_name": "GitHub",
      "client_id": "REPLACE_WITH_GITHUB_CLIENT_ID",
      "client_secret_env": "NECTERE_RELAY_GITHUB_CLIENT_SECRET",
      "scopes": ["read:user", "user:email"]
    }
  },
  "users": [
    {
      "id": "operator-google",
      "provider": "google",
      "sub": "REPLACE_WITH_GOOGLE_OIDC_SUB",
      "scopes": ["mcp:read", "mcp:coord"],
      "peers": ["example-peer"]
    }
  ]
}
```

### Field Reference

- `public_url` *(required)*: Canonical external `https://` origin with no path, query, or fragment (e.g. `https://relay.example.com`). Used for RFC 9728/8414 metadata, RFC 8707 `resource` audience checks, IdP callbacks, and CORS origin allowlisting.
- `listen_addr`: TCP bind address (default `127.0.0.1:8787`). Non-loopback bindings require `--tls-cert`/`--tls-key` or `--trust-proxy` / `trusted_proxies`.
- `db_path`: SQLite WAL database path (overridden by `--state-db`). Stores registered clients, auth transactions, auth codes, access/refresh tokens (hashed), and user swarm attachments.
- `trusted_proxies`: IP addresses or CIDRs whose `X-Forwarded-For` / `X-Real-IP` headers are honored. Untrusted callers have all `X-Forwarded-*`, `X-Real-IP`, and `Forwarded` headers stripped.
- `allowed_redirect_uris`: Strict HTTPS redirect URI allowlist for RFC 7591 dynamic client registration. Defaults to `https://claude.ai/api/mcp/auth_callback` and `https://claude.com/api/mcp/auth_callback` when omitted.
- `providers.oidc[]` / `providers.github`: One or more OIDC providers and/or GitHub OAuth 2.0. Prefer `client_secret_env` over embedding literal `client_secret` values in `policy.json`.
- `users[]`: Fail-closed single-tenant allowlist.
  - `id`: Canonical local `UserID` used in audit logs and synthetic conversation IDs (`relay:<userID>:<shortSHA256>`).
  - `provider`: Optional provider `id` constraint (recommended so a subject from one IdP cannot match another).
  - `sub` / `email`: At least one is required. `MatchUser` performs **two-pass matching**: Pass 1 matches immutable `sub` first; Pass 2 matches case-insensitive `email` **only** when `EmailVerified == true` **and** `rule.Sub == ""`.
  - `scopes`: Non-empty subset of `["mcp:read", "mcp:coord"]`. (`mcp:coord` implies `mcp:read`.)
  - `peers`: Permitted Comlink v3 peer IDs (128-char base36 Comlink numbers, or `"*"` with a non-fatal warning).

### Validation & Live Reload (`SIGHUP`)

Validate any edit before applying:

```bash
nectere-relay --check-config --config /etc/nectere-relay/policy.json
```

Reload `policy.json`, TLS certificates (`--tls-cert`/`--tls-key`), and live Comlink bridge `AllowedWorkers`/`AllowedOperators` without restarting the relay:

```bash
sudo systemctl reload nectere-relay   # sends SIGHUP via ExecReload=/bin/kill -HUP $MAINPID
```

If reloading fails validation, the relay logs `sighup_reload` (`status: "error"`) and keeps the previous valid policy and certificate active.

---

## 4. `NECTERE_COMLINK_ALLOWED_OPERATORS` Pinning (Comlink v3 Mode)

In default Comlink v3 mode, `nectere-relay` starts an embedded Comlink v3 `FederationBridge` (`HostKind: "claude-web"`, `AllowedParents: ""` explicitly cleared) and connects to your remote Nectere host daemons (`dag-runner`) over E2EE Comlink circuits.

### Pinning the Relay on Remote Nectere Daemons

Remote Nectere daemons reject all inbound remote swarm control ops (`OpSwarmList`, `OpSwarmInit`, `OpSwarmJoin`, `OpSwarmRPC`, `OpOperatorRead`) fail-closed unless the relay's Comlink peer number is explicitly authorized in **`NECTERE_COMLINK_ALLOWED_OPERATORS`**:

```bash
# On each host running dag-runner:
export NECTERE_COMLINK_ALLOWED_OPERATORS="<relay_peer_128>=<relay_ed25519_pub_64hex>"
```

- **Syntax:** Comma-separated `<peer128>[=<pub64hex>]` entries (the same syntax as `NECTERE_COMLINK_ALLOWED_PARENTS`), where `<peer128>` is the relay's 128-character base36 Comlink peer number and `<pub64hex>` is the relay daemon's 64-hex lowercase Ed25519 identity public key pin (`internal/comlinkbridge/federation.go`).
- **Always pin `=<pub64hex>` in production:** Leaving off `=<pub64hex>` authenticates only by Comlink peer number; adding `=<pub64hex>` pins the cryptographic identity inside the Comlink v2 `HostHello` handshake (`ErrPeerKeyPinMismatch` on mismatch).
- **Separate from parent trust:** `NECTERE_COMLINK_OPERATORS_INHERIT_PARENTS` defaults to `false` so `NECTERE_COMLINK_ALLOWED_PARENTS` never implicitly grants remote operator control.

### Relay-Side Peer Allowlisting & Read vs. Join Semantics

- `StartComlinkUpstream` collects all configured `users[].peers`, clears `AllowedParents`, and programs `AllowedWorkers` + `AllowedOperators` (for `OpMemberWake` delivery) so `NECTERE_COMLINK_ALLOWED_PARENTS` / `NECTERE_COMLINK_ALLOWED_WORKERS` env vars cannot widen relay access.
- **Pre-join read-only tools (`OpOperatorRead`):** Before calling `nex_swarm_init` or `nex_swarm_join`, a relay user with `mcp:read` can inspect the peer directly via `OpOperatorRead`, which strictly permits **only 9 read-only methods**:
  1. `nex_swarm_status`
  2. `nex_board_read`
  3. `nex_artifact_read`
  4. `nex_proof_export`
  5. `nex_blackboard_query`
  6. `nex_federation_peers`
  7. `nex_workspace` (`action="status"` only)
  8. `nex_worker_manage` (`action="models"` only)
  9. `nex_inbox` (`action="list"|"get"` only)
- **Swarm attachments (`OpSwarmInit`, `OpSwarmJoin`, `OpSwarmRPC`):** Mutating tools require `mcp:coord` and a persisted `SwarmAttachment` scoped to `(user_id, peer, swarm_id)` with an HMAC-SHA256 `RemoteSessionToken` (`nst1.*`) and synthetic `ConvID` (`relay:<userID>:<shortSHA256>`).

---

## 5. Deployment Guides (Caddy, `systemd`, Docker, Native TLS)

Build from source (`make build-relay` -> `bin/nectere-relay`) or build a self-contained platform tarball:

```bash
make dist-relay TARGET_OS=linux TARGET_ARCH=amd64
# Produces: dist/nectere-relay-linux-amd64.tar.gz
# Contains: bin/nectere-relay, deploy/relay/*, docs/RELAY.md, .runtime_version
```

### Option A: `systemd` + Caddy (Recommended)

Templates live in [`deploy/relay/`](../deploy/relay/):

1. **Create unprivileged service user & directories:**
   ```bash
   sudo useradd --system --home-dir /var/lib/nectere-relay --shell /usr/sbin/nologin nectere
   sudo install -d -m 0750 -o root -g nectere /etc/nectere-relay
   sudo install -d -m 0700 -o nectere -g nectere /var/lib/nectere-relay
   sudo install -m 0755 bin/nectere-relay /usr/local/bin/nectere-relay
   ```
2. **Install `policy.json` (`0600`) and `relay.env` (`0640`):**
   - Copy [`deploy/relay/policy.example.json`](../deploy/relay/policy.example.json) to `/etc/nectere-relay/policy.json`, set `public_url`, OAuth client IDs, `users[]` immutable `sub` values, and allowed `peers[]`, then `sudo chown nectere:nectere /etc/nectere-relay/policy.json && sudo chmod 0600 /etc/nectere-relay/policy.json`.
   - Put `NECTERE_RELAY_GOOGLE_CLIENT_SECRET=...` and `NECTERE_RELAY_GITHUB_CLIENT_SECRET=...` in `/etc/nectere-relay/relay.env` (`sudo chown root:nectere ... && sudo chmod 0640 ...`).
3. **Render [`deploy/relay/nectere-relay.service.tmpl`](../deploy/relay/nectere-relay.service.tmpl):**
   - Installs to `/etc/systemd/system/nectere-relay.service`.
   - Enforces `NoNewPrivileges=yes`, `ProtectSystem=strict`, `ProtectHome=yes`, `ReadWritePaths=/var/lib/nectere-relay`, `PrivateTmp=yes`, `CapabilityBoundingSet=`, `RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX`, `ExecStartPre=... --check-config`, and `ExecReload=/bin/kill -HUP $MAINPID`.
4. **Render [`deploy/relay/Caddyfile.tmpl`](../deploy/relay/Caddyfile.tmpl):**
   - Installs to `/etc/caddy/Caddyfile`.
   - Enables Caddy automatic HTTPS for `{{.Domain}}` and configures `reverse_proxy {{.UpstreamAddr}} { flush_interval -1 }` so SSE `GET /mcp` and `/peers/{peer}/mcp` streams flush immediately without buffering.
5. **Start and verify:**
   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now nectere-relay caddy
   curl -fsSL https://relay.example.com/healthz
   curl -fsSL https://relay.example.com/.well-known/oauth-protected-resource/mcp
   ```

### Option B: Docker Multi-Stage Non-Root Build

[`deploy/relay/Dockerfile`](../deploy/relay/Dockerfile) builds a static `CGO_ENABLED=0` binary inside `golang:1.26-alpine` and ships it on `gcr.io/distroless/static-debian12:nonroot` (`USER 65532:65532`):

```bash
docker build -f deploy/relay/Dockerfile -t nectere-relay:latest .

docker run -d --name nectere-relay --restart unless-stopped \
  -p 127.0.0.1:8787:8787 \
  -v /etc/nectere-relay/policy.json:/etc/nectere-relay/policy.json:ro \
  -v nectere-relay-state:/var/lib/nectere-relay \
  -e NECTERE_RELAY_GOOGLE_CLIENT_SECRET \
  -e NECTERE_RELAY_GITHUB_CLIENT_SECRET \
  nectere-relay:latest \
  --config /etc/nectere-relay/policy.json \
  --state-db /var/lib/nectere-relay/nectere-relay.db \
  --listen 0.0.0.0:8787 \
  --trust-proxy 172.17.0.0/16
```

Place Caddy (with `flush_interval -1`) or another TLS terminator in front of `127.0.0.1:8787`, or pass `--tls-cert` and `--tls-key` mounted read-only into the container. In Comlink v3 mode, also mount your `handset` binary (`--comlink-bin /usr/local/bin/handset`); otherwise use direct `--upstream` mode.

### Option C: Native TLS (`--tls-cert` / `--tls-key`) Without a Reverse Proxy

```bash
nectere-relay \
  --config /etc/nectere-relay/policy.json \
  --state-db /var/lib/nectere-relay/nectere-relay.db \
  --listen 0.0.0.0:8443 \
  --tls-cert /etc/letsencrypt/live/relay.example.com/fullchain.pem \
  --tls-key /etc/letsencrypt/live/relay.example.com/privkey.pem
```

`CertReloader` enforces TLS 1.2+ and reloads the certificate keypair atomically on `SIGHUP` (ideal for Certbot `--deploy-hook "systemctl reload nectere-relay"`).

---

## 6. `claude.ai` Custom Connector Onboarding

`claude.ai` supports remote MCP servers over Streamable HTTP with OAuth 2.1 + Dynamic Client Registration:

1. **Choose the connector URL:**
   - **Multi-peer / default endpoint:** `https://<your-relay-domain>/mcp` (select a peer automatically when only one peer is allowed, or pass `peer` in tool args).
   - **Peer-pinned endpoint (recommended when managing multiple workstations):** `https://<your-relay-domain>/peers/<peer_128>/mcp`. OAuth tokens minted for `/peers/<peer>/mcp` are cryptographically audience-bound (`resource`) to that single peer.
2. **Add the custom connector in `claude.ai`:**
   - Open **claude.ai -> Settings -> Connectors -> Add custom connector**.
   - Paste your connector URL (`https://<your-relay-domain>/mcp` or `.../peers/<peer>/mcp`).
   - Leave advanced OAuth client ID / secret fields blank: `claude.ai` discovers `/.well-known/oauth-protected-resource/...` and `/.well-known/oauth-authorization-server`, registers dynamically at `POST /oauth/register` (`redirect_uri`: `https://claude.ai/api/mcp/auth_callback` or `https://claude.com/api/mcp/auth_callback`), and runs OAuth 2.1 + PKCE `S256`.
3. **Authenticate & grant scopes:**
   - Select **Continue with Google** or **Continue with GitHub** on the relay picker page.
   - Review the **Authorize Access** screen: verify your identity, target `Resource`, authorized peers, and optionally uncheck `mcp:coord` to mint a read-only (`mcp:read`) connector token.
   - Click **Approve** to redirect back to `claude.ai`.
4. **Verify inside a `claude.ai` chat:**
   - Ask Claude to call `nex_swarm_status` or `nex_federation_peers`.
   - When `MCPHandler` handles `tools/call`, tool responses carry **SEP-1865** `ui://` metadata (`ui://nectere/swarm-card.html`, `ui://nectere/mesh-card.html`, `ui://nectere/proof-card.html`) served via `resources/list` and `resources/read`, and `GET /mcp` streams `OpMemberWake` JSON-RPC `notifications/message` notifications over SSE.

---

## 7. Direct `--upstream` Mode (Single Sidecar HTTP Backend)

When running `nectere-relay` on the same host (or over an HTTPS tunnel) to front a single `dag-runner` HTTP `/mcp` server directly—without Comlink v3—use `--upstream`:

```bash
nectere-relay \
  --config /etc/nectere-relay/policy.json \
  --state-db /var/lib/nectere-relay/nectere-relay.db \
  --upstream http://127.0.0.1:18787 \
  --upstream-token-file /run/nectere/sidecar.token \
  --upstream-hmac-key-file /run/nectere/hmac_key
```

### How Direct HTTP Forwarding Works

- **Credentials precedence (`internal/relay/upstream_http.go`):**
  1. CLI flags `--upstream-token-file` / `--upstream-hmac-key-file` (or config `sidecar_token`).
  2. Environment variables `NECTERE_SIDECAR_TOKEN` / `NECTERE_RELAY_UPSTREAM_TOKEN` and `NECTERE_CONV_HMAC_KEY`.
  3. Local `activeconv.DiscoverRuntime()` (`NECTERE_RUNTIME_FILE`) fallback.
  - On `401 Unauthorized` from the upstream sidecar (e.g., daemon restart rotating tokens), `DirectHTTPUpstream` automatically re-reads file/runtime credentials and retries once.
- **Caller identity headers:** Strips all client-supplied `_caller_*` fields (`StripCallerFields`), sets `X-Sidecar-Token`, derives deterministic synthetic `X-Nectere-Conv-ID` (`relay:<userID>:<shortSHA256>`), and signs `X-Nectere-Conv-Sig` via `activeconv.SignCaller(..., "mcp_conv_header")`.
- **Fail-closed transport rules:**
  - Non-loopback plain `http://` `--upstream` URLs are rejected; remote upstreams must use `https://` (TLS 1.2+).
  - `--upstream` is mutually exclusive with `--comlink-bin`, `--comlink-state-dir`, and `--comlink-endpoint`.
  - `/peers/{peer}/mcp` and `peer` arguments return `ErrPeerDenied` in direct `--upstream` mode because only one sidecar is attached.
  - `GET /mcp` SSE streams remain open with `: keepalive` frames, while Comlink `OpMemberWake` push events are available in Comlink v3 mode only.

---

## 8. Security Model

`nectere-relay` is designed fail-closed at every boundary:

1. **Single-Tenant Allowlist & Identity Verification:**
   - Every upstream login is verified cryptographically (OIDC JWT signature against cached/cooled-down JWKS with `RS256`/`ES256`/`EdDSA`, `iss`, `aud`/`azp`, `exp`/`nbf`/`iat`, `nonce`, and optional `hd`; or GitHub OAuth code exchange + `GET /user` + verified `GET /user/emails`).
   - Unknown users are denied at callback and re-checked against live `PolicyStore.MatchUser` both at consent submission and at token issuance/refresh.
2. **OAuth 2.1, PKCE `S256`, & RFC 8707 Audience Binding:**
   - Plain `code_challenge_method` is forbidden; PKCE `S256` is mandatory on every authorization request.
   - Browser state is protected by `__Host-nectere_tx` (`Secure`, `HttpOnly`, `SameSite=Lax`) and single-use CSRF tokens on `/oauth/consent`.
   - `resource` (`/mcp` or `/peers/{peer}/mcp`) is bound into auth transactions, 60s single-use auth codes, access tokens (`nexrly_at_*`, 1h TTL), and rotating refresh tokens (`nexrly_rt_*`, 30d TTL).
   - Refresh tokens are single-use with **family-wide reuse detection**: replaying a rotated refresh token immediately revokes all access and refresh tokens in the token family.
   - All client secrets, transaction cookies, auth codes, access tokens, and refresh tokens are stored strictly as SHA-256 hashes in SQLite (`0700` state directory, WAL mode).
3. **Least-Privilege Tool Authorization & Hard Blocks (`internal/relay/scopes.go`):**
   - `mcp:read` grants only the 6 full read tools (`nex_swarm_status`, `nex_board_read`, `nex_artifact_read`, `nex_blackboard_query`, `nex_proof_export`, `nex_federation_peers`) plus read-only actions on the 2 action-aware tools (`nex_workspace(action="status")` and `nex_worker_manage(action="models")`).
   - `mcp:coord` includes `mcp:read` and permits coordination tools (including `nex_inbox` for listing, inspecting, and answering unified inbox questions) subject to the upstream transport policy. Over direct `--upstream`, a signed `relay:` caller may answer questions on local or completed swarms without joining; over Comlink v3, `nex_inbox` `list`/`get` run over `OpOperatorRead` and `answer` runs over `OpSwarmRPC` after joining as coordinator/planner. The Comlink proxy and non-loopback HTTP upstreams exclude `nex_codex`, `nex_fari` and `nex_workspace` actions beginning with `scriptum_`. Native [Codex](codex.md) replication uses authenticated database calls separately from MCP forwarding.
   - **5 tools are hard-blocked over relay** regardless of granted scopes: `nex_decision_eval`, `nex_compute`, `nex_tool_discover`, `nex_continuity`, and `nex_dashboard_link`. Unknown tools fail closed.
   - Any caller-supplied `_caller_*` keys (including nested `arguments._caller_*`) are stripped before forwarding upstream.
4. **Transport, Proxy, Origin, & Template Hardening:**
   - Non-loopback `--listen` requires native TLS 1.2+ (`--tls-cert`/`--tls-key`) or explicit `--trust-proxy` / `trusted_proxies`.
   - Untrusted callers have `X-Forwarded-For`, `X-Forwarded-Host`, `X-Forwarded-Proto`, `X-Real-IP`, and `Forwarded` stripped before routing.
   - Browser `Origin` headers on OAuth and `/mcp` routes are checked against `public_url` and `allowed_redirect_uris` origins (`origin_denied` -> `403`).
   - OAuth HTML pages serve `Content-Security-Policy: default-src 'none'; script-src 'none'; style-src 'unsafe-inline'; img-src 'none'; connect-src 'none'; frame-ancestors 'none'; base-uri 'none'` and `X-Frame-Options: DENY`; SEP-1865 `ui://` cards enforce zero-egress CSP (`connectDomains: []`, `resourceDomains: []`).
5. **Structured Scrubbed Audit Logging (`internal/relay/audit.go`):**
   - Every OAuth request, scope denial, peer denial, session lifecycle transition, SSE connect/disconnect/wake, and `SIGHUP` reload emits single-line JSON to `stderr` (`journald`), automatically redacting `Bearer` tokens, query parameters (`code`, `state`, `token`, `secret`), cookies, and HMAC fields.
