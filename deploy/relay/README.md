# Nectere Relay Self-Hosting Templates (`deploy/relay/`)

This directory provides self-hostable deployment templates for `nectere-relay`, Nectere's authenticated HTTPS Streamable MCP + OAuth 2.1 relay for `claude.ai` Web and remote MCP clients.

For the full architecture, Google OIDC / GitHub OAuth setup, `NECTERE_COMLINK_ALLOWED_OPERATORS` pinning, `claude.ai` connector onboarding, and security model, see [`docs/RELAY.md`](../../docs/RELAY.md).

---

## Files in `deploy/relay/`

| File | Purpose | Target Install Path |
| --- | --- | --- |
| [`Dockerfile`](Dockerfile) | Multi-stage static (`CGO_ENABLED=0`) non-root container build (`UID 65532`) | Container image |
| [`nectere-relay.service.tmpl`](nectere-relay.service.tmpl) | Hardened `systemd` service (`NoNewPrivileges=yes`, `ProtectSystem=strict`, `ExecReload=/bin/kill -HUP $MAINPID`) | `/etc/systemd/system/nectere-relay.service` |
| [`Caddyfile.tmpl`](Caddyfile.tmpl) | Caddy v2 reverse proxy with automatic HTTPS and `flush_interval -1` for SSE | `/etc/caddy/Caddyfile` |
| [`policy.example.json`](policy.example.json) | Placeholder policy with Google OIDC, GitHub OAuth 2.0, and single-tenant allowlist | `/etc/nectere-relay/policy.json` |
| [`README.md`](README.md) | Self-hosting quick-start and template parameter reference | — |

---

## Template Parameters

### `nectere-relay.service.tmpl`

| Parameter | Recommended Value | Description |
| --- | --- | --- |
| `User` | `nectere` | Dedicated unprivileged service user |
| `Group` | `nectere` | Dedicated service group |
| `RelayBin` | `/usr/local/bin/nectere-relay` | Installed `nectere-relay` static binary |
| `ConfigPath` | `/etc/nectere-relay/policy.json` | Relay policy JSON/YAML (`0600`) |
| `StateDir` | `/var/lib/nectere-relay` | Writable directory for SQLite WAL state + Comlink bridge state |
| `StateDB` | `/var/lib/nectere-relay/nectere-relay.db` | SQLite state database (`--state-db`) |
| `ListenAddr` | `127.0.0.1:8787` | Loopback bind address behind Caddy (or `0.0.0.0:8443` with native TLS) |
| `EnvFile` | `/etc/nectere-relay/relay.env` | `0600` environment file holding `NECTERE_RELAY_*_CLIENT_SECRET` |

### `Caddyfile.tmpl`

| Parameter | Recommended Value | Description |
| --- | --- | --- |
| `Domain` | `relay.example.com` | Public DNS hostname matching `public_url` in `policy.json` |
| `UpstreamAddr` | `127.0.0.1:8787` | Local `nectere-relay` listen address |

---

## Quick Start

### 1. Build & Validate Policy

```bash
# Build native static binary -> bin/nectere-relay (or package tarball via make dist-relay)
make build-relay

# Validate policy.example.json (with placeholder secret env vars) before deploying
NECTERE_RELAY_GOOGLE_CLIENT_SECRET=dummy-google-secret \
NECTERE_RELAY_GITHUB_CLIENT_SECRET=dummy-github-secret \
  ./bin/nectere-relay --check-config --config deploy/relay/policy.example.json
```

### 2. Deploy on Linux with `systemd` + Caddy

```bash
# Create service user and directories
sudo useradd --system --home-dir /var/lib/nectere-relay --shell /usr/sbin/nologin nectere
sudo install -d -m 0750 -o root -g nectere /etc/nectere-relay
sudo install -d -m 0700 -o nectere -g nectere /var/lib/nectere-relay

# Install binary, policy, and environment secrets
sudo install -m 0755 bin/nectere-relay /usr/local/bin/nectere-relay
sudo install -m 0600 -o nectere -g nectere deploy/relay/policy.example.json /etc/nectere-relay/policy.json
# Edit /etc/nectere-relay/policy.json with your domain, OAuth client IDs, immutable user subs, and peer numbers.

sudo tee /etc/nectere-relay/relay.env >/dev/null <<'EOF'
NECTERE_RELAY_GOOGLE_CLIENT_SECRET=replace-with-google-client-secret
NECTERE_RELAY_GITHUB_CLIENT_SECRET=replace-with-github-client-secret
EOF
sudo chown root:nectere /etc/nectere-relay/relay.env
sudo chmod 0640 /etc/nectere-relay/relay.env

# Render templates (replace placeholders with concrete values)
sed \
  -e 's|{{.User}}|nectere|g' \
  -e 's|{{.Group}}|nectere|g' \
  -e 's|{{.RelayBin}}|/usr/local/bin/nectere-relay|g' \
  -e 's|{{.ConfigPath}}|/etc/nectere-relay/policy.json|g' \
  -e 's|{{.StateDir}}|/var/lib/nectere-relay|g' \
  -e 's|{{.StateDB}}|/var/lib/nectere-relay/nectere-relay.db|g' \
  -e 's|{{.ListenAddr}}|127.0.0.1:8787|g' \
  -e 's|{{.EnvFile}}|/etc/nectere-relay/relay.env|g' \
  deploy/relay/nectere-relay.service.tmpl | sudo tee /etc/systemd/system/nectere-relay.service >/dev/null

sed \
  -e 's|{{.Domain}}|relay.example.com|g' \
  -e 's|{{.UpstreamAddr}}|127.0.0.1:8787|g' \
  deploy/relay/Caddyfile.tmpl | sudo tee /etc/caddy/Caddyfile >/dev/null

sudo systemctl daemon-reload
sudo systemctl enable --now nectere-relay caddy

# Live reload policy.json, TLS certs, or peer allowlists without dropping connections:
sudo systemctl reload nectere-relay
```

### 3. Deploy with Docker

Build from the repository root and run behind a TLS-terminating reverse proxy (set `trusted_proxies` in `policy.json` or pass `--trust-proxy`):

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

> **Note on Comlink v3 in Docker / systemd:** Default Comlink v3 mode spawns the Comlink `handset` binary (`--comlink-bin`, or `handset` on `$PATH`). In minimal distroless containers, either mount your `handset` binary (e.g. `-v /usr/local/bin/handset:/usr/local/bin/handset:ro` + `--comlink-bin /usr/local/bin/handset`) or run in direct HTTP `--upstream` mode against a reachable HTTPS sidecar endpoint.
