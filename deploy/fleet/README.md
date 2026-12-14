# Nectere Autonomous Fleet Supervision & Release Rollout

This directory contains public, parameterized templates and the end-to-end operational runbook for running Nectere fleets under `nectere-sup` (an Erlang/OTP-style two-tier supervisor for `dag-runner`) and distributing build-once, Ed25519-signed releases via `nectere-rel` over GCS, HTTPS, local `file://` mirrors, and Comlink `OpReleaseAnnounce`.

For paired, signed reservations and the local compute CLI, see [Paired compute deployment](compute.md).

## Files in `deploy/fleet/`

| File | Purpose | Target Install Path |
| --- | --- | --- |
| [`nectere-sup.service.tmpl`](nectere-sup.service.tmpl) | Linux `systemd --user` unit (`Restart=always`, `KillMode=mixed`, `TimeoutStopSec=210s`, `EnvironmentFile`) | `~/.config/systemd/user/nectere-sup.service` |
| [`com.nectere.supervisor.plist.tmpl`](com.nectere.supervisor.plist.tmpl) | macOS `launchd` user agent (`KeepAlive`, `ThrottleInterval`, `ExitTimeOut=210`) | `~/Library/LaunchAgents/com.nectere.supervisor.plist` |
| [`sidecar.supervised.json.tmpl`](sidecar.supervised.json.tmpl) | Uniform-probation Antigravity sidecar manifest launching `./nectere-sup` | `sidecars/dag_runner/sidecar.json` |
| [`README.md`](README.md) | End-to-end release, rollout, rollback verification, and observability runbook | — |

### Template Parameters

All `.tmpl` files use standard Go `text/template` fields (`{{.Field}}`). Because neither `systemd` (`Environment=` / `EnvironmentFile=`) nor macOS `launchd` (`plist`) nor Antigravity (`sidecar.json`) performs shell `$HOME` or `${VAR}` expansion inside rendered field values, render concrete paths (or `%h` / `%H` systemd specifiers on Linux `systemd --user` only):

| Parameter | Default / Recommended Value | Applies To |
| --- | --- | --- |
| `SupervisorBin` | `%h/.local/bin/nectere-sup` (`service`) / concrete `<home>/.local/bin/nectere-sup` (`plist`) | `service`, `plist` |
| `Host` | `auto` (`antigravity` \| `codex` \| `cursor`) | `service`, `plist` |
| `PluginRoot` | `%h/.gemini/config/plugins/nectere` (`service`) / concrete `<home>/.gemini/config/plugins/nectere` (`plist`) | `service`, `plist` |
| `DataDir` | `%h/.local/share/nectere` (`service`) / concrete `<home>/Library/Application Support/nectere` (`plist`) | `service`, `plist` |
| `ReleasesDir` | `%h/.local/share/nectere/releases` (`service`) / concrete `<home>/Library/Application Support/nectere/releases` (`plist`) | `service`, `plist` |
| `FallbackRunner` | `%h/.gemini/config/plugins/nectere/sidecars/dag_runner/dag-runner` (`service`) / concrete `<home>/.gemini/config/plugins/nectere/sidecars/dag_runner/dag-runner` (`plist`) | `service`, `plist` |
| `EnvFile` | `%h/.config/nectere/fleet.env` | `service` |
| `Label` | `com.nectere.supervisor` | `plist` |
| `LogDir` | Concrete `<home>/Library/Logs/nectere` (resolved at render time) | `plist` |
| `ThrottleInterval` | `5` (seconds) | `plist` |
| `RestartSec` | `2s` | `service` |
| `Channel` | `stable` (`stable` \| `canary`) | `service`, `plist`, `sidecar` |
| `ReleaseSources` / `ReleaseSource` | Comma-separated or single URI (`gs://...`, `https://...`, `file:///...`) | `service`, `plist`, `sidecar` |
| `ReleaseRootPubs` / `ReleaseRootPub` | Comma-separated or single 64-hex Ed25519 pubkey or `file:<path>` | `service`, `plist`, `sidecar` |
| `RolloutMode` | `graceful_then_requeue` (`graceful_then_requeue` \| `opportunistic_idle` \| `fast_requeue`) | `service`, `plist`, `sidecar` |
| `DrainTimeout` | `180s` (paired with `TimeoutStopSec=210s` / `ExitTimeOut=210`) | `service`, `plist`, `sidecar` |
| `StartupTimeout` | `15s` | `service`, `plist`, `sidecar` |
| `MinStable` | `30s` (uniform probation window before clearing probation & promoting `lkg`) | `service`, `plist`, `sidecar` |
| `PollInterval` | `5m` (jittered) | `service`, `plist`, `sidecar` |
| `MaxRestarts` | `4` | `service`, `plist`, `sidecar` |
| `RestartWindow` | `120s` | `service`, `plist`, `sidecar` |
| `HostLabel` | `%H` (`service`) or concrete short hostname from `hostname -s` (`plist`, `sidecar`) used in `fnv32a(host_label) % 100` | `service`, `plist`, `sidecar` |
| `HostRole` | `worker` (`worker` \| `edge`; `edge` joins canary waves) | `service`, `plist`, `sidecar` |
| `WebPort` | `0` (pinned across child restarts; Antigravity sets `ANTIGRAVITY_SIDECAR_WEB_PORT`) | `service`, `plist` |

> **Path-expansion note:** Never pass literal `$HOME`, `~`, `${NECTERE_DATA_DIR}`, or `${PLUGIN_ROOT}` inside rendered template values. `systemd` expands `%h`/`%H` in unit directives (not `${VAR}` inside `Environment="..."`, and not `%h` inside `EnvironmentFile=`), while `launchd` `.plist` and `sidecar.json` require fully resolved absolute paths and hostnames (expand `"$HOME"` and `"$(hostname -s)"` when rendering the templates).

---

## End-to-End Release & Rollout Pipeline

```text
1. keygen ──> 2. build-once multi-arch pack/sign ──> 3. GCS/HTTPS publish (+ OpReleaseAnnounce)
                                                               │
6. canary rollback verification & observability <── 5. staggered autonomous fleet rollout <── 4. host install
```

### 1. Offline Ed25519 Key Generation (`nectere-rel keygen`)

Generate an offline Ed25519 signing keypair once per release root authority:

```bash
mkdir -p "$HOME/.config/nectere/keys"
chmod 700 "$HOME/.config/nectere/keys"
nectere-rel keygen \
  --out-priv "$HOME/.config/nectere/keys/release-root.key" \
  --out-pub  "$HOME/.config/nectere/keys/release-root.pub"
chmod 600 "$HOME/.config/nectere/keys/release-root.key"
```

- **Domain separation:** Manifest signatures sign `nectere/release-manifest/v1\x00<canonical_json>`. Comlink announcements sign `nectere/release-announce/v1\x00<canonical_json>`.
- **Custody:** Keep `release-root.key` in offline/CI secret storage; distribute only the public key hex string (or `file:<path>`) to fleet nodes via `--root-pub` / `NECTERE_RELEASE_ROOT_PUBS`.
- **Zero-downtime rotation:** Pass comma-separated trusted root keys (`NECTERE_RELEASE_ROOT_PUBS="<old_pub>,<new_pub>"`) across the fleet before signing manifests with `<new_pub>`.

---

### 2. Build-Once Multi-Arch Pack & Sign (`nectere-rel pack` / `sign` / `verify`)

Compile static `CGO_ENABLED=0` binaries once per `(os, arch)` from a clean tagged commit, pack each platform bundle (`nectere-<version>-<os>-<arch>.tar.gz`), accumulate them into a single canonical `release-manifest.json` (`schema: 1`), and sign offline:

```bash
VERSION="v1.3.0"
CHANNEL="canary"
GIT_SHA="$(git rev-parse --short=12 HEAD)"
BASE_URL="https://storage.googleapis.com/your-nectere-releases-bucket/nectere/${CHANNEL}"
DIST_OUT="./dist/fleet-${VERSION}"
MANIFEST="${DIST_OUT}/release-manifest.json"
mkdir -p "${DIST_OUT}"

# Build the release tool for the build host:
go build -o "${DIST_OUT}/nectere-rel" ./cmd/nectere-rel

for plat in linux/amd64 linux/arm64 darwin/amd64 darwin/arm64; do
  os="${plat%/*}"
  arch="${plat#*/}"
  bin_dir="${DIST_OUT}/bin-${os}-${arch}"
  tar_name="nectere-${VERSION}-${os}-${arch}.tar.gz"
  mkdir -p "${bin_dir}"

  CGO_ENABLED=0 GOOS="${os}" GOARCH="${arch}" go build -trimpath -ldflags="-s -w" -o "${bin_dir}/dag-runner" ./cmd/dag-runner
  CGO_ENABLED=0 GOOS="${os}" GOARCH="${arch}" go build -trimpath -ldflags="-s -w" -o "${bin_dir}/dag-ctl" ./cmd/dag-ctl
  CGO_ENABLED=0 GOOS="${os}" GOARCH="${arch}" go build -trimpath -ldflags="-s -w" -o "${bin_dir}/nectere-sup" ./cmd/nectere-sup
  CGO_ENABLED=0 GOOS="${os}" GOARCH="${arch}" go build -trimpath -ldflags="-s -w" -o "${bin_dir}/nectere-mcp" ./cmd/nectere-mcp
  CGO_ENABLED=0 GOOS="${os}" GOARCH="${arch}" go build -trimpath -ldflags="-s -w" -o "${bin_dir}/nectere-hook" ./cmd/nectere-hook
  CGO_ENABLED=0 GOOS="${os}" GOARCH="${arch}" go build -trimpath -ldflags="-s -w" -o "${bin_dir}/nectere-ext" ./cmd/nectere-ext
  CGO_ENABLED=0 GOOS="${os}" GOARCH="${arch}" go build -trimpath -ldflags="-s -w" -o "${bin_dir}/nectere-exec" ./cmd/nectere-exec
  # Legacy standalone compatibility wrappers (built-in descriptors launch via bin/nectere-exec --role <canonical>):
  for b in nectere-proof-verifier nectere-budget-treasurer nectere-liveness-detector nectere-actuator nectere-mesh-broker nectere-event-sentinel; do
    CGO_ENABLED=0 GOOS="${os}" GOARCH="${arch}" go build -trimpath -ldflags="-s -w" -o "${bin_dir}/${b}" "./cmd/${b}"
  done

  "${DIST_OUT}/nectere-rel" pack \
    --version "${VERSION}" \
    --channel "${CHANNEL}" \
    --git-sha "${GIT_SHA}" \
    --platform "${plat}" \
    --bin-dir "${bin_dir}" \
    --out-tar "${DIST_OUT}/${tar_name}" \
    --url "${BASE_URL}/${tar_name}" \
    --manifest "${MANIFEST}" \
    --mode graceful_then_requeue \
    --drain-timeout-sec 180 \
    --waves 1,25,50,100 \
    --soak-seconds 300
done

"${DIST_OUT}/nectere-rel" sign \
  --manifest "${MANIFEST}" \
  --key "$HOME/.config/nectere/keys/release-root.key" \
  --out-sig "${MANIFEST}.sig"

# Verify manifest signature, SHA-256 checksums, and per-binary hashes before publishing:
for plat in linux/amd64 linux/arm64 darwin/amd64 darwin/arm64; do
  os="${plat%/*}"
  arch="${plat#*/}"
  "${DIST_OUT}/nectere-rel" verify \
    --manifest "${MANIFEST}" \
    --sig "${MANIFEST}.sig" \
    --pub "$HOME/.config/nectere/keys/release-root.pub" \
    --tarball "${DIST_OUT}/nectere-${VERSION}-${os}-${arch}.tar.gz" \
    --platform "${plat}"
done

"${DIST_OUT}/nectere-rel" inspect --manifest "${MANIFEST}"
```

Notes:
- Built-in executable agent descriptors invoke `bin/nectere-exec --role <canonical>` over `ndjson` (including `bin/nectere-exec --role liveness-detector`), while the six in-tree standalone `nectere-*` wrapper binaries remain bundled for legacy compatibility. Signed extension helpers (`zero-token-gate-witness` -> `bin/nectere-gate-witness` and `throughput-pacer-daemon` -> `bin/nectere-pacer`) are standalone verified binaries staged from `extensions.lock.json` via `nectere-ext stage --root . --out <plugin-root> --target "${plat}"`, not built from `./cmd/`.
- Keep `dag-runner --state-compatibility` compatible with any pinned rollback floor (`NECTERE_ROLLBACK_GUARD_BINARY` / `NECTERE_ROLLBACK_GUARD_SHA256`) when operation journaling is enabled; `Manifest.MinProtoV` lets releases enforce minimum compatible protocol versions (`ErrUnsupportedProtocol`).
- Never use symlinks or path traversal inside tarballs; `internal/release` enforces `CleanSafeRelPath` and verifies both archive SHA-256 and per-binary SHA-256 digests prior to staging.

---

### 3. GCS / HTTPS Publish & Comlink `OpReleaseAnnounce`

Release sources follow the channel-scoped index convention:
- Primary path: `<base>/<channel>/release-manifest.json` + `<base>/<channel>/release-manifest.json.sig`
- Root fallback (single-channel mirrors): `<base>/release-manifest.json` + `<base>/release-manifest.json.sig`

#### Upload to GCS (and HTTPS mirror)

Upload immutable versioned tarballs first, then publish `release-manifest.json` and `release-manifest.json.sig` with `no-cache` headers so pullers immediately observe updates:

```bash
BUCKET_BASE="gs://your-nectere-releases-bucket/nectere/${CHANNEL}"

# 1. Immutable tarballs (long-lived cache)
gcloud storage cp \
  --cache-control="public, max-age=31536000, immutable" \
  "${DIST_OUT}/nectere-${VERSION}-"*.tar.gz \
  "${BUCKET_BASE}/"

# 2. Mutable channel index + detached signature (uncached)
gcloud storage cp \
  --cache-control="no-cache, max-age=0" \
  "${MANIFEST}" "${MANIFEST}.sig" \
  "${BUCKET_BASE}/"
```

Supported source URI schemes in `--source` / `NECTERE_RELEASE_SOURCES`:
- `https://...` (HTTPS origin/CDN)
- `gs://bucket/prefix` (GCS bucket/prefix)
- `file:///path` or `/path` (local filesystem / air-gapped NFS mirror)

#### Fast Push Wake via Comlink `OpReleaseAnnounce`

To avoid waiting up to `NECTERE_RELEASE_POLL_INTERVAL` (`5m` default), broadcast a compact signed `ReleaseAnnouncement` (`op: "release_announce"`, `< 2048` bytes) over Comlink. Note that unlike `release-manifest.json` (which nests `waves`, `soak_seconds`, `mode`, and `drain_timeout_sec` under `"rollout"`), the wire `ReleaseAnnouncement` frame keeps those rollout fields flat at top level alongside required `"built_at"`:

```json
{
  "op": "release_announce",
  "schema": 1,
  "version": "v1.3.0",
  "channel": "canary",
  "git_sha": "abcdef012345",
  "manifest_url": "https://storage.googleapis.com/your-nectere-releases-bucket/nectere/canary/release-manifest.json",
  "manifest_sha256": "<64-hex-canonical-manifest-sha256>",
  "built_at": "2026-12-12T00:00:00Z",
  "waves": [1, 25, 50, 100],
  "soak_seconds": 300,
  "mode": "graceful_then_requeue",
  "drain_timeout_sec": 180,
  "key_id": "<16-hex-key-id>",
  "signature": "<base64-ed25519-sig>"
}
```

When a peer receives `OpReleaseAnnounce`, it enforces the `< 2 KiB` frame cap, verifies the `nectere/release-announce/v1` Ed25519 signature against `NECTERE_RELEASE_ROOT_PUBS`, checks channel & monotonic version floor (`CheckMonotonicUpgrade`), and wakes the supervisor's puller immediately. Peers still fetch and verify the full `release-manifest.json` + `.sig` + archive SHA-256 before staging.

You can also trigger an immediate pull locally via `SIGHUP` (without stopping `dag-runner`).

---

### 4. Host Installation & Local `NECTERE_RELEASES_DIR` Layout

#### Local Staged Directory Layout

`nectere-sup` maintains immutable release versions under `NECTERE_RELEASES_DIR` (default `${NECTERE_DATA_DIR}/releases`):

```text
${NECTERE_RELEASES_DIR}/
  versions/
    v1.2.9/          # immutable extracted bundle (0555 binaries)
    v1.3.0/          # immutable extracted bundle (0555 binaries)
  staging/
    v1.3.0.tmp-4812/ # atomic extraction temp dir (cleaned on success/abort)
  current -> versions/v1.3.0   # updated atomically via temp symlink + os.Rename
  lkg     -> versions/v1.2.9   # last-known-good version after probation clears
  state.json                   # {current, lkg, probation, bad_versions, rollback_count, updated_at}
```

Invariant: **never** place release symlinks inside `active_convs/` or `active_workspaces/`; mutable runtime files (`runtime.json`, `child_procs.db`, logs, vaults) remain in `NECTERE_DATA_DIR`.

#### A. Linux (`systemd --user`)

1. Create `~/.config/nectere/fleet.env` (`0600`) for node-specific overrides:

   ```ini
   # ~/.config/nectere/fleet.env
   NECTERE_HOST=auto
   NECTERE_RELEASE_CHANNEL=stable
   NECTERE_RELEASE_SOURCES=https://storage.googleapis.com/your-nectere-releases-bucket/nectere
   NECTERE_RELEASE_ROOT_PUBS=<64-hex-ed25519-pubkey>
   NECTERE_ROLLOUT_MODE=graceful_then_requeue
   NECTERE_DRAIN_TIMEOUT=180s
   NECTERE_SUP_MIN_STABLE=30s
   NECTERE_HOST_ROLE=worker
   ```

2. Render `deploy/fleet/nectere-sup.service.tmpl` to `~/.config/systemd/user/nectere-sup.service` (using `%h/...` or resolved absolute paths for `SupervisorBin`, `PluginRoot`, `DataDir`, `ReleasesDir`, `FallbackRunner`, and `EnvFile` — never `${VAR}` or `$HOME`), then enable and start:

   ```bash
   mkdir -p "$HOME/.config/systemd/user" "$HOME/.local/share/nectere/releases"
   # Render nectere-sup.service.tmpl -> ~/.config/systemd/user/nectere-sup.service
   # Note: if overriding NECTERE_DATA_DIR/NECTERE_RELEASES_DIR/PLUGIN_ROOT/NECTERE_DAG_RUNNER
   # in fleet.env, write literal absolute paths (systemd EnvironmentFile does not expand %h or $HOME).
   systemctl --user daemon-reload
   systemctl --user enable --now nectere-sup.service
   # Keep user supervisor alive across SSH disconnects / reboots:
   loginctl enable-linger "$USER"
   ```

3. Key lifecycle behaviors:
   - `KillMode=mixed` sends `SIGTERM` only to `nectere-sup`, preserving the full `180s` drain grace for `dag-runner` to finish or checkpoint active swarms and flush SQLite WAL before shutdown.
   - `TimeoutStopSec=210s` provides `180s` drain + `30s` shutdown buffer before `systemd` sends `SIGKILL` to remaining cgroup processes.
   - `systemctl --user reload nectere-sup.service` sends `SIGHUP` to trigger an immediate release pull.
   - Avoid `NoNewPrivileges=yes` or `RestrictNamespaces=yes` in user units when running Linux `leaseworker` sandboxes (`systemd-run` + `bwrap`).

#### B. macOS (`launchd`)

1. Render `deploy/fleet/com.nectere.supervisor.plist.tmpl` to `~/Library/LaunchAgents/com.nectere.supervisor.plist` with `"$HOME"` and `"$(hostname -s)"` expanded to concrete absolute paths and hostname (because `launchd` does not expand `$HOME`, `~`, `%h`, `%H`, or `${VAR}`), validate with `plutil`, and bootstrap:

   ```bash
   mkdir -p "$HOME/Library/LaunchAgents" "$HOME/Library/Logs/nectere" "$HOME/Library/Application Support/nectere/releases"
   # Render com.nectere.supervisor.plist.tmpl with concrete paths derived from "$HOME"
   # (e.g. SupervisorBin="$HOME/.local/bin/nectere-sup", DataDir="$HOME/Library/Application Support/nectere",
   # ReleasesDir="$HOME/Library/Application Support/nectere/releases", LogDir="$HOME/Library/Logs/nectere",
   # HostLabel="$(hostname -s)") -> "$HOME/Library/LaunchAgents/com.nectere.supervisor.plist"
   plutil -lint "$HOME/Library/LaunchAgents/com.nectere.supervisor.plist"
   launchctl bootstrap "gui/$(id -u)" "$HOME/Library/LaunchAgents/com.nectere.supervisor.plist"
   ```

2. Key lifecycle behaviors:
   - `KeepAlive=true` + `ThrottleInterval` keep `nectere-sup` continuously supervised without crash-looping.
   - `ExitTimeOut=210` gives `nectere-sup` `180s` drain grace plus `30s` shutdown buffer on `launchctl bootout` before `launchd` escalates to `SIGKILL`.
   - `launchctl kill SIGHUP "gui/$(id -u)/com.nectere.supervisor"` triggers an immediate release check.

#### C. Antigravity Uniform-Probation Sidecar (`sidecar.supervised.json.tmpl`)

To run `nectere-sup` directly as the Antigravity plugin sidecar with uniform probation:

1. Place `nectere-sup` next to `dag-runner` in `sidecars/dag_runner/nectere-sup` (`chmod 0755`).
2. Render `deploy/fleet/sidecar.supervised.json.tmpl` to `sidecars/dag_runner/sidecar.json` inside your installed plugin directory (`~/.gemini/config/plugins/nectere/sidecars/dag_runner/sidecar.json`).
3. Uniform probation guarantees:
   - `./nectere-sup` starts `./dag-runner` (`--runner ./dag-runner` fallback before the first staged pull), preserves Antigravity's `ANTIGRAVITY_SIDECAR_WEB_PORT` across restarts, and enforces the exact same `--startup-timeout 15s`, `--min-stable 30s`, `--max-restarts 4` in `--restart-window 120s`, and `--drain-timeout 180s` contract as standalone `systemd`/`launchd` hosts.
   - Keep `"allows_user_interactions": true`, `"hide_floating_composer": true` on `SIDECAR_UI_ENTRYPOINT_AUX_PANE`, and zero sandbox bypass flags. If Antigravity network sandboxing is enabled on your host, list only explicit hostnames (for example `"allowed_http_hosts": ["storage.googleapis.com"]` — never `*`, `://`, or `localhost`).

---

### 5. Staggered Autonomous Fleet Rollout

Rollout progression operates autonomously on each supervisor using signed manifest `rollout` policy and Comlink fleet telemetry:

1. **Canary / Edge First:** Hosts configured with `--channel=canary` (`NECTERE_RELEASE_CHANNEL=canary`), `--host-role=edge` (`NECTERE_RELEASE_CANARY=1`), or a `canary` tag map to cohort bucket `0` (`is_canary=true`) and qualify immediately.
2. **Deterministic Cohort Waves:** Every non-canary host hashes its `host_label` deterministically (`fnv32a(host_label) % 100`) into percentile buckets `0..99`. A host joins wave `W` once `bucket < W` and the previous wave's `soak_seconds` (`DefaultSoakSeconds = 300`, configured via `--soak-seconds 300`) has elapsed without safety halts. The standard staggered wave schedule is `DefaultRolloutWaves = [1, 25, 50, 100]` (`DefaultRolloutPolicy()` in `internal/release/manifest.go`; `RolloutController` falls back to `cfg.DefaultWaves` or `[100]` if both policy and default wave slices are empty).
3. **Drain & Requeue Modes (`--rollout-mode` / `NECTERE_ROLLOUT_MODE`):**
   - `graceful_then_requeue` *(default)*: invokes `POST /api/daemon/drain` and drains in-flight tasks/swarms up to `--drain-timeout` (`180s`), checkpoints durable state, swaps `current`, and restarts `dag-runner` cleanly on the pinned port; any remaining tasks after `180s` are requeued cleanly.
   - `opportunistic_idle`: waits until active swarm/run count reaches zero before swapping.
   - `fast_requeue`: immediately triggers graceful task checkpoint/requeue and swaps binaries (best for `canary`/`edge` fast iteration).
4. **Fleet Safety Gates (Fail-Closed):**
   - **Quorum floor:** Wave advancement halts unless online, non-draining fleet peers maintain `>= ceil(50%)` quorum.
   - **Automatic rollout freeze:** If *any* peer reports `rollback_count > 0` in `state.json` / Comlink capacity telemetry, downstream waves freeze automatically until operators resolve the bad version and publish a fixed release.

---

### 6. Canary Rollback Verification & Observability

#### Uniform Probation & Automatic LKG Rollback Flow

```text
pull & verify sig/sha256 -> extract staging/<ver>.tmp-<pid> -> promote versions/<ver>
   -> atomic rename current -> versions/<ver> -> state.json{probation: {version: "<ver>", ...}}
   -> start dag-runner (pinned port, heartbeat pipe)
      ├── passes startup-timeout (15s) & survives min-stable (30s)
      │     └── clear probation, update lkg -> versions/<ver>
      └── crashes / fails /api/health / hits max-restarts (4 in 120s)
            └── record <ver> in bad_versions, increment rollback_count,
                atomic revert current -> lkg, restart dag-runner on lkg,
                propagate rollback_count > 0 to freeze fleet waves
```

#### Canary Rollback Verification Drill

Before promoting a release across `25%` / `50%` / `100%` waves, verify the rollback safety net on a `canary` / `edge` host:

1. Confirm a known-good baseline is active (`state.json` shows `"current": "v1.3.0"`, `"lkg": "v1.3.0"`, no active `"probation"` object, and `"rollback_count": 0`).
2. Pack and sign a test candidate (`v1.3.1-rc.bad`) whose `dag-runner` exits non-zero (or fails `/api/health`) within `10s` (`< --min-stable=30s`), and publish it to the `canary` channel.
3. Trigger pull (`systemctl --user reload nectere-sup` or `launchctl kill SIGHUP ...` or `OpReleaseAnnounce`).
4. Verify automatic rollback completes:
   - `NECTERE_RELEASES_DIR/state.json` records `"v1.3.1-rc.bad"` in `"bad_versions"` (`{version, reason, quarantined_at}`), increments `"rollback_count"`, clears `"probation"`, and points `"current"` back to `"v1.3.0"`.
   - `readlink "${NECTERE_RELEASES_DIR}/current"` matches `versions/v1.3.0` (`lkg`).
   - `dag-runner` resumes serving on the **same pinned loopback port** (`runtime.json`), and `dag-ctl health` returns `status: "ok"`.
   - Fleet rollout controller observes `rollback_count > 0` and freezes subsequent waves.

#### Observability & Diagnostics

- **Supervisor release state (`state.json`):**
  ```bash
  cat "${NECTERE_RELEASES_DIR}/state.json"
  # Inspect: current, lkg, probation, bad_versions, rollback_count, updated_at
  readlink -f "${NECTERE_RELEASES_DIR}/current" "${NECTERE_RELEASES_DIR}/lkg"
  ```
- **Child runtime markers:** Supervised `dag-runner` processes inherit `NECTERE_SUPERVISED=1`, `NECTERE_SUP_PID`, `NECTERE_SUP_BOOT_GEN`, and `NECTERE_SUP_HEARTBEAT_FD`.
- **Health, telemetry & memory endpoints (loopback authenticated with `X-Sidecar-Token`):**
  - `dag-ctl health` (`GET /api/health` — `status`, `uptime_seconds`, `active_swarms`, `active_runs`, `ls_connected`)
  - `GET /api/telemetry` and `GET /api/debug/memory`
  - `dag-ctl daemon status --json`
- **Service logs:**
  - Linux: `systemctl --user status nectere-sup.service` and `journalctl --user -u nectere-sup -f`
  - macOS: `launchctl print "gui/$(id -u)/com.nectere.supervisor"` and `tail -f "$HOME/Library/Logs/nectere/nectere-sup.stdout.log" "$HOME/Library/Logs/nectere/nectere-sup.stderr.log"`
- **Public OSS hygiene check (run after any template or runbook edit):**
  ```bash
  GOCACHE=$HOME/.cache/go-build go test -count=1 ./internal/schema -run TestNoInternalLeaks
  ```
