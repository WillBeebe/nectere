# Paired compute deployment

Each host runs one authority inside its Nectere daemon. A local harness uses
`nectere-compute` over a private Unix socket (`compute.sock`). Both directions
use an answered, authenticated Comlink circuit. In sandboxed compute mode, the
only executable work is a locally installed recipe profile: a peer requests an
approved profile by name and digest and cannot supply a command, shell,
workspace, or arbitrary file transfer.

## Sandboxed recipe exchange vs. dedicated team swarm worker hosts

Choose the trust model that matches the relationship between hosts:

| Model | Use Case | What Peers Can Send | Isolation & Auth |
| --- | --- | --- | --- |
| **Sandboxed recipe exchange** (`nectere-compute`, `peers[]`) | Bilateral or multi-peer compute sharing across semi-trusted or separate-owner hosts | Only pre-approved recipe profile names and signed job offers (`max_charge`, `outputs`, resource bounds) | `cooperative` or `linux-isolated` (`systemd` user cgroup v2 + `bubblewrap`), per-slot `0700` workspaces, pinned `pactum`/`grant`/`builder` keys, `chargeledger` reciprocity limits, isolated from general swarm task dispatch |
| **Dedicated shared team swarm worker host** (`dag-runner` / `transport="comlink"`) | Trusted team or fleet workers executing full Nectere DAG tasks, repo sync, and model-assisted coding | Signed Nexum task dispatches, repo diffs/sync, artifact chunks, and remote swarm RPCs | Explicit `NECTERE_COMLINK_ALLOWED_WORKERS` / `NECTERE_COMLINK_ALLOWED_PARENTS` key-pinned identities, optional host isolation, and optional Comlink client reverse-proxy auth (`--client-cert`, `--client-key`, `--auth-header-file`, `--auth-header-cmd`) |

Keep compute-only `nectere-compute` peers separate from general swarm worker
dispatch (`NECTERE_COMLINK_ALLOWED_PARENTS` / `NECTERE_COMLINK_WORKSPACE_PEERS`)
unless you explicitly intend to run a trusted dedicated team swarm worker host.

## Install

Use [Comlink v1.2.0](https://github.com/WillBeebe/comlink/releases/tag/v1.2.0)
or a compatible client with `policy-show` (and `--client-cert` / `--client-key` /
`--auth-header-file` / `--auth-header-cmd` when connecting through a reverse
proxy). Install the verified handset as `$bin/comlink`, then build the matching
Nectere daemon and CLI:

```sh
umask 077
base="$HOME/.local/share/nectere-compute"
bin="$base/bin"
mkdir -p "$bin" "$base/state" "$base/workspace/out"
go build -o "$bin/" ./cmd/dag-runner ./cmd/dag-ctl ./cmd/nectere-compute ./cmd/nectere-sup
export NECTERE_COMPUTE_CONFIG="$base/provider.json"
```

Keep one private, canonical state directory and a separate canonical workspace.
Reuse an existing Comlink enrollment only if this daemon is its sole owner.
If another service already owns a handset, run
`comlink setup --state "$base/handset"` and register a dedicated handset using
that state directory. Set `NECTERE_COMLINK_STATE` and `handset` to the
dedicated path. Back up the current server policy with
`comlink policy-show --state "$handset"` before adding a peer's number to
`allowed[]`, preserving blocked contacts, existing contacts, incoming settings,
and the unknown-caller policy. Apply with
`comlink policy --state "$handset" --policy "$updated"`, then reconnect the
handsets.

## Initialize, export peer card, and pair (`init`, `export-card`, `pair`)

The onboarding CLI creates canonical `0700` directories, generates compute keys
(systemd user credential on Linux; login Keychain on macOS) and the Comlink
daemon identity (`comlink_daemon.key`) when absent, and writes a `0600`
`provider.json` with `"enabled": false`:

```sh
nectere-compute init \
  --base-dir "$base" \
  --machine-id host-a \
  --cpu-milli 2000 \
  --memory-mib 2048 \
  --max-concurrent 2 \
  --data-dir "$base/data" \
  --profile-name compile-object-v1 \
  --command '["/bin/sh","-ec","echo '\''int exchange(void) { return 42; }'\'' | /usr/bin/clang -x c -c -o out/exchange.o -"]' \
  --outputs out/exchange.o \
  --artifact-dir "$base/artifacts"
```

Export a public-only peer card (`nectere-compute/peer-card/v1`) from each host.
When passing `--handset-file`, `nectere-compute` decodes only the public
`credential.number` field and never reads or exports private signing keys:

```sh
nectere-compute export-card \
  --handset-file "$base/handset/handset.json" \
  --data-dir "$base/data" > host-a.card.json
```

Exchange the public `*.card.json` files over an authenticated channel, then pair
each host (from file path or stdin `-`):

```sh
nectere-compute pair host-b.card.json
```

`pair` validates the card (or `nectere-compute/peer-bundle/v1` bundle), migrates
any legacy single top-level `peer` into `peers[]`, appends the new peer(s)
atomically (`0600`), and prints JSON containing `suggested_comlink_allowlist`
and `suggested_comlink_policy` for updating the handset's Comlink policy.

### Multi-host fleet bundles (`export-bundle`, `pair`, `policy-merge`)

When Operator A runs 4 hosts and Operator B runs 1 host, Operator A exports a
single public `PeerBundle` instead of hand-pairing N*M cards:

```sh
# Operator A: combine 4 exported PeerCard files (or add --config + --handset-file)
nectere-compute export-bundle --operator operator-a \
  host-1.card.json host-2.card.json host-3.card.json host-4.card.json \
  > operator-a.bundle.json

# Operator B: back up current Comlink policy, pair all 4 hosts with asymmetric
# reciprocity (lending 1000 credits, borrowing 100), and merge allowed[] safely
comlink policy-show --state "$base/handset" > "$base/policy.backup.json"
nectere-compute pair \
  --reciprocity-local 1000 --reciprocity-peer 100 \
  --policy-in "$base/policy.backup.json" \
  --policy-out "$base/policy.merged.json" \
  operator-a.bundle.json
comlink policy --state "$base/handset" --policy "$base/policy.merged.json"

# Standalone policy-merge (accepts 128-char numbers, PeerCard, or PeerBundle;
# preserves incoming, blocked, allowed, and never sets allow_unknown=true):
nectere-compute policy-merge \
  --in "$base/policy.backup.json" \
  --out "$base/policy.merged.json" \
  --add operator-a.bundle.json
```

Operator A pairs `host-b.card.json` onto each of its 4 hosts with matching
asymmetric limits (`--reciprocity-local 100 --reciprocity-peer 1000`).

### Dedicated shared-host swarm 50/50 policy (`NECTERE_COMLINK_PEER_POLICIES`)

On a dedicated multi-owner team worker host (keep personal single-user
workstations single-owner without explicit approval), enforce 50/50 slot sharing
and local-owner headroom by setting `NECTERE_ALLOW_CROSS_OWNER_DISPATCH=1` and
`NECTERE_COMLINK_PEER_POLICIES` to a `0600` non-symlink JSON file:

```json
{
  "schema": "nectere/peer-policies/v1",
  "local_reserved_fraction": 0.5,
  "peers": {
    "PARTNER_128_CHAR_COMLINK_NUMBER": {
      "label": "partner-operator",
      "cross_owner": true,
      "max_slot_fraction": 0.5,
      "max_policy": "bounded_research",
      "allowed_repos": ["nectere-repo-fp/v1:0123456789abcdef"],
      "allow_child_swarms": false
    }
  }
}
```

Manual `keygen` / `daemon-id` remains supported for scripted provisioning:
- Linux: `nectere-compute keygen linux "$base/credential" > public.json`
- macOS: `label="keychain:$(openssl rand -hex 16)" && nectere-compute keygen mac "$label" > public.json`
- Daemon key pin: `nectere-compute daemon-id "$data/comlink_daemon.key"`

## Multi-peer (`peers[]`), multi-profile, multi-slot, detached outputs, and reciprocity

Modern configurations replace top-level `peer`/`daemon_id`/`pins` and single
`profile` with `peers[]`, `profiles[]`, `max_concurrent`, `workspace_root`,
`artifact_dir`, and `default_reciprocity` (legacy single-peer and single-profile
configs remain backward-compatible):

```json
{
  "dir": "/srv/nectere-compute/state",
  "credential": "/srv/nectere-compute/credential",
  "machine": {"id": "linux-a", "cpu_milli": 4000, "memory_mib": 4096},
  "workspace_root": "/srv/nectere-compute/workspaces",
  "max_concurrent": 2,
  "artifact_dir": "/srv/nectere-compute/artifacts",
  "max_artifact_bytes": 67108864,
  "default_reciprocity": {"local_credit_limit": 200, "peer_credit_limit": 200, "resource": "compute"},
  "profiles": [
    {
      "name": "compile-object-v1",
      "isolation": "linux-isolated",
      "max_charge": 0,
      "outputs": ["out/exchange.o"],
      "spec": {
        "workspace": "/srv/nectere-compute/workspace",
        "command": ["/bin/sh", "-ec", "echo 'int exchange(void) { return 42; }' | /usr/bin/clang -x c -c -o out/exchange.o -"],
        "write_dirs": ["out"],
        "cpu_percent": 100,
        "memory_bytes": 1073741824,
        "timeout_seconds": 120
      }
    },
    {
      "name": "heavy-batch",
      "isolation": "linux-isolated",
      "max_charge": 25,
      "outputs": ["out/bundle.bin"],
      "spec": {
        "workspace": "/srv/nectere-compute/workspace-heavy",
        "command": ["/usr/local/bin/render-bundle", "--out", "out/bundle.bin"],
        "write_dirs": ["out"],
        "cpu_percent": 200,
        "memory_bytes": 2147483648,
        "timeout_seconds": 300
      }
    }
  ],
  "peers": [
    {
      "peer": "PEER_HANDSET_NUMBER",
      "daemon_id": "PEER_DAEMON_ID",
      "pins": {"party": {}, "grant": "PEER_GRANT_KEY", "builder": {}},
      "reciprocity": {"local_credit_limit": 500, "peer_credit_limit": 500, "resource": "compute"}
    }
  ],
  "enabled": false
}
```

Key configuration rules:
- **Uniform isolation & slot isolation**: Every profile in `profiles[]` must share the same `isolation` mode (`linux-isolated` or `cooperative`). When `max_concurrent > 1`, `workspace_root` is required and each running slot receives an isolated `0700` `O_NOFOLLOW` workspace seeded from the profile workspace and cleaned up after release.
- **Detached chunked / Portus outputs (> 12 KiB)**: When `artifact_dir` is set (and separate from `dir` and `workspace_root`), outputs that exceed the `12 KiB` inline wire limit are automatically staged content-addressed (`<artifact_dir>/<sha256>`) up to `max_artifact_bytes` (default `64 MiB`). The provider returns a signed `nectere-compute/evidence-detached/v1` manifest (`<= 12 KiB`), and the requester pulls bounded `24 KiB` chunks via `fetch_chunk` and assembles them with SHA-256 verification via Portus (`run -out-dir <dir>` or `fetch -out-dir <dir> <request_id>`).
- **Bilateral reciprocity credit limits**: `default_reciprocity` and optional per-peer `reciprocity` configure zero-sum bilateral credit pools on `nexum/chargeledger` (`local_credit_limit` + `peer_credit_limit`). Grants reserve `max_charge` into per-request escrow, settle consumed cost (`<= max_charge`) on release, and verify provider-signed receipts before recording remote settlements. Use `nectere-compute balances` to inspect live balances.
- **`-peer auto` & checkpoint resume pinning**: Passing `-peer auto` to `availability`, `offer`, or `run` (optionally with `-profile <name>`) selects the best online peer with matching profile, free slots/CPU/memory, and sufficient reciprocity credit. `run -peer auto` writes the resolved `provider` into the checkpoint file before reserving so resumed runs pin to that exact same peer.

Use only trusted, deterministic recipes that overwrite every declared output
on success. Linux requires an unprivileged systemd user session, cgroup v2 with
delegated controllers and bubblewrap. Before serving, the worker runs a real
mount and resource probe. `linux-isolated` (`bubblewrap`) bind-mounts `/usr/bin`,
`/usr/lib`, `/usr/lib64`, `/bin`, `/lib`, and `/lib64` read-only—it does **not**
mount `/usr/libexec`. Compiler drivers such as `gcc` that invoke helper binaries
under `/usr/libexec` (for example `/usr/libexec/gcc/.../cc1`) fail inside
`linux-isolated`; prefer self-contained toolchains located under `/usr/bin` /
`/usr/lib` or `CGO_ENABLED=0` static builds, and verify with the isolated worker
probe. The cooperative Mac probes a no-fork sandbox policy and
uses process tracking, cancellation and a deadline. Its CPU and RAM limits are
admission accounting. Only use it for trusted, single-process recipes (for
example `exec /absolute/path/to/clang -cc1 ...` without spawning child
processes).

## Pair and enable

Set `NECTERE_COMLINK_HANDSET` to the new client, `NECTERE_COMLINK_STATE`
to the enrolled state and `NECTERE_COMPUTE_CONFIG` to the absolute config
path in the daemon environment. When running multiple isolated daemon or
dry-run instances on the same host, also set a distinct
`NECTERE_RUNTIME_VERSION_FILE` per instance alongside `NECTERE_COMLINK_STATE`
and `NECTERE_COMPUTE_CONFIG` so runtime version markers do not collide. Keep the
current host, plugin and data paths.
Use the fleet user service on Linux and a launch agent for an always-on Mac
session. Keep a single owner of each enrollment. Both clients opt in to
Unix-second agreement heights, so synchronize clocks.

1. Start both with `enabled` false. Run `nectere-compute paired` at both ends.
   Both must return true (with multi-peer configs, `peers[]` summarizes each
   configured peer). Each checks a signed challenge initiated in both directions
   on the same answered call. A new call invalidates previous proofs.
2. Set `enabled` true and restart the services. Check
   `nectere-compute availability` (or `nectere-compute -peer auto -profile <name> availability`
   and `nectere-compute profiles`) for free slots, CPU, memory, and quote
   expiry. A disconnected peer or an expired quote is unavailable.
3. For automated zero-charge (`max_charge: 0`) execution, run:

```sh
nectere-compute -peer auto -profile compile-object-v1 -out-dir "$base/out" \
  run "$base/requests/job.checkpoint.json" > "$base/requests/report.json"
```

4. For manual inspection or reciprocity-charged jobs (`max_charge > 0`), fetch
   and review an `offer` (or provider-local `job`), then reserve/start/poll:

```sh
nectere-compute -peer host-b -profile heavy-batch offer > job.json
# Review profile, isolation, outputs, max_charge, and deadline before reserving.
nectere-compute reserve < job.json
nectere-compute start "$request_id" "$fence"
nectere-compute status "$request_id"
nectere-compute release "$request_id"
nectere-compute -out-dir "$base/out" fetch "$request_id"
nectere-compute report "$request_id" > report.json
legatus render -out exchange.html report.json
```

Poll status to completion before release unless canceling. The CLI verifies
the provider's decision, both Pactum approvals and the Speculum evidence
with its Vestigium dependencies. Report emits an `agent-report/v1` for
successful work. Its project name includes the verified provider ID so a
fleet report can show both hosts. A failed or canceled job has a signed reason
in status. Status and release remain available when new admissions are turned off.

## Accounting and recovery

CPU and reciprocity grants include no model credits. By default no paid bucket
is configured. For paid token-bucket work designate exactly one authority
across all hosts for each opaque account and bucket. Set its `quotas` array to
entries such as
`{"account":"shared","bucket":"tokens","provider":"linux","allow_grant":true}`.
Set `telemetry_file` to a private file atomically replaced by the local usage
collector. Include an explicit integer `used`, even when zero. Use a JSON array of [Telemetry](../../internal/compute/quota.go)
observations with one entry per provider and window, increasing sequence, UTC observation, expiry and reset
timestamps, limit, used total and immutable usage IDs. Samples expire within
15 minutes. For a paid request add `paid` with account, bucket, reset and units
before signing. Keep all harnesses on the same usage ID for one event. Missing,
expired or inconsistent data blocks new paid reservations. Never include
credentials. Coordinate authority changes at a reset boundary. Independent
SQLite files cannot infer each other's usage or prevent misconfiguration.

On restart the authority checks its inventory and signatures, reconciles
recorded units, and withholds capacity until exit is confirmed. Preserve
the ledger, WAL, worker records, configuration, key material and canonical
state path together. Resolve an uncertain delivery with status or the same
reserve request. Replaying a start is rejected. If worker exit cannot be
verified, inspect the recorded service on Linux with
`systemctl --user status "$unit"` and leave the hold in place.

To pause, disable compute and restart. For rollback drain or release open jobs,
stop the service, restore the previous daemon and handset configuration and
remove only the added peer from the current policy on both sides. Keep state
for reconciliation and audit.

## Verification

```sh
go test -race ./internal/compute ./internal/leaseworker ./internal/comlinkbridge ./internal/exchange ./cmd/nectere-compute
NECTERE_TEST_LEASE_WORKER=1 NECTERE_COMPUTE_TEST_HANDSET="$bin/comlink" go test -race -count=1 -v ./internal/exchange -run 'TestComputeExchange|TestNativeOfferOnHandsets'
# Run under the service account with clang installed.
NECTERE_TEST_LEASE_WORKER=1 go test -v ./internal/compute ./internal/leaseworker -run 'TestIsolatedBuild|TestLinuxWorker'
```

The recovery tests race two callers, discard the winning reply after commit,
reopen SQLite, replay both grants and denials, expire the lease and reject stale
starts. The two-handset test runs on private local sockets with ephemeral
identities. Verify the `paired`, `availability`, `profiles`, and `balances`
checks again on the live hosts.

## Measuring cooperation during a release

The authenticated daemon endpoint `GET /api/telemetry` includes process-local
`usage` counters. Each CLI has its own process. To include both in a release
review, create a private directory outside the checkout and worker workspaces
and set these variables in the provider service and any participating CLI.

```sh
install -d -m 700 "$HOME/.local/share/nectere-compute/usage"
export NECTERE_USAGE_DIR="$HOME/.local/share/nectere-compute/usage"
export NECTERE_USAGE_SCOPE=live
```

Set `NECTERE_USAGE_SCOPE=exercise` for drills on **both** endpoints. The scope
describes the local process. A remote caller cannot choose the provider label.
Unlabelled processes use `unclassified`. Standard Go test binaries always
write `exercise`. A mixed-use provider should use `unclassified` until drills
are separated. Without a directory, only memory counters are collected.
`NECTERE_TELEMETRY_DISABLED=1` disables both paths.

Each optional local `usage.jsonl` line contains only a build revision, scope,
fixed event name and integer increment. No endpoint IDs, file paths, content
or peer labels are recorded. Rotate the file each release. At 8 MiB the
writer stops accepting new records. Check `usage_write_errors` for dropped
writes. A gap in coverage makes traffic estimates incomplete.

```sh
jq -s 'group_by([.build,.scope,.event]) | map({build:.[0].build,scope:.[0].scope,event:.[0].event,total:map(.value)|add})' "$NECTERE_USAGE_DIR/usage.jsonl"
```

- `compute_inline_ok` and `compute_detached_ok` count completed evidence bundles.
  `speculum_outputs` counts their files, `speculum_receipts` their signed receipts
  and `speculum_verified` completed verifications. Inspecting a detached manifest
  alone does not count as a successful fetch.
- Portus events distinguish compute artifact downloads, federated report pulls
  and local publication with `portus_compute_*`, `portus_report_*` and
  `portus_publish_*`. Successful resumptions add to `portus_resumed_ok` and
  `portus_resumed_bytes`. Several files can belong to a single task.
- `testis_*`, `forum_*` and `concordia_*` distinguish successful calls from errors.
  Verification can run at submission and again at acceptance. Count these as
  operations. They are unsuitable as a count of unique decisions.
