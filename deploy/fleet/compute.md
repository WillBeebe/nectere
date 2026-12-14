# A paired compute provider

Each host runs one authority inside its Nectere daemon. A local harness uses
`nectere-compute` over a private Unix socket. Both directions use an answered,
authenticated Comlink circuit. The only executable work is a locally installed
recipe. The peer may request the recipe by digest and cannot supply a command,
workspace or arbitrary file transfer. This profile reserves one entire slot.

## Install

Use [Comlink v1.2.0](https://github.com/WillBeebe/comlink/releases/tag/v1.2.0)
or a compatible client with `policy-show`. Install the verified handset as
`$bin/comlink` or build it with `go build -o "$bin/comlink" ./cmd/comlink`
in the unified Comlink checkout after setting the paths below. From Nectere,
build the matching daemon and CLI.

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
If a service such as Ada already owns the handset, run
`comlink setup --state "$base/handset"` and register a dedicated handset
using that state directory. Set `NECTERE_COMLINK_STATE` and `handset`
to the dedicated path. Pin the new number at the other endpoint and leave
the shared service's policy intact. Make a backup of the
current server policy with `comlink policy-show --state "$handset"` before
adding just the counterpart's number to its allowed list. Preserve blocked
contacts, existing contacts, incoming settings and the unknown-caller policy.
Apply with `comlink policy --state "$handset" --policy "$updated"`.
Reconnect the handsets to pick up the change.

Generate each host's keys once. On Linux use
`nectere-compute keygen linux "$base/credential" > public.json`.
On macOS choose a unique label with `label="keychain:$(openssl rand -hex 16)"`
and use `nectere-compute keygen mac "$label" > public.json`. Use the resulting
credential path or label only on its own host. Private signing keys stay in
a systemd user credential or the login Keychain. Use
`nectere-compute daemon-id "$data/comlink_daemon.key"` for the daemon pin.
It initializes the key only if absent. The path must match the daemon's actual
data directory. Exchange the public JSON, daemon ID and enrolled handset number
over an authenticated channel.

Create a mode 0600 provider.json on each side. This example uses Linux.
Replace `/srv/nectere-compute` with the absolute path of `$base` and the peer fields with the other host's number, ID and full public JSON.
For the Mac use its own machine ID, the Keychain label and `cooperative`.
Use an absolute canonical workspace with an existing writable `out` directory.

```json
{
  "dir": "/srv/nectere-compute/state",
  "credential": "/srv/nectere-compute/credential",
  "machine": {"id":"linux","cpu_milli":1000,"memory_mib":1024},
  "peer": "PEER_HANDSET_NUMBER",
  "daemon_id": "PEER_DAEMON_ID",
  "pins": {"party": {}, "grant": "PEER_GRANT_KEY", "builder": {}},
  "enabled": false,
  "profile": {
    "name": "compile-object-v1",
    "isolation": "linux-isolated",
    "max_charge": 0,
    "outputs": ["out/exchange.o"],
    "spec": {
      "workspace": "/srv/nectere-compute/workspace",
      "command": ["/bin/sh","-ec","echo 'int exchange(void) { return 42; }' | /usr/bin/clang -x c -c -o out/exchange.o -"],
      "write_dirs": ["out"],
      "cpu_percent": 100,
      "memory_bytes": 1073741824,
      "timeout_seconds": 120
    }
  }
}
```

Use only trusted, deterministic recipes that overwrite every declared output
on success. Linux requires an unprivileged systemd user session, cgroup v2 with
delegated controllers and bubblewrap. Before serving, the worker runs a real
mount and resource probe. The cooperative Mac probes a no-fork sandbox policy and uses process
tracking, cancellation and a deadline. Its CPU and RAM limits are admission
accounting. Only use it for trusted, single-process recipes. For example, use
the absolute path returned by `xcrun --find clang` and a shell builtin to write
the input, then replace the shell with the compiler using
`exec /absolute/path/to/clang -cc1 -emit-obj -o out/exchange.o out/input.c`.
Pipelines and commands spawning children fail on this profile. The local
no-fork restriction does not isolate files, network or memory. Keep the combined signed envelope within 12 KiB, including
file bytes, attestations and graph metadata.

## Pair and enable

Set `NECTERE_COMLINK_HANDSET` to the new client, `NECTERE_COMLINK_STATE`
to the enrolled state and `NECTERE_COMPUTE_CONFIG` to the absolute config
path in the daemon environment. Keep the current host, plugin and data paths.
Use the fleet user service on Linux and a launch agent for an always-on Mac
session. Keep a single owner of each enrollment. Do not add the compute peer
to the normal task or workspace dispatch policies. The compute configuration
creates a pinned circuit with a restricted operation set. Both clients opt in
to Unix-second agreement heights, so synchronize clocks.

1. Start both with `enabled` false. Run `nectere-compute paired` at both ends.
   Both must return true. Each checks a signed challenge initiated in both
   directions on the same answered call. A new call invalidates previous proofs.
2. Set `enabled` true and restart the services. Check `nectere-compute availability`
   for the remote provider, isolation, free CPU, memory and quote expiry.
   A disconnected peer or an expired quote is unavailable. Zero free resources
   means busy. Only a persisted signed grant can authorize a start.
3. Run `nectere-compute job > job.json` on the provider and pass that public
   job to the requester. Use the same bytes for every retry. A fresh invocation
   generates a different request ID. On the requester run the following using
   the request ID and the granted fence returned by reserve.

```sh
nectere-compute reserve < job.json
nectere-compute start "$request_id" "$fence"
nectere-compute status "$request_id"
nectere-compute release "$request_id"
nectere-compute report "$request_id" > report.json
legatus render -out exchange.html report.json
```

Poll status to completion before release unless canceling. The CLI verifies
the provider's decision, both Pactum approvals and the Speculum evidence
with its Vestigium dependencies. Report emits an agent-report/v1 for
successful work. Its project name includes the verified provider ID so a
fleet report can show both hosts. A failed or canceled job has a signed reason in status.
Status and release can still be used when new admissions are turned off.

## Accounting and recovery

CPU grants include no model credits. By default no paid bucket is configured.
For paid work designate exactly one authority across all hosts for each
opaque account and bucket. Set its `quotas` array to entries such as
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
go test -race ./internal/compute ./internal/leaseworker ./internal/comlinkbridge
NECTERE_TEST_LEASE_WORKER=1 NECTERE_COMPUTE_TEST_HANDSET="$bin/comlink" go test -race -count=1 -v ./internal/exchange -run 'TestComputeExchange|TestNativeOfferOnHandsets'
# Run under the Linux service account with clang installed.
NECTERE_TEST_LEASE_WORKER=1 go test -v ./internal/compute ./internal/leaseworker -run 'TestIsolatedBuild|TestLinuxWorker'
```

The recovery tests race two callers, discard the winning reply after commit,
reopen SQLite, replay both grants and denials, expire the lease and reject stale
starts. The two-handset test runs on private local sockets with ephemeral
identities. Verify the paired and availability checks again on the live hosts.
