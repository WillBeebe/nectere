# Signed compute reservations

Each [Nectere release](https://github.com/WillBeebe/nectere/releases)
includes `bin/nectere-compute`. Run `nectere-compute --version` to check
the installed version before pairing it with the matching daemon.

After [pairing hosts](../../deploy/fleet/compute.md), each local
harness talks to its own Nectere daemon over `compute.sock`. The daemons
exchange signed compute jobs over their answered Comlink circuit. Both need
the native `offer` operation to use the automated path; `job` remains available
for manual provider previews.

## Initialize, export a peer card, and pair (`init`, `export-card`, `pair`)

Bootstrap a private configuration (`0700` directories, local compute keys,
Comlink daemon identity, and `0600` `provider.json` with `"enabled": false`)
without hand-editing keys or pins:

```sh
base="$HOME/.local/share/nectere-compute"
export NECTERE_COMPUTE_CONFIG="$base/provider.json"
export PATH="$base/bin:$PATH"

nectere-compute init \
  --base-dir "$base" \
  --machine-id host-a \
  --cpu-milli 2000 \
  --memory-mib 2048 \
  --max-concurrent 2 \
  --profile-name build \
  --command '["/bin/sh","-ec","echo ok > out/result.txt"]' \
  --outputs out/result.txt \
  --artifact-dir "$base/artifacts"
```

Useful `init` flags: `--base-dir`, `--machine-id`, `--cpu-milli`, `--memory-mib`,
`--max-concurrent`, `--data-dir`, `--profile-name`, `--command`, `--outputs`,
`--artifact-dir`, and `--force` (overwrites `provider.json` while keeping
existing keys).

Export a strictly public-only `nectere-compute/peer-card/v1` JSON document
(never reading or emitting private handset or compute keys):

```sh
nectere-compute export-card \
  --handset-file "$base/handset/handset.json" \
  --data-dir "$base/data" > host-a.card.json
# Or pass --handset-number "<128-char-number>" instead of --handset-file.
```

Import a counterpart's card atomically into `peers[]` (migrating any legacy
single top-level `peer` entry automatically) and inspect the suggested Comlink
policy allowlist entry:

```sh
nectere-compute pair host-b.card.json   # or `pair -` from stdin
# Back up and update Comlink policy with the suggested allowlist entry,
# then set "enabled": true in provider.json and start the daemons.
```

## Multi-host fleet bundles, asymmetric reciprocity, and `policy-merge`

When Operator A has 4 hosts and Operator B has 1 host, Operator A can bundle all
4 public `PeerCard` documents into one `nectere-compute/peer-bundle/v1` JSON
file (or combine local `--config` + `--handset-file` with card files / stdin `-`):

```sh
# Operator A (combines 4 host cards into one public PeerBundle):
nectere-compute export-bundle --operator operator-a \
  host-1.card.json host-2.card.json host-3.card.json host-4.card.json \
  > operator-a.bundle.json

# Operator B (backs up existing Comlink policy, pairs all 4 hosts with
# asymmetric generous-lending reciprocity, and merges allowlist safely):
comlink policy-show --state "$base/handset" > "$base/policy.backup.json"
nectere-compute pair \
  --reciprocity-local 1000 --reciprocity-peer 100 \
  --policy-in "$base/policy.backup.json" \
  --policy-out "$base/policy.merged.json" \
  operator-a.bundle.json
comlink policy --state "$base/handset" --policy "$base/policy.merged.json"

# Or run standalone policy-merge (accepts 128-char numbers, cards, or bundles;
# preserves incoming, blocked, and allowed, and never flips allow_unknown=true):
nectere-compute policy-merge \
  --in "$base/policy.backup.json" \
  --out "$base/policy.merged.json" \
  --add operator-a.bundle.json
```

Operator A then pairs `host-b.card.json` onto each of its 4 hosts with matching
asymmetric limits (`--reciprocity-local 100 --reciprocity-peer 1000`).

### Dedicated shared-host swarm 50/50 quota & sandbox notes

- **50/50 shared-host swarm (`NECTERE_COMLINK_PEER_POLICIES`)**: For dedicated
  multi-owner worker hosts (keep personal workstations single-owner), set
  `NECTERE_ALLOW_CROSS_OWNER_DISPATCH=1` and point
  `NECTERE_COMLINK_PEER_POLICIES` to a `0600` `nectere/peer-policies/v1` JSON
  file (`local_reserved_fraction: 0.5`, `cross_owner: true`,
  `max_slot_fraction: 0.5`, `max_policy: "bounded_research"`,
  `allow_child_swarms: false`).
- **Instance isolation (`NECTERE_RUNTIME_VERSION_FILE`)**: Set a unique
  `NECTERE_RUNTIME_VERSION_FILE` alongside `NECTERE_COMLINK_STATE` and
  `NECTERE_COMPUTE_CONFIG` whenever multiple daemon instances share a host.
- **Sandboxed recipe `/usr/libexec` caveat**: `linux-isolated` (`bubblewrap`)
  mounts `/usr/bin`, `/usr/lib`, `/usr/lib64`, `/bin`, `/lib`, and `/lib64`, not
  `/usr/libexec`. Compiler drivers that invoke subprograms under `/usr/libexec`
  (such as `gcc` `cc1` on some distributions) fail inside `linux-isolated`;
  use self-contained `/usr/bin` / `/usr/lib` toolchains or `CGO_ENABLED=0` static
  builds.

Check pairing, available capacity, remote/local profiles, and reciprocity balances:

```sh
nectere-compute paired
nectere-compute availability
nectere-compute -peer auto -profile build availability
nectere-compute profiles
nectere-compute balances
```

## Request a build over Comlink

Run these commands on a requester with `NECTERE_COMPUTE_CONFIG` set. Use `-peer`
to target a specific party ID or Comlink number, `-peer auto` to select the best
eligible online peer (by profile match, free slots/CPU/memory, and reciprocity
credit), and `-profile` to choose one profile on a multi-profile provider.

```sh
umask 077
mkdir -p "$base/requests" "$base/out"
request_dir=$(mktemp -d "$base/requests/build.XXXXXXXX")
nectere-compute -peer auto -profile build offer
nectere-compute -peer auto -profile build -out-dir "$base/out" \
  run "$request_dir/job.json" > "$request_dir/report.json"
legatus render -out "$request_dir/result.html" "$request_dir/report.json"
```

The provider signs the public job digest, parties, expiration, current
answered call ID and a fresh challenge from the requester. The requesting
daemon checks this signature against the pinned grant key before returning
the job. The response contains no executable, workspace or signing keys.
Pactum and Nexum still bind the final job before the provider can issue a
Fabrica grant. A signed offer alone carries no authority to start a worker.

**Keep the job file.** On a dropped connection or an interrupted wait,
rerun `nectere-compute run` with the same path. When `-peer auto` selects a
peer, `run` writes the resolved `provider` into the checkpoint file before
reserving; every resume (even if `-peer auto` is passed again) pins that exact
same peer and request ID from the provider's durable ledger. A fresh grant
requires its current fence to start. A running job is polled and a finished job
returns its verified result. A signed denial remains denied. Use a new path
only for a new operation. Stopping the local CLI leaves an admitted remote job
under its existing lease. To cancel, use `nectere-compute release REQUEST_ID`
and check status until released.

The automated `run` path accepts zero charge, zero budget and no paid allowance.
The CLI writes a private regular file, refuses symlinks and never replaces
an existing checkpoint.

## Detached chunked / Portus outputs (> 12 KiB)

When `artifact_dir` is configured on the provider and output files exceed the
`12 KiB` inline wire limit, the provider stages content-addressed artifacts
(`max_artifact_bytes`, default `64 MiB`) and returns a signed
`nectere-compute/evidence-detached/v1` manifest. Download and SHA-256-verify
detached outputs over bounded `24 KiB` `fetch_chunk` transfers assembled via
Portus either automatically via `run -out-dir <dir>` or explicitly afterward:

```sh
nectere-compute -out-dir "$base/out" fetch "$request_id"
```

## Review a specific job or use reciprocity credits (`max_charge > 0`)

Save a single offer and inspect it before requesting the exact terms. When peers
use `default_reciprocity` or per-peer `reciprocity` (`local_credit_limit`,
`peer_credit_limit`), non-zero `max_charge` jobs settle against the
`chargeledger` bilateral escrow and appear in `nectere-compute balances`:

```sh
nectere-compute -peer host-b -profile build offer > job.json
# Review the profile, isolation, outputs, charge and deadline before proceeding.
nectere-compute reserve < job.json
nectere-compute start "$request_id" "$fence"
nectere-compute status "$request_id"
nectere-compute release "$request_id"
nectere-compute -out-dir "$base/out" fetch "$request_id"
nectere-compute report "$request_id" > report.json
legatus render -out exchange.html report.json
```

Poll status to completion before release unless canceling. The CLI verifies
the provider's decision, both Pactum approvals, Speculum evidence and
Vestigium dependencies, and verifies detached manifests cleanly. Status and
release remain available when new admissions are turned off.

## Check restart recovery

```sh
go test -race ./cmd/nectere-compute -run TestResumeAcrossProviderRestarts
```

The test drops the grant response after commit and reopens SQLite. The
requester resumes with its original job file. The test then drops the
release response and reopens the database again. It checks that the slot
remains occupied until release, the signed result survives both restarts
and the worker starts exactly once.
