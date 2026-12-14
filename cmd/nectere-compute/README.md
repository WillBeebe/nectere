# Signed compute reservations

Each [Nectere release](https://github.com/WillBeebe/nectere/releases)
includes `bin/nectere-compute`. Run `nectere-compute --version` to check
the installed version before pairing it with the matching daemon.

After [pairing two providers](../../deploy/fleet/compute.md), each local
harness talks to its own Nectere daemon. The two daemons exchange jobs on
their answered Comlink call. Both need the native offer operation to use
the automated path. The manual job command works with an older provider.

Run from either machine. Point the CLI at that machine’s private configuration.

```sh
base="$HOME/.local/share/nectere-compute"
export NECTERE_COMPUTE_CONFIG="$base/provider.json"
export PATH="$base/bin:$PATH"
nectere-compute paired
nectere-compute availability
```

## Request a build over Comlink

Run these commands on either requester with `NECTERE_COMPUTE_CONFIG` set.
The first command previews a fresh job. It neither reserves capacity nor
starts a worker. The second fetches its own offer and saves it before
requesting a grant.

```sh
umask 077
mkdir -p "$base/requests"
request_dir=$(mktemp -d "$base/requests/build.XXXXXXXX")
nectere-compute offer
nectere-compute run "$request_dir/job.json" > "$request_dir/report.json"
legatus render -out "$request_dir/result.html" "$request_dir/report.json"
```

The provider signs the public job digest, parties, expiration, current
answered call ID and a fresh challenge from the requester. The requesting
daemon checks this signature against the pinned grant key before returning
the job. The response contains no executable, workspace or signing keys.
Pactum and Nexum still bind the final job before the provider can issue a
Fabrica grant. A signed offer alone carries no authority to start a worker.

**Keep the job file.** On a dropped connection or an interrupted wait,
rerun `nectere-compute run` with the same path. The CLI reuses the original
request ID and recovers the signed state from the provider's durable ledger.
A fresh grant requires its current fence to start. A running job is polled
and a finished job returns its verified result. A signed denial remains
denied. Use a new path only for a new operation. Stopping the local CLI
leaves an admitted remote job under its existing lease. To cancel, use
`nectere-compute release REQUEST_ID` and check status until released.

The automated path accepts zero charge, zero budget and no paid allowance.
The CLI writes a private regular file, refuses symlinks and never replaces
an existing checkpoint. Each successful run prints a Legatus report after
checking the release, evidence signatures and output bytes.

## Review a specific job before reserving

Save a single offer and inspect it before requesting the exact terms.
A provider with the earlier CLI can still generate the same public
description using `nectere-compute job` and pass it to the requester.
The requester uses the ID and fence from the signed decision for start.

```sh
nectere-compute offer > job.json
# Review the profile, isolation, outputs, charge and deadline before proceeding.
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
successful work. A failed or canceled job has a signed reason in status.
Status and release can still be used when new admissions are turned off.

## Check restart recovery

```sh
go test -race ./cmd/nectere-compute -run TestResumeAcrossProviderRestarts
```

The test drops the grant response after commit and reopens SQLite. The
requester resumes with its original job file. The test then drops the
release response and reopens the database again. It checks that the slot
remains occupied until release, the signed result survives both restarts
and the worker starts exactly once.
