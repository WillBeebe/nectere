# Verify a nested decision history

Use `nectere-decisions` to check a signed Nexum decision graph offline. Each signer has one history within the ledger, even when decisions move between tasks. A decision may also cite other signers’ work. Those references let a parent task commit to a subtask without embedding a transcript.

## Check a snapshot

Build the verifier in the Nectere checkout and pass a complete JSON array of [Nexum decision nodes](https://github.com/WillBeebe/nexum/tree/26c1217aab15edd142831c87903b5ed222e65636/decision) on standard input.

```sh
go build -o bin/nectere-decisions ./cmd/nectere-decisions
bin/nectere-decisions -pins pins.json < nodes.json
```

Prepare pins independently of the batch. Use an object with these fields.

| Field | Value |
| --- | --- |
| `ledger` | Required lowercase SHA-256 ledger identifier |
| `authors` | Required array of approved `nex.Public` records with base64 `signing_key` and `encryption_key` |
| `heads` | Optional complete map of active author IDs to expected final node IDs |
| `root` | Optional expected value of `Graph.Root()` |

All supplied pins must match the resulting graph. For freshness, obtain the expected heads or root from a trusted source. Without this check, an earlier valid prefix or an omitted independent branch may pass. The caller still needs to check the application’s permissions, the evidence behind each content digest and whether the work was done.

Nexum checks signatures, the ledger, the author chain and all parent references. The order of the input does not matter. Exact replays are idempotent. A missing dependency, swapped author or conflicting author branch rejects the batch. Supply standard lower-case wire names and omit absent fields. Duplicate fields, unknown fields, nulls, trailing documents and empty graphs fail. The pin file limit is 4 MiB, and each graph or batch is limited to 64 MiB.

The JSON report includes the root, per-author heads, verified node count, newly added node count, active and approved author counts, distinct scopes, edges, edges crossing scopes and depth. Depth counts nodes on the longest dependency path, starting at one. No content digests, signatures, public keys or text enter the report. Handle reports as private metadata.

## Merge into a local replica

On macOS and Linux, `-store` maintains a private snapshot in an existing directory you control.

```sh
umask 077
mkdir -p state
bin/nectere-decisions -pins pins.json -store state/graph.json < batch.json
printf '[]\n' | bin/nectere-decisions -pins pins.json -store state/graph.json
```

The same command handles a first import and subsequent increments. Previously accepted nodes remain in the result. The process locks a sibling `.lock` file, rechecks the existing graph under the same pins, merges in memory and checks the resulting frontier. It writes a dependency-first JSON array to a mode 0600 temporary file, syncs it, renames it and syncs the directory. A rejected batch leaves the snapshot intact. After an interrupted write or sync failure, verify the snapshot again. Retrying the batch is safe. Keep the lock file in place. Use a local filesystem with working advisory locks and atomic rename.

## Optional Linux view

A separate [Go module](../tools/decisionfs/go.mod) uses FUSE for a private read-only view of one verified snapshot. The verifier itself has no FUSE dependency. Use a Linux host with user FUSE access, a trusted absolute verifier path and an empty directory owned by the current user with no group or other access.

```sh
(cd tools/decisionfs && go build -o ../../bin/decisionfs .)
point=$(mktemp -d)
bin/decisionfs -verifier "$PWD/bin/nectere-decisions" -pins pins.json \
  -nodes nodes.json -mount "$point"
```

The process runs in the foreground. Stop it with Ctrl-C or run `fusermount3 -u "$point"` from another shell with the same path. Remove the empty mount directory after it exits.

* `root` contains the verified root.
* `heads/<author ID>` contains that author’s head ID.
* `nodes/<node ID>` contains the exact canonical signed JSON bytes. The SHA-256 of the file equals its name.

The view uses the verifier’s canonical snapshot and never follows a path from an incoming record. It includes public signatures and commitment metadata. The source content, signing keys, pin file and other host files stay outside the mount. Remount to see new decisions.

## Tests

```sh
go test -race ./cmd/nectere-decisions
# On Linux
(cd tools/decisionfs && go test ./...)
tools/decisionfs/test-mount.sh "$PWD/bin/nectere-decisions" \
  "$PWD/bin/decisionfs" pins.json nodes.json
```

The integration script requires Bash, Python 3, `mountpoint` and `fusermount3`. It mounts a fresh private directory, checks every digest, tries a write, verifies it was denied and unmounts.
