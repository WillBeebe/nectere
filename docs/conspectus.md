# Conspectus experiment for lease workers

[Conspectus](https://github.com/WillBeebe/conspectus) records a signed view of the files granted to one `lease_worker` attempt immediately before and after its command. Each journal binds the run and node, Nexum worker, task, protocol, generation and grant digest. When Fabrica admits the job, it also records the reservation ID and fence token.

**The operator must exclude other writers for the entire observation window.** The runner refuses concurrent observations of overlapping workspace roots within one manager. A second daemon, editor or sync process can still change the files. The [Linux sandbox](../README.md) enforces access. A grant alone proves no reads. Two observations cannot prove which process wrote a byte, identify intermediate edits, or detect a change undone between observations.

## Enable it on a runner

Use a dedicated Linux worker host with the sandbox prerequisites in the README. The integration tests use [Conspectus at 9390ae1](https://github.com/WillBeebe/conspectus/tree/9390ae1ac705688ab9516077bfac784f85eedc78). From a clean checkout of that revision, build as the runner user and keep the printed public signer in a separate, trusted location.

```sh
umask 077
install -d -m 700 "$HOME/.local/bin" "$HOME/.local/state/conspectus"
export NECTERE_CONSPECTUS_BIN="$HOME/.local/bin/conspectus"
export NECTERE_CONSPECTUS_KEY="$HOME/.local/state/conspectus/observer.key"
go build -o "$NECTERE_CONSPECTUS_BIN" ./cmd/conspectus
"$NECTERE_CONSPECTUS_BIN" keygen --key "$NECTERE_CONSPECTUS_KEY"
```

Generate the key once. Keep the key owner-only (0600 or 0400), in a private 0700 directory. Keep the executable, key and runner data directory outside every worker workspace. Keep secrets and journals outside all worker runtime mounts. The runner starts the observer separately with an empty environment. It passes the key path only to the observer.

Set both absolute paths above in the **dag-runner** environment and restart it. Leaving both variables unset disables observation. Setting either makes it mandatory for every lease worker on that runner. Each profile must explicitly declare `workspace_scopes`. Use `[]` for a worker with no workspace access. Legacy `write_dirs` profiles cannot run with observation enabled.

Try the [parser profile](worker-grants.md#give-a-worker-one-input-file-and-an-output-folder) with a fresh input file, an empty output directory and `NECTERE_WORKER_PROFILES` set in the runner environment. Save this DAG as `parser.yaml`.

```yaml
version: 1
name: observe-copy
nodes:
  - id: copy
    lease_worker: parser
```

```sh
dag-ctl run ./parser.yaml --workspace /srv/parser-project --wait --json
```

## Verify a result

Set `DATA_DIR` to the runner's data directory and `RUN_ID` to the returned ID. Look up the attempt in the run snapshot.

```sh
run="$DATA_DIR/runs/$RUN_ID.json"
jq '.nodes.copy | {outcome, assessment, worker_grant_digest, conspectus}' "$run"
session=$(jq -er '.nodes.copy.conspectus[-1].session' "$run")
journal="$DATA_DIR/conspectus/$session.jsonl"
```

Use the public `SIGNER` saved at key creation. Obtain `HEAD` from the independently verified Nexum handoff's assessment (`Conspectus v1 <signer> <head>`) and `GRANT` from its worker grant digest. Check that the signer matches. Treat the local snapshot as a locator. An attacker able to replace both the journal and your reference values could otherwise substitute a different history.

```sh
"$NECTERE_CONSPECTUS_BIN" verify --journal "$journal" --signer "$SIGNER" --head "$HEAD" --grant "$GRANT"
"$NECTERE_CONSPECTUS_BIN" trace --journal "$journal" --signer "$SIGNER" --head "$HEAD" --path results/copy.json --offset 0
```

Offsets count bytes from zero. The trace describes observed change ranges. The journal retains relative paths, file metadata, digests and change ranges. The observer keeps file contents in memory. Protect the journal because even paths and hashes can reveal sensitive information.

## Failure and recovery

- The worker waits for signed activation. Capture or verification failure rejects the attempt, discards stdout and stops automatic retries. A journal ending at activation is incomplete. Preserve it for inspection.
- A failed command can retry with a new session. Cancellation stops the worker first and allows a bounded final capture. No rollback occurs. A signed `complete` describes command completion. Check Nexum's outcome separately for final acceptance.
- The runner verifies the terminal journal against the signer, head and grant before settlement. Resuming an observed checkpoint requires the original signed receipt, matching profile, enabled observer and intact journal. Enabling observation also prevents a legacy unobserved checkpoint from being imported as observed.

To exercise real signatures with a controlled worker in the Nectere checkout, run the following command.

```sh
NECTERE_TEST_CONSPECTUS_BIN="$NECTERE_CONSPECTUS_BIN" go test -count=1 -race -run '^TestConspectus' ./internal/engine
```
