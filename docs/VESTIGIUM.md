# Recheck stale Vestigium claims

`dag-ctl recheck` reads a [Vestigium](https://github.com/WillBeebe/vestigium) graph and starts one Nectere pipeline per eligible stale claim. A fresh graph makes no sidecar requests. Use small, single-purpose pipelines so that rechecking one claim runs just its own checks.

## Try a change offline

Build `dag-ctl` from this repository with `go build -o dag-ctl ./cmd/dag-ctl`. Use an up-to-date Vestigium CLI with writer locking. Run this example in an empty directory with both tools on your PATH.

```sh
printf 'v1\n' > source.txt
for id in source build release capacity; do
  case "$id" in
    build) deps=source ;;
    release) deps=build ;;
    *) deps= ;;
  esac
  vestigium add -file memory.json -id "$id" -deps "$deps" \
    -author example -confidence 1 -expiry 2099-01-01T00:00:00Z \
    -evidence-file source.txt
done

cat > bindings.json <<'JSON'
{
  "bindings": {
    "build": {
      "pipeline_path": "build.yaml",
      "node": "verify",
      "ttl": "24h"
    },
    "release": {
      "pipeline_id": "release-check",
      "node": "decision",
      "inputs": {"channel": "candidate"},
      "ttl": "6h"
    }
  }
}
JSON

printf 'v2\n' > source.txt
vestigium revise -file memory.json -id source -evidence-file source.txt
dag-ctl recheck --graph memory.json --bindings bindings.json --plan
```

The plan lists `build` and `release` in that order. The changed source already has new evidence. The independent capacity claim stays fresh. Preview runs offline without loading pipeline definitions or writing the graph.

## Run automatically

Replace the example pipeline references with trusted checks for your workspace. Each binding requires exactly one `pipeline_id` or `pipeline_path`, an evidence `node` ID and a positive Go duration `ttl`. Relative paths resolve beside the bindings file. Optional `inputs` and `workspace_uris` have the same meaning as for `dag-ctl run`. Keep the bindings and pipeline definitions under operator control. The graph supplies no commands, prompts or workspace paths.

Start a local Nectere sidecar with the desired host and verify it with `dag-ctl health`. A run uses the same authenticated runtime discovery as `dag-ctl run` and can consume model quota. Set `NECTERE_RUNTIME_FILE` to select a specific runtime when several are available.

```sh
# Process the current queue and exit.
dag-ctl recheck --graph memory.json --bindings bindings.json > recheck.json

# Alternatively, check immediately and keep watching in the foreground.
dag-ctl recheck --graph memory.json --bindings bindings.json --watch --interval 5s
```

The watcher reads its bindings once. After changing them, restart it. It polls Vestigium for revisions and expiry even when the graph file has not changed. Record changed source evidence with `vestigium revise` or the library's `Update` function. Raw Git edits alone do not revise a claim.

## How results are handled

- For a completed run, the selected node must be completed and accepted. Nectere verifies its finalized Nexum handoff and exact output against the selected node's task, result and artifact. The authenticated sidecar is trusted to select the run and supply those pins.
- The new evidence is the output SHA-256. Under Vestigium's writer lock, Nectere compares the target and all ancestors with the state seen at dispatch. If an input changed or expired, the old answer is marked `superseded`. A valid answer revises the claim, renews its expiry from completion time and snapshots its dependencies.
- A failed, rejected or unbound check leaves the claim stale and blocks its dependents. Independent work continues. Each pass attempts a claim at most once. A watcher retains failed run IDs and retries only when that claim or an input changes, or when the operator restarts it.
- One scheduler holds `<graph>.recheck.lock` for the session. Leave this file in place. The OS releases the lock on exit. The separate, short Vestigium write lock allows ordinary revisions during execution. Use a local filesystem with file locking.
- Ctrl-C stops the watcher. Optional `--timeout 30m` limits the wait per pipeline. Neither stopping nor timing out cancels a submitted sidecar run. Check `dag-ctl runs` and `dag-ctl status <run_id>` before restarting after an interruption. A new process can resubmit unresolved work. Use repeatable checks.

Each one-shot pass writes one `agent-report/v1` object for [Legatus](https://github.com/WillBeebe/legatus). An execution with unresolved work exits nonzero. Watch mode writes one JSON object per changed report. Keep each line in its own file for Legatus. Successful entries include the claim ID, run ID, task ID, result hash and evidence digest. Use the run ID to examine any disagreement in Nectere.

Run `go test ./cmd/dag-ctl/integration -run TestRecheckThroughSidecar` to build and invoke the real `dag-ctl` CLI against the HTTP sidecar, engine, Nexum ledger and graph with a deterministic model fixture. The integration package is separate so `go test ./cmd/dag-ctl` keeps its lightweight unit-test dependency set.
