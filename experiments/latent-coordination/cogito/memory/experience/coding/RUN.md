# Reproducing the coding trial

The [published results](results.json) contain derived numbers and public case IDs. The [offline checks](score/evidence_test.go) recompute the summaries without starting a swarm. The case corpus includes reference answers and regression tests. Keep it outside worker workspaces.

From the root of this checkout, build the three Go programs in a fresh local working directory.

```sh
umask 077
study=experiments/latent-coordination/cogito/memory/experience/coding
work=$(mktemp -d)
export CGO_ENABLED=0
go test "./$study/..."
for command in judge runner score
do
    go build -o "$work/$command" "./$study/$command"
done
cp "$study/cases.json" "$work"
```

## New live run

A live repeat uses quota for 100 independent workers and 100 witnesses plus retries. Use a dedicated local instance, a trusted case corpus, a private empty working directory and a sandbox for the test process. Submitted Go executes during testing. The import list and declaration checks alone provide no process isolation.

1. Follow the [activation instructions](../TRIAL.md) with a fresh data directory at `$work/data`. Set `NECTERE_DATA_DIR` to that absolute path and `NECTERE_RUNTIME_FILE` to its `runtime.json`. Set `PLUGIN_ROOT` to the local installation containing `bin/nectere-mcp`, `NECTERE_HOST=codex` and `NECTERE_AUTO_DAEMON=0`. Confirm the daemon serves this directory, has a connected model catalog and has no unrelated clients. Leave the default shared daemon alone.
2. Seed with a consistent copy of the desired Memoria room and its observation ledger before startup. Omit root pins and the old trial ledger. A different starting population changes the intervention. The original private history stays local. The initial public numeric prediction appears in the first two observations.
3. From the working directory, run `./judge preflight` with a writable absolute `GOCACHE`. Confirm 50 valid cases. Run `./judge 1 100` in the separate restricted environment with access to the cases and the trial exchange directory. It uses local Go with network dependency fetching disabled. Its arguments are **swarm numbers**. It exits on a `stop-judge` marker or after 55 minutes.
4. In the coordinator session run the following from the same directory. Runner arguments are **pair numbers**. Each invocation waits for its ten roots. Do not run multiple coordinators for the same root. After an interruption first check the original process has stopped, then inspect the existing enrollment and resume the same pair numbers. Never replace an assignment because of its result.

```sh
set -e
for first in 1 6 11 16 21 26 31 36 41 46
do
    ./runner "$first" "$((first+4))" > "wave-$first.log" 2>&1
done
touch stop-judge
```

5. Once all tasks have settled and the local SQLite files are checkpointed, verify the handoffs in the same private instance. For the published run, the verification step retained only status booleans and counts from each local proof. The example uses jq for the CLI output.

```sh
set -e
for dir in trials/[0-9][0-9][0-9]
do
    id=$(jq -r .ID "$dir/root.json")
    dag-ctl swarm verify "$id" --raw | jq -ce --arg id "$id" \
        'select(.swarm_id==$id) | {all_verified,goal_plan_verified,total_checked}' > "$dir/verified.json"
done
./score --verified > results.json
dag-ctl exp memoria-trial --data-dir "$NECTERE_DATA_DIR"
```

The strict scorer checks the enrollment order, paired inputs, witness decisions, passing final grades and signed checks. A nonempty SQLite write-ahead log, missing claim or partial receipt set requires investigation. Keep every assignment in the built-in report even when a diagnostic fails. Only anonymized aggregate results and case-level timing observations belong in this checkout.
