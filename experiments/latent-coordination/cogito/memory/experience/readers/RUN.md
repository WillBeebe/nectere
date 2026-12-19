# Replaying the conditional reader study

For the offline check, run these commands from this directory. No daemon, account, submissions or model service is needed. The tests replay frozen graph readers, rebuild the paired report and compare against the checked-in evidence. Private signatures cannot be reverified from the public summaries.

```sh
export CGO_ENABLED=0 GOPROXY=off
go test -count=1 ./...
go run ./analyze -stages < rows.json | diff -u report.json -
go run ./localization rows.json | diff -u localization/report.json -
```

## Private live repeat

A live repeat uses 100 Nectere roots, 400 independent members and potentially multiple attempts. Use a dedicated local daemon and a trusted host with sufficient account quota. Keep credentials, workspace contents, source artifacts, conversations, databases, logs and private receipts outside the checkout. Never execute submitted Go directly in the coordinator. The [existing judge](../coding/judge/main.go) needs an independent sandbox. The recorded run used a clean environment, offline compilation and a Go test executor restricted from network, child processes, signals, writes and reading home directories or other trial data. The judge checks declarations and imports, which alone cannot isolate a process.

From this directory, prepare an empty private workspace. Choose one enrolled model for every role and both arms. Set `PLUGIN_ROOT` to a compatible installation with `bin/nectere-mcp`. Set `DAG_CTL` to the matching control binary if it is outside PATH. Ensure all three use the same isolated runtime.

```sh
set -eu
umask 077
src=$(pwd -P)
work=$(mktemp -d)
work=$(cd "$work" && pwd -P)
mkdir "$work/data" "$work/cohort" "$work/supp"
CGO_ENABLED=0 go build -o "$work/trial" ./runner
CGO_ENABLED=0 go build -o "$work/judge" ../coding/judge
CGO_ENABLED=0 go build -o "$work/analyze" ./analyze
cp ../adaptive/cases.json "$work/cohort/"
CGO_ENABLED=0 go run ../adaptive/probes ../adaptive/cases.json > "$work/supp/cases.json"
export NECTERE_DATA_DIR="$work/data" PLUGIN_DATA="$work/data"
export NECTERE_RUNTIME_FILE="$work/data/runtime.json"
export NECTERE_AUTO_DAEMON=0 NECTERE_HOST=codex
export NECTERE_TAPER_MODE=off NECTERE_TAPER_START_ROUTING_ENABLED=0
export NECTERE_COGITAMUS_MEMORIA=off NECTERE_HYGIENE_ADVISORIES=0
: "${READER_TRIAL_MODEL:?export a pinned worker model}" "${PLUGIN_ROOT:?export a bridge installation}"
cd "$work/cohort"
../trial freeze
```

1. In this environment, start a dedicated daemon with `dag-runner --host codex --daemon` from the work directory. Confirm that its runtime file and catalog belong to this trial. Avoid the shared service. Keep the daemon alive for verification. The coordinator polls the board using its own MCP identity. It does not rely on delivery of notifications to an interactive parent.
2. From the cohort directory run the **sandboxed** judge with `preflight`. Require 50 passing references and 50 detected failures. Then keep the judge running with arguments `1 100`. Supply a writable private Go build cache for it. An optional pilot uses its own sibling directory with the first two cases from [the earlier coding corpus](../coding/cases.json), pairs 1–2 and judge lanes 1–4. Never combine pilot rows with cohort rows.
3. Run the following in the cohort directory. Admit at most five pairs concurrently. On interruption inspect private logs, stop duplicate coordinators and resume the same range. Preserve enrolled roots, wall clock, generation history and arm. In the event of missing or unverifiable evidence, investigate before interpreting any effect.

```sh
for first in 1 6 11 16 21 26 31 36 41 46
do
    ../trial "$first" "$((first+4))" >> cohort.log 2>&1
done
touch stop-judge
bash "$src/verify-roots.sh"
../trial audit
../trial stage
```

The [verification script](verify-roots.sh) uses Bash, jq, the CLI and curl over loopback. Each root gets its own proof and usage projection. The [audit](runner/audit.go) checks terminal events, assignments, worker identity, two pinned digests, claim and report order, grades, signed reply ID uniqueness and deterministic priority replay. It reads settled databases only. If there is a pending journal, allow the daemon to finish flushing it before audit. The runner keeps the third-reader fallback count separate from mandatory third votes.

4. Use the same restricted judge on the [extended tests](../adaptive/probes/README.md) after all assignments. `stage` copies the submitted bytes exactly once into a fresh sibling directory. From `$work/supp`, pre-create `stop-judge` to limit the judge to a single scan per invocation. Run the sandboxed judge with `preflight`, then lanes 1–5, 6–10 and so on through 96–100. Never give supplemental test results back to the workers.
5. From the cohort directory run `../trial supplement` and `../analyze -stages < rows.json > report.json`. Check that AllVerified is true, compare exposed counts, and inspect PartialUsage before describing totals. Review additional failures against the stated brief. Archive only the four derived files `rows.json`, `details.json`, `secondary.json` and `report.json` after checking their contents. Shut down just the dedicated instance.
