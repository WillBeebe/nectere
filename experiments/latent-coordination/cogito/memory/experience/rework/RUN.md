# Rebuild or audit the rework study

## Offline checks

From the repository root use Go with CGO disabled. The replay uses the anonymized results and source fixtures. It does not require a model service, runner or private ledger.

```sh
export CGO_ENABLED=0
base=experiments/latent-coordination/cogito/memory/experience
study="$base/rework"
model=internal/cogitamus/rework
go test "./$study/..." "./$model" "./$base/coding/score"
go test ./internal/swarm -run 'TestMemoria(Rework|Trial)'
go run "./$study/train" fit "$base/coding/cases.json" "$base/coding/results.json" |
    cmp - "$model/weights.json"
go run "./$study/train" predict "$study/cases.json" "$model/weights.json" |
    cmp - "$study/predictions.json"
go run "./$study/analyze" -predictions "$study/predictions.json" -results "$study/results.json" |
    cmp - "$study/report.json"
```

The numeric threshold is a small Fari 2 program compiled to pure Go. To check the generated file with the corresponding compiler, use

```sh
(cd "$model" && faric go -package rework -func Gate -route /effort policy.fari | cmp - policy_gen.go)
```

The [training test](train/main_test.go) checks the inputs, weights, scores and 17 decisions. The [receipt test](analyze/evidence_test.go) compares all live first-claim decisions with the precomputed predictions and checks the published summary.

## Fresh local run

A full repeat consumes model quota. Use the [coding runner and judge](../coding/RUN.md) with the following changes.

1. Build the local daemon from this checkout. Use a fresh private data directory, no other clients and the same 100% base start router. Set `NECTERE_COGITAMUS_MEMORIA=rework-trial` only on this daemon. Keep `NECTERE_TAPER_MODE=active`, `NECTERE_TAPER_START_ROUTING_ENABLED=1` and `NECTERE_TAPER_TREATMENT_PCT=100`. Confirm the local model catalog is connected before launching work. The start router assigns half of the roots to assistance. The two modes share an enrollment ledger filename, so never mix them in a study directory.
2. The original run started from 384 published duration observations plus six pending events. The duration room still learns. Its scores cannot change effort in this mode. The rework model is embedded and remains fixed through the last pair. No provider-specific configuration is stored with the case data.
3. Use fresh `trials/` and `lanes/` directories and a populated timing room so claim events carry the timing metadata the scorer checks. Copy **this study's** `cases.json` and `predictions.json` to the study workspace. Use the existing coding judge's `preflight` before launching. Run that judge under a separate restricted process using its own warm build cache. Submitted functions execute locally. Run the same five-pair waves and verify the handoffs as described in the coding instructions.
4. Run the coding scorer with `--verified`. It reads local enrollment, grade, proof and claim records and writes IDs, timings and decision receipts suitable for aggregate analysis. Use `go run ./analyze -predictions predictions.json -results results.json` from this study directory with the appropriate input paths. Keep new evidence separate from the original run.

The ordinary comparison uses every assigned pair. The smaller flagged group can diagnose the intervention, while control labels alone measure the risk model. The clock starts at root creation. Rejected first and second generations count as rework when they cause another attempt. A failed last attempt affects completion. Provider latency and the independent verifier contribute to wall time.
