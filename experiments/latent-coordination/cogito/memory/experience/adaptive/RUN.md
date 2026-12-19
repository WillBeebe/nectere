# Reproduce the adaptive coding study

## Offline audit

From the Nectere root, run these commands with the Go dependencies already cached. No provider or raw worker transcripts are needed for this audit.

```sh
export CGO_ENABLED=0 GOPROXY=off
study=experiments/latent-coordination/cogito/memory/experience/adaptive
go test -count=1 ./cogitamus/forgetting ./internal/cogitamus/experience ./internal/cogitamus/rework "./$study/..." "./$study/../coding/score"
go test -count=1 ./internal/swarm -run 'TestMemoria(Adaptive|Rework|Trial)'
(cd internal/cogitamus/rework && faric go -package pace pace.fari | cmp - internal/pace/pace_gen.go)
(cd "$study" && go run ./analyze -adaptive -cases cases.json -results results.json | cmp - report.json)
(cd "$study" && go run ./replay | cmp - replay.json)
```

The [replay](replay/main.go) reconstructs one ordered grade tape per original risk band. It compares each recorded decision with the input visible at that wave, then appends the new baseline outcomes. The two comparison policies reuse that same history. The replay counts decision changes. It cannot recover the outcomes of calls that never occurred.

## Repeating the live intervention

Use the [coding runner and signature verification](../coding/RUN.md) and [original judge](../coding/judge/main.go). This consumes model quota. Use a new private directory, a local daemon built from this checkout and an isolated test process. Give workers separate empty workspaces. Keep cases, answers and trials outside them.

1. Set `NECTERE_COGITAMUS_MEMORIA=adaptive-trial` only on this daemon. Use `NECTERE_COGITAMUS_CONTROLLER=1`, `NECTERE_TAPER_MODE=active`, `NECTERE_TAPER_START_ROUTING_ENABLED=1` and `NECTERE_TAPER_TREATMENT_PCT=100`. This enables the common base policy. Root enrollment randomizes one of each pair to assistance.
2. Seed `data/memoria/task-elapsed-v1` with the observed duration ledger and published timing room after the prior hard repair trial. Exclude old enrollments and root pins. Place a copy of [seed.json](seed.json) there named `repair-seed.json`. The exact private timing room stays local. Another starting population changes the intervention. The original trial started with 480 published events and eight pending.
3. Use this directory's [cases](cases.json) and [predictions](predictions.json). Verify both with the offline checks above. Run the judge's preflight and verify daemon health and a connected catalog. The trial used a separate macOS sandbox for each compiled test with network, writes, subprocess creation and home access disabled. Source validation alone does not isolate execution.
4. Run five pairs per wave. Do not start the next wave until all ten roots have terminal outcomes. Retain every assignment. Each first claim records the band, history size, forecasts, intended intervention and actual requests in its local receipt. A request does not measure the provider's actual compute.
5. Verify all signed handoffs before stopping the private daemon. Run `score --verified` after SQLite checkpointing. Analyze the resulting `results.json` as above. Keep raw proofs and artifacts private.
6. After timing closes, generate the [supplemental panel](probes/README.md) as `supp/cases.json`. Copy the original `trials/NNN/G.go.txt` files into a separate `supp/trials` tree without prior grades. Run the same isolated judge there. From the private trial directory run the [supplemental scorer](probes/score/main.go) to check byte identity and derive the anonymized outcomes. Never use these supplemental tests to change the original acceptances.
