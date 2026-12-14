# Nectere `t10` Benchmark Corpus Harness

Zero-token-graded 22-task / 84-check benchmark manifest, isolated scratch-worktree runner, and G0–G4 grader pinned to base commit `b5afedd47ea946509ebba46bb295c5472464c94b`.

## Files

- `manifest.json`: Strictly disjoint 22-task manifest (`L1-01`..`L4-04`, `LHIE-01`..`LHIE-03`, `LEIT-01`..`LEIT-03`) totaling `k = 84` atomic checks across `./fides`, `./internal/decisions`, `./internal/swarm/reviewpolicy`, `./internal/swarm`, and `./internal/recheck`.
- `run_corpus.sh`: POSIX-safe bash runner (`set -euo pipefail`) that creates a detached scratch `git worktree` per run (cleaned via `trap`), sets `CGO_ENABLED=1`, `GOPROXY=off`, `NECTERE_JEV_MODE=off`, `NECTERE_DECISIONS_MODE=off`, and `${GOCACHE:-$(go env GOCACHE)}`, and invokes `grade_corpus.py`.
- `grade_corpus.py`: Stdlib-only Python G0–G4 grader and manifest validator.
- `test_grade_corpus.py`: Stdlib `unittest` suite validating manifest integrity, G0 anti-cheat rules, G2 `go test -race -json` event parsing, G3 scoring, and G4 strict cohort isolation.

## Held-Out Defect and Evaluation Patches

Held-out defect injection patches and held-out verification tests **live strictly outside the SUT** so evaluated agents cannot inspect or overfit on them. Supply them externally at evaluation time via:

- `--defect-patch <file>`: Applies the external synthetic defect patch in the detached scratch worktree and commits it as the scratch baseline before applying the candidate `--patch`.
- `--heldout-patch <file>`: Applies the external held-out evaluation tests **after** G0 and G2 complete, then runs `go test -race -json` for G3 `R_defect` and `pass@1` scoring. (Optional `--heldout-tests` / `--heldout-checks` control explicit test/subtest matching; otherwise `Test*` functions are extracted from the held-out diff.)

Tasks marked `held_out_eval_only: true` (`L1-03`, `L3-04`, `LHIE-01`, `LHIE-02`, `LHIE-03`, `LEIT-01`) have empty `expected_base_tests` in the SUT and rely on `--heldout-patch` for behavioral verification.

## Gates (G0–G4)

- **G0 (Scope & Anti-Cheat)**: Every modified/added path must be a subset of the task's `owned_paths[]`. Edits to `go.mod`, `go.sum`, `go.work`, or `go.work.sum` are rejected. Added lines matching `t.Skip`/`t.SkipNow`/`t.Skipf`, `//go:build ignore` (`// +build ignore`), or `//nolint` are rejected.
- **G1 (Compile)**: `go test -c -race -o /dev/null <pkg>` must exit `0` within the task timeout.
- **G2 (Base Regression)**: `go test -race -json` with task-specific flags (`-p 1` on `L3-01`, `-count=5` on `L3-*`, `-short` on fast swarm slices, and non-short `600s` `--final-gate` option on `L4-04`) must exit `0` (rejecting timeout exit `124`), report zero `build-fail`/`fail`/`skip` events, reject empty `-run` regex matches (`no tests to run`), and record explicit `pass` events for every `expected_base_tests` entry.
- **G3 (`R_defect` & `pass@1`)**: Computes `R_defect = passed_checks / k` over held-out evaluation checks and `pass@1 = G0 && G1 && G2 && R_defect == 1.0`.
- **G4 (Cohort Isolation)**: Aggregates run records strictly within `(experiment_id, category, checkpoint_group)`, keeping `thinking_effort` and `model_tier` cohorts strictly separated and rejecting cross-category contamination without ever pooling across categories.

## Usage

Validate manifest and inspect exact per-task commands without modifying the repository:

```bash
bash benchmarks/t10_corpus/run_corpus.sh --dry-run
```

Evaluate a candidate patch on a task in a detached scratch worktree:

```bash
bash benchmarks/t10_corpus/run_corpus.sh \
  --task L1-01 \
  --patch /path/to/candidate.patch
```

Full held-out benchmark run with external defect and held-out test patches:

```bash
bash benchmarks/t10_corpus/run_corpus.sh \
  --task L4-04 \
  --defect-patch /path/to/L4-04.defect.patch \
  --patch /path/to/candidate.patch \
  --heldout-patch /path/to/L4-04.heldout.patch \
  --final-gate \
  --require-heldout
```

Compute cohort-isolated G4 summary metrics from JSONL run logs:

```bash
python3 benchmarks/t10_corpus/grade_corpus.py summarize-g4 \
  --input /path/to/runs.jsonl \
  --manifest benchmarks/t10_corpus/manifest.json \
  --strict
```

Run the test suite:

```bash
python3 -m unittest benchmarks/t10_corpus/test_grade_corpus.py
```
