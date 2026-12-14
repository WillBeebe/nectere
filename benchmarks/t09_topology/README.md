# Option C Topology Benchmark & Kill/Promotion Gate Suite (`benchmarks/t09_topology`)

Declarative experiment specification and stdlib-only Python grader for Option C benchmarks, enforcing all red-team telemetry, quota, isolation, and statistical-power guards.

## Files

- [`spec.json`](spec.json) — Declarative experiment matrix, WTU/rotation parameters, topology rules, red-team guards, and E-t04-1 kill/promotion gates.
- [`grade_topology.py`](grade_topology.py) — Stdlib-only Python CLI and library ingesting JSON or JSONL trial outputs and producing structured gate verdicts.
- [`test_grade_topology.py`](test_grade_topology.py) — Unit tests covering every rejection guard, kill gate, boundary condition, and happy path.
- [`README.md`](README.md) — Suite specification and usage reference.

## Experiment Suite

### 1. Sub-Exp A (`sub_exp_a`)
Compares manifest prefill and execution styles:
- `S2-Full` (Style #2 full unstripped `mixin_config`)
- `S2-Stripped` (Style #2 stripped `mixin_config`, lighter Turn-1 prefill)
- `Style #3` (zero-LLM-token deterministic executable `agent.json`, `transport="exec"`)

Crossed across **`pinned`** (`strict_model_pin=true`, `allow_spillover=false`) and **`unpinned`** (`strict_model_pin=false`, `allow_spillover=true`) arms to isolate `ReadOnly=true` `4x` tier caps (`trivial`/`standard` capped at rank `<=2` vs writable `complex` `4x` / `critical` `8x` weights).

### 2. Sub-Exp B (`sub_exp_b`)
Factorial grid of `turn_cap` $T \in [8, 16, 32, 64] \times \text{VerifierRotation} \in [5, 10, 20]$ with:
- **`requires_local_tokens=true`:** Remote/Comlink rows (or rows with `cache_read_tokens == 0` while `input_tokens > 0`) are strictly rejected for KV/cost analysis because remote Comlink telemetry aggregates total tokens into `InputTokens` without a cache-read breakdown.
- **WTU thresholds:** Tracks exceedances at `48000` (aggressive offload), `64000` (cascade context penalty inflection), and `80000` (default balanced offload).
- **Quadratic growth ratio summary:** Computes observed token/cost scaling ratios across consecutive and end-to-end turn-cap steps relative to linear $(T_2 / T_1)$ and quadratic $(T_2 / T_1)^2$ scaling, plus empirical scaling exponent $\log(\text{ratio}) / \log(T_2 / T_1)$.

### 3. Topology Matrix (`topology_matrix`)
- `T1`: **Flat Wide** (`sidecar_shard_required=true`, since `18 > 6` worst-case active concurrency exceeds single-sidecar capacity).
- `T2`: **2-Level Fractal** (`fractal-subswarm-architect`, `max_depth=2`, `auto_depth_decay=true`).
- `T3`: **Compactor-Reducer Fan-In** (`context-compactor-reducer`, `promote_to_parent=true`, bounded `16384`-byte artifact reads).
- `T4`: **Generic Monolith** (`nexum-worker` + `nexum-verifier` baseline).

### 4. E-t04-1 Closed-Loop DDP + DAG Surgery (`e_t04_1`)
Evaluates arms `A0` (control), `A1` (DDP), and `A2` (`DDP + dag_reflex >= 0.70`) and emits `BASELINE` / `KEEP` / `TUNE` / `TOSS` / `KILL` / `INSUFFICIENT_DATA` verdicts against exact kill gates:
1. **Swarm Churn / Surgery:** `CoordinatorMidRunActions > 2 * InitialNodes` or `TotalSurgeryActions > InitialNodes` on `>= 2` swarms.
2. **Tail Latency:** Treatment `P95Duration > +25%` relative to `A0` control.
3. **`dag_reflex` Health:** `ErrorRate > 0.25` or `P95 > 5s` (`5000 ms`).
4. **DDP Activation:** `< 15%` non-zero `GraphDifficultyPrior` across DDP arms (`A1`, `A2`).

## Red-Team Guards

| Guard | Rule | Action |
|---|---|---|
| `G-TRANSPORT` | `requires_local_tokens=true` and (`transport == 'comlink'` or `cache_read_tokens == 0` with `input_tokens > 0`) | Excludes row from KV/cost aggregation (`Style #3` zero-token rows allowed). |
| `G-QUOTA` | `abs(own_tokens - pool_delta) / pool_delta > 0.20`, or `verifier_remaining_pct <= 30`, or `verifier_remaining_pct is null` | Rejects quota window (and excludes matching trials); `<= 30` or `null` verifier reserve triggers `HALT`. |
| `G-POWER` | Hanley's Rule of Three (`3 / N` upper 95% bound); undersized `N < 30` | Never claims `confirmatory` on undersized `N`; relabels claims as `descriptive`. |
| `G-ISOLATION` | Strict `thinking_effort` vs `model_tier` cohort & checkpoint separation | Refuses pooled rows, mixed-checkpoint `thinking_effort`, and cross-category cohorts. |

## Usage

### Grade a JSONL or JSON Trial Log

```sh
python3 benchmarks/t09_topology/grade_topology.py \
  --input path/to/trials.jsonl \
  --spec benchmarks/t09_topology/spec.json \
  --experiment all \
  --claim-type confirmatory \
  --strict-exit
```

Flags:
- `--input`: Path to `.jsonl` or `.json` input, or `-` for stdin.
- `--spec`: Optional path to spec file (defaults to `benchmarks/t09_topology/spec.json`).
- `--experiment`: `all` (default), `sub_exp_a`, `sub_exp_b`, `topology_matrix`, or `e_t04_1`.
- `--requires-local-tokens` / `--no-requires-local-tokens`: Override local-only guard on non-`sub_exp_b` experiments (`sub_exp_b` always enforces `requires_local_tokens=true`).
- `--claim-type`: `descriptive` or `confirmatory` (automatically relabeled `descriptive` by `G-POWER` when `N < 30`).
- `--output`: Write JSON report to file instead of stdout.
- `--strict-exit`: Exit with status `2` when `overall_status` is `HALT`, `KILL`, `REFUSED`, or `REJECTED`.

### Supported Input Shapes

`grade_topology.py` accepts:
1. **JSONL** stream of trial/swarm objects (optionally interspersed with `{"record_type": "quota_window", ...}` and `{"record_type": "observation", "hook": "dag_reflex", ...}` lines).
2. **JSON array** of records.
3. **JSON object envelope** with `trials` (or `rows`/`records`/`swarms`), optional `quota_windows`, optional `observations`, and optional `metadata`.

## Verification

```sh
python3 -m unittest benchmarks/t09_topology/test_grade_topology.py
go test -count=1 -run TestNoInternalLeaks ./internal/schema
```
