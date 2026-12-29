# Advisory Memoria Routing in Nectere

Nectere integrates bounded, content-addressed Memoria outcome routing across task domains, model tapers, curiosity probes, and multi-host Comlink partner recall via [`internal/memrouting`](../internal/memrouting/), alongside pinned duration priors in [`memoria_trial.go`](../internal/swarm/memoria_trial.go) and plan-refinement forecasts in [`refinement_memory.go`](../internal/swarm/refinement_memory.go). Every Memoria signal is strictly advisory and subordinate to Nectere's deterministic runtime authority.

> **Memoria Advisory Invariant:** Memoria outputs (forecasts, smoothed probabilities, domain/partner routing picks, curiosity probes, relay-health rankings, and teacher vote posteriors) are strictly advisory.
> 1. **Zero authority:** Memoria never grants permissions, issues or revokes Nexum `TaskLease`s, validates or overrides `WitnessReview` gates or Accords, alters signed `GoalPlan` DAGs, authorizes Comlink `dial`/`answer`/revocations, or mutates frozen model weights.
> 2. **Zero transcripts & observation separation:** Memoria accepts only bounded discrete outcomes and metadata; raw speech, transcripts, prompts, and test answers never enter snapshots, and forecasts/advice never re-enter observed outcome streams.
> 3. **Fail-safe abstention:** Unpinned, missing, stale, tampered (SHA-256 mismatch), noncanonical, or tied Memoria state must abstain without altering authoritative caller controls or baseline routing.

See [Memoria's advisory boundary](https://github.com/WillBeebe/memoria/blob/main/docs/advisory-boundary.md), [Memoria audit and routing](https://github.com/WillBeebe/memoria/blob/main/docs/retention.md), and the [Catena roadmap](https://github.com/WillBeebe/catena/blob/main/ROADMAP.md) for ecosystem context.

---

## 1. Authoritative Gates vs. Advisory Memoria Scope

| Boundary | Authoritative Nectere / Nexum Control | Subordinate Memoria Advisory Scope |
| :--- | :--- | :--- |
| **Model pinning** | `strict_model_pin` / `ExplicitModelPin` and verifier family reserves | `RankRoutes` and `BuildTaperHint` report `OverriddenByGuard: true` (`strict_model_pin`) and never alter a pinned model |
| **Witness separation** | Cross-family `WitnessReview` (`ExcludedFamilies`) and `CausalSoDGraph` | Filtered before ranking (`cross_family_witness_separation`); excluded families cannot win advisory selection |
| **Host placement** | `node_selector` labels, tolerations, quota/429 circuit breakers, [`federation.go`](../internal/comlinkbridge/federation.go) | Peers or candidates failing `MatchesNodeSelector`, `Online`, `HelloVerified`, `AuthQuarantined`, or `FreeSlots > 0` are rejected |
| **Task leases & DAGs** | Signed `GoalPlan` DAGs, `TaskLease` generation fencing, `PathIndex` scopes | Zero lease mutation surface; read-only [`refinement_memory.go`](../internal/swarm/refinement_memory.go) and [`memoria_trial.go`](../internal/swarm/memoria_trial.go) annotate bounded metadata only |
| **Taper catalogs** | [`internal/modeltaper`](../internal/modeltaper/taper.go) Fari 2 bundles and [`overlay.go`](../internal/modeltaper/overlay.go) hash-chained rollback snapshots | `BuildTaperHint` queries `Catalog.Evaluate` and `Catalog.PairKV` read-only without mutating catalogs or blocking upward escalations |
| **Mesh transport** | [`packet_router.go`](../internal/comlinkbridge/packet_router.go) and Fari stream identity pinning ([`fari.md`](fari.md)) | `PartnerTracker` and token-only `SignPartnerHint` frames recommend partner recall without granting connection authority |

---

## 2. SHA-256 Content-Addressed Snapshots & Tamper Rejection

`internal/memrouting` verifies immutable snapshots by explicit 64-hex SHA-256 pins and never relies on mutable pointers during reads:

- **Routing count snapshots (`nectere-memrouting-counts-v1`, [`snapshot.go`](../internal/memrouting/snapshot.go)):**
  - `OpenSnapshot(root, room, versionPin)` delegates bounded, digest-pinned reads (`<= 65536` bytes, `sha256(raw) == versionPin`) to `memoria/pinned.Read`, round-trips `bytes.Equal(json.Marshal(s), raw)` to reject duplicate keys, unknown fields, and noncanonical formatting, and verifies sorted unique `(domain, model)` / `(domain, peer_id)` records plus the canonical `Registry` SHA-256 digest.
  - Mutable `<room>/current` is read only by `CurrentVersion` for compare-and-swap publishing (`SealSnapshot`); `OpenSnapshot` never follows `current`.
- **27-counter `tell-abc-v1` snapshots ([`memoria/reader.go`](../internal/cogitamus/memoria/reader.go)):**
  - `OpenTellSnapshot(root, room, versionPin)` delegates to `cogitamus/memoria.Open`, validating `<= 4096` bytes, SHA-256 digest pin, `12 * Writers` evidence conservation, and abstaining (`Prediction == nil`) on ties.
- **Zero-transcript tokens:** All domain, model, and peer identifiers must satisfy `ValidToken` (`^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$`), preventing prompts, paths, or transcripts from entering counts or snapshots.

---

## 3. Domain Routing, Recent-16 Shift Detection & ModelTaper Bridge

- **Lifetime + recent-16 shift window (`DomainTracker` in [`domain.go`](../internal/memrouting/domain.go)):**
  - Tracks up to 256 `(domain, model)` cells with lifetime `(Hits, Total)` and a 16-outcome rolling bitmask (`Tail16`, `RecentLen <= 16`).
  - `Observe` commits matched rows with sequence compare-and-swap (`expectedRows`); `ObserveSingle` records selective-feedback outcomes from resolved probes.
  - `Profile` falls back to pooled lifetime counts across other domains when a domain is cold (`Pooled: true`), while abstaining (`Abstained: true`) when no candidate has evidence.
- **Shift detection & guarded switching:**
  - `DetectShift` compares the recent-16 rate against the pre-window baseline (`DefaultShiftDropThreshold = 0.20`, `DefaultShiftMinRecent = 8`).
  - `Choose` protects an incumbent using the compiled Fari 4 refrain `switch_domain` ([`policy.fari`](../internal/memrouting/policy.fari)), requiring full matched recent-16 local windows on both incumbent and challenger and `lead >= margin` before displacement.
- **`AdvisoryRouteRanking` & `AdvisoryTaperHint` ([`modeltaper_bridge.go`](../internal/memrouting/modeltaper_bridge.go)):**
  - `RankRoutes` filters candidates against `CallerPolicy` (`strict_model_pin`, `ExcludedFamilies`, `NodeSelector`, health), combines domain rates with read-only `Catalog.Evaluate` and `Catalog.PairKV`, and always preserves `PinnedModel` when `StrictModelPin` is set.
  - `BuildTaperHint` surfaces `Shifted`, `AllowKVReuse`, `RecommendHold`, and `RecommendStep` alongside `modeltaper.Advice`, never blocking `Direction == "up"` escalations ([`model-tapers.md`](model-tapers.md)).

---

## 4. Risk-Directed Curiosity, Budget & Renewal Probes

`ProbeScheduler` ([`curiosity.go`](../internal/memrouting/curiosity.go)) implements sealed-round exploration with strict budget caps:

1. **Sealed round tickets:** `OpenProbeRound()` seals per-domain selections and at most one curiosity or renewal probe before any outcome is observed; double-opening before `ResolveProbe` fails.
2. **Error-debt renewal bursts:** Non-probe leader failures accumulate error debt (`+3` miss, `-2` hit). Reaching `debt >= 18` triggers Fari 4 `restart_probe(debt, budget_left)` to launch a bounded `BurstSize` renewal burst followed by `CooldownTurns`, preempting voluntary trials.
3. **Hard curiosity budget cap:** Every forced probe consumes from `MaxProbesPerWindow` inside `BudgetWindowTurns`. Once `BudgetRemaining() == 0`, `OpenProbeRound` returns `ProbeDomain = ""` (`ProbeReason = "budget_exhausted"`) without exceeding the cap.
4. **Strict outcome verification:** `ResolveProbe` rejects stale, altered, foreign, or incomplete outcome maps without mutating turns, counts, or probe budgets, and never substitutes `false` for missing grades.

---

## 5. Multi-Host Comlink Mesh Partner Selection & Recall

`PartnerTracker` ([`partners.go`](../internal/memrouting/partners.go)) coordinates multi-host mesh partner reliability:

- **Archiving & recall reopening:** `ObservePartner` updates Fari 4 `revise_partner_credit` (`0..8`) and a likelihood ratio (`partnerMatchFactor = 0.70/0.40`, `partnerMissFactor = 0.30/0.60`). Reaching `DefaultArchiveThreshold` (8 consecutive corroborations) marks a partner as archived; `ReopenRecallTrial` reopens an archived partner once `Evidence >= DefaultRecallOpenThreshold` (`8.0`).
- **Continuous contradiction veto:** Fresh contradicting misses drop `Evidence` below `DefaultRecallCloseThreshold` (`4.0`), immediately vetoing a reopened partner (`Vetoed: true`) so stale partners are not trusted after world shifts.
- **Authoritative mesh gates & Fari framing:** `SelectPartner` and `ReopenRecallTrial` check `Online`, `HelloVerified`, `!AuthQuarantined`, `FreeSlots > 0`, and `MatchesNodeSelector` before applying Fari 4 `select_partner`. `SignPartnerHint` / `OpenPartnerHint` transmit only room name, 64-hex version pin, and disagreement counts as nonzero `uint16` tokens over `fari/stream/v1`, and `RecallWithBank` checks `OpenTellSnapshot` + `consult_partner` without allowing peers to inject choices outside the caller's shortlist.

---

## 6. Caller Perspective: Normal Path & Error / Abstention Path

### Normal Path
1. Open a pinned advisor: `adv, err := OpenPinnedAdvisor(os.DirFS(dir), room, trustedPin, modeltaper.Active(), DefaultProbeConfig())`.
2. Evaluate advisory ranking and taper hints inside authoritative bounds: `rank := adv.RankRoutes(domain, candidates, incumbent, st, callerPolicy)` and `hint := adv.BuildTaperHint(domain, incumbent, rank.PreferredModel, st, callerPolicy)`.
3. Optionally seal a curiosity round (`round, err := adv.OpenProbeRound()`), execute work using authoritative caller controls, and commit only verified outcomes (`adv.ResolveProbe(round, verifiedHits)`, `adv.Domains.Observe(...)`, `adv.Partners.ObservePartner(...)`).

### Error / Abstention Path
1. If the snapshot bytes are tampered, unpinned, noncanonical, or missing (`OpenPinnedAdvisor` returns an error and `adv.IsPinned() == false`), or if `CallerPolicy` enforces `StrictModelPin`, `ExcludedFamilies`, or `NodeSelector`, `RankRoutes` / `BuildTaperHint` / `SuggestDomain` return `Abstained: true` or `OverriddenByGuard: true`.
2. If `ResolveProbe` receives a tampered ticket or missing grade map, it returns an error while leaving turns, counters, and probe budgets unchanged.
3. In every error or abstention case, the caller keeps its authoritative `PinnedModel`, baseline incumbent, active `TaskLease`s, and `node_selector` placement untouched.

---

## 7. Measuring Contribution vs. Decision Change (`memoria-impact-v1`)

Operators diagnose whether advisory Memoria routing was consulted and whether it altered a decision via the **since-daemon-start** `memoria-impact-v1` telemetry surface ([`internal/impact`](../internal/impact/)):

- **Process-local, not historical metrics:** Counters live purely in daemon process memory (`coverage: "current_process"`), reset whenever `dag-runner` restarts, and leave durable SQLite metrics ([`internal/metricmemory/frame`](../internal/metricmemory/frame/)) and `dag-ctl memoria metrics --since` completely untouched.
- **Not a success rate, causal claim, or full dispatch comparison:** `changed_share = changed / (same + changed)` measures decision divergence only (`null` / `unavailable` when `same + changed == 0`, never `0%`). Controlled causal efficacy requires paired/sequential trial evidence, not operational counters. Additionally, `dispatch` shadow counterfactual replay (`dispatchShadowComparatorEnabled` in [`task_dispatch.go`](../internal/swarm/task_dispatch.go)) is an **internal compile-time/test gate with no operator configuration switch** and is disabled: `dispatch` `changed` cannot occur, while fast-path uniform/empty-bonus evaluations still emit `same` (`no_effect`) and contested multi-worker dispatches emit `unknown` (`unavailable`). Whenever `same > 0` and `unknown > 0`, `dispatch` `changed_share` therefore evaluates to `0` (`null` if `same == 0`), which is **not evidence of no effect**; operators must read **`unknown` (`unavailable`) first** when inspecting `dispatch`.
- **Zero-transcript boundary & traffic exclusions:** Reports emit only fixed surface, disposition, and reason enums — never prompts, transcripts, task names, file paths, swarm/task IDs, model names, or peer IDs. Nil recorders (`SetImpactRecorder(nil)` / unwired tests), unhydrated swarms on `dispatch` (`duration` runs on hydrated swarms in production), non-live/replay traffic (`DecisionTrafficSourceReplay`), and benchmark/soak runs (`[BENCHMARK-SOAK]` / Jev benchmark env) are not recorded. By contrast, live evaluations when duration actuation is off — including the **default** configuration (`NECTERE_COGITAMUS_MEMORIA` unset or `"forecast"`, leaving `assist` and `trial` false) — **are** recorded on `duration` as `evaluated` and `skipped` (reason `off`), and do **not** increment `consulted`.

### Surfaces & Dispositions

Reports list four surfaces in fixed wire order (`evaluated = skipped + abstained + guarded + advice_only + same + changed + unknown`; `consulted = evaluated - skipped`):

| Surface | What Is Compared | Key Dispositions & Bounds |
| :--- | :--- | :--- |
| `dispatch` | Worker identity at `selectDispatchWorkerForTaskLocked` return with vs. without `MemBonus` | Fast-path counters (`skipped/ineligible`, `abstained`, `guarded/guard`, empty/uniform `same/no_effect`) run with zero extra allocations; the counterfactual shadow Fari comparator is an internal compile-time/test gate with no operator switch (disabled after exceeding the 5% dispatch budget at 8/64 candidates). `changed` cannot occur in production builds, so contested scored dispatches emit `unknown` (`unavailable`) and `changed_share` is always `null` or `0` (not evidence of no effect — inspect `unknown` first). |
| `duration` | Prior entering vs. leaving `durationPriorLocked` | Records `skipped/off` (default unset/`forecast` or `rework`), `skipped/ineligible` (non-assist trial arm or `Generation != 0`), `abstained/missing_pin`, and `abstained/low_evidence`; enforces local evidence `>= 24`, probability gate `0.65`, `Generation == 0`, and bounds `[-2, 2]`. |
| `start_taper` | Existing start-taper hint vs. pre-hint state | Emits note-only hints as `advice_only` (`hint`) and protected/hard-pinned guards as `guarded` (`guard`); never counts hints as `changed`. |
| `partner` | Original peer vs. returned eligible peer in `applyMemroutingHostPartnerSelection` | Guards vetoed/`FailClosedError` selections (`guarded`); compares actual returned peer against original selected peer. |

When counters saturate or invalid enums occur, `complete` becomes `false` and `diagnostics` surfaces `invalid_enums` / `saturated` counts.

### Operator Endpoint & CLI

- **Daemon endpoint:** `GET` / `HEAD /api/memoria/impact` (wired in `cmd/dag-runner`; returns generic `503` when unwired, rejects query parameters with `400`, sets `Cache-Control: no-store`, enforces loopback + single `X-Sidecar-Token` header + `Origin`/`Sec-Fetch-Site` operator checks, and exposes no `/remote/` route).
- **CLI:** `dag-ctl memoria impact [--json]` (reuses local runtime discovery and bounded no-redirect HTTP requests; prints `"since daemon start; not a success rate"`, keeps `unknown` distinct from `same`, renders `nil` `changed_share` as `unavailable`, and reports `404` on older daemons or `503` when unwired without inventing zeroed counts).

---

## 8. Related Docs & Verification

- [README](../README.md) · [cogitamus-planning](cogitamus-planning.md) · [experiments](experiments.md) · [ecosystem](ecosystem.md) · [model-tapers](model-tapers.md) · [model-guides](model-guides.md) · [FIDES](FIDES.md) · [RELAY](RELAY.md) · [fari](fari.md)

Verify locally in `nectere`:

```sh
gofmt -l internal/memrouting internal/impact internal/server cmd/dag-ctl
GOWORK=off GOFLAGS="-mod=readonly" go vet ./internal/memrouting/... ./internal/impact/...
GOWORK=off GOFLAGS="-mod=readonly" go test -race -count=1 ./internal/memrouting/... ./internal/impact/...
GOWORK=off go test -race -short -count=1 -run '^(TestA2_|TestA3_|TestA5_)' ./internal/swarm
GOWORK=off go test -race -short -count=1 -run 'TestMemoriaImpact' ./internal/server ./cmd/dag-ctl
```
