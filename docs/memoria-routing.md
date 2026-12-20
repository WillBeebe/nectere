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
  - `OpenSnapshot(root, room, versionPin)` bounds reads via `io.LimitReader(f, 65537)` (`<= 65536` bytes), verifies `sha256(raw) == versionPin`, round-trips `bytes.Equal(json.Marshal(s), raw)` to reject duplicate keys, unknown fields, and noncanonical formatting, and verifies sorted unique `(domain, model)` / `(domain, peer_id)` records plus the canonical `Registry` SHA-256 digest.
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

## 7. Related Docs & Verification

- [README](../README.md) · [cogitamus-planning](cogitamus-planning.md) · [experiments](experiments.md) · [ecosystem](ecosystem.md) · [model-tapers](model-tapers.md) · [model-guides](model-guides.md) · [FIDES](FIDES.md) · [RELAY](RELAY.md) · [fari](fari.md)

Verify locally in `nectere`:

```sh
gofmt -l internal/memrouting
GOWORK=off GOFLAGS="-mod=readonly" go vet ./internal/memrouting/...
GOWORK=off GOFLAGS="-mod=readonly" go test -race -count=1 ./internal/memrouting/...
```
