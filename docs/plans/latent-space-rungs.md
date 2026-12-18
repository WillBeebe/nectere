# Latent-Space Collaboration Rungs (Nectere + Nexum)

**Governing rule:** *Think in vectors; settle in bytes.* Latent space is a substitute for lossy English decode/prefill loops inside a trusted worker coalition — never for Nexum’s cryptographic kernel, consensus, fencing, or cross-family Separation of Duties (SoD).

The machine-checked policy and capability schedule live in:
- [`internal/latent/latent_policy.fari`](../../internal/latent/latent_policy.fari) — Rung 2 transfer, token-bound, and advisory-only probe gates (compiled via `faric` into `latent_policy_gen.go`).
- [`internal/latent/latent_roadmap.fari`](../../internal/latent/latent_roadmap.fari) — codified capability registry (`active` vs. `deferred_rung1` / `deferred_rung3`) and the Rung 3 crystallization-edge stub (compiled into `latent_roadmap_gen.go`).

---

## Rung 2 — Active (Same-Family Open-Weights / MLX / vLLM)

Shipped in `nexum` and `nectere` without modifying any Nexum cryptography or breaking the Fari v1 wire format:

1. **Nexum `CausalSoDGraph` latent taint** (`nexum/nex/causal_sod.go`, `nexum/nex/causal_sod_latent_test.go`):
   - Adds `ActorIdentity.LatentTaintIDs` (`omitempty`, max 64, validated IDs) and `ErrLatentTaintViolation` (wrapping `ErrCausalSoDViolation` and `ErrForkTaintViolation` so existing fail-closed guards reject latent-tainted actors automatically).
   - Namespaces Union-Find nodes (`c:` for conversation/fork IDs vs. `l:` for latent taint IDs) so a `LatentTaintID` cannot collide with an unrelated `ConvID`.
   - Rejects latent-tainted actors as fresh remediation reviewers and adds `RecordLatentTaint` / `AreLatentTainted`.
   - **Follow-up on next `nexum/v3` bump:** once `nectere/go.mod` moves past `v3.5.1-0.20261216071147-af947ecbe996`, forward `TaintRegistry.TaintIDs(pubID)` into `nex.ActorIdentity.LatentTaintIDs` inside `internal/swarm/commitment/v3/causal.go` (and `BuildSwarmCausalSoD`) so offline `CausalSoDProofBundle` exports carry latent taint natively.
2. **Fari v1 latent packets & FSQ codec** (`internal/latent/packet.go`):
   - Reserved magic prefix `0xfe4c, 0xfe41` (disjoint from Nectere’s `0xfd00..0xfdff` UTF-8 byte tokens, so `describeFrame` never treats latent packets as text).
   - 16-token (32-byte) big-endian header carrying version, payload kind (`vq_codes`, `kv_ref`, `probe_signal`, `steering_ref`), flags, 8-byte model-fingerprint SHA-256 prefix, 8-byte coalition-taint SHA-256 prefix, layer index, codebook metadata, payload length, and 16-bit payload SHA-256 prefix.
   - Multi-frame chunk/assemble helpers (`<= 4,096` tokens/frame, `<= 65,536` tokens = 128 KiB per assembled Fari v1 stream) plus deterministic Finite Scalar Quantization (`EncodeFSQ` / `DecodeFSQ`).
3. **Fail-closed taint gate & same-host KV broker** (`internal/latent/taint.go`, `internal/latent/kv_broker.go`, `internal/swarm/latent.go`):
   - `Manager.Fari` inspects `0xfe4c, 0xfe41` latent frames before delivery and checks `LatentPolicyTransferAllow` + `LatentPolicyTokenBounds` (rejecting any verifier/coordinator involvement, existing review relationship, remote `kv_ref`, or cross-checkpoint `kv_ref`).
   - Delivered latent packets record symmetric `(sender, peer, taintID)` edges in `liveSwarm.latentTaint`; `WitnessReview` blocks any reviewer tainted with the task assignee before journaling the review.
   - `KVBroker` stores ephemeral local KV-slice bytes by SHA-256 with a byte cap and issues compact single-frame `kv_ref` tokens so raw MB/GB KV tensors never cross Fari JSON or Comlink WAN relays.
4. **Advisory-only hidden-state probe & Jev ingest** (`internal/latent/probe.go`, `internal/server/latent.go`, `experiments/latent-rung2/`):
   - Pure-Go ridge probe (`FitRidge`, `Score`, SHA-256-pinned weights under domain `nectere.latent.probe.weights.v1\x00`) predicting `(uncertainty, stall, defect_risk)`.
   - Evaluated solely through `LatentPolicyProbeAdvisory` (default mode `shadow`). Possible actions are strictly `escalate_witness`, `escalate_model`, `compact_candidate`, `taper_candidate`, and `hold` — **never** `approve` or `skip_witness` (per Fari’s `results.md` 110/110 dispute-collapse finding).
   - Authenticated routes: `POST /api/telemetry/jev/latent/probe`, `GET /api/telemetry/jev/latent/probe`, `GET /api/telemetry/jev/latent/taint`.
   - Loopback MLX/vLLM-ready bridge script: `experiments/latent-rung2/probe_bridge.py` (includes stdlib-only `--self-test`).

---

## Saved for Later — Rung 1 (Proxy-Latent on Closed APIs)

Target: existing closed harnesses (`Antigravity`, `Claude`, `Cursor`, `Codex`, `OpenCode`) with zero weight or KV-tensor access.

| Capability ID | Status | Scope & Notes |
| :--- | :--- | :--- |
| `r1_prefix_fork_trees` | `deferred_rung1` | Automate multi-worker `kv-prefix-primer` (`agents/kv-prefix-primer/agent.md`) warm-once → `fork_from` trees for `>= 4` sibling `RoleWorker` tasks, while keeping `RoleVerifier` strictly unforked under `CausalSoDGraph`. Measure cache-read ratio and TTFT via existing Jev telemetry. |
| `r1_fari_discrete_pointers` | `deferred_rung1` | Use compact Fari v1 `uint16` codebook messages as low-entropy retrieval pointers between workers alongside `status_digest` polling (`docs/token-efficiency.md`) and `emergent-knowledge-crystallizer` at stage boundaries. |
| `r1_bandit_task_embeddings` | `deferred_rung1` | Extend `internal/decisions/experiment_bandit.go` beyond the current 21-dim one-hot vector (`BanditFeatureDim = 21`) with compact continuous task-state features (e.g., deterministic hashed/projected task-graph stats or lightweight local embeddings) to cut text-prompted Jev taper/compaction calls (`prompt_taper.go`, `prompt_compact.go`). Gate rollout behind `experiment_schedule.fari` and mSPRT. |

**Promotion criteria:** Enable one capability at a time under `shadow` → `ab` in `internal/decisions/experiment_schedule.fari`, pass SRM + mSPRT cost/WTU win without gen-1 acceptance drop, then flip `defer "deferred_rung1"` → `grant "active"` in `latent_roadmap.fari`.

---

## Saved for Later — Rung 3 (Heterogeneous Open-Weights & Steering)

Target: multi-family self-hosted open-weights fleets (e.g., heterogeneous vLLM/SGLang/MLX Comlink peers).

| Capability ID | Status | Scope & Notes |
| :--- | :--- | :--- |
| `r3_crystallization_gate` | `deferred_rung3` | Enforce `LatentRoadmapCrystallizationRequired` inside `ProtocolSpecV3` stage transitions: any `work`/`speculative` → `review`/`accord`/`terminal` edge from a latent-tainted coalition must emit a discrete, offline-verifiable artifact (text, unified diff, or structured JSON) + SHA-256 digest before a fresh, untainted witness or Accord can open. Prevents "latent rot" across checkpoint upgrades for `obligation`, `Vestigium`, and `Fides`. |
| `r3_pinned_steering_vectors` | `deferred_rung3` | Extend `fari/model-guides/v1` (`docs/model-guides.md`) so an open-weights grant can optionally carry a SHA-256-pinned steering vector, soft prompt, or LoRA digest alongside the compiled Fari 2 `grant`/`deny` table and freeze that digest between claim and report. Unlock `steering_ref` in `transfer_allow` (`rung_level = 3`). |
| `r3_c2c_coalition_fuser` | `deferred_rung3` | Allow pairwise Cache-to-Cache (C2C) learned KV fusers *strictly inside* worker-only coalitions (`sender_role == "worker" && peer_role == "worker"`), never across a worker → witness boundary. Pin the fuser’s weight SHA-256 into `ProtocolSpecV3.SpecDigest()`, freeze it at claim, and join both peers in the same `LatentTaintID` equivalence class. |

**Promotion criteria:** Require Rung 2 benchmarks on real MLX/vLLM checkpoints, `r3_crystallization_gate` enforced before enabling `r3_c2c_coalition_fuser`, and zero cross-family witness regressions on held-out dissent tests.
