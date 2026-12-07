# Nectere (`nectere`): Nexum-Backed Swarm & Composable DAG Plugin for Antigravity

A self-contained, zero-CGo Go plugin for Antigravity combining **interactive Nexum-backed multi-agent Swarms (`/nectere`)** with **composable declarative YAML DAGs (`/dag`)**, embedding **[Nexum v2.4.0](https://github.com/WillBeebe/nexum)** *inside* the live multi-agent coordination loop as the authoritative coordination kernel.

## Core Architecture: The Two-Plane Board

1. **Commitment Plane (Embedded Nexum v2.4.0):**
   - Persistent per-member Ed25519 identities stored inside an AES-256-GCM encrypted swarm vault (`vault.enc`).
   - Dynamic `GoalPlan` + `CoordinationStore` + generation-fenced `ProtocolV2` `TaskLease` claims.
   - Content-addressed SHA-256 `ArtifactStore` work reports (`nex_work_report` / `nex_artifact_read`).
   - Cryptographically enforced witness separation (`workers ∩ (reviewers ∪ deciders) = ∅`) with blocking or advisory `WitnessReview` dissents.
   - Verifiable multi-agent **Accords**:
     - **Public Accords (`privacy: "public"`):** dynamic proposals (`allow_proposals: true`), weighted tallies, bounded vetoes, and evidence-guarded options.
     - **Paillier Sealed Accords (`privacy: "sealed_paillier"`):** 2048-bit Paillier keypair persisted across restarts (`ExportPrivateState`/`RestoreSealedTallyKey`), CDS94 zero-knowledge ballot validity proofs, non-equivocating veto openings, and verifiable GMR homomorphic tallies.
   - Full offline proof verification (`POST /api/swarms/{id}/verify` or `dag-ctl swarm verify <id>`).
2. **Discussion Plane (`board.jsonl` + Debounced Wake Router):**
   - Append-only `@mention` collaboration feed interleaved with signed Nexum Commitment Cards.
   - Zero-token parking (`nex_wait`) with automatic 200ms burst-coalesced wakeups via Language Server RPCs.
3. **Zero-Spoofing Security & Lifecycle Hooks:**
   - `bin/nectere-mcp` exposes 17 `nex_*` MCP tools over JSON-RPC 2.0 stdio to `dag-runner`.
   - `bin/nectere-hook` (`hooks.json`) stamps HMAC-SHA256 caller identities on `PreToolUse` (preventing workers from forging coordinator or witness identities), injects live board deltas on `SessionStart`/`PreInvocation` with a `<5ms` non-swarm fast path, and guards open leases/ballots on `Stop`.
4. **Workspace Isolation & Zero-HITL Supervision:**
   - Shared-filesystem `owned_paths` exclusive path leases (`workspace: "inherit"`) or isolated `git worktree` branches (`workspace: "worktree"`) with dirty/unmerged kill protection (`ErrUnmergedChanges`).
   - Full Zero-HITL default (`permission_policy: "yolo"` + read-only `dag-coordinator` auto-answering worker `ask_question` prompts), with live AuxPane Attention logging and manual override for `strict` mode.

## First-Class Scoped Agents (`agents/*/agent.md`)

- **`nexum-worker`** (`neon-high`): full coding/research/CLI worker for Nexum Swarms (no native `swarm` tools; pass `model: "flash-lite"` or `"auto:trivial"` for fast exploratory/summary shards).
- **`nexum-verifier`** (`hydrogen-high`): strictly read-only independent witness & Accord voter (zero write/edit/shell/swarm tools).
- **`dag-coordinator`** (`hydrogen-high`, read-only): autonomous Zero-HITL supervisor & Goal-Gate witness judge.
- **`swarm-researcher`** (`neon-high`): Research & GTM coordinator orchestrating Nectere Nexum Swarms.
- **`red-team-auditor`** (`hydrogen-high`, read-only): adversarial DAG auditor.
- **`synthesizer`** (`hydrogen-high`): executive deliverable & memo author.

## Dynamic Live-Catalog Model Routing & Escalation Ladder

Nectere queries the active Language Server model catalog dynamically at runtime (`nex_worker_manage(action="models")` / `dag-ctl models`) and supports `model: "auto"` width-aware tiering:

- **Configurable escalation ladder:** `['flash-lite', 'hydrogen-medium', 'hydrogen-high', 'neon-xhigh']`
- **Horizontal quota-exhaustion fallback:** `flash-lite` spills to `hydrogen-low` -> `hydrogen-medium` -> `hydrogen-high` when Flash Lite remaining quota drops to or below `NECTERE_LITE_QUOTA_FLOOR_PCT` (default `5%`).
- **Dual-family adversarial verifiers:** `opus-high` (Anthropic) + `hydrogen-high` (Google) via `default_witness_strategy: "cross_family"`.

## Starter Pipelines (`pipelines/`)

- **`nexum_swarm_sealed_accord.yaml`**: Interactive Nectere Nexum Swarm (`swarm_mode: nexum`) with dual-family witnesses, Paillier Sealed Accord, and `synthesizer` (`Gemini 4 Neon (XHigh)`) executive brief.
- **`swarm_then_continue.yaml`**: `swarm-researcher` Nexum Swarm -> `continue_session` (`executive_synthesis`) on `Gemini 4 Neon (XHigh)`.
- **`research_audit_synthesize.yaml`**: `swarm-researcher` Nexum Swarm -> composable `uses: ./components/audit_and_synthesize.yaml` sub-DAG (`red-team-auditor` -> `synthesizer`) with `incomplete` recovery branch.
- **`swarm_fork_accord.yaml`**: Nectere Nexum Swarm -> parallel `fork_session` audits (`Gemini 4 Hydrogen (High)` & `Claude Opus 5.5 (High)`) -> Nexum `AccordGate` consensus vote -> synthesis or targeted remediation.

## Quick Start

### Option A: Prebuilt Release Bundle (macOS / Linux)

Download the matching archive (`nectere-darwin-arm64`, `nectere-darwin-amd64`, `nectere-linux-amd64`, or `nectere-linux-arm64`) and `SHA256SUMS` from [GitHub Releases](https://github.com/WillBeebe/nectere/releases), verify the checksum, and extract into `~/.gemini/config/plugins/nectere`:

```bash
sha256sum -c SHA256SUMS --ignore-missing   # or: shasum -a 256 -c SHA256SUMS
mkdir -p ~/.gemini/config/plugins
tar -xzf nectere-<os>-<arch>.tar.gz -C ~/.gemini/config/plugins
```

### Option B: Build from Source

```bash
git clone https://github.com/WillBeebe/nectere.git
cd nectere
make test-race
make install    # builds dag-runner, dag-ctl, nectere-mcp, nectere-hook & symlinks ~/.gemini/config/plugins/nectere
make validate   # runs: agy plugin validate --strict .
```

Enable **Nectere** (`nectere`) in Antigravity under **Customizations -> Installed -> Plugins**, then type `/nectere` or `/dag list` in chat (or open **Nectere** in the Sidebar / AuxPane toolbar).

## Opt-In Comlink Notifications

Comlink terminal notifications (`notify.comlink_contact` in DAGs or `NECTERE_COMLINK_*` environment variables) are **dormant unless explicitly configured**. When enabled, outbound notifications connect only to `api.comlink.fyi` as declared in `sidecars/dag_runner/sidecar.json`.

## License

Apache License 2.0 — see [LICENSE](LICENSE).
