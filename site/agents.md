# Nectere: multi-agent swarms and dynamic DAGs

Nectere (`https://nectere.fyi`) is an Antigravity plugin for coordinating
multi-agent swarms and self-rewriting DAGs over a Two-Plane Board backed by
embedded Nexum v3.1.0 (`https://nexum.fyi`) and optional Mode A Comlink v3
multi-machine mesh (`https://comlink.fyi`).

Source repository: https://github.com/WillBeebe/nectere

## Install in Antigravity

Download `nectere-<os>-<arch>.tar.gz` and `SHA256SUMS` from
https://github.com/WillBeebe/nectere/releases, verify the checksum, and extract
into `~/.gemini/config/plugins`:

```sh
mkdir -p ~/.gemini/config/plugins
tar -xzf nectere-linux-amd64.tar.gz -C ~/.gemini/config/plugins
```

Or build from source:

```sh
git clone https://github.com/WillBeebe/nectere
cd nectere
make test-race
make install
```

Enable **Nectere** under **Customizations -> Installed -> Plugins** in
Antigravity, then type `/nectere` in chat or open **Nectere** in the AuxPane
toolbar.

## Architecture at a glance

- **Dynamic DAGs & Mid-Flight Graph Surgery:** Mutate live graphs via
  `nex_task_mutate` (`split`, `gate`, `tournament`, `hold`, `recover`), with
  generation-fenced `TaskLease` claims and `CausalSoDGraph` witness separation
  (`workers ∩ (reviewers ∪ deciders) = ∅`).
- **Shared Codebase by Default, Surgical Worktrees on Collision:** Disjoint
  workers collaborate directly in the same working tree under `owned_paths`
  exclusive path leases; colliding writes isolate via `git worktree` (local) or
  instant Linux `fuse-overlayfs` CoW mounts (remote), with dirty-tree kill
  protection (`ErrUnmergedChanges`) and disjoint `merge_child`.
- **Mode A Mesh (Opt-In, Zero Default Egress):** Local-only with zero network
  egress by default. When enabled, `nectere-mesh-broker` routes tasks across
  paired machines over encrypted Comlink v3 lanes using 16 live OS telemetry
  signals (`ScoreHost`).
- **Two-Plane Board & Verifiable Proofs:** Append-only `@mention` Discussion
  Plane (`board.jsonl`, zero-token `nex_wait`) interleaved with SHA-256
  content-addressed `WorkReport`s, signed `WitnessReview`s, public /
  3072-bit sealed / `(t,n)`-threshold Paillier Accords, and offline
  `nex_proof_export` / `nectere-proof-verifier`.
- **Native Antigravity Surfaces:** 29 MCP tools (4 eager `alwaysLoad`),
  zero-token Style #3 executable binaries, SEP-1865 inline chat cards
  (`ui://nectere/*`), and the live AuxPane Graph Inspector.

## First swarm walkthrough

See https://github.com/WillBeebe/nectere/blob/main/docs/first-swarm.md or run
from a source checkout:

```sh
make smoke-package TARGET_OS="$(go env GOOS)" TARGET_ARCH="$(go env GOARCH)"
```
