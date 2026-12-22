---
trigger: model_decision
description: >-
  Route multi-agent work through Nectere (/nectere / nex_*) when the user
  explicitly invokes /nectere (always honor /nectere, including single-task
  guided runs with 1 worker + 1 verifier and guided_review: true) or when
  parallelism, cross-host federation, dirty-repo coordination, or independent
  verification pays off. On implicit routing without /nectere, skip Nectere for
  1-2 file edits, sequential steps, or a single subagent; use Nectere for 3+
  parallel tracks, cross-host Comlink execution, dirty multi-session repo
  contention via nex_workspace, or independent verifier-gated / Accord /
  tournament work. Cap <=6-task swarms at <=4 archetypes.
---

# Nectere Escalation & Routing Ladder

Apply this decision ladder before spawning a Nectere Nexum Swarm (`nex_swarm_init`). If Turn-0 `<nectere_fast_start>` is already present, skip `nex_swarm_init` and proceed straight to execution; otherwise call eager `nex_swarm_init` on Turn 1 BEFORE repo exploration and never waste a turn reading `SKILL.md` or MCP schema JSON files first:

## 0. Explicit `/nectere` Carve-Out (Always Honor User-Invoked `/nectere`)
- Whenever the user **explicitly invokes `/nectere`** — even for a single task or a 1–2 file edit — **always honor `/nectere`**.
- Launch a minimal guided swarm with `nex_swarm_init(..., guided_review=true)`, **1 `worker`**, and **1 independently enrolled `verifier`** (`start_parked: true`, pinned in `witnesses` on `nex_task_create`) rather than bypassing Nectere or reducing quorum.

## 1. When to Skip Nectere on Implicit Routing (No `/nectere` Invocation)
- **1–2 file edits** or a single obvious patch path (unless the user explicitly invoked `/nectere` or requested independent verification).
- **Sequential steps** with tight step-by-step data dependencies (`<3` independent tracks).
- **Single subagent** research, review, or focused implementation where independent witness separation adds overhead without value.
- **Low remaining budget** (`<25%`) or already at `depth >= max_depth`.

## 2. When to Use Nectere (`/nectere` / `nex_*`)
- **Explicit `/nectere` requests:** Single-task guided runs (`guided_review: true`, 1 worker + 1 verifier) or multi-track interactive swarms.
- **3+ parallel tracks & greedy compute decomposition:** Disjoint modules, shards, or files that can execute concurrently at `t=0` (`cost_tier: "trivial"` -> `micro-shard-scout` on `flash-lite`, `"standard"` or wide `"complex"` (`>=6`) -> `flash-next`, narrow `"complex"` (`<6`) -> `pro`, `"critical"` -> `pro-max` / `pro-next`). During DAG planning and refinement, be greedy with compute: target **half (`50%`) of available compute slots** and heavily decompose work into independent parallel tasks with minimal serial `depends_on` edges.
- **Cross-host Comlink execution:** Remote builds, tests, or `verifier_farm` offloading across verified Comlink v2 peers (`transport: "auto"`, `comlink_peer: "auto"`).
- **Dirty multi-session repo contention:** Active sibling sessions or concurrent edits on the same checkout — coordinate through `nex_workspace` (`status`, `claim`, `note`, `message`, `read`) and never revert peer-owned dirty paths or run `git add -A`.
- **Independent verifier-gated, Accord, or tournament work:** High-stakes changes requiring `workers ∩ witnesses = ∅`, `cross_family` blocking reviews (`block_fast`), Public or Paillier Sealed Accords (`nex_accord_open`), or competing hypothesis races (`prune`).
- **Worker model default:** Coordinators spawn workers with omitted `model`, `model: "auto"`, or `model: "auto:<tier>"` and reserve concrete `model` + `strict_model_pin: true` (or `allow_spillover: false`) for exact-model experiments (bare concrete worker models are soft starting hints; concrete verifier models stay fixed).

## 3. Small-Swarm Archetype Cap
- On swarms with **`<=6` tasks** (or `<8` members), **cap active archetypes at `<=4`** and omit standing daemons (`throughput-pacer-daemon`, `comlink-event-sentinel`, `tree-budget-treasurer`).
