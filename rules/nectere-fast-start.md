---
trigger: always_on
description: Compact Turn-1 fast-start directive for Nectere swarms to avoid wasted schema or playbook round-trips.
---

1. If Turn-0 `<nectere_fast_start>` is present, skip `nex_swarm_init` and execute straight away with its `swarm_id` and signed tasks.
2. Otherwise, when launching Nectere (`/nectere` or multi-track work), call eager `nex_swarm_init` directly on **Turn 1** BEFORE repo exploration.
3. Never waste a turn reading MCP schema JSON files; invoke `nex_*` MCP tools directly (`nex_swarm_init` is eager).
4. Do not spend Turn 1 reading `skills/nectere/SKILL.md` before `nex_swarm_init`; consult it later only if advanced flows require it.
5. Supply `goal_purpose`, `title`, and `auto_settle: true` (plus `guided_review: true` for explicit `/nectere`); local roots default to `cogitamus`.
6. Share `[Open Nectere graph](sidecar://nectere/dag_runner/?view=aux)` right after init returns the swarm ID.
