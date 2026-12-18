# Hygiene: leave no trace

Nectere already asks agents to keep source files under 1,500 lines and flags leftover worktrees. The hygiene practices extend that pattern to other things agents leave on a machine.

## Practices

| Class | What it measures | Reclaim | Default mode |
| --- | --- | --- | --- |
| `go_cache` | Go build cache (`GOCACHE`), `<00..ff>/*-a` and `*-d` files only | Least recently used entries until the cache fits 90% of the budget, never newer than the age floor | `shadow` |
| `go_tmp` | `go-build<digits>` and `Test<Name><digits>` dirs in the system temp dir | Dirs older than the age floor that no process is using | `shadow` |
| `member_tmp` | Leftover run and member temp roots under `/tmp/nx-<uid>/` | Dirs older than 6 hours that no swarm holds and no process is using | `shadow` |

Modes are `off`, `shadow` (log what `auto` would remove), `advisory` (also show a one-line SessionStart reminder) and `auto` (reclaim).

## Settings

| Variable | Default | Meaning |
| --- | --- | --- |
| `NECTERE_ADV_WORKTREE` | `auto` | Mode for leftover worktrees (`auto` emits a SessionStart advisory and prunes clean, merged Nectere-managed orphans and prunable admin metadata; never deletes unmanaged, dirty, unmerged, locked, or active worktrees) |
| `NECTERE_ADV_GOCACHE` | `shadow` | Mode for `go_cache` |
| `NECTERE_ADV_GOTMP` | `shadow` | Mode for `go_tmp` |
| `NECTERE_ADV_MEMBER_TMP` | `shadow` | Mode for `member_tmp` |
| `NECTERE_GOCACHE_MAX_GB` | `20` | Go cache budget |
| `NECTERE_GOCACHE_MIN_AGE` | `3h` | Never trim cache entries newer than this |
| `NECTERE_GOTMP_MIN_AGE` | `2h` | Never reap temp dirs newer than this |
| `NECTERE_SCRATCH_ROOT` | `/tmp/nx-<uid>` | Root for per-run temp dirs |
| `NECTERE_BROKER_TRIMPATH` | on | Set `0` to stop adding `-trimpath` to brokered Go builds |
| `NECTERE_BROKER_SCRATCH` | on | Set `0` to stop giving brokered runs a private temp root |
| `NECTERE_HYGIENE_ADVISORIES` | on | Set `0` to hide the SessionStart line and worker rule |

## Commands

| Command | What it does |
| --- | --- |
| `dag-ctl hygiene status [--json]` | Print the last census |
| `dag-ctl hygiene scan` | Run the census as you and write the shard |
| `dag-ctl hygiene reclaim [--class go_cache,go_tmp] [--dry-run]` | Reclaim. Explicit classes run as `auto`; without `--class`, only rules already in `auto` delete |
| `dag-ctl hygiene report [--since 168h]` | What each rule removed or would have removed |
| `dag-ctl hygiene doctor` | Check host settings and print fixes. Changes nothing |
| `dag-ctl hygiene doctor --history [--peer NUMBER] [--origin NUMBER] [--json]` | Preview the runner's shared history export policy from its environment. Peer numbers are masked and pins are omitted. |

`dag-runner` runs a census at boot and every hour. It reclaims only for rules in `auto`, and waits while the build broker has work in flight.

To have `dag-ctl hygiene doctor` check a local disk guard for whole-cache purges, set `NECTERE_DISK_GUARD_SOURCE` to the absolute path of its Go source file. The check is optional and reads only the file you select.

## Safety rules

- Delete only what can be regenerated (caches, temp dirs) or what Nectere created and still owns.
- A path must be absolute, clean, strictly inside an allow-listed root, owned by the current user and free of symlinks. Protected roots include home, `~/repos`, `~/memory` and system directories.
- Host state under `~/.gemini` is protected. Only descendants of `~/.gemini/<host>/plugin_data` inside an allowed scratch root qualify for cleanup. The `plugin_data` directory itself stays protected.
- Nothing in use: an age floor, plus a `/proc` scan for any process whose working directory, executable or open files are inside the path.
- Never kill by name. The only processes ever signalled are ones whose working directory is inside a per-run temp root being removed.
- Every reclaim appends one line to `<plugin data>/hygiene/reclaims.jsonl`: class, mode, items, bytes, cutoff and who ran it.
- On a permission error or an exhausted time budget, skip and count. Never retry with more force.
