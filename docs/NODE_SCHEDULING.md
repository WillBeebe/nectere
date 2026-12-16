# Node Scheduling: Labels, Taints, and Selectors

Nectere places workers on Comlink mesh hosts by scoring every candidate
(`internal/comlinkbridge/federation_scoring.go`). As a mesh grows, raw scores
stop being enough: operators want to say *"only hosts with git_ref"*, *"keep
this off the ephemeral sandbox unless nothing else fits"*, or *"Alice's
workstation only takes work that explicitly opts in"*. Node scheduling adds
Kubernetes-style **labels**, **taints**, **tolerations**, and **node
selectors** on top of the existing scorer. The scorer keeps deciding
*which* eligible host is best; labels decide *which hosts are eligible*.

## Editing the MCP field descriptions

Edit [node_sched_desc.fari](../internal/mcp/node_sched_desc.fari) for the
descriptions of `node_selector`, `preferred_node_selector` and `tolerations`
returned by `tools/list`. The scheduling algorithm stays in Go.

Run `make build-mcp` to rebuild just the bridge. With `faric` on PATH,
[schedgen](../internal/mcp/schedgen/main.go) compiles the program to Go,
runs it with `-plan` and checks the three completed routes against the
static reader. A mismatch fails the build. The generated constants live
in `dist/.fari/`. A Go overlay gives them the original package filename
so builds can reproduce the previous binary. Run `make generate-fari`
to inspect just the generated file.

Without `faric`, Make evaluates the same limited Fari syntax locally.
Each route uses consecutive `<part>` frames from A, one `<end>` and a
`serve` of that receipt. Keep each quoted fragment within 128 printable
ASCII bytes. Plain `go build` and `go test` embed and read the source at
startup. Use the Make targets for byte-identical builds.

## How a host is scored today

1. **Hard rejects** (any one removes the host): offline, protocol too old,
   hello not verified, not allowlisted, rejects self-calls, capacity
   telemetry stale (>90s), auth quarantine, too few free slots,
   `require_git_ref` unmet, required host kind or capabilities missing,
   missing Mode-B tools, low RAM/disk/swap headroom, quota exhausted.
   Node scheduling adds `untolerated_taint`, `node_selector_mismatch`, and
   `invalid_node_placement`.
2. **Capacity score**: `4*min(free_slots,cap) + 4*min(cores,cap) + 3*idle% +
   4*min(mem_GiB,cap)` minus swap and CPU-pressure penalties
   (caps: light 8 cores / 16 GiB / 16 slots, heavy 64 / 64 / 32).
3. **Affinity bonuses/penalties**: local +300 (−250 degraded, −500 under
   `prefer_mesh`), role match +120, git_ref +75, preferred host kind +140,
   warm repo +150, warm Go cache +50, dual lane +40, sticky host bonus,
   quota headroom, wake-latency and RTT penalties, spread/anti-affinity.
4. **Node scheduling deltas**: preferred selector match +250
   (`ScoreNodePreferredSelectorBonus`); −300 per untolerated
   `PreferNoSchedule` taint (`ScoreNodePreferNoSchedulePenalty`).

## Label sources and precedence

Every candidate host gets one merged label set:

| Source | Who controls it | Prefix | Precedence |
| --- | --- | --- | --- |
| **System** | Derived by the coordinator from capacity telemetry | `nectere.io/` (reserved) | Highest |
| **Operator** | Coordinator-local file `NECTERE_NODE_LABELS_FILE` | any non-reserved | Middle |
| **Self** | Each host advertises via `NECTERE_NODE_LABELS` | any non-reserved | Lowest |

Self labels are peer-controlled and therefore untrusted: they can never set
`nectere.io/*`, and oversized sets (>64 labels, >16 taints) are dropped. The
operator file lets a coordinator override what a host claims about itself.

### System labels

| Label | Example | Meaning |
| --- | --- | --- |
| `nectere.io/host` | `alice-workstation` | Host label |
| `nectere.io/role` | `worker` | Role hint (`general` if unset) |
| `nectere.io/locality` | `local` / `remote` | Relative to the coordinator |
| `nectere.io/size` | `small` / `medium` / `large` | <16, <48, ≥48 cores |
| `nectere.io/cpu-cores` | `64` | Numeric; works with `>` / `<` |
| `nectere.io/mem-gib` | `128` | Numeric |
| `nectere.io/git-ref` | `true` | Supports git_ref remote workspaces |
| `nectere.io/dual-lane` | `true` | Dual-lane bulk channel ready |
| `nectere.io/gocache` | `warm` / `cold` | Go build cache state |
| `nectere.io/accepts-work` | `true` | Accepts calls from this coordinator |
| `nectere.io/host-kind.<kind>` | `true` | Advertised host kinds |
| `nectere.io/tool.<tool>` | `true` | Advertised tools |
| `nectere.io/capability.<cap>` | `true` | Advertised federation capabilities |

## Taints and tolerations

A taint repels work: `key=value:Effect` or `key:Effect` (the effect is
required).

- `NoSchedule`: hard. Tasks without a matching toleration cannot land.
- `PreferNoSchedule`: soft. −300 per untolerated taint; still eligible.

Tolerations on a spawn: `key=value:Effect`, `key:Effect`, `key` (any value
or effect), or `*` (tolerate everything).

## Selector syntax

Comma-separated terms, all ANDed (max 32 terms):

```
k=v   k==v   k!=v   k in (a,b)   k notin (a,b)   k   !k   k>N   k<N
```

As in Kubernetes, `k!=v` and `k notin (...)` match when `k` is absent.

## Configuration

Self labels/taints (any host, set in its environment, e.g. `nectere.env`):

```bash
NECTERE_NODE_LABELS="owner=alice,env=workstation"
NECTERE_NODE_TAINTS="dedicated=alice:NoSchedule"
```

Operator file (coordinator only), keyed by host label or 128-char peer
number, hot-reloaded within ~5s of a change:

```json
{
  "version": "nectere/node-labels/v1",
  "nodes": {
    "mesh-sandbox": {
      "labels": {"env": "sandbox", "lifetime": "ephemeral"},
      "taints": ["ephemeral=true:PreferNoSchedule"]
    },
    "alice-workstation": {
      "labels": {"owner": "alice"},
      "taints": ["dedicated=alice:NoSchedule"]
    }
  }
}
```

Invalid values in any of those three inputs are ignored and logged as
warnings at `dag-runner` startup.

## Using it

`nex_worker_spawn` accepts `node_selector`, `preferred_node_selector`, and
`tolerations` at the top level (default for all members), per member, and
per pool (applies to `transport="auto"` and `transport="comlink"`). Both
`node_selector` and untolerated `NoSchedule` taints fail closed even under
`transport="auto"` — if no host (including local) satisfies them, the spawn
returns an error rather than silently landing locally:

```json
{
  "name": "builder", "n": 4, "brief": "...",
  "node_selector": "nectere.io/git-ref=true,nectere.io/size in (medium,large)",
  "preferred_node_selector": "owner=alice",
  "tolerations": "dedicated=alice:NoSchedule"
}
```

`nex_federation_peers` accepts `node_selector`, `tolerations`, and
`show_labels` (include `nectere.io/*` system labels), marks non-matching or
untolerated peers ineligible (`node_selector_mismatch` / `untolerated_taint`),
ranks eligible matches first, and prints `labels=[...]` and `taints=[...]`
per peer so you can preview where a selector would land before you spawn.

## Example policies

- **Share half a workstation with a friend's mesh**: on that workstation set
  `NECTERE_NODE_TAINTS="dedicated=alice:NoSchedule"`; Alice's coordinators
  spawn with `tolerations: "dedicated=alice"`. Slot limits still come from
  `MAX_LOCAL_ACTIVE` and per-peer inbound policy.
- **Keep work off an ephemeral sandbox unless needed**:
  `ephemeral=true:PreferNoSchedule` on the sandbox host.
- **Builds only on big git_ref hosts**:
  `node_selector: "nectere.io/git-ref=true,nectere.io/cpu-cores>31"`.
