# Dependency Policy, Pinned Sibling Schedule, and Verification

Nectere depends on sixteen sibling modules and a version of its own v1 helper interface in the root Go module ([go.mod](../go.mod)) and maintains a separate nested Go module for the Claude TUI ([claude/tui/go.mod](../claude/tui/go.mod)). This document defines the upgrade schedule, module ownership, extension compatibility recheck, and automated verification workflow implemented by [scripts/check-dependencies.py](../scripts/check-dependencies.py) and [.github/workflows/dependencies.yml](../.github/workflows/dependencies.yml).

The optional [Linux decision view](decisions.md#optional-linux-view) uses its own [Go module](../tools/decisionfs/go.mod). Check its dependencies separately with `go mod verify`, `go mod tidy -diff` and `go test ./...` in that directory on Linux.

## Upgrade Schedule and Governance

1. **Hold steady through the first four consolidation PRs.** Do not bump sibling or third-party module pins during the initial structural PRs (shared generator, tier policy extraction, shared command builds, and MCP dispatch split) unless an urgent security or correctness fix is required.
2. **Weekly review cadence.** The release maintainer reviews pending sibling and third-party upgrades weekly (every Monday; scheduled CI runs weekly via `.github/workflows/dependencies.yml`).
3. **Prefer tested tags.** Replace pseudo-versions with tested semantic-version tags as upstream repositories cut releases. Every remaining pseudo-version must carry a recorded capability, revision, owner, and next review date in the table below.
4. **Urgent fixes in dedicated PRs.** Critical security or protocol fixes may land outside the weekly cycle in their own isolated dependency PR.
5. **One upgrade per PR (or smallest coupled group).** Upgrade a single dependency per PR whenever possible. When upstream modules are coupled (for example, `testis` depends on `speculum`, and both depend on `nexum/v3`; or `nectere-extensions` pilot manifests declare `nectere` and `nexum` ranges), move only the smallest coupled group together and document the coupling in the PR description.
6. **Review the full selected module graph.** Inspect the complete `go list -mod=readonly -m all` diff against the merge base or last green build — not only direct `go.mod` edits — for both the root and `claude/tui` modules.
7. **No local `replace` directives in commits or releases.** Committed `go.mod` files and release candidates must never contain `replace` directives. Test local sibling checkouts using a temporary `-modfile` copy (see [Testing candidate sibling checkouts locally](#testing-candidate-sibling-checkouts-locally)).
8. **Revert together on failure.** If clean-cache downloads, module verification, signed handoff integration, or consumer tests fail, revert the dependency upgrade and its dependent code or extension lockfile changes together.

## Pinned Sibling Modules (Root `go.mod`)

[go.mod](../go.mod) selects sixteen sibling modules under `github.com/WillBeebe/`. Nine use tagged releases (`catena-kit/portus v0.1.0`, `catena-kit/speculum v0.1.0`, `comlink v1.6.0`, `eventum v0.2.0`, `instantia v0.1.0`, `mater v0.2.0`, `memoria v0.1.0`, `nectere-extensions v1.2.0`, and `nexum/v3 v3.9.0`). Seven use pseudo-versions. The Fabrica revision includes strict grants used by the [Conspectus experiment](conspectus.md). Comlink and Nexum move together for the [obligation handoff](obligations.md).

`scripts/check-dependencies.py` validates that every `github.com/WillBeebe/*` requirement in `go.mod` matches this table so schedule metadata cannot silently drift from the pinned build.

The `obligation-handoff` suite runs the [two-way transfer and manager restart checks](obligations.md#exercise-the-complete-handoff) with the selected Nexum and Comlink modules. Nectere uses Nexum’s `Spec.ReadSnapshot` to build a manifest from one verified replay. Comlink applies a verified suffix atomically with `Store.ApplySuffix`. Manager activation still verifies the entire pinned manifest independently.

| Module | Pinned Version | Kind | Revision | Required Capability & Consumers | Coupled Modules | Owner | Next Review |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `github.com/WillBeebe/catena-kit/portus` | `v0.1.0` | `tag` | `v0.1.0` | Indirect companion helper dependency for transfer verification | `nectere-extensions` | Release maintainer (extensions) | `2026-12-28` |
| `github.com/WillBeebe/catena-kit/speculum` | `v0.1.0` | `tag` | `v0.1.0` | Indirect companion helper dependency for build verification | `nectere-extensions` | Release maintainer (extensions) | `2026-12-28` |
| `github.com/WillBeebe/comlink` | `v1.6.0` | `tag` | `v1.6.0` | Encrypted obligation replication (`cmd/nectere-obligations` integration test) and public Comlink endpoint library (`delivery`, `introduction`, `actioncard`, and `//go:build !google3` `handset` with binary data-channel v2 framing and `BindBinaryCall`) (`internal/comlinkbridge`) | `nexum/v3` | Release maintainer (cooperation / comlink) | `2026-12-28` |
| `github.com/WillBeebe/concordia` | `v0.0.0-20261213220600-37f632836c2d` | `pseudo-version` | `37f632836c2d` | Quorum-checked sample-weighted numerical aggregation (`internal/aggregation`, `internal/swarm`) | `nexum/v3` | Release maintainer (cooperation) | `2026-12-28` |
| `github.com/WillBeebe/eventum` | `v0.2.0` | `tag` | `v0.2.0` | Durable review repair and wake recovery over the authenticated review port (`cmd/dag-runner`, `internal/server`, `internal/swarm`) | `mater`, `nexum/v3`, `vestigium` | Release maintainer (orchestration) | `2026-12-28` |
| `github.com/WillBeebe/fabrica` | `v0.1.1-0.20261218054245-8ce383d3c4ea` | `pseudo-version` | `8ce383d3c4ea` | Compute inventory, admission control, and budget accounting (`cmd/nectere-compute`, `internal/compute`, `internal/engine`, `internal/exchange`, `internal/fabricaadmit`, `internal/comlinkbridge`) | `pactum`, `nexum/v3` | Release maintainer (compute) | `2026-12-28` |
| `github.com/WillBeebe/fari/wire` | `v0.0.0-20261223010157-3c7ceace12a8` | `pseudo-version` | `3c7ceace12a8` | [Fari wire](https://github.com/WillBeebe/fari/tree/3c7ceace12a8166ad723539c6bc99d22eee62b61/wire) checked four-track conversations, worker receipts and signed million8 audio and video observations (`internal/conversation`, `internal/server`, `fari`) | `comlink`, `nexum/v3` | Release maintainer (voice) | `2026-12-28` |
| `github.com/WillBeebe/forum` | `v0.0.0-20261213220523-8840e4b6371b` | `pseudo-version` | `8840e4b6371b` | Signed peer capability discovery and directory filtering (`internal/discovery`, `internal/mcp`) | None | Release maintainer (cooperation) | `2026-12-28` |
| `github.com/WillBeebe/instantia` | `v0.1.0` | `tag` | `v0.1.0` | Signed behavioral evidence and approved calendar replay (`internal/swarm`) | `nexum/v3` | Release maintainer (cooperation) | `2026-12-28` |
| `github.com/WillBeebe/mater` | `v0.2.0` | `tag` | `v0.2.0` | Restartable single-owner lifecycle loops, bounded decision caches, task polling, and verified effect recovery (`runtime/activity`, `runtime/decision`, `runtime/taskpoll`, `internal/turnloop/runtime`) | `eventum`, `nexum/v3` | Release maintainer (orchestration) | `2026-12-28` |
| `github.com/WillBeebe/memoria` | `v0.1.0` | `tag` | `v0.1.0` | [Visual memory transfer](../cmd/nectere-live/transfer-study.md), [Consilium](../experiments/consilium/README.md) local peer selection and two-swarm replay, and the [local metrics frame](metrics-history.md) (`internal/consilium`, `experiments/consilium`, `internal/metricmemory`) | None | Release maintainer (cooperation) | `2026-12-28` |
| `github.com/WillBeebe/nectere` | `v1.29.0` | `tag` | `v1.29.0` | Protocol v1 compatibility for in-process companion tests (`internal/exttest`) | Test dependency only | Release maintainer (extensions) | `2026-12-28` |
| `github.com/WillBeebe/nectere-extensions` | `v1.2.0` | `tag` | `v1.2.0` | Zero-token helper implementations (`helpers`) and signed extension packages (`internal/execagents`, `internal/mcp`, `internal/swarm`, `extensions.lock.json`) | `nectere` `[1.29.0, 3.0.0)`, `nexum/v3` `[3.7.0, 4.0.0)` | Release maintainer (extensions) | `2026-12-28` |
| `github.com/WillBeebe/nexum/v3` | `v3.9.0` | `tag` | `v3.9.0` | Durable obligations with verified snapshots and atomic suffix admission, private initiative, cryptographic agreement, `session` package, TaskLeases, ReviewSlot settlements, Accords, charge ledger, signed decision graphs, circuit types, `VerifyRequiredMethod`, resumable content-addressed `portus` artifact publication, and Phase 2 `contract/{trust,attest,execution}` (`internal/swarm`, `fides`, `internal/comlinkbridge`, `internal/compute`, `internal/exchange`, `internal/portusfetch`, `internal/reproduction`, `internal/mcp`, `cmd/dag-ctl`) | Kernel for `comlink`, `concordia`, `eventum`, `fabrica`, `nectere-extensions`, `pactum`, `speculum`, `vestigium` | Release maintainer (protocol / swarm) | `2026-12-28` |
| `github.com/WillBeebe/pactum` | `v0.0.0-20261213220523-05fb0e462670` | `pseudo-version` | `05fb0e462670` | Signed compute reservation contracts and approval keys (`cmd/nectere-compute`, `internal/compute`, `internal/exchange`) | `fabrica`, `nexum/v3` | Release maintainer (compute) | `2026-12-28` |
| `github.com/WillBeebe/speculum` | `v0.0.0-20261220232531-2d3527fc122b` | `pseudo-version` | `2d3527fc122b` | Signed reproducible build replies, two-operator witness challenges (`speculum/witness`, `speculum/tessera`), detached report sidecars (`speculum/reporter`), and compute evidence envelopes (`cmd/dag-ctl`, `cmd/nectere-compute`, `internal/compute`, `internal/reproduction`, `internal/swarm`) | `nexum/v3` | Release maintainer (cooperation / compute) | `2026-12-28` |
| `github.com/WillBeebe/vestigium` | `v0.0.0-20261221015258-db1cba164a6c` | `pseudo-version` | `db1cba164a6c` | Evidence-expiry claim graphs, Speculum capsule ingestion and staleness recheck planning (`cmd/dag-ctl`, `internal/compute`, `internal/provenance`, `internal/recheck`, `internal/swarm`) | `nexum/v3` | Release maintainer (cooperation) | `2026-12-28` |

### Direct Third-Party Modules and Nested TUI Module

| Go Module | Direct Non-Sibling Dependencies | Policy |
| --- | --- | --- |
| Root (`go.mod`, Go `1.26.0`) | `golang.org/x/sys`, `gopkg.in/yaml.v3`, `modernc.org/sqlite` | Keep minimal; never pull TUI dependencies into the root module. |
| Claude TUI (`claude/tui/go.mod`, Go `1.26.0`) | `github.com/charmbracelet/bubbles`, `github.com/charmbracelet/bubbletea`, `github.com/charmbracelet/lipgloss` | Keep isolated from root sibling modules (`github.com/WillBeebe/*` disallowed in `claude/tui/go.mod`). Always include `claude/tui` in clean-cache, offline, and release manifest checks. |

## Signed extension compatibility

Nectere pins the companion module at `v1.2.0` and five signed packages at registry sequence 3 in [extensions.lock.json](../extensions.lock.json) and [extensions/index.json](../extensions/index.json).

- `emergent-knowledge-crystallizer` (`1.2.0`, `agent`)
- `federated-verifier-guild` (`1.2.0`, `agent`, `verifier/witness`)
- `mobile-accord-concierge` (`1.2.0`, `agent`)
- `throughput-pacer-daemon` (`1.2.0`, `zero-token-helper`)
- `zero-token-gate-witness` (`1.2.0`, `zero-token-helper`, `verifier/witness`)

All five packages use the reviewed companion revision [`c03d2f938b61`](https://github.com/WillBeebe/nectere-extensions/commit/c03d2f938b61fc55e1fb21789489b3be2d3a11ff). Their manifests share these compatibility ranges.

- `nectere`: `min: 1.29.0`, `max_exclusive: 3.0.0` (checked against `.runtime_version` and `internal/activeconv.BinaryVersion`)
- `nexum`: `min: 3.7.0`, `max_exclusive: 4.0.0` (checked against the selected `github.com/WillBeebe/nexum/v3` version)

Compatibility verification (`scripts/check-dependencies.py`) checks:

1. `extensions.lock.json` `index_sha256` matches `extensions/index.json`, every locked package matches the signed index entry (version, `manifest_sha256`, and `witness` flag), and every manifest object exists under `extensions/objects/<sha256>` with a matching digest.
2. Each manifest's `nectere` and `nexum` ranges accept the current Nectere version and pinned `nexum/v3` version, and when `nectere-extensions` is pinned to a pseudo-version, its 12-character commit suffix matches the manifest `revision` prefix.
3. Consumer integration tests (`./internal/extension`, `./internal/extdata`, `./internal/extcheck`, `./cmd/nectere-ext`, `./exthelper`, `./internal/execagents`, and `./internal/mcp` helper auth tests) run with `GOWORK=off -mod=readonly` against the published pin and **no local replacement**.

## Testing Candidate Sibling Checkouts Locally

Never add local `replace` directives to committed `go.mod` files. To test an unreleased sibling checkout (for example `nexum/v3` or `nectere-extensions`), copy `go.mod` and `go.sum` into a temporary directory and pass `-modfile`, following [docs/COOPERATION_CLI.md](COOPERATION_CLI.md#test-both-repositories-locally):

```sh
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cp go.mod go.sum "$scratch/"
go mod edit -modfile="$scratch/go.mod" -replace="github.com/WillBeebe/nexum/v3=$PWD/../nexum"
GOWORK=off go test -modfile="$scratch/go.mod" -tags=nexum_integration -count=1 ./internal/swarm -run '^TestNexumRequiredMethods$'
```

Use the same pattern for `github.com/WillBeebe/nectere-extensions` or any other sibling module, then run `scripts/check-dependencies.py` against the published pin (with no temporary `-modfile` and no local replacement) before opening a PR or cutting a release.

## Verification Commands

[scripts/check-dependencies.py](../scripts/check-dependencies.py) drives all three verification modes for both Go modules (root and `claude/tui`) without relying on user-specific paths:

### 1. Normal Offline Verification (Local / Cached CI)

Verifies module integrity, tidiness, selected graphs, extension pins, signed handoff integration, cooperation/Fides tests, `nectere-extensions` consumer tests, and `claude/tui` tests with `GOWORK=off`, `GOPROXY=off`, and `GOSUMDB=off` against the already-populated module cache:

```sh
python3 scripts/check-dependencies.py \
  --mode offline \
  --compare-base origin/main \
  --out-dir /tmp/nectere-deps-offline
```

### 2. Clean-Cache Verification (Dependency PRs & Release Candidates)

Downloads all dependencies for both root and `claude/tui` into a brand-new empty temporary `GOMODCACHE` with `GOWORK=off`, runs `go mod verify`, `go mod tidy -diff`, and `go list -mod=readonly -m all`, compares the selected graphs against the base ref or prior manifest, and executes the full integration and consumer suites:

```sh
python3 scripts/check-dependencies.py \
  --mode clean-cache \
  --compare-base origin/main \
  --out-dir /tmp/nectere-deps-clean
```

To compare against a previously exported manifest artifact from the last green build or previous release:

```sh
python3 scripts/check-dependencies.py \
  --mode clean-cache \
  --compare-manifest path/to/dependencies-manifest.json \
  --out-dir /tmp/nectere-deps-clean
```

### 3. Static Preflight (Zero Downloads / Zero Compilation)

Checks `go.mod` hygiene (no `replace` directives, TUI isolation), `docs/dependencies.md` pin alignment, and `extensions.lock.json` / manifest digests and version ranges without invoking the Go toolchain:

```sh
python3 scripts/check-dependencies.py --mode static --compare-base HEAD
```

### Underlying Go Verification Commands

For reference, `scripts/check-dependencies.py` runs these module and consumer commands with `GOWORK=off`:

```sh
# Both modules: root (.) and claude/tui
GOWORK=off go mod verify
GOWORK=off go mod tidy -diff
GOWORK=off go list -mod=readonly -m all

# Signed handoff integration (nexum/v3 + testis/speculum/concordia wire contracts)
GOWORK=off go test -mod=readonly -tags=nexum_integration -count=1 ./internal/swarm -run '^TestNexumRequiredMethods$'

# Fides, reproduction, aggregation, discovery, recheck, provenance, admission, and compute contracts
GOWORK=off go test -mod=readonly -count=1 \
  ./fides ./internal/reproduction ./internal/aggregation ./internal/discovery ./internal/recheck ./internal/provenance ./internal/fabricaadmit
GOWORK=off go test -mod=readonly -count=1 ./internal/compute \
  -run '^Test(ContractEndToEndAndDeterminism|VerifyRequestTamperAndPinFailures|CheckProtocolTamperMatrix|BuildAndVerifyEvidenceWithSmallFiles|VerifyEvidenceRejectsSignedBadVestigiumGraphAndNullFields)$'

# Signed extensions and nectere-extensions consumer integration (published pin, no local replace)
GOWORK=off go test -mod=readonly -count=1 \
  ./internal/extension ./internal/extdata ./internal/extcheck ./cmd/nectere-ext ./exthelper ./internal/execagents
GOWORK=off go test -mod=readonly -count=1 ./internal/mcp \
  -run '^Test(ExecAuth_.*|MCP_HealerActionsDispatchAndSchema|Wave1AgentManifests_MCPConfigAndCommandSpec)$'

# Nested TUI module
(cd claude/tui && GOWORK=off go test -mod=readonly -count=1 ./...)
```

## CI Workflow and Release Manifest Artifacts

[.github/workflows/dependencies.yml](../.github/workflows/dependencies.yml) runs on:

- Pull requests to `main` touching `go.mod`, `go.sum`, `claude/tui/go.mod`, `claude/tui/go.sum`, `extensions.lock.json`, `extensions/**`, `docs/dependencies.md`, `scripts/check-dependencies.*`, or `.github/workflows/dependencies.yml`
- Pushes to `main` and release tags (`v*`)
- Weekly Monday schedule (`cron: "23 14 * * 1"`) for release-maintainer review
- Manual `workflow_dispatch` with optional `compare_base` and `run_clean_cache` inputs. Release tags always run both modes.

Each run executes:

1. **Offline verification** runs the `scripts/check-dependencies.test.py` self-tests, warms the Go module cache if cold, then runs `scripts/check-dependencies.py --mode offline` with `GOPROXY=off GOSUMDB=off GOWORK=off` for both modules and uploads the `dependencies-offline` artifact.
2. **Clean-cache verification** runs with `cache: false` and a fresh empty `GOMODCACHE`, compares selected graphs against the PR base (on PRs), previous commit (on `main`), or previous `v*` tag (on releases), posts the Markdown summary to `$GITHUB_STEP_SUMMARY`, and uploads the recorded manifest bundle:
   - `dependencies-manifest.json` — structured manifest of direct/selected graphs for both modules, sibling schedule status, extension compatibility, graph diff against base, and test results
   - `root-modules.txt` — exact `go list -mod=readonly -m all` output for the root module
   - `claude-tui-modules.txt` — exact `go list -mod=readonly -m all` output for `claude/tui`
   - `dependencies-report.md` — human-readable Markdown summary
   - `SHA256SUMS` — SHA-256 digests of the recorded manifest files

If the offline cache lacks historical dependencies, the report identifies the fallback to requirements from the base `go.mod`. A failed base graph lookup fails the clean-cache check.

On release tags (`refs/tags/v*`), the [release workflow](../.github/workflows/release.yml) requires both checks. It archives the verified root and TUI manifests as `dependencies-release-<tag>` for 90 days.
