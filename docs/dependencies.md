# Dependency Policy, Pinned Sibling Schedule, and Verification

Nectere declares twelve direct sibling modules in the root Go module ([go.mod](../go.mod)) (plus two indirect sibling requirements pulled transitively) and maintains a separate nested Go module for the Claude TUI ([claude/tui/go.mod](../claude/tui/go.mod)). This document defines the upgrade schedule, module ownership, extension compatibility recheck, and automated verification workflow implemented by [cmd/depcheck](../cmd/depcheck) and [.github/workflows/dependencies.yml](../.github/workflows/dependencies.yml).

The optional [Linux decision view](decisions.md#optional-linux-view) uses its own [Go module](../tools/decisionfs/go.mod). Check its dependencies separately with `go mod verify`, `go mod tidy -diff` and `go test ./...` in that directory on Linux.

The optional enhanced `nectere-voice` client (`-adapter=ada-conversation`) lives in its own nested Go module ([voice/go.mod](../voice/go.mod), module path `github.com/WillBeebe/nectere/voice`, not `nectere/v2/voice`). It isolates `github.com/WillBeebe/ada-conversation` out of the root `nectere/v2` module and is never entered by root build or test targets. Until a clean root `github.com/WillBeebe/nectere/v2` tag is published, verify `voice/` separately using a disposable external `go.work` referencing the root and `voice` directories (never commit a `go.work` or `replace` directive); standalone `GOWORK=off` verification follows once the parent tag is pinned.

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

[go.mod](../go.mod) directly selects twelve sibling modules under `github.com/WillBeebe/` (two additional indirect sibling modules, `fari/file v0.2.2` and `pgwire v0.1.2`, appear in the indirect `require` block). All twelve direct sibling pins use tagged releases (`cogitamus v0.5.0`, `comlink v1.9.0`, `eventum v0.6.3`, `fabrica v0.2.2`, `fari/wire v0.5.0`, `mater v1.0.2`, `memoria v0.3.1`, `nectere/sdk v0.1.0`, `nexum/v3 v3.13.0`, `posta v0.1.1`, `speculum v0.4.0`, and `vestigium v0.2.2`); none use a pseudo-version. `github.com/WillBeebe/ada-conversation` is isolated in the optional nested module [voice/go.mod](../voice/go.mod) (`github.com/WillBeebe/nectere/voice`), keeping the root module free of `ada-conversation` and `ada`. Real-helper compatibility tests for `nectere-extensions` live in the dedicated nested module [integration/extcompat](../integration/extcompat/go.mod), removing the reverse `nectere/v2 -> nectere-extensions` root dependency. Comlink and Nexum move together for the [obligation handoff](obligations.md).

`go run ./cmd/depcheck` validates that every direct `github.com/WillBeebe/*` requirement in `go.mod` matches this table so schedule metadata cannot silently drift from the pinned build.

The `obligation-handoff` suite runs the [two-way transfer and manager restart checks](obligations.md#exercise-the-complete-handoff) with the selected Nexum and Comlink modules. Nectere uses Nexum’s `Spec.ReadSnapshot` to build a manifest from one verified replay. Comlink applies a verified suffix atomically with `Store.ApplySuffix`. Manager activation still verifies the entire pinned manifest independently.

| Module | Pinned Version | Kind | Revision | Required Capability & Consumers | Coupled Modules | Owner | Next Review |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `github.com/WillBeebe/cogitamus` | `v0.5.0` | `tag` | `v0.5.0` | Shadow plan coverage and bounded advisory checks of prior receipts (`base/deliberation` in `internal/turnloop/runtime`) | None | Release maintainer (collective reasoning) | `2027-01-04` |
| `github.com/WillBeebe/comlink` | `v1.9.0` | `tag` | `v1.9.0` | Encrypted obligation replication (`cmd/nectere-obligations` integration test), folded signed peer capability discovery (`comlink/forum` in `internal/discovery`, `internal/mcp`), and public Comlink endpoint library (`delivery`, `introduction`, `actioncard`, and `//go:build !google3` `endpoint` with binary data-channel v2 framing and `BindBinaryCall`) (`internal/comlinkbridge`) | `nexum/v3` | Release maintainer (cooperation / comlink) | `2027-01-04` |
| `github.com/WillBeebe/eventum` | `v0.6.3` | `tag` | `v0.6.3` | Durable review repair and wake recovery over the authenticated review port plus Vestigium SQLite provenance reconciliation (`cmd/dag-runner`, `internal/server`, `internal/swarm`) | `mater`, `nexum/v3`, `vestigium` | Release maintainer (orchestration) | `2027-01-04` |
| `github.com/WillBeebe/fabrica` | `v0.2.2` | `tag` | `v0.2.2` | Compute inventory, admission control, and budget accounting (`cmd/nectere-compute`, `internal/compute`, `internal/engine`, `internal/exchange`, `internal/turnloop/commons`, `internal/comlinkbridge`) | `nexum/v3` | Release maintainer (compute) | `2027-01-04` |
| `github.com/WillBeebe/fari/wire` | `v0.5.0` | `tag` | `v0.5.0` | [Fari wire](https://github.com/WillBeebe/fari/tree/wire/v0.5.0/wire) checked four-track conversations, worker receipts, and Million8 audio/video observations (`wire/v0.5.0` release commit `3db6e58dd358`) (`internal/conversation`, `internal/server`, `fari`) | `comlink`, `nexum/v3` | Release maintainer (voice) | `2027-01-04` |
| `github.com/WillBeebe/mater` | `v1.0.2` | `tag` | `v1.0.2` | Restartable single-owner lifecycle loops, bounded decision caches, task polling, and verified effect recovery (`runtime/activity`, `runtime/decision`, `runtime/taskpoll`, `internal/turnloop/runtime`) | `eventum`, `nexum/v3` | Release maintainer (orchestration) | `2027-01-04` |
| `github.com/WillBeebe/memoria` | `v0.3.1` | `tag` | `v0.3.1` | [Visual memory transfer](../cmd/nectere-live/transfer-study.md), [Consilium](../experiments/consilium/README.md) local peer selection and two-swarm replay, bounded SHA-256 pinned snapshot reads (`memoria/pinned`, `memoria/contracttest`), and the [local metrics frame](metrics-history.md) (`internal/consilium`, `experiments/consilium`, `internal/metricmemory`) | None | Release maintainer (cooperation) | `2027-01-04` |
| `github.com/WillBeebe/nectere/sdk` | `v0.1.0` | `tag` | `v0.1.0` | Public extension helper wire protocol, client, and authentication SDK shared with `integration/extcompat` and third-party helpers (`exthelper`, `internal/activeconv`, `internal/execauth`, `integration/extcompat`) | `nexum/v3` | Release maintainer (extensions) | `2027-01-04` |
| `github.com/WillBeebe/nexum/v3` | `v3.13.0` | `tag` | `v3.13.0` | Durable obligations with verified snapshots and atomic suffix admission, private initiative, cryptographic agreement, `session` package, TaskLeases, ReviewSlot settlements, Accords, charge ledger, signed decision graphs, circuit types, `VerifyRequiredMethod`, folded `portus` artifact transfer and `pactum` bilateral policy negotiation, and Phase 2 `contract/{trust,attest,execution}` (`internal/swarm`, `fides`, `internal/comlinkbridge`, `internal/compute`, `internal/exchange`, `internal/portusfetch`, `internal/reproduction`, `internal/mcp`, `cmd/dag-ctl`) | Kernel for `comlink`, `eventum`, `fabrica`, `nectere-extensions`, `speculum`, `vestigium` | Release maintainer (protocol / swarm) | `2027-01-04` |
| `github.com/WillBeebe/posta` | `v0.1.1` | `tag` | `v0.1.1` | Offline sealed work invitations, signed identity keyring (`posta/keyring`), spool/outbox transport, and recheck bridge (`cmd/dag-ctl`, `internal/posta`, `internal/postaconfig`, `internal/recheck`, `internal/server`, [POSTA.md](POSTA.md)) | `eventum`, `nexum/v3`, `vestigium` | Release maintainer (cooperation) | `2027-01-04` |
| `github.com/WillBeebe/speculum` | `v0.4.0` | `tag` | `v0.4.0` | Signed reproducible build replies, two-operator witness challenges (`speculum/witness`, `speculum/tessera`), detached report sidecars (`speculum/reporter`), folded workspace checkpoints (`speculum/conspectus`), behavioral regression replay (`speculum/regression`), and compute evidence envelopes (`cmd/dag-ctl`, `cmd/nectere-compute`, `internal/buildbroker/speculumattest`, `internal/compute`, `internal/engine`, `internal/reproduction`, `internal/swarm`) | `nexum/v3` | Release maintainer (cooperation / compute) | `2027-01-04` |
| `github.com/WillBeebe/vestigium` | `v0.2.2` | `tag` | `v0.2.2` | Evidence-expiry claim graphs, Speculum capsule ingestion and staleness recheck planning (`cmd/dag-ctl`, `internal/compute`, `internal/provenance`, `internal/recheck`, `internal/swarm`) | `nexum/v3` | Release maintainer (cooperation) | `2027-01-04` |

### Direct Third-Party Modules and Nested TUI Module

| Go Module | Direct Non-Sibling Dependencies | Policy |
| --- | --- | --- |
| Root (`go.mod`, Go `1.27.0`) | `golang.org/x/sys`, `gopkg.in/yaml.v3`, `modernc.org/sqlite` | Keep minimal; never pull TUI dependencies into the root module. |
| Claude TUI (`claude/tui/go.mod`, Go `1.27.0`) | `github.com/charmbracelet/bubbles`, `github.com/charmbracelet/bubbletea`, `github.com/charmbracelet/lipgloss` | Keep isolated from root sibling modules (`github.com/WillBeebe/*` disallowed in `claude/tui/go.mod`). Always include `claude/tui` in clean-cache, offline, and release manifest checks. |

## Signed extension compatibility

Nectere pins the companion snapshot at `v1.5.2` and five signed packages at registry sequence 4 in [extensions.lock.json](../extensions.lock.json) and [extensions/index.json](../extensions/index.json).

- `emergent-knowledge-crystallizer` (`1.5.2`, `agent`)
- `federated-verifier-guild` (`1.5.2`, `agent`, `verifier/witness`)
- `mobile-accord-concierge` (`1.5.2`, `agent`)
- `throughput-pacer-daemon` (`1.5.2`, `zero-token-helper`)
- `zero-token-gate-witness` (`1.5.2`, `zero-token-helper`, `verifier/witness`)

All five packages use the reviewed companion revision [`ee0482dcb984`](https://github.com/WillBeebe/nectere-extensions/commit/ee0482dcb984631b23789f4823128541d53e8c53). Their manifests share these compatibility ranges.

- `nectere`: `min: 2.0.0`, `max_exclusive: 3.0.0` (checked against `.runtime_version` and `internal/activeconv.BinaryVersion`)
- `nexum`: `min: 3.9.0`, `max_exclusive: 4.0.0` (checked against the selected `github.com/WillBeebe/nexum/v3` version)

Compatibility verification (`go run ./cmd/depcheck`) checks:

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

Use the same pattern for `github.com/WillBeebe/nectere-extensions` or any other sibling module, then run `go run ./cmd/depcheck` against the published pin (with no temporary `-modfile` and no local replacement) before opening a PR or cutting a release.

## Verification Commands

[cmd/depcheck](../cmd/depcheck) drives all three verification modes for both Go modules (root and `claude/tui`) without relying on user-specific paths:

### 1. Normal Offline Verification (Local / Cached CI)

Verifies module integrity, tidiness, selected graphs, extension pins, signed handoff integration, cooperation/Fides tests, `nectere-extensions` consumer tests, and `claude/tui` tests with `GOWORK=off`, `GOPROXY=off`, and `GOSUMDB=off` against the already-populated module cache:

```sh
go run ./cmd/depcheck \
  --mode offline \
  --compare-base origin/main \
  --out-dir /tmp/nectere-deps-offline
```

### 2. Clean-Cache Verification (Dependency PRs & Release Candidates)

Downloads all dependencies for both root and `claude/tui` into a brand-new empty temporary `GOMODCACHE` with `GOWORK=off`, runs `go mod verify`, `go mod tidy -diff`, and `go list -mod=readonly -m all`, compares the selected graphs against the base ref or prior manifest, and executes the full integration and consumer suites:

```sh
go run ./cmd/depcheck \
  --mode clean-cache \
  --compare-base origin/main \
  --out-dir /tmp/nectere-deps-clean
```

To compare against a previously exported manifest artifact from the last green build or previous release:

```sh
go run ./cmd/depcheck \
  --mode clean-cache \
  --compare-manifest path/to/dependencies-manifest.json \
  --out-dir /tmp/nectere-deps-clean
```

### 3. Static Preflight (Zero Downloads / Zero Compilation)

Checks `go.mod` hygiene (no `replace` directives, TUI isolation), `docs/dependencies.md` pin alignment, and `extensions.lock.json` / manifest digests and version ranges without invoking the Go toolchain:

```sh
go run ./cmd/depcheck --mode static --compare-base HEAD
```

### Underlying Go Verification Commands

For reference, `cmd/depcheck` runs these module and consumer commands with `GOWORK=off`:

```sh
# Both modules: root (.) and claude/tui
GOWORK=off go mod verify
GOWORK=off go mod tidy -diff
GOWORK=off go list -mod=readonly -m all

# Signed handoff integration (nexum/v3 + testis/speculum/concordia wire contracts)
GOWORK=off go test -mod=readonly -tags=nexum_integration -count=1 ./internal/swarm -run '^TestNexumRequiredMethods$'

# Fides, reproduction, discovery, recheck, provenance, admission, and compute contracts
GOWORK=off go test -mod=readonly -count=1 \
  ./fides ./internal/reproduction ./internal/discovery ./internal/recheck ./internal/provenance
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

- Pull requests to `main` touching `**/*.go`, `go.mod`, `go.sum`, `claude/tui/go.mod`, `claude/tui/go.sum`, `**/go.mod`, `**/go.sum`, `Makefile`, `sdk/**`, `integration/extcompat/**`, `extensions.lock.json`, `extensions/**`, `docs/dependencies.md`, `cmd/depcheck/**`, `internal/scripttools/depcheck/**`, or `.github/workflows/dependencies.yml` (`checker-tests` runs on every matched PR; the heavier `verify` matrix runs on PRs only when manifest/pin, `sdk/**`, `integration/extcompat/**`, `extensions*`, `docs/dependencies.md`, `depcheck`, `dependencies.yml`, or `Makefile` paths change, and always runs unconditionally on `workflow_call`, `push`, `schedule`, and `workflow_dispatch`)
- Pushes to `main` and release tags (`v*`)
- Weekly Monday schedule (`cron: "23 14 * * 1"`) for release-maintainer review
- Manual `workflow_dispatch` with optional `compare_base` and `run_clean_cache` inputs. Release tags always run both modes.

Each run executes:

1. **Offline verification** runs the `go test ./cmd/depcheck/...` self-tests, warms the Go module cache if cold, then runs `go run ./cmd/depcheck --mode offline` with `GOPROXY=off GOSUMDB=off GOWORK=off` for both modules and uploads the `dependencies-offline` artifact.
2. **Clean-cache verification** runs with `cache: false` and a fresh empty `GOMODCACHE`, compares selected graphs against the PR base (on PRs), previous commit (on `main`), or previous `v*` tag (on releases), posts the Markdown summary to `$GITHUB_STEP_SUMMARY`, and uploads the recorded manifest bundle:
   - `dependencies-manifest.json` — structured manifest of direct/selected graphs for both modules, sibling schedule status, extension compatibility, graph diff against base, and test results
   - `root-modules.txt` — exact `go list -mod=readonly -m all` output for the root module
   - `claude-tui-modules.txt` — exact `go list -mod=readonly -m all` output for `claude/tui`
   - `dependencies-report.md` — human-readable Markdown summary
   - `SHA256SUMS` — SHA-256 digests of the recorded manifest files

If the offline cache lacks historical dependencies, the report identifies the fallback to requirements from the base `go.mod`. A failed base graph lookup fails the clean-cache check.

On release tags (`refs/tags/v*`), the [release workflow](../.github/workflows/release.yml) requires both checks. It archives the verified root and TUI manifests as `dependencies-release-<tag>` for 90 days.
