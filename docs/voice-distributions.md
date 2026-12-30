# Voice Distributions (Stock and Enhanced)

Nectere ships two `nectere-voice` build flavors that share the installed filename `nectere-voice` and the same authenticated HTTP wire contract to `dag-runner`:

| Flavor | Go command package | `ada-conversation` dependency | `-adapter=ada-conversation` | Output directory |
| --- | --- | --- | --- | --- |
| `stock` | `github.com/WillBeebe/nectere/v2/cmd/nectere-voice` | None | Exits `3` (`ExitUnavailable`) before seeding, network, or capture | `dist/voice/stock/<os>-<arch>/` and `dist/` |
| `enhanced` | `github.com/WillBeebe/nectere/voice/cmd/nectere-voice` | Direct (`v0.2.1`) | Enabled (use `-adapter-rollback` to force legacy) | `dist/voice/enhanced/<os>-<arch>/` and `dist/enhanced/` |

Core `dag-runner` and the standard 28-archive release set in `dist/` are always **stock** and never depend on `voice/` or `ada-conversation`. The root module builds and passes tests in a clean exported archive with the `voice/` directory removed. Both flavors preserve `cmd/nectere-live`'s `-timing - -hold-if-yes <task>` invocation and the browser `/voice` UI.

## Inspecting build flavor

Neither flavor changes existing JSON output on stdout. Inspect a binary or bundle using:

- `go version -m bin/nectere-voice` (`path` is `github.com/WillBeebe/nectere/v2/cmd/nectere-voice` for stock, `github.com/WillBeebe/nectere/voice/cmd/nectere-voice` for enhanced).
- `voice-manifest.json` (present in enhanced `.tar.gz` bundles; absent in stock bundles) and `nectere-ci voice-manifest --verify`.
- `nectere-ci verify-bundles` (defaults to `--voice-flavor stock`, rejects `voice-manifest.json` or an enhanced binary; pass `--voice-flavor enhanced --voice-manifest <file>` to verify an enhanced `.tar.gz` bundle).

## Building and assembling separately

Enhanced bundle assembly consumes an already-built stock tarball plus a separately verified enhanced `nectere-voice` binary and versioned manifest (`schema_version: 1`). It never compiles `voice/` or overwrites `dist/`.

### Standalone root and stock voice (`GOWORK=off`)

```sh
GOWORK=off GOPROXY=off make dist TARGET_OS=linux TARGET_ARCH=amd64
GOWORK=off GOPROXY=off make build-voice-stock TARGET_OS=linux TARGET_ARCH=amd64
GITHUB_SHA="$(git rev-parse HEAD)" GOWORK=off make verify-dist-core TARGET_OS=linux TARGET_ARCH=amd64
```

### Enhanced voice and bundle assembly

When `github.com/WillBeebe/nectere/voice` targets a published `github.com/WillBeebe/nectere/v2` tag, build standalone with `VOICE_GOWORK=off` (the default, recording `resolution_mode: "standalone"`).

For **unreleased local or CI staging** before a matching `nectere/v2` tag is published, create a disposable external `go.work` **outside** the repository (never commit `go.work` or add `replace` directives). This records `resolution_mode: "staging-workspace"` and proves sibling compatibility only — never published standalone resolution:

```sh
work_dir="$(mktemp -d)"
trap 'rm -rf "$work_dir"' EXIT
GOWORK=off go -C "$work_dir" work init "$PWD" "$PWD/voice"

GOWORK=off make build-voice-enhanced \
  TARGET_OS=linux TARGET_ARCH=amd64 \
  VOICE_GOWORK="$work_dir/go.work"

GOWORK=off make verify-voice-manifest \
  TARGET_OS=linux TARGET_ARCH=amd64

GOWORK=off make assemble-dist-enhanced \
  TARGET_OS=linux TARGET_ARCH=amd64 \
  BUNDLE_HOST=nectere

GITHUB_SHA="$(git rev-parse HEAD)" GOWORK=off make verify-dist-enhanced \
  TARGET_OS=linux TARGET_ARCH=amd64 \
  BUNDLE_HOST=nectere
```

Set `BUNDLE_HOST` to assemble a supported host `.tar.gz` bundle (for example `codex-nectere`, `cursor-nectere`, `claude-nectere`, `opencode-nectere`, or `agent-plugins-nectere`). `.mcpb` zip archives remain stock-only and are rejected if passed with `--voice-flavor enhanced`.

### Packaged smoke test

Extract each candidate into its own directory and run the mandatory packaged conversation and flavor checks (zero skips):

```sh
NECTERE_SMOKE_PLUGIN_ROOT="$stage_stock/nectere" NECTERE_SMOKE_VOICE_FLAVOR=stock \
  make smoke-voice-bundle

NECTERE_SMOKE_PLUGIN_ROOT="$stage_enhanced/nectere" NECTERE_SMOKE_VOICE_FLAVOR=enhanced \
  make smoke-voice-bundle
```

## Install and rollback

1. **Snapshot the last-known-good (LKG) bundle first.** Save the complete active directory — `sidecars/dag_runner/dag-runner`, all `bin/*` executables, `.runtime_version`, `extensions.lock.json`, `extensions/`, and checksums — before changing anything. Development overlay targets such as `make overlay-dev` overwrite binaries in place without creating an LKG backup, so capture the snapshot explicitly.
2. **Stage into a separate directory.** Never overwrite a running binary to test a flavor switch. Extract the stock or enhanced archive into a new sibling directory and verify `SHA256SUMS` (plus `nectere-ci voice-manifest --verify` for enhanced).
3. **Fence active work before switching.** Cancel any open voice preview, finish active turns, and stop the running `dag-runner` before pointing your plugin path or symlink at the staged directory. Restart `dag-runner` and confirm the daemon version and `bin/nectere-voice` flavor.
4. **Roll back the whole compatible set.** No store schema changes are introduced between stock and enhanced distributions. To revert, stop `dag-runner`, switch back to the full LKG directory (not just a single CLI binary), verify checksums, and restart. If you only need to bypass `ada-conversation` while keeping the enhanced binary installed, pass `-adapter-rollback`. If a final response was lost before switching, inspect authoritative task state on the host before submitting a new command.

## CI job flavors and release boundaries

- `release.yml` and `native-release.yml` run with `NECTERE_VOICE_FLAVOR=stock`, `NECTERE_VOICE_RESOLUTION=standalone`, and `GOWORK=off`. The root release workflow never builds `voice/` or references unpublished module versions, and keeps the 28-archive `dist/SHA256SUMS` contract intact.
- `voice-enhanced.yml` separates `root-archive-without-voice` (`stock` / `standalone`, built from `git archive` with `voice/` removed) from `voice-enhanced-staging` (`enhanced` / `staging-workspace`, using a temporary `go.work` outside the checkout).
- Cutover, tagging (`v2.x.y` before `voice/v0.x.y`), downstream overlay updates, and compatibility sign-off are maintainer actions and are not performed by these build targets.
