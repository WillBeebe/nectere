# Upgrading to Nectere 2

**Nectere 2.0.0** introduced [Fari 5.0.0](https://github.com/WillBeebe/fari/releases/tag/v5.0.0) and Comlink 1.6.0; the current checkout (**2.9.0**) pins `github.com/WillBeebe/comlink` `v1.9.0` and `github.com/WillBeebe/fari/wire` `v0.5.0` in [go.mod](../go.mod). It pins [Nectere Extensions 1.5.2](https://github.com/WillBeebe/nectere-extensions/releases/tag/v1.5.2) at signed registry sequence 4 (2.0.0 initially pinned 1.2.0 at sequence 3). The five approvals and two witness assignments are unchanged. Apple Developer ID signing and notarization remain deferred.

Catena 1.0.0 pins Nectere 1.29.1. Keep that version and a matching store backup for a return to the previous major. The 1.29.0 Mac build fails at TurnLoop startup and is unsuitable for rollback on macOS.

## Plugin users

Keep a copy of your last verified, working bundle. Finish active work before restarting the host with a replacement bundle. Verify its checksum and keep the bundled extensions together. Confirm that `dag-runner --version`, `nectere-mcp --version` and MCP initialization agree with the release you installed. Review the host's hooks when prompted.

Four-track [Fari 5 calls](fari.md#run-a-four-track-fari-5-call) remain opt-in. The operator selects the swarm and task. Only a verified final yes can apply a hold. If the response is lost, read the task state before deciding whether to try again.

### Voice distributions

Standard plugin bundles ship the **stock** `nectere-voice` binary (no `ada-conversation` dependency; `-adapter=ada-conversation` exits `3` before side effects). An optional **enhanced** `nectere-voice` binary from `github.com/WillBeebe/nectere/voice` can be assembled into a separate `dist/enhanced/` bundle with a verified versioned manifest. See [Voice Distributions](voice-distributions.md) for build, staging, verification, install, and whole-bundle rollback steps.

## Go consumers

The root module now uses `github.com/WillBeebe/nectere/v2`. Select the current release with `go get github.com/WillBeebe/nectere/v2@v2.9.0` (or `@v2.0.0` for the initial v2 baseline), update imports, run `go mod tidy` and test the consuming module.

| Package | v2 import |
| --- | --- |
| Fari streams | `github.com/WillBeebe/nectere/v2/fari` |
| Helper SDK | `github.com/WillBeebe/nectere/v2/exthelper` |
| Proof verification | `github.com/WillBeebe/nectere/v2/fides` |
| Ring database | `github.com/WillBeebe/nectere/v2/codex` |

The separate `sdk`, `runtime`, `claude/tui` and `tools/decisionfs` modules keep their independent module paths (helpers import `github.com/WillBeebe/nectere/sdk/exthelper`, with `github.com/WillBeebe/nectere/v2/exthelper` kept as a source-compatible forwarding shim). The executable helper protocol remains NDJSON v1. In-process engines and clients using either `nectere/sdk/exthelper` or `nectere/v2/exthelper` share identical concrete types via Go type aliases. Dual-module integration tests exercise the published helpers through the standalone `integration/extcompat` module.

## HTTP clients

Clients already using the 1.29 voice API can keep their requests. Older clients must set `kind` for `voice-frame` and `voice-audio`. Use `say` for an independent command and `part` for a preview. To revise, commit or cancel the draft, send the latest `frame.stream_generation` and `frame.draft_id` as top-level fields with `part`, `end` or `cancel`. A batch that commits a dry run also needs both fields. On a conflict, inspect the draft before starting a new command.

## Extension maintainers

The [signed index](../extensions/index.json) has SHA-256 `8b9e0f70e048b71be157ed5c806edf79b907d1fb69cb618c371b4b41f41dd9ef` (sequence 4, verified against the embedded trust anchor in `internal/extension/key.go`). It covers the [five reviewed packages](https://github.com/WillBeebe/nectere-extensions/tree/ee0482dcb984631b23789f4823128541d53e8c53) listed in [extensions.lock.json](../extensions.lock.json) for Nectere `[2.0.0, 3.0.0)` and Nexum `[3.9.0, 4.0.0)`. Only the verifier guild and gate witness carry witness authority. The `nectere-ext pin` procedure below supports only same-key updates (it verifies both the existing and incoming snapshots under the same key); rotating the trust anchor instead requires updating `internal/extension/key.go` and re-pinning with a rebuilt `nectere-ext publish --pin`.

### Import the reviewed snapshot

On a disposable checkout, set `REGISTRY` to the reviewed registry directory and set `SEQUENCE` and `INDEX_SHA256` to the independently approved values. Use a trusted `nectere-ext` binary from before the update.

```sh
nectere-ext pin --root "$PWD" --registry "$REGISTRY" --sequence "$SEQUENCE" --index-sha256 "$INDEX_SHA256" --json
make dist-host-agents agent-plugins
go generate ./internal/swarm/agent_inventory.go
```

Sequence 2 excludes stable 2.0.0. The [migration procedure](https://github.com/WillBeebe/nectere/blob/17509d8c67ccfc0f10787ff73dc727166eb14e68/docs/nectere-2.md#extension-maintainers) used RC1 to verify both generations before changing the binary version. For a new update, start from the current trusted lock, use a higher sequence and verify both the existing and proposed snapshots with a compatible checker. Preserve earlier objects and mirrors for installed clients.

The [publisher signature](EXTENSIONS.md) binds each file hash. Changes to either helper, including any later Apple signing, require new manifests and an updated signed index. Never replace a digest-named file with different bytes.

### Verify the imported extensions

With the local Go toolchain and module cache ready, point `NECTERE_EXT_CACHE` at the reviewed snapshot's digest-named objects. The cache must contain both pinned helpers for every platform.

```sh
NECTERE_EXT_CACHE="$REGISTRY/v1/objects" make verify-v2-extensions
go test -mod=readonly -count=1 -race ./internal/extension ./cmd/nectere-ext
```

The Make target checks version fields, dependencies, all five host renderers and the MCP documentation count. It runs `go test -count=1 ./internal/swarm -run '^TestAgentInventory'` to detect stale inventory entries. It then stages and verifies each Linux and macOS architecture offline in temporary directories using the built-in trust anchor. It leaves tracked files unchanged and never runs the staged helpers.

For the current v1.5.2 snapshot (sequence 4), the opt-in `TestV2ExtensionCandidates` rehearsal in `cmd/nectere-ext` requires a directory containing only the five reviewed v1.5.2 package inputs listed in [extensions.lock.json](../extensions.lock.json) (unfiltered companion build output such as `--nectere-v2`'s eight packages at default version `2.0.0` is not the snapshot and is rejected), checks all five approvals against the current lock, and compares versions, revisions, and compatibility ranges against reviewed companion commit `ee0482dcb984631b23789f4823128541d53e8c53` (stable 2.0.0 originally pinned `c03d2f938b61fc55e1fb21789489b3be2d3a11ff` for v1.2.0 at sequence 3). Repeat the clean-cache and native workflows on the final commit before release. A rehearsal cannot authorize publication.

## Release maintainers

Upload each signed helper's digest-named object to the companion release matching the package version. Verify the same bytes at the registry and release mirror. Keep the previous versions available.

The v2 tag workflow builds and tests the release inputs. Publication is manual. From the successful tag run, download the `release-*` artifacts into one empty directory. Match the digest of `SHA256SUMS` against the job summary, then verify all 28 archives. Keep this input directory read-only.

Verify the complete set at the tagged source revision with `GITHUB_SHA` set to that commit. Check the registry-signed helpers byte for byte and test the downloaded packages natively on each platform. State the actual Developer ID and notarization status in the release notes. Never claim Apple verification from a cross-build or a native execution test.

```sh
set -eu
export GITHUB_SHA="$(git rev-parse HEAD)"
for os in darwin linux; do
  for arch in amd64 arm64; do
    make verify-dist-platform DIST_DIR="$CANDIDATE" TARGET_OS="$os" TARGET_ARCH="$arch"
  done
done
(cd "$CANDIDATE" && shasum -a 256 -c SHA256SUMS)
```

Publish only the approved set and its matching checksums. Keep a release candidate marked as a prerelease. Fetch and verify the public downloads before changing installer pins.
