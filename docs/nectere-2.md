# Upgrading to Nectere 2

**Release status, 22 December 2026.** The 2.0 candidate uses [Fari 5.0.0](https://github.com/WillBeebe/fari/releases/tag/v5.0.0) with Comlink 1.6.0. It includes the TurnLoop startup fix from `8d61a888`. Use 1.29.1 for the Catena 1.0 release. The 1.29.0 Mac build fails at TurnLoop startup and is unsuitable for rollback on macOS.

Nectere requires the existing publisher's signatures on the five extension manifests and the registry index. Stable 2.0.0 falls outside the current signed ranges. Remain on RC1 until the replacement snapshot has passed the import and approval checks. Apple Developer ID signing and notarization are separate distribution steps and remain deferred.

## Plugin users

Keep a copy of your last verified, working bundle. Finish active work before restarting the host with a replacement bundle. Verify its checksum and keep the bundled extensions together. Confirm that `dag-runner --version`, `nectere-mcp --version` and MCP initialization agree with the release you installed. Review the host's hooks when prompted.

Four-track [Fari 5 calls](fari.md#run-a-four-track-fari-5-call) remain opt-in. The operator selects the swarm and task. Only a verified final yes can apply a hold. If the response is lost, read the task state before deciding whether to try again.

## Go consumers

The root module now uses `github.com/WillBeebe/nectere/v2`. For a published v2 tag, select that tag with `go get github.com/WillBeebe/nectere/v2@<tag>`, update imports, run `go mod tidy` and test the consuming module.

| Package | v2 import |
| --- | --- |
| Fari streams | `github.com/WillBeebe/nectere/v2/fari` |
| Helper SDK | `github.com/WillBeebe/nectere/v2/exthelper` |
| Proof verification | `github.com/WillBeebe/nectere/v2/fides` |
| Ring database | `github.com/WillBeebe/nectere/v2/codex` |

The separate `runtime`, `claude/tui` and `tools/decisionfs` modules keep their module paths. The executable helper protocol remains NDJSON v1. In-process engines and clients must use the same SDK major because Go assigns distinct types to each import path. Tests also exercise the published v1 helpers through an adapter in `internal/exttest`.

## HTTP clients

Clients already using the 1.29 voice API can keep their requests. Older clients must set `kind` for `voice-frame` and `voice-audio`. Use `say` for an independent command and `part` for a preview. To revise, commit or cancel the draft, send the latest `frame.stream_generation` and `frame.draft_id` as top-level fields with `part`, `end` or `cancel`. A batch that commits a dry run also needs both fields. On a conflict, inspect the draft before starting a new command.

## Extension maintainers

Sequence 2 accepts 1.29.1 and 2.0.0-rc.1. Its exclusive upper bound rejects 2.0.0. Keep the five existing approvals and both witness assignments. Preserve the objects and helper mirrors used by both earlier registry generations.

The [publisher signature](EXTENSIONS.md) covers the final file hashes, including both helpers on each of the four targets. Use the exact reviewed bytes. If a later release adds Apple signatures, prepare those binaries before signing new manifests. Never change an existing digest-named object in place.

Build from [the reviewed companion revision](https://github.com/WillBeebe/nectere-extensions/tree/c03d2f938b61fc55e1fb21789489b3be2d3a11ff) with Go 1.26.0 in a clean checkout using `./build.sh /absolute/empty/output --nectere-v2`. Run the following from the Nectere checkout on a trusted build. This test executes the native helpers, uses an ephemeral signing key in temporary storage, checks that the built-in trust anchor rejects it and stages all four targets offline.

```sh
GOWORK=off GOTOOLCHAIN=local GOPROXY=off GONOPROXY=none \
  NECTERE_V2_CANDIDATES=/absolute/empty/output go test -mod=readonly -count=1 -race \
  -run '^TestV2ExtensionCandidates$' ./cmd/nectere-ext
```

This offline rehearsal needs cached modules and loopback access. It checks all five packages for version `1.2.0`, the reviewed commit, Nectere `[1.29.0, 3.0.0)` and Nexum `[3.7.0, 4.0.0)` before launching any helper. Independently verify the build inputs and bytes first. A package label alone cannot establish provenance.

### Prepare a signed snapshot locally

On the publisher's workstation, verify the live index against the current lock and check that its sequence is still 2. Stop and reconcile any change. Review the five source manifests, profiles and helper hashes before signing. Use a fresh copy of the reviewed packages because the publisher fills in digests and signatures. Keep the signing key outside all working directories. Only its path goes in `PUBLISHER_KEY`.

```sh
set -eu
umask 077
WORK=$(mktemp -d)
cp -R "${REVIEWED_PACKAGES:?}" "$WORK/packages"
go build -mod=readonly -o "$WORK/nectere-ext" ./cmd/nectere-ext
"$WORK/nectere-ext" publish --registry "$WORK/registry" --sequence 3 \
  --key "${PUBLISHER_KEY:?}" --pin "$WORK/pin" "$WORK"/packages/*
"$WORK/nectere-ext" verify --registry "$WORK/registry"
```

This writes a local snapshot. Verify the return independently against the built-in publisher identity, the reviewed package bytes and the exact five-package selection. Keep the pinned helper files unchanged through final packaging. Distribute only verified public artifacts.

### Import the reviewed snapshot

Use a disposable clean checkout **before** bumping the release candidate to stable. The importer verifies both the current snapshot and its successor against the running checker's compatibility ranges. Sequence 2 excludes a stable 2.0.0 checker.

After independently verifying the maintainer's return, set `REGISTRY` to the local snapshot directory containing `v1/`. Set `SEQUENCE` and `INDEX_SHA256` to the reviewed sequence and SHA-256 of the new index. Recheck the live registry before rollout. The command reads the local snapshot offline, requires the built-in public key and preserves previous objects. It needs no publisher credentials. Discard the checkout on any failure.

```sh
go run -mod=readonly ./cmd/nectere-ext pin --root . --registry "$REGISTRY" \
  --sequence "$SEQUENCE" --index-sha256 "$INDEX_SHA256"
git diff -- extensions.lock.json extensions/index.json agents
```

Once the reviewed companion tag is published, run the following in that checkout with `GOWORK=off`.

```sh
go mod edit -require=github.com/WillBeebe/nectere-extensions@v1.2.0
go mod tidy
go mod verify
```

Update the [sibling schedule](dependencies.md) and [registry guide](EXTENSIONS.md) with the new compatibility ranges and sequence. Include the indirect `catena-kit/portus` and `catena-kit/speculum` entries. Run the offline static check before changing versions. With the companion pinned to `v1.2.0`, `2.0.0-rc.1` applies the same package, witness and exact compatibility checks as `2.0.0`. A failed check stops the upgrade.

```sh
python3 -B scripts/check-dependencies.py --mode static
```

Once that passes, bump the version and render all host profiles before rebuilding the embedded inventory so it records the new package versions and profile digests. Review all five entries and both witness assignments.

```sh
python3 -B scripts/bump-version.py --version 2.0.0
make dist-host-agents agent-plugins
go generate ./internal/swarm/agent_inventory.go
git diff -- internal/swarm/agent_inventory.json
```

### Verify the imported extensions

With the local Go toolchain and module cache ready, point `NECTERE_EXT_CACHE` at the reviewed snapshot's digest-named objects. For a rehearsal against the current candidate, use a cache containing both pinned helpers for every platform.

```sh
NECTERE_EXT_CACHE="$REGISTRY/v1/objects" make verify-v2-extensions
go test -mod=readonly -count=1 -race ./internal/extension ./cmd/nectere-ext
```

The Make target checks version fields, dependencies, all five host renderers and the MCP documentation count. It runs `go test -count=1 ./internal/swarm -run '^TestAgentInventory'` to detect stale inventory entries. It then stages and verifies each Linux and macOS architecture offline in temporary directories using the built-in trust anchor. It leaves tracked files unchanged and never runs the staged helpers.

For stable 2.0.0 the static check also compares all five package versions, revisions and approvals against reviewed companion commit `c03d2f938b61fc55e1fb21789489b3be2d3a11ff`. The current candidate can pass with sequence 2. Repeat the clean-cache and native workflows on the final commit before release. A rehearsal cannot authorize publication.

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
