# Upgrading to Nectere 2

## Plugin users

Keep a copy of your verified 1.29.0 bundle. Finish active work before restarting the host with a replacement bundle. Verify its checksum and keep the bundled extensions together. Confirm that `dag-runner --version`, `nectere-mcp --version` and MCP initialization agree with the release you installed. Review the host's hooks when prompted.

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

Registry sequence 2 supports 1.29.0 and the 2.0.0 release candidate under its exclusive upper bound. Stable 2.0.0 requires a new maintainer-signed snapshot. Keep the five existing approvals and both witness assignments. Sign the Darwin binaries with Developer ID before signing their [extension manifests](EXTENSIONS.md). Preserve all previously published objects so a 1.29.0 installation can still fetch its exact helpers.

From a clean companion checkout, build the selected package set with `./build.sh /absolute/empty/output --nectere-v2`. Run the following from the Nectere checkout on a trusted build. This test executes the native helpers, uses an ephemeral signing key in temporary storage, checks that the built-in trust anchor rejects it and stages all four targets offline.

```sh
NECTERE_V2_CANDIDATES=/absolute/empty/output go test -count=1 -race \
  -run '^TestV2ExtensionCandidates$' ./cmd/nectere-ext
```

For release, pin the newly signed snapshot, regenerate host profiles and recheck the stable version against the signatures. A successful rehearsal cannot authorize the release.
