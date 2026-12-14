# Signed extensions

Nectere extensions are built and verified before packaging; verification does not execute extension code. Extension sources are maintained in [WillBeebe/nectere-extensions](https://github.com/WillBeebe/nectere-extensions). Each package directory contains `nectere-extension.json` and the files it declares. See [nectere-extension.schema.json](nectere-extension.schema.json) for the signed manifest shape. The verifier also checks constraints that JSON Schema cannot express, including matching the name to the entry path, file digests and sources, version compatibility, canonical encoding, and signatures.

| Primary capability | Required entry | Other files |
| --- | --- | --- |
| `agent` | `agents/<name>/agent.md` | None |
| `zero-token-helper` | `agents/<name>/agent.json` | Targeted `bin/nectere-<command-suffix>` executables; `protocol` must be 1 |
| `skill` | `skills/<name>/SKILL.md` | Files beneath `skills/<name>/` |
| `pipeline-component` | `pipelines/components/<name>.yaml` | Files beneath `pipelines/components/<name>/` |

Exactly one primary capability is required. `verifier/witness` may additionally be specified for an agent or helper. A helper's targeted files use the same binary path for each target. For example, the source for `{"path":"bin/nectere-pacer","target":"darwin/arm64",...}` is `targets/darwin/arm64/bin/nectere-pacer` in the package. Supported targets are `linux/amd64`, `linux/arm64`, `darwin/amd64`, and `darwin/arm64`. Untargeted file paths are relative to the package. Each signed `sha256` is lowercase hex for the raw file bytes. Ranges contain inclusive `min` and exclusive `max_exclusive` versions; `revision` is a 40-character lowercase Git commit hex string.

When authoring a manifest, omit `signature` and leave initial file `sha256` values empty for the publisher to fill. Omit `protocol` except for helpers, and omit `target` for untargeted files. This example shows the field order with placeholders for a signed manifest.

```json
{"schema":1,"name":"example","version":"1.0.0","revision":"0000000000000000000000000000000000000000","nectere":{"min":"1.0.0","max_exclusive":"2.0.0"},"nexum":{"min":"3.0.0","max_exclusive":"4.0.0"},"capabilities":["agent"],"entry":"agents/example/agent.md","files":[{"path":"agents/example/agent.md","sha256":"<64 lowercase hex digits>"}],"signature":"<128 lowercase hex digits>"}
```

The verifier decodes into Go structs and requires JSON to match `encoding/json.Marshal` of those structs after whitespace is removed. Preserve field order, omit optional empty fields, and use Go's JSON string escaping. Signing bytes are the UTF-8 domain prefix **including its trailing NUL byte**, followed by the compact Go JSON bytes with `signature` omitted. The manifest prefix is `nectere/extension-manifest/v1\x00` and the index prefix is `nectere/extension-index/v1\x00`. The signature is the lowercase hex encoding of the 64-byte Ed25519 signature. Marshal the unsigned typed manifest as `unsignedJSON` using Go's `json.Marshal` before signing.

```go
message := append([]byte("nectere/extension-manifest/v1\x00"), unsignedJSON...)
signature := hex.EncodeToString(ed25519.Sign(privateKey, message))
```

For an index, marshal its unsigned typed struct in field order (`schema`, `sequence`, `packages`) and use the index domain. A signature establishes trust only when verified with the configured public key.

Run `nectere-ext check` in a signed package or staged plugin directory. From another directory, place flags before positional arguments.

```sh
nectere-ext check <package-dir>
nectere-ext check --plugin <root> --json
nectere-ext verify --registry <root>
nectere-ext stage --root . --out <dir> --target darwin/arm64 --offline
nectere-ext publish --registry <root> --key <private-key-path> --sequence 1 <package-dir>...
```

The published registry serves its signed index at `registry.containerlabs.io/v1/index.json` and content-addressed raw bytes at `v1/objects/<sha256>`. A staged plugin records its selection in `extensions.lock.json`, with registry metadata in `extensions/index.json` and objects in `extensions/objects/`. Keep the private signing key outside the package and registry.

## Using a pinned release

The signature covers each portable profile. The release build also checks the generated Markdown and TOML files in native host bundles against the generators' output. Use the release archive checksum to check the complete host distribution. Running `verify --plugin` separately checks the signed inputs, installed descriptors and helper binaries, and the presence of the generated host profiles.

Every host ships the [signed companion snapshot](https://github.com/WillBeebe/nectere-extensions/releases/tag/v1.0.1) at registry sequence 2. It contains three profiles at `1.0.1` and two helpers at `1.0.0`. The profiles and helper descriptors under `agents/` are mirrors of the signed files. Edit their sources in the companion repository. Run its `build.sh` from a clean checkout, then use `publish --pin /path/to/nectere` with the other publishing flags above to refresh the signed snapshot and mirrors. Regenerate host bundles and review the lockfile, including witness approvals, before shipping. Keep old objects available for offline use. To revert a deployment, sign the earlier selection at a higher sequence number.

For a normal checkout, `make build` downloads the two pinned binaries on the first build. Set `NECTERE_EXT_CACHE` to a directory of digest-named objects and `NECTERE_EXT_OFFLINE=1` for a disconnected build. The installed runtime never fetches extensions. The [registry index](https://registry.containerlabs.io/v1/index.json) and every manifest are independently signed. A copied snapshot can be checked offline against the maintainer public key embedded in the checker. Local authors can specify `--pub FILE` for their own test packages. Installed plugins use the embedded trust anchor.

Use `verify` for a data-only check. Use `check` only on code you trust. It starts the native helper as your OS user with temporary data and a scoped loopback identity. It does not provide OS isolation. It runs the host contract with disposable actors, without a model, and verifies the actual executable for the local platform. Exit 0 means success, 1 means verification or conformance failed, and 2 means invalid command usage.

## Helper protocol

Implement the Go `exthelper.Engine` interface or speak newline-delimited JSON on standard input and output. Reply once per request with the same `id`, `ok`, `agent` and `zero_llm_tokens: true`. Use stderr for diagnostics. The maximum frame is 8 MiB. A malformed frame returns an error and leaves the stream usable.

| Request | Expected reply |
| --- | --- |
| `ping` | `pong` with `protocol_version: 1` and the declared agent name |
| `init` | `init_ack` after validating the member identity |
| `refresh_token` | `refresh_token_ack` |
| `turn` or `wake` | `turn_result` with action and summary or error |
| `shutdown` | `shutdown_ack` and exit 0 |

A binding executable witness requires both signed capabilities, a pinned binary digest, a separate verifier enrollment and assignment to the task. The host sends the report hash, artifact slot and expected SHA-256. Read the artifact through authenticated MCP and submit `nex_witness_review` with `expected_report_hash`. The host checks the committed receipt against that enrollment and generation. An acknowledgment alone cannot settle work.

The checker also probes `--version` (binary name and version, exit 0), unknown flags (exit 2) and `--oneshot` (one JSON line in, one reply out, exit 0 on success or 1 on a malformed frame).
