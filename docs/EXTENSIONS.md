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
nectere-ext pin --registry <root> --root <checkout> --sequence <number> --index-sha256 <digest>
nectere-ext stage --root . --out <dir> --target darwin/arm64 --offline
nectere-ext publish --registry <root> --key <private-key-path> --sequence 1 <package-dir>...
```

The published registry serves its signed index at `registry.containerlabs.io/v1/index.json` and content-addressed raw bytes at `v1/objects/<sha256>`. A staged plugin records its selection in `extensions.lock.json`, with registry metadata in `extensions/index.json` and objects in `extensions/objects/`. Keep the private signing key outside the package and registry.

Release maintainers can use [`pin`](nectere-2.md#import-the-reviewed-snapshot) on a fresh disposable checkout to import an independently reviewed, signed snapshot without the publisher's key. The command accepts only a higher sequence with the same package names, capabilities, witness assignments, protocol and file layout. It rejects changed local mirrors and checks every target's bytes before writing. It works offline and never executes the helpers. An interrupted multi-file update may leave the checkout incomplete. Start again from a clean checkout in that case.

## Using a pinned release

The signature covers each portable profile. The release build also checks the generated Markdown and TOML files in native host bundles against the generators' output. Use the release archive checksum to check the complete host distribution. Running `verify --plugin` separately checks the signed inputs, installed descriptors and helper binaries, and the presence of the generated host profiles.

Every host ships the [signed companion snapshot](https://github.com/WillBeebe/nectere-extensions/releases/tag/v1.5.2) at registry sequence 4. It contains three profiles and two helpers at `1.5.2` (the five reviewed package inputs listed in [extensions.lock.json](../extensions.lock.json): `emergent-knowledge-crystallizer`, `federated-verifier-guild`, `mobile-accord-concierge`, `throughput-pacer-daemon`, and `zero-token-gate-witness`). Unfiltered companion build output is not the snapshot (at tag `v1.5.2` / commit `ee0482d`, `build.sh` invokes `extbuild` and `--nectere-v2` emits eight packages at default version `2.0.0`, whereas this snapshot pins only the five baseline packages re-versioned to `1.5.2` at sequence 4, and the opt-in rehearsal in `cmd/nectere-ext/candidates_test.go` rejects any count other than five). The profiles and helper descriptors under `agents/` are mirrors of the signed files. Edit their sources in the companion repository. For a same-key update of these five packages, follow the [reviewed snapshot import](nectere-2.md#import-the-reviewed-snapshot) to verify the signed registry offline and refresh the mirrors; `nectere-ext pin` cannot rotate the embedded trust anchor because it verifies both the existing and incoming snapshots under the same key (rotation requires updating `internal/extension/key.go` and re-pinning with a rebuilt `nectere-ext publish --pin` using the matching new key). Regenerate host bundles and review the lockfile, including witness approvals, before shipping. Keep old objects available for offline use. To revert a deployment, sign the earlier selection at a higher sequence number.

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

## Contribution policy: extensions first

New optional behavior starts outside the core. Ship it as a signed profile (`agent`), helper (`zero-token-helper`), `skill` or `pipeline-component` under the contract above. Core changes are reserved for guarantees that an extension cannot enforce.

A proposed extension must declare the following before it is pinned.

| Requirement | What to provide |
| --- | --- |
| Owner | A named person or team who answers issues, approves releases and retires the package. |
| Narrow capabilities | Exactly one primary capability, plus `verifier/witness` only when the package must sign reviews. List the tools, paths and peers it needs and nothing broader. A profile description grants no permissions. Only the trusted loader and runtime grant execution, witness or remote access. |
| Negative cases | Fixtures where it must abstain or fail closed, such as a near-miss task, an ineligible reviewer, a missing input, a stale report and an altered binary. |
| Pinned version | A semantic `version`, a 40-character `revision`, file digests and `nectere` and `nexum` ranges, selected in `extensions.lock.json` at a registry sequence. |
| Cost data | Measured tokens, wall time and executable runtime on representative tasks, compared with the ordinary worker and verifier path. |
| Offline behavior | What happens with no network and with `NECTERE_EXT_OFFLINE=1`. The installed runtime never fetches extensions, so the package must work from staged objects or report that it is unavailable. |
| Rollback | How to restore the previous selection by signing it at a higher sequence, and which objects must stay available for outstanding pins. |
| Stop condition | The observable result that retires or disables it, such as no measurable benefit, a policy mismatch, a duplicate side effect or an incorrect approval. |

Users can still discover and name every installed profile directly. A coordinator may suggest an extension when a task matches it, but a suggestion never satisfies or overrides a hard requirement. A missing required profile, witness or pinned helper blocks the assignment instead of substituting another member.

### Promoting a primitive to core

Promote a shared primitive only when all of the following are true.

- Multiple independent extensions need the same guarantee.
- No extension can enforce it, for example because it requires authority over leases, signatures or settlement.
- The decision is written down with the expected maintenance cost and the alternatives considered.

If extracting existing core code would add more coupling than it removes, keep a small adapter in core. Concordia aggregation is the current extraction candidate. The built-in method stays fully operational, and any provider must match its proof bytes and verdicts on saved fixtures before new tasks move.

### What stays in core

Assignment authority, signing, permission checks, leases, replay protection, settlement and evidence validation remain in the core. Extensions can propose, observe and produce artifacts. They cannot approve their own work, widen their own permissions or bypass these checks.
