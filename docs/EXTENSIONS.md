# Signed extensions

Nectere extensions are built and verified before packaging; verification does not execute extension code. Extension sources are maintained in [WillBeebe/nectere-extensions](https://github.com/WillBeebe/nectere-extensions). Each package directory contains `nectere-extension.json` and the files it declares. See [nectere-extension.schema.json](nectere-extension.schema.json) for the signed manifest shape. The verifier also checks constraints that JSON Schema cannot express, including matching the name to the entry path, file digests and sources, version compatibility, canonical encoding, and signatures.

| Primary capability | Required entry | Other files |
| --- | --- | --- |
| `agent` | `agents/<name>/agent.md` | None |
| `zero-token-helper` | `agents/<name>/agent.json` | Targeted `bin/nectere-<command-suffix>` executables; `protocol` must be 1 |
| `skill` | `skills/<name>/SKILL.md` | Files beneath `skills/<name>/` |
| `pipeline-component` | `pipelines/components/<name>.yaml` | Files beneath `pipelines/components/<name>/` |

Exactly one primary capability is required. `verifier/witness` may additionally be specified for an agent or helper. A helper's targeted files use the same binary path for each target. For example, the source for `{"path":"bin/nectere-pacer","target":"darwin/arm64",...}` is `targets/darwin/arm64/bin/nectere-pacer` in the package. Supported targets are `linux/amd64`, `linux/arm64`, `darwin/amd64`, and `darwin/arm64`. Untargeted file paths are relative to the package. Each signed `sha256` is lowercase hex for the raw file bytes. Ranges contain inclusive `min` and exclusive `max_exclusive` versions; `revision` is a 40-character lowercase Git commit hex string.

For authoring, an unsigned manifest uses the same field order as below, omitting `signature`; initial file `sha256` values may be empty when publishing fills them. A signed manifest must contain actual hashes and a signature. Omit `protocol` except for helpers, and omit `target` for untargeted files. For example, with the hash and signature replaced by actual values:

```json
{"schema":1,"name":"example","version":"1.0.0","revision":"0000000000000000000000000000000000000000","nectere":{"min":"1.0.0","max_exclusive":"2.0.0"},"nexum":{"min":"3.0.0","max_exclusive":"4.0.0"},"capabilities":["agent"],"entry":"agents/example/agent.md","files":[{"path":"agents/example/agent.md","sha256":"<64 lowercase hex digits>"}],"signature":"<128 lowercase hex digits>"}
```

The verifier decodes into Go structs and requires JSON to match `encoding/json.Marshal` of those structs after whitespace is removed. Preserve field order, omit optional empty fields, and use Go's JSON string escaping. Signing bytes are the UTF-8 domain prefix **including its trailing NUL byte**, followed by the compact Go JSON bytes with `signature` omitted. The manifest prefix is `nectere/extension-manifest/v1\x00`; the index prefix is `nectere/extension-index/v1\x00`. The signature is the lowercase hex encoding of the 64-byte Ed25519 signature. For example, after marshaling the unsigned typed manifest as `unsignedJSON` using Go's `json.Marshal`:

```go
message := append([]byte("nectere/extension-manifest/v1\x00"), unsignedJSON...)
signature := hex.EncodeToString(ed25519.Sign(privateKey, message))
```

For an index, marshal its unsigned typed struct in field order (`schema`, `sequence`, `packages`) and use the index domain. A signature establishes trust only when verified with the configured public key.

Commands (place flags before positional arguments):

```sh
nectere-ext check <package-dir>
nectere-ext check --plugin <root> --json
nectere-ext verify --registry <root>
nectere-ext stage --root . --out <dir> --target darwin/arm64 --offline
nectere-ext publish --registry <root> --key <private-key-path> --sequence 1 <package-dir>...
```

The published registry serves its signed index at `registry.containerlabs.io/v1/index.json` and content-addressed raw bytes at `v1/objects/<sha256>`. A staged plugin records its selection in `extensions.lock.json`, with registry metadata in `extensions/index.json` and objects in `extensions/objects/`. Keep the private signing key outside the package and registry.
