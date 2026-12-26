# Nectere Helper SDK (`github.com/WillBeebe/nectere/sdk`)

Standalone Go standard-library-only SDK for Nectere Style #3 zero-LLM-token
helpers (`github.com/WillBeebe/nectere/sdk/exthelper`).

- **Candidate release tag line:** `sdk/v0.x.y` (initial target: `sdk/v0.1.0`; unpublished candidate).
- **Wire contract:** NDJSON v1 (`ProtocolVersion = 1`, `MaxProtocolLineBytes = 8 MiB`).
- **Canonical shared identity envelope:** `exthelper.ExecAuthEnvelope`, plus
  public normalization, validation, environment bootstrap, loopback-URL, tool
  name normalization, and child-process environment filtering primitives.
- **Separate version reporting:** SDK/helper versions are resolved independently
  from Nectere host versions (`--version`, `--version-json`, `VersionInfo`, and
  `pong`/`init_ack` handshake fields).
- **Authority boundary:** Token issuance, live verification, grant decisions,
  revocation, and host policy remain strictly inside the Nectere host. This
  module has zero dependency on `github.com/WillBeebe/nectere/v2`, daemon
  internals, Fides, extension implementations, or SQLite.
