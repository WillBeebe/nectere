# `github.com/WillBeebe/nectere/v2/integration/extcompat`

Dedicated integration test module exercising real external helpers from
`github.com/WillBeebe/nectere-extensions` against the Nectere host forwarding
shim (`github.com/WillBeebe/nectere/v2/exthelper`), the standalone SDK
(`github.com/WillBeebe/nectere/sdk/exthelper`), and public host binaries
(`cmd/nectere-ext`, `cmd/nectere-exec`, `cmd/dag-runner`).

## Design Invariants

- **No reverse parent dependency:** Keeping real-helper integration tests in
  this nested module removes `github.com/WillBeebe/nectere-extensions` from the
  parent `github.com/WillBeebe/nectere/v2` module's build and test graphs.
- **No exposed daemon internals:** Tests import only public Go APIs and drive
  host daemons/CLIs strictly through their public binary, NDJSON, and loopback
  HTTP/MCP contracts.
- **No committed local `replace` directives:** Run candidate cross-module tests
  with an external scratch `go.work` file listing the parent checkout, `sdk`,
  and `integration/extcompat`:

```bash
go work init /path/to/nectere /path/to/nectere/sdk /path/to/nectere/integration/extcompat
GOWORK=/path/to/scratch.work go -C /path/to/nectere/integration/extcompat test -mod=readonly -race -count=1 ./...
```
