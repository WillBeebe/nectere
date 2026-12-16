# Codex

Codex is Nectere’s in-memory ring database. Use `nex_codex` to collect one signed value from each invited member of a local swarm. Use [Scriptum](scriptum.md#edit-with-codex) to edit a file with Codex as its store. For a private conversation between two members, use [Fari](fari.md).

The [public Go package](../codex/README.md) also supports independent nodes over Comlink. The [OpenAI Codex host driver](CODEX_DRIVER.md) is separate. The database works with all Nectere hosts.

## Hand off a result

Suppose `parser` and `tests` need to exchange their findings. The coordinator calls `nex_codex` with the exact names of the two active local members. Replace `S` with the swarm ID.

```json
{"swarm_id":"S","action":"open","writers":["parser","tests"]}
```

`open` returns the session ID, ring digest, writers, replica count and quorum. Use the returned session ID for `C` below. Only the coordinator and invited members can inspect an open session. Each caller must have a verified local identity.

The `parser` worker records a conclusion under its own signing key.

```json
{"swarm_id":"S","action":"put","session":"C","value":"The parser accepts an empty token list. Cover that case in the fixture."}
```

The write returns a certificate containing the signed record digest and two owner receipts. Repeating the same value is safe. A different value conflicts. Each writer has one immutable slot and may supply 1–8,192 UTF-8 bytes.

The `tests` worker can discover the session and read the value. Each line is a separate call.

```json
{"swarm_id":"S","action":"status"}
{"swarm_id":"S","action":"get","session":"C","writer":"parser"}
```

`status` omits the record bodies. `get` verifies the writer signature and storage certificate before returning the value. Everyone on the roster and the coordinator can read all records. Host transcripts may retain tool arguments and responses. Keep secrets out of the database.

When the swarm no longer needs these records, the coordinator closes the session.

```json
{"swarm_id":"S","action":"close","session":"C"}
```

## Lifetime and trust

- Each live swarm can have one general Codex session. Closing it or finishing, pruning or shutting down the swarm releases its memory. A new session receives fresh identities and a new ID. Stale calls cannot alter it.
- The tool uses three logical replicas in one daemon. All three share a process lifetime. This mode gives signed receipts and deterministic retries without requiring a running exchange. It cannot survive daemon failure.
- A Scriptum draft uses its own session and separate writer roster. Closing general memory does not close a draft. Database receipts establish replication. The task lease, independent witness and accepted Nexum handoff still govern publication.
- The tool is always loaded alongside `nex_fari` in the local MCP server. It requires `mcp:coord` on a loopback upstream. Generic Comlink and non-loopback relay forwarding do not expose this tool. Native replication is available through Codex nodes and accepted Comlink calls.

## Further reading

See the [20-process trial](../benchmarks/scriptum_ring/README.md) for measured results and the [design](plans/scriptum-ring.md) for continuous editing, recovery and future work.
