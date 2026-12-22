# Read one organized Memoria scope from Nectere

This optional adapter gives a fresh Cogito access to a host-selected
snapshot. The host supplies an exact scope. The Cogito can see the room
names and choose rooms for a question. Nectere resolves their note IDs
through its [graph snapshot](../graph/index.go). The Memoria peer ranks
those notes and returns the requested number of passages or fewer.
Nectere checks every returned ID before releasing the batch.

## Try the two local processes

From the Nectere checkout, with the matching Memoria checkout next to it
and the Go modules already cached, run the Memoria build helper. It builds
both `dag-ctl` and `memoria-peer` without changing either module file.
The example uses the frozen lab catalog included in that checkout.

```sh
../memoria/engine/bridge/build.sh
bin=../memoria/build/bridge
snapshot=../memoria/engine/lab/frozen/grouped.memoria
"$bin/dag-ctl" exp memoria-recall --reader "$bin/memoria-peer" \
    --snapshot "$snapshot" --scope lab/shared --list
printf '%s\n' '{"question":"What removed the hum during the Niobe recording session?","rooms":["baltimore-recording-hum"],"limit":2}' |
    "$bin/dag-ctl" exp memoria-recall --reader "$bin/memoria-peer" \
    --snapshot "$snapshot" --scope lab/shared
```

The local CLI accepts one JSON object per line. A successful reply has
`hits` in rank order and `candidates` counting the selected IDs. Each hit
contains `id` and `text`. For a flat comparison, omit `rooms` and supply
`"flat":true`. This searches the entire granted scope. A missing or empty
room selection, a repeated or unknown name, an injected ID, or a hit
outside the selection fails the call. A valid search may return zero hits.
A CLI caller should check the final exit status, since each reply streams
as it is validated.

## What crosses the call

[Dial and Answer](call.go) start one local-only Comlink call. The two
processes generate separate endpoint credentials and Fari signing identities.
The private bootstrap pipes exchange their public credentials, a fresh
socket location and readiness. The CLI closes both pipes before handling
any question. The [Comlink binding](link/link.go) signs Fari v1 frames
under `nectere/memoria/recall/v1`. Verification checks the peer, call,
sequence, kind and reference to the preceding frame.

The logical [token protocol](codec.go) uses five opcodes.

| Opcode | Sender | Contents |
| --- | --- | --- |
| 1 | Memoria | Scope version, scope, room names and note IDs |
| 2 | Nectere | Result limit, question and sorted selected IDs |
| 3 | Memoria | Count and ranked pairs of note ID and text |
| 4 | Nectere | Finish |
| 5 | Memoria | Acknowledge finish |

Each opcode and the result limit occupy one 16-bit token. The version
occupies four tokens. Each list starts with a two-token count. Text
starts with a two-token UTF-8 byte length, followed by two bytes per
token, padding an odd last byte with zero. All fields use big-endian
order. Each logical turn allows at most 1,048,576 tokens. Turns larger
than a single frame use signed fragments with signed continuation requests.
Unexpected opcodes, malformed lengths, extra tokens or a disconnect
before acknowledgement fail the exchange.

Go hosts can use `Dial`, `Client.Rooms`, `Client.Recall` and
`Client.Finish` directly. Always defer `Client.Close`. On the Memoria
side, `Answer` takes the granted partition and a search callback. Use an
empty slice for zero hits. Questions are limited to 16 KiB, result limits
to 1–16, and passages to 64 KiB. The CLI reader has a ten-minute lifetime.

## Scope and trust

Use a trusted executable and an authorized local snapshot. The call
authenticates the ephemeral peers established by the host. The host is
responsible for caller identity, snapshot provenance and file permissions.
Room choices help retrieval. All rooms of a scope share the same grant.
For narrower access, export just the authorized rooms into a separate
snapshot before launch. A signature cannot establish the truth of a
passage. This read-only experiment leaves the running daemon and its
production routing unchanged.

Run the Go tests on a host with local socket support.

```sh
go test ./cogitamus/memread/... ./cmd/dag-ctl
go test -race -short ./cogitamus/memread/...
```
