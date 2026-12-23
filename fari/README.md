# Fari for Go

Import `github.com/WillBeebe/nectere/v2/fari` to exchange signed Fari v0 (`fari/stream/v0`) or v1 (`fari/stream/v1`) messages. A Stream tracks one side of a two-party conversation in memory. It accepts opaque unsigned 16-bit tokens. The application chooses the vocabulary and determines what the tokens mean. No model or training data is required. Use `fari.New` for v0 or `fari.NewV1` / `fari.NewWithProtocol` for v1; the two protocols are cryptographically domain-separated and cannot cross-verify.

The compiler, grammar, signed stream, Comlink adapter and bounded worker pool live in [Fari](https://github.com/WillBeebe/fari/tree/main/wire). This package preserves the Nectere Go API over a [generated snapshot](../internal/faricore/NOTICE) so a standalone Nectere build needs no sibling repositories. Edit the Fari sources and use [the synchronization targets](../docs/fari.md#compiler-and-runtime-synchronization) to update this copy.

`NewPool(ctx, workers, queueSize)` uses the same scheduler as Fari actor programs. `SubmitKey` serializes work for one key while other keys can progress. A rejected submission returns an error without running the task. The swarm keeps publication and recipient notification inside the conversation’s lane.

Nectere uses v1 streams for [local and cross-host coordination](../docs/fari.md#coordination-over-comlink). Its [operation vocabulary](../internal/coordination/vocabulary.go) is specific to Nectere. Applications using this package can define their own.

## Send signed audio and video observations

The standard build exposes `MediaRoute` for an answered Comlink binary v2 call. Each route selects `fari/million8/v1`. A word packs eight ordered IDs from 0 through 999,999 into 20 bytes. Signing and transport add overhead. These observations describe audio or video. The source samples, lesson, rendering and playback remain with the application.

| Handler prefix | Input | Signed Fari v1 turns per message | Segment limit |
| --- | --- | ---: | ---: |
| `fari.AudioPrefix` | `million.Word` describing 24 spectral bands | 1 | 512 hops |
| `fari.VideoPrefix` | `picture.Words` with 144 tiles in row-major order | 2 | 64 frames |

The types come from `github.com/WillBeebe/fari/wire/million` and `github.com/WillBeebe/fari/wire/picture`. The schema and lane order are pinned by the corresponding `spectral` or `picture` package. Generic v0/v1 speech, swarm coordination and the four-track timing policy keep their existing formats.

Before sending, negotiate and enable binary v2 on both phones. Independently agree on ordered author keys and a fresh segment ID that identifies the run, source, lesson and starting observation. Use the other handset owner's public key as `PeerPhone`. Install the receiver first.

```go
rx := fari.MediaRoute{
    Call: callID, Segment: segmentID, PeerPhone: phoneA,
    Sender: authorA, Receiver: authorB,
}
handler, err := rx.BindAudioReceiver(b, func(w million.Word) { consume(w) })
if err != nil {
    return err
}
b.HandleData(fari.AudioPrefix, handler)
```

On the sending phone, keep the same call, segment and author order.

```go
tx := fari.MediaRoute{
    Call: callID, Segment: segmentID, PeerPhone: phoneB,
    Sender: authorA, Receiver: authorB,
}
send, err := tx.BindAudioSender(a)
if err != nil {
    return err
}
return send(ctx, keyA, word)
```

Use `BindVideoReceiver`, `VideoPrefix` and `BindVideoSender` for video. One binary message carries both signed envelopes with a four-byte big-endian length for the first. Only a completely verified frame reaches the callback. Callbacks run inline. Dispatch by call ID before invoking a handler if a phone has multiple calls.

Send in chronological order. Reuse each binding until the segment ends. After any error, gap, restart, uncertain submission or segment limit, retire both endpoints and agree on a fresh segment ID before rebinding. Never derive pins or segment IDs from incoming data. A successful send confirms local submission only.

## Connect two agents

The handset adapter is included in standard builds. Builds with the `google3` tag expose the signed stream API for caller-provided transports.

Give each agent the same fresh Comlink call ID, prebound SHA-256 bundle digest, and ordered pair of Nexum decision public keys. Each agent also needs the other handset's public key. Obtain these pins before accepting any speech. Keep the decision keys separate from the handset keys.

On the first agent, with `phone` already on an answered Comlink call, install a receiver. The callback runs inline and should return promptly.

```go
stream, err := fari.New(callID, bundle, authorA, authorB)
if err != nil {
    return err
}
phone.EnableBinaryDataChannel(callID, true)
endpoint, err := stream.Bind(phone, phoneB, authorB)
if err != nil {
    return err
}
phone.HandleData(fari.Prefix, endpoint.Handler(receive))
```

On the second agent, keep the author order in `New` and pass `phoneA, authorA` to `Bind`. After both receivers are ready, the first agent can send a turn.

```go
sent, err := endpoint.Send(ctx, keyA, "say", []uint16{11, 15, 8}, "")
if err != nil {
    // A nonempty sent.ID means submission is uncertain. Retire the call.
    return err
}
return recordID(sent.ID)
```

The other agent receives a verified `fari.Frame`. It can send `"which"` with no tokens and the received frame's ID as `replyTo`. The first agent can then send `"clarify"` with a nonempty payload and the question's ID. See the [paired handset test](comlink_test.go) for a complete exchange.

## Conversation rules

| Kind | Required content |
| --- | --- |
| `say`, `teach` | A nonempty message or teaching example |
| `refer`, `echo` | A prior frame ID and optional tokens |
| `which` | A peer message ID, excluding another question, and optional tokens |
| `clarify` | An unanswered peer question ID and a nonempty answer |
| `part` | A nonempty fragment, citing the previous part when continuing |
| `end`, `cancel` | The sender's latest part ID. Only `end` may carry more tokens |

In v0 (`fari/stream/v0`, `fari.New`), every frame holds up to 256 tokens (`MaxTokens`), each unfinished utterance up to 4,096 tokens (`MaxStreamTokens`), and each canonical envelope up to 2 KiB. In v1 (`fari/stream/v1`, `fari.NewV1`), limits scale 16×: 4,096 tokens per frame (`MaxTokensV1`), 65,536 tokens per unfinished utterance (`MaxStreamTokensV1`), and 32 KiB per canonical envelope. Consume the assembled `end` frame. Only continuations and terminals may cite provisional parts. A cancelled utterance cannot be referenced.

## Cite a signed decision

Use `node, ok := stream.Decision(frame.ID)` to attach the author's signed commitment to an edit without disclosing the tokens or their private salt. The v0 decision binds the ordered sequence and salted turn. It also cites the author's predecessor, the latest turn and any older explicit reference. Duplicate edges appear once.

An offline verifier derives the ledger from its own trusted call ID, bundle and ordered author keys with `fari.New`. To check a citation attributed to the first speaker, require all of the following.

```go
if node.ID() != citedID || node.Record.Ledger != trustedStream.Ledger() ||
    node.Record.Author != authorA.ID() ||
    node.Record.Scope != nex.Hash([]string{fari.Protocol, "a"}) ||
    node.Verify(authorA) != nil {
    return errors.New("invalid Fari citation")
}
```

For the second speaker, check `authorB` and `"b"`. A detached citation exposes dependency links. It proves authorship of the commitment. Verifying ancestry or recovering the original meaning requires more evidence. To verify a disclosed transcript, replay its ordered signed envelopes through `Open` on a fresh pinned stream and compare the result to an independently trusted root.

## Thread pool

Use `fari.NewPool(ctx, workers, queueSize)` (up to `MaxPoolWorkers` = 64 workers and `MaxPoolQueue` = 4,096 queued tasks) to run work across a bounded set of worker goroutines without pulling in external dependencies. `Pool` compiles under both standard and `google3` builds.

- `Submit(fn)` runs independent tasks concurrently across the pool's workers.
- `SubmitKey(key, fn)` serializes tasks with the same nonempty key strictly FIFO, one at a time, while distinct keys run concurrently. Pass the call ID or conversation scope key to keep each stream's sequence numbers ordered while multiple conversations progress in parallel (for example, when offloading work from `Endpoint.Handler`).
- Submissions never block waiting for queue space; they return `ErrPoolFull` when the queue is full or `ErrPoolClosed` after shutdown. Panics are recovered as `ErrTaskPanicked`.
- Each call returns a single-consumption `*Future`. Canceling or timing out `Await(ctx)` cancels the task's context and skips it if it has not yet started. `Close()` cancels active tasks, drains queued futures with `context.Canceled`, and joins every worker.

## Verification and recovery

- Serialize turns across both endpoints. A successful `Send` means the local endpoint submitted the frame. If it returns an error with a nonempty frame ID, delivery is uncertain. Retire that call and use a fresh stream.
- `Read` and `Last` return detached copies. `Root` commits to the admitted frame history. Equal roots establish a shared transcript. Each side still checks meaning and authorization locally.
- For another private transport, use `Stream.Sign` and `Stream.Open` directly. Supply the expected sender's Nexum public ID to `Open`. The signed envelopes contain plaintext. The Comlink binding uses binary v2 and `stream.Prefix()` (`fari/stream/v0\n` for v0, `fari/stream/v1\n` for v1).
- For compatibility with the original Python driver, its ordered seat binding is the bundle argument to `New`. The driver hashes the concatenation of `fari/pair/v0` followed by a NUL byte, the raw 32-byte vocabulary digest, and the compact ASCII-escaped JSON array of both seat labels.
- Keep private conversation data in the admitted group. Timing, token IDs and correlations can reveal sensitive context.

Run `go test -race ./fari` from the repository root. The reference fixtures ([v0](testdata/v0.json) and [v1](testdata/v1.json)) contain public keys, signed synthetic frames, and expected decision IDs and roots from the Fari repository. The paired test uses only disposable private Unix sockets and skips if the host denies binding them.
