# Voice turn policy

A session serializes each spoken batch. The [Fari turn](internal/turnpolicy/actor.fari) decides which stream frame to issue, whether to bind it to an open draft and whether the verified batch can be committed. Go holds the stream and graph capabilities. A preview has no commit authority. A cancellation without a draft emits an inline no-op.

The host signs the ordered edit fields used by the graph executor. The input transcript and parser timing stay outside the compact payload. A batch larger than 4,096 encoded bytes is refused before signing. The session publishes the next draft state only after the listener accepts the frame and its causal root agrees with the speaker. A downstream graph operation can still report a failure after the voice frame has been accepted.

The delivery gate covers signing, verification, preview or graph mutation, and publication. Up to eight turns including the active turn can enter per session. An additional request receives HTTP 429. A cancelled waiter cannot consume a frame. After verification the executor runs even if the client stops waiting. The gate orders voice effects within one live session and provides no durable deduplication of independent HTTP retries.

Before reading the request body, transcription or semantic parsing, the host captures the session and the verified stream root. A newer frame, including a cancellation, invalidates the pending result. A stale result receives HTTP 409 and cannot close a later draft. Slow recognition never holds the delivery gate.

Build a current Fari compiler with the async Go target. From this checkout run

```sh
FARIC=/path/to/faric internal/voicegraph/internal/turnpolicy/generate.sh --check
go test -race ./internal/voicegraph/...
go test -race ./internal/server -run TestVoice
```

Use `--write` to refresh the checked-in Go file. The tests replay both draft states, explicit and inferred kinds, cancellation and refusal. The HTTP demo uses a local transcription stub. These checks do not measure speech recognition accuracy or durable recovery after process death.
