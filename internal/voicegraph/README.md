# Voice turn policy

A session serializes each spoken batch. The [Fari turn](internal/turnpolicy/actor.fari) decides which stream frame to issue, whether to bind it to an open draft and whether the verified batch can be committed. Go holds the stream and graph capabilities. A preview has no commit authority. A cancellation without a draft emits an inline no-op.

The host signs the ordered edit fields used by the graph executor. The input transcript and parser timing stay outside the compact payload. A batch larger than 4,096 encoded bytes is refused before signing. The session publishes the next draft state only after the listener accepts the frame and its causal root agrees with the speaker. A downstream graph operation can still report a failure after the voice frame has been accepted.

The delivery gate covers signing, verification, preview or graph mutation, and publication. Up to eight turns including the active turn can enter per session. An additional request receives HTTP 429. A cancelled waiter cannot consume a frame. After verification the executor runs even if the client stops waiting. The gate orders voice effects within one live session and provides no durable deduplication of independent HTTP retries.

The host captures the session and verified stream root before reading the request body. A newer frame, including a cancellation, invalidates an upload or recognition in progress. Up to eight recognitions can run per session. The ninth receives HTTP 429 before transcription starts. This limit also covers semantic parsing. Recognition runs outside the delivery gate, so cancellation remains available while all eight slots are occupied.

## Browser speech

Push-to-Talk and voice activity detection can use a local Parakeet recognizer. Install `numpy` and `sherpa-onnx` in a Python environment. Set `PARAKEET_MODEL_DIR` to the Sherpa ONNX Parakeet TDT English v2 directory containing `encoder.int8.onnx`, `decoder.int8.onnx`, `joiner.int8.onnx` and `tokens.txt`. From the repository root, run the loopback server in one terminal.

```sh
python3 sidecars/voice/transcribe.py "$PARAKEET_MODEL_DIR" --port 4189
```

Start the demo in a second terminal and open [the voice graph](http://127.0.0.1:4188/voice).

```sh
NECTERE_VOICE_STT_URL=http://127.0.0.1:4189/v1 ADA_AUDIO_MODEL=parakeet-tdt \
  go run ./cmd/nectere-voice-demo
```

Hold Space while speaking. The browser sends 16 kHz mono WAV previews and submits the whole utterance on release. The separate Live Stream control uses browser speech recognition.

For browser speech, only one clear hold or simple task addition matching the preceding preview can apply automatically. Incomplete commands and unclear targets prompt a repeat. Other valid edits, including skip and cancel, return `review_required: true` and stay in preview. To accept, send an `end` frame with `confirm: true` and both identifiers from that preview, omitting the transcript and edit fields. To discard, send `cancel` with both identifiers.

## HTTP continuations

Clients sending `POST /api/swarms/{id}/voice-frame` or `voice-audio` must choose a kind.

| Intent | Kind | Required fields |
| --- | --- | --- |
| Independent command with no pending draft | `say` | Omit both identifiers |
| Open a preview | `part` | Omit both identifiers |
| Revise a preview | `part` | Echo both identifiers |
| Commit a preview | `end` | Echo both identifiers |
| Discard a preview | `cancel` | Echo both identifiers |

Every successful preview returns `frame.stream_generation` and `frame.draft_id`. Copy both opaque strings from the latest response to the next request as top-level `stream_generation` and `draft_id`. Use JSON for `voice-frame`, multipart fields or query parameters for `voice-audio`. The generation identifies the pinned session. Each revision replaces the draft ID with its verified frame ID. Wait for the response before sending a continuation. An unrelated SSE event cannot supply the identity of your intended draft.

The same fields apply to `POST /api/swarms/{id}/dag/batch`. A dry run opens or revises a preview. To commit that preview send both fields with the operations. An independent batch omits them and requires an idle session.

Older HTTP clients using an implicit kind must choose one explicitly. Use `say` for former standalone `end` requests. Unknown or missing kinds return HTTP 400. A stale or incomplete continuation, a standalone command while a draft is pending, or an `end` without a draft returns HTTP 409 before signing or graph changes. Do not retry a rejected final as a standalone command. The in-process Go submission API still supports inferred kinds.

## Fari 5 timing conversation

An operator can authorize one conditional hold in an existing local swarm. The daemon needs an active TurnLoop, a coordinator and a task eligible for a hold. The timing route never starts TurnLoop. Ordinary microphone, WAV, text and browser requests continue to use the voice turn policy above.

With `NECTERE_TOKEN` set to the operator token, select the swarm and task explicitly. This invocation **can put the task on hold**.

```sh
nectere-voice -nectere http://127.0.0.1:4173 -swarm "$SWARM_ID" \
  -timing recording.ndjson -hold-if-yes review
```

Use `-timing -` to stream JSON lines from stdin. Supply one window of media already prepared in the formats below. Each line is a single JSON object of at most 8,192 bytes. The CLI supplies the authorization, opens the call when the first line arrives and prints one JSON result per input step, excluding continuations. It bypasses transcription and sends the observations to the selected daemon. The daemon creates a signed local Comlink call and runs the [compiled timing policy](../conversation/timing/timing_gen.go) on that call. No public exchange or external model participates.

| `kind` | Additional fields |
| --- | --- |
| `still` | `data` holds the reference image as base64 of 2,304 grayscale bytes, 64 × 36 in row order. |
| `video` | `slot` is 0 or 1. Supply one frame per slot using the same `data` format as the reference. |
| `audio` | `slot` is 0 or 1. Supply one block per slot as `data`, base64 of 320 mono PCM16LE samples at 16 kHz. |
| `caption` | `text` is a cue of 1–16 UTF-8 bytes. Set a positive `revision` and increment it for corrections. Use `partial: true` for an interim value. |
| `finish` | End the window and evaluate the final answer. |
| `cancel` | Discard the window. |

Each slot covers 20 ms. The cue `together` asks whether the louder block coincides with the frame closer to the reference. The cue `apart` asks the inverse. Ties, missing inputs and unknown cues cannot authorize a hold. For example, after supplying the five binary observations, the final three lines could be

```jsonl
{"kind":"caption","revision":1,"text":"apart","partial":true}
{"kind":"caption","revision":2,"text":"together"}
{"kind":"finish"}
```

The fixed deadline is two seconds from opening. The call accepts at most eight media events and the compiled policy has a 16,384-byte budget. The server admits one active timing window per swarm and eight per server. It closes abandoned windows at the deadline. EOF without a terminal marker attempts cancellation.

Direct clients send authenticated JSON to `POST /api/swarms/{id}/voice-timing`. Start with `{"kind":"open","hold_if_yes":"review"}`. On every subsequent step add the latest opaque `continuation` from the previous response. Keep this value private. A continuation works once and only for that swarm and call. Wait for each reply before submitting the next step. Stale or overlapping requests return HTTP 409.

Only a verified final `yes` can consume the original authorization. The server checks the voice stream position, coordinator and task again, then signs the hold and reports a content-free TurnLoop checkpoint. Inspect `applied` and `checkpoint` separately. If the hold succeeded but the checkpoint failed, the result still has `applied: true` and the CLI exits with an error. After a lost finish response, inspect the task and board before opening another call. Never replay a hold to repair a missing checkpoint.

## Verification

Build a current Fari compiler with the async Go target. From this checkout run

```sh
FARIC=/path/to/faric internal/voicegraph/internal/turnpolicy/generate.sh --check
go test -race ./internal/voicegraph/... ./cmd/nectere-voice
go test -race ./internal/server -run '^(TestVoice|TestFari5)'
```

Use `--write` to refresh the checked-in Go file. The tests replay both draft states, explicit and inferred kinds, cancellation and refusal. The HTTP demo uses a local transcription stub. These checks do not measure speech recognition accuracy or durable recovery after process death.
