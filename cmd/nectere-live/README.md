# Nectere live timing

Use one Mac camera and microphone with a remote Nectere 2 host. This is the
Fari 5 timing policy. It understands **together** and **apart**. It cannot
answer open-ended questions or describe the contents of the scene.

## Setup

Build this optional command on each host from the same source revision.

```sh
go build -mod=readonly -o "$HOME/.local/bin/nectere-live" ./cmd/nectere-live
```

Both hosts need an authenticated, connected Antigravity Nectere daemon.
The Mac must allow the receiving host's Comlink handset in its
`NECTERE_COMLINK_ALLOWED_WORKERS` configuration. The receiver needs an SSH
alias for the Mac with a pinned host key, the installed `~/.local/bin/nectere-voice`
command, and a local speech recognizer accepting multipart PCM WAV at
`http://127.0.0.1:4189/v1/audio/transcriptions`. Use a recognizer configured
for local processing without retention.

On the receiving host, run the following with the Mac's SSH destination and
at least ten lowercase hex characters of the SHA-256 digest of the receiving
handset's ID. The Mac requires a unique match among allowed workers.

```sh
nectere-live -mac "$MAC_SSH_ALIAS" -peer "$RECEIVER_FINGERPRINT"
```

The helper opens a loopback page on the Mac for up to 16 minutes. Keep the
terminal open. Each turn starts with a click and requires the browser's
camera and microphone permissions. The browser stops both devices before
sending the turn. Use **End session** to disconnect.

## Try it

Stay still for the reference image. Say **together** as the prompt changes.
Then lean to one side and go quiet. A match means the louder of the two
measured audio blocks occurred with the frame closer to the reference.
Use **apart** to predict the opposite. A tie produces an abstention.
Unclear or conflicting cues stop the check before a graph edit.

The Mac selects a 20 ms PCM block from each interval and its nearest
camera frame within 200 ms. It sends three 64 × 36 grayscale images,
the two offsets and roughly 3.5 seconds of mono 16 kHz audio over the
SSH session. The receiver transcribes the first half and full clip in
memory. It sends the selected PCM blocks, frames, reference and recognized
caption to its local Nectere timing endpoint through the voice CLI.
These are sampled observations in two Fari slots. The two-second policy
deadline begins after capture and speech recognition.

Comlink creates a fresh remote swarm per turn and reads the target task
back. Only a final yes can hold the new temporary task. The command
requires a checkpoint for that hold. Receipt 10 covers one caption and
receipt 11 includes a draft. The Mac reports the outcome and uses local
speech synthesis when an English system voice is available. No media is
posted to the swarm board. Nectere retains normal task and checkpoint
metadata. If cleanup fails, inspect the reported swarm before repeating
the turn. A lost finish response is never retried automatically.

Run `go test -race ./cmd/nectere-live` for media bounds, caption handling,
receipt validation and task-specific readback.

## Ask open-ended questions

Run the same command with `-talk`. Both hosts need the same helper build.
The Go module pins the Memoria scene package used by both hosts.

On the receiver, use a dedicated loopback Ollama instance with cloud
inference disabled and the local `qwen3-vl:2b-instruct` model on port 4191.
The default thinking model can exhaust the reply budget before answering.
Speech recognition uses port 4189.

```sh
nectere-live -talk -mac "$MAC_SSH_ALIAS" -peer "$RECEIVER_FINGERPRINT"
```

Each click captures up to 15 seconds of speech plus three color images.
Pause or click **Send now** to send the turn. **Discard** stops capture
without sending. The devices stop before upload. A Comlink swarm binds
the two hosts. SSH carries each complete question and reply. This mode
creates no tasks and has no access to model tools or the timing hold.

The receiver transcribes locally. For new views the vision model answers
and estimates one subject's object category, color, position and action.
Memoria keeps eight sets of four numeric codes per call in receiver RAM.
They are guesses, isolated from shared learning. Earlier images and prose
never enter the next model call. English follow-up cues select at most one
estimate, sometimes only its color. Nectere compares the estimates locally.
The recognizer never receives earlier values. Simple questions like “What color was
it before?” use Memoria directly after transcription. This path still
captures a turn but skips the vision model and leaves the last view intact.
Unusual objects may be recognized live yet have no category for recall.
Fast motion can fall between samples.

The Mac page displays up to five exchanges. The Mac helper retains the
latest answer for local speech via the system voice. **Replay** repeats
it without sending a new question. **Stop voice** interrupts playback.
**Clear history** clears the transcript, voice ticket and visual estimates.
Ending the session drops helper state. Local inference services can retain
their own transient caches.

At startup the helper sends at most one reconnect request to an unavailable
handset and waits up to 35 seconds. It never replays media or automatically
retries a failed task edit.

## Compare Qwen and GPT-6 Luna

See [Visual Memoria transfer](transfer-study.md) for the synthetic
comparison, recorded answers and offline replay instructions.

Build the same helper for the two machines. Install the Mac build under
`.local/bin/nectere-live-compare` and run the Linux build with
`-compare -mac "$MAC_SSH_ALIAS" -peer "$RECEIVER_FINGERPRINT"`.
The original `-talk` command remains available. Both modes require the
local vision and speech services described above.

Comparison mode sends each locally transcribed question and the same three
ordered current images to Qwen and Luna concurrently. Luna uses the
installed OpenAI Codex command and the operator's existing authentication,
with an ephemeral run, low reasoning effort, no subagents, and a structured
output schema. Temporary image and result files live in a private directory
in `/dev/shm` on the Linux receiver and are removed at the end of the call.
The comparison sends images and the transcript to OpenAI for inference.

Both Cogitos use the same bounded Memoria scene format, but their eight
estimates are independent. Each stored estimate contains object, color,
position and action. A direct past-object or past-color question can be
answered from Memoria without either model seeing new frames. The UI
indicates when that happens. The current schema does not retain finger
counts. A model's verbal answer alone does not verify a stored estimate.

The page shows both answers, inference time (excluding shared speech
recognition), machine-readable estimates and optional human correctness
ratings. Ratings and displayed transcripts stay in the page for the call.
Clear history resets both Memoria sessions and the score. The spoken reply
reads successful answers in order. Model calls run concurrently, then the
page receives the paired result. An individual model error is displayed
without suppressing the other reply.

On a synthetic red frame on 22 December 2026, Qwen answered `red` in
390 ms and Luna answered `Red.` in 3,801 ms. Qwen stored object `camera`
and Luna stored `background`. Both recorded color `red` and independently
recalled it via the same Memoria lookup in under one millisecond. This
single case verifies the live wiring and illustrates that identical color
answers can still yield different stored classifications.

Run `go test -race ./cmd/nectere-live` for the independent-history and
concurrent-input regression test. Set `NECTERE_LUNA_LIVE=1` to opt in to
the synthetic image comparison with the actual authenticated models.
