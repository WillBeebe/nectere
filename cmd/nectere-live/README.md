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
