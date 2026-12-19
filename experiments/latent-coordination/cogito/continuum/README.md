# Cogitamus voice preview

[Open on the host Mac](http://127.0.0.1:8178/) or [listen to a synthetic exchange](web/passport.mp3). The **Example** button plays the same recording. The page opens with two local minds, Atlas and Lumen. Each has its own conversation, signing identity and durable graph. Both use the same frozen models.

For live transcripts, multiple listeners and measured response times, open the [voice lab](http://127.0.0.1:8179/) on this Mac. The [lab guide](lab/README.md) explains its temporary test graphs and generated audio.

## Try a handoff

1. Tell Atlas “My passport is in the green backpack.”
2. Switch to Lumen. Say “Sam has the green backpack.” Then say “Sam is at the station.” Ask “Where is my passport?” Lumen should have no answer.
3. Open **Memory** in Atlas. On the passport fact choose **Teach Lumen** and review the fact. This copies only that fact. Edits and deletions stay local. To update a shared fact, teach the corrected version. The sender cannot replace a fact the recipient recorded locally.
4. Reload the page, choose Lumen and repeat the question. Ask “How do you know?” It can now trace the item through its container, holder and place, identifying the source of each link.
5. Ask “If Sam was at the office, where would my passport be?” Then ask “Where is my passport now?” The simulation uses a separate graph snapshot. The real answer should still end at the station.
6. Try “Actually, Sam is at the gallery” and ask again. To check history, ask “Where was Sam before?”

**Talk** records one turn, up to 60 seconds. Pause for about a second or press **Finish**. **Review speech** lets you edit the recognized transcript before sending. **Hands-free** starts the next turn after playback. These switches are mutually exclusive. Escape stops the microphone or playback. **+** clears the current conversation and keeps saved memories. Removing an entry in **Memory** removes its prior versions here and clears the active chat. A copy already taught to the other mind remains there.

## What learned

The [8,064-parameter model](../../../../cogitamus/meaning/README.md) was fitted in Go on synthetic sentences. It selects a candidate operation. A grammar extracts its arguments. [Fari 4](../../../../cogitamus/meaning/policy.fari) sets intent thresholds. [Recall](../../../../cogitamus/recall/dialogue.go) binds references, checks for ambiguity, and queries or revises a [graph snapshot](../../../../cogitamus/graph/index.go). The [write policy](../../../../cogitamus/recall/policy.fari) distinguishes local assertions, uncertain proposals, verified lessons and conflicts. A short sequence of up to four fully recognized assertions can be applied and undone together.

The [peer adapter](wire/wire.go) signs and verifies an explicit lesson with two local Nexum identities and a Fari v1 frame. The payload is a single JSON edge. Verification happens in process at transfer time. A saved receipt identifies the exchange. The file store relies on local filesystem protection. This is a single-user preview with two viewpoints. Anyone with access to the page on this computer can choose either mind. “You” refers to the shared graph owner. It does not identify speakers or authenticate a second person.

The [speech adapter](voice/README.md) uses local Zipformer and Kokoro models. Open conversation uses the existing [MLX decoder](../live/decoder.py) with frozen 4-bit Qwen3 4B Instruct 2507. Its input includes up to eight recent exchanges and six matching current facts from the selected mind. For some unsupported personal statements it can propose a short attribute for confirmation. Its free-form replies can be wrong. It cannot publish lessons or directly mutate a bank. This larger model generates text autoregressively. Graph answers use the smaller intent model and Go operations.

Use one fact per utterance for best results. A single long nested place phrase can remain one literal. Times such as “tomorrow” remain quoted labels. A planned transfer never changes current possession automatically. Pronouns, names, abstract subjects and corrections are fallible. The two minds have no background synchronization.

## Privacy and lifecycle

The server binds only to 127.0.0.1. It checks the host, request origin and a custom header on API writes. No raw audio or complete conversation log is written by the application. Active sessions live in memory and idle sessions are discarded on a later request after an hour. Each mind's structured facts, source references and correction history are written to a local JSON file with mode 0600 in `$HOME/Library/Application Support/Cogitamus/Continuum`. The private `peers` directory holds the signing identities. These are local files without application-level encryption. Use synthetic names or ordinary examples on a shared computer. No cloud inference or payment is required for this preview.

This Mac's running preview was launched for the current login session. To stop that instance, use `launchctl remove local.cogitamus.continuum`. After logout or a restart, run `./run.sh` here to reopen the same banks. To use a separate empty bank and port, run `./run.sh -data "$(mktemp -d)" -port 18178`. Do not run two writers against one directory. The process locks that directory.

The launch script uses the project Go module cache and the local Mothers speech environment. See [voice prerequisites](voice/README.md). On a fresh Apple Silicon machine, `bash ../live/setup.sh --preview` installs the MLX environment, downloads pinned weights and verifies the model checksum. Conversation and speech adapters run locally. The default memory operations and tests can run without MLX, speech assets or Python.

## Evidence and limits

- [100 text stories](stories.json) followed the [registered check](PROTOCOL.md). Lumen abstained in all 100 before receiving the missing fact. All 100 passed the three-link lookup after reopening the banks, the privacy check, simulation and correction. They reuse sentence shapes and vary literal names. No language decoder or audio was used in that panel.
- [Separate parser evaluation](../../../../cogitamus/meaning/README.md) measured 27/36 exact frames before a span fix and 28/36 on replay. Eight probes still abstained.
- [Spoken story](voice_story_test.go) uses synthetic speech as the sole input to recognition. The recording concatenates actual input and answer clips with short fixed pauses. The selected transfer and bank reload occur between the two identical passport questions. On this run, recognition split “backpack” into “back pack.” A small list of split compounds now normalizes that spelling. It later heard “green back back” and the simulation abstained. A shorter reference also failed in development. The recorded follow-up changed the premise to moving Sam, which succeeded. The final location remained the station. Playback timing is edited and cannot measure response latency.
- A Chrome check used a synthetic microphone, transcript review, voice output, two selected lessons, source queries and reload. Restarting the process restored different corrected answers from the two banks. A real unscripted half-hour conversation and a next-day visit by a person remain untested. The preview has no measured advantage over an unconstrained language model on those tasks.

## Reproduce

```sh
go test -race -count=1 -mod=readonly ./... ../../../../cogitamus/meaning ../../../../cogitamus/recall
go vet -mod=readonly ./... ../../../../cogitamus/meaning ../../../../cogitamus/recall
export VOICE_PYTHON="$HOME/repos/mothers/bin/voice-env/bin/python"
VOICE_INTEGRATION=1 CONTINUUM_WAV="$TMPDIR/continuum-example.wav" go test -count=1 -v -timeout=3m . -run '^TestVoiceStory$'
```

The audio check requires ffmpeg and a new output path. To capture a separate text report use `CONTINUUM_REPORT="$TMPDIR/continuum-stories.json" go test -count=1 . -run '^TestIndependentStories$'`. A standard test compares the rerun with the original report. Keep the original evidence pinned.
