# Offline English voice

Go owns input limits, timeouts and the child process. A single local Python worker calls the existing Speech implementation with fixed Zipformer and Kokoro ONNX files. Atlas uses am_michael, Lumen uses af_heart and Nova uses af_nova. Each turn gets a fresh recognizer stream. The voices receive no conversation history. The adapter has no recording, playback, downloader or network service.

- Set `VOICE_PYTHON` to a Python executable with the packages in Cogitamus `lab/talk/requirements.txt` installed. The default is `python3`.
- Set `COGITAMUS` to the checkout root if it is outside the usual sibling directory or the Go binary was built with `-trimpath`. The worker uses its `lab/talk/speech.py` and verifies the six cached assets with `assets.prepare(download=False)`. In a source checkout without that sibling the adapter can use [the earlier in-tree implementation](../../talk/speech.py), which only verifies file presence.
- Set `COGITAMUS_VOICE_DIR` to the directory of already prepared model files if outside `~/.cache/cogitamus/voice-v1`. The worker never installs packages or downloads models.

Start once and call Close on shutdown. Each turn takes up to 60 seconds of mono 16 kHz little-endian PCM16 or 1,024 characters of reply text. Speech output is mono 24 kHz PCM16 WAV. Silence returns empty text. A 45-second wall deadline includes queueing, model loading and processing. A stalled worker is killed and reaped, and the next call can start a fresh one.

## Live transcripts

The lab uses `NewStreaming()` to skip rendering three startup voice samples. This keeps recognition independent of the first generated clip. `New()` retains eager voice warmup for the personal preview.

Call `Feed(id, pcm, false)` once per new block of 20 ms frames (640 bytes each, up to one second per block). It reuses [the local streaming recognizer](../../live/speech.py). For a trimmed binary, set `COGITO_LIVE_SPEECH` to the path of that source file. The transducer sees each sample exactly once. The returned text replaces the previous hypothesis. It may change inside a word. The voice gate latches after five active frames in a ten-frame window. QuietMS measures the trailing inactive frames in the input.

Use a fresh ID for each turn. Send `Feed(id, nil, true)` to flush the recognizer before making any durable change. On cancellation or error, call `Discard(id)`. Each engine can interleave eight turns and reclaims inactive slots on later feeds after 90 seconds. Calls to a single engine are serialized, including synthesis.

## Verification

Run `go test -race .` in this directory. For an actual model replay with local `ffmpeg` to resample the clips, run `VOICE_INTEGRATION=1 go test -race -count=1 -v .`.

The human clips are the [two recorded digits](../../human/README.md) in the existing study. The keys, people and room examples use synthesized speech. One synthetic speaker produced the spelling “Maia” for “Maya”. Both spellings are accepted in the acoustic test. The adapter preserves the transcript, so the user can correct a name before relying on it. These clips do not measure room acoustics, spontaneous dialogue or open-vocabulary accuracy.

In one [live replay](stream_test.go) Nova's 2,416 ms synthetic sentence was fed in 100 ms blocks interleaved with an independent silence stream. The provisional text reached “my keys are in the green ba” after 2,300 ms of audio, then “my keys are in the green bag” after 2,700 ms including trailing silence. An empty final call kept the last transcript. This illustrates why counting provisional prefixes as correct final answers overstates accuracy. The replay feeds blocks as quickly as possible, so audio offsets exclude capture, browser latency and response generation.
