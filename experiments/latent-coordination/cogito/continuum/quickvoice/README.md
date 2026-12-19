# Fast local speech

Use `quickvoice.Speak(ctx, text, mind)` to synthesize one short English reply for `atlas`, `lumen` or `nova`. A successful result is a complete mono PCM16 WAV. The package never plays sound. It accepts at most 300 Unicode characters, filters speech command delimiters, serializes synthesis and limits each request to five seconds including queueing. Call `Close()` at shutdown.

For 24 kHz replies set `VOICE_PYTHON` to the absolute path to the project's speech environment. The speech process uses the existing [eSpeak NG adapter](../../live/speech.py) in synchronous memory-only mode. Importing the adapter requires a local source checkout, a binary built without `-trimpath` and the speech dependencies. Call `Warm(ctx)` at startup to give cold initialization its own 45-second deadline. Normal calls retain the five-second cap. It uses distinct formant voices. Lower synthesis latency comes with a more robotic sound than the ordinary neural voices.

On macOS, the fallback uses `/usr/bin/say` with Daniel, Samantha and Karen. It receives text over stdin, writes a WAV inside a per-request private temporary directory and returns 22.05 kHz audio. The directory is removed on return. Sandboxed programs can receive empty audio from the system voices. The wrapper rejects empty and silent results.

## Replay

Run in this directory with the local environment configured.

```sh
go test -count=1 .
QUICKVOICE_INTEGRATION=1 go test -count=1 -v -run '^TestSynthesis$' .
```

A local test generated nine warm WAV files in memory using three short phrases and three eSpeak voices. Median time from Go call to complete WAV was 1.58 ms, range 1.31–2.48 ms. The first call took 504 ms. These measurements exclude recognition, memory operations, browser transport, audio scheduling and device playback. Timing is logged, with correctness checks on format and distinct voice outputs. No test asserts a machine-independent latency threshold.

During a separate high-load run (one-minute load average 27.47), the same nine warm calls had a 3.18 ms median and a 90.81 ms maximum. The cold call took 2.13 s. The macOS system fallback exceeded the five-second deadline in two runs under load. The individual system command produced valid files when allowed more time. These are observations on one machine.
