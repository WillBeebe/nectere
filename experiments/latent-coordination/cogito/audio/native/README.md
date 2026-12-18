# Native Fari payload timing

The actual [Fari token codec](https://github.com/WillBeebe/fari/blob/41a3b86ffdc6c23629a3e46f82b2dd47eb3fe3a1/wire/score/tokens.go) spells each 16-bit token as two 4 ms stereo cells. A lesson followed by one answer therefore occupies **32 ms of audio** before transport framing, gaps, buffering or computation.

| Clean payload | Duration | Stereo frames | Encode + decode p50 | p95 | Mean loop CPU |
|---|---:|---:|---:|---:|---:|
| [Lesson 3, 7, 2](lesson.wav) | 24 ms | 768 | 2.041 µs | 9.542 µs | 3.171 µs |
| [Answer 2](answer.wav) | 8 ms | 256 | 1.916 µs | 11.333 µs | 3.246 µs |

[Measurements](results.json) use one Go scheduler slot on Apple M4. Each payload ran 256 warmups and 10,000 timed iterations with a reused output buffer. Elapsed percentiles time in-memory `score.WriteTokens` and `score.ReadTokens`. Mean loop CPU divides process user plus system time by iterations and includes timing, verification and Go runtime overhead. Neither includes disk access or neural inference.

Both 32 kHz stereo PCM16 files peaked at −12.1 dBFS and decoded exactly after reopening. Every iteration matched the original tokens. Flipping one bit in the first sample or truncating the last byte caused rejection in both examples. A different valid waveform can represent a different valid token. The recording carries no sender proof, frame type, timing recovery or error correction. These tests establish clean digital payload recovery only. No microphone, speaker, network or streaming path was used.

Run `./run.sh` here to regenerate the two WAVs and timings offline. The script uses a sibling Fari checkout or an absolute `FARI_WIRE` path to its `wire` directory. The exact revision is recorded in the results. No Go module edits are needed.
