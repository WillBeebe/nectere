# When does a microphone turn end?

A short pause inside a sentence can be enough to lose the second half. This replay sends audio to a running voice lab using the microphone protocol. It scores only the final response. It never opens a microphone or requests external transcription.

## What changed

The old default ended a turn after 160 ms of quiet. We tested a longer wait and a second system using bounded gain, Silero speech detection, and a full-turn English decode with Parakeet. Zipformer still supplies tentative words while people speak.

On the first reading from 40 speakers, the old system improved from **45.17%** to **6.57%** word error just by waiting 800 ms. At that pause, the new system scored 8.80%. The 1,600 ms setting reduced both to roughly 2.5% with gain enabled. We selected it before comparing the second set.

### Second readings

Each reader supplied a different recording from the same chapter. There were 946 reference words. Each trial used one fresh room per speaker.

| Pipeline | Pause | Edits | Word error | Exact utterances | Empty | Median finish | p95 finish |
|---|---:|---:|---:|---:|---:|---:|---:|
| Previous build | 160 ms | 485 | 51.27% | 14/40 | 2 | 21 ms | 24 ms |
| Previous build | 1,600 ms | 29 | 3.07% | 26/40 | 0 | 21 ms | 22 ms |
| Gain, Silero and Parakeet | 1,600 ms | 23 | 2.43% | 27/40 | 0 | 394 ms | 735 ms |

The pause explains most of the improvement. The difference between the last two rows is six edits on one sample. **Finish** measures the loopback HTTP finalization request. It excludes the pause itself, capture, external network latency and playback. Audio packets were sent without wall-clock pacing. Press **Finish turn** to skip the remaining pause.

### First readings

| Pipeline | Pause | Edits out of 943 words | Word error | Exact utterances | Empty |
|---|---:|---:|---:|---:|---:|
| Previous build | 160 ms | 426 | 45.17% | 14/40 | 2 |
| Previous build | 800 ms | 62 | 6.57% | 26/40 | 0 |
| Previous recognizer with gain | 800 ms | 64 | 6.79% | 25/40 | 0 |
| Gain, Silero and Parakeet | 800 ms | 83 | 8.80% | 23/40 | 0 |
| Previous recognizer with gain | 1,600 ms | 24 | 2.55% | 25/40 | 0 |
| Gain, Silero and Parakeet | 1,600 ms | 24 | 2.55% | 26/40 | 0 |

### Quiet speech, pauses and noise

Four synthetic clips were replayed at their original level and attenuated by 30 and 36 dB. We also added a 400 ms pause after the first word of the correction. The previous service matched 4 of 13 transcripts and one of three memory chains. The new service matched 13 of 13 and all three chains. Both rejected the silence and deterministic noise controls. Gain with the old detector accepted one negative control, so gain alone was insufficient.

### Reproduce

From the lab directory, start a fresh local service and run the commands below. For the historical comparison use the server from commit `f2a2affc` without enhanced speech models and this checker with `-pause 160`. For the current setting use the [model setup](../../README.md#complete-english-turns) and `-pause 1600`.

```sh
go run ./replay/checkmic -origin http://127.0.0.1:8179 -pause 1600
go run ./replay/checkmic -test-clean "$LIBRISPEECH/test-clean" -utterance 1
go run ./replay/checkmic -test-clean "$LIBRISPEECH/test-clean" -utterance 2
```

The optional reading test needs ffmpeg and the extracted [LibriSpeech test-clean set](https://www.openslr.org/12) from V. Panayotov, G. Chen, D. Povey and S. Khudanpur, licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). It accepts numeric loopback origins only. It chooses the first chapter and the indicated recording by lexical ID for each speaker, decodes FLAC to mono 16 kHz PCM16, and reports aggregate Levenshtein distance after case, punctuation and apostrophe normalization. Audio and reference text stay out of this repository and training. The same 40 people appear in both sets. Their clean read speech does not measure spontaneous dialogue, real microphone capture, noisy rooms or physical speaker delay. All cognitive responses in the synthetic test pass through the real selected minds and their temporary memory.
