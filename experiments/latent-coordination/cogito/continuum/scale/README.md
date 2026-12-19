# A 20.2M spoken-memory parser

See [parallel queries and competing memory paths](parallel/README.md) for the three small Go classifiers, a 24-path search and measurements of 10,000 mixed requests.

The [reconsideration study](reconsider/README.md) compares the 1B BF16 parser with a small Go classifier at 32, 64 and 128 total graph reads.

See [richer speech training and graph search](../lookahead/README.md) for six matched parser runs, replayable speech tests and the limits of learned lookahead.

See the [billion-parameter follow-up](billion/README.md) for matched training repeats, recognition limits and 100-request GPU batches.

[Open the local comparison](http://127.0.0.1:8180/) when the preview is running. Try **A correction**, then say “My keys are in the blue bag, no actually in the green bag.” Look at the transcript first. Compare which phrase each model kept as the location. This is a read-only instrument for a single clause. It runs the recognizer once per finished clip, then shows the three proposed operations. The browser sends the recording to loopback. It stops on Finish, after 12 seconds or when the tab is hidden. No audio or test conversation is saved by the app. The separate [voice lab](../lab/) keeps its original parser.

## What changed

The [shared Go network](../../../../../cogitamus/frames) predicts one operation and a role for each word. It learns which words to keep even when it has never seen the name of the object. The original parser uses a smaller trained intent classifier and a hand-written grammar. The recognizer, speech synthesis and graph did not receive new weights. [Fari 4](policy.fari) checks review eligibility. It does not execute any operation.

| Measure | Original | 745,204 | 20,227,604 |
|---|---:|---:|---:|
| Complete clean answers, out of 96 | 40 | 63 | 68 |
| Familiar, out of 40 | 40 | 31 | 33 |
| Paraphrases, out of 32 | 0 | 17 | 21 |
| Corrections, out of 24 | 0 | 15 | 14 |
| Correct clean abstentions, out of 40 | 36 | 16 | 19 |
| All clean cases exact, out of 136 | 76 | 79 | 87 |
| Wrong state changes proposed on 40 clean negatives | 4 | 11 | 10 |
| Of those, eligible for preview | 4 | 5 | 5 |
| Complete answers after Kokoro speech, out of 96 | 21 | 38 | 45 |
| Complete answers after eSpeak NG speech, out of 96 | 1 | 4 | 5 |
| Warm Go clean text p50 / p95, ms | 0.015 / 0.022 | 0.890 / 1.693 | 23.209 / 37.778 |

The larger network gained 13 clean cases over 745K and lost five. It gained 12 Kokoro cases and lost one. It also missed one more clean correction. A useful next test is to keep the small model on straightforward cases and measure a selective second pass on fresh utterances. The striking weakness is committing too early. Even an operation above 0.8 confidence can attach an incorrect object or overlook negation. An independent abstention and correction test should precede any memory writes.

The 136 independently authored English probes include 96 with known operations and 40 negatives. The clean and synthesized panels reuse the same labels. A correct answer requires the whole operation and all four literal slots. Pattern overlap is possible even after removing exact training matches. These comparisons come from one training seed, with different learning rates and no human speech.

| Offline Zipformer replay | eSpeak NG | Kokoro |
|---|---:|---:|
| Word edits / reference words | 640 / 978 | 113 / 978 |
| Word error rate | 65.44% | 11.55% |
| Exact transcripts / 136 | 3 | 72 |
| Synthetic audio, seconds | 260.122 | 330.115 |
| Whole-clip transcription p50 / p95, ms | 93 / 142 | 101 / 173 |

Both voice and pace changed. These timings exclude startup and synthesis and do not measure end-to-end reply latency. Review the [protocol](PROTOCOL.md), [results](results.json), [clean panel](heldout.jsonl), [Kokoro transcripts](kokoro.jsonl) and [eSpeak transcripts](asr.jsonl).

## Run on the training machine

From this directory with the local checkpoints present, run the following commands. The preview needs the same local voice installation as the [voice lab](../lab/README.md). Set `VOICE_PYTHON` to its interpreter.

```sh
go run . -task verify
go run . -task predict -model large "my keys are in the blue bag no actually in the green bag"
go run . -task serve -port 8180
```

Use `go run . -task score` to write a fresh `checkpoints/replay.json` and per-case predictions. It checks CPU parity against 16 GPU probes from the training batch for each model and verifies panel alignment. Timings vary. The registered `results.json` is never overwritten by replay. To generate new waveforms, use `go run ./revoice -synth kokoro -out fresh.jsonl` or `-synth espeak` with a different filename. This also requires ffmpeg and the corresponding synth. Use `go run . -task score fresh.jsonl` to compare a fresh transcription pass against clean text.

## Reproduce training

Run `go run . -task prepare -dir fresh` from this directory. It builds the vocabulary and binary stream from seed 8342. The original run excluded 969 generated rows matching normalized test inputs. The 131,072 retained training draws can contain repeats. Only `train.py`, `train.gz` and `data.json` are needed on the GPU. Run `python train.py` in a directory with these three files using PyTorch 2.8.0 with CUDA 12.8 and NumPy. Both networks train from scratch on the same shuffled rows and masks. The GPU adapter uses BF16 autocast and exports float32 weights. The A100 took 26.53 s for 745K and 26.18 s for 20.2M. This excludes provisioning, transfer and export. GPU runtimes on this small workload cannot predict larger runs.

Copy both `.bin`, `.json` and `.parity.json` model files back next to `fresh/vocab.json` and `fresh/data.json`. Run `go run . -dir fresh -task verify` then `go run . -dir fresh -task score`. GPU retraining is not guaranteed bit-identical. The original weights live locally in the ignored `checkpoints` directory. A clean checkout needs new weights or a copy of that directory. Go tests and evidence checks do not require CUDA, speech assets or checkpoints.
