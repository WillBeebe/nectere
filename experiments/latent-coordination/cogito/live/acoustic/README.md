# Dialogue acts from streaming audio

This is an isolated diagnostic alongside the ASR pipeline. A waveform enters and seven probabilities leave. Six represent greeting, thanks, goodbye, location question, location statement and correction. The seventh means other. There is no transcript, language model, graph lookup, action or response synthesis inside this classifier.

## Result

**The listener was fast enough to update throughout a conversation. Its early predictions were unreliable.** On four held-out synthetic voices, forced six-way classification got 44/48 familiar utterances and 87/144 unseen utterances right. At the calibration threshold of 0.76, the model answered 63 of 144 unseen known-act clips. It got 50 right, 13 wrong and abstained on the remaining 81. It also assigned an act to 12 of 72 unrelated utterances.

| Acquired time | Correct if forced, of 144 | Correct with threshold, of 144 | Known clips answered | Unrelated clips accepted, of 72 |
|---|---:|---:|---:|---:|
| 200 ms | 48 | 40 | 107 | 50 |
| 400 ms | 50 | 41 | 83 | 35 |
| 600 ms | 70 | 44 | 59 | 17 |
| 800 ms | 82 | 43 | 50 | 15 |
| 1,000 ms | 90 | 51 | 59 | 11 |
| 1,200 ms | 90 | 57 | 69 | 9 |
| Complete clip | 87 | 50 | 63 | 12 |

[All measurements](results.json) include confusion matrices and counts per voice. Correction achieved 21/24 correct with the threshold, but seven unrelated requests also triggered that act. Just 1/24 unseen greetings cleared the threshold correctly. A silent clip was rejected, and one of 32 synthetic noise clips was accepted. This pilot supports using tentative predictions only for work that can be discarded. It does not justify changing memory or interrupting a speaker. A fair comparison with ASR plus a language model would require the same clipped inputs, speakers, abstention costs and timing boundaries. That comparison remains open.

On an Apple M4, each of 2,339 incremental updates on a systematic subsample of 31 test clips took **93.67 µs median, 103.08 µs p95**. The maximum probability difference from parallel causal evaluation was below 0.000001 with no changes in the winning class. Median test clip duration was 1.50 seconds. The cost per frame is separate from the time required to hear a useful cue. Fitting once on two CPU threads took 8.84 seconds after rendering and feature extraction. Four local regression tests passed.

## Method

The [causal model](acoustic.py) has 121,711 learned parameters. Each update takes exactly 320 mono samples of 16 kHz audio (20 ms), with values scaled to [-1, 1]. It forms a 25 ms Hann window ending at the new packet and computes 40 log-mel bands. The first window starts with 5 ms of zeros. Five residual layers tap the current frame and two earlier frames with dilations 1, 2, 4, 8 and 16. Each output averages all logits seen so far. The acoustic receptive field before that running average spans 63 frames. Each utterance gets fresh state.

The [scripted corpus](corpus.py) uses macOS `say -o` with rates chosen from 155, 175 and 195 words per minute. Eight synthetic speakers supply 736 training clips, two others supply 60 calibration clips, and four unseen voices supply 216 test clips. Test includes six unseen phrasings per known act per voice and 18 unrelated or confusable utterances per voice. A separate comparison uses 56 clips with those four test voices and two familiar phrases per class. The renderer checks for duplicate PCM. Voice names may share a speech engine. The recordings are clean, start at a known utterance boundary and include synthesizer pauses. Their lengths may be informative.

[Training](fit.py) uses noisy spectra, gain changes, spectral tilt and band masking. Each of 23 epochs trains on every example. The loss supervises the final 45% of each training sequence. That uses utterance length for training only. Runtime has no access to future frames. The final weights are saved and reloaded before testing. Only the calibration voices choose a confidence threshold, maximizing known accuracy minus unrelated speech acceptance in 0.01 steps. A low-confidence output or a winning seventh class abstains. No endpoint detector or voice activity detector is included.

## Reading the measurements

Known accuracy includes abstentions as errors. Forced hits show the accuracy if a caller always took the largest of the six act scores and disabled abstention. Unknown acceptance measures how often unrelated speech triggers one of the six acts. In the confusion matrix, rows are true classes, columns are predictions, and the last column includes abstentions. The 36 test phrases are repeated across four voices. Treat these as 36 correlated phrase families. The first four test phrases per act reuse familiar phrasing more closely. The final two are a deliberately harder descriptive slice. Both are unseen during training.

Prefix scores use the exact acquired frame count. Finished clips retain their final prediction. The separate still-open slices exclude them. All clips discard the last incomplete packet. Timing covers the frame update, including log-mel extraction and network state, on float32 audio already in memory. It excludes recording, endpointing, transport, response generation and playback. A fast update alone says nothing about whether sufficient evidence has arrived.

## Reproduce

Run `./run.sh` from this directory on a Mac with the listed local voices and cached Python dependencies. It uses two parallel file renderers, two PyTorch compute threads and no network or live audio devices. It removes the temporary WAV directory on exit. The locally cached environment contains PyTorch 2.8.0, NumPy 2.3.5 and Core ML Tools 9.0. This experiment uses PyTorch directly. Run `./run.sh check` to check causal parity, speaker and wording splits, the checkpoint digest and confusion counts without rendering.

The [checkpoint](listener.pt) stores weights, threshold and class names. Load with `torch.load(path, map_location="cpu", weights_only=True)`, load the state into a new `Listener`, call `eval()`, then create a fresh `Stream(net)` for each utterance. `advance(samples)` returns seven probabilities. No waveform or speaker state is stored in the checkpoint.
