# Can a small model hear one through seven?

**78 of 84 isolated synthetic digit clips classified correctly (92.9%).** Uniform guessing would average 12 of 84 (14.3%). The two errors repeated at every tested speed. Rishi's “two” became “four” and Sandy's “six” became “three.” These are **four test voices** with correlated examples. The result does not estimate real-speaker accuracy.

| Warm M4 CPU operation | Median | p95 |
|---|---:|---:|
| Classifier on prepared features | 6.04 µs | 6.38 µs |
| Features and classifier from a complete in-memory PCM clip | 114.8 µs | 140.1 µs |
| Duration of the digit clip | 731 ms | 1,097 ms |

The [model](digits.npz) has 7,879 parameters and occupies 31,516 bytes in float32 weights and biases. The NumPy archive including the rejection threshold is 32,732 bytes. The [timings](results.json) cover 2,000 serial calls per path after 100 warmups, with one CPU thread requested. Speech collection, end-of-speech detection, resampling, browser runtime and microphone latency are excluded.

## What happens outside the vocabulary?

A separate threshold of 0.998 maximized the average of correct digit acceptance and unfamiliar-word rejection on two calibration voices. The threshold is a softmax score, not an estimated probability of a correct answer.

| Input on held-out voices | Outcome with threshold |
|---|---|
| 84 valid digits | 43 correct accepts, 41 rejects, zero wrong accepts |
| 84 other words including “zero”, “eight”, “nine” | 7 false accepts |
| 36 common sound-alikes, “won”, “to”, “for” | 17 false accepts |
| Four generated all-zero arrays | Four rejected by the level check |

The ungated classifier assumes a valid digit is present. The gated model rejects nearly half the actual digits. Neither is ready to initiate a consequential action. A future browser test should collect independent consenting speakers, devices and room conditions with distractors and continuous silence. Use a constrained input window and a confirmation step for ambiguous words.

## Reproduction

Run `./run.sh` on macOS with the listed system voices and cached uv dependencies. It writes a new archive and results. The script renders 450 isolated clips to temporary files with `say -o`, without microphone capture, audible playback or external requests. The renderer checks for identical PCM across different voice names. Multiple voices may still share a synthesis engine. OS voice revisions can change results.

[Training](pilot.py) uses 168 clips from eight voices. Calibration uses 78 clips from two additional voices, including six distinct negative words. Testing uses 204 clips from four unseen voices. Each word has three speed settings. All inputs are 16 kHz mono PCM. A 25 ms Hann window and 10 ms hop yield 20 log-mel bands. After trimming low-energy margins, the model interpolates the whole word to 16 time steps. A 320 → 24 → 7 network uses ReLU, training-only dropout and spectral augmentation. The model weights and threshold are fixed before test scoring. The model requires a complete word. The browser-compatible function below takes a finished clip.


## JavaScript inference

Place [ear.mjs](ear.mjs) and [digits.mjs](digits.mjs) together. The ES modules have no dependency or network calls. The caller supplies normalized mono Float32Array samples at 16 kHz and handles capture, resampling, segmentation and consent.

```js
import {recognize} from "./ear.mjs";
const prediction = recognize(pcm16k);
if (prediction?.accepted) console.log(prediction.digit);
```

Short or silent input returns null. Otherwise the function returns a digit from 1 to 7, a softmax confidence and an accepted flag. A low-confidence guess is still present. Only the flag indicates that the score cleared the validation gate.

[Node parity](js-parity.json) compared the exported model to Python on 204 re-rendered held-out WAVs. All 204 digits and acceptance decisions agreed. Four short or silent buffers gave null. The maximum absolute score difference was below 0.000001. This checks the code paths against each other, without testing a browser's audio input.

Run from this directory to regenerate the JavaScript checkpoint and compare it to the Python model. The checks render only temporary files using the test voices. Neither command changes the fitted model. If you intentionally retrain, rerun the export before using the new weights.

```sh
uv run --offline --python 3.12 --with numpy==2.3.5 python -B export_js.py
uv run --offline --python 3.12 --with torch==2.8.0 --with numpy==2.3.5 python -B check_js.py
```
