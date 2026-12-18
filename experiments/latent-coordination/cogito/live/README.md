# Talk to Cogito

[Open the private preview on this Mac](http://127.0.0.1:8177/) · [Hear 20 seconds of synthetic conversation](demo.wav) · [See the training run](gpu-run.json) · [Explore the longer Fari paths](../generics/scale/README.md)

Select **Play example** to hear three turns without a microphone. Try “Actually, the bag is in the office,” then “Where are my keys?” and “How do you know?” For open chat, try “Name a planet with rings” followed by “Can you spell its name?” The label above each response shows who answered.

**Start talking** captures one turn. Pause or press **Finish**. **Hands-free** listens again after the answer plays. **Interrupt** or Escape stops playback and automatic listening. **Fast voice** trades naturalness for a shorter wait. The microphone closes during replies. This is turn-taking, with streaming in and out. For microphone permissions, use a browser on the host Mac. New chat or disconnect drops the session. The service does not log conversations or save microphone input.

[Timing experiments and memory over distance](when/README.md) compare a small controller with two RunPod models and measure the effect of cached conversation history.

## What worked

A four-billion-parameter language model kept a natural follow-up in context. The signed memory peer tracked a container when it moved and could explain its answer. The most revealing failure was at the boundary. All five variants missed the location of “the apples” after hearing “there are three apples on the table.” The dialogue model could answer a question about the count, but the memory peer never received a location write.

After scoring, [the live English parser](bridge.py) gained rules to preserve counted objects, comparative preferences, and corrections to the immediately preceding weekday. The new rules map into existing signed operations. We checked the apple case in the browser and a four-notebook case in [regression tests](test_bridge.py). The scores below remain the original results. New phrasings, contradictory statements and ambiguous corrections still need testing.

### Dialogue quality

Nectere workers prepared [the rubric](evaluation/turns.json) and [timing protocol](evaluation/timing.md) separately. One training prompt matched a test utterance after normalization. We removed that entire three-turn story before the five-way comparison. Each run restarted memory for each of seven remaining stories. Two AI reviewers graded the [replies](comparison.json) with model names and timings hidden, grouping identical answers per turn. They saw the user turns and criteria, without prior model-specific replies. These are small development checks on text. They are neither human ratings nor full speech tests.

| Same Fari memory system in each row | Reviewer A | Reviewer B | Median first model phrase, ms |
|---|---:|---:|---:|
| Rules alone | 4/21 | 4/21 | — |
| Qwen3 0.6B | 14/21 | 14/21 | 82 |
| 0.6B with Mac adapter | 13/21 | 13/21 | 93 |
| Qwen3 4B Instruct 2507, preview default | 20/21 | 20/21 | 517 |
| 4B with RunPod adapter | 19/21 | 18/21 | 498 |

The 16 model-routed turns supply each phrase median. The first five-way run shared this Mac with other work. Phrase timing includes the peer request, excludes input speech and synthesis, and is noisy. The lexical checks in the raw JSON are diagnostics. Reviewers disagreed about whether suggesting a sunrise visit acknowledged a positive reaction. The 4B adapter shortened mean model replies from 8.94 to 6.19 words. Neither adapter improved this panel.

### What changed on the GPU

We rented one secure RunPod A100 SXM4 80 GB at $2.19/hour. The prepaid balance fell by about $0.11. The pod was terminated after download and checksum verification. No other pods remained. The two uploaded source files were [the synthetic examples](corpus.py) and [the CUDA trainer](train_gpu.py). No live audio or conversation history left the Mac.

The trainer froze [Qwen3 4B Instruct 2507](https://huggingface.co/Qwen/Qwen3-4B-Instruct-2507) and changed 983,040 low-rank parameters in attention queries and values across the final 12 layers. It used BF16, rank 8, alpha 16, AdamW, batch 4, and 50 updates on 200 generated dialogues. The final assistant turn was the target. Template validation loss on 40 examples fell from 4.77 to 0.82. Those samples reuse patterns, so this measures adaptation to the format. One epoch including validation took roughly 11 seconds after download and imports. The [MLX export](adapter-4b/adapter_config.json) transposes each matrix for right multiplication and casts to float16. The small Mac run used 1.44 million trainable parameters, 100 MLX steps and the same generated dataset. Differences in base weights, optimization, quantization and adapter layout prevent a pure scale comparison.

## Hearing and answering

The [speech adapters](speech.md) use Sherpa-ONNX on live 16 kHz packets. The detector waits for 550 ms of quiet, then the recognizer flushes. A local Go process exchanges signed numeric Fari frames for each turn. The [peer](../talk/README.md) holds up to 64 location edges and 64 attributes. The language model sees the last four exchanges and handles open chat. Its free-form text is separate from the signed answer and cannot directly write peer state. Kokoro or eSpeak renders one short phrase at a time and streams 24 kHz PCM back over the same socket. The model does not hear raw speech directly. The [separate small acoustic classifier](acoustic/README.md) got 87/144 forced dialogue acts right on new wording and new synthetic voices. Its early predictions remain outside the live decision path.

Two passes through 11 synthetic utterances per configuration used 40 ms real-time input chunks on an Apple M4. Each run had a warm-up and an interrupted utterance. We measured time from the last voiced input window through the arrival of two consecutive 20 ms reply windows above −40 dBFS. These are loopback receipts. Physical audio devices, the browser's playback buffer, actual humans and the time to a meaningful word remain unmeasured.

| Model and output | Fari median | Open chat median | Pooled median | Pooled p90 |
|---|---:|---:|---:|---:|
| [4B + neural voice](bench-results.json) | 1,287 ms | 1,982 ms | 1,519 ms | 2,393 ms |
| [4B + fast voice](bench-quick.json) | 647 ms | 1,244 ms | 697 ms | 1,283 ms |
| [4B adapter + fast voice](bench-tuned-quick.json) | 649 ms | 1,280 ms | 689 ms | 1,502 ms |

All 22 turns in each configuration returned nonquiet audio within the test limits. The pooled number includes 12 fast memory turns and ten open-chat turns. Memory answers bypass language generation. The runs were sequential under varying load, with a model comparison overlapping part of the neural-voice run. Do not interpret exact differences as an isolated effect of synthesis.

All three runs transcribed 20/22 utterances exactly after case and punctuation normalization. “What about at sunset?” became “went about at sunset” twice. The base model asked if the user saw the sky turn colors. The tuned model asked if they meant sunset and described the colors. This is one repeated example, worth testing on fresh recognition errors. The WAV reconstructs the first chat turns with the received audio and measured gaps. A separate browser check exercised Play example, both voice settings, model follow-up, counted-object recall and reset.

## Reproduce on the development Mac

Run from this directory. Requires Go and cached dependencies, the sibling Fari wire checkout, and the local Mothers voice environment with its [speech assets](speech.md). Override paths with `VOICE_PYTHON`, `FARI_WIRE` and `COGITO_CACHE`. The preview binds only to 127.0.0.1. A server process shares one language decoder, serializing generations. Each socket has a separate peer and history. There is a 20-second input limit per turn and a 195-turn session limit.

```sh
./run.sh                        # use the best cached model and open port 8177
./run.sh check                  # 18 local checks
./setup.sh --preview            # fetch the pinned 4B MLX weights, ~2.3 GB
./run.sh bench                  # 4B with Kokoro, replaces the results and demo WAV
./run.sh bench --quick          # same prompts with eSpeak
./run.sh bench --quick --tuned  # eSpeak and the saved GPU adapter
COGITO_ENGINE=large-tuned ./run.sh --port 8178
```

The active preview uses the resident 4B base model. The cached 4B weights were restored and checksum-verified after the Mac cache cleanup. On restart the server chooses a cached 4B model first, then 0.6B, then rules. Use `./setup.sh --preview` if a future cleanup evicts the 4B weights. The small [trained adapter](adapter-4b/adapters.safetensors) is preserved independently. There are no automatic downloads on startup.

To reproduce the full comparison, run `./setup.sh --large` for both models, then `./train.sh` and `./run.sh compare`. Re-running the latter replaces comparison.json. The comparison and benchmarks use the original Brain router. The live preview adds the spoken forms described above. Use `python3 evaluation/blind.py` for anonymized options. For the original replies, append `evaluation/review-a.json` or `evaluation/review-b.json` to recompute scores. Regrade if the answers change.

To repeat the cloud training on a CUDA host, use the PyTorch 2.6.0 CUDA 12.4 runtime, install transformers 4.56.2 and peft 0.17.1, and run `python train_gpu.py` alongside corpus.py. The model revision is pinned. Download gpu-run.json and out/50 before releasing the host. Compare the checkpoint SHA-256 with the run log. Point `COGITO_ADAPTER` at that directory for an alternate adapter. The scripts neither allocate a GPU nor modify billing.
