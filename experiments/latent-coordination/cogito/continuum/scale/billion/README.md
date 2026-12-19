# A billion parameters for one spoken-memory operation

**The larger parser improved on fresh phrasing in all three training runs. It did not improve the original test or spoken requests on average.** Keep the 20M parser as a comparison model. Neither size should write to a personal memory bank automatically.

[Exact results and timings](results.json) · [Study design](PROTOCOL.md) · [Run or replay](REPLAY.md) · [Original comparison](../README.md)

## What the extra parameters bought

Each cell gives exact answers in seed order 8342, 8343, 8344. A success requires the operation and all four fields to agree with the label. These rows exclude unsupported and incomplete inputs. The means repeat the same prompts across seeds.

| Input | Answerable per run | 20.2M successes | 1B successes | 20.2M mean | 1B mean |
|---|---:|---:|---:|---:|---:|
| Fresh English | 64 | 33, 32, 36 | 36, 39, 39 | 52.6% | **59.4%** |
| Original English | 96 | 68, 66, 67 | 66, 63, 69 | **69.8%** | 68.8% |
| Kokoro speech through Zipformer | 96 | 45, 42, 41 | 41, 39, 42 | **44.4%** | 42.4% |
| eSpeak speech through Zipformer | 96 | 5, 3, 4 | 4, 4, 4 | 4.2% | 4.2% |

On the fresh panel the 1B model gained seven exact paraphrases and seven corrections across the three runs and lost one familiar case. On the original panel it lost seven corrections. The dependence on the examples matters. The fresh set contains only 64 answerable prompts. Repeats test seed sensitivity and cannot establish broad language gains. Rates, grammar, vocabulary and labels are specific to this task.

The first 1B model proposed state changes on 15 of 32 fresh negatives. Six passed the Fari review rule. The same model proposed state changes on 11 of 40 original negatives and six passed. No proposals executed. The preview remains unchanged.

## Where speech fails

The parser can only copy words from the transcript with a few canonical substitutions. An exhaustive word-assignment check showed that even a perfect selector could recover only 59 of the 96 answerable Kokoro requests and 11 of 96 eSpeak requests. All clean targets were reachable. The next test should provide several candidate transcripts and check whether the required names and objects occur in any of them. Compare on new speakers and count incorrect state changes independently.

## Measured compute

The 1,000,379,924-parameter model trained from scratch on an H100 in 102.75, 102.21 and 102.51 seconds. Peak allocated tensor memory was about 18.65 GB. The two matched 20M H100 runs took 26.66 and 26.22 seconds. The first 20M checkpoint was trained on an A100. These are 1,024 optimizer steps over 131,072 synthetic examples twice, with no dialogue pretraining or acoustic-model training. Export, provisioning and transfer are additional. The single H100 reservation for all runs and transfers cost an estimated $0.68 at $4.39 per hour, pending final billing.

Median synchronized H100 forward time for the first checkpoints, in milliseconds, with all inputs already on the GPU and padded to 32 word positions.

| Model | FP32 single | BF16 single | FP32 batch of 100 | BF16 batch of 100 |
|---|---:|---:|---:|---:|
| 745K | 0.918 | 1.039 | 1.368 | 1.063 |
| 20.2M | 0.942 | 1.058 | 3.984 | 1.104 |
| 1B | 5.003 | 1.408 | 133.472 | 12.625 |

The 1B batch was 10.6 times faster in BF16 than in FP32. Six of 504 operation or word-tag predictions changed. Only one changed exact correctness, a correction from counter to piano that BF16 recovered. Intent confidence can also change which cases are marked for review. These timings exclude speech recognition, network transport and graph operations.

## Local use

The first checkpoint is stored locally in `../checkpoints/billion.bin`. It is a 4,001,519,728-byte float32 file, excluded from version control. The explicit [Go loader](../../../../../../cogitamus/frames/model.go) checks the architecture and size before allocation. With this 16 GB Mac, the serial Go CPU path took 4.22 s to verify and load, then a median 1.37 s per request on 17 sampled clean prompts. All operations and tags matched CUDA on 16 training checks and 17 held-out checks. Timing is for the unaccelerated Go implementation. No Mac GPU path was evaluated.

The [frozen prediction files](replay/) let the Go tests independently verify the published counts without the large weights. See [REPLAY.md](REPLAY.md) for commands.
