# Reproducing the long-draft experiment

Read the [main protocol](PROTOCOL.md) and [capacity supplement](CAPACITY.md) first. The supplement followed a question about one million parameters while the first workers were still on the training puzzles. The 4K history ranking with a 30-call budget is the primary comparison. The later fixed-budget rankings and the formatting check on live answers are exploratory. No model/threshold was chosen by comparing test results.

## Model and puzzle evidence

[8B](https://huggingface.co/Qwen/Qwen3-8B/blob/b968826d9c46dd6066d109eabc6255188de91218/config.json) and [14B](https://huggingface.co/Qwen/Qwen3-14B/blob/40c069824f4251a91eefaf281ebe4c544efd3e18/config.json) are the two frozen Qwen3 checkpoints. Both workers assert a positional limit of at least 40,960. Prompt tokens, up to 32,768 generated tokens, and the suffix used to check an answer must fit together. These allowances do not measure recall over an input context of the same length.

The workers used two temporary H200s with the vLLM OpenAI 0.10.2 image and BF16 weights. Each ran its own local engine, direct Python calls, greedy decoding, and automatic prefix caching. Worker timing covers a whole batched stage, including its probes and any prefix reconstruction. Stages can contain several blocks at different batch sizes. They cannot be divided by the sample count to estimate interactive request latency. Slight numerical and batch-shape differences can change a greedy continuation. One rollout per model per question cannot identify a permanent inability to solve it.

The [generator](puzzles.py) uses deterministic split seeds. Each case presents eight choices with randomly shuffled letters. All five families occur in every split. The [independent solver](audit_puzzles.py) parses the rendered question and checks every answer, including the 20 reserved live examples. Earlier versions of two clue/distractor rules were corrected before running either model. The checks rule out the specific shortcuts tested. Familiar templates and other answer-choice clues could still influence results.

The constrained probe appends a closing marker to a **copy** if needed, then a final answer prefix. It normalizes the next-token scores over A through H and takes the largest, breaking ties in alphabetical order. The original tokens are unchanged. This is forced-choice accuracy, even after a stop. Separately, the strict marker metric requires a natural stop and a line matching `FINAL: X` in the last 128 tokens after the closing marker. It misses alternate spellings and formatting. No strict result is inferred from a probe. The live-only loose check also allows some Markdown or boxed answers in the last 256 tokens. No generated drafts were retained. Outputs contain token counts, eight-way scores, stop and formatting flags, and repeated six-gram rates.

## Controller decisions

[controller.py](controller.py) consumes a sequence of prior 8B observations through one milestone. The answer key, puzzle text, family, 14B observations and subsequent 8B observations stay outside the controller. The 23 history features include nine current-state measurements. History adds confidence, support for the current choice at earlier checks, repetition changes, letter switches and distances between distributions. Ridge outputs are numerical estimates and can fall outside the probability range. Confidence reported by the replay is conditional on producing one of the eight options.

[train.py](train.py) fits six linear outputs with an intercept for each milestone. The two gain targets subtract the current hit from the local terminal hit and from the specialist terminal hit. Subtracting the two predictions ranks calls by their estimated net benefit compared with waiting, accounting for cases where 14B could lose a correct answer. Two other outputs forecast remaining lengths. The last two estimate unfinished and peer-rescuable outcomes for diagnostics only. Their difference ranks these two classes. No test labels enter the fit.

The streaming rule uses calibrated fees. At each decision, finishing has value zero. Continuing gets predicted gain through the terminal local answer minus the price of predicted remaining 8B work. Calling gets predicted specialist gain minus its work charge and a call fee. Negative estimated lengths count as zero. Ties prefer finishing, then waiting. An ended draft or a draft at 32K cannot continue. A wait advances one milestone and the controller recomputes. Each later fit includes examples that could reach that check, including those that ended since the preceding check. The streaming controller can consult after an early stop. The fixed-quota experiment instead sends exactly 30 questions to a fresh 14B and lets 8B finish all others. A call always uses the 14B answer. No expert sees its peer's draft or cache.

[random_calls.py](random_calls.py) counts the exact distribution of gains from uniformly sampling the same number of questions, both globally and conditional on the number referred per family. The one-sided tail includes ties. The [paired bootstrap](../paired_metrics.py) resamples individual test puzzles in 5,000 seeded draws, treating the already chosen calls as fixed. It excludes training and reranking variation. The separate AUC interval resamples within each of the two classes. Only the primary contrast was designated in advance. Interpret the remaining comparisons descriptively.

## Capacity and memory

[capacity.py](capacity.py) trains both two-hidden-layer networks on CPU. For 23 inputs, the large architecture has 24 × 1,028 + 1,029 × 946 + 947 × 2 = 1,000,000 weights and biases. The standardization vectors are separate. Each head predicts terminal correctness, one for each solver. Scoring uses the signed difference. Both use full-batch Adam, tanh, binary cross-entropy, learning rate 0.015 × 24 / first hidden width, and the best calibration checkpoint in 120 updates. Seed 44 is saved, and four other seeds test variability. They share the same training examples. They are not five independent test sets.

One million weights occupy 4,000,000 bytes at float32, 2,000,000 at float16 or 1,000,000 at int8 before quantization metadata. Float32 training requires about 16 MB for parameters, gradients and Adam moments alone. Additional copies, activations, libraries and runtime buffers increase peak memory. Only float32 router quality was measured. The forward-pass benchmark times NumPy on precomputed standardized features with 20 warm-ups and 300 samples at each batch size. It excludes the solvers, feature extraction, sorting and scheduling.

For a dense transformer KV cache, the bytes for one sequence are tokens × layers × KV heads × head dimension × 2 for keys and values × bytes per element. Both pinned configurations have eight KV heads of width 128. At BF16 this is 144 KiB per token for 8B (36 layers) or 160 KiB for 14B (40 layers).

| Total tokens | 8B cache | 14B cache |
|---:|---:|---:|
| 32,768 | 4.50 GiB | 5.00 GiB |
| 40,960 | 5.63 GiB | 6.25 GiB |
| 65,536 hypothetical | 9.00 GiB | 10.00 GiB |
| 1,000,000 hypothetical | 137.33 GiB | 152.59 GiB |

The pinned weight indices report 16,381,470,720 and 29,536,614,400 bytes, about 15.26 and 27.51 GiB. A hypothetical million-token dense sequence would therefore need at least 152.59 or 180.10 GiB with those weights, before runtime workspace. These numbers assume no sharing or compression. They estimate memory only. Neither worker attempted a sequence beyond its configured limit.

## Reproduction

Run from this folder with Python 3.11+ and NumPy for the optional neural fits. All scoring and replay for the original ridge controllers works with the standard library.

```sh
python3 -B audit_puzzles.py
python3 -B -m unittest -q
python3 -B verify_traces.py
python3 -B evaluate.py
python3 -B audit_snapshot.py
python3 -B delay.py
python3 -B confidence.py
python3 -B capacity.py score
python3 -B live.py score
python3 -B replay.py 0
```

The manifests contain the exact GPU framework versions, revisions and source/file hashes. Verification checks the ordered indices, both panels, stage token totals, rounded probe probabilities and stopping behavior. Local hashes are consistency checks. They do not authenticate the worker or prove the models emitted those values. Model drafts cannot be reconstructed from the saved records.

To regenerate, use an empty directory per worker with [prepare.py](prepare.py), [worker.py](worker.py) and [puzzles.py](puzzles.py). Use the image `vllm/vllm-openai:v0.10.2` with a shell entrypoint. Run `python3 prepare.py 8B`, then `HF_HUB_OFFLINE=1 TOKENIZERS_PARALLELISM=false python3 -u worker.py 8B`. Repeat with `14B` on the other worker. The scripts use the local Hugging Face cache and skip panels already present. Transfer only the two numerical panels and manifest from each worker to this folder.

Run `python3 -B train.py` and `python3 -B capacity.py fit` in a copy to refit on the first panel. The fit scripts read no test examples. Score in the order above. Small numerical differences across platforms can move borderline rankings. Changing the training inputs or code invalidates the original trace provenance.

## Conditional execution

In the separate 20-puzzle check we reused the first available H200 for both model sizes in succession. The other H200 was still serving the paired experiment. We loaded the 8B model first and then the 14B model. This tests whether we can skip routes and reproduce decisions. It does not measure wake latency in a serving system.

To replay the saved dispatch, run `python3 -B live.py score`. To regenerate, put [walk.py](walk.py), the worker and generator scripts, and the prepared two model caches in a fresh worker directory. Use the same offline flags. Start `python3 -u walk.py 8B`. At every request, copy the corresponding `live_<cap>.json` to the scoring directory. Run `python3 -B live.py <cap>` on the Mac, substituting the integer checkpoint. Return the resulting `wait_<cap>.json` list of indices atomically within 15 minutes. The Mac only reads 8B observations generated so far.

After the local solver finishes, copy `live_8b.json` back, run `python3 -B live.py calls`, and return `calls.json`. Then run `python3 -u walk.py 14B` on the worker. Retrieve `live_14b.json` and run the scoring command. A skipped branch has no terminal prediction. Comparisons with an earlier 8B proposal show changes within a run, without establishing the benefit over the unobserved alternative.
