# How many correct memory decisions can one H100 serve?

**Proposed experiment.** The first test asks whether precision changes the decisions the system would show a person. The second asks how quickly 10,000 independent requests can finish. The third tests whether a dependent graph can use the same throughput. Use the existing 1,000,379,924-parameter checkpoint, one H100 80 GB and read-only Fari previews. No new training is required.

## Starting evidence

From [the archived run](results.json), seed 8342, with the [original benchmark](evaluate.py). The GPU was warm. Each input was padded to 32 word positions. These are synchronized forward times with tokens already on the device. The batch of 100 returned together. The original accuracy replay used batches of 64.

| Format | One input, median | 100 inputs, median | 100 inputs, p95 | Rate implied by median |
|---|---:|---:|---:|---:|
| BF16 | 1.408 ms | 12.625 ms | 12.751 ms | 7,921 inputs/s |
| FP32 | 5.003 ms | 133.472 ms | 133.648 ms | 749 inputs/s |

Using ten or one hundred back-to-back batches at the observed median gives the following planning numbers. These sums exclude queueing, transfers, decoding, graph work and audio. They do not predict a single larger forward pass.

| Number submitted | BF16 estimate | FP32 estimate |
|---|---:|---:|
| 1,000 | 126.25 ms | 1.335 s |
| 10,000 | 1.262 s | 13.347 s |

The [first 100 clean prompts](../heldout.jsonl) contained 770 word tokens after the [Go tokenizer](../data.go). Processing each at width 32 used 3,200 positions. Buckets of 8, 16, 24 and 32 would use 1,080 positions, a 66.25% reduction. Across all 504 rows the figures are 3,775 tokens, 16,128 fixed positions and 5,280 bucketed positions. Fewer positions can still cost more if the scheduler forms many small batches. Keep a minimum width of eight for the largest shift in the [current network](../train.py).

## 1. What changes with precision?

Use the same FP32 weight file for every arm. Check its SHA-256 against the archived first seed. Widening a stored value to FP64 preserves it exactly and provides more precision for subsequent arithmetic. It cannot recover details absent from the weights, dictionary or transcript.

- Compare BF16, strict FP32 and FP64. Keep integer IDs and Boolean masks. Disable autocast and TF32 for the reference passes. Check the actual types of weights, reductions, logits and softmax. The current adapter casts the score tensor to float32 for softmax. Preserve that behavior for the original benchmark and use a separate, explicitly labeled FP64 score path for the reference. Measure FP32 versus FP64 softmax on identical logits to isolate the decision threshold.
- Reproduce the earlier 504 rows and run an independently labeled challenge set of 500 new requests, split equally among familiar statements, paraphrases, corrections, unfinished statements and unsupported requests. Freeze labels before inference and reject exact training overlaps. Keep synthetic speech replays separate from human audio. Include long clauses up to the current 32-word limit.
- Compare operation, each copied field, raw tag changes, complete-frame correctness, abstention and the [Fari review decision](../policy.fari). Record both corrections and regressions per paired case. Count false state-changing proposals separately, before and after the review rule. A more precise numerical result can still be wrong against the label.
- Check single versus batched, shuffled versus ordered, and bucketed versus fixed-length outputs. Align by input ID. In the saved replay BF16 and FP32 differed on six of 504 operation or tag sequences, five preview decisions and one exact-correctness outcome. Some transcript rows repeat across conditions. Do not count those as independent speakers.
- Reserve real FP128 for an offline check of selected reductions and close logit pairs on disagreements. Use a software high-precision reference for the selected operations and label it as a partial check. The [H100 supports FP64](https://www.nvidia.com/en-us/data-center/h100/) and is [compute capability 9.0](https://developer.nvidia.com/cuda/gpus). The [CUDA guide](https://docs.nvidia.com/cuda/cuda-programming-guide/05-appendices/mathematical-functions.html) lists compute capability 10.0 or higher for its quad-precision type. [PyTorch complex128](https://docs.pytorch.org/docs/stable/tensor_attributes) has two FP64 components. It is unsuitable as a real FP128 reference.

## 2. Where is the throughput limit?

Run three distinct loads. Keep the original fixed-length benchmark as the control. Compare it with length buckets and with a scheduler that takes the oldest waiting request first and adds compatible requests for up to 0, 1 or 5 ms. Give long inputs an age limit so short requests cannot crowd them out.

| Load | Procedure | What to report |
|---|---|---|
| One physical batch | Increase size through 1, 8, 32, 64, 100, 256, 512, 1,000, 2,000, 4,000, 8,000 and 10,000 where memory permits. Use distinct inputs. | Synchronized forward p50/p95, peak allocated and reserved bytes, max successful batch and exact output parity. |
| Simultaneous submissions | Enqueue 1,000 then 10,000 unique IDs at one barrier. Compare consecutive batches of 100, the best fixed size, length buckets and a single batch if feasible. | Time to first response, p50/p95/p99 per request, time to drain the burst, correct frames/s, missing and duplicate IDs. |
| Steady load | Use a separate open-loop load generator at 50%, 80%, 95% and 110% of measured capacity, then mix in short bursts. Repeat with the 20M control. | Arrival-to-response tails, queue growth, rejected work, useful completions/s and GPU cost per 1,000 exact answers. |

Generate 10,000 distinct synthetic requests up front, with independent session IDs and frozen labels. Measure scheduling on those cases without claiming open-language accuracy. Separate production-like length distributions from a 32-word stress set. Sample the independent challenge set throughout the load. Run at least eight warmups and 30 timed trials per feasible batch configuration, then repeat the finalists in shuffled order. Log device time and host wall time separately. Include tokenization, transfers, Go decoding and Fari review in service timing. Keep speech capture, recognition and reply audio on separate clocks.

### Memory forecast

Decimal GB. For batch size B, length L and bytes per scalar s, one estimate for simultaneously live tensors in the current eager implementation is

`s × [1,000,379,924 + B × L × (2 × 17,408 + 3.5 × 3,584)]` bytes.

The estimate includes weights, two hidden tensors around the out-of-place ReLU, residual and normalized inputs, mixed channels and shifted copies. It excludes workspace, allocator overhead, other running processes and future kernel fusion. Load only one precision at a time. Measure free device memory and actual peaks before increasing the batch.

| Precision | Weights | 1,000 × 32 | 10,000 × 32 |
|---|---:|---:|---:|
| BF16 | 2.00 | 5.03 | 32.31 |
| FP32 | 4.00 | 10.06 | 64.62 |
| FP64 | 8.00 | 20.13 | 129.24 |

A full-length FP64 batch of 10,000 exceeds 80 GB in the current implementation. Use smaller physical batches for that burst. Record any skipped or failed single-batch size. Never label a split run as one physical batch. With FP32, test intermediate sizes and leave headroom. Verify output ordering and that each request receives exactly one response.

## 3. Can the graph use that throughput?

At equal total work compare 10,000 independent ready nodes, 100 independent chains of depth 100, and 100 graphs with one root, 98 parallel children and one join. Keep one request ID per node. Use synthetic isolated state and a dry-run sink. Record when each node becomes ready, when it enters a batch, and when its dependents can start. Check ordering, isolation and final outputs against a serial replay. Report total graph completion time, time on the longest dependency path and time spent waiting for a batch. This separates ready-node throughput from useful progress through dependencies.

**Decision rule.** Compare correct complete answers per second at the same latency requirement and with no increase in false state-changing previews on the locked negative panel. Publish the throughput-versus-p99 curve if no service target is set. Keep BF16 as the speed baseline. Consider selective FP32 or FP64 rechecks only if they correct more consequential errors than they introduce on separate validation data. Preserve every disagreement for review. No test authorizes live writes.
