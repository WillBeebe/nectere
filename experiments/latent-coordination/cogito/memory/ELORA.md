# Elora · Can a 14B model use a million tokens of history?

[Follow-up experiment on Elora](elora/README.md) tests 81,926 and 819,208 tokens of accumulated history against a full 14B window. The million-token design below remains a separate proposal.

**Plan only, 2026-12-18.** Keep one frozen Qwen3-14B on Elora. Give Cogitamus a persistent FARI timeline. Test whether it can recover old facts, apply corrections and recognize missing evidence after the process restarts. The Mac coordinates the run and scores the results. Proposed RunPod spend is $0.

The unit of experience is a **cumulative** Qwen token in a canonical English rendering of the event stream. The model sees a bounded prompt per question. Track events, FARI storage bytes, English tokens accumulated and actual model tokens consumed separately. This tests a system with external memory. It cannot demonstrate a million-token transformer window or learned retention in model weights.

## Fit on Elora

The read-only preflight at 19:46 UTC found an idle RTX 3090 with 24,094 of 24,576 MiB VRAM free, 24 GiB of available host RAM and 397 GiB free on disk. Recheck just before launch. Ollama's service was active, but the CLI could not reach it. No matching 14B artifact was confirmed in the checked locations. Leave the shared service alone. Use an isolated CUDA build of llama.cpp with one sequence, all layers on GPU and no public endpoint. Record the runtime commit, CUDA version, tokenizer, chat template and model hash.

Start with [Qwen's Q8_0 GGUF](https://huggingface.co/Qwen/Qwen3-14B-GGUF/blob/main/Qwen3-14B-Q8_0.gguf), about 15.7 GB or 14.6 GiB on disk. The earlier [BF16 checkpoint](../live/when/experts/adaptive/horizon/endurance/METHODS.md#capacity-and-memory) needs 27.5 GiB for weights alone. The earlier 14B measurements give 160 KiB of 16-bit KV cache per position. These are planning estimates for one sequence, excluding work buffers, allocation rounding and other processes.

| Total context including output | KV cache | Q8 file size plus KV |
|---:|---:|---:|
| 8,192 | 1.25 GiB | 15.9 GiB |
| 16,384 | 2.50 GiB | 17.1 GiB |
| 32,768 | 5.00 GiB | 19.6 GiB |

Stage only the chosen file. Pin the [model repository revision](https://huggingface.co/Qwen/Qwen3-14B-GGUF/commit/530227a7d994db8eca5ab5ced2fb692b614357fd) and verify the publisher's SHA-256 before loading. Smoke-test each size with a full prompt and the answer reservation. Log peak VRAM, host memory, swap activity, prompt tokens per second and end-to-end time. Aim for 2 GiB of free VRAM at peak. If Q8 cannot keep that margin at 32K, repeat the pilot with [Q6_K](https://huggingface.co/Qwen/Qwen3-14B-GGUF/blob/main/Qwen3-14B-Q6_K.gguf), about 12.1 GB. Freeze one precision for every comparison. Do not silently offload layers or mix results across precisions.

## Build one experiment in stages

1. **Check the local model.** Reproduce the twelve [short two-link questions](../live/when/README.md#context-and-accuracy) with clean and deliberately shifted evidence. Use a constrained answer ID. Log disagreement with the old BF16 run and validate the letter mapping before proceeding. The old peer supplied the complete answer path, so this is a plumbing check only.
2. **Prove replay.** Build one disposable 100K-token synthetic stream. Extend [the corrected-location generator](../live/when/memory.py) with moves, reassignment, deletions, missing links and two authors. Generate a deterministic commit order before ingestion. Build independent answer keys by replaying the raw events in a separate implementation on the Mac. Keep keys away from the retriever and model.
3. **Test one million.** Run eight independent new streams, each to the first complete event crossing 1,000,000 tokens. Check at 8,192, 32,768, 131,072, 524,288 and 1,000,000 tokens. Log the actual counts. Ask 16 balanced questions at each checkpoint, giving 640 paired cases. Four each test unchanged facts, corrected facts, missing or revoked facts and multi-hop reasoning. Match depth and difficulty across checkpoints. Repeat delayed probes of early facts and record time since the last relevant write separately from total history.
4. **Restart and replace the reader.** At the final checkpoint shut down the experiment's reader and inference process, discard its KV cache, reopen the same timeline in a fresh process and repeat the 128 final questions. Compare head IDs, retrieved facts and answers. Then apply a fixed batch of corrections and verify that a returning reader and a newly opened reader converge. Keep restart repeats out of the original sample count.
5. **Return to routing only after memory is measured.** On a fresh panel, compare an 8B retry, one more retrieval, and a fresh 14B referral at the same decision point. Keep Elora dedicated to 14B and run 8B separately or sequentially. The [previous 16K confidence rule](../live/when/experts/adaptive/horizon/endurance/README.md) is a baseline for replication. Its perfect offline score came from a different task and precision.

## How FARI participates

Use the sibling FARI checkout's `wire/timeline` Go package, inspected at `5d8c881`. Build a small adapter with the existing [wire checkout convention](../live/when/peer.sh). Write indexed pages through `Store.AppendIndexed`. Encode a bounded pair of integer IDs for subject and relation in the observation, use the decision for the destination or reserved tombstone, and record the commit sequence. Keep authorship and receipts in a companion record keyed by sequence. Verify source and sequence before admitting facts. A matching file head alone does not establish authorship.

Use one committed `Store.Window` snapshot per checkpoint with sufficient retention for every event. Check event count against the 1,048,576-event limit. `Latest` gives the last inserted value for one observation. Traverse a bounded neighborhood from the query, include plausible distractors, and give 14B the evidence in the same English rendering as the controls. Never pass the solved path, answer key or preselected terminal room. Include questions that require comparing two paths. The old 64-edge talk peer stays a small reference. Reuse the [SQLite experiment](bench.py) for a separate current-state reference and watermark checks.

## Comparisons on identical questions

| Arm | Information available |
|---|---|
| Recent only | Latest complete updates fitting 2,048 evidence tokens |
| Long recent history | Latest complete updates fitting 32,768 total tokens, reserving instructions, query and output first |
| FARI retrieval | Up to 2,048 evidence tokens from the indexed snapshot, including irrelevant nearby facts |
| Ideal evidence | Independently selected necessary supporting facts, no answer label, to isolate model errors |
| Graph only | Deterministic current-state traversal on the SQLite reference, no model |

Keep option order, constrained output, no-thinking template and tokenization identical across paired neural arms. Reset question state between cases, shuffle arm order and log truncations. Provide an explicit unknown choice. Quality checks should include stale evidence, a broken receipt, and a newer deletion. Reject invalid evidence before inference and count stale assertions separately. Measure native FARI lookup and English rendering costs separately.

**Primary decision.** Compare FARI retrieval with equal-budget recency at one million accumulated tokens. Also compare the 32K and million-token checkpoints within each stream. Report per-stream accuracy, paired differences, counts of stale answers and abstentions, retrieval coverage, restart consistency, disk bytes, warm median and p95 lookup, cold reopen and end-to-end latency. Show all eight stream results and resample by stream for uncertainty. Freeze the following targets before generating the eight streams.

- Require exact agreement with the reference on current edges, deletions and restart state. Investigate any stale or invalid accepted record before scoring the model.
- Aim for at least 95% correct on final questions, at most a five-percentage-point drop from 32K, and a ten-point advantage over equal-budget recency. Treat these as pilot targets. Show both raw counts and uncertainty.
- If graph-only answers are as good and cheaper, keep exact lookup in FARI. Reserve 14B for interpreting or combining evidence. If ideal evidence works but retrieval fails, improve retrieval first.

Keep synthetic streams and model files in a dedicated experiment directory on Elora. Save the run manifest, configuration, hashes, per-question scores and timings back to this folder when executed. Checkpoint on each committed head. Measure throughput in the short pilot before estimating the full run time. No cloud fallback is planned.
