# When should Cogito speak?

[Cogitamus and mid-task escalation](experts/README.md) tests whether hidden states inside a working 8B model can tell us when a 14B expert would improve its answer. It also replays the five voice panels with two and three experts.

**Two results change the design.** The best overall classifier interrupted more often than the smaller one. Both models recovered the right room every time when given two current facts from the signed peer. With 512 distracting updates in English, both got only four of twelve right. Keep the peer as memory, measure patience separately from overall accuracy, and test timing on actual streams before replacing the preview’s endpoint detector.

[Turn scores and confusion tables](results/summary.json) · [8B results](results/8B) · [14B results](results/14B) · [Signed peer results](results/peer.json) · [Roadmap](#next-five-experiments)

## Five parallel experiments

We assigned five independent Nectere workers one evaluation panel each. Two reviewers split the panels. The coordinator staged each accepted panel by matching the file hash against its signed work report. The workers ran locally, and the coordinator relayed their packets to two private RunPod A100 SXM4 80 GB jobs. Both GPUs ran asynchronously. Each resident model processed the packets in its queue sequentially. All examples are synthetic. Nothing in this test controls a live microphone.

| Correct actions per 16 cases | Timer | Tiny | 8B base | 8B tuned | 14B base | 14B tuned |
|---|---:|---:|---:|---:|---:|---:|
| [Pause mid-thought or answer](panels/pause.json) | 8 | 9 | 10 | 13 | 15 | 16 |
| [Ask which referent](panels/clarify.json) | 6 | 7 | 8 | 10 | 5 | 10 |
| [Wait through self-correction](panels/repair.json) | 6 | 7 | 7 | 11 | 8 | 9 |
| [Yield or keep talking](panels/yielding.json) | 8 | 13 | 13 | 15 | 12 | 12 |
| [Combine skills on new topics](panels/transfer.json) | 7 | 12 | 11 | 8 | 13 | 13 |
| **Total out of 80** | **35** | **48** | **49** | **57** | **53** | **60** |

The 8B model acted prematurely on 2 of 17 unfinished thoughts and missed one of 11 requests to yield. The 14B model acted prematurely on 7 and missed four. The cost of the 8B model’s caution showed up elsewhere. It asked unnecessary questions on 12 of 25 ordinary turns. The 14B model did that twice. These are decisions on labeled snapshots. There was no audible interruption to time.

**What carried the signal?** Replacing every silence duration with 550 ms changed zero tuned decisions. Removing prior dialogue brought 8B to 55/80 and 14B to 47/80. The design balanced training gaps across labels, so there was little reason to learn duration. The pause panel tests completeness at matched delays. It cannot establish a good time to speak when the words themselves are ambiguous. The timer answers after 550 ms, yields whenever the assistant is speaking and cannot clarify. Treat it as a simple reference.

[Training](policy.py) generates 600 rows, 569 distinct when ignoring punctuation, case and gap. No test row matches the normalized prior dialogue, current words and playback state of a training row. Templates and paraphrases can still overlap. One seed, related pairs, a small test set and artificial contexts limit inference. The 3/80 advantage is exploratory.

Each [LoRA run](run_gpu.py) updated attention query and value projections in the final eight layers for one epoch, 75 batches of eight, rank eight, alpha 16, BF16 backbone, AdamW at 0.00015. We optimize the logits of five action letters. The host constrains choices to WAIT, SPEAK or ASK while silent and YIELD or CONTINUE while playing. Raw five-way scores before this constraint were 43 → 53 for 8B and 48 → 59 for 14B. The large models studied here have a text interface. We have not trained them to decode the audio waveform or consume binary Fari natively.

The [10,240-weight linear controller](tiny.py) uses hashed text features, role, gap and simple counts. Training ran on the 8B pod. Its saved weights produced identical actions on the Mac. Median local feature extraction plus scoring took [10.3 µs](results/tiny-mac.json) over 8,000 calls, excluding ASR, endpointing, transport and synthesis. It was wrong on 32 of 80 cases. Keep it in observation mode.

## Context and accuracy

The [local voice preview](../README.md) supplies four recent exchanges, a system prompt and the current utterance, with up to 58 new tokens. The 195-turn session limit is separate. The backbone’s [published native window is 262,144 tokens](https://huggingface.co/Qwen/Qwen3-4B-Instruct-2507). Filling that at 16 bits per KV element would take about 36 GiB for the cache alone with 36 layers and eight 128-wide KV heads. The Mac does not have that capacity. The two GPU models have [8B](https://huggingface.co/Qwen/Qwen3-8B) and [14B](https://huggingface.co/Qwen/Qwen3-14B) model cards specifying 32,768 native tokens. Their loaded configs report 40,960 maximum positions. We profiled through 8,192 tokens. No full-window accuracy claim follows from a configuration value.

The [distance test](memory.py) puts an object in a container, sets a room, corrects the room, then adds unrelated writes. The same twelve seeds and four balanced rooms recur at each distance. We measure exact two-hop retrieval on a real local signed Fari peer. Separately, frozen base models on RunPod choose one of four room letters from English or text-rendered numeric triples. Twelve trials per cell make the curves noisy.

| Unrelated writes since correction | 0 | 32 | 128 | 512 | 2,048 |
|---|---:|---:|---:|---:|---:|
| [Signed peer](results/peer.json) | 12 | 12 | 12 | 12 | 12 |
| [8B English](results/8B/recall.json) | 9 | 9 | 6 | 4 | — |
| [14B English](results/14B/recall.json) | 12 | 6 | 7 | 4 | — |
| 8B numeric text | 5 | 1 | 2 | 2 | — |
| 14B numeric text | 8 | 7 | 3 | 4 | — |

The peer keeps current edges keyed by identity, so intervening writes to other keys do not erase the answer. The query exchange median ranged from 303 to 333 µs on this Mac, including local process communication, signing and verification. A separate capacity probe filled 64 edges. The 65th distinct edge was refused. Correcting an existing key, forgetting it and reusing the slot succeeded. The talk peer also has 64 attribute slots. These tests bypassed speech recognition, natural-language key resolution and the preview turn limit.

At 512 writes the English prompt used 6,874 tokens and printed triples 5,317. Rendering binary fields as text saved about 23% here but hurt short-distance accuracy. A binary write carries three 16-bit words before envelope overhead. It has no universal conversion to model tokens.

**The useful form of compression was retrieval.** We [extracted the two verified links](evidence.py) at each shared gap and checked equality per seed. We then supplied only those links as English, once per distinct seed. Each prompt was 101 tokens. [8B](results/8B/projection.json) and [14B](results/14B/projection.json) each answered 12/12 correctly. Shifting the final room made both answer 0/12 against the original truth. They trusted the supplied evidence, including corrupted evidence. This is an offline handoff. The peer already solved the graph query, and the model read out the result.

## What scales with context

On separate A100s we profiled each BF16 backbone with synthetic repeated token sequences. Five timed forward passes followed one warm-up. The cached column measures only appending 16 tokens to a valid, already populated prefix. It excludes building the prefix and does not time 16 autoregressive generation steps.

| Tokens | 8B KV | 8B full / cached | 14B KV | 14B full / cached |
|---|---:|---:|---:|---:|
| 256 | 36 MiB | 41 / 45 ms | 40 MiB | 52 / 52 ms |
| 1,024 | 144 MiB | 91 / 45 ms | 160 MiB | 151 / 52 ms |
| 4,096 | 576 MiB | 344 / 46 ms | 640 MiB | 576 / 54 ms |
| 8,192 | 1,152 MiB | 719 / 52 ms | 1,280 MiB | 1,203 / 67 ms |

The [8B](results/8B/trained.json) and [14B](results/14B/trained.json) files include measured key and value tensor sizes, GPU allocations, all timings and training losses. One sequence costs 144 or 160 KiB per token in these caches. Approximate KV bytes equal **2 × layers × KV heads × head width × bytes per element × retained tokens × independent sequences**. A shared immutable prefix can reduce physical duplication. Retaining an invalid prefix after a correction risks stale answers.

For the adapted models, batches of 1, 16 and 100 decisions took 41.5/260/1,491 ms at 8B and 50.8/435/2,546 ms at 14B with 179–180 input tokens. Seven warm timed samples include the forward pass and five-letter argmax on GPU. They exclude tokenization, model startup, networking, ASR and TTS. The cache and batch experiments measure different workloads. No broad efficiency or energy claim follows.

At 100B, raw dense weights alone are about 200 GB BF16, 100 GB at eight bits or 50 GB at four bits, before quantization metadata and runtime overhead. KV size depends on architecture and concurrency. Parameter count alone cannot tell us whether a 100B system can meet a turn deadline. No 100B run was launched.

## Next five experiments

The first two can run in parallel. The third tests the decision policy on actual timelines, the fourth adds verified retrieval, and the last compares model scales only after the earlier tests establish a useful workload.

```mermaid
flowchart TD
    start["Five completed action panels"] --> pauses["1 · Pause and resumption"]
    start --> key["2 · Correction and identity"]
    pauses --> overlap["3 · Interruption timing"]
    key --> memory["4 · Verified memory under a deadline"]
    overlap --> memory
    memory --> scale["5 · Matched scale and routing comparison"]
```

1. **Silence with consequences.** Replay identical prefixes with short and long pauses, resumed speech and true endings. Mark the last safe point to wait. Train on causal acoustic features, speech rate and ASR stability. Measure premature starts per 100 turns and p90 answer delay against fixed timers.
2. **Correction and identity.** Generate new speakers and edge updates that share names, change a key, revoke a fact or fill memory. Split by speaker and graph. Measure binding accuracy, stale answers, appropriate abstention and recovery after forgetting.
3. **Interruptions in real time.** Replay overlapping speech and synthesized replies. Compare the tiny controller, 8B and 14B in observation mode. Include missed interruptions, false stops, cancellation time and unnecessary clarification. Select thresholds on a separate calibration set.
4. **Memory with a deadline.** Compare full text, exact verified lookup, and a typed native input on identical questions. Add stale and conflicting facts. Keep the trace of the selected key, source and update. Measure end-to-end correctness, cache occupancy and response time at increasing concurrency.
5. **Escalation and scale.** Freeze a fresh test set before grading. Route only hard cases to larger models and compare with always-large inference. Test an intermediate size before budgeting 100B. Track useful responses per second, p95 latency, GPU-hours, cache use, and differences in costly errors. Require a matched quality gain on hard cases before expanding compute.

## Reproduce and audit

Nectere swarm `swm-20261218-161709-7ebc9dcd` prepared the five independent panels. The initial task declarations used member names in an archetype field. Their five replacements preserved the review criteria and witnesses. Two first drafts required rework. [Accepted packets](inbox) retain panel hashes, task names, reviewer names and report digests. [Staging](approve.py) checks the panel against the supplied digest. The coordinator separately checks approval via Nectere. A packet status string alone is not proof of acceptance.

The cloud run used two secure RunPod pods with one A100 each, no exposed ports, no persistent disk and a 45-minute cutoff. Both were terminated after roughly eight minutes and verification of the downloaded adapters. The balance change was about $0.56 for this study. These commands do not provision machines.

- From this directory, run `python3 -B summarize.py` to check panel and adapter hashes, normalized overlaps, class counts and CPU agreement. Run `~/repos/mothers/bin/voice-env/bin/python -B tiny.py --mac` on this development machine to repeat the local score timing.
- Build the peer by running `bash peer.sh` on the development Mac. It replays the signed memory checks before extracting the compact evidence. This test uses the actual Go implementation outside the UI session limit.
- On separate CUDA hosts, use the PyTorch 2.6.0 CUDA 12.4 runtime, transformers 4.56.2, peft 0.17.1 and safetensors. Copy policy.py, run_gpu.py, memory.py, project.py, evidence.json and the approved inbox. Make an empty out directory. For each size S in 8B and 14B run `python run_gpu.py S`, then `python memory.py S` and `python project.py S`. On the 8B host also run `CUBLAS_WORKSPACE_CONFIG=:4096:8 python tiny.py`. Store trained.json, adapter/, out/*.json, recall.json and projection.json in results/S/ with panel JSON at its root. Place tiny.json and tiny-scores.json in results/. Reproduction requires the pinned public model snapshots. Training writes a new adapter when no trained.json is present.
- The first GPU scoring attempt called an array method on a Python list after training. Both adapters were saved before the error. The scorer now uses the list maximum and reloads a checksum-matched checkpoint. The trained.json files retain the original training script hash from before this scoring repair. The training examples and weights were unchanged.

Run `python3 -B verify.py` for the checks above plus the peer evidence, retrieval controls, model cache sizes and source provenance. The [exact scoring patch](provenance/scoring-fix.patch) can be reversed in a temporary directory using [the verification script](provenance/verify.sh). It recovers the SHA-256 pinned in both original training manifests. Both versions use 550 ms for the fixed-gap intervention. The saved prediction files contain the decisions for this condition but do not independently embed the intervention value or a signed execution trace.
