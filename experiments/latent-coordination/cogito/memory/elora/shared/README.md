# 8.2 million tokens of shared experience on Elora

[Protocol](PROTOCOL.md) · [Methods and rerun instructions](METHODS.md) · [Scores](scores.json) · [Raw records](trial.json) · [Writer follow-up](follow.json) · [Earlier test](../README.md)

**The shortcut removed the measurable age gap on this workload.** Under 100 concurrent readers, a three-link lookup on the oldest FARI frame took 7.35 µs, compared with 6.04 µs on the newest. Indexing the latest row brought those to 5.88 and 5.84 µs. A 320 KB table of current destinations put both at about 40 ns inside the process. That table has constant work per link for this bounded numeric key space. FARI remains the durable history.

The best [paired reader replay](#a-shorter-reader-prompt) chose 996 of 1,000 keys correctly with 39 median input tokens. Each 100-request burst took 1.64 seconds at the median.

Ten logical agents shared one Qwen3-8B Q8_0 and one ordered FARI timeline on Elora's RTX 3090. We counted **8,203,000 Qwen tokens** in the text rendering of 631,000 events. There were 79,900 distinct sources and 77,450 live edges. Each agent handled 63,100 events. Of these, 10 per agent were inferred language decisions and the rest were scripted. The 8B reader used a median of 62 input tokens, with at most 66 plus a one-token choice. The model weights stayed fixed. No RunPod spend.

## What age costs

Medians with 100 readers at the full history size, before edits. Each timing panel used 120,000 reads, repeated three times. These are local CPU timings. They exclude prompt preparation and GPU inference.

| Read method | Old, 1 link | New, 1 link | Old, 3 links | New, 3 links | p95, mixed | Reads/s, mixed |
|---|---:|---:|---:|---:|---:|---:|
| Native FARI | 2.42 µs | 1.98 µs | 7.35 µs | 6.04 µs | 11.72 µs | 2.16M |
| Latest row directory | 1.91 µs | 1.91 µs | 5.88 µs | 5.84 µs | 9.95 µs | 2.38M |
| Direct destination table | 40 ns | 40 ns | 40 ns | 40 ns | 50 ns | 78.19M |
| Whole path memo | 40 ns | 40 ns | 40 ns | 40 ns | 50 ns | 103.17M |

The native FARI mixed median rose from 3.29 to 4.01 µs over tenfold growth. The directory scans fewer indexes but still locates the frame. Its separate build took 32.17 ms at full size. The direct table uses an array access for each hop and fits in cache. Maintaining it took a median 0.184 ms per 63,100-event publication, including copying the previous table. A complete publication including persistence and reopening the index took 29.16 ms median. Old and new tables coexist while a read is in progress.

The fixed set has only 400 roots. At 100 readers each reader cycles over four of them. The path memo hit on 119,600 of 120,000 calls. On a second test with **75,700 different keys, each queried once**, the memo got zero hits and took 2.32 µs median. Native FARI took 2.25 µs. The direct table still took about 40 ns median, 70 ns p95 and 110 ns p99. Timings at this scale approach timer overhead. Treat the throughput figures as microbenchmarks of an in-memory data structure. These shortcuts are deterministic, and this experiment did not train a model to invent associations.

## Live changes and pruning

In 13,843,175 reads while ten updates were being published, **zero paths disagreed with their pinned version**. Of 128,000 post-publication reads, 66,698 targeted facts that had changed. No reader regressed to a prior version. Another 229 reads started on one version and finished across a publication boundary. They correctly returned their earlier snapshot. Many checks repeat the same facts. The readers run as Go goroutines. The 8B batches below run separately against a stable revision.

After 13,434 more events, the original file held 644,434 events and occupied 8,429,134 bytes. A verified current-state checkpoint held 71,177 edges in 929,895 bytes, an 89% reduction. Creating it took 69.01 ms. Opening it in a new process took 8.24 ms including process launch. All 80,000 keys matched the reference on reopen. The source file remains for reproducibility.

## What 8B got right

The model selects one of two package IDs in a synthetic request. Both IDs are explicit, with distinct first digits. A parser extracts the candidates. The choice of first digit determines the FARI key. The runtime follows up to three links and returns the location directly. On ten 100-request bursts, 8B picked the intended key **970/1,000** times and returned the correct room **973/1,000** times. Three incorrect IDs happened to lead to the right room. The first group of 100 oldest targets scored 99/100 on ID selection, the newest 97/100. Each age group used different requests. We found no consistent decline with age.

The 30 selection errors came from two text patterns. Corrections and typos accounted for 19 errors and already received packages for 11. Reusing the same keys after edits and a fresh open yielded 977 correct rooms. Of 655 changed targets, two answers matched a superseded room by coincidence because the wrong key had been chosen. Those are real user-visible failures even though the graph returned the latest value of each selected key.

| Simultaneous sequences | Requests | Median burst | p95 burst | ID accuracy on the same first 100 |
|---|---:|---:|---:|---:|
| 1 | 100 | 53.77 ms | 62.75 ms | 96/100 |
| 10 | 100 | 538 ms | 596 ms | 95/100 |
| 100 | 1,000 | 5.02 s | 5.70 s | 96/100 |

Each burst completes together. GPU memory usage rose from 12,220 MiB after model load to 21,129 MiB including another job during this comparison. The KV allocation was 3,600 MiB for 100 slots of 256 positions each. Shared-host throughput stayed close to 22 decisions per second at all three widths. On this workload the GPU dominates latency. We saw no useful parallel throughput gain in the shared-host comparison.

## A shorter reader prompt

We replayed the same 1,000 requests in both formats, alternating the order within each pair of 100-request batches. This time the GPU samples before and after every burst showed 12,220 MiB total in use. The original took 2.20 seconds median under lighter load, compared with 5.02 seconds in the shared run. Compare the two rows below to estimate the effect of the prompt.

| Prompt | Median input | ID correct | Room correct | Median /100 | p95 /100 | Requests/s |
|---|---:|---:|---:|---:|---:|---:|
| Original | 62 | 970 | 973 | 2.20 s | 2.35 s | 45.2 |
| Short | 39 | 996 | 996 | 1.64 s | 1.75 s | 60.7 |

The short prompt keeps the request, removes the instruction paragraph and begins the response with “The requested package ID is ”. It corrected 28 errors and introduced two. Median burst time fell 25%. Every reader still waits for the whole batch. These examples are a paired replay on familiar templates. The next useful check is to freeze the short format and test new language, similar names and IDs that share a first digit. [Timing records](speed.json) · [Paired scores](speed_scores.json)

## The weakest link was writing

The first prompt asked for a room digit after a move or retraction. The model picked 1 every time. It stored the correct value on only **14/100** notes. All 100 subsequent readers copied what was stored, so just 14 answers were correct. A bare instruction to copy an explicitly named digit passed every control.

We replayed the same 100 notes as one batch. Scores stayed at 14/100. Adding the unfinished sentence “The package is currently in room ” to the assistant's output made all **100/100** correct. We then tested another 100 notes with new room pairs and reworded corrections. All 100 were written correctly into a separate copy of the full graph. One hundred fresh sequences read them back in shuffled order, scoring 100/100. The total read burst took 1.11 seconds. This was a post-hoc test of two narrow templates. The prompt sensitivity is a reason to validate important writes and test unseen language before trusting an agent with durable updates.
