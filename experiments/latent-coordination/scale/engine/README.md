# Static DAG wake cost

The largest probe validated a **20,000-node binary tree**, held its root while every other node waited, released it, confirmed an accepted root with a handoff digest, and reached a dependent worker. A 2,000-node chain used more retained heap than that tree. The experiment stopped at the first downstream worker in each graph. These counts describe static pipeline nodes, with one active mock worker at the hold point.

| Graph | Stored ancestor entries | Added live heap at hold, MB | Process peak through child, MB | Run JSON, MB | Scan, ms | Clone, ms | Release to first child, ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| Binary tree, 15 | 34 | 0.33 | 28.0 | 0.016 | 0.001 | 0.002 | 86 |
| Binary tree, 1,000 | 7,987 | 4.01 | 44.1 | 0.73 | 0.079 | 0.102 | 96 |
| Binary tree, 5,000 | 51,822 | 19.14 | 105.5 | 3.61 | 0.428 | 0.445 | 150 |
| Binary tree, 20,000 | 247,248 | 75.45 | 312.3 | 14.49 | 2.453 | 3.592 | 371 |
| Chain, 1,000 | 499,500 | 26.59 | 78.7 | 0.74 | 0.078 | 0.075 | 73 |
| Chain, 2,000 | 1,999,000 | 94.78 | 203.9 | 1.47 | 0.169 | 0.155 | 83 |

[Raw measurements](results.jsonl) use decimal MB. The [validator](../../../../internal/schema/schema.go#L593) materializes every ancestor, giving a chain of N nodes N(N−1)/2 entries even though the graph itself has N−1 edges. Graph shape matters independently of width. The [scheduler](../../../../internal/engine/runner.go#L633) scans the topological order on wake. The [checkpoint](../../../../internal/engine/run_evidence.go#L106) fingerprints each node, and [snapshot preparation](../../../../internal/engine/run_state.go#L502) clones the graph before queued writes can coalesce.

## Reproduce

Run `./run.sh` here, or `./run.sh tree:1000 chain:1000` for selected sizes. Requires cached Go dependencies and Python 3. The [overlay](scale.gotxt) runs inside Go's engine tests in a fresh process for each case. Engine sources are unchanged. The tree and chain bounds in the probe limit experiment memory. The default run used Apple M4, darwin/arm64, Go 1.27.4, GOMAXPROCS 4 and a soft 300 MiB Go runtime memory target. The working checkout was based on 1e94600e5408d604cbaffc3b36c39b1498f2d9cb.

Each graph calls schema.Validate on a generated pipeline using defaults from a parsed one-node template, then Manager.StartRun with the repository's mock language server. The real run manager, Nexum ledger and temporary filesystem are active, with a 10 ms test polling interval. Model traffic, mesh latency, interactive swarm enrollment and UI rendering are excluded. The binary tree has parent index floor((i−1)/2), the chain has parent i−1.

Added live heap measures post-GC HeapAlloc above an initialized engine after flushing the held snapshot. Process peak includes the test binary, runtime and temporary profiling allocations. Run JSON measures only the held snapshot file. Scan and clone are medians of 11 isolated calls each while the root is blocked. Clone excludes encoding and I/O. Release latency is one observation per case from releasing the mock root through finalization to the next mock worker's first message. This includes more work than a readiness scan. It does not wait for every subsequent disk write. Timings do not establish a sustained throughput or a safe operating ceiling.
