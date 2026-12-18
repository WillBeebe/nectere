# Sending a longer path

Four named roles yield **349,524 distinct nonempty paths through depth nine**, about 1,028 times the 340 paths through depth four. This expands the shared program vocabulary. Both parties already know how to execute the four roles. The experiment uses deterministic Go operations on permutation tables. No neural network, language model, GPU or external service participates.

## What survived the expansion

[Results](results.json) on Apple M4, darwin/arm64, Go 1.27.4. Each condition has 64 source graphs with 16 nodes. A teacher provides a start node and its final destination for each example, with no intermediate trace. The solver sees the source graph and these pairs. It searches every allowed path length without seeing the hidden program.

| Number of source examples | 2 | 3 | 4 | 5 | 6 | 8 | 16 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Depth four, directed, uniquely identified | 17 | 58 | 63 | 64 | 64 | 64 | 64 |
| Depth nine, directed, uniquely identified | 0 | 0 | 0 | 34 | 61 | 64 | 64 |
| Depth nine, paired, uniquely identified | 0 | 0 | 1 | 3 | 3 | 3 | 3 |
| Hidden depth ten, apparently unique in the depth-nine catalog | 0 | 0 | 0 | 28 | 7 | 0 | 0 |

For each role, a directed graph has a random cycle visiting all 16 nodes, while a paired graph has eight disjoint swaps. A repeated role in a paired graph undoes itself. Distinct programs can therefore have exactly the same observable effect, even with every node queried. In the directed condition, five teaching examples left 104 candidate programs across 64 worlds. Eight left 64. Each catalog draws a uniform index across its paths, so longer paths are more common. All budgets in a world use prefixes of the same shuffled sequence of distinct starts.

**Transfer.** Two fixed budgets (five or eight examples) each require a unique candidate plus four additional checks on unused starts. The receiver gets an index in a signed Fari v1 teach frame. Once all packets for that condition are opened, a separate seed creates directed destination graphs, and each opened program runs from all 16 nodes. The required destination answers are computed separately from the teacher's program. No destination answer chooses a packet.

| Depth nine | Accepted worlds / 64 | Right endpoints | Shifted packet hits | Wrong role binding hits |
|---|---:|---:|---:|---:|
| Directed, five + four | 34 | 544 / 544 | 28 | 38 |
| Directed, eight + four | 64 | 1,024 / 1,024 | 63 | 66 |
| Paired, either budget | 3 | 48 / 48 | 5 | 4 |
| Depth-ten rule, either budget | 0 | No answers | — | — |

The shifted control assigns the next accepted packet cyclically. The binding control increments every role modulo four. The 1,024 endpoints share 64 graphs. Five examples gave 28 false singletons when the teacher exceeded the catalog. The four checks caught all 28 here, with no general guarantee against a rule that agrees on the checked nodes. The second budget was added after inspecting the five-example pilot on these worlds. Treat these as exploratory results.

## Search and cost

[Full DFS and meet-in-the-middle](search.go) both propagate the vector of all observed starts together. Full DFS computes each prefix once. The faster search traces all paths through length five forward and counts their matches, then indexes each length-five signature by count and lowest prefix ID. It traces one to four roles backward from the requested outputs through inverse permutations. A matching signature identifies compatible prefixes. Their counts can be added without enumerating all combinations. Both methods agree on survivor count and lowest ID in 1,728 comparisons per catalog (three conditions × 64 graphs × nine budgets).

| Directed graphs | Full prefix extensions | Forward + reverse extensions | Full median / p95 | Join median / p95 |
|---|---:|---:|---:|---:|
| Depth four | 340 | 20 + 20 | 1.33 / 2.63 µs | 0.79 / 1.13 µs |
| Depth nine | 349,524 | 1,364 + 340 | 1,305 / 2,745 µs | 29.58 / 36.83 µs |

Depth-nine search was about 44× faster by the ratio of medians. Per condition, 576 wall times per method pool budgets of 1, 2, 3, 4, 5, 6, 8, 12 and 16. Full DFS runs first. Join includes building the inverse and signature index. Timings exclude teaching, validation, transmission and execution. A role with missing edges or multiple predecessors would need a different backward search. The current solver checks for duplicate targets and requires total permutations.

## Encoding and checks

[Encoding](wire.go) retains the earlier zero-based length-first, then lexicographic IDs. Values through 65,535 use one 16-bit word. Larger IDs use two, high word first. Leading-zero two-word forms and IDs above the agreed limit fail. The vocabulary digest includes maximum depth and encoding, so an older vocabulary needs explicit negotiation. Preserving numeric IDs does not automatically make an old peer compatible.

The eight-example directed run sent 64 packets totaling 12,305 bytes. Across six boundary IDs, individual signed packets measured 187–193 bytes. Median creation of two in-memory stream replicas, signing, opening, transcript comparison and decoding ranged from 152–162 µs per packet with pre-created identities, one warmup and 100 timed repetitions per ID. The sample excludes networking and persistence.

Run `./run.sh` with cached Go dependencies. To select a smaller study use `./run.sh -depth 7 -worlds 32`. The [tests](scale_test.go) check every index against independent path generation, compare the join against direct per-program execution, exercise fully ambiguous and missing cases, and reject changed packets and mismatched vocabularies. Four tests and Go vet passed.
