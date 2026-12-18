# What does one Fari token buy?

A [Fari stream token](../../../../../fari/README.md) is a 16-bit unsigned number from 0 through 65,535. A vocabulary shared by sender and receiver gives it meaning. The [lesson adapter](../../wire/main.go) uses three tokens for a demonstration, one each for x, y and the chosen label. The [swarm text adapter](../../../../../internal/swarm/fari.go#L147) instead adds 0xfd00 to each UTF-8 byte. Neither convention determines how many positions a language model consumes.

## Four demonstrations

The same four lessons are represented by `[[1,0,0],[2,0,1],[0,6,0],[0,7,1]]` (33 UTF-8 bytes) or “At (1,0) choose 0. At (2,0) choose 1. At (0,6) choose 0. At (0,7) choose 1.” (75 UTF-8 bytes, excluding the quotation marks). The first teacher owns the first two rows. Both comparisons assume known label meanings and order.

| Representation | Signed turns | Fari tokens | Raw uint16 bytes | Signed bytes |
|---|---:|---:|---:|---:|
| Original literal triples | 4 | 12 | 24 | 764 |
| Compact JSON as text | 4 | 28 | 56 | 908 |
| English as text | 4 | 72 | 144 | 1,172 |
| Literal triples grouped by teacher | 2 | 12 | 24 | 394 |
| Compact JSON as text grouped by teacher | 2 | 34 | 68 | 574 |
| English as text grouped by teacher | 2 | 74 | 148 | 814 |
| Experimental packed single lessons | 4 | 4 | 8 | 752 |
| Experimental packed pairs | 2 | 2 | 4 | 380 |

The [program](main.go) creates two independent in-memory conversations, signs each `teach` via `SignAs`, opens it on a second replica and checks payloads and roots. Each schema has a distinct vocabulary digest. Each text turn is independently readable. Four one-row JSON arrays need no outer list, while two two-row arrays each have their own brackets. English spaces joining sentences disappear at turn boundaries.

[Signed sizes](results.json) count the exact bytes returned by the [v1 sender](../../../../../internal/faricore/stream/stream.go#L151). The canonical envelope includes a JSON array of decimal token IDs and 184 other bytes per turn here. The raw uint16 column counts only the numeric payload in fixed-width storage. Comlink, encryption, vocabulary exchange and connection setup are outside the measurement.

**Batching saved more than packing.** Grouping by teacher saved 370 signed bytes while retaining 12 scalars. Packing then saved 14 more. Each lesson has 8 × 8 × 3 = 192 possibilities. Two lessons fit into one token using `192 × first + second`, with 36,864 possible pairs. The optional encoding fixes the message shape. Grouping gives up separate signatures and references for the two lessons within a pair. A receiver still has to decode both lessons.

## Context boundaries

- [Current v1 limits](../../../../../internal/faricore/limits/limits.go#L35) allow 4,096 tokens in one frame and a 32 KiB signed envelope. An [assembled utterance](../../../../../internal/faricore/grammar/checker.go#L133) can hold 65,536 tokens per sender. The recipient consumes the assembled `end` frame. The next utterance can reuse that allowance.
- Each admitted frame adds [one graph node](../../../../../internal/faricore/internal/transcript/transcript.go#L47). [Pinned Nexum](../../../../../go.mod) sets `decision.MaxNodes` to 65,536 per ledger in `decision/graph.go`, lines 19 and 221. [Nectere](../../../../../internal/swarm/fari.go#L104) separately caps a swarm at 65,536 frames across all pairs and 2,048 private threads.
- These are transport and storage limits. Model attention, working memory and recall depend on the receiving architecture. No language-model tokenizer was used here.

## Reproduce

Run from this folder with cached Go dependencies. [Tests](main_test.go) verify the saved sizes with new keys, round-trip all 36,864 packed pairs and exercise the frame and assembly boundaries.

```sh
GOPROXY=off go test -mod=readonly -count=1 .
GOPROXY=off go run -mod=readonly . | diff -u results.json -
```
