# When should the voice lab ask for a second reading?

[Open the interactive report](index.html) · [Voice lab](../README.md) · [Go reader](../../../../../../cogitamus/phrasing) · [Fari routing](../../../../../../cogitamus/phrasing/policy.fari)

The lab uses small native models first. A trained reader can identify an unseen item in a request like “Any idea where my swimming goggles went?” It copies words from this turn. It never produces the answer. Each listener looks up its own evidence. For a proposed location, listen to the readback and say “Yes” or “No.” A new turn can replace a pending proposal.

## Decision

Enable the learned reading in the voice lab, with a local language model when configured. Keep microphone review on by default. On the third speech panel the extra check recovered three exact interpretations and halved the wrong proposals compared with fallback alone. It cost eight additional calls. Activating the larger model also made the system more willing to interpret unrelated questions. Use it only for the temporary, reviewed memory experiment.

| Third panel, synthetic voice | Statements /20 | Questions /20 | Correct abstentions /20 | Wrong automatic saves | Wrong proposals | Large model calls /60 |
|---|---:|---:|---:|---:|---:|---:|
| Original | 5 | 3 | 18 | 8 | 1 | 0 |
| Add native reader and review | 11 | 12 | 16 | 0 | 9 | 0 |
| Also consult on unresolved turns | 12 | 14 | 11 | 0 | 10 | 9 |
| Also check direct location spans | 15 | 14 | 12 | 0 | 5 | 17 |

The 17 calls in the last row took a median 208 ms including transport. The maximum was 230 ms. These were warm calls on the private network. Model startup, speech recognition, the pause and spoken responses are separate. The report's latency distribution pools all 53 interpreter calls in this comparison.

One failure was reading “The cat toys used to be under the sofa” as current. Another was hearing “back stairs” as “backstairs.” A stale proposal and a spelling difference both miss the exact test. A mistaken read may return an unrelated fact if that name exists. Zero unconfirmed saves is a property of the review policy. It says nothing about whether a person will agree to a bad proposal.

## What learned

The Go trainer samples [the existing speech curriculum](../../scale/corpus/rich.go) with seed 73142. It excludes explicit times and keeps one quarter of out-of-scope operation draws as negatives alongside the ordinary negative class. The resulting 19,500 draws include 5,121 placements, 3,942 searches and 10,437 other turns. There are 17,430 distinct normalized sentences. Neither evaluation labels nor model replies enter training.

Two linear softmax models learn from five deterministic passes of stochastic gradient descent. The first predicts a task from words and adjacent pairs. The second tags each word as an item, destination, relation or context from neighboring words and the task. A shared symbol represents open vocabulary during prediction. Decoding copies literal words, including new names, from the transcript. In the first version even a single occurrence inside a name disqualified a context cue. In the final reader a word with at least four occurrences can remain a cue if fewer than one percent are in item or destination spans. Both archived readers use exactly the same examples.

The existing grammar retains commands, short answers, reference resolution and graph operations. For an unsupported final turn, Fari checks score thresholds, literal evidence and eligibility for the next tier. During microphone review a standalone placement also gets an independent item and destination boundary check. Disagreement can send the clause to a local 4B model through Ollama. The model sees one transcript and a fixed extraction instruction. It has no tools, room contents, prior turns, audio or authority to edit memory. Overlapping, missing or invented word spans fail validation. All new learned placements go through the existing Fari confirmation policy. The three minds share at most one interpretation request and keep independent pending decisions.

## Evidence and limitations

Three different AI writers created three 60-turn panels without reading the training inputs or each other's test files. Each has 20 item searches, 20 location statements and 20 controls. No normalized prompt matches a training sentence. Overlap in constructions, names or pretraining data is possible. The panels are sequential development and evaluation stages, not a single pooled test. Only the third measures the final route. All three are written English and synthetic speech. There are no spontaneous human recordings in this benchmark.

* [First](initial.json) compares the original, learned fallback, and fallback with local assistance. Synthetic positives rose from 16 to 28 to 33 out of 40. The first scoring attempt stopped at an invalid model reply. The complete rerun counts interpreter errors as abstentions. The original grammar still made six wrong automatic writes.
* [Second](replication.json) adds review and a more explicit extraction prompt after examining the first results. Speech positives rose from 6 to 16 to 28. The full system made 13 wrong suggestions. This motivated checking direct interpretations.
* [Third](transfer.json) uses the revised reader and compares the two hybrid paths on the same new turns. The acceptance criterion was more exact positives in both text and speech than the original and small-only routes, no new unconfirmed writes and no increase in automatic errors. The final system scored 32/40 on text and 29/40 after synthesis and recognition.

Each text was spoken once by the lab synthesizer with a different voice per panel and decoded with the microphone settings in a fresh room. Only audio reaches recognition. Each saved ASR transcript and its clean counterpart are paired views of one example. Each scoring arm starts with empty memory. For a lookup the scorer replays the query against a test shelf seeded with the predicted name, then compares the retrieved name to the key. For a proposal the scorer says yes in a disposable session and compares the entire resulting location. Controls require abstention or clarification. Wrong proposals, automatic errors and remaining misses are disjoint. The scripted yes tests the proposal, not a human confirmation rate. The user interface also supports refusal, reset and separate listener selection.

The isolated Memoria room `speech-transfer-eval-v1` records only the final 60 speech outcomes in five batches of twelve. Snapshot `d762cf75abf5bb5a9a4682021e4c50a1da2837faaa45d2144e3d81146de99408` uses AA for searches, AB for placements, AC for controls, and outcomes A for exact, B for wrong proposal, C for other miss. It is never consulted by the trainer or serving path.

## Replay

Run from this directory. Archived outputs let the Go replay check the actual interpreter calls in order with no GPU, network or service. The frozen replies preserve the original prompts' behavior. Fresh model output can differ.

```sh
go test -count=1 ./...
go run . | cmp - initial.json
go run . -replicate | cmp - replication.json
go run . -transfer | cmp - transfer.json
go run ./fit -initial -out /tmp/reader-first.gz
cmp /tmp/reader-first.gz testdata/initial-weights.json.gz
go run ./fit -out /tmp/reader-final.gz
cmp /tmp/reader-final.gz ../../../../../../cogitamus/phrasing/weights.json.gz
```

To remeasure the last comparison, choose an unused trace filename and a trusted local Ollama service. Set the two environment variables described in the voice lab guide. The run used a 4B instruction model with thinking off, temperature zero, a 2,048-token context and 128 output tokens. The first, second and third speech renders used atlas, lumen and nova respectively.

```sh
go run . -transfer -url "$COGITAMUS_INTERPRETER_URL" -model "$COGITAMUS_INTERPRETER_MODEL" -trace fresh.jsonl
go run ./render -origin "$LAB_ORIGIN" -mind nova -input testdata/transfer.jsonl > fresh-audio.jsonl
```
