# When a second interpretation helps

**92.3% of solvable cases on the original voice replay and 64.9% on a harder panel.** A small Go classifier using just the transcript matched the combined system on the original test. The experiment shows the value of recognizing a request for any suitable item and using the catalog to recover its name. We have no evidence here that a billion parameters are necessary for that step.

[Initial design](PLAN.md) · [Protocol](PROTOCOL.md) · [Results](results.json) · [Every interpreted request](cases.json) · [GPU timings](timing.json) · [Harder speech panel](challenge.md)

## How many reads matter?

A success requires the intended item plus a complete proof of its location using current facts. Each cell is the fraction of solvable positive replays that succeeded with the same learned gate and 1B BF16 parser. The full limit applies to a request across all interpretations.

| Recognized speech and graph | Solvable | 32 reads | 64 reads | 128 reads |
|---|---:|---:|---:|---:|
| Original, six candidates | 1,071 | 92.3% | 92.3% | 92.3% |
| Original, six candidates with longer routes | 1,134 | 90.3% | 93.1% | 93.1% |
| Original, 24 candidates with longer routes | 1,134 | 36.3% | 65.6% | 90.3% |
| Harder speech, six candidates | 1,545 | 64.9% | 64.9% | 64.9% |
| Harder speech, six candidates with longer routes | 1,620 | 63.3% | 65.4% | 65.4% |
| Harder speech, 24 candidates with longer routes | 1,620 | 25.2% | 45.6% | 63.5% |

The original test uses [the same 42 synthetic recordings](../experience/routes_kokoro.jsonl) and 32 different catalogs per recording, with the same family of six excluded. Of 1,344 replays, 1,071 were solvable. The model correctly interpreted 39 recordings, asked for a second interpretation on 30 and declined three. It verified 989 routes with no wrong items. The earlier [richer 20M study](../../lookahead/README.md) reached 67.2% with its own decoder. The model size, training curriculum and interpretation method differ between studies.

Ordinary journals can exhaust all six routes in 30 reads. To test when extra search earns its cost, we also built a matched pair with longer routes. The wider variant adds 18 candidates whose evidence stops short of the final destination. We reused 32 independent catalogs across phrasings for each stress test. Correct routes rose from 412 to 744 to 1,024 out of 1,134 on the original recordings. Even when supplied the correct item, the same planner found 427, 798 and 1,099 routes. The wider search remains difficult with perfect language understanding. Reusing catalogs and recordings limits generalization.

## What earned the gain?

The [frozen parser](../billion/README.md) sees the recognized words once. A [Go logistic model](../../../../../../cogitamus/reconsider/gate.go) ranks the catalog items that were mentioned, using wording, neighboring words and evidence from the frozen operation and span heads. It learned on 6,144 synthetic requests containing corrections, distractions and reasons to decline. Training uses 33 item names disjoint from the six evaluation names. A separate classifier learned from the words alone. Neither learns from the test speakers' memories.

[Fari](../../../../../../cogitamus/reconsider/policy.fari) chooses whether to retain the approved interpretation, try a specific alternative, or abstain. To reconsider a phrase such as “Could you point me to a camera please”, we query the same parser with “where is the camera right now” and require the returned operation and item to match. Repeated canonical questions were evaluated on the H100 once per item and cached. This tests a proposed reading of the transcript. It cannot hear missing words or verify the user's intent. The caller supplies the authorized catalog and permission independently. The model cannot grant access or change memory.

| Method at 32 reads | Original verified | Harder verified | Wrong item on 60 positive prompts | Searches on 36 negatives |
|---|---:|---:|---:|---:|
| Frozen 1B as originally decoded | 220/1,071 | 127/1,545 | 1 | 7 |
| Sole exact catalog word | 963/1,071 | 833/1,545 | 3 | 30 |
| Text-only Go gate | 989/1,071 | 1,026/1,545 | 5 | 4 |
| Go gate with 1B signals and reconsideration | 989/1,071 | 1,003/1,545 | 4 | 4 |
| Same, higher threshold | 962/1,071 | 804/1,545 | 4 | 2 |

The last two columns count distinct challenge recordings with incorrect selections before graph search. On the harder speech panel the combined approach got 39 of 60 requests right, chose four wrong items and abstained on 17. It recovered 36 missed by the raw parser and lost two that the parser had right. Four of the 36 negative requests triggered a search. Replaying all 32 catalogs per recording led to 106 wrong-item replies on positive cases and 106 inappropriate replies on negative cases. The evidence chains themselves all verified. A verified path can still answer the wrong question.

The three original misses all involved “adapter” becoming “adapt her” or “adopt her”. The clean original wording reached 100%. On the new panel, clean wording reached only 75.1%. In “Tell me where to find a pen, I have a badge already”, the model chose the badge with a score above 0.99. All four wrong items stayed above 0.9. The 2,048 same-generator checks were perfect for the default gate, which makes the gap to independently authored speech especially important.

**Decision.** Keep this offline and read-only. For the next experiment, ask the recognizer for alternative word sequences when no catalog item matches, and ask a follow-up question when two items compete. Test both on fresh recordings. Keep the text-only control and score cancellations and ownership separately.

## Execution and replay

A single rented H100 80 GB ran 9,023 padded token-ID inputs, including 504 old parity cases, training and validation features, clean and recognized panels and 39 canonical questions. Operations and span tags matched all 504 archived predictions. The frozen parser had 1,000,379,924 parameters. Synchronized BF16 forward passes with FP32 softmax for scoring took a median of 1.402 ms for one and 12.496 ms for 100 together. These are model-forward times with inputs already resident, excluding the softmax scoring step, speech, data transfer, Go work and graph reads. Provisioning through termination took approximately four minutes at $4.39 per hour, or about $0.30 at the quoted rate. The pod was terminated. No paid resources are required for replay.

From [scale](../), the following replays train both Go gates from the saved GPU scores, reconstruct the exact ordered input stream, check old prediction parity and validate all graph outcomes. Choose a fresh output directory.

```sh
go test -count=1 -run TestReconsiderationReplay .
go test -count=1 ./reconsider/pack ../../../../../cogitamus/reconsider ../lookahead/worlds
out=$(mktemp -d)
go run . -task reconsider-score -dir "$out"
cmp "$out/results.json" reconsider/results.json
```

For a separate GPU replication with a local copy of the original COG1 weights, prepare the unlabeled inputs and packed BF16 weights from the same directory. Run the forward script in a scratch directory on an H100 with NumPy and PyTorch 2.8. The script checks the BF16 digest. Compare the new outputs with the frozen replay before evaluating any discrepancies. Keep the original archive intact.

```sh
out=$(mktemp -d)
go run . -task reconsider-prepare -dir "$out"
go run ./reconsider/pack checkpoints/billion.bin "$out/weights.bf16"
cp train.py billion/evaluate.py reconsider/forward.py "$out/"
(cd "$out" && python3 forward.py)
bzip2 -dc reconsider/scores.json.bz2 | cmp - "$out/scores.json"
```

The [archived weights for the learned gate](gate.json) and [text-only gate](text.json) are small. The original 1B model and rendered audio are excluded. Use the compressed [GPU outputs](scores.json.bz2) for native replay and the [independent speech labels](challenge.jsonl) for error analysis.
