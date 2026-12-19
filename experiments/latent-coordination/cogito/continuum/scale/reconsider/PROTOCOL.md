# When to reconsider a spoken memory request

**Study. Keep read-only.** See the [initial test design](PLAN.md), [recordings and labels](challenge.md), [outcomes](results.json) and [replay guide](README.md). The issue is whether a second interpretation helps identify the intended item before searching. The experiment uses synthetic transcripts and simulated authorized journals. It has no live data or Memoria training snapshot.

## Frozen inputs and training

Use the [archived 1B parser](../billion/PROTOCOL.md) at seed 8342. [Round](pack/main.go) the original 1,000,379,924 FP32 weights to BF16 once with ties to even. Verify both checksums. Use one H100 80 GB, batch size 64, 32 word positions and FP32 softmax over BF16 logits. Keep the operation, role choices and confidences. Compare operations and tags on the 504 previous probes. Repeat the prior timing protocol, with eight device warmups followed by 100 single-input trials and 30 each for batches of 64 and 100. The [timings](timing.json) exclude speech, network, gate and graph.

Generate [8,192 requests](../corpus/reconsider.go) using seed 731, half generic location requests and half examples to decline. Fit two Go logistic classifiers on the first 6,144 and reserve the remaining 2,048 as a same-generator check. Each candidate's target is whether it is the intended kind for this task. Keep all six evaluation kinds out of gate training. Train for twelve shuffled passes. The classifier with parser signals adds operation, confidence, preview eligibility and token evidence to the text features. The other classifier receives only the recognized words. Never give either model a graph outcome, clean reference or test label.

## Interpreting requests

Compare the unchanged parser, the sole exact catalog word, the text classifier, the classifier with 1B outputs and its stricter version. Include an oracle giving the correct item to the same graph search. Keep candidate names in the client-authorized catalog, outside the location index. Use exact words first. For words of five or more characters, accept a unique single spelling edit. The [Fari 4 rule](../../../../../../cogitamus/reconsider/policy.fari) requires independent permission, a best score of at least 0.5 or 0.9 and a lead of at least 0.2. It can retain a matching proposal, request reconsideration or abstain.

On reconsideration use the matching cached BF16 response to “where is the [item] right now”. Require a valid preview for the same item. All canonical questions are computed in advance for all 39 kinds, including training kinds. This checks whether a typed frame can be produced. It cannot supply independent evidence about what a speaker meant. The text-only control directly selects a kind. Only the simulated client can authorize an interchangeable item.

## Outcomes and budgets

- Replay original clean and recognized speech, excluding the first six requests exactly as in the [earlier study](../../lookahead/PROTOCOL.md). Reuse its room generator, seed, indices and 32 catalogs for each of the 42 retained utterances. Compare against the same 1,071 solvable cases.
- Check an independent synthetic panel of 60 positive and 36 negative requests, clean and recognized, with 32 fresh catalogs each at seed 917561. Report inappropriate selections even when the graph prevents an answer. Count incorrect items on positive requests separately. A proof for the wrong item is a task failure.
- Search only once after interpreting each request. Count every attempted edge against 32, 64 or 128 total reads. No additional allowance on retry. Limit each route to 16 hops. Verify ordered fact IDs and the terminal place on every returned path. Abort on any invalid proof or excess read. Reuse identical search results only within a budget and catalog, charging every logical request its full reads.
- The ordinary generator can use at most 30 reads. Test deeper chains of four to eight hops. As a separate exploratory stress test after defining the primary comparison, keep those same deep routes and add three groups of six candidates with their terminal proofs withdrawn. Shuffle and remap the [24-candidate graphs](../../lookahead/worlds/wide.go). For both tests use seed 642571 and the same 32 catalogs for each wording. Denominators differ from the primary test. Repeated graphs and phrasings are correlated.

The main endpoint is the proportion of solvable positive replays with a verified route to the intended item. The combined approach cleared 80% on the original replay. Text-only tied it. It did not clear 80% on the harder requests. Keep both classifiers offline.
