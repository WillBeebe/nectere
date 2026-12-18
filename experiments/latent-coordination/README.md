# Can a small model speak Fari?

[Cogito and Cogitamus · Results and the first $100](cogito/README.md) · [Frozen peer](cogito/lessons/README.md) · [Patch selection](cogito/patch/README.md)

[Three moves ahead](beam/README.md) · [Run the phone benchmark](beam/phone.html)

[Open the interactive demo](demo.html) · [Next Nectere trials](ONLINE.md) · [Verify the experiments](verify.sh)

A small network learned to pick a useful clarification in a four-field conversation. Two other networks learned to share an eight-word vocabulary. The hardest test was predicting what a real swarm would do next. We found no reliable advantage there.

Open `demo.html` locally in a browser. Both synthetic checkpoints are embedded. Choose **Dispute**, then **Correction**. One field in the source record changes, and the same question leads to a different answer. Next try **False match** and **Hidden change**. They look similar to the model but demand different repairs. The page runs the models locally without signing or sending anything.

## What worked and where it broke

| Question | What happened | Decision |
|---|---|---|
| [Can a tiny model ask for clarification?](speaker/README.md) | Withheld changes between familiar values scored 1,536, 1,399 and 1,536 exact dialogues out of 1,536 across three initializations. The saved model misread 77 of 512 disputes involving an unfamiliar value. | Learn which question to propose. Check the resulting terms exactly. |
| [Can the transcript catch the error?](speaker/guard_results.json) | Reconstructing visible terms withheld all 77 errors and kept 1,024 valid matches. In a separate control, all 512 private changes produced the same visible exchange as an unchanged record. | Ask the source to confirm the current full record before relying on it. |
| [Can a pair invent its own shorthand?](dialect/README.md) | Under a one-symbol limit, the trained pair recovered 70.05% of held-out flags. Shuffling words gave 50.99%, swapping listeners gave 50.26%, and a fixed code gave 83.33%. | Treat learned words as specific to the pair and model version. Preserve exact terms separately. |
| [Can a small model forecast a review?](forecast/README.md) | A five-network ensemble trained on 142 earlier reports and tested on 55 later reports. Shuffled training labels beat it on both probability scores. | Keep routing unchanged. Collect broader, prospective data before trying again. |

The first experiment supplied the vocabulary and taught the network which act and slot to choose. The second communication experiment supplied an objective and let the two sides choose the vocabulary. The last experiment learned from historical metadata. These are separate tests of policy, encoding and prediction. None measures general reasoning or grants a right to act.

## How verification works

The [speaker adapter](framecheck/README.md) signed and reopened 5,120 Fari v1 frames in 1,536 synthetic conversations, including 3,584 model-selected responses. The [word adapter](framecheck/dialect/README.md) handled another 128 frames across 64 states. The Go programs use disposable Nexum identities and two in-memory streams. They check the sender, order, references, tokens and matching history roots. Separate scorers check whether the message answers the task correctly. A valid signature can accompany a mistaken answer.

The [Nectere registry test](registry/registry_test.go) used temporary SQLite storage. The 50% allocation gave 51 controls and 49 treatments. All assignments survived reopening. Repeated writes produced 99 linked completions and one deliberately unfinished unit. Pause retained existing assignments. Kill forced control. This exercised the machinery without exposing real workers to an experiment.

## What to try next

Start with **one question before work begins**. Give the worker two plausible ambiguities and one chance to ask. Score the resulting artifact against a hidden behavioral test and an independent review. Compare the trained question with a strong deterministic choice at equal cost. This tests whether choosing the question actually saves a repair. [ONLINE.md](ONLINE.md) specifies the three study designs, controls, exposure gates, stopping criteria and sample-size assumptions. These are proposals. No live flag or schedule changed.

## Reproduce

Use Go 1.26 with the repository modules cached, uv, Python 3.12 and NumPy 2.5.5. If needed, populate the Python cache with `uv run --python 3.12 --with numpy==2.5.5 python -c 'import numpy'`. From the Nectere repository root run the offline suite.

```sh
./experiments/latent-coordination/verify.sh
```

The suite tests the speaker and transcript check, retrains the synthetic vocabulary, tests the forecast on synthetic prefixes, checks embedded weights, runs Go vet and race tests, and compares both full replays with saved digests and counts. Rebuilding the speaker is separate because it replaces the bundled weights. After an intentional checkpoint update, regenerate the embedded model data with `sync_demo.py` and verify the saved replays against the replacement. The browser implementation matched the Python output on all 6,144 sample dialogues and 64 vocabulary states in the original check.

Only the synthetic vocabulary trainer ran on Elora. A local repeat matched its scores. No private swarm data was sent there. The historical extractor ran locally and retained only aggregate results in this tree. The numeric snapshot and fitted historical models belong in private storage. No real identity, public endpoint, deployment or paid inference was needed.
