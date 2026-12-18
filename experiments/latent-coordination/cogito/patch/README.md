# One question, three patches

**Keep the rule for this task.** A 25-parameter scorer and a deterministic coverage rule both chose a passing patch in every held-out case. The useful result is that the public structure tells us which question to ask. Further spending on this fixture would not distinguish the two approaches.

## Retry example

Three attempts have completed and the retry limit is three. Does the limit include the initial attempt? If yes, stop with `completed < limit`. If no, permit a fourth attempt with `completed <= limit`. A third candidate stops too early. The actual [trace](results.json) contains both replies, the selected patch references and the references after exchanging the replies.

## What ran

The [pilot](pilot.py) builds 3,072 training pairs from quota, batch and grace-period predicates. Two held-out generators exercise retry counts and bitmask permissions, 512 pairs each. Every public observation has two possible owners with opposite answers to one field. The nuisance answer is fixed within the pair. We randomize field, reply branch, patch, probe and twin order. Public tensors are distinct across pairs and identical within a pair. These permutations yield **two held-out generator families**, not 1,024 independent projects.

A model sees three candidate behavior vectors and two fields, each with two possible reply vectors. Each vector has eight binary probes. One field has a matching candidate under either reply. The other supports only one reply. That deliberately engineered cue makes selection solvable by inspection. A policy emits one `which` index, receives one bit from the owner and emits one `refer` index. These are local array operations. No model reads source text or sends signed messages.

Each candidate is an executable Python function. A separate expected-value expression grades it on hidden arguments outside the public probes. The grader executes the alternatives once per family and looks up the outcome for the selected reference. The query and patch heads receive neither grades nor identifiers. Test and training generators are visible in source. This is an open diagnostic, separate from sealed evaluation.

| Policy | Parameters | Useful questions / 1,024 pairs | Passed / 2,048 worlds |
|---|---:|---:|---:|
| Ask first, nearest match | 0 | 520 | 1,480 |
| Count supported replies, nearest match | 0 | 1,024 | 2,048 |
| Direct on raw bits | 5,117 | 709–778 | 1,687–1,753 |
| Direct on Hamming distances | 2,077 | 859–869 | 1,883–1,893 |
| Shared distance score before training | 25 | 130–194 | 371–372 |
| Shared distance score after training | 25 | 1,024 | 2,048 |

All learned policies used the same draws, 400 Adam steps of 128 samples and supervision for both field and patch. Ranges cover seeds 109, 263 and 587. With the correct field supplied, both direct architectures passed every hidden test. Their errors came from asking the wrong question. The shared scorer learns one scalar function of distance. Fixed code takes the best candidate score for each possible answer and sums the two scores to rank questions.

## Checks against leakage

- For the rule and trained shared scorer, silence (fixed branch zero) passed 1,024 worlds. Shuffled replies passed 1,010. Exchanging replies within each pair passed zero. Every silent policy made identical choices within each pair.
- In a second diagnostic both fields display identical possible behaviors. Each public observation appears with each assignment of the useful field. An observer can choose the useful field on exactly half of the pairs. On the other half only one twin can pass. The trained models and coverage rule reached that ceiling of 3,072 / 4,096 worlds.
- This measures information selection under known candidate behavior. It provides no evidence of improvements on unrestricted code repair, signed coordination or natural language reasoning.

Run `./run.sh` here with cached Python 3.12, PyTorch 2.8.0 and NumPy 2.3.5. It uses one CPU thread and rewrites [results.json](results.json). Two separate offline runs produced SHA-256 `1b8b4352b3e52885d347a1b7790df8da58daf798614f6004e2e5f941ebed3b15`.
