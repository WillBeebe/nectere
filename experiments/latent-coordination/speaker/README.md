# Can a small model ask for the right clarification in Fari?

A 1,204-parameter network learned a synthetic four-field reconciliation task. It chooses a Fari act and, when needed, a slot to query or copy. The first training seed got all 1,536 dialogues right on withheld changes between familiar values. **The same model incorrectly reported a match in 77 of 512 conflicts involving a new value.** Keep exact comparison in code whenever possible.

## Speak one exchange

Run from this directory with the supplied [checkpoint](speaker.npz). Python 3.12 and NumPy 2.5.5 suffice.

```sh
uv run --python 3.12 --with numpy==2.5.5 python -B speaker.py speak \
  --memory 103 105 104 102 --draft 103 106 104 102 --record 103 106 104 102
```

| Speaker | Fari kind | Tokens | Reading |
| --- | --- | --- | --- |
| A | say | 103 106 104 102 | A sends the supplied draft. |
| B | which | 12 | B remembers 105 in slot two. Please check it. |
| A | clarify | 12 106 | A checks the current record and returns 106. |
| B | refer | 22 | The discrepancy remains. |

Change only the second value of `--record` to 105. The last two messages become `clarify [12,105]` and `refer [21]`. Token 21 reports matching terms, and 22 marks a dispute. Neither grants permission. Values 101–108 and slot identifiers 11–14 belong to this application. Fari carries them as opaque tokens.

The initial draft is supplied. Both sides use the same network with separate inputs. Each slot receives the local value and the current draft value as one-hot vectors, the incoming kind, and a bit indicating which field the peer cited. A sees its checked record and the question. Only the copied answer enters B's updated draft. Each slot shares a 20 → 48 ReLU → 4 network. Two outputs per slot compete as pointers for `which` and `clarify`. Summing the other two outputs across slots gives the two verdict scores. All ten actions compete without a grammar mask. The host supplies turn order, the one-question budget, exact value copying and references, and serializes the result.

## Results and controls

Training used 6,144 synthetic draws and 14,336 supervised replies, 18 epochs of Adam, and three initializations. The first seed is bundled. Each test below draws 1,536 scenes with replacement. B's entire four-value memory is disjoint from training, partitioned by sum modulo five. A can see familiar question and record combinations. One third of drafts match, one third contain a discrepancy the checked record resolves, and one third conflict with memory after checking. For two changes, only one correction is possible within budget.

| Test | Unique scenes | Exact dialogues, seed 193 | Seed 811 | Seed 1229 |
| --- | ---: | ---: | ---: | ---: |
| Familiar change patterns | 1,320 | 1,536 | 1,536 | 1,536 |
| Withheld directed changes | 1,210 | 1,536 | 1,399 | 1,536 |
| New value 108 | 1,223 | 1,459 | 1,536 | 1,389 |
| Two changed fields | 1,344 | 1,536 | 1,536 | 1,536 |

The seven withheld changes advance a value by one modulo seven. Training uses advances of two through six. With two discrepancies either question earns dialogue credit. B must dispute any remaining mismatch after one answer. The separate turn metric compares against the teacher's first differing slot. It scores individual actions from the correct preceding messages even if the model would have ended the conversation early. The [full results](results.json) distinguish these evaluations.

For the 3,584 directed-change response turns, seed 193 scored 3,584, a linear ridge readout on the same inputs scored 2,035, and always saying match scored 1,024. Shuffling local memories within incoming kind reduced the network to 1,626. These scores concern action and slot choice. Value copying is deterministic. A direct equality comparison implements the entire teaching rule exactly. The result shows learnable slot selection and a dependence on local memory. It gives no evidence of an advantage over explicit checks, an invented language, or improved coordination on live work.

## Reproduce and verify

The tests check memory separation, the exact responses in every bundled-model directed-change conversation, agreement with the saved metrics, and the 77 false matches. Training replaces this directory's model, metrics and demo. Different numerical libraries can affect retraining.

```sh
uv run --python 3.12 --with numpy==2.5.5 python -B -m unittest -v
uv run --python 3.12 --with numpy==2.5.5 python -B speaker.py train
study=$(mktemp -d)
uv run --python 3.12 --with numpy==2.5.5 python -B speaker.py export --all-dialogues "$study/pairs.jsonl"
(cd .. && GOPROXY=off go run -mod=readonly ./framecheck -bundle speaker/speaker.npz < "$study/pairs.jsonl")
```

[Demo dialogues](dialogues.jsonl) are the first 24 directed-change draws. The [wire checker](../framecheck/) signed and reopened all 5,120 frames from 1,536 dialogues, including the 1,536 supplied drafts. This verifies protocol handling. The Python tests check whether the responses actually mean what the task requires. Everything runs locally, with no external work or settlement.

## Can literal checking catch a bad match?

[The follow-up](guard.py) replays seed 193 offline. Given B's memory and the actual model dialogue, a check reconstructs all four terms, requires matching question and answer slots and references, and withholds any unresolved match. An objection stays a dispute even if followed by a match. A stricter variant also withholds matches whenever 108 appeared, even after a correction. Only the scorer sees A's full record.

| New-value test | Proposed or retained matches | False matches | Match precision | Abstentions |
| --- | ---: | ---: | ---: | ---: |
| Model alone | 1,101 | 77 | 93.01% | 0 |
| Literal check | 1,024 | 0 | 100% | 77 |
| Familiar values only | 512 | 0 | 100% | 589 |

All three preserved the 435 disputes. With two changed fields they preserved 1,024 disputes, including 512 cases where a second clarification could have helped. Abstention leaves a case open.

**A stale source can look identical.** For 512 matching drafts we also changed a single private record field while holding the draft and B's memory fixed. Each pair produced identical frames because B asked no question. All methods missed every hidden change. The resulting 50% precision reflects the paired design. A fresh confirmation tied to the full source record would supply evidence absent here.

Run `uv run --python 3.12 --with numpy==2.5.5 python -B guard.py` to recompute the [results](guard_results.json). The local unit tests also check a misdirected answer, an unresolved term and an attempted override of dissent. This replay assumes the synthetic frame schema and performs no signing or settlement.
