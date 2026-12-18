# Can two networks agree on a word without a dictionary?

Yes, within a pair. Replacing a listener with a separately trained one erased most of the benefit. A simple fixed code preserved more information than the trained pair.

The [trainer](learn.py) gives a sender six binary flags, interpretable as six independent checks on a handoff. It chooses **one of eight symbols**. A receiver sees only that symbol and guesses the flags. We supplied the questions and rewarded accurate answers. Neither side got a target word or a dictionary. A single label has three bits of capacity in this experiment. Fari still carries a 16-bit token and the full signed envelope.

## What learned

The sender has 56 parameters including biases. Its softmax gives a distribution over eight possible symbols. The listener has 48 parameters mapping each symbol to six independent answers. Training differentiates the expected number of correct individual answers, summing over the eight possibilities. At test time the sender picks one integer and the listener thresholds six scores. No probabilities, hidden vectors or sample IDs reach the listener.

The 64 states are exhaustive. Each of four folds holds out 16, keeping each state and its complement together. Each side of every split has equal zeros and ones per flag. Training uses 48 states for 1,100 gradient steps. Five seeds per fold give 20 pairs. The primary run trained on Elora using synthetic inputs only. Repeating locally reproduced all per-run scores. Seed 31, fold zero was selected for the [saved model](model.json) and [wire replay](../framecheck/dialect/) by position.

| Method | Correct held-out flags | Rate | Exact six-flag records |
|---|---:|---:|---:|
| Learned partners | 1,345 / 1,920 | 70.05% | 2 / 320 |
| Shuffle words within test fold | 979 / 1,920 | 50.99% | 1 / 320 |
| Swap listener to the next seed | 965 / 1,920 | 50.26% | 0 / 320 |
| Send three flags and guess zero for the rest | 288 / 384 | 75.00% | 8 / 64 |
| Fixed binary code | 320 / 384 | 83.33% | 8 / 64 |

[All runs](results.json) cover the same 64 worlds five times. The fixed methods are evaluated once over all 64. Learned per-seed accuracy ranged from 263 to 278 correct flags out of 384. Repeated fits are correlated. There is no deployment or bandwidth claim here.

The fixed code takes three bits a, b, c and appends their three pairwise XORs. The sender chooses the nearest of those eight six-bit words. The minimum distance between codewords is three. A single eight-word code can recover at most eight states exactly, with at most 48 more states one error away. This forces at least 64 bit errors over the uniform 64 states. The fixed code reaches that limit. The bound applies to a single fixed code across the full space.

## Can a new partner learn the translation?

In a [follow-up](teach.py) two independently fitted senders each produced words for the same training examples. For every sender word, the translator chose the partner word it saw most frequently, keeping the original number when absent. Test states never appeared in these lessons. The swapped reader recovered 965, 1,057, 1,113 and 1,136 out of 1,920 flags after 0, 8, 24 and 48 examples respectively. Even with 48 examples the simple mapping recovered **zero** complete held-out records. [Translation results](translation.json) also count agreement on word choice. A more expressive translator remains untested.

## Run offline

From this directory, use Python 3.12 with NumPy 2.5.5. The following commands write fresh outputs.

```sh
set -eo pipefail
study=$(mktemp -d)
run_dialect() { uv run --offline --python 3.12 --with numpy==2.5.5 python -B "$@"; }
run_dialect learn.py train | run_dialect learn.py save "$study"
run_dialect teach.py > "$study/translation.json"
diff -u results.json "$study/results.json"
diff -u translation.json "$study/translation.json"
run_dialect -m unittest -v
```

The [real Fari v1 exchange](../framecheck/dialect/README.md) uses integer tables derived from the model. Its second message sends six predictions back so the scorer can check them. That return message is outside the one-symbol input budget.
