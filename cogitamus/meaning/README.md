# Frozen transcript intent model

`meaning.Parse` takes one English clause, selects one operation with a
small trained neural network and copies the roles with a grammar specific
to that operation. This lets it pass through names and objects it has
never seen. A failed grammar match returns `unknown`. The caller owns
speech recognition, reference resolution, authorization and all writes.
Do not treat a high intent score as confidence in a literal span or fact.

`Frame` describes a proposal. For example, “I lent Sarah my spare keys”
yields `give(I, spare keys, Sarah)`. “Who is Ari's sister?” yields
`who(Ari, "", sister)`. “The key is inside the bag in the car” copies a
single destination span. For separate graph edges use two clauses.
Dates remain literal. “I think” marks the proposal uncertain. Fari 4
defines score and clarification thresholds, checked for all 1,001 score
levels on each branch. Unsupported forms, negatives, conjunctions and
questions that would cause a write are filtered conservatively.

## Reproduce locally

From this package directory with Go installed, run

```sh
go test -count=1 -v -bench Parse -benchmem .
faric go -package rules policy.fari | cmp - internal/rules/policy_gen.go
```

The first command verifies the archived classifier against a deterministic
refit on every training row. The second checks the generated Fari binding.
To intentionally replace the archived weights and then re-embed them, run

```sh
REFIT_MEANING=1 go test -count=1 -run '^TestFit$' .
go test -count=1 .
```

The trainer uses 12 epochs of seeded SGD on 215 templates with 22
substitutions each. The 4,730 generated rows include repeated text and
many identical cue vectors. They are not 4,730 independent examples.
The model sums first-position and word-presence embeddings, applies a
24-unit tanh layer and projects to 15 classes with a softmax. The
32,256-byte archive holds 8,064 float32 parameters including unused
input rows. `Fingerprint` includes the archive and vocabulary. It does
not identify a memory, transcript or the surrounding grammar.

## First evaluation

The 36 manually written text probes in `TestEvaluation` are separate
from fitting and span familiar constructions, new names, new phrasings
and six deliberate stretch cases. On the first pass, 27 frames matched
all operation, subject, object, extra and time fields. Eight abstained
and one retained a trailing “now” as part of a name. After correcting
that span boundary the regression suite scores 28/36 with the same
weights. Both unseen double-object transfers (“handed Rosa a watch” and
“sent Jin my concert tickets”) and the six stretch phrasings abstain.
Keep this set out of training. Use fresh transcripts for generalization
claims. This small test does not establish real conversation accuracy,
audio latency, or the advantage of learning over a grammar alone.

One Apple M4 run with four Go scheduler threads took 0.15 s for the fit
test and 33.7 µs per parse on the repeated single-clause benchmark.
These are local measurements excluding speech, graph operations and I/O.
