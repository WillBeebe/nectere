# Cogito preview inference

[model.mjs](model.mjs) and [weights.mjs](weights.mjs) run in browsers and Node. The generated module contains an embedded JSON literal with the 2,459 frozen listener weights and biases from [109.pt](../../lessons/models/109.pt). The two teachers and PyTorch run only during reference checks. Inference has no network or filesystem calls.

```js
import {DEFAULT_LESSONS, packLessons, decide, parseRequest} from './core/model.mjs';
const packed = packLessons(DEFAULT_LESSONS); // [4657, 3478]
const {x, y} = parseRequest('Three and seven, no, make that one.');
if (x !== null && y !== null) console.log(decide(x, y, packed)); // 1
```

Each packed integer holds a pair of lesson triples in [base 192](../../audio/context/README.md). `unpackLessons` validates IDs 0–36,863. The model expects the first two lessons on the x axis and the next two on the y axis, as in the [original study](../../lessons/README.md). The codec checks numeric ranges only. Arbitrary examples need not describe a valid world. `scores` returns raw logits. `decide` accepts integers 1–7 on each axis and returns a label 0–2.

`parseRequest` is a small English transcript grammar. It accepts coordinates, named fields and corrections. Feed it the accumulated transcript. Missing or invalid slots return null. An isolated correction targets y. For multi-turn chat, `parseTurn(text, previous)` accepts a previous parsed turn and adds `last` ('x', 'y' or null) to its result. It carries a missing slot across turns, retracts an incomplete correction, and clears unrelated input. The parser does no speech recognition or general language understanding.

From this directory run `node test.mjs` for parser and codec tests. Run `../../local.sh "$PWD/export.py" --check` to additionally verify the exported weights and compare all logits with PyTorch. All 3,528 held-out choices agreed, with maximum absolute logit error 0.00000191. To regenerate the ES module, omit `--check`.
