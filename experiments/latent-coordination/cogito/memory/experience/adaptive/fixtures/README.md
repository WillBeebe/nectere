# Fresh Go repair fixtures

The [panel](../cases.json) contains 50 functions from 44 source files, each with two seeded edits. The selection excluded function names from both previous panels before scoring. Each pair gets the same broken code, imports and brief. The manifest, source file, reference and tests must stay outside the model workspace.

The study uses a convenience sample of self-contained Go functions compatible with the existing judge. The examples emphasize parsing, text normalization and boundary handling. Average broken length is 596 characters. The prior rework panel averaged 926, so use the contemporaneous paired controls for speed and rework comparisons. The existing frozen predictor flags 30 of 50 cases before submission.

From the experience directory, check the sealed data and compare with the original source functions if those are still available.

```sh
export CGO_ENABLED=0
go test ./adaptive/fixtures
go run ./adaptive/fixtures | cmp - adaptive/cases.json
go run ./rework/train predict adaptive/cases.json ../../../../../internal/cogitamus/rework/weights.json | shasum -a 256
```

The prediction digest is `b301dc1ac34144de5e495529acd7023374cf5642ef3cc985f92e52768c716047`. Future edits to repository functions can change regenerated code. Use the sealed file for replay and retain the original manifest. The package test checks the snapshot and both edits independently of live source.

Using the [original judge](../../coding/RUN.md), preflight returned `validated 50`. All reference implementations passed and all doubly damaged versions compiled and failed a regression assertion. This checks the combined faults. It gives no guarantee that the tests catch every partial repair.
