# Bounded lookahead and independent evidence

Use [Game](search.go) for two-player, alternating, zero-sum decisions.
Supply all legal moves in stable tie order, a score from the side to move and
a transition that preserves the input position. Count a complete checkers
capture chain as one move. Mark tactical moves and set `Forced` when standing
pat would be illegal. The evaluator owns terminal scores and draw rules.

```go
// bank lives for one game. Create it once with search.NewBank(limits).
plan := search.Plan{Depth: 3, Extra: 2, Visits: bank.Available()}
r, err := game.Iterate(position, plan, nil)
if err != nil {
    return err
}
if err := bank.Charge(r.Used); err != nil {
    return err
}
if r.Valid {
    play(r.Action)
} else {
    play(fallback)
}
```

[Bank](budget.go) keeps each game independent. One visit buys examining one
move. This metric excludes move generation, model calls and elapsed time.
Charge every pass, including the interrupted tail. `Iterate` preserves the last
completed choice. `Analyze` runs a single fixed depth. `ReuseReply` tries a
previous legal refutation first. Earlier legal actions still win root ties.

[Selector](selector.go) accepts the saved five-tree exports for
[chess](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/transfer/autonomy/evidence/chess.json) or
[checkers](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/transfer/autonomy/evidence/checkers.json). Bind each selector to the
matching domain. Evaluate `Decide` with only home-player features, before
fetching a recommendation. Its two outputs describe separate experimental
arms. Neither runs automatically. `ChessWake`, `ChessTarget` and `ChessAdmit`
take externally supplied forecasts under the original chess budget.
Forecasts and evaluation outcomes must stay out of training observations.

## What carried forward

| Studies | Reusable decision or control |
| --- | --- |
| [Batched checkers](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/checkers/README.md), [cached advice](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/checkers/combined/README.md) | Account for each game separately. Benchmark full elapsed time as well as device time. Keep direct board checks available. |
| [Trust](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/checkers/combined/trust/README.md), [deletion](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/checkers/combined/trust/follow/results/scores.json) | `Screen` separates draft weights from independent retention. A smaller packet has no established strength advantage. |
| [Teachers](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/checkers/combined/trust/peers/README.md), [confirmation](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/checkers/combined/trust/peers/confirmation/results/scores.json), [strong recipient](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/checkers/combined/trust/peers/strong/results/scores.json) | `Publish` validates both explicit fallback and switch recommendations. Measure against each recipient's own fallback. A strong recipient saw little extra benefit. |
| [Population](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/checkers/combined/trust/peers/population/README.md), [inheritance](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/checkers/combined/trust/peers/population/generations/README.md) | Distinguish access to advice from teacher choice. Compare against identical search with advice disabled. Search reproduced the high score. |
| [Whole games](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/checkers/combined/trust/peers/population/generations/matchwins/README.md) | `Pairs.Nominate` screens one rule. `Adopt` requires fresh validation of the complete packet against both opponents. All ten rounds kept the founder. |
| [Chess](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/chess/README.md), [selective](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/chess/graph/README.md), [full width](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/chess/deeper/README.md), [endgames](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/chess/endgames/README.md) | Measure visits and completed depth separately. A ply is one side's turn. Deeper search can reveal mate without changing the first move. |
| [Pacing](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/chess/adaptive/README.md), [carry-over](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/chess/adaptive/bank/README.md), [defense](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/chess/adaptive/bank/defense/README.md), [routing](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/chess/adaptive/bank/defense/gate/README.md) | Enforce a hard cap independently of the admission forecast. Keep simple pacing as the low-cost control. Fewer calls alone do not establish stronger play. |
| [Seven turns](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/chess/adaptive/bank/defense/gate/research/README.md), [replication](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/chess/adaptive/bank/defense/gate/research/discovery/README.md) | `Evaluate` requires adequate support and positive lower bounds in every required contrast. Both explanations remained unresolved. No pause is enabled. |
| [Pooling](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/transfer/README.md), [council](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/transfer/council/README.md) | Pooling hurt both specialists. Mandatory advice helped chess and hurt checkers. Evaluate paired effects by domain. |
| [Selective advice](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/transfer/autonomy/README.md), [single branch](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/transfer/imagination/README.md) | Selective consultation beat unconditional advice. Learned expansion lacked clear gains over the lottery. Keep the incumbent over the unconfirmed branch policy. |

The [direct matches](../../experiments/latent-coordination/cogito/memory/elora/shared/learned/transfer/autonomy/evidence/duel.json) give a useful reference
for fixed-depth trials. Three plies plus up to two forcing plies scored
67.425% in chess and 53.05% in checkers against four plies, with fewer visits
in each game family. Each panel had 2,000 games. These are point scores with
draws and stops worth half. Counting all stops as losses brings chess to
64.475%. The generic Go search has separate minimax correctness tests. Those
historical scores belong to the original engines.

## Verification

From this directory run `CGO_ENABLED=0 go test -count=1 ./...`. The tests
read the saved study files and fail if required inputs are missing. The full
suite replays all 1,024 routed chess games, 190,523 iteration checks, 14,700
rule nominations and all ten adoption decisions. It checks both frozen teacher
packets against validation rows, reconstructs both trust tables, and compares
peer and extension frequencies on 12,575 calibration rows. The selector
rounds the product before subtraction to preserve ties across architectures.
The [control tests](controls_test.go) reuse recorded intervals. Callers must
design the panels and calculate appropriate paired intervals before using
`Evaluate`.

[policy.fari](policy.fari) owns the discrete gates. Go supplies floating-point
comparisons, tree traversal, the ledger and search. Calibrated thresholds apply
only to the original protocols. Regenerate and check the shipped pure Go rules
with the Fari 4 compiler.

```sh
faric go -package rules policy.fari > internal/rules/policy_gen.go
faric go -package rules policy.fari | cmp - internal/rules/policy_gen.go
```
