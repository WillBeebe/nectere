# Forecasting the next independent disagreement

The [Go filter](forecast.go) exposes the frozen three-state model from the
[adaptive forgetting study](https://github.com/WillBeebe/cogitamus/blob/27a62edb73bed3eca4bf7ab7ec8d52874d553171/lab/talk/FORGETTING.md).
The [Fari 4 rule](policy.fari) suggests an optional check only above
500,000 millionths after at least one observation. A cold start stays off.
The exact threshold applies to `RiskPPM`. Use basis points only for reports.

## Using the forecast

Call `forgetting.Predict(prior)` with a chronological slice of independent
binary grades for one recurring source in one room. A disagreement is true.
The call is stateless and retains no references. It uses at most the last
16 checks, preserving the original horizon. Restarting from a sliding suffix
after 16 checks is a new extrapolation. Preserve the full observation ledger.

In a paired coding trial, a verified rejection on the first submission can
stand in for a disagreement. A verified first-pass acceptance contributes
false. An unresolved attempt supplies no grade. Freeze the history before
the wave. Never feed a partner's outcome into the other arm of that pair.
Keep sources, assignments and treatment histories identifiable for audit.
Do not count a forecast, a timeout or a model preference as an observation.

The trial can use `Predict(prior).Check` as an extra reason to request a
pre-submission check. Keep existing safeguards. A single early rejection
can request help, so record its incremental triggers. The forecast does
not authorize accepting code, overriding a reviewer or reversing an answer.
An arm combining several policies measures their joint effect.

## What transferred

The [frozen parameters](https://github.com/WillBeebe/cogitamus/blob/27a62edb73bed3eca4bf7ab7ec8d52874d553171/lab/talk/forgetting-dynamics.json)
were learned on 1,024 ordered sequences of 16 independent measurements
from simulated instruments. The transition model improved accuracy over a
four-check control when two teachers changed. A fixed-state model won on
stable histories. On unfamiliar rates, improved accuracy coincided with
a worse Brier score than the four-check control. The coding application
has no established probability calibration.

`FourBPS` uses a Beta(1,2) prior on the latest four grades. `AdaptiveBPS`
mixes the same prior over possible run lengths with a 10% restart chance.
These are controls. Neither determines `Check`.

## Reproduction

From this directory, run the offline checks.

```sh
CGO_ENABLED=0 go test -mod=readonly -count=1 ./...
CGO_ENABLED=0 go vet -mod=readonly ./...
faric go -package rules policy.fari | cmp - internal/rules/policy_gen.go
```

[Reference digests](testdata/reference.json) cover all 131,071 binary
prefixes of length zero through 16 for the learned model and 512 archived
pre-check forecasts from each control. The eight binary tapes contain only
the checks bought on the recorded schedule. The [reference extractor](testdata/reference.go)
verifies the input digests and imports the original study. To compare with
a checkout at the linked commit, set `ORIGINAL` to that directory and run

```sh
ref="$PWD/testdata/reference.go"
(cd "$ORIGINAL" && go run -mod=readonly "$ref") | cmp - testdata/reference.json
```
