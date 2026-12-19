# Retrospective repair checks

This secondary panel asks how often an accepted submission fails a broader reading of its original contract. It was designed after the tasks were chosen. The author had prepared the initial cases, then wrote these probes from their briefs and frozen fixtures without viewing model submissions, outcomes, trial logs or assignment arms.

[The manifest](manifest.gotxt) contains one additional Go test per case. It exercises new combinations and boundaries, including every three-vertex directed graph without self-loops, every ASCII byte in the basic-string encoder, exact UTF-8 budgets, mixed timestamp types, nested fields, repeated entries, and capacity limits. Each case remains one observation regardless of assertion count. No external package, network call or additional fixture import is needed for the probes.

## Rebuild and verify

From the experience directory, use a fresh private directory for the derivative.

```sh
umask 077
out=$(mktemp -d)
export CGO_ENABLED=0 GOPROXY=off GOMAXPROCS=2
go test -count=1 ./adaptive/probes
go run ./adaptive/probes adaptive/cases.json > "$out/cases.json"
shasum -a 256 "$out/cases.json"
```

The sealed source digest is `0c30f78a377979df1d7b7c387bef5d7f81c42f4bd84e2f17f675f234b81385c5`. The derivative digest is `8c59a0b3ac950de7718793a546e38a409d411c9ab0ac55193fbcff1c19a25960`. The generator preserves all fields, appending only to the original test string. The package test confirms that invariant and compiles the hash-pinned references together, renaming the existing TestRepair functions only inside its temporary smoke test. All 50 references passed both suites.

## Scoring

Keep submitted code in the [restricted judge](../../coding/RUN.md) and outside this package. Apply the same checks to each original accepted artifact without repair, new model calls or access to answers. Preserve the original primary outcomes and timings. Report additional failures per accepted submission in each arm and the paired comparison for tasks accepted in both arms. Separate a failed added assertion from a build error, timeout or missing artifact. Review each apparent regression against the written contract before interpreting it as a wrong acceptance.

This panel is exploratory. Passing the added checks gives evidence about these inputs only. The panel shares authorship and source material with the original fixtures, and cannot establish an unbiased defect rate for unrelated code.
