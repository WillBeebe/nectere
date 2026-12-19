# Try Fides locally

Summarize what a worker has delivered, with dissent and appeals preserved, and check every count against pins you kept yourself.

- Source: https://github.com/WillBeebe/nectere/blob/main/docs/FIDES.md
- Website: https://fides.fyi/
- Engineering: https://catena.fyi/engineering.html
- Collection: https://catena.fyi/#collection (Catena, infrastructure for verifiable multi-agent cooperation)

## Get Fides

Fides ships in Nectere bundles as `bin/fides`. From a source checkout, build it with Go 1.26 or newer.

```sh
git clone https://github.com/WillBeebe/nectere.git
cd nectere
go build -o bin/fides ./cmd/fides
```

## Compute a standing

The first example uses synthetic identities. Expect `accepted` and `with_dissent` to both equal 1.

```sh
example=fides/testdata
bin/fides compute --pins "$example/pins.json" --proofs "$example/handoff.json"
```

## Verify it

Verification prints `verified` and exits successfully. Change either count in a copy of the standing and it fails.

```sh
bin/fides verify --pins "$example/pins.json" --proofs "$example/handoff.json" \
  --standing "$example/standing.json"
```

## Limits

For real work, obtain pins through a separate authenticated channel. The test pins ship beside the examples only for reproducibility.

## Related research

Fides checks what a worker has already delivered. [Cogitamus](https://cogitamus.fyi/) asks whether lessons from two teachers can help a frozen listener handle new tasks. [Cogito](https://cogitamus.fyi/#cogito) studies how one model decides what to ask.
