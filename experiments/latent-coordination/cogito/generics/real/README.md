# Field lookup on tracked Go declarations

[real.py](real.py) supplies 2,000 distinct questions about exported Go fields from Nectere commit `04c1a8e82d6a026d52f98abc4bd9c3748a794dc5`. No working-tree source, runtime records, field values, private declarations or user data enter the [snapshot](snapshot.json). Exported names include those in Go's import-restricted `internal` packages. The domain tag `go_public_api` refers to exported symbols.

One real path is `lifecycle.TaskAnchorCommand.Observed.Version.Generation`. The field types in order are `lifecycle.TaskAnchorObservation`, `lifecycle.TaskVersion` and `uint64`. On the first board that question starts at 21205, follows 32931, 47148 and 35304, and ends at 63439.

| Path length | Present | Last edge absent |
|---:|---:|---:|
| 1 | 340 | 340 |
| 2 | 340 | 340 |
| 3 | 320 | 320 |

## Evaluation contract

Each case from `cases()` contains `domain`, `kind`, `rows`, `key`, `path` and `expected`. Present **only** rows, key and path to the system under test. A row is a triple of unsigned 16-bit integers in **(relation, key, value)** order. Zero is a valid identifier. A missing edge returns Python `None`. At every step, use the preceding value as the new key.

Four boards each have 500 entries and 500 queries, with 1,557 distinct source facts in total. Source facts can overlap across boards. Each board uses a separate deterministic recoding of field names and type names. Row order and query order are shuffled separately from the answer calculation. The snapshot contains human-readable facts and questions. No numeric expected answers are stored. The evaluator derives them from names at iteration time. Missing cases retain a successful question's start and prefix and change the last relation to a field present elsewhere on that board but absent on the terminal subject across the full extracted source.

This tests **exact lookup of fixed structural links**. It does not require interpreting Go text, inferring runtime behavior or learning the meaning of a field. Multiple questions share the same board, so they are correlated. Treat the corpus as evaluation data and keep it out of training.

## Scope and checks

[freeze.py](freeze.py) reads only tracked, regular, non-test Go files outside testdata under codex, exthelper, fari, fides, internal and runtime. The [Go parser](extract.go) skips package main and collects explicitly named, exported fields on exported named structs. It preserves pointers, slices and simple maps as types. Exported identifiers are qualified by import path using explicit aliases or the import basename. This is a syntactic interpretation. There is no full build, package loading, promoted field resolution, alias expansion, build tag filtering, generic instantiation or pointer dereference. Out of 12,204 named fields, 12,048 had supported type spellings. The full eligible graph has 2,856 two-hop and 678 three-hop paths. Unsupported declarations remain reserved when checking for absence.

Run from this directory in a checkout containing the pinned commit.

```sh
GOPROXY=off GOWORK=off GOTOOLCHAIN=local go vet -mod=readonly extract.go
python3 -B -m unittest -v test_real.py
```

Both tests passed. The first reproduced the snapshot exactly and checked every path against the complete extracted source before sampling. The second checked the integer cases independently by scanning the rows in reverse order, including cardinality, range, duplicate keys and absence. To regenerate explicitly run `python3 -B freeze.py`. It uses only Git, Python standard library and the installed Go parser. Expected SHA-256 is `9b2fd8006bf128d324cdefdbe694d765adfccb7a5a50c96a1bfb387d49de7103`.
