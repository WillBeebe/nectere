# One typed edge check for two result types

[follow.fari](follow.fari) is an executable Fari 4 contract. The neural model proposes a row index. The caller looks up that row in its trusted candidate list. The contract compares the requested key and relation with the corresponding row fields. A match returns `Some(target)`. A mismatch returns `None`. A separate `abstain` function handles an absent proposal.

The same pure `follow<K: Data, V: Data>` requires `Eq(K)` and has two explicit instantiations. `next_node` maps a `NodeId` key to an optional `NodeId`. `read_flag` maps a `FeatureId` to an optional `Bool`, preserving the distinction between `Some(false)` and `None`. A `RelationId` occupies two bytes just like the key types yet cannot replace either in typed source.

## Run

Keep [Fari bb336c0](https://github.com/WillBeebe/fari/tree/bb336c036a27a1791631fbb1663de865177ef310) alongside Nectere. This folder's local [Go module](go.mod) replaces the upstream dependency with that sibling's wire directory. From this folder with Go 1.26 or newer, run `./verify.sh`. No installation, network, repository edits or user credentials are required.

```sh
printf '%s\n' '[1,3,1,3,42]' '[1,3,1,2,42]' '[1,3]' | ./run.sh
```

The [adapter](main.go) reads one JSON array per line and emits respectively `42`, `null`, `null`. Use a single process for the entire dataset. Fields are unsigned integers 0 through 65,535. All IDs are encoded as two big-endian bytes.

| Input | Meaning |
|---|---|
| `[qkey,qrel,source,relation,target]` | Verify the proposal using `next_node`. |
| `[qkey,qrel]` | Abstain. |

Malformed data terminates with a nonzero exit. Ground truth is never an input. The host must validate row indices and resolve them before the call. A forged or ambiguous row with a matching source and relation can pass. The last [sample](cases.jsonl) deliberately demonstrates this. The check establishes one local edge match. It cannot establish provenance, detect an incorrect row value, prove the entire traversal, train a model or authorize an action. The compiler checks and independently rechecks the embedded source once per process. Every request runs in the Fari reference interpreter with simulated provenance.

## Checks

The [test suite](main_test.go) runs both bindings, rejects three malformed source variants with `F4-TYPE`, checks malformed JSON and performs an exhaustive five-field comparison over `{0,1,256,65535}`. All 1,024 comparisons matched, including 64 matching edges and 960 rejections. This grid exercises the contract independently of the learned model.
