# Persistent graph for the Elora recall experiment

The adapter stores a synthetic world's edges in a private FARI timeline. It accepts integer IDs and never receives the question text, answer alternatives or key. Queries deliver evidence for a separate reader. Each source has one current outgoing edge. The Go implementation uses the sibling FARI wire module, tested at revision `5d8c881e39a20bc184ad226a15b69835c456f94f`.

## Build and test

From the Nectere repository root with the FARI checkout adjacent to it, run the following commands. The program deliberately builds from a named file against FARI without adding dependencies to Nectere.

```sh
src="$PWD/experiments/latent-coordination/cogito/memory/elora/graph"
out=$(mktemp -d)
(
    cd ../fari/wire || exit 1
    export GOWORK=off GOPROXY=off CGO_ENABLED=0
    go build -mod=readonly -trimpath -o "$out/graph" "$src/main.go" &&
    GOOS=linux GOARCH=amd64 go build -mod=readonly -trimpath -o "$out/graph-linux" "$src/main.go"
)
python3 -B "$src/smoke.py" "$out/graph"
```

[The smoke test](smoke.py) runs on temporary fixtures. It covers reassignments, deletion, duplicate roots, depth limits, cycles, reintroduction after compaction, an all-deleted timeline, cross-block updates, reopen and corrupted data. A local Mac check reduced 131,080 generated events to 49,155 live edges and 1,624,241 bytes to 658,202 bytes. It checked all 65,540 keys after reopening. This is a deliberately repetitive fixture, so its compression ratio is specific to that workload.

## Protocol

Start the process with one private directory argument. Keep its stdin open for successive commands. Each JSON line generates one JSON line on stdout. EOF closes the reader. Reopen the same directory in a new process to test recovery.

```sh
"$out/graph" "$out/world" <<'END'
{"op":"append","edges":[[1,2],[2,3],[2,4],[7,8],[7,0]]}
{"op":"get","ids":[1,7,99],"depth":3}
{"op":"compact"}
END
printf '%s\n' '{"op":"get","ids":[1,7,99],"depth":3}' | "$out/graph" "$out/world"
```

- `append` stores each pair as the FARI observation and decision. The timestamp is a logical sequence within this version of the file. Confidence is 1. IDs range from 1 to 99,999,999. Destination zero retracts an edge. Writes use `AppendIndexedV1` in blocks of at most 65,536 events and pages of 32. A successful reply follows durable writes and a fresh index snapshot. A failed multi-block write could commit a prefix. Discard that experiment run if the adapter reports an error.
- `get` follows `Window.Latest` up to the requested hop count per root, between zero and 1,024. It emits each edge once in first visit order. Missing keys end the path. A tombstone emits the pair ending in zero and stops. The example returns `[[1,2],[2,4],[7,0]]` before compaction and `[[1,2],[2,4]]` afterwards.
- `compact` reads all retained events and writes only the latest nondeleted edge per source, in original commit order. It verifies a separate FARI file, atomically renames it over `graph.ftm`, then syncs the directory. The old history and deletion markers are deliberately discarded. Treat deleted and absent keys identically for answer scoring. Compaction starts a new chain and may reuse logical timestamps. Use only the disposable experiment graph. The process takes a directory lock for its lifetime. Other programs must leave the directory alone.

A response contains `head` (timeline digest), `rows` (stored events), `bytes` (timeline file length), `edges` (an array for reads) and `ns` for the operation after parsing and before encoding. For reads this includes graph traversal and deduplication. The first response adds `open_ns` covering directory setup, locking and index opening. Process launch, pipes, JSON conversion, prompt assembly and GPU inference are outside those timings. Index opening verifies the chain and retains indexed frame data in host memory. Queries decode the required pages. File bytes do not measure resident RAM or model context.

This adapter caps history at 1,048,576 events to prevent silent eviction of still-current keys. Compact before reaching the limit or partition independent worlds. A hash chain identifies content and detects corruption. It provides no author authentication here.
