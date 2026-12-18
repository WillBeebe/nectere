# Cogitamus lesson replay

Run from this directory with the repository's Go dependencies cached.

```sh
export GOPROXY=off
go test -race -mod=readonly .
go vet -mod=readonly .
printf '%s\n' '{"id":0,"lessons":[[0,0,0],[7,7,2],[3,2,1],[4,6,2]]}' | go run -mod=readonly .
```

Supply one JSON object per line with an integer `id` and four ordered `[x,y,label]` triples. Coordinates are integers from 0 to 7 and labels from 0 to 2. Each accepted row returns the same schema with only the ID and the four recovered triples. Keep the ID outside the student's features. On error the adapter exits nonzero and stops before printing the offending row. Discard partial batches.

Teacher A signs the first two `teach` frames. B signs the last two on a separate circuit to the same listener. Each invocation creates three disposable Nexum identities. Fresh Fari v1 streams bind the teacher, listener, vocabulary digest, row number, ID and teacher slot. The adapter checks each opened frame's sender, sequence, kind, reference, frame ID, payload and matching history roots. It writes no keys or frame metadata.

This is local in-memory replay with plaintext token triples. It verifies delivery. The evaluator still has to check the examples, enforce the split and measure teaching quality. No network or persistent model update is involved.
