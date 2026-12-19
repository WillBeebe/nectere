# Consilium

Two coordinator-only Nectere swarms deliberate in one process. They have distinct graph identities, separate boards and one dedicated in-memory Comlink call. Both run deterministic Go and Fari policy experts. This experiment makes no model requests and leaves the default planner and live mesh unchanged.

The memory coordinator proposes an archive order and a candidate outside the archive. The discovery coordinator challenges a plan that starts with the last established peer after confidence ran out. It returns the proposed discovery and a challenge bit. The memory coordinator can rotate the archive to a distinct former contact. A group-local gate chooses recall or discovery, then checks that the reply and final route match the current offer. A retained contact needs no discussion. The [exchange](../../internal/consilium/pair.go) checks each local Fari board receipt and binds the round trip to the swarm IDs and turn. The reader also checks group, practice tick, offer, reply and selected peer. Keep one owner per reader. Only a subsequent successful practice call can advance the evidence.

Run from a development checkout with Go 1.26 or later.

```sh
go run ./experiments/consilium
go test -race ./internal/consilium ./experiments/consilium
go test -run '^$' -bench BenchmarkDiscussion -benchtime=150x -benchmem ./internal/consilium
```

The [120-window fixture](trace.json) chooses three legal peers from the start of a seeded discovery order, then switches among them. Only group zero sends its open searches to the two swarms. All other groups use the equivalent local rules. Both trial arms process the complete frame with exactly one question for each of its two eligible groups. The reported 120 questions and matches cover group zero only. There were nine exchanges and four changed recommendations. At tick 49 a challenge redirected peer 84 to peer 16. The pair matched 77 times against 75 for the solo policy. This scripted example verifies delivery and changing decisions. It favors the discovery order by construction.

A local 150-turn microbenchmark on Apple M4 measured about 8.42 ms and 429 KB allocated per two-swarm turn. The direct offer, counter and agreement took about 97 ns with no allocation. These are single-run averages for a cold search with no updates. The full runtime path includes two journaled posts, transport and route validation. Allocated bytes are cumulative work per operation, independent of retained memory. Reserve the exchange for decisions worth auditing.

## Did collaboration improve detection?

[Memoria's separate simulation](https://github.com/WillBeebe/memoria/blob/3cef88b488bcf5f33f4fba8182510cbd6d1489ed/neighborhood/partners/balance.md) runs the same decisions directly without board I/O. In eight networks of 128 groups, the responsive solo reader detected 5,965 of 12,800 injected incidents, the council 5,891 and fixed spacing 5,864. All three had zero ordinary root alerts in this sample. The extra specialist did not improve on responsive solo. This is a hard choice between hand-authored proposals with learned local pacing. General language-model collaboration and live scheduling remain untested.
