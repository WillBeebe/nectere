# Three listeners, one changing transcript

Use one `roundtable.New()` per research session. Send `React` the entire best transcript so far and the chosen listeners in order. Pass `commit=false` for provisional results. A final `commit=true` replaces the selected conversations together. Stop a cancelled turn by discarding its partial output. Call `Reset` to clear all three. A panel does no disk I/O and has no access to the personal memory files.

Atlas, Lumen and Nova share a [frozen intent classifier](../../../../../cogitamus/meaning/README.md). Each runs its own [Go and Fari recall operations](../../../../../cogitamus/recall/dialogue.go) in parallel. Differences reflect their separate experiences. Unsupported requests get an explicit uncertainty reply. The panel never starts a general language decoder. A preview can show a proposed save while its count still reflects the committed bank. A score describes intent classification only, with zero when no score is available.

Try telling Atlas and Lumen “My keys are in the green bag.” Tell Atlas alone “Actually the bag is in the car.” Ask all three “Where are my keys?” Atlas can trace the full path, Lumen can cite the bag and Nova should abstain.

## Measurement

From this directory, run

```sh
go test -race -mod=readonly -count=3 .
CGO_ENABLED=0 GOMAXPROCS=6 go test -mod=readonly -run '^$' -bench=. -benchtime=1000x .
```

One local Apple M4 run averaged 32.6 microseconds for all three listeners together over 1,000 repeated provisional queries of a two-link path. This includes the panel call and worker scheduling. Per-listener `us` timings cover local snapshot and reaction work. Both measurements exclude speech recognition, transport, the browser and voice synthesis. The benchmark reuses one sentence and small graphs. It cannot establish end-to-end speech latency or accuracy on a new conversation.
