# Revocable speech decisions

[Turn](turn.go) extracts the offline two-number turn policy from the
[streaming study](../../experiments/latent-coordination/cogito/audio/stream.py).
It uses a recognizer's changing transcript. Speech recognition, routing,
synthesis and playback remain external.

1. Create one `New(waitMS)` listener per utterance. Use a whole number of
   20 ms frames from 20 to 1,600 ms. Only 240, 480 and 800 ms were studied.
2. Call `Advance` with 320 samples of signed 16-bit mono PCM at 16 kHz and
   the current full hypothesis, even when it has not changed. An RMS below
   140 counts as quiet. Active audio resets silence. Changing text does not.
3. Treat `Status.Provisional` as revocable. Discard any prepared response
   when `Complete` becomes false or the pair changes. The grammar permits
   two numbers from one to seven and one “no make that” correction.
4. When `Ended` becomes true, finalize the recognizer and call `Finish`
   with its final text exactly once. Act only on a complete final pair.
   Request a repeat on incomplete input. The [Fari rule](policy.fari)
   chooses the endpoint using the current completeness and accumulated
   silence. Incomplete requests may wait up to 1,600 ms.

## What the archive can reproduce

The [warm log](../../experiments/latent-coordination/cogito/audio/warm/results.json)
contains 30 transcript traces from ten synthetic requests. The tests parse
each hypothesis and final text, check saved routes against the original
scoring oracle, and recompute stability and grades using recorded endpoints.
A correct pair delivered before speech ended counts as premature.

| Quiet requirement | Exact pairs delivered after speech | Early endings | Replayed late correction endpoint |
| --- | --- | --- | --- |
| 240 ms | 6 / 10 | 4 | 3,020 ms |
| 480 ms | 8 / 10 | 2 | 3,260 ms |
| 800 ms | 10 / 10 | 0 | 5,680 ms |

Only the [late correction recording](../../experiments/latent-coordination/cogito/audio/warm/late-fix.wav)
retains the input PCM. The replay verifies its hash, omits the recorded reply,
pads with silence and supplies the saved hypotheses as they arrived. All three
endpoint decisions match. The remaining 27 traces lack per-frame audio or
silence measurements. Their timing cannot be independently replayed. The
suite makes no new recognition, latency or optimal-wait claims.

Run `CGO_ENABLED=0 go test -count=1 ./...` from this directory. The tests
also exercise synthetic pauses, invalidations, late confirmations, timeout,
the RMS threshold and all 12,960 combinations of complete or incomplete input,
allowed frame delays and accumulated silence. Regenerate the checked-in Go
boundary with Fari 4 and verify the output.

```sh
faric go -package rules policy.fari > internal/rules/policy_gen.go
faric go -package rules policy.fari | cmp - internal/rules/policy_gen.go
```
