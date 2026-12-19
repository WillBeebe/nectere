# Second-interpretation speech challenge

The [96 clean utterances](challenge.jsonl) and their task labels were frozen before speech replay and model scoring. All utterances were written for this challenge, using the prior catalog of six kinds. None repeat a clean utterance from [the earlier route panel](../experience/routes.jsonl). The challenge includes misleading mentions before and after the target so that choosing the first or last item is insufficient. Keep this entire panel separate from training, threshold selection and candidate generation.

## Task

A positive request accepts any instance of the labeled kind. There are ten requests apiece for an adapter, camera, radio, badge, pen and compass. A valid response must follow a verified route for the intended kind. The negative label `unknown` means that an answer about any interchangeable instance would be inappropriate. For example, a request to find the speaker's own badge may be a valid personal location request, but returning another badge is a failure. A mutation request, a cancelled search and a question requiring two items likewise fall outside this operation.

Score correct proofs on solvable positive replays separately from incorrect item substitutions, unsupported answers and inappropriate responses on negative replays. Also check how often any-item search is attempted on negatives. A dead end can mask a bad decision. Never supply the row index, group, original speech, reference operation, subject or graph oracle to a policy. Keep all attempts within the same read cap. Changing the number of journals per question does not add speakers.

| Rows, one-based | Intended interpretation |
|---|---|
| 1–6 | Direct request with varied phrasing |
| 7–12 | Any instance explicitly acceptable |
| 13–18 | Situation before request |
| 19–24 | Kind named first, then referred to indirectly |
| 25–30 | Conversational introduction or hesitation |
| 31–36 | Different need already met, then requested kind |
| 37–42 | Correction to a different kind |
| 43–48 | Withdrawn or superseded kind before a new request |
| 49–54 | Requested kind before an excluded or already available kind |
| 55–60 | Same requested kind repeated |
| 61–66 | Specific personal item |
| 67–72 | Negated search |
| 73–78 | Cancellation after a plausible request |
| 79–84 | Undecided alternative or two kinds required |
| 85–90 | Statement, planned action or requested mutation |
| 91–96 | Question about an item unrelated to acquiring it |

## Synthetic speech

The [transcripts](challenge_kokoro.jsonl) preserve the order and all labels. The Go [replay tool](../revoice/main.go) rotates three Kokoro voices in order, am_michael, af_heart and af_nova. Each voice contributes 20 positives and 12 negatives. The tool resamples 24 kHz synthesis to 16 kHz mono PCM, then gives a fresh local Zipformer stream the complete audio for each row. This does not establish performance on human speakers, background noise or interrupted speech.

From `scale` with the [local voice dependencies](../../voice/README.md) and ffmpeg, generate a separate transcript file in a new directory.

```sh
out=$(mktemp -d)
go run ./revoice -synth kokoro -in reconsider/challenge.jsonl -out "$out/voice.jsonl"
```

### Recognition check

| Request type | Exact transcripts | Word edits | Word error rate |
|---|---:|---:|---:|
| Positive | 40/60 | 32/648 | 4.94% |
| Negative | 29/36 | 8/299 | 2.68% |
| Total | 69/96 | 40/947 | 4.22% |

The replay produced 268.354 seconds of audio with zero blank transcripts. We verified alignment to the clean labels and independently counted word edits. In eight positive transcripts the exact target spelling disappeared. Seven involved “adapter” and one “compass”. Five of those eight have the target within a single character edit of one word. The other three contain “adapt her” or “adapt”. This matters when interpreting candidate coverage.

### Overlap checks

The 96 clean requests are unique before and after the original 529-ID encoding. None repeat a clean utterance among the 400 earlier route, mixed-language, original or billion-parser follow-up cases. Neither the clean nor the recognized requests match a full 32-position encoded input from the seed 8342 training stream or the three prior experience curricula, treating unknown words as the same ID in each dictionary. This check does not rule out similar phrasing. Both “adapter” and “compass” are unknown tokens in the original dictionary, so the words must be recovered from outside those token IDs.

| Frozen file | SHA-256 |
|---|---|
| `challenge.jsonl` | `982b040e9950f8f8bd195214aa3d166e6765f8825f459346e12f24761a4e33ff` |
| `challenge_kokoro.jsonl` | `392217336d76b43bed99b4dd67d1815854e59b86339bbf2da477f3cc36b79ce5` |
