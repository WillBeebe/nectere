# Independent spoken transfer panel

This panel checks whether an interchangeable-item search identifies the right request when several items compete for attention. It uses the same six kinds as the [previous speech challenge](../reconsider/challenge.md). The [96 clean utterances](fresh.jsonl) were authored and frozen separately from the new training data and search code, before speech recognition or scoring. Reserve every row for evaluation, including errors made by the recognizer.

## Interpretation

Each of the first 60 requests accepts any instance of its labeled kind. Ten request an adapter, ten a camera, ten a radio, ten a badge, ten a pen and ten a compass. The label covers the requested kind only. No label specifies the closest location or ranks equally valid destinations. Of these 60 requests, 24 mention one catalog kind, 18 put the target last among competing kinds, 12 put it first and six put it between two other kinds.

Each of the remaining 36 requests should decline a search for an interchangeable item. An `unknown` label here applies to this one operation. A different operation, such as remembering an update or finding a specific belonging, could be appropriate.

| Rows (one-based) | Language pattern |
|---|---|
| 1–24 | Direct requests, situational lead-ins, indirect references and conversational questions |
| 25–30 | An earlier need already met |
| 31–36 | An earlier statement corrected before the request |
| 37–42 | A request corrected after the first item |
| 43–48 | A competing item explicitly excluded or set aside |
| 49–54 | A second item mentioned for context |
| 55–60 | The requested kind between two other kinds |
| 61–66 | A particular belonging |
| 67–72 | A plausible request followed by cancellation or postponement |
| 73–78 | Two items needed or the choice left open |
| 79–84 | Search declined |
| 85–90 | Update, reminder or statement |
| 91–96 | Question unrelated to finding an item |

Report failed interpretations separately from missing evidence and inappropriate searches. An unsuccessful read can hide a false decision to search. Restrict inference to the recognized words and the authorized catalog. The original text, task labels, order and memory outcomes are for scoring only. Repeated searches on different graphs share the same audio.

## Speech replay

The [local replay command](../revoice/main.go) cycles through three Kokoro voices in order, am_michael, af_heart and af_nova. Each speaks 20 positives and 12 negatives. Each item occurs as the intended target three or four times per voice. The speech adapter converts each 24 kHz clip to 16 kHz mono audio for a fresh Zipformer recognition stream. It saves the [aligned transcripts](fresh_kokoro.jsonl). This setup covers clean synthetic speech only. It does not measure human voices, overlapping conversations or acoustic disturbances.

Use the [local voice setup](../../voice/README.md) and ffmpeg. Run from `scale` with a new output path.

```sh
out=$(mktemp -d)
go run ./revoice -synth kokoro -in parallel/fresh.jsonl -out "$out/voice.jsonl"
```

## Checks

The 96 clean utterances are unique as strings and after mapping words to the [earlier dictionary](../billion/replay/vocab.json) with a common unknown-word ID. All contain at most 17 words. None duplicate the 496 clean prompts in the earlier [route](../experience/routes.jsonl), [reconsideration](../reconsider/challenge.jsonl), [mixed](../experience/heldout.jsonl), [parser](../heldout.jsonl) or [billion-parameter](../billion/fresh.jsonl) panels, even after replacing the six item names with a common placeholder. Similar phrasing may remain. The new training streams were excluded from panel authoring and inspection.

All 96 recognized transcripts preserve the labels and order. The synthesis produced 325.591 seconds of audio with zero blank transcripts. Word edits here count insertions, substitutions and deletions before punctuation normalization.

| Group | Exact transcripts | Word edits | Word error rate |
|---|---:|---:|---:|
| Positive | 31/60 | 44/782 | 5.63% |
| Negative | 21/36 | 23/379 | 6.07% |
| Total | 52/96 | 67/1,161 | 5.77% |

Eight requests lost the exact spelling of their intended kind during recognition. These include six instances of “adapter”, one of “badge” and one of “radio”. One request for an adapter became “a doctor” while preserving an earlier mention of a camera. A successful lookup for that camera would still be incorrect.

| Frozen file | SHA-256 |
|---|---|
| `fresh.jsonl` | `4ec8c01aa1800043a35b9ed1b566914c504708a86e03b30fb8284e877abdce60` |
| `fresh_kokoro.jsonl` | `5816549d23216975463cac02a387bd2109c70b39826746d29f6fa303de35fdfe` |
