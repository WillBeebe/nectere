# Visual Memoria transfer

## Study design

Create five independent synthetic histories, each with six observations
and ten held-out questions. Each observation contains three 640 × 360
camera frames with three colored object illustrations. Some prompts
select the object relative to another visible object. Others select
the one item that moves across the three frames. Repeated focus objects
change color and position. The generator fixes the complete fixture,
including expected observation attributes, probe answers and exact image
hashes before calling either model.

Use the comparison demo's Qwen3-VL 2B Instruct and GPT-6 Luna vision adapters
concurrently, with the same focus prompts and response schema. Neither
observer receives the probe questions or fixture labels. Keep five
separate histories per model. Use the existing Memoria scene vocabulary
and its four coded attributes (object, color, final position and action).
Preserve an unknown slot for failed enrollment in the transferred
history, so a failure cannot shift later observation numbers. Freeze and
reopen each resulting memory before the held-out calls.

Ask a fresh Qwen3-VL 2B Instruct reader the same 50 questions under each
of four conditions. The question and at most six compact records form
one stateless request. The image bytes, producer answers, producer
identity, previous questions, grades and model history are absent.

- Qwen-produced records.
- Luna-produced records.
- Perfect records from the generated fixture, to distinguish perception
  errors from failures to reason over the stored facts.
- Empty memory, to measure guesses and correct abstention.

The reader uses temperature zero and seed 17, with a short structured
answer and up to two observation citations. Rotate the order of the
four arms. The probe mix for each history is four direct facts, two
lookups of the first or latest occurrence of an object, three joins
across two observations and one missing object. Grade answers and
required source sets separately. Count failed calls and retain them
in the denominator. No inference retries or feedback on held-out
answers. Record all pairwise Qwen-memory and Luna-memory outcomes.

The illustrations are deliberately controlled and share object
silhouettes and colors. This small correlated dataset checks transfer
of typed observations. It does not establish natural camera, general
language intelligence, or long-context performance. No image or
speech from the user's live demo is used. The synthetic study exercises
the same model and memory code as the camera demo, directly on the
receiver, without a camera connection or modifications to its running
session.

## Replay

Open the [recorded report](testdata/visual-memory-transfer/report.html)
locally to inspect the original and both follow-ups. To check all three
archives from the Nectere root without calling any models, run:

```sh
study=testdata/visual-memory-transfer
NECTERE_TRANSFER_REPLAY="$study" NECTERE_TRANSFER_REVIEW_REPLAY="$study" \
  go test -count=1 -v -run '^(TestTransferReplay|TestLunaJoinReplay|TestReviewTransferReplay)$' ./cmd/nectere-live
for followup in horizontal review; do
  NECTERE_TRANSFER_REPLAY="$study/$followup" \
    go test -count=1 -v -run '^TestTransferReplay$' ./cmd/nectere-live
done
```

Go runs these tests from the package directory. For a new collection,
choose an unused absolute output path outside the recorded archives:

```sh
NECTERE_TRANSFER_OUT=/absolute/path/to/new-study \
  go test -timeout 25m -count=1 -v -run '^TestVisualMemoryTransfer$' ./cmd/nectere-live
```

The collection requires the local Qwen model and an authenticated Luna
client, as in the camera comparison. To reconstruct memory, verify the
recorded request and image hashes, recompute grades and build the
interactive report without invoking either model:

```sh
NECTERE_TRANSFER_REPLAY=/absolute/path/to/completed-study \
  go test -count=1 -v -run '^(TestTransferReplay|TestRenderTransferReport)$' ./cmd/nectere-live
```

The report includes every scene, stored estimate, probe and reader reply.

### Matched join readers and position clarification

The secondary comparison asks Luna the same 15 two-observation questions
with each of the frozen Qwen, Luna and perfect memories. It uses three
concurrent independent calls at a time. This compares reader capability
at a constant memory while the primary test compares memory at a
constant reader. The Luna reader uses the same records, instructions
and structured answer, with the Codex client wrapper.

After the original grades were sealed, inspection showed a confound.
The moving objects occupy a lower row, so "bottom" is a defensible
location even when the fixture specifically grades horizontal position.
The follow-up clarifies left, center or right for the ten moving
observations, with identical frames and all prior probe questions
unchanged. Both producers receive the same clarification. Reuse their
unmodified twenty still-observation estimates. Collect fresh Qwen
answers for both updated memories and reuse the unchanged oracle and
empty-memory receipts. Report this as a matched exploratory replication
of the primary results. The five yes/no questions all expect "no";
the empty-memory control and citation scoring retain those cases.

### Independent Memoria Cogitos

Give each of a fresh Qwen and a fresh Luna reviewer the original Qwen
verbal description and proposed four-field estimate from every
observation. Neither sees images, reference labels, prior reviews or
held-out questions. Use the same review instructions for both providers.
Prefer the horizontal component when both axes are mentioned. Interpret
movement across frames as action. Preserve the prior code if the
description omits that attribute. On review failure retain the original
estimate. Rebuild both memories and ask fresh Qwen the same held-out
questions. The unchanged perfect and empty receipts are shared controls.

## Recorded results

| Original producer | Object / 30 | Color / 30 | Position / 30 | Action / 30 | All four / 30 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Qwen | 27 | 29 | 20 | 21 | 14 |
| Luna | 29 | 30 | 30 | 28 | 27 |

| Fresh Qwen reader | Exact / 50 | Both cited or single citation as required / 50 | Joins / 15 |
| --- | ---: | ---: | ---: |
| Qwen memory | 16 | 12 | 3 |
| Luna memory | 22 | 18 | 7 |
| Perfect memory | 23 | 16 | 7 |
| Empty memory | 5 | 5 | 0 |

Luna memory improved six paired answers and lost none. On the restricted
join panel, Qwen with Qwen, Luna and perfect memory scored 3, 7 and 7
correct. Luna with the same memories scored 12, 15 and 15. With Luna's
memory, Luna returned both required citations on 14 of the 15 joins.
The exact citation-set requirement is stricter than answer accuracy.

The horizontal clarification substantially reduced the original difference.
Qwen's all-four score rose from 14 to 24 and fresh Qwen recall rose from
16 to 20. Luna's all-four score became 25 and Qwen recall with that memory
was 21. Both achieved 30 correct horizontal positions. These are
correlated repeats of the original data, including twenty reused still
observations. Model sampling and wrapper differences also affect the
comparison. Rephrasing does not establish equal reasoning ability.

Text-only review of Qwen's original descriptions increased Qwen's
all-four estimates from 14 to 15 with a Qwen reviewer and 17 with a
Luna reviewer. But held-out recall was 14 and 16, respectively, versus
16 using the original memory. Luna proposed changes to ten records
and failed on four reviews, which retained the original estimates.
Qwen changed two records and all reviews completed. The stored-field
score counts the effective memory including fallbacks. The negative
transfer result is retained. A reviewer sharing the original description
cannot independently establish visual truth, and improved field counts
alone do not guarantee better downstream decisions.

The original, clarified and reviewed archives each include a frame
manifest, committed estimate list, reader request hashes, grades and
an HTML report. Replay all three with the commands above. For the
secondary Luna joins also run `TestLunaJoinReplay` with the original
archive. For the independent review input and output hashes, set
`NECTERE_TRANSFER_REVIEW_REPLAY` to the original archive and run
`TestReviewTransferReplay`. The reviewer replay also checks that
unavailable reviews retained the original codes.
