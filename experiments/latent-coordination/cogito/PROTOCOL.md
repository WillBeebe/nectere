# Study 01 · Where to ask next

**Prospective evaluation protocol.** The [open teaching](lessons/README.md) and [patch](patch/README.md) pilots are development examples. Their generators, test items and outcomes are ineligible for confirmatory claims. Start at L0 in [work-orders.json](work-orders.json). Each job delivers its artifacts to a separate study directory. Paid rows are ceilings conditional on useful evidence. No training command is encoded in the work orders.

## 1. The primary outcome

After two teachers leave, a frozen listener must select patches for 16 new requests in an unfamiliar software environment. The teachers see disjoint historical behavior. They get two signed literal examples each. The listener has **one optional consultation for the entire environment** before any of the 16 requests is generated. It chooses among four calibration probes or declines. Does the resulting policy solve more hidden tests than the best fixed protocol given the same data and budget?

Score the fraction of the 16 selected patches that pass all assigned tests on their first attempt. Give each environment equal weight and each held-out family equal weight. A timeout, invalid proposal, missing result, abstention or fallback to another model scores zero for this standalone test. Report legitimate deferrals and false commitments separately. Use the same 16 requests across arms. Report the score before consultation as well as after it.

Use a separate **Cogito-only** track with one request, two possible questions, one answer at most and three patches. Its purpose is to locate the value of selecting the question independently from the value of applying the answer. Do not merge its rows with the collective outcome.

## 2. Construct the missing-information test

Design small sandboxed pure functions covering such behaviors as rounding × unit conversion, encoding × truncation, calendar boundaries × inclusivity, pagination × filtering and format version × optional fields. Generate candidate implementations from reviewed building blocks. Do not execute text returned by a model. A separate reference implementation supplies expected behavior on disjoint inputs. Check that at least one patch passes. Seal evaluator-only labels, outcomes, histories and private probes.

For the first new generator, use two separate conditions that can interact in one of four regions. Randomize the location and direction of the interaction. A past observation can suggest the location with imperfect reliability. One teacher sees cases near the first boundary, the other sees cases near the second. Both get a small number of noisy observations away from the boundaries. Vary whether a joint exception exists. Four public calibration probes cover different regions. No point including (7,7) should reveal every exception. Enumerate the expected value of each probe using **training data only** for the fixed decision policy.

- Build twins with identical public inputs and incompatible hidden requirements. Include some pairs with different useful probes, some with no exception and some where no permitted observation suffices. Record these strata before evaluation. Keep indistinguishable cases balanced. If every arm can solve them, audit for leakage.
- Remove the earlier coverage shortcut. On the patch task both fields must support plausible candidates under both replies. Counterbalance branch order, candidate index, role, identifiers, reply length and probe order. Vary which field matters through imperfect public cues. Include cases where asking yields no benefit.
- Hold out entire generator lineages, combinations and project templates. Keep every twin, paraphrase and derivative in one partition. Training uses at least 24 independently varied families. Development uses eight more. Target 16 new families × 32 environments × 16 requests for confirmation. Preserve a disjoint second panel for F1. Repeated constants and renamings count as one family. If the independent families are unavailable, publish descriptive results only.
- A separate evaluator holds the secret query seeds. Commit the environment manifest and seed digests before messaging. Record the four lesson digests, any question and its answer, freeze context, close the teachers' channels, then draw the 16 common requests. Clear all episode memory between environments. No timing channel, generator IDs, clock, answer keys or test traces in model inputs.

**Early rejection test.** Redact all informative cues on a balanced two-world pair. In deterministic replay, identical transcripts must produce the same choice and cannot pass both incompatible worlds. Independently exhaust all allowed observation branches on development data. If a cheap rule reaches the attainable ceiling, retain the rule. If no policy has room to gain five points, redesign locally before funding a superiority study.

## 3. The native interface

Implement the proposed Fari 4 resource and conversation rules as an experimental typed adapter on the existing v1 runtime. The [conversation design](../../../../fari/docs/fari4/05-conversation.md) is a source proposal. These pilots use v1 and do not establish Fari 4 compiler support.

| Stage | Neural choice | Runtime responsibility |
|---|---|---|
| Teach | Two references to permitted observations per teacher | Resolve references and sign two literal triples per teacher on separate circuits. Pad to a common envelope. |
| Consult | Choose one permitted field or stop | Bind the field to a peer's admitted offer, issue a which frame, verify the responding clarify cites the question and spends the one-use answer right. |
| Predict | Forecast future outcomes and rank branches | Keep predictions separate from established evidence. Charge every simulated branch to one inherited allowance. |
| Select | Point to an existing candidate or defer | Revalidate the proposal and evidence generation, render the reference on its own circuit and run the independent grader. No proposal authorizes an effect. |

Start with [wire](wire/main.go), [probe](probe/main.go), [framecheck](../framecheck/README.md) and the [signed streams](../../../fari/README.md). The next adapter must bind separate conversations to the same episode and pinned identities before combining their evidence. Reject stale context, altered payloads, repeated answers, cross-circuit references, invalid slots and missing dissent. A rejected action cannot advance state. One integrity failure suspends the affected arm. An observed count of zero failures is a test outcome, never a blanket security guarantee.

## 4. Competing models and controlled comparisons

| Arm | Purpose |
|---|---|
| Fixed | Strongest development policy among coverage, information gain from empirical tables, nearest compatible examples and a hand-written boundary rule. Include a privileged exact solver only as a ceiling. |
| Flat | Ordinary feed-forward ranker over canonical padded features. Use the same valid actions and exact executor as other arms. |
| Typed | Shared field and candidate encoders with an act head and reference head. Also try one joint action head with the same encoder. |
| Recurrent | Shared state transition predicts outcomes of up to four possible probes. Compare direct selection, all allowed branches, and a learned stop or keep decision. |
| Collective | Independently initialized teachers and frozen listener with temporary context. Compare against one model observing the same partitions in sequence through the same message bottleneck. |

**Training allocation.** One RTX 3090, synthetic data only. On the Mac, first verify a 100-step smoke test. Screen flat, typed and recurrent at approximately 32K trainable parameters with seeds 109, 263 and 587. Start at 1,500 updates × 128 episodes, AdamW, learning rate 0.001, clip norm 1. Compare two finalists at 256K and one 1M reference. Small models can be retained below 32K. Report exact parameter counts, peak allocated memory, total examples, steps, multiply-accumulates, time and tuning trials. Match within 10% where feasible and publish unmatched comparisons separately.

Give direct and recurrent learners the same intermediate targets and sampled branches during training, using auxiliary heads where necessary. Repeat with terminal-only labels. Separately match example count and training work. Compare inference with a fixed number of calls and with a fixed elapsed budget. Never give only the recurrent model the evaluator's transitions. Limit tuning to two learning rates per architecture on development. Pick checkpoints by development score with lower inference work breaking ties. Fix the final training recipe and seed policy before the evaluator opens anything.

**Transfer controls.** Cross the trained speakers and listeners without shared updates. Compare aligned context, silence, either teacher alone, byte-matched foreign lessons, random literal examples, the strongest deterministic teacher, a fixed consultation, no consultation, a wrong reply, context reset and an all-history ceiling. Freeze the downstream listener when comparing teachers and freeze the response decoder when comparing probes. Record weight digests before and after. A positive lesson effect is evidence for communication. A gain over deterministic selectors is needed for learned teaching. A gain over the equally informed, work-matched single model is needed for collective advantage. Keep those conclusions separate.

## 5. Time, reliability and cost

- Replay batches 1, 25 and 100 plus 13 groups of 100 feeding 100 follow-ups. Use the [earlier graph](../beam/parallel.swift) for timing methodology. Measure model-only, packed request, signed receipt, local durable handoff and cross-host completion separately. For each new host report cold start, 20 warmups and 200 timed repetitions on varied inputs. Record p50/p95 and throughput, with concurrency, worker count, build, precision and hardware. End-to-end timing includes retries, waits and required joins. No extrapolation from single picks to whole API responses.
- Replay the same event sequence through full recomputation and sparse waking. Include duplicate deliveries, reordering, invalidation during inference and restart. Require identical legal choices, outstanding obligations and final committed state on deterministic ties. Seek at least 2× fewer model evaluations and a lower p95. Report a speed claim only after measuring it. Keep the [index prototype](../scale/pending.gotxt) in an overlay.
- Charge teacher work once per environment. Show first-query and amortized 16-query costs. Report successes per second, dollars per verified success, total resident weights, active parameters per decision, state bytes and frames. Report joules per success only with comparable measured energy including idle baseline, sampling interval and device boundary. Mark unobservable provider energy unknown.

## 6. Evidence required to move up

Freeze one primary pair on development, the complete collective policy and the strongest fixed policy. For each environment compute a paired pass-rate difference, then average within families. Resample whole families with replacement 10,000 times with seed 7193. Report the 2.5th and 97.5th percentiles and all per-family effects. Flag dependence when families share a template. Report all three training seeds separately and average the paired differences over seeds for the headline. The same test questions scored three times are still one panel.

1. **Local screen.** Require at least +5 percentage points, a positive lower bound, gains in at least two of three seeds and clean integrity checks. Require the same lesson direction against shuffle and silence. If room is insufficient, stop paid escalation.
2. **Scale.** Permit 10M only when 256K to 1M adds at least 2 points on development under matched training, data and work controls, with no leakage or rising overfit. If a smaller model's lower bound versus the reference is above −1 point and p95 is lower, keep it. A wide interval leaves equivalence unresolved. Skip 30M and 100M in this budget.
3. **Confirm.** Evaluate once on the locked panel. Require +5 points and a positive lower bound for the primary claim. Treat all other comparisons as exploratory. Reproduce the direction on fresh families before proposing any live study. A miss is a recorded result. Do not search seeds on the test set.

At 20% discordance, 512 independent paired outcomes give an approximate 95% half-width of 3.9 points and 8,192 give 1 point. Related requests reduce precision further. Treat the small external comparison as a cost and behavior screen unless its actual interval supports more.

## 7. Head-to-head and budget control

Use a fixed **three-candidate choice** panel first. Every arm receives the same observable facts and the same calibrated answer, including identical candidate order, deadline and option to defer. Use a deterministic rendering of the typed fields for text APIs and verify a lossless round trip. Exclude private data. Distinguish the [Jev policy path](../../../internal/swarm/fari_hedge.go) from [raw Decisions scoring](../../../internal/decisions/hedge.go). Record actual model, route, version, retries and fallbacks. Shared calls do not constitute independent evidence. Test a pinned general LLM with a constrained reply. Compare question selection separately where all arms can express it. Cost includes every request and failed response.

Reserve at most $10 for Jev including fallback, $10 for direct Decisions and $15 for the LLM. Use at most 10% of each allowance for pricing and validation calls. Fix a balanced common sample count using remaining dollars divided by worst-case charge per complete case. If a route lacks access, cost bounds or the required interface, mark it unavailable and preserve its unspent allocation. Zero-cost local comparisons proceed. Keep generated evaluations offline until the existing [exposure protocol](../ONLINE.md) is independently met.

One coordinator owns the ledger in USD cents. Before dispatch, reserve maximum job cost including setup, disk, transfers, shutdown and bounded retries against the stage and global limits. Reserve both the call and any fallback. Never double-count a reservation as settled spend. Each child gets a unique job ID and a nonrenewable share. Disallow automatic top-ups and overlapping GPU rentals. Keep $5 unallocated. Do not reuse savings across stages.

For a rental, benchmark 100 updates on the 3090 first and project the full run. Prefer the 3090 if the job fits and finishes overnight. Otherwise compare available 24 GB or larger RunPod devices by measured cost per completed run. Start with a 4090 or 5090 for an independent repeat. Require a quoted all-in ceiling and a tested automatic termination path before launch. For a $12 stage with $2 reserved for non-compute and a hypothetical $1/hour quote, 10 hours is the maximum including setup and shutdown. Stop earlier when the planned jobs finish. Include the initial calibration and billing increments. Verify termination, reconcile receipts and delete temporary paid volumes. If a hard bound is unavailable, remain local.

Save a manifest, source revision, environment lock, seed, split and weight digests, aggregate scores, timing samples, signed replay checks and actual costs for each run. Keep hidden evaluators and private traces separate from all training workers. Deliver a short decision record that names the winning simple baseline, observed gain, uncertainty, failure modes and the next experiment worth funding.
