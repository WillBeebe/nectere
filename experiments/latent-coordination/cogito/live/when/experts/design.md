# Cogitamus and a graph of experts

A Cogito model can decide that the expected benefit of another model now exceeds the remaining cost. Cogitamus owns the graph, the deadline and which specialist is allowed to contribute. A chain that escalates by size is the simplest path through that graph.

## Trial specification

The GPU trial in [public_benchmark.py](public_benchmark.py) uses the public Qwen3 8B and 14B BF16 models, frozen and resident on one A100. The two independently fitted linear probes each see the normalized last prompt position from one 8B decoder block. The controller has two chances to refer work. The 12th block can request 14B immediately. Otherwise the 28th block evaluates the revised state. If both decline, the remaining eight blocks finish the 8B decision.

1. Fit on 600 generated questions, using a signed target of +1 when only 14B was correct, −1 when only 8B was correct and zero otherwise. Use centered ridge regression in the dual, with regularization set to 0.2 times mean squared centered feature norm. The gates never receive answer keys, task IDs or 14B activations at inference.
2. Select cutoffs on another 150 questions. Allow about 12% of the first stage through, then 10% of survivors, subject to predicted positive benefit. The test fraction can differ. Both calibration and fit use batches of up to 16. Inference operates on individual examples.
3. Run the actual branch on 200 new questions before computing the separate reference answers for that set. A referral interrupts the current forward pass, releases the local branch and starts the 14B model on the same question. No 14B computation runs on a skipped item in this pass. Each full expert is then evaluated separately on every example to measure interventions. Check that every chosen answer agrees with the appropriate independent run.
4. Report errors repaired and introduced, calls by checkpoint, total correct and latency including graph overhead. Compare with a random selector at matched volume, with sending the lowest final 8B confidence cases at matched volume, and with the always-8B and always-14B policies. Confidence ranking can see all scores for the set, including future examples. It is a retrospective comparison with a full 8B pass.
5. The fresh questions cover multiplication, directed links, alphabetical order, elapsed time and relative ordering. There are 40 per family on test. All splits use the same generators, with separate seeds and unique prompt strings. Each answer is selected by comparing four letter logits. No long answer, previous conversation, microphone, external tools, private data or chain of thought is used. The 14B branch restarts from the prompt and does not inherit the 8B KV cache. Inactive weights still use device memory.

## What the runtime already does

Nectere's [watchdog](../../../../../../internal/swarm/model_taper_midtask.go) can request a different model while a worker is active. The [hedge](../../../../../../internal/swarm/fari_hedge.go) supports bounded escalation and alternate branches. The [live chat](../../brain.py) still uses one selected decoder alongside the signed memory peer. This trial is isolated. It does not change a production policy or switch the live conversation mid-response.

## A useful next graph

```mermaid
flowchart LR
  S[Task state] --> E[8B working]
  E -->|specific fact needed| F[Verified Fari lookup]
  F --> C[Check current revision]
  E -->|predicted gain| H[14B specialist]
  E -->|finish locally| C
  H -->|unresolved and authorized| L[Future larger specialist]
  H --> C
  L --> C
  C -->|current| P[Commit once]
  C -->|superseded| D[Drop obsolete result]
```

At a work milestone the router would get a scoped task reference, revision, progress, remaining budget and relevant observations. A changed reference invalidates pending advice. Keep permission checks, cycle limits and maximum spend outside the learned gate. A completed subproblem can return to the cheaper expert for the next step. An upward switch does not need to persist for the whole session. A 100B expert is a proposed node only.
