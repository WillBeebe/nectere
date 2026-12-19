# Cogito & Cogitamus

[Adaptive forgetting and 100 paired coding swarms](memory/experience/adaptive/README.md)

[Shared Go and Fari libraries](../../../cogitamus/README.md) · [Check all three experiment registers](../../../cogitamus/verify.sh)

[Learning task durations across swarms](memory/experience/README.md) · [Go and Fari runtime settings](../../../docs/experiments.md#learning-from-completed-swarms)

[Experiment decisions and shared baselines](PROMOTIONS.md) · [Memoria reader and replay](memory/elora/shared/learned/transfer/imagination/README.md) · [Measuring planner refinements](memory/refinements/README.md)

Run `./verify.sh --native` here with Go 1.26 and the module cache populated. It checks the registered studies, reproduces the frozen game scores, refits the graph readers, checks the swarm trials and trains a [task-start candidate](lessons/start/README.md) against the signed Fari router. This path needs no Python, Node, GPU, live daemon or paid inference. The original research pilots still use their historical toolchain with `./verify.sh`.

**The first $100 · Local pilots, dialogue and decision trials complete**

[Talk to Cogito on this Mac](http://127.0.0.1:8177/) · [Turn timing and memory results](live/when/README.md) · [Streaming voice and A100 results](live/README.md) · [349,524 shared paths](generics/scale/README.md)

The original pilots below ran locally. The December voice study used about $0.11 of RunPod credit and the two timing runs about $0.56 combined. Both count toward the same $100 ceiling.

**Cogito** chooses what to learn next. **Cogitamus** lets one model change what another can do. Our first milestone is a useful decision on a laptop with a small enough model to keep resident. The strongest outcome would cost **$0 in cloud compute**.

[Free-form graph transfer](lessons/freeform/README.md) · [Generic graph operations](generics/README.md) · [Voice lab](preview/README.md) · [On-device digits](ear/README.md) · [Shared memory](memory/README.md) · [Listen to a correction](audio/README.md) · [Frozen peer results](lessons/README.md) · [Patch results](patch/README.md) · [Next protocol](PROTOCOL.md) · [Work orders](work-orders.json) · [Reproduce](verify.sh)

## What happened on the Mac

| Local pilot | Result for each of three trained seeds | What we learned |
|---|---|---|
| Cogitamus | A 2,459-parameter listener went from 384 to 1,152 correct decisions out of 1,152 with four signed Fari examples. Clearing the examples brought it back to 384. | A frozen peer can apply a familiar rule to an unseen combination using short lessons. |
| Cogitamus under ambiguity | The four examples gave 600/1,800 where the hidden rule could vary. A separate frozen 963-parameter decoder with one owner answer per world got 1,800/1,800. | One well-chosen observation resolved an ambiguity. The probe location was programmed. |
| Cogito | A 25-parameter shared scorer selected a passing repair in 2,048/2,048 synthetic worlds. Swapping the replies dropped that to zero. | The question affected the choice. The useful field was recognizable by an engineered cue. |

**All three tasks also have exact solutions.** Stop scaling these fixtures. Spend the next local cycle on the missing ability, learning where to ask when no single question always works. The main study below is prospective. None of the open pilots count as sealed evidence. The Mac CPU handled every pilot. The 3090 and RunPod were left idle.

## The next demonstration

Put three plausible repairs on screen. The symptoms look identical in two projects. The correct fix depends on whether the customer's retry limit includes the first attempt. Cogito spends its one question on that distinction. Two different answers lead it to select two different patches. Both pass their own hidden tests. Exchange the answers and watch both fail.

Then take away the question. Two independently trained models have seen fragments of the project's conventions. They get four short Fari messages **before the new tasks even exist**. Disconnect them. Give a frozen third model 16 fresh problems. Can it use those lessons in new combinations? Clear its temporary memory and see whether the advantage disappears.

The first result would demonstrate useful information gathering. The second would demonstrate transfer through shared language. A further comparison against an equally informed single model tells us whether distribution itself helps.

## Where the money goes

These are maximum incremental charges in USD, including storage, idle time, services and retries. Each line can end at zero. The first five assignments in the [handoff](work-orders.json) are local. The experiments above used no paid services or live workers.

| Order | Question the money buys an answer to | Where | Maximum | Running cap |
|---|---|---|---:|---:|
| Local | Does a typed decision beat a strong rule on unseen software behavior? Can a lesson transfer? | Mac + RTX 3090 | $0 | $0 |
| R1 | Does the small winner survive fresh seeds and a second device? | 3090 first, optional rental | $12 | $12 |
| R2 | Can unfamiliar teachers help an independently trained listener? | 3090 first, optional rental | $28 | $40 |
| R3 | Does greater capacity help after matching training signals and search budgets? | 3090 first, optional rental | $10 | $50 |
| X1 | How does the frozen finalist compare on identical decisions? | Jev, raw Decisions, LLM | $35 | $85 |
| F1 | Can another worker reproduce the result on new families? | Mac + 3090 first | $10 | $95 |
| Reserve | Billing lag, teardown and unavoidable charges only | Held centrally | $5 | **$100** |

**My spending decision.** Use the 3090 for the next training round. If a 32K model wins comfortably, skip the size sweep beyond the 1M reference. If local replication and teaching fit, leave the first $50 untouched. The first check I'd actually expect to write is for a fair comparison with outside models. If the deterministic policy wins, publish that result and stop the paid ladder. A valid local teaching test can still proceed.

## How we choose

1. **Find the smallest useful Cogito.** Compare typed and flat inputs, joint and structured action decoders, and direct and recurrent policies. Match the observations, supervision and opportunity to search. Compare each against a rule that can inspect the same public behavior. Use the [existing transition model](../beam/study.py) as a regression fixture. Its 2,521 parameters solved a fully specified simulation with programmed search. We still need evidence that a learned policy helps under uncertainty.
2. **Make deliberation optional.** Compare one decision with a bounded lookahead. Ask the cheap model to identify the cases on which deeper work would change the answer. Pay for mistakes, waits and all branches launched. Prefer the simplest model whose quality loss we can bound.
3. **Test Cogitamus with two teachers and one listener.** First prove the message carries useful information. Then ask whether selecting what to teach beats a fixed selection rule. Only after that widen to 4 and 12 specialists. The previous [13 replicas](../beam/results/parallel.json) established parallel execution with shared weights.
4. **Measure the whole path on the Mac.** Time one question, a batch of 100 and a graph of 1,300 decisions feeding 100 follow-ups. Include queueing, packing, signing, checking, and persistence in separate measurements. Compare sparse wake-ups against complete recomputation. Preserve the exact evidence and obligations across both.
5. **Freeze the result before comparing vendors.** A separate evaluator holds the test suite. Compare Jev, the underlying API when available, an LLM, the strongest fixed policy and Cogito on one locked set. Keep the answer-selection comparison separate from who can ask the better question.

## What earns the next dollar?

The following are proposed decision thresholds. The [protocol](PROTOCOL.md) fixes units, confidence intervals, negative controls and exceptions before execution.

| Finding on development data | Decision |
|---|---|
| A rule reaches the attainable ceiling, inputs leak the answer or only one seed works | Stop paid work on that claim. Repair the task or retain the rule. |
| At least 5 percentage points more first-choice passes than the best fixed policy, with a positive paired lower bound | Replicate the smallest candidate. |
| More capacity adds under 2 points or the measured curve is flat | Skip the next size. Spend on independent evidence only if needed. |
| Small is within 1 point of the reference with statistical support and has lower p95 latency | Keep small. A wide interval means unresolved. |
| Real lessons beat silence and shuffled messages but a deterministic teacher ties | Keep the fixed teaching protocol. Make no learned teaching claim. |
| More specialists add no benefit after matching information and work | Keep one shared model with separate state. |

## The architecture this would justify

Keep one versioned state per task and one pool of shared model weights. A verified event changes a state, invalidates dependent predictions and wakes eligible consumers. Nectere groups independent requests into batches. A model suggests a Fari action and points to existing evidence. The runtime checks the current generation, authority and budget before any effect. Nexum retains the verifiable record. A cached prediction can save computation, and cannot confer permission.

Prototype the [proposed Fari 4 conversation rules](../../../../fari/docs/fari4/05-conversation.md) on today's signed Fari v1 streams. Defer a language revision until a specific failing conformance case requires it. Keep the [one-pass wake experiment](../scale/README.md) isolated from the production runner.

## If another $500–$1,000 becomes worthwhile

No larger spend is scheduled. I would propose a second budget only after a sealed result survives replication and a measured bottleneck remains. For the first **$500**, prioritize $250 for genuinely new project families and independent grading, $150 for matched worker trials and $100 for repeatability across machines. Real exposure requires the [previous shadow, A/A and enrollment safeguards](../ONLINE.md). If the bottleneck is model capacity and the 1M to 10M gain survives, an **additional $500** could compare 30M and 100M with the best small model at fixed work. Otherwise keep the money.

The long-term question is how little needs to be awake for the system to make a good decision. A result that saves ten unnecessary model calls can matter more than making each call faster.
