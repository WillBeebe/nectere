# Can one frozen model teach a generic operation to another?

**Yes, within a shared set of operations.** A sender inferred a short relation sequence from two to four examples. It sent one signed Fari message containing a single 16-bit index. A separately trained receiver applied that sequence to a fresh graph with different identifiers, without any weight update. It answered **5,440 of 5,440** endpoint questions correctly in each of three sender/receiver pairings. Shifting the messages one episode over dropped that to **319 of 5,440**. [Signed results](exchange.json) · [What failed](limits.json) · [Fresh confirmation trial](holdout.json)

Imagine a rule that means “follow role 2, then role 0.” The first graph might bind those roles to a package's maintainer and that person's team. A different graph could bind them to an item's container and its room. The reusable piece is the ordered path. The machines need a common understanding of the role positions. Give the receiver a different role order and the same signed message usually yields the wrong answer.

[Scaling to nine steps](scale/README.md) expands the shared vocabulary to 349,524 programs. A separate deterministic search and signed transfer test investigates the cost of identifying those paths and the ambiguous cases.

## Where the learning happens

| Component | Learned | Supplied by the experiment |
|---|---|---|
| [Address reader](fit.py) | 25 weights score pairs of bits and distinguish a matching row from no match | The bit positions line up. The same small network is used at every position. Sum the scores, select the best positive row and copy its value. |
| [Question scorer](ask.py) | Another 25 weights approximate how informative an example would be | The host counts candidate outputs. The target is the expected fraction of paths left after a question, under a uniform prior. An exact arithmetic strategy is available. |
| [Path inference](induce.py) | The frozen reader also scores 16-bit predictions against teacher answers | Enumerate all 340 sequences of one to four steps over four ordered roles. Add the evidence in a 340-entry score vector and track which candidates still fit. The candidate list and stopping rules are programmed. |
| [Communication](exchange.py) | The two peers use readers fitted with different seeds | Send the unique remaining path's index. Decode it in the agreed vocabulary. The receiver executes only that path. The runtime supplies the loop and role bindings. |
| [Fari 4 boundary](fari/follow.fari) | No learned acceptance rule | Check the proposed source and relation, preserve the output type, return an optional value. The host resolves indices against the supplied graph. |

The weights do not contain all 340 programs. The runtime constructs these possibilities. The temporary vector has one coordinate per candidate. A new lesson changes that state. Sender and receiver never exchange a tensor, a graph, a gradient or a checkpoint. The signed teaching experiment uses a **shared finite vocabulary**. It does not show that a model invents new operators or discovers the meaning of unknown field names.

## Trial 1 · From one lookup to a chain

Each training scene assigns fresh 16-bit codes to four objects and four spatial properties (in, on, beside, under). Those labels motivate the schema. The model sees only bits and a row-index or absent target. No natural language, physical simulation, traversal or question from a test graph enters the fit. Each seed uses 1,200 batches of 96 single-hop questions. Arbitrary IDs can recur with new meanings.

[5,120 synthetic queries](challenge/README.md) cover 512 independently drawn graph families with 10 paired variants each. We vary key, relation, edge value, row order, all IDs and path order. Graphs contain 64 facts. There are 3,968 reachable paths and 1,152 missing links at one to five hops. [2,000 source questions](real/README.md) use four recoded tables of 500 Go field facts from Nectere, half with a missing link. The source parser supplies the structure. The learner never sees Go text.

| Reader | Weights | Synthetic answers, per seed | Source answers, per seed |
|---|---:|---:|---:|
| Exact dictionary | 0 | 5,120 | 2,000 |
| First matching key, ignore relation | 0 | 607 | 768 |
| Shared scoring, random ID gaps | 25 | 3,968 | 1,990–1,995 |
| Shared scoring, similar existing IDs | 25 | 3,968–4,120 | 2,000 |
| Shared scoring, one-bit missing IDs | 25 | 5,120 | 2,000 |
| Smaller shared scoring, one-bit missing IDs | 9 | 3,480–5,120 | 1,851–2,000 |
| Dense network, one-bit missing IDs | 6,337 | 5,120 | 2,000 |

[Training and margins](train.json) · [Initial controls](original.json) · [Paired interventions and full traces](synthetic.json) · [Source results](source.json)

The 25-weight reader trained with one-bit misses got every step right across all 512 ten-question families in each run. Two of three 9-weight fits did as well. The third failed. The important change was teaching the network to decline plausible answers. The first fit at seed 109 accepted 1,139 wrong rows on the synthetic panel. The Fari 4 check rejected all 1,139 in replay. Scores always use the original proposals, before validation. The hard-negative fits were an exploratory change after inspecting model margins and the challenge design.

For the successful shared fits, the network takes only four possible bit-pair inputs. Evaluating those four scores yields a simple bound. Any matching 32-bit address scores at least 4.27, while an address with at least one disagreement scores at most −3.21 across the three fits. This explains the reliability. Doubling the address width without calibration broke separation on one-bit changes for all three fits. Comparing independent 32-bit chunks and requiring every chunk to pass handled those witnesses. [Width probes](limits.py)

## Trial 2 · Hide the path

A teacher provides start and end points on a graph of 16 nodes. No intermediate nodes, path length or path ID are shown. Two panels each contain 256 teaching graphs with separately generated directed test graphs. Test questions cover all 16 new nodes per world. [Procedure](PLAN.md) · [All budgets and controls](induction.json)

- With three random examples on directed cycles, 232 of 256 rules were uniquely identified. Forced choices got 244 right. Three examples selected by the learned question scorer identified all 256 uniquely on this panel. The exact arithmetic strategy did too. At two examples the learned scorer varied widely across seeds and sometimes lost to random choice.
- On graphs of symmetric pairs, repeating a relation twice always takes you back. Even all 16 examples uniquely identify only 97 of 256 hidden programs. Forced guesses got 110 programs right. A wrong guess can fit the entire teaching graph.
- One additional question on the new directed graph changed the outcome. With that question excluded from scoring, the learned selector improved from 1,662–1,664 to 3,281–3,573 correct out of 3,840 remaining endpoints. Exact arithmetic reached 3,599. A random extra question reached 3,204. Different methods can omit different endpoints. Matched starting totals are saved for each method.

## Trial 3 · Transmit only what was identified

A new panel uses every possible path exactly once, in shuffled order. For each pairing, the sender has a 25-weight reader and a separate 25-weight question scorer. The receiver has its own 25-weight reader. Seeds rotate 109 → 263 → 587 → 109. All pairings reuse the same worlds. The recipient graph is generated only after the signed messages are verified. The peers share an ordered vocabulary and an episode pairing. Independently sampled IDs carry no stable cross-graph meaning.

| Teaching graphs | Resolved | Deferred after four | Correct on fresh inputs | Rotated messages | Wrong role binding |
|---|---:|---:|---:|---:|---:|
| Directed | 340 / 340 | 0 | 5,440 / 5,440 | 319 | 376 |
| Symmetric pairs | 142 / 340 | 198 | 2,272 / 2,272 answered | 139 | 136 |

A single step, then two, three or four steps, yields 4 + 16 + 64 + 256 possible paths. The [wire adapter](transfer/main.go) encodes the index in one unsigned word inside a 187–189 byte signed Fari v1 teach frame. This is a local, in-memory exchange. The [Fari 4 generic](fari/README.md) is a separate source-level contract. The first pairing's 20,032 directed execution steps passed through the interpreter in replay. We also checked a Boolean return type and three intentional type errors. A signature verifies the sender's message. The per-step check cannot establish the truth of a stored fact or detect a disagreement about what the role ordering means.

## Trial 4 · What if the teacher's rule cannot be expressed?

With all 1,024 five-step paths deliberately left outside the vocabulary, a single remaining candidate would have produced 301, 600 and 580 false identifications in the three runs. Those shorter programs fit just the examples collected so far. Four more reserved examples eliminated these false identifications on the [exploratory panel](limits.json).

We then fixed that confirmation rule and changed the graph generator to arbitrary permutations, allowing short cycles and fixed points. The [new mixed panel](holdout.json) contained 512 known and 512 out-of-catalog episodes. Before confirmation, 159–300 unfamiliar rules looked familiar. In each run, the extra checks kept all 512 correct identifications and declined all 512 unfamiliar ones. These are proposed messages tested before signing. A new domain, noisy lessons or two rules that agree on every available input can still fool the gate.

## What to build next

Use exact indexing for ordinary lookup. It ties the networks here and avoids scanning every row. The open problem is how to choose a useful question or a compact hypothesis when the catalog is too large to enumerate. The next comparison should hold the number of inspected paths fixed, add new path primitives and noisy teachers, and score correct answers, mistaken commitments, abstentions and computation together. Keep the exact solver wherever it is cheaper or more reliable.

## Reproduce

Run from this directory on the Mac with the sibling Fari wire checkout at bb336c0, the Nectere Git history at 04c1a8e, Go 1.26 or later, and the cached Python dependencies in [verify.sh](verify.sh). The shell script stays offline. It runs the independent graph checks, Fari conformance probes, signed exchange tests and all evaluation panels. Add the training option for a scratch refit of all 18 readers and three question scorers. Comparisons are bytewise on this host. Numerical ties in weaker models can vary across platforms.

```sh
./verify.sh
./verify.sh --train
```
