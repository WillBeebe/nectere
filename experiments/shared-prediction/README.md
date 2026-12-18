# A first forecast with shared Fari memory

A new agent can inherit observed frequencies from other agents without inheriting their transcripts or model parameters. This is a local, single-publisher experiment with a three-symbol vocabulary. Open the standalone **Memory.html** replay to switch rooms for the same prefix. Change the number of writers to see the counts that Fari had at each stage. The Qwen choices are recorded at 128 writers per room.

## Findings

| Cold reader on 256 held-out decisions | Pilot correct | Follow-up correct |
|---|---:|---:|
| Qwen3 8B, six symbols only | 93 | 93 |
| Qwen, raw counts | 77 | 99 |
| Qwen, raw counts from another room | 75 | 100 |
| Qwen, direct recommendation | — | 97 |
| Qwen, historical percentages and highest-probability question | — | **153** |
| Same percentage question using the other room | — | 86 |
| Fari alone, 128 writers in the matching room | 202 | **191** |

The first attempt failed. The pilot raw-count prompt produced an A on 236 of 256 decisions. We retained those results and [specified a second panel](confirm.txt) with new seeds, populations and two additional ways to present memory. The percentage prompt improved Qwen by 60 of 256 decisions, or 23.44 percentage points, compared with no memory. It beat the wrong-room control by 67. The direct recommendation and raw counts provided little benefit. This measures conditional use of external evidence at inference. There is no evidence of permanent change to Qwen or a general increase in reasoning ability.

The Fari frequency estimate alone was the strongest reader on these stationary tasks. At 1, 4, 16, 64 and 128 writers per room it got 136, 174, 191, 191 and 191 correct in the second panel. Log loss improved after accuracy plateaued. More contributors did not keep raising accuracy. Under the deliberately changed rule, 128-writer Fari got just 33 right, and Qwen with the percentage prompt got 57, against 85 without it. On random outcomes Qwen scored 83 both ways. For deployment, track forecast quality against recent results and retire stale snapshots.

[First protocol](protocol.txt) · [Pilot](results/pilot/score.json) · [Second panel](results/confirm/score.json) · [Independent checks](results/confirm/checks.json)

### What happens when one reader inherits thousands of agents?

The [scale extension](results/scale/score.json) aggregates 1,572,864 observations from 131,072 synthetic Fari agents. Each reader inherits 4,096 contributors in one context-specific room. Its 407-byte snapshot contains all 27 counters and metadata, excluding the publisher’s separate replay registry. Each prompt includes only the three frequencies relevant to this suffix.

On the same 256 outcomes, Qwen got **155 correct (60.55%)** using percentages from 4,096 agents, versus **93 (36.33%)** without evidence and **88 (34.38%)** with another room’s percentages. Increasing contributors from 128 to 4,096 gained only two decisions. Fari alone stayed at 191 (74.61%). For the deliberately changed preferences, the larger bank reduced Qwen’s score to 62, against 85 without history. These results do not imply that more memory always helps.

## What is actually shared

[shared.fari](shared.fari) is the author of the learning and prediction logic. It counts A, B or C after the previous two symbols. Each contributor emits 27 counters for exactly twelve examples. Within a population the publisher adds those counts. A reader uses a symmetric prior of one per symbol. The input schema is shared across models regardless of hidden dimension. An agent with a different task or symbol definition needs a different namespace.

[memory.cjs](memory.cjs) transports the counters across processes using a trusted local directory. A single writer per population checks the previous version, checks for duplicate IDs and publishes an immutable snapshot under its SHA-256 digest. A new manifest points readers to the current version. Open readers stay pinned, and a new reader can request an earlier digest. The registry tracks IDs separately so readers load only the counts, provenance digests and version metadata. Production would need authenticated identities, data-use permissions, contributor quality checks, retention and recovery. Hashes detect mistakes, not a malicious publisher. The lock is a directory and a crashed publisher may leave it behind. No distributed filesystem or concurrent multi-host guarantee is assumed.

## Use in different processes

Use Node 22+ with a sibling Fari checkout. Build the compiler with `make -C ../../../fari/games/tell build/faric`, or set FARIC to its absolute path. Run from this directory.

```sh
bash build.sh
node test.cjs
pool=$(mktemp -d)
node -e 'console.log(JSON.stringify({id:"alice",events:Array(12).fill(["ABB","C"])}))' |
  node share.cjs learn "$pool" example > "$pool/alice.jsonl"
node share.cjs publish "$pool" example initial < "$pool/alice.jsonl"
node share.cjs predict "$pool" example CABB
```

Pipe one packet per line to publish. Supply the current digest instead of `initial` to extend the bank. Reusing a contributor ID is rejected, so this protocol gives each enrolled writer equal weight once. Supply the optional digest after the history to pin a reader. The JSON reply includes the tested percentage prompt for an external model and a direct forecast. No evidence returns a null prompt. The direct forecast abstains on ties. The benchmark uses first-letter tie breaking so every method is scored for every outcome.

## Testing immediate transfer

- Each experiment uses 32 synthetic rooms with 128 independent Fari state machines per room, each contributing 12 examples. All 4,096 run locally in sequence. Each room has its own random preferred outcome for each two-symbol suffix. The preferred outcome occurs 75% of the time. The 128 complete six-symbol test histories are withheld from training. Short suffix overlap is intentional. This tests transfer within known populations and a known schema.
- A fresh reader loads just the selected room. Each unseen prefix appears in two rooms. No room ID or answer is in the prompt. The matched wrong-room control swaps the evidence for the same prefix. The bare prompt is identical across the two rooms. Identical model inputs reuse the same logits.
- [qwen.py](qwen.py) evaluates [Qwen3 8B 4-bit](https://huggingface.co/mlx-community/Qwen3-8B-4bit/tree/545dc4251c05440727734bcd94334791f6ab0192) locally on Apple silicon. The frozen checkpoint is loaded once in a new process per experiment. Each prediction is a single forward pass with independent attention, no previous KV cache, no gradients and no answer feedback. The output is restricted to A, B and C. Ties take the first maximum. The two alternative outcome panels rescore the same predictions under a changed preference or pure noise.
- [score.cjs](score.cjs) computes accuracy and log loss. [check.py](check.py) independently checks the snapshots, queries, predictions and matched accuracy differences. Its two-sided sign-flip calculation flips a whole room pair together across all 65,536 assignments. These are exploratory synthetic comparisons and the prompt treatments differ in wording as well as how numbers are expressed.
- Run `bash verify.sh` to reproduce the two simulations, verify hashes against saved results and build `build/Memory.html` without inference. To collect new model outputs use `node make-data.cjs confirm`, `node prompts.cjs`, `HF_HUB_OFFLINE=1 python3 qwen.py /path/to/local/model`, `node score.cjs` and `python3 check.py` after building. Original runs used MLX 0.33.0, mlx-lm 0.32.2, Python 3.12.12, Node 26.10.0. Prompts and answer keys are separate files. Qwen only reads the prompts.

## Reproducing the scale extension

[scale.cjs](scale.cjs) extends the second panel from 128 to 512, 2,048 and 4,096 agents in each of the 32 rooms. The original observations remain, and the extension uses a new sampling stream. All 128 held-out histories stay excluded. Reuse the **same** test questions and outcomes so only the amount of evidence changes. This is a scale comparison on the follow-up panel, not an independent third test. The frozen language model is reloaded for the 4,096-writer percentage prompts. Intermediate sizes are Fari-only. Each query requests the summary for its own room. The entire collection is never passed to Qwen.

After the confirm step, run `node scale.cjs`. To regenerate the larger inference run, call `HF_HUB_OFFLINE=1 python3 ../../qwen.py /path/to/local/model` from build/scale. Return to the experiment directory to run `node scale-score.cjs`, `python3 scale-check.py` and `node replay.cjs`. To use the stored logits instead, just run `make verify` from this directory. To package the replay and 32 read-only final snapshots without the registration lists, use `python3 bundle.py /existing/output/directory`.
