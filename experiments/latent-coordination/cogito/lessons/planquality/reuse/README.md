# When a familiar goal changes

[Open the interactive replay](recall.html) or inspect the [scored pairs](cross.json). This control runs outside the daemon. It never schedules tasks, reuses permissions or reads private histories.

## What the experiment asks

Given a question, can a local model find a prior plan worth showing the coordinator? Can it tell when the topic is familiar but the work has changed?

The lookup bank contains all 36 synthetic goals from the [graph lab](../README.md), ordered by fresh blind set, initial blind set and development set. A separate model saw only the goals and constraints of the 16 fresh cases. It wrote one rephrasing and one related request that changes the requested work for each. Neither matcher reads the reference tasks or the constraints. The constraints stay fixed across both arms and cannot serve as lookup keys. The [query pairs](reasks.json) and indexes in [cross.json](cross.json) are zero-based.

## What happened

| Method | Original ranked first on repeats | Correct suggestions at 0.90 | Wrong suggestions on changed goals at 0.90 |
| --- | ---: | ---: | ---: |
| Lexical cosine | 14/16 | 0/16 | 0/16 |
| macOS English sentence vectors | 12/16 | 0/16 | 0/16 |
| Lexical shortlist and duplicate-question model | 16/16 | 7/16 | 4/16 |

Lexical retrieval uses binary word presence weighted by smoothed inverse document frequency. The two cosine controls use a 0.10 gap between first and second place. The duplicate-question model sees three lexical candidates and uses a 0.15 gap. Each threshold applies to that method’s own score scale. The scales are not calibrated against one another. Forcing a selection always produces 16 false suggestions on the changed-goal arm.

At a score floor of 0.95 the third method accepted four rephrasings and no changed goals. That small sample does not establish a safe operating point. At 0.90 the model wanted to reuse an installation study to investigate equipment outages. It also confused a feature rollout with retiring that feature. A coordinator needs to check direction, scope, constraints, evidence and permissions independently.

The 16 repeat labels use the original source index as ground truth. The changed-goal labels reject every plan. This measures retrieval of the intended source. It cannot establish whether the original plan was good or whether individual tasks might transfer to a different goal.

## Reproduce offline

From this directory on Apple silicon with an English sentence model available, run the two local controls.

```sh
swiftc -O recall.swift -o /tmp/graph-recall
/tmp/graph-recall
```

For reranking, obtain the [duplicate-question cross-encoder](https://huggingface.co/cross-encoder/quora-distilroberta-base/tree/f62e7a4b20b97195c2868e53ec59126df5eac743) and its tokenizer once. The runner checks both file digests before loading them. No checkpoint is bundled with Nectere.

```sh
assets=$(mktemp -d)
model=https://huggingface.co/cross-encoder/quora-distilroberta-base/resolve/f62e7a4b20b97195c2868e53ec59126df5eac743
curl -fsSL "$model/tokenizer.json" -o "$assets/tokenizer.json"
curl -fsSL "$model/onnx/model_qint8_arm64.onnx" -o "$assets/model_qint8_arm64.onnx"
uv run --python 3.12 --with onnxruntime==1.22.1 --with tokenizers==0.21.4 --with numpy==2.3.5 python cross.py "$assets" > "$assets/replay.json"
```

Timing measures in-process query encoding, lookup and, where applicable, reranking. It excludes installation, loading, signing, display and execution. The reranker reports 96 warm calls after one full pass. Timing and floating point values can vary with load and runtime.

Regenerate the interactive view after copying new scores to `cross.json` with `python3 recall_page.py`. The `--check` option compares the embedded data with the checked-in inputs without writing the page.
