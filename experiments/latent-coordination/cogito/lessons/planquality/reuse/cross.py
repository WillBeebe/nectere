"""Offline replay. No user data, API calls, custom operators or model downloads."""
from collections import Counter
from hashlib import sha256
import json
import math
from pathlib import Path
import re
from statistics import median
import sys
from time import perf_counter_ns

import numpy as np
import onnxruntime as ort
from tokenizers import Tokenizer

root = Path(__file__).parent
assets = Path(sys.argv[1])
model = assets / "model_qint8_arm64.onnx"
vocab = assets / "tokenizer.json"
if (sha256(model.read_bytes()).hexdigest() != "845ea205de16c9c7f0587dd29b7e45a8c31f8e1ea2766e69932a28af2bcb8ed5" or
    sha256(vocab.read_bytes()).hexdigest() != "2bb1a22cfbe25b8e5a232b7fc4d7fc5073923b45724a5f813b00811bb6620f66"):
    raise SystemExit("Unexpected weights or tokenizer")
options = ort.SessionOptions()
options.intra_op_num_threads = 2
options.inter_op_num_threads = 1
encoder = ort.InferenceSession(str(model), sess_options=options, providers=["CPUExecutionProvider"])
tokenizer = Tokenizer.from_file(str(vocab))
tokenizer.enable_padding(pad_id=1, pad_token="<pad>")
tokenizer.enable_truncation(max_length=256)


def texts(group):
    items = json.loads((root.parent / "testdata" / f"teacher-{group}.json").read_text())
    return [x["goal"] for x in items]


bank = texts("replication") + texts("test") + texts("dev")
probes = json.loads((root / "reasks.json").read_text())
assert len(bank) == len(set(bank)) == 36 and len(probes) == 16


def terms(text):
    return set(re.findall(r"[^\W_]+", text.lower()))


frequency = Counter(word for q in bank for word in terms(q))
weights = {w: math.log((1 + len(bank))/(1 + n)) ** 2 for w, n in frequency.items()}
docs = list(map(terms, bank))


def score(query):
    # No input ordering or answer fields in the query. Lexical retrieval
    # sees the goal alone. Ties are resolved by stable text order.
    tokens = terms(query)

    def rank(i):
        shared = sum(weights[w] for w in sorted(tokens & docs[i]))
        magnitude = math.sqrt(sum(weights[w] for w in sorted(docs[i])))
        return (-shared / magnitude, bank[i])

    shortlist = sorted(range(len(bank)), key=rank)[:3]
    inputs = tokenizer.encode_batch([(query, bank[i]) for i in shortlist])
    feed = {"input_ids": np.asarray([r.ids for r in inputs], dtype=np.int64),
            "attention_mask": np.asarray([r.attention_mask for r in inputs], dtype=np.int64)}
    logits = encoder.run(["logits"], feed)[0].reshape(-1)
    values = 1 / (1 + np.exp(-logits))
    first, second, _ = np.argsort(-values)
    return shortlist[first], float(values[first]), float(values[first]-values[second])


def run():
    cases = [(i, k, row[k]) for i, row in enumerate(probes) for k in ("repeat", "different")]
    results = []
    times = []
    for epoch in range(4):
        for i, kind, text in cases:
            start = perf_counter_ns()
            result = score(text)
            elapsed = perf_counter_ns() - start
            if epoch == 0:
                results.append(dict(source=i, kind=kind, index=result[0], similarity=result[1], margin=result[2]))
            else:
                times.append(elapsed / 1e6)

    print("Warm recall and reranking (ms)", len(times), round(median(times), 3),
          round(sorted(times)[math.ceil(.95 * len(times))-1], 3), file=sys.stderr)
    for minimum in [0., .5, .7, .8, .9, .95]:
        selected = [r for r in results if r["similarity"] >= minimum and
                    r["margin"] >= (.15 if minimum else 0.)]
        repeats = [r for r in selected if r["kind"] == "repeat"]
        correct = sum(r["source"] == r["index"] for r in repeats)
        print(minimum, correct, len(repeats) - correct, 16-len(repeats), len(selected)-len(repeats), file=sys.stderr)
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    run()
