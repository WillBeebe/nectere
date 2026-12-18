"""Eight unnamed Fari symbols for six synthetic status flags. NumPy, CPU only."""

import hashlib
import json
import sys
from pathlib import Path

import numpy as np

SEEDS = (31, 47, 73, 89, 107)
WORLDS = np.arange(64)
BITS = (WORLDS[:, None] >> np.arange(6)) & 1
# Keep each scenario and its Boolean complement in the same fold. Every bit
# has a 50% marginal in every train and test split.
PAIRS = np.random.default_rng(97).permutation(32).reshape(4, 8)
FOLDS = np.sort(np.column_stack((PAIRS, 63 - PAIRS)), axis=1)


def fit(train, seed):
    """Exact expectation over a categorical channel. No continuous side channel."""
    rng = np.random.default_rng(seed)
    x = 2 * BITS[train] - 1
    a = np.column_stack((x, np.ones(len(x))))
    w = rng.normal(0, 0.2, (7, 8))
    v = rng.normal(0, 0.2, (8, 6))
    # Minimize expected individual bit error under sender and reader sampling.
    for _ in range(1100):
        logits = a @ w
        p = np.exp(logits - logits.max(axis=1, keepdims=True))
        p /= p.sum(1, keepdims=True)
        r = np.tanh(v)
        utility = x @ r.T / 6
        grad = p * (utility - (p * utility).sum(1, keepdims=True))
        w += 3 * (a.T @ grad) / len(x)
        v += 3 * ((p.T @ x) * (1 - r * r)) / (6 * len(x))
    return w, v


def hard(params):
    w, v = params
    words = ((2 * BITS - 1) @ w[:-1] + w[-1]).argmax(1)
    return words, (v >= 0).astype(int)


def exact_code():
    # A fixed binary code with 8 length-6 words and minimum distance 3.
    a, b, c = BITS[:8, :3].T
    centers = np.column_stack((a, b, c, a ^ b, a ^ c, b ^ c))
    distances = (BITS[:, None] != centers[None]).sum(-1)
    return centers[distances.argmin(1)]


def measure(pred, idx):
    correct = pred[idx] == BITS[idx]
    return [int(correct.sum()), int(correct.all(1).sum())]


def train():
    candidate = None
    rows = []
    for fold, test in enumerate(FOLDS):
        train = np.setdiff1d(WORLDS, test)
        params = [fit(train, seed) for seed in SEEDS]
        peers = [hard(p) for p in params]
        for i, (words, answers) in enumerate(peers):
            if i == fold == 0:
                candidate = [p.tolist() for p in params[0]]
            permuted = words.copy()
            permuted[test] = np.random.default_rng(901 + fold * 10 + i).permutation(words[test])
            got = answers[words]
            other = peers[(i + 1) % len(peers)][1]
            rows.append(
                {
                    "fold": fold,
                    "seed": SEEDS[i],
                    "used": len(np.unique(words[train])),
                    "train": measure(got, train),
                    "test": measure(got, test),
                    "shuffled": measure(answers[permuted], test),
                    "different_reader": measure(other[words], test),
                    "per_bit": (got[test] == BITS[test]).sum(0).tolist(),
                }
            )
    fixed = BITS.copy()
    fixed[:, 3:] = 0
    summary = {
        k: np.sum([row[k] for row in rows], axis=0).tolist()
        for k in ("test", "train", "shuffled", "different_reader", "per_bit")
    }
    summary["send_three_bits"] = measure(fixed, WORLDS)
    summary["fixed_code"] = measure(exact_code(), WORLDS)
    summary["per_seed_test"] = {
        str(seed): np.sum([r["test"] for r in rows if r["seed"] == seed], axis=0).tolist()
        for seed in SEEDS
    }
    return {
        "model": {
            "sender": candidate[0],
            "reader": candidate[1],
            "seed": SEEDS[0],
            "heldout": FOLDS[0].tolist(),
        },
        "rows": rows,
        "summary": summary,
    }


def wire(raw):
    bundle = json.loads(raw)
    w, v = map(np.array, (bundle["sender"], bundle["reader"]))
    if (
        w.shape != (7, 8)
        or v.shape != (8, 6)
        or not np.isfinite(w).all()
        or not np.isfinite(v).all()
    ):
        raise ValueError("invalid weights")
    words, answers = hard((w, v))
    return {
        "words": words.tolist(),
        "answers": answers.tolist(),
        "heldout": bundle["heldout"],
        "bundle": hashlib.sha256(raw).hexdigest(),
    }


def save(out, study):
    out.mkdir(parents=True, exist_ok=True)
    dump = lambda x: json.dumps(x, separators=(",", ":"), allow_nan=False, sort_keys=True) + "\n"
    raw = dump(study["model"]).encode()
    (out / "model.json").write_bytes(raw)
    (out / "wire.json").write_text(dump(wire(raw)))
    results = {"summary": study["summary"], "rows": study["rows"]}
    (out / "results.json").write_text(json.dumps(results, indent=2, allow_nan=False) + "\n")


if __name__ == "__main__":
    if sys.argv[1:] == ["train"]:
        print(json.dumps(train(), allow_nan=False))
    elif sys.argv[1:2] == ["save"] and len(sys.argv) == 3:
        save(Path(sys.argv[2]), json.load(sys.stdin))
    elif sys.argv[1:2] == ["wire"] and len(sys.argv) == 3:
        print(
            json.dumps(wire(Path(sys.argv[2]).read_bytes()), separators=(",", ":"), sort_keys=True)
        )
    else:
        sys.exit("learn.py train | learn.py save DIRECTORY   or   learn.py wire MODEL.json")
