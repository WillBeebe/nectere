"""Post-hoc translation probe. Exchange examples without sharing any test states."""

import json

import numpy as np
from learn import BITS, FOLDS, SEEDS, WORLDS, fit, hard

SIZES = [0, 8, 24, 48]


def teach(a, b, ids):
    # Codes with no examples keep their original number. Ties favor the lowest ID.
    table = np.zeros((8, 8), dtype=int)
    np.add.at(table, (a[ids], b[ids]), 1)
    return np.where(table.sum(1), table.argmax(1), np.arange(8))


def experiment():
    summary = {n: [0, 0, 0] for n in SIZES}
    rows = []
    for fold, test in enumerate(FOLDS):
        train = np.setdiff1d(WORLDS, test)
        peers = [hard(fit(train, seed)) for seed in SEEDS]
        for i, (sender, _) in enumerate(peers):
            peer, decoder = peers[(i + 1) % len(peers)]
            order = np.random.default_rng(613 + fold * 10 + i).permutation(train)
            for n in SIZES:
                mapped = teach(sender, peer, order[:n])[sender[test]]
                correct = decoder[mapped] == BITS[test]
                counts = [
                    int(correct.sum()),
                    int(correct.all(1).sum()),
                    int((mapped == peer[test]).sum()),
                ]
                summary[n] = [a + b for a, b in zip(summary[n], counts)]
                rows.append({"fold": fold, "seed": SEEDS[i], "examples": n, "counts": counts})
    return {"summary": summary, "rows": rows}


if __name__ == "__main__":
    print(json.dumps(experiment(), indent=2))
