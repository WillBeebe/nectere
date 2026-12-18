"""Fit a binary-key memory read head. No language or held-out dialogue inputs."""
from pathlib import Path
import json
import random

ROOT = Path(__file__).resolve().parent


def products(a, b):
    # Products of the two signed bit vectors plus a bias.
    return [1 if ((a >> bit) & 1) == ((b >> bit) & 1) else -1 for bit in range(16)] + [1]


def fit(seed=109):
    rng = random.Random(seed)
    # Training has exact matches and one-bit confusers. A fact value never
    # participates in addressing. Larger bit distances are withheld.
    pairs = []
    for bit in range(16):
        key = rng.randrange(256, 32768)
        pairs.extend([(products(key, key), 1), (products(key, key ^ (1 << bit)), -1)])
    w = [0] * 17
    updates = 0
    for _ in range(5000):
        rng.shuffle(pairs)
        changed = False
        for x, label in pairs:
            if sum(a*b for a, b in zip(x, w))*label <= 0:
                w = [b + label*a for a, b in zip(x, w)]
                changed = True
                updates += 1
        if not changed:
            break
    margins = [sum(a*b for a, b in zip(products(0, i), w)) for i in range(65536)]
    if not min(margins[:1]) > 0 > max(margins[1:]):
        raise AssertionError("Addressing verification failed")
    return dict(weights=w, seed=seed, updates=updates, checked_patterns=len(margins),
                match_score=margins[0], max_confuser_score=max(margins[1:]))


if __name__ == '__main__':
    print(json.dumps(fit(), indent=2))
