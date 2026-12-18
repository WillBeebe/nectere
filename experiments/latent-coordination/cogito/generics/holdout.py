"""Independent replication of the confirmation gate on mixed-length teachers."""

import json
import itertools
import random
import numpy as np
import torch
from fit import OUTPUT, SEEDS
from evaluate import records, load
from limits import outcomes
from ask import lookup
import induce as lab


def gate(model, policy, graph, words, shuffle, answers, reserve):
    projected = lab.project(model, graph, words, shuffle)
    bank = lab.library(projected)
    scores = lab.matches(model, words)
    used = np.zeros((lab.W, lab.N), dtype=bool)
    alive = np.ones((lab.W, lab.P), dtype=bool)
    for _ in range(4):
        active = alive.sum(1) > 1
        indices = lab.WORLD[active]
        at = lab.question(bank, alive, used, policy)[active]
        assert not used[indices, at].any()
        used[indices, at] = True
        votes = scores[
            indices[:, None], answers[indices, at, None], bank[indices, :, at]
        ]
        alive[indices] &= votes > 0
    proposed = np.where(alive.sum(1) == 1, alive.argmax(1), -1)
    accept = proposed >= 0
    # Use the first four still-unasked nodes in a fresh random ordering.
    order = reserve[lab.WORLD]
    left = np.where(used[lab.WORLD[:, None], order], lab.N, np.arange(lab.N))
    check = order[lab.WORLD[:, None], left.argsort(1)[:, :4]]
    selected = lab.WORLD[accept]
    at = check[accept]
    assert not used[selected[:, None], at].any()
    assert (np.diff(np.sort(at), axis=1) > 0).all()
    observed = answers[selected[:, None], at]
    predicted = bank[selected[:, None], proposed[accept, None], at]
    verified = (scores[selected[:, None], observed, predicted] > 0).all(1)
    released = proposed.copy()
    released[selected[~verified]] = -1
    return proposed, released


def run():
    lab.W = 1024
    lab.WORLD = np.arange(lab.W)
    rng = random.Random(14923751)
    graph = np.array(
        [[rng.sample(range(lab.N), lab.N) for _ in range(lab.R)] for _ in lab.WORLD]
    )
    words = np.array([rng.sample(range(65536), lab.N + lab.R) for _ in lab.WORLD])
    shuffle = np.array(
        [rng.sample(range(lab.N * lab.R), lab.N * lab.R) for _ in lab.WORLD]
    )
    reserve = np.array([rng.sample(range(lab.N), lab.N) for _ in lab.WORLD])
    paths = rng.choices(lab.PROGRAMS, k=512) + rng.sample(
        list(itertools.product(range(4), repeat=5)), 512
    )
    rng.shuffle(paths)
    answers = outcomes(graph, paths)
    correct = np.array([lab.PROGRAMS.index(p) if len(p) <= 4 else -1 for p in paths])
    inside = correct >= 0
    result = {}
    for seed in SEEDS:
        model = load(
            next(
                rec
                for rec in records()
                if rec["model"] == "hard" and rec["seed"] == seed
            )
        )
        ys = gate(model, lookup(seed, lab.P), graph, words, shuffle, answers, reserve)
        row = {}
        for name, guess in zip(("proposed", "confirmed"), ys):
            row[name] = dict(
                in_catalog=int(inside.sum()),
                out_of_catalog=int((~inside).sum()),
                correct_in=int(((guess == correct) & inside).sum()),
                wrong_in=int(((guess != correct) & (guess >= 0) & inside).sum()),
                abstain_in=int(((guess < 0) & inside).sum()),
                false_claim_out=int(((guess >= 0) & ~inside).sum()),
                abstain_out=int(((guess < 0) & ~inside).sum()),
            )
        result[seed] = row
    return result


if __name__ == "__main__":
    torch.set_num_threads(1)
    results = run()
    print(results)
    (OUTPUT / "holdout.json").write_text(json.dumps(results, indent=2) + "\n")
