"""Exploratory stress tests chosen after the in-catalog trials."""

import itertools
import json
import random
import numpy as np
import torch
import induce as lab
from exchange import make_graph
from evaluate import load, records
from ask import lookup
from fit import OUTPUT, SEEDS


def outcomes(graph, paths):
    y = np.zeros((len(paths), lab.N), dtype=int)
    for i, path in enumerate(paths):
        a = np.arange(lab.N)
        for r in path:
            a = graph[i, r, a]
        y[i] = a
    return y


def run_unknown(model, seed, source, target, hidden):
    # None of these teachers' five-step rules has an index in the library.
    g, words, order = source
    projected = lab.project(model, g, words, order)
    assert np.array_equal(g, projected)
    answers = outcomes(g, hidden)
    pred = lab.library(projected)
    votes = lab.matches(model, words)
    valid = np.ones((lab.W, lab.P), dtype=bool)
    state = np.zeros((lab.W, lab.P))
    asked = np.zeros((lab.W, lab.N), dtype=bool)
    ask = lookup(seed, lab.P)
    for _ in range(4):
        # Stop once one candidate remains, exactly as for a signed transfer.
        active = valid.sum(1) > 1
        idx = lab.question(pred, valid, asked, ask)
        asked[lab.WORLD[active], idx[active]] = True
        updated, live = lab.update(state, valid, votes, idx, answers, pred)
        state[active] = updated[active]
        valid[active] = live[active]
    can = valid.sum(1) == 1
    chosen = state.argmax(1)
    proposal = pred[lab.WORLD, chosen]
    # Test the temptingly plausible substitute on a new graph, with symbolic
    # execution to isolate the language's limitations from neural execution.
    responses = outcomes(target, [lab.PROGRAMS[j] for j in chosen])
    correct = outcomes(target, hidden)
    # Reserve checks without replacement. No target graph answers inform a gate.
    rng = random.Random(45990)
    hold = np.array([rng.sample(list(np.flatnonzero(~a)), 4) for a in asked])
    checks = (proposal == answers)[lab.WORLD[:, None], hold]
    tried = {}
    for n in [0, 1, 2, 4, 16]:
        match = checks[:, :n].all(1) if n < 16 else (proposal == answers).all(1)
        selected = can & match
        tried[n] = dict(
            false_identifications=int(selected.sum()),
            endpoint_hits=int((responses[selected] == correct[selected]).sum()),
            endpoint_total=int(selected.sum() * lab.N),
        )
    return dict(
        episodes=len(hidden),
        empty=int((valid.sum(1) == 0).sum()),
        unresolved=int((valid.sum(1) > 1).sum()),
        validation=tried,
    )


def width(model):
    # Stress every address with the same bit repeated. Flip only one bit in one row.
    # Also test the maximum-scoring exact address pattern with every possible
    # single-bit substitution at one position, to obtain a worst impostor witness.
    table = model.net(model.inputs).detach().numpy().reshape(2, 2)
    good = float(np.diag(table).max())
    bad = float(max(table[0, 1], table[1, 0]))
    out = {}
    for width in (16, 32, 64, 128):
        fields = width // 16
        q = torch.full(
            (2, 1, fields), 65535 if table[1, 1] > table[0, 0] else 0, dtype=torch.long
        )
        q[0, 0, 0] &= 65534
        q[1, 0, 0] |= 1
        row = q.clone()
        row[:, 0, 0] ^= 1
        worst = float(model(q, row).max())
        assert abs(worst - ((width - 1) * good + bad)) < 1e-4
        chunked = (
            torch.stack(
                [
                    model(q[:, :, j : j + 2], row[:, :, j : j + 2]) > 0
                    for j in range(0, fields, 2)
                ]
            )
            .all(0)
            .any()
            .item()
        )
        out[width] = dict(
            worst_impostor=worst, wrong_accept=worst > 0, chunked_wrong_accept=chunked
        )
    return out


if __name__ == "__main__":
    torch.set_num_threads(1)
    paths = list(itertools.product(range(lab.R), repeat=5))
    random.Random(455928).shuffle(paths)
    lab.W = len(paths)
    lab.WORLD = np.arange(lab.W)
    teaching = make_graph(3798114, False)
    test = make_graph(3798115, False)[0]
    results = {}
    for seed in SEEDS:
        net = load(
            next(r for r in records() if r["seed"] == seed and r["model"] == "hard")
        )
        results[seed] = dict(
            unknown=run_unknown(net, seed, teaching, test, paths), width=width(net)
        )
        print(seed, results[seed], flush=True)
    (OUTPUT / "limits.json").write_text(json.dumps(results, indent=2) + "\n")
