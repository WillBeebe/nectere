"""Can short lessons identify an unknown relation program for an unseen graph?"""

import itertools
import json
import random
import numpy as np
import torch

from ask import lookup
from evaluate import records, load
from fit import OUTPUT, SEEDS

W, N, R = 256, 16, 4
PROGRAMS = [p for d in range(1, 5) for p in itertools.product(range(R), repeat=d)]
P = len(PROGRAMS)
WORLD = np.arange(W)
BUDGETS = (0, 1, 2, 3, 4, 8, 16)


def topology(rng, paired):
    graph = np.empty((W, R, N), dtype=np.int64)
    for i in range(W):
        for j in range(R):
            cycle = rng.sample(range(N), N)
            for n, source in enumerate(cycle):
                graph[i, j, source] = cycle[n ^ 1 if paired else (n + 1) % N]
    return graph


def observations(graph, vocab, order):
    # Pack each graph into an unordered table. The vocabulary order binds abstract
    # roles across worlds. Numeric node and relation IDs are unrelated across panels.
    source = np.broadcast_to(vocab[:, None, :N], (W, R, N))
    role = np.broadcast_to(vocab[:, N:, None], source.shape)
    val = vocab[WORLD[:, None, None], graph]
    rows = np.stack([role, source, val], -1).reshape(W, R * N, 3)
    return rows[WORLD[:, None], order], rows[:, :, :2]


def project(model, graph, vocab, order):
    rows, q = observations(graph, vocab, order)
    # Cache one prediction per (role, source). Values are never an address feature.
    out = []
    for s in range(0, W, 8):
        bank = torch.from_numpy(rows[s : s + 8])
        query = torch.from_numpy(q[s : s + 8])
        scores = model(query[:, :, None, :], bank[:, None, :, :2])
        val, at = scores.max(dim=-1)
        assert (val > 0).all()
        out.append(bank[:, :, 2].gather(1, at).numpy())
    raw = np.concatenate(out)
    # Convert the returned opaque IDs to positions for table composition.
    equal = raw[:, :, None] == vocab[:, None, :N]
    assert (equal.sum(-1) == 1).all()
    return equal.argmax(-1).reshape(W, R, N)


def library(graph):
    # The runtime (not the learner) enumerates paths, sharing each prefix once.
    at = {(): np.broadcast_to(np.arange(N), (W, N))}
    for p in PROGRAMS:
        at[p] = graph[WORLD[:, None], p[-1], at[p[:-1]]]
    return np.stack([at[p] for p in PROGRAMS], 1)


def oracle(graph, hidden):
    # Independent per-world reference. No latent scores or cached neural selections.
    answers = []
    for i, p in enumerate(hidden):
        pos = np.arange(N)
        for r in PROGRAMS[p]:
            pos = graph[i, r, pos]
        answers.append(pos)
    return np.stack(answers)


def matches(model, vocab):
    # Reuse the same scorer at half the address width for demonstration endpoints.
    x = torch.tensor(vocab[:, :N])
    return model(x[:, :, None, None], x[:, None, :, None]).double().numpy()


def question(pred, valid, asked, policy):
    # Each surviving program votes once per possible input node.
    worlds, paths = np.nonzero(valid)
    hist = np.zeros((W, N, N), dtype=np.int32)
    np.add.at(hist, (worlds[:, None], np.arange(N), pred[worlds, paths]), 1)
    if policy is None:
        cost = (hist**2).sum(-1).astype(float)
    else:
        cost = policy[valid.sum(1)[:, None, None], hist].sum(-1)
    cost[asked] = np.inf
    return cost.argmin(1)


def update(state, valid, op, idx, answers, pred):
    actual = answers[WORLD, idx]
    outputs = pred[WORLD, :, idx]
    vote = op[WORLD[:, None], actual[:, None], outputs]
    # For a given teacher answer, all matching programs add exactly the same vote.
    return state + vote, valid & (vote > 0)


def lesson(source, teacher, op, method, order, ask):
    state = np.zeros((W, P))
    valid = np.ones((W, P), dtype=bool)
    used = np.zeros((W, N), dtype=bool)
    yield 0, state, valid, None
    for b in range(1, N + 1):
        idx = (
            order[:, b - 1]
            if method == "random"
            else question(source, valid, used, ask if method == "learned" else None)
        )
        assert not used[WORLD, idx].any()
        used[WORLD, idx] = True
        state, valid = update(state, valid, op, idx, teacher, source)
        assert valid.any(1).all()
        yield b, state, valid, idx


def score(state, valid, test, true, hidden, skip=None):
    best = state.argmax(1)
    pred = test[WORLD, best]
    mask = np.ones((W, N), dtype=bool)
    if skip is not None:
        mask[WORLD, skip] = False
    # Certainty is separate from a forced guess. A query is determined exactly
    # when all surviving paths agree on its output, even when paths differ.
    disagreement = np.zeros((W, N), dtype=bool)
    a, b = np.nonzero(valid)
    np.logical_or.at(disagreement, a, test[a, b] != pred[a])
    exact = pred == true
    assert valid[WORLD, hidden].all() and valid[WORLD, best].all()
    assert (exact | disagreement).all()
    return dict(
        paths=int((best == hidden).sum()),
        unique=int((valid.sum(1) == 1).sum()),
        correct=int((exact & mask).sum()),
        queries=int(mask.sum()),
        guaranteed=int((~disagreement & mask).sum()),
        all_right=int((exact | ~mask).all(1).sum()),
        mean_candidates=round(float(valid.sum(1).mean()), 4),
    )


def experiment(paired):
    rng = random.Random(82713 + int(paired))
    graph = topology(rng, paired)
    fresh = topology(rng, False)
    words = np.array([rng.sample(range(65536), 2 * (R + N)) for _ in range(W)]).reshape(
        W, 2, R + N
    )
    shuffle = np.array(
        [[rng.sample(range(N * R), N * R) for _ in range(2)] for _ in range(W)]
    )
    hidden = np.array([rng.randrange(P) for _ in range(W)])
    other = (hidden + np.array([rng.randrange(1, P) for _ in range(W)])) % P
    order = np.array([rng.sample(range(N), N) for _ in range(W)])
    fixed = np.array([rng.randrange(N) for _ in range(W)])
    answers = oracle(graph, hidden)
    correct = oracle(fresh, hidden)
    swapped = oracle(graph, other)
    exact_src, exact_dst = library(graph), library(fresh)
    assert np.array_equal(exact_src[WORLD, hidden], answers)
    assert np.array_equal(exact_dst[WORLD, hidden], correct)
    results = {}
    for seed in [None, *SEEDS]:
        if seed is None:
            src, dst = exact_src, exact_dst
            local = remote = np.broadcast_to(2 * np.eye(N) - 1, (W, N, N))
            policy = None
        else:
            model = load(
                next(
                    rec
                    for rec in records()
                    if rec["model"] == "hard" and rec["seed"] == seed
                )
            )
            src = library(project(model, graph, words[:, 0], shuffle[:, 0]))
            dst = library(project(model, fresh, words[:, 1], shuffle[:, 1]))
            assert np.array_equal(src, exact_src) and np.array_equal(dst, exact_dst)
            local, remote = [matches(model, words[:, j]) for j in range(2)]
            for table in (local, remote):
                assert ((table > 0) == np.eye(N, dtype=bool)).all()
            policy = lookup(seed, P)
        scores = {}
        for method in ["random", "greedy", "learned"] if seed else ["random", "greedy"]:
            line = {}
            # Teacher sees source outputs only. Neither test questions nor other-world answers enter.
            for budget, state, valid, idx in lesson(
                src, answers, local, method, order, policy
            ):
                if budget in BUDGETS:
                    line[str(budget)] = score(state, valid, dst, correct, hidden)
            if method == "random":
                for label, at in [
                    ("random", fixed),
                    (
                        "greedy",
                        question(dst, valid, np.zeros_like(correct, bool), None),
                    ),
                    (
                        "learned",
                        question(dst, valid, np.zeros_like(correct, bool), policy),
                    ),
                ]:
                    if not seed and label == "learned":
                        continue
                    new, live = update(state, valid, remote, at, correct, dst)
                    line["before_" + label] = score(
                        state, valid, dst, correct, hidden, at
                    )
                    line["calibrate_" + label] = score(
                        new, live, dst, correct, hidden, at
                    )
                full = state
            scores[method] = line
        for _, exchange, _, _ in lesson(src, swapped, local, "random", order, policy):
            pass
        scores["swapped_correct"] = int(
            (dst[WORLD, exchange.argmax(1)] == correct).sum()
        )
        scores["swapped_changed"] = int(
            (dst[WORLD, exchange.argmax(1)] != dst[WORLD, full.argmax(1)]).sum()
        )
        results[str(seed or "exact")] = scores
        if seed:
            for method in ["random", "greedy"]:
                for b in BUDGETS:
                    assert scores[method][str(b)] == results["exact"][method][str(b)]
        print(
            "paired" if paired else "directed",
            seed,
            [
                (k, scores[k]["3"]["paths"])
                for k in ("random", "greedy", "learned")
                if k in scores
            ],
            scores["random"]["16"],
            flush=True,
        )
    return results


if __name__ == "__main__":
    torch.set_num_threads(1)
    res = dict(
        worlds=W,
        nodes=N,
        roles=R,
        paths=P,
        directed=experiment(False),
        paired=experiment(True),
    )
    (OUTPUT / "induction.json").write_text(json.dumps(res, indent=2) + "\n")
