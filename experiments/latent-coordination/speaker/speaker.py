"""A synthetic four-term reconciliation policy that speaks a subset of Fari v1."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parent
SLOTS = 4
WORDS = 8
SAY, WHICH, CLARIFY = range(3)  # incoming
MATCH, DISPUTE = 8, 9  # output 0..3 = which, 4..7 = clarify
VOCAB = {"values": list(range(101, 109)), "slots": list(range(11, 15)), "match": 21, "dispute": 22}
SEEDS = (193, 811, 1229)
TEST_SIZE = 1536


def scenes(split, n=TEST_SIZE):
    """One row per independent draw. Hold out local states and change pairs."""
    rng = np.random.default_rng(520 + ["train", "ordinary", "pairs", "new", "two"].index(split))
    pool = np.indices((7,) * SLOTS).reshape(SLOTS, -1).T
    pool = pool[(pool.sum(axis=1) % 5 != 0) == (split == "train")]
    local = pool[rng.integers(len(pool), size=n)]
    draft = local.copy()
    truth = local.copy()
    # Fixed balance for equal, corrected, and disputed first drafts.
    group = np.arange(n) % 3
    changed = np.flatnonzero(group)
    slot = rng.integers(SLOTS, size=n)
    delta = rng.integers(2, 7, size=n)
    if split == "pairs":
        delta[:] = 1
    index = changed, slot[changed]
    draft[index] = (local[index] + delta[changed]) % 7 if split != "new" else 7
    if split == "two":
        other = (slot + rng.integers(1, SLOTS, size=n)) % SLOTS
        index = changed, other[changed]
        draft[index] = (local[index] + rng.integers(2, 7, len(changed))) % 7
    truth[group == 2] = draft[group == 2]
    return local, draft, truth


def inputs(kind, local, draft, target=None):
    """Each slot has two raw one-hot token vectors, frame kind and query bit."""
    n = len(local)
    eye = np.eye(WORDS, dtype=np.float32)
    x = np.zeros((n, SLOTS, 2 * WORDS + 4), dtype=np.float32)
    x[:, :, :WORDS] = eye[local]
    if kind != WHICH:
        x[:, :, WORDS : 2 * WORDS] = eye[draft]
    x[:, :, 2 * WORDS + kind] = 1
    if target is not None:
        x[np.arange(n), target, -1] = 1
    return x


def examples(scene):
    local, draft, truth = scene
    difference = local != draft
    ids = np.flatnonzero(difference.any(axis=1))
    which = difference[ids].argmax(axis=1)
    updated = draft[ids].copy()
    updated[np.arange(len(ids)), which] = truth[ids, which]
    return np.concatenate(
        [
            inputs(SAY, local, draft),
            inputs(WHICH, truth[ids], None, which),
            inputs(CLARIFY, local[ids], updated, which),
        ]
    ), np.concatenate(
        [
            np.where(difference.any(axis=1), difference.argmax(axis=1), MATCH),
            which + SLOTS,
            np.where((local[ids] == updated).all(axis=1), MATCH, DISPUTE),
        ]
    )


def forward(params, x):
    # Equivariant pointer scores, permutation-invariant verdicts. No action mask.
    w, b, v, c = params
    h = np.maximum(0, x @ w + b)
    z = h @ v + c
    logits = np.concatenate((z[:, :, 0], z[:, :, 1], z[:, :, 2:].sum(axis=1)), axis=1)
    return logits, h


def fit(data, seed, width=48, epochs=18):
    rng = np.random.default_rng(seed)
    x, y = data
    d = x.shape[-1]
    params = [
        rng.normal(0, 0.23, (d, width)),
        np.zeros(width),
        rng.normal(0, 0.18, (width, 4)),
        np.zeros(4),
    ]
    params = [p.astype(np.float32) for p in params]
    m = [np.zeros_like(p) for p in params]
    r = [np.zeros_like(p) for p in params]
    t = 0
    for _ in range(epochs):
        order = rng.permutation(len(y))
        for offset in range(0, len(y), 128):
            t += 1
            ids = order[offset : offset + 128]
            batch = x[ids]
            scores, h = forward(params, batch)
            probs = np.exp(scores - scores.max(axis=1, keepdims=True))
            probs /= probs.sum(axis=1, keepdims=True)
            probs[np.arange(len(ids)), y[ids]] -= 1
            dz = np.empty((len(ids), SLOTS, 4), np.float32)
            dz[:, :, 0] = probs[:, :4]
            dz[:, :, 1] = probs[:, 4:8]
            dz[:, :, 2:] = probs[:, None, 8:]
            dz = dz.reshape(-1, 4) / len(ids)
            h = h.reshape(-1, width)
            dh = (dz @ params[2].T) * (h > 0)
            gradients = [batch.reshape(-1, d).T @ dh, dh.sum(axis=0), h.T @ dz, dz.sum(axis=0)]
            for p, g, a, b in zip(params, gradients, m, r):
                a *= 0.9
                a += 0.1 * g
                b *= 0.999
                b += 0.001 * g * g
                p -= 0.006 * (a / (1 - 0.9**t)) / (np.sqrt(b / (1 - 0.999**t)) + 1e-8)
    return params


def predict(params, x):
    return forward(params, x)[0].argmax(axis=1)


def linear_baseline(dataset):
    """A ridge readout of the same inputs with no hidden interactions."""
    x, y = dataset
    flat = x.reshape(len(x), -1).astype(np.float64)
    return np.linalg.solve(flat.T @ flat + np.eye(flat.shape[1]), flat.T @ np.eye(10)[y])


def evaluate(params, scene, linear):
    local, draft, truth = scene
    x, y = examples(scene)
    pred = predict(params, x)
    shuffled = x.copy()
    # Shuffle whole memory rows inside each frame kind, preserving its marginals.
    rng = np.random.default_rng(42)
    for kind in (SAY, WHICH, CLARIFY):
        rows = np.flatnonzero(x[:, 0, 2 * WORDS + kind])
        shuffled[rows, :, :WORDS] = x[rng.permutation(rows), :, :WORDS]
    blind = predict(params, shuffled)
    same = (local == draft).all(axis=1)
    ids = np.flatnonzero(~same)
    # On two differences either first question is acceptable. Escalate a
    # remaining mismatch instead of closing as a match after one clarification.
    initial = pred[: len(local)]
    question = initial[ids]
    slot = question % SLOTS  # placeholder for invalid pointers, never earns credit
    valid = (question < SLOTS) & (local[ids, slot] != draft[ids, slot])
    response = predict(params, inputs(WHICH, truth[ids], None, slot))
    updated = draft[ids].copy()
    updated[np.arange(len(ids)), slot] = truth[ids, slot]
    final = predict(params, inputs(CLARIFY, local[ids], updated, slot))
    resolved = (local[ids] == updated).all(axis=1)
    path = valid & (response == slot + SLOTS) & (final == np.where(resolved, MATCH, DISPUTE))
    prefix = same & (initial == MATCH)
    # Score false matches in free play separately from the forced-prefix result.
    false = (question == MATCH) | (valid & (response == slot + SLOTS) & (final == MATCH))
    conflict = (local[ids] != truth[ids]).any(axis=1)
    linear_pred = (x.reshape(len(y), -1) @ linear).argmax(axis=1)
    return {
        "dialogues": len(local),
        "exact_dialogues": int(prefix.sum() + path.sum()),
        "unique_scenes": len(np.unique(np.hstack(scene), axis=0)),
        "changed": len(ids),
        "right_questions": int(valid.sum()),
        "false_initial_matches": int((question == MATCH).sum()),
        "conflicting_records": int(conflict.sum()),
        "conflicting_records_called_match": int((false & conflict).sum()),
        "turns": len(y),
        "exact_turns": int((pred == y).sum()),
        "linear_exact_turns": int((linear_pred == y).sum()),
        "shuffled_memory_exact_turns": int((blind == y).sum()),
        "always_match_exact_turns": int((y == MATCH).sum()),
        "disputes": int((y == DISPUTE).sum()),
        "disputes_read_as_match": int(((y == DISPUTE) & (pred == MATCH)).sum()),
        "wrong_kind_on_question": int(
            ((y >= SLOTS) & (y < MATCH) & ((pred < SLOTS) | (pred >= MATCH))).sum()
        ),
    }


def frame(sender, action, memory, ref):
    if action < SLOTS:
        kind, tokens = "which", [VOCAB["slots"][action]]
    elif action < MATCH:
        slot = action - SLOTS
        kind = "clarify"
        tokens = [VOCAB["slots"][slot], VOCAB["values"][memory[slot]]]
    else:
        kind = "refer"
        tokens = [VOCAB["match" if action == MATCH else "dispute"]]
    return {"sender": sender, "kind": kind, "tokens": tokens, "ref": ref}


def render(params, scene, name="pairs", limit=None):
    local, draft, truth = scene
    first = predict(params, inputs(SAY, local, draft))
    for i in range(len(local) if limit is None else limit):
        frames = [
            {"sender": "a", "kind": "say", "tokens": (draft[i] + 101).tolist()},
            frame("b", first[i], local[i], 1),
        ]
        if first[i] < SLOTS:
            slot = first[i : i + 1]
            second = predict(params, inputs(WHICH, truth[i : i + 1], None, slot))[0]
            frames.append(frame("a", second, truth[i], 2))
            if SLOTS <= second < MATCH:
                updated = draft[i : i + 1].copy()
                updated[0, second - SLOTS] = truth[i, second - SLOTS]
                final = predict(
                    params, inputs(CLARIFY, local[i : i + 1], updated, [second - SLOTS])
                )[0]
                frames.append(frame("b", final, local[i], 3))
        yield {"id": f"{name}-{i:04d}", "frames": frames}


def load():
    with np.load(ROOT / "speaker.npz", allow_pickle=False) as archive:
        if json.loads(str(archive["vocabulary"])) != VOCAB:
            raise ValueError("application vocabulary differs from trained bundle")
        return [archive[key] for key in ("w", "b", "v", "c")]


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("train")
    commands.add_parser("export").add_argument("--all-dialogues", type=Path)
    speak = commands.add_parser("speak")
    for term in ("memory", "draft", "record"):
        speak.add_argument("--" + term, nargs=4, type=int, required=True, choices=VOCAB["values"])
    args = parser.parse_args()
    if args.command == "speak":
        scene = tuple(np.array([row]) - 101 for row in (args.memory, args.draft, args.record))
        print(json.dumps(next(render(load(), scene, name="custom"))))
        return
    if args.command == "train":
        dataset = examples(scenes("train", 6144))
        linear = linear_baseline(dataset)
        results = {}
        for seed in SEEDS:
            params = fit(dataset, seed)
            if seed == SEEDS[0]:
                np.savez(
                    ROOT / "speaker.npz",
                    **dict(zip(("w", "b", "v", "c"), params)),
                    vocabulary=json.dumps(VOCAB, sort_keys=True),
                )
            results[seed] = {
                split: evaluate(params, scenes(split), linear)
                for split in ("ordinary", "pairs", "new", "two")
            }
            print(seed, results[seed], flush=True)
        (ROOT / "results.json").write_text(json.dumps(results, indent=2) + "\n")
    params = load()
    full = getattr(args, "all_dialogues", None)
    path = full or ROOT / "dialogues.jsonl"
    path.write_text(
        "".join(
            json.dumps(row, separators=(",", ":")) + "\n"
            for row in render(params, scenes("pairs"), limit=None if full else 24)
        )
    )


if __name__ == "__main__":
    main()
