"""Fresh transfer panel. Send one inferred path, then create a separate query graph."""

from collections import Counter
import hashlib
import json
import os
import random
import subprocess
import numpy as np
import torch
import induce as lab
from ask import lookup
from evaluate import records, load, check_fari
from fit import OUTPUT, HERE, SEEDS


# One episode per possible path. Helper functions use lab.W to size independent worlds.
def make_graph(seed, paired):
    rng = random.Random(seed)
    graph = lab.topology(rng, paired)
    words = np.array([rng.sample(range(65536), lab.N + lab.R) for _ in range(lab.W)])
    order = np.array(
        [rng.sample(range(lab.N * lab.R), lab.N * lab.R) for _ in range(lab.W)]
    )
    return graph, words, order


def teach(teacher, seed, paired):
    rng = random.Random(762104 + int(paired))
    hidden = np.array(rng.sample(range(lab.P), lab.W))
    graph, words, order = make_graph(950825 + int(paired), paired)
    # Only the oracle exposes the outcomes at each chosen input.
    teacher_answers = lab.oracle(graph, hidden)
    pred = lab.library(lab.project(teacher, graph, words, order))
    scores = lab.matches(teacher, words)
    policy = lookup(seed, lab.P)
    known = np.zeros((lab.W, lab.N), dtype=bool)
    state = np.zeros((lab.W, lab.P))
    valid = np.ones_like(state, dtype=bool)
    message = np.full(lab.W, -1)
    used = np.zeros(lab.W, dtype=int)
    for budget in range(1, 5):
        active = message < 0
        question = lab.question(pred, valid, known, policy)
        known[lab.WORLD, question] = True
        # Rows which have already sent a packet are never given more evidence.
        actual = teacher_answers[lab.WORLD[active], question[active]]
        outputs = pred[lab.WORLD[active], :, question[active]]
        vote = scores[lab.WORLD[active, None], actual[:, None], outputs]
        valid[active] &= vote > 0
        state[active] += vote
        determined = active & (valid.sum(1) == 1)
        message[determined] = state[determined].argmax(1)
        used[determined] = budget
    return message, used, hidden


def communicate(indices):
    lines = "".join(f"{n}\n" for n in indices)
    reply = subprocess.check_output(
        ["go", "run", "-mod=readonly", "."],
        cwd=HERE / "transfer",
        env=dict(os.environ, GOPROXY="off", GOWORK="off", GOTOOLCHAIN="local"),
        input=lines,
        text=True,
    )
    packets = [json.loads(s) for s in reply.splitlines()]
    assert len(packets) == len(indices)
    recovered = np.array([row["index"] for row in packets])
    assert np.array_equal(recovered, indices)
    lengths = [row["bytes"] for row in packets]
    return recovered, dict(
        packets=len(packets),
        tokens=len(packets),
        min_bytes=min(lengths),
        max_bytes=max(lengths),
        total_bytes=sum(lengths),
        opened_ids_sha256=hashlib.sha256(recovered.astype(">u2").tobytes()).hexdigest(),
    )


def decode(index):
    # Independent of the sender's list. Shorter paths precede longer paths.
    for n in range(1, 5):
        if index < 4**n:
            return tuple((int(index) >> (2 * i)) & 3 for i in reversed(range(n)))
        index -= 4**n
    raise ValueError("not a valid path")


def receive(reader, opened, rows, words, misbind=False, log=None):
    # Execute only the received program. No teacher graph, examples or target labels.
    n = lab.N
    paths = [decode(i) for i in opened]
    current = words[:, :n].copy()
    for h in range(4):
        active = np.array([i for i, p in enumerate(paths) if len(p) > h])
        for start in range(0, len(active), 32):
            batch = active[start : start + 32]
            role = np.array([(paths[i][h] + int(misbind)) % 4 for i in batch])
            asks = np.stack(
                [
                    np.broadcast_to(words[batch, n + role, None], (len(batch), n)),
                    current[batch],
                ],
                axis=-1,
            )
            q = torch.from_numpy(asks)
            edge = torch.from_numpy(rows[batch])
            scores = reader(q[:, :, None, :], edge[:, None, :, :2])
            values, ptr = scores.max(2)
            assert (values > 0).all()
            chosen = rows[batch[:, None], ptr.numpy()]
            current[batch] = chosen[:, :, 2]
            if log is not None:
                for (r, k), (rr, src, v) in zip(
                    asks.reshape(-1, 2).tolist(), chosen.reshape(-1, 3).tolist()
                ):
                    log.append(
                        ([k, r, src, rr, v], v if src == k and r == rr else None)
                    )
    return current


def transfer(sender, receiver, paired, nets):
    proposed, budget, truth = teach(nets[sender], sender, paired)
    ready = np.flatnonzero(proposed >= 0)
    opened, wire = communicate(proposed[ready])
    # Build a completely separate set of test questions AFTER all messages are opened.
    graph, words, order = make_graph(7148357 + int(paired), False)
    rows, _ = lab.observations(graph, words, order)

    def apply(ids, offset=False, trace=None):
        return receive(nets[receiver], ids, rows[ready], words[ready], offset, trace)

    log = [] if sender == 109 else None
    y = apply(opened, trace=log)
    misbound = apply(opened, True)
    shifted = apply(np.roll(opened, 1))
    blind = apply(np.zeros(len(opened), dtype=int))
    want = words[lab.WORLD[:, None], lab.oracle(graph, truth)][ready]
    result = dict(
        sender=sender,
        receiver=receiver,
        worlds=lab.W,
        resolved=len(ready),
        questions_to_resolve=dict(sorted(Counter(map(int, budget[ready])).items())),
        deferred_after_four=int((proposed < 0).sum()),
        right_path=int((opened == truth[ready]).sum()),
        possible=lab.N * lab.W,
        answered=int(want.size),
        correct=int((y == want).sum()),
        wrong_binding=int((misbound == want).sum()),
        rotated_message=int((shifted == want).sum()),
        default_program=int((blind == want).sum()),
        wire=wire,
    )
    if log is not None:
        result["fari4"] = check_fari(log)
    return result


def run():
    torch.set_num_threads(1)
    lab.W = lab.P
    lab.WORLD = np.arange(lab.W)
    assert all(decode(i) == p for i, p in enumerate(lab.PROGRAMS))
    nets = {row["seed"]: load(row) for row in records() if row["model"] == "hard"}
    results = {}
    for label, paired in [("directed", False), ("paired", True)]:
        results[label] = []
        for i, seed in enumerate(SEEDS):
            result = transfer(seed, SEEDS[(i + 1) % len(SEEDS)], paired, nets)
            print(label, result, flush=True)
            results[label].append(result)
    return results


if __name__ == "__main__":
    (OUTPUT / "exchange.json").write_text(json.dumps(run(), indent=2) + "\n")
