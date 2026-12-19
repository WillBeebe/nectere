"""Fit three graph readers on compressed observations from synthetic dependency DAGs."""
import argparse
import json
import random
from pathlib import Path

import numpy as np
import torch

from model import HERE, load

DEST = Path(__file__).resolve().parents[4] / "internal/cogitamus"
SEEDS = (109, 263, 587)
net = load(HERE / "models/109.pt")[2]
torch.set_num_threads(1)


def graph(rng):
    # Each candidate task has up to six edges to earlier tasks. A probe
    # reveals its neighbors. A reader earns one point per new task observed.
    pool = range(rng.randint(8, 24))
    return [set(rng.sample(pool, rng.randint(0, 6))) for _ in range(8)]


def features():
    grid = []
    for degree in range(7):
        for known in range(7):
            axes = []
            for coord, label in ((1 + degree, 1), (1 + known, 2)):
                v = [(coord - 3) / 3, (coord - 4) / 3, 1, 0, 0, 0, 0, 0, 1]
                v[5 + label] = 1
                axes.append(v)
            grid.append(axes)
    return net.encode(torch.tensor(grid).float()).sum(1).numpy().astype(np.float64)


def observe(seed):
    rng = random.Random(seed)
    # Each cell retains a count and a total reward. Raw visits can be dropped.
    memory = np.zeros((49, 2), dtype=np.int64)
    for _ in range(512):
        seen = set()
        for node in graph(rng):
            row = 7 * len(node) + len(node & seen)
            memory[row] += [1, len(node - seen)]
            seen.update(node)
    return memory


def fit(memory, x):
    counts, total = memory.T
    # Ridge regression has identical sufficient statistics on repeated
    # visits and on the trimmed memory. Bias is the final feature.
    return np.linalg.solve(x.T @ (counts[:, None] * x) + 0.05 * np.eye(x.shape[1]), x.T @ total)


def coverage(nodes, scores):
    seen = set()
    remaining = list(nodes)
    for _ in range(3):
        cells = [7*len(node) + len(node & seen) for node in remaining]
        votes = [max(range(len(cells)), key=lambda i: head[cells[i]]) for head in scores]
        pick = max(range(len(cells)), key=votes.count)
        seen.update(remaining.pop(pick))
    return len(seen)


def main():
    x = np.column_stack((features(), np.ones(49)))
    parser = argparse.ArgumentParser()
    parser.add_argument("--from-memory", action="store_true", help="refit using only retained cells")
    args = parser.parse_args()
    memory_path = HERE / "explorer_memory.json"
    if args.from_memory:
        saved = json.loads(memory_path.read_text())
        histories = []
        for cells in saved["cells"]:
            memory = np.zeros((49, 2), dtype=np.int64)
            for degree, known, visits, reward in cells:
                memory[degree*7 + known] = [visits, reward]
            histories.append(memory)
    else:
        histories = [observe(seed) for seed in SEEDS]
    heads = np.array([fit(m, x) for m in histories], dtype="<f4")
    (DEST / "explorers.f32").write_bytes(heads.tobytes())
    scores = heads @ x.T
    rng = random.Random(19071)
    totals = dict(readers=0, first_three=0, exact_greedy=0)
    exact = np.array([d-k for d in range(7) for k in range(7)])
    for _ in range(1024):
        nodes = graph(rng)
        totals["readers"] += coverage(nodes, scores)
        totals["exact_greedy"] += coverage(nodes, [exact]*3)
        totals["first_three"] += len(set.union(*nodes[:3]))
    report = dict(seeds=SEEDS, train_graphs_per_reader=512, test_graphs=1024,
                  unique_tasks_found=totals, cells=[
                      [[i//7, i%7, int(n), int(s)] for i,(n,s) in enumerate(m) if n] for m in histories])
    memory_path.write_text(json.dumps(report, separators=(",",":")) + "\n")
    print(totals, "retained cells", [len(x) for x in report["cells"]])


if __name__ == "__main__":
    main()
