"""Refit the task-start router with local.sh lessons/train_start.py --verify.

Each row describes a possible task at dispatch. Labels are authored policy
examples, never user data. The split measures agreement with these examples,
not the effect of model selection on completed work.
"""
import argparse
import itertools
from pathlib import Path

import torch
from torch import nn


def lesson(rank, prior, owned, upstream, downstream, read_only, rework):
    # Labels from lightest to heaviest. Untagged work starts at standard.
    floor = rank - 1 if rank else 1
    if rework:
        floor = max(floor, 2)
    if prior == 2:
        return 3
    # Breadth and fan-out raise the cost of a mistake. Negative evidence
    # can offset breadth but cannot lower the assigned responsibility.
    load = 2 * owned + upstream + downstream + 3 * prior + 2 * (1 - read_only)
    if rework:
        load += 4
    return max(floor, int(load >= 4) + int(load >= 8) + int(load >= 16))


def features(rank, prior, owned, upstream, downstream, read_only, rework):
    return [float(rank == i) for i in range(5)] + [
        prior / 2, owned / 4, upstream / 4, downstream / 4, read_only, rework
    ]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--verify", action="store_true", help="refit and compare without writing")
    args = parser.parse_args()
    torch.set_num_threads(1)
    torch.manual_seed(109)
    rows = list(itertools.product(range(5), range(-2, 3), range(5), range(5), range(5), range(2), range(2)))
    x = torch.tensor([features(*r) for r in rows])
    y = torch.tensor([lesson(*r) for r in rows])
    indices = torch.randperm(len(rows))
    test, train = indices[:len(rows) // 5], indices[len(rows) // 5:]
    net = nn.Sequential(nn.Linear(11, 16), nn.ReLU(), nn.Linear(16, 4))
    train_x, train_y = x[train], y[train]
    weights = torch.bincount(train_y).float().rsqrt()
    optimizer = torch.optim.AdamW(net.parameters(), lr=0.04)
    for _ in range(500):
        optimizer.zero_grad()
        loss = nn.functional.cross_entropy(net(train_x), train_y, weight=weights)
        loss.backward()
        optimizer.step()
    with torch.no_grad():
        scores = net(x)
        for label, ix in (("fit", train), ("holdout", test)):
            hits = (scores[ix].argmax(1) == y[ix]).sum().item()
            print(f"{label} {hits}/{len(ix)} synthetic policy examples")
    dest = Path(__file__).resolve().parents[4] / "internal/cogitamus/start.f32"
    data = b"".join(p.detach().numpy().astype("<f4").tobytes() for p in net.parameters())
    if args.verify:
        if data != dest.read_bytes():
            raise SystemExit("refit differs from the embedded task-start checkpoint")
    else:
        dest.write_bytes(data)
    print("checkpoint bytes", len(data))


if __name__ == "__main__":
    main()
