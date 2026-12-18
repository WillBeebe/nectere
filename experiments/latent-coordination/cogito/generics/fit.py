"""One-hop physical address learning. Training never imports an evaluation graph."""

import hashlib
import os
import json
from pathlib import Path
import numpy as np
import torch
from torch import nn

HERE = Path(__file__).resolve().parent
OUTPUT = Path(os.environ.get("COGITO_OUTPUT", HERE))
SEEDS = [109, 263, 587]
RELATIONS = ("in", "on", "beside", "under")
STEPS, BATCH = 1200, 96
BITS = torch.arange(16)


def ids(n, rng, near, hard=False):
    # A codebook per scene. Some objects (or spatial predicates) differ by only one bit.
    a = torch.randint(65536, (n, 5), generator=rng)
    if near:
        a[:, 1] = a[:, 0] ^ (1 << torch.randint(16, (n,), generator=rng))
        a[:, 3] = a[:, 2] ^ (1 << torch.randint(16, (n,), generator=rng))
    if hard:
        # The unseen fifth slot is one bit away from an existing ID.
        a[:, 4] = a[:, 0] ^ (1 << torch.randint(16, (n,), generator=rng))
    tied = (a.sort(1).values.diff(dim=1) == 0).any(1)
    if tied.any():
        a[tied] = ids(int(tied.sum()), rng, near, hard)
    return a


def scene(rng, near=True, n=BATCH, hard=False):
    # Four objects, four properties, one location answer per property. Opaque payloads
    # never participate in scoring, so the correct location is supervised by row index.
    rel, key = ids(n, rng, near, hard), ids(n, rng, near, hard)
    r, k = torch.meshgrid(torch.arange(len(RELATIONS)), torch.arange(4), indexing="ij")
    order = torch.rand(n, 16, generator=rng).argsort(1)
    rows = torch.stack([rel[:, r.flatten()], key[:, k.flatten()]], -1)
    rows = rows.gather(1, order[..., None].expand(-1, -1, 2))
    q = torch.randint(4, (n, 2), generator=rng)
    miss = torch.randint(8, (n,), generator=rng)
    q[miss == 0, 0], q[miss == 1, 1] = 4, 4
    query = torch.stack([rel.gather(1, q[:, :1]), key.gather(1, q[:, 1:])], -1)
    target = (order == (4 * q[:, :1] + q[:, 1:])).long().argmax(1)
    target[miss < 2] = 16
    return query, rows, target


def bits(x):
    return (((x.unsqueeze(-1) >> BITS) & 1).flatten(-2).float() * 2) - 1


class Tied(nn.Module):
    # Train on raw aligned bit pairs. No equality feature and no bitwise labels.
    def __init__(self, width=6):
        super().__init__()
        self.net = nn.Sequential(nn.Linear(2, width), nn.Tanh(), nn.Linear(width, 1))
        self.register_buffer(
            "inputs", torch.tensor([[-1.0, -1.0], [-1.0, 1.0], [1.0, -1.0], [1.0, 1.0]])
        )

    def forward(self, q, rows):
        # Evaluate the pointwise MLP once for each of its four possible inputs.
        table = self.net(self.inputs).flatten()
        idx = (bits(q).long() + 1) + ((bits(rows).long() + 1) // 2)
        return table[idx].sum(-1)


class Untied(nn.Module):
    def __init__(self):
        super().__init__()
        self.net = nn.Sequential(nn.Linear(64, 96), nn.ReLU(), nn.Linear(96, 1))

    def forward(self, q, rows):
        return self.net(
            torch.cat([bits(q).expand(-1, rows.shape[1], -1), bits(rows)], -1)
        ).squeeze(-1)


def make(kind):
    if kind.startswith("flat"):
        return Untied()
    return Tied(2 if kind == "tiny" else 6)


def train(seed, kind):
    torch.manual_seed(seed)
    rng = torch.Generator().manual_seed(seed + 719)
    net = make(kind)
    opt = torch.optim.Adam(
        net.parameters(), lr=0.008 if kind.startswith("flat") else 0.025
    )
    history = []
    for i in range(STEPS):
        q, rows, target = scene(
            rng, near=kind != "easy", hard=kind in ("hard", "tiny", "flat_hard")
        )
        scores = net(q, rows)
        logits = torch.cat(
            [scores, torch.zeros((BATCH, 1))], -1
        )  # fixed abstention score
        loss = nn.functional.cross_entropy(logits, target)
        opt.zero_grad()
        loss.backward()
        opt.step()
        if (i + 1) % 200 == 0:
            history.append(
                [i + 1, round(loss.item(), 7), int((logits.argmax(1) == target).sum())]
            )
    net.eval().requires_grad_(False)
    weights = {k: v.detach().tolist() for k, v in net.named_parameters()}
    packed = json.dumps(weights, sort_keys=True, separators=(",", ":")).encode()
    filename = HERE / "checkpoints" / f"{kind}-{seed}.json"
    if filename.exists() and filename.read_bytes() != packed:
        raise ValueError(f"existing checkpoint differs: {filename}")
    if not filename.exists():
        filename.write_bytes(packed)
    result = dict(
        seed=seed,
        model=kind,
        parameters=sum(p.numel() for p in net.parameters()),
        sha256=hashlib.sha256(packed).hexdigest(),
        history=history,
    )
    if not kind.startswith("flat"):
        table = net.net(net.inputs).view(2, 2).numpy().astype(float)
        result.update(table=table.tolist(), **bounds(table))
    return result


def bounds(t):
    # Any 32-bit address has 32 diagonal terms. Every impostor has >=1 off-diagonal.
    # Max over all 1..32 counts, including negative contributions.
    good, bad = np.diag(t), t[[0, 1], [1, 0]]
    lo = float(32 * min(good))
    hi = float(max((32 - n) * max(good) + n * max(bad) for n in range(1, 33)))
    return dict(min_match=lo, max_impostor=hi, separated=bool(lo > 0 > hi))


if __name__ == "__main__":
    torch.set_num_threads(1)
    torch.use_deterministic_algorithms(True)
    records = []
    for kind in ["hard", "tiny", "flat_hard", "shared", "easy", "flat"]:
        for seed in SEEDS:
            row = train(seed, kind)
            print(
                kind,
                seed,
                row["history"][-1],
                row.get("table"),
                row.get("separated"),
                flush=True,
            )
            records.append(row)
    (OUTPUT / "train.json").write_text(
        json.dumps(dict(steps=STEPS, batch=BATCH, models=records), indent=2) + "\n"
    )
