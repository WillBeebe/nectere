"""Independently trained selectors and a stateless listener for two private traces."""
import hashlib
import itertools
import json
from pathlib import Path

import torch
from torch import nn
from torch.nn import functional as F

HERE = Path(__file__).resolve().parent
SEEDS = (109, 263, 587)
STEPS = 1200


def worlds():
    data = torch.tensor(list(itertools.product(range(2, 8), range(2, 8), range(3), (1, 2), (1, 2))))
    hold = data[:, :2].sum(1) == 9
    return data[~hold], data[hold]


def truth(w, q):
    changes = (q >= w[:, None, :2]).long() * w[:, None, 3:]
    return (changes.sum(-1) + w[:, 2, None]) % 3


def traces(w):
    dims = torch.eye(2, dtype=torch.long)[:, None] * torch.arange(1, 8)[None, :, None]
    qs = dims.reshape(1, 14, 2).expand(len(w), -1, -1)
    return torch.cat((qs, truth(w, qs)[..., None]), -1).reshape(len(w), 2, 7, 3)


def select(data, indices):
    return data.gather(2, indices[..., None].expand(-1, -1, -1, 3))


def boundary(data):
    labels = data[..., 2]
    changed = labels[..., 1:] != labels[..., :-1]
    if not (changed.sum(-1) == 1).all():
        raise ValueError("Each private trace must have exactly one change")
    start = changed.long().argmax(-1)
    return torch.stack((start, start + 1), -1)


def random_pair(n, rng):
    return torch.rand(n, 2, 7, generator=rng).argsort(-1)[..., :2].sort(-1).values


def selector():
    return nn.Sequential(nn.Linear(21, 24), nn.ReLU(), nn.Linear(24, 6))


def readings(axis):
    return F.one_hot(axis[..., 2], 3).float().flatten(-2)


def fit_selector(seed, axis):
    # Each selector sees a separately shuffled dictionary of single-axis traces only.
    # The learning target is derived from its own visible observations.
    torch.manual_seed(seed)
    net = selector()
    opt = torch.optim.Adam(net.parameters(), lr=0.02)
    private = axis.unique(dim=0)
    private = private[torch.randperm(len(private))]
    x, y = readings(private), boundary(private)[:, 0]
    for _ in range(160):
        loss = F.cross_entropy(net(x), y)
        opt.zero_grad()
        loss.backward()
        opt.step()
    return net.eval()


def teach(speakers, data):
    starts = torch.stack([model(readings(data[:, j])).argmax(-1)
                          for j, model in enumerate(speakers)], 1)
    return select(data, torch.stack((starts, starts + 1), -1))


class Listener(nn.Module):
    """The context is just four observations. Encode each axis with shared weights."""
    def __init__(self):
        super().__init__()
        self.encode = nn.Sequential(nn.Linear(9, 32), nn.ReLU(), nn.Linear(32, 24), nn.ReLU())
        self.decide = nn.Sequential(nn.Linear(24, 48), nn.ReLU(), nn.Linear(48, 3))

    def forward(self, examples, query, present):
        # No thresholds, latent rule variables, IDs or query labels are supplied.
        coords = examples[..., :2].sum(-1)
        diff = (query[..., None] - coords[:, None]).float() / 3
        values = F.one_hot(examples[..., 2], 3).float().flatten(-2)
        context = torch.cat((values, present[..., None].float()), -1)
        context = context[:, None].expand(-1, query.shape[1], -1, -1)
        features = torch.cat((diff, context), -1) * present[:, None, :, None]
        return self.decide(self.encode(features).sum(2))


def fit_listener(seed, train):
    torch.manual_seed(seed)
    rng = torch.Generator().manual_seed(2000 + seed)
    model = Listener()
    opt = torch.optim.AdamW(model.parameters(), lr=0.006)
    data = traces(train)
    fixed = boundary(data)
    for i in range(STEPS):
        ids = torch.randint(len(train), (64,), generator=rng)
        sample = random_pair(len(ids), rng)
        use_random = torch.rand(len(ids), 2, 1, generator=rng) < 0.25
        examples = select(data[ids], torch.where(use_random, sample, fixed[ids]))
        q = torch.randint(1, 8, (len(ids), 12, 2), generator=rng)
        present = torch.rand(len(ids), 2, generator=rng) > 0.22
        loss = F.cross_entropy(model(examples, q, present).flatten(0, 1), truth(train[ids], q).flatten())
        opt.zero_grad()
        loss.backward()
        opt.step()
    return model.eval()


def fingerprint(module):
    h = hashlib.sha256()
    for k, v in sorted(module.state_dict().items()):
        h.update(k.encode())
        h.update(v.detach().contiguous().cpu().numpy().tobytes())
    return h.hexdigest()


def load(path):
    state = torch.load(path, map_location="cpu", weights_only=True)
    nets = nn.ModuleList([selector(), selector(), Listener()])
    nets.load_state_dict(state)
    return nets.eval().requires_grad_(False)


if __name__ == "__main__":
    torch.set_num_threads(1)
    torch.use_deterministic_algorithms(True)
    train, held = worlds()
    assert (len(train), len(held)) == (360, 72)
    folder = HERE / "models"
    folder.mkdir(exist_ok=True)
    for seed in SEEDS:
        data = traces(train)
        a, b = [fit_selector(seed + delta, data[:, i]) for i, delta in enumerate((7000, 9000))]
        student = fit_listener(seed, train)
        nets = nn.ModuleList([a, b, student])
        torch.save(nets.state_dict(), folder / f"{seed}.pt")
        print(json.dumps({"seed": seed, "parameters": [sum(p.numel() for p in m.parameters()) for m in nets],
                          "weights": fingerprint(nets), "steps": STEPS}), flush=True)
