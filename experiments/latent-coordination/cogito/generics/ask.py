"""Learn to value a possible question from a distribution of candidate answers."""

import hashlib
import json
import numpy as np
import torch
from torch import nn
from fit import OUTPUT, HERE, SEEDS


class Split(nn.Module):
    def __init__(self):
        super().__init__()
        self.point = nn.Sequential(nn.Linear(1, 8), nn.ReLU(), nn.Linear(8, 1))

    def forward(self, hist):
        # Sum a shared transform over the occupied answers only. No answer IDs.
        return (self.point(hist[..., None]).squeeze(-1) * (hist > 0)).sum(-1)


def train(seed):
    torch.manual_seed(seed)
    rng = torch.Generator().manual_seed(81 + seed)
    model = Split()
    opt = torch.optim.AdamW(model.parameters(), lr=0.018)
    for _ in range(1000):
        # Small distributions over up to four distinct possible answers.
        counts = torch.randint(5, (128, 4), generator=rng)
        counts[counts.sum(1) == 0, 0] = 1
        p = counts.float() / counts.sum(1, keepdim=True)
        # Exact expected remaining fraction under a uniform prior on surviving paths.
        loss = nn.functional.mse_loss(model(p), (p * p).sum(1))
        opt.zero_grad()
        loss.backward()
        opt.step()
    model.eval().requires_grad_(False)
    weights = {k: v.tolist() for k, v in model.named_parameters()}
    packed = json.dumps(weights, sort_keys=True, separators=(",", ":")).encode()
    file = HERE / "checkpoints" / f"ask-{seed}.json"
    if file.exists() and file.read_bytes() != packed:
        raise ValueError("question scorer differs")
    if not file.exists():
        file.write_bytes(packed)
    return dict(
        seed=seed,
        parameters=sum(p.numel() for p in model.parameters()),
        last_mse=loss.item(),
        sha256=hashlib.sha256(packed).hexdigest(),
    )


def lookup(seed, count):
    # All candidate counts from zero up to each possible number of survivors.
    raw = (HERE / "checkpoints" / f"ask-{seed}.json").read_bytes()
    assert hashlib.sha256(raw).hexdigest() == next(
        x["sha256"]
        for x in json.loads((OUTPUT / "questions.json").read_text())
        if x["seed"] == seed
    )
    net = Split()
    net.load_state_dict({k: torch.tensor(v) for k, v in json.loads(raw).items()})
    net.eval().requires_grad_(False)
    n = torch.arange(count + 1)
    x = n[None, :] / n[:, None].clamp(min=1)
    return (
        (net.point(x.clamp(max=1)[..., None]).squeeze(-1) * (x > 0))
        .numpy()
        .astype(np.float64)
    )


if __name__ == "__main__":
    torch.set_num_threads(1)
    results = [train(s) for s in SEEDS]
    print(results)
    (OUTPUT / "questions.json").write_text(json.dumps(results, indent=2) + "\n")
