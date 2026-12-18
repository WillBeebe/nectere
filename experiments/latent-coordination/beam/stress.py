"""Frozen-model stress test. Score the actual path selected under variable search budgets."""

import argparse
import json
from pathlib import Path

import torch

from study import COST, World, advance, expand


def sample(n, arms, device, gen):
    def u():
        return torch.rand(n, arms, 8, generator=gen, device=device)

    b = (u()[:, :1].argsort(-1) < 3).float().expand(-1, arms, 8)
    need = (u() < 0.18).float()
    gain = (u() < 0.30).float()
    lose = (u() < 0.25).float() * (1 - gain)
    return torch.cat((b, need, gain, lose), -1)


def search(x, depth, width=None, model=None, diverse=False):
    n = len(x)
    exact = x[:, :1, :8]
    actions = x[:, :, 8:]
    latent = model.start(x) if model is not None else None
    best_pred = x.new_full((n,), -100.0)
    obtained = best_pred.clone()
    count = 0
    errors = x.new_zeros((), dtype=torch.long)
    for i in range(depth):
        # The simulator follows the same branches solely to grade the predicted plan.
        exact = advance(*expand(exact, actions))
        count += exact.shape[1]
        if model is None:
            score = exact.sum(-1)
        else:
            latent, logits = model.step(latent, actions)
            score = logits.sigmoid().sum(-1)
            errors += ((logits > 0) != exact.bool()).sum()
        value, index = score.max(-1)
        graded = exact.sum(-1).gather(1, index[:, None]).flatten()
        price = COST * (i + 1)
        obtained = torch.where(value - price > best_pred, graded - price, obtained)
        best_pred = torch.maximum(best_pred, value - price)
        if width and i + 1 < depth and score.shape[1] > width:
            if diverse:
                # Use only predicted observations in the learned case. Give
                # each distinct state one representative before duplicates.
                flags = exact if model is None else (logits > 0).float()
                code = (flags * (2 ** torch.arange(8, device=x.device))).sum(-1).long()
                pos = torch.arange(score.shape[1], device=x.device).expand(n, -1)
                first = pos.new_full((n, 256), score.shape[1])
                first.scatter_reduce_(1, code, pos, reduce="amin")
                novel = first.gather(1, code) == pos
                priority = flags.sum(-1) + 16 * novel.float() - pos.float() / 1024
                ids = priority.topk(width, dim=1).indices
            else:
                ids = score.topk(width, dim=1).indices
            exact = exact.gather(1, ids[:, :, None].expand(-1, -1, 8))
            if latent is not None:
                latent = latent.gather(1, ids[:, :, None, None].expand(-1, -1, 8, latent.shape[-1]))
    return obtained, count, errors


@torch.inference_mode()
def run(world, device, n=1024, arms=8, depth=5, batch=8):
    gen = torch.Generator(device=device).manual_seed(78122)
    reports = {}
    for i in range(0, n, batch):
        x = sample(min(n - i, batch), arms, device, gen)
        target, _, _ = search(x, depth)
        for width in [1, 2, 4, 8, None]:
            methods = [(False, False), (True, False)]
            if width in (2, 4, 8):
                methods.extend([(False, True), (True, True)])
            for learned, diverse in methods:
                y, count, errors = search(x, depth, width, world if learned else None, diverse)
                name = (
                    ("learned" if learned else "exact")
                    + "_"
                    + str(width or "full")
                    + ("_diverse" if diverse else "")
                )
                entry = reports.setdefault(
                    name, {"transitions": count, "correct": 0, "total_regret": 0.0, "bit_errors": 0}
                )
                entry["correct"] += int((y == target).sum())
                entry["total_regret"] += float((target - y).sum())
                entry["bit_errors"] += int(errors)
    return {"n": n, "arms": arms, "depth": depth, "seed": 78122, "policies": reports}


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("checkpoint", type=Path)
    p.add_argument("--device", default="cuda")
    args = p.parse_args()
    s = torch.load(args.checkpoint, weights_only=True, map_location="cpu")
    model = World(s["width"])
    model.load_state_dict(s["world"])
    print(json.dumps(run(model.eval().to(args.device), args.device), indent=2))
