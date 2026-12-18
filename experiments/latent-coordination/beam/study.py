"""Small branch policies and a recurrent neural state model for a bounded Fari hedge."""

import argparse
import json
import time
from pathlib import Path

import torch
from torch import nn
from torch.nn import functional as F

SEEDS = [109, 263, 587]
COST = 0.125


def draw(n, device, rng, shifted=False):
    def u(*size):
        return torch.rand(*size, generator=rng, device=device)

    order = u(n, 8).argsort(dim=-1)
    count = 5 if shifted else 1 + (u(n, 1) * 4).long()
    initial = (order < count).float().unsqueeze(1).expand(-1, 3, -1)
    need = (u(n, 3, 8) < 0.12).float()
    gain = (u(n, 3, 8) < 0.38).float()
    loss = (u(n, 3, 8) < (0.34 if shifted else 0.14)).float() * (1 - gain)
    return torch.cat((initial, need, gain, loss), -1)


def expand(state, actions):
    # All possible moves are siblings. Keep the parent order.
    n, k, *_ = state.shape
    arms = actions.shape[1]
    z = state.unsqueeze(2).expand(-1, -1, arms, *([-1] * (state.ndim - 2))).flatten(1, 2)
    a = actions[:, None].expand(n, k, arms, 24).reshape(n, k * arms, 24)
    return z, a


def advance(z, action):
    need, gain, loss = action.split(8, -1)
    blocked = ((1 - z) * need).amax(-1, keepdim=True)
    changed = (1 - loss) * torch.maximum(gain, z)
    return z + (1 - blocked) * (changed - z)


def oracle(x):
    state = x[:, :1, :8]
    targets = []
    for _ in range(3):
        state = advance(*expand(state, x[:, :, 8:]))
        targets.append(state)
    return targets, root_value([s.sum(-1) for s in targets])


def root_value(scores):
    return torch.stack(
        [s.reshape(s.shape[0], 3, -1).amax(-1) - (i + 1) * COST for i, s in enumerate(scores)]
    ).amax(0)


class Ranker(nn.Module):
    """One shot, with shared candidate encoders and pooled context."""

    def __init__(self, width):
        super().__init__()
        self.embed = nn.Sequential(
            nn.Linear(32, width), nn.ReLU(), nn.Linear(width, width), nn.ReLU()
        )
        self.out = nn.Sequential(
            nn.Linear(2 * width, width),
            nn.ReLU(),
            nn.Linear(width, width),
            nn.ReLU(),
            nn.Linear(width, 1),
        )

    def forward(self, x):
        h = self.embed(x)
        return self.out(torch.cat((h, h.mean(1, keepdim=True).expand_as(h)), -1)).squeeze(-1)


class World(nn.Module):
    """Eight latent slots. The pooled vector lets one condition affect another slot."""

    def __init__(self, width):
        super().__init__()
        self.init = nn.Linear(1, width)
        self.observe = nn.Linear(width + 3, width)
        self.mix = nn.Sequential(
            nn.Linear(2 * width, width), nn.ReLU(), nn.Linear(width, width), nn.Tanh()
        )
        self.read = nn.Linear(width, 1)

    def start(self, x):
        return torch.tanh(self.init(x[:, :1, :8, None]))

    def step(self, state, actions):
        z, a = expand(state, actions)
        fields = torch.stack(a.split(8, -1), dim=-1)
        h = F.relu(self.observe(torch.cat((z, fields), -1)))
        new = self.mix(torch.cat((h, h.amax(2, keepdim=True).expand_as(h)), -1))
        return new, self.read(new).squeeze(-1)

    def unroll(self, x):
        state = self.start(x)
        outputs = []
        for _ in range(3):
            state, logits = self.step(state, x[:, :, 8:])
            outputs.append(logits)
        return outputs

    def forward(self, x):
        return root_value([p.sigmoid().sum(-1) for p in self.unroll(x)])


def beam(x, model=None, keep=2):
    """Retain the two highest-scoring active states globally at each level."""
    n = x.shape[0]
    state = x[:, :1, :8] if model is None else model.start(x)
    paths = None
    for depth in range(3):
        if model is None:
            state = advance(*expand(state, x[:, :, 8:]))
            score = state.sum(-1)
        else:
            state, logits = model.step(state, x[:, :, 8:])
            score = logits.sigmoid().sum(-1)
        # Explicit root attribution when two leaders come from one parent.
        if depth == 0:
            paths = torch.eye(3, device=x.device).unsqueeze(0).expand(n, 3, 3)
            best = score - COST
        else:
            paths = paths.unsqueeze(2).expand(n, keep, 3, 3).reshape(n, 3 * keep, 3)
            contribution = score.unsqueeze(-1) - 20 * (1 - paths)
            best = torch.maximum(best, contribution.amax(1) - COST * (depth + 1))
        if depth < 2:
            ids = score.topk(keep, dim=1).indices
            paths = paths.gather(1, ids.unsqueeze(-1).expand(-1, -1, 3))
            shape = (n, keep) + (1,) * (state.ndim - 2)
            state = state.gather(1, ids.reshape(shape).expand(n, keep, *state.shape[2:]))
    return best


class Pruned(nn.Module):
    def __init__(self, model):
        super().__init__()
        self.model = model

    def forward(self, x):
        return beam(x, self.model)


def summarize(values, target, greedy):
    best = target.amax(1, keepdim=True)
    choice = values.argmax(1, keepdim=True)
    regret = (best - target.gather(1, choice)).squeeze(1)
    unique = (target == best).sum(1) == 1
    hard = (target.gather(1, greedy.argmax(1, keepdim=True)) < best).squeeze(1)
    return {
        "optimal": round((regret == 0).float().mean().item(), 6),
        "unique": round((regret[unique] == 0).float().mean().item(), 6),
        "recovered": round((regret[hard] == 0).float().mean().item(), 6),
        "regret": round(regret.mean().item(), 6),
    }


@torch.no_grad()
def evaluate(ranker, model, device, shifted):
    gen = torch.Generator(device=device).manual_seed(970026 if shifted else 970025)
    # Evaluate in chunks to bound memory as model size grows.
    all_scores = []
    for _ in range(16):
        x = draw(1024, device, gen, shifted)
        states, truth = oracle(x)
        logits = model.unroll(x)
        scores = [p.sigmoid().sum(-1) for p in logits]
        all_scores.append(
            {
                "target": truth,
                "greedy": states[0].sum(-1),
                "direct": ranker(x),
                "learned1": scores[0],
                "learned2": root_value(scores[:2]),
                "learned3": root_value(scores),
                "beam": beam(x, model),
                "exact_beam": beam(x),
                "first_arm": torch.zeros_like(truth),
            }
        )
    predictions = {k: torch.cat([v[k] for v in all_scores]) for k in all_scores[0]}
    target = predictions.pop("target")
    valid = target == target.amax(-1, keepdim=True)
    bad = ~valid.gather(1, predictions["greedy"].argmax(1, keepdim=True))
    return {
        "n": len(target),
        "unique": int((valid.sum(1) == 1).sum()),
        "hard": int(bad.sum()),
        "policies": {
            k: summarize(v, target, predictions["greedy"]) for k, v in predictions.items()
        },
    }


def train(seed, args):
    device = args.device
    torch.manual_seed(seed)
    gen = torch.Generator(device=device).manual_seed(seed + 50000)
    ranker = Ranker(args.direct).to(device)
    world = World(args.width).to(device)
    optim = torch.optim.AdamW([*world.parameters(), *ranker.parameters()], lr=0.003)
    scheduler = torch.optim.lr_scheduler.CosineAnnealingLR(optim, args.steps, eta_min=0.0003)
    start = time.perf_counter()
    for i in range(args.steps):
        x = draw(args.batch, device, gen)
        states, target = oracle(x)
        logits = world.unroll(x)
        forecast = sum(F.binary_cross_entropy_with_logits(p, s) for p, s in zip(logits, states)) / 3
        direct = ranker(x)
        fit = F.mse_loss(direct, target) + F.cross_entropy(direct * 3, (target * 5).softmax(-1))
        optim.zero_grad(set_to_none=True)
        (fit + forecast).backward()
        optim.step()
        scheduler.step()
        if (i + 1) % 500 == 0:
            print(
                seed,
                i + 1,
                "transition",
                round(float(forecast.detach()), 5),
                "direct",
                round(float(fit.detach()), 5),
                flush=True,
            )
    if args.device == "cuda":
        torch.cuda.synchronize()
    seconds = round(time.perf_counter() - start, 2)
    world.eval()
    ranker.eval()
    result = {
        "seed": seed,
        "train_seconds": seconds,
        "parameters": {
            k: sum(p.numel() for p in m.parameters())
            for k, m in [("direct", ranker), ("world", world)]
        },
        "ordinary": evaluate(ranker, world, device, False),
        "shifted": evaluate(ranker, world, device, True),
    }
    path = args.out / f"run-{seed}"
    if seed == args.seeds[0]:
        torch.save(
            {
                "width": args.width,
                "direct": args.direct,
                "world": world.state_dict(),
                "ranker": ranker.state_dict(),
            },
            path.with_suffix(".pt"),
        )
    path.with_suffix(".json").write_text(json.dumps(result, indent=2) + "\n")
    print(
        "DONE",
        seed,
        seconds,
        result["parameters"],
        {k: v["optimal"] for k, v in result["ordinary"]["policies"].items()},
        flush=True,
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--device", default="cuda")
    p.add_argument("--direct", type=int, default=96)
    p.add_argument("--width", type=int, default=24)
    p.add_argument("--steps", type=int, default=3000)
    p.add_argument("--batch", type=int, default=512)
    p.add_argument("--seeds", nargs="+", type=int, default=SEEDS)
    args = p.parse_args()
    args.out.mkdir()
    (args.out / "config.json").write_text(
        json.dumps(
            dict(
                vars(args),
                out=args.out.name,
                torch=torch.__version__,
                hardware=torch.cuda.get_device_name() if args.device == "cuda" else args.device,
            ),
            indent=2,
        )
        + "\n"
    )
    for seed in args.seeds:
        train(seed, args)
