"""Follow-up on exactly indistinguishable four-message lessons."""
import argparse
import json
import subprocess
from pathlib import Path

import torch
from torch import nn
from torch.nn import functional as F

from model import HERE, SEEDS, boundary, fingerprint, load, select, teach, traces, truth, worlds
from replay import counts, handle, round_trip, rule


def decoder():
    return nn.Sequential(nn.Linear(11, 24), nn.ReLU(), nn.Linear(24, 24), nn.ReLU(), nn.Linear(24, 3))


def generate(world):
    # Vary only the unobserved interaction within each group of three.
    w = world.repeat_interleave(3, 0)
    delta = torch.arange(3).repeat(len(world))
    anchor = torch.full((len(w), 1, 2), 7, dtype=torch.long)
    answers = (truth(w, anchor)[:, 0] + delta) % 3
    return w, delta, anchor, answers


def panel(n):
    coords = torch.cartesian_prod(torch.arange(1, 8), torch.arange(1, 8))
    return coords[(coords != 7).any(1)][None].expand(n, -1, -1)


def targets(w, delta, q):
    active = (q >= w[:, None, :2]).all(-1)
    return (truth(w, q) + delta[:, None] * active) % 3, active


def features(student, lessons, q, anchor, answer):
    # The two boundary coordinates are visible in the signed lessons.
    offset = q - lessons[:, None, :, 1, :2].sum(-1)
    before = handle(student, lessons, q, "aligned")
    expected = handle(student, lessons, anchor, "aligned").expand_as(before)
    labels = torch.stack((before, expected, answer[:, None].expand_as(before)), -1)
    return torch.cat((offset.float() / 3, F.one_hot(labels, 3).flatten(-2).float()), -1), before


def fit(student, seed, train):
    torch.manual_seed(seed + 12000)
    w, delta, anchor, answer = generate(train)
    q = panel(len(w))
    trace = traces(w)
    lessons = select(trace, boundary(trace))
    x, _ = features(student, lessons, q, anchor, answer)
    y, active = targets(w, delta, q)
    model = decoder()
    x, y = x.flatten(0, 1), y.flatten()
    sets = [torch.where(active.flatten() == flag)[0] for flag in (True, False)]
    opt = torch.optim.Adam(model.parameters(), lr=0.008)
    for _ in range(1200):
        ids = torch.cat([pool[torch.randint(len(pool), (192,))] for pool in sets])
        loss = F.cross_entropy(model(x[ids]), y[ids])
        opt.zero_grad()
        loss.backward()
        opt.step()
    return model.eval().requires_grad_(False)


def consult(binary, answers):
    req = [{"id": i, "answer": value} for i, value in enumerate(answers.tolist())]
    text = "".join(json.dumps(item) + "\n" for item in req)
    result = subprocess.run([str(binary.resolve())], input=text, capture_output=True, text=True)
    if result.returncode:
        raise ValueError(result.stderr)
    recovered = [json.loads(line) for line in result.stdout.splitlines()]
    if recovered != req:
        raise ValueError("Invalid probe reply")
    return torch.tensor([row["answer"] for row in recovered])


@torch.inference_mode()
def evaluate(models, decoders, hold, wire, probe):
    before = [fingerprint(m) for m in models + decoders]
    w, delta, anchor, answer = generate(hold)
    source = traces(w)
    report = {"worlds": len(w), "questions_per_world": 48, "models": [],
              "parameters_added": sum(p.numel() for p in decoders[0].parameters())}
    for i, nets in enumerate(models):
        a, b = models[(i+1)%3][0], models[(i+2)%3][1]
        lessons = round_trip(wire, [teach((a,b), source)])[0]
        if not torch.equal(lessons, lessons[::3].repeat_interleave(3, 0)):
            raise ValueError("Lesson leaked which interaction applies")
        verified = consult(probe, answer)
        q = panel(len(w))
        y, active = targets(w, delta, q)
        x, baseline = features(nets[2], lessons, q, anchor, verified)
        if not torch.equal(baseline, baseline[::3].repeat_interleave(3, 0)):
            raise ValueError("Identical observations gave different predictions")
        alternative = verified.view(-1, 3).roll(-1, 1).flatten()
        wrong, _ = features(nets[2], lessons, q, anchor, alternative)
        observed_offset = verified[:, None] - rule(lessons, anchor)
        crossed = (q >= lessons[:, None, :, 1, :2].sum(-1)).all(-1)
        reference = (rule(lessons, q) + observed_offset * crossed) % 3
        if not torch.equal(reference, y):
            raise ValueError("Analytic reconstruction failed")
        row = {"seed": SEEDS[i], "decoder_digest": before[i+3]}
        for name, pick in [("four_only", baseline), ("one_answer", decoders[i](x).argmax(-1)),
                           ("other_answer", decoders[i](wrong).argmax(-1)), ("exact", reference)]:
            row[name] = {"all": counts(pick,y), "both": counts(pick[active],y[active]),
                         "other": counts(pick[~active],y[~active])}
        old,new = row["four_only"],row["one_answer"]
        if old["both"]["correct"] * 3 != old["both"]["total"]:
            raise ValueError("Indistinguishable triples must give exactly one correct choice")
        row["screen_pass"] = (new["both"]["rate"] - old["both"]["rate"] >= 0.10 and
                              old["other"]["rate"] - new["other"]["rate"] < 0.01)
        report["models"].append(row)
    if before != [fingerprint(m) for m in models + decoders]:
        raise ValueError("Frozen state changed")
    report["frozen"] = True
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--models", type=Path, default=HERE / "models")
    parser.add_argument("--fit", action="store_true")
    parser.add_argument("--wire", type=Path)
    parser.add_argument("--probe", type=Path)
    args = parser.parse_args()
    torch.set_num_threads(1)
    torch.use_deterministic_algorithms(True)
    train, hold = worlds()
    models = [load(args.models / f"{seed}.pt") for seed in SEEDS]
    if args.fit:
        for i, seed in enumerate(SEEDS):
            extra = fit(models[i][2], seed, train)
            torch.save(extra.state_dict(), args.models / f"joint-{seed}.pt")
    else:
        if args.wire is None or args.probe is None:
            parser.error("Replay requires --wire and --probe")
        decoders = []
        for seed in SEEDS:
            net = decoder()
            net.load_state_dict(torch.load(args.models / f"joint-{seed}.pt", weights_only=True))
            decoders.append(net.eval().requires_grad_(False))
        print(json.dumps(evaluate(models, decoders, hold, args.wire, args.probe), indent=2))
