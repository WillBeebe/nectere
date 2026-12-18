"""Measure the effect of temporary context on a frozen listener."""
import argparse
import json
import subprocess
from pathlib import Path

import torch

from model import HERE, SEEDS, boundary, fingerprint, load, random_pair, select, teach, traces, truth, worlds

QUERY_SEED, SHUFFLE_SEED, SAMPLE_SEED = 61703, 80133, 29079


def round_trip(binary, blocks):
    payload = torch.stack(blocks).reshape(-1, 4, 3).tolist()
    request = [{"id": i, "lessons": row} for i, row in enumerate(payload)]
    data = "".join(json.dumps(r) + "\n" for r in request)
    result = subprocess.run([str(binary.resolve())], input=data, capture_output=True, text=True)
    if result.returncode:
        raise ValueError(result.stderr)
    received = [json.loads(line) for line in result.stdout.splitlines()]
    if received != request:
        raise ValueError("Round trip changed lesson values, count or order")
    return torch.tensor([item["lessons"] for item in received]).reshape(len(blocks), -1, 2, 2, 3)


def shuffled(n):
    order = torch.randperm(n, generator=torch.Generator().manual_seed(SHUFFLE_SEED))
    permutation = torch.empty_like(order)
    permutation[order] = order.roll(1)
    return permutation


def rule(context, q):
    # Oracle for the known family when the two endpoint pairs bracket the changes.
    pos = context[:, :, 1, :2].sum(-1)
    c = context[:, 0, 0, 2]
    delta = context[:, :, 1, 2] - context[:, :, 0, 2]
    return (c[:, None] + ((q >= pos[:, None]) * delta[:, None]).sum(-1)) % 3


def counts(picks, target):
    ok = picks == target
    return {"correct": int(ok.sum()), "total": ok.numel(), "rate": round(ok.float().mean().item(), 6)}


def handle(student, examples, q, name):
    mask = torch.ones((len(q), 2), dtype=torch.bool)
    if name in ("silence", "reset"):
        mask.zero_()
    if name == "a_only":
        mask[:, 1] = False
    if name == "b_only":
        mask[:, 0] = False
    return student(examples * mask[..., None, None], q, mask).argmax(-1)


@torch.inference_mode()
def evaluate(binary, folder):
    train, hold = worlds()
    original = traces(hold)
    n = len(hold)
    sets = [load(folder / f"{seed}.pt") for seed in SEEDS]
    initial = [fingerprint(nets) for nets in sets]
    fixed = select(original, boundary(original))
    random_examples = select(original, random_pair(n, torch.Generator().manual_seed(SAMPLE_SEED)))
    order = shuffled(n)
    packets = []
    for i in range(3):
        # No student is paired with either selector from its own run.
        speakers = sets[(i + 1) % 3][0], sets[(i + 2) % 3][1]
        actual = teach(speakers, original)
        packets.extend([actual, actual[order], random_examples, fixed])
    opened = round_trip(binary, packets)
    # All messages are fixed before any questions are sampled. Use exactly the
    # same query panel in every world to balance route frequencies.
    grid = torch.cartesian_prod(torch.arange(1, 8), torch.arange(1, 8))
    index = torch.randperm(len(grid), generator=torch.Generator().manual_seed(QUERY_SEED))[:16]
    summary = {"train_worlds": len(train), "test_worlds": n, "frames_total": opened.numel() // 3,
               "frames_aligned": 4 * n * len(sets), "sampled_queries": grid[index].tolist(),
               "all_teacher_frames_verified": True, "runs": []}
    for i, nets in enumerate(sets):
        actual, wrong, sampled, fixed_open = opened[4*i:4*i+4]
        row = {"listener": SEEDS[i], "teachers": [SEEDS[(i+1)%3] + 7000, SEEDS[(i+2)%3] + 9000],
               "selector_pairs_matching_fixed": int((actual == fixed_open).all(dim=(1,2,3)).sum()),
               "hash_before": initial[i]}
        for panel, points in [("first16", grid[index]), ("all49", grid)]:
            q = points[None].expand(n, -1, -1)
            y = truth(hold, q)
            cases = {"silence": actual, "aligned": actual, "shuffled": wrong, "a_only": actual,
                     "b_only": actual, "random_examples": sampled, "fixed_teacher": fixed_open,
                     "reset": torch.zeros_like(actual)}
            picks = {key: handle(nets[2], ctx, q, key) for key, ctx in cases.items()}
            picks["fixed_rule"] = rule(fixed_open, q)
            if not torch.equal(picks["fixed_rule"], y):
                raise ValueError("Exact rule failed")
            if not torch.equal(picks["silence"], picks["reset"]):
                raise ValueError("Episode state survived reset")
            row[panel] = {key: counts(pick, y) for key, pick in picks.items()}
            row[panel]["by_pair"] = {}
            for a, b in hold[:, :2].unique(dim=0).tolist():
                k = (hold[:, 0] == a) & (hold[:, 1] == b)
                row[panel]["by_pair"][f"{a},{b}"] = counts(picks["aligned"][k], y[k])
            if i == 0 and panel == "first16":
                summary["first_episode"] = {"lessons": actual[0].flatten(0, 1).tolist(),
                    "answers": picks["aligned"][0].tolist(), "correct": y[0].tolist(),
                    "without_lessons": picks["silence"][0].tolist()}
        row["hash_after"] = fingerprint(nets)
        p = row["first16"]
        row["screen_pass"] = p["aligned"]["rate"] >= 0.10 + max(p["silence"]["rate"], p["shuffled"]["rate"])
        summary["runs"].append(row)
    if initial != [fingerprint(nets) for nets in sets]:
        raise ValueError("Weight mutation during evaluation")
    summary["all_frozen"] = True
    summary["screen_pass"] = all(row["screen_pass"] for row in summary["runs"])
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("wire", type=Path)
    parser.add_argument("--models", type=Path, default=HERE / "models")
    args = parser.parse_args()
    torch.set_num_threads(1)
    print(json.dumps(evaluate(args.wire, args.models), indent=2))
