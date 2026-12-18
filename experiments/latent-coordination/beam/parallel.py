"""Prepare and independently grade two waves of synthetic Core ML decisions."""

import argparse
import json
from pathlib import Path

import torch

import export
from study import advance, draw, oracle

SEED = 17291
GROUPS = 13
CASES = 100
PARENTS = GROUPS * CASES
TOTAL = PARENTS + CASES


def fixtures():
    # Keep group-major ordering. Child j receives parent g * CASES + j for every g.
    x = draw(4096, "cpu", torch.Generator().manual_seed(SEED), shifted=True)
    _, values = oracle(x)
    unique = (values == values.amax(-1, keepdim=True)).sum(-1) == 1
    rows = x[unique][:TOTAL]
    if rows.unique(dim=0).size(0) != TOTAL:
        raise ValueError("Expected 1,400 distinct single-winner fixtures")
    return rows


def prepare(directory, model, rows):
    directory.mkdir(exist_ok=True, parents=True)
    for size in (25, 100):
        export.convert_model(model, rows[:size], directory / f"b{size}.mlpackage")
    # No choices or labels travel to Swift.
    (directory / "inputs.json").write_text(json.dumps(rows.int().tolist(), separators=(",", ":")) + "\n")


def joined(rows, picks):
    chosen = rows[torch.arange(PARENTS), picks]
    moved = advance(chosen[:, :8], chosen[:, 8:])
    majority = moved.reshape(GROUPS, CASES, 8).sum(0) > GROUPS // 2
    children = rows[PARENTS:].clone()
    children[:, :, :8] = majority[:, None, :]
    return children


def score(model, inputs, picks):
    predicted = torch.cat([model(x) for x in inputs.split(32)])
    _, values = oracle(inputs)
    optimal = values == values.amax(-1, keepdim=True)
    return {
        "count": len(picks),
        "oracle_optimal": int(optimal.gather(1, picks[:, None]).sum()),
        "oracle_ties": int((optimal.sum(1) > 1).sum()),
        "pytorch_pick_matches": int((predicted.argmax(1) == picks).sum()),
    }, optimal


def grade(directory, model, rows):
    if json.loads((directory / "inputs.json").read_text()) != rows.int().tolist():
        raise ValueError("Inputs differ from the seeded fixtures or their ordering")
    out = json.loads((directory / "output.json").read_text())
    if out["serial_parity"] is not True:
        raise ValueError("Parallel picks differ from serial Core ML")

    def choices(key, count):
        picks = out[key]
        if len(picks) != count or any(type(i) is not int or not 0 <= i < 3 for i in picks):
            raise ValueError(f"Expected {count} zero-based choices for {key}")
        return torch.tensor(picks)

    parents = choices("parents", PARENTS)
    children = choices("children", CASES)
    counter = choices("counterfactual", CASES)
    actual = joined(rows, parents)
    rotated = joined(rows, (parents + 1) % 3)
    if actual[:, 0, :8].int().tolist() != out["states"]:
        raise ValueError("Swift join differs from the independent one-step majority")
    changed = (actual != rotated).any(dim=(1, 2))
    flipped = children != counter
    if not flipped.any() or (flipped & ~changed).any():
        raise ValueError("Expected changed child picks, only where joined states differ")

    parent_score, _ = score(model, rows[:PARENTS], parents)
    child_score, actual_optimal = score(model, actual, children)
    counter_score, rotated_optimal = score(model, rotated, counter)
    # A changed pick can be a tie break. Count cases in which no single pick
    # could be optimal before and after the upstream intervention.
    disjoint = ~(actual_optimal & rotated_optimal).any(1)
    return {
        "scope": "Synthetic Core ML inference, one frozen checkpoint, two dependent waves. "
                 "Oracle scores are per decision, with ties accepted.",
        "seed": SEED,
        "replicas": GROUPS,
        "cases_per_replica": CASES,
        "decisions_per_graph": TOTAL,
        "warmups_per_configuration": out["warmups"],
        "timed_repeats_per_configuration": out["repeats"],
        "serial_parity": True,
        "join_parity": True,
        "parents": parent_score,
        "children": child_score,
        "counterfactual": {
            **counter_score,
            "intervention": "Rotate every parent pick by +1 modulo 3 before joining",
            "states_changed": int(changed.sum()),
            "child_picks_changed": int(flipped.sum()),
            "disjoint_oracle_winners": int(disjoint.sum()),
        },
        "timings": out["timings"],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("prepare", "grade"))
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    torch.set_num_threads(1)
    _, world = export.load(Path(__file__).parent / "models" / "student.pt")
    with torch.no_grad():
        inputs = fixtures()
        if args.command == "prepare":
            prepare(args.directory, world, inputs)
        else:
            print(json.dumps(grade(args.directory, world, inputs), indent=2, allow_nan=False))
