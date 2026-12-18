"""Frozen graph following. Neither domain nor answer metadata enters any predictor."""

from collections import defaultdict
import hashlib
import json
import subprocess
import sys
import torch
import numpy as np
from fit import OUTPUT, HERE, bounds, make
from challenge.challenge import cases as held_out


def load(rec):
    raw = (HERE / "checkpoints" / f"{rec['model']}-{rec['seed']}.json").read_bytes()
    assert hashlib.sha256(raw).hexdigest() == rec["sha256"]
    model = make(rec["model"])
    weights = {k: torch.tensor(v) for k, v in json.loads(raw).items()}
    model.load_state_dict({**model.state_dict(), **weights})
    model.eval().requires_grad_(False)
    if hasattr(model, "inputs"):
        t = model.net(model.inputs).view(2, 2).double().numpy()
        np.testing.assert_allclose(t, rec["table"], atol=1e-6, rtol=0)
        assert bounds(t)["separated"] == rec["separated"]
    return model


def trace_ref(rows, key, path):
    lookup = {(r, k): (i, v) for i, (r, k, v) in enumerate(rows)}
    if len(rows) != len(lookup):
        raise ValueError("ambiguous address")
    trace = []
    for r in path:
        i, key = lookup.get((r, key), (-1, None))
        trace.append(i)
        if key is None:
            break
    return key, trace


def inputs(data):
    # Both tensors are opaque uint16 words (carried in int64 for indexing).
    rows = torch.tensor([c["rows"] for c in data], dtype=torch.long)
    queries = torch.tensor([[c["key"], *c["path"]] for c in data], dtype=torch.long)
    assert (
        0 <= rows.min()
        and rows.max() < 65536
        and 0 <= queries.min()
        and queries.max() < 65536
    )
    return rows, queries


def follow(model, rows, queries):
    # The caller supplies the ordered relation sequence. The predicted next key
    # comes only from the chosen candidate. There is no teacher forcing or repair.
    key = queries[:, 0]
    trace = []
    batch = torch.arange(len(key))
    for rel in queries[:, 1:].T:
        q = torch.stack([rel, key.clamp(min=0)], 1)[:, None, :]
        if isinstance(model, str):
            match = rows[:, :, 1] == q[:, :, 1]
            if model == "exact":
                match &= rows[:, :, 0] == q[:, :, 0]
            elif model != "key_only":
                raise ValueError(model)
            scores = match.float()
        else:
            scores = model(q, rows[:, :, :2])
        val, rank = scores.max(1)
        found = (key >= 0) & (val > 0)
        trace.append(torch.where(found, rank, -1))
        key = torch.where(found, rows[batch, rank, 2], -1)
    return key.tolist(), torch.stack(trace, 1).tolist()


def records():
    return json.loads((HERE / "train.json").read_text())["models"]


def tally(cases, model, log=None, families=None):
    ordinal = defaultdict(int)
    total = defaultdict(int)
    group = defaultdict(lambda: defaultdict(int))
    for start in range(0, len(cases), 64):
        batch = cases[start : start + 64]
        values, paths = follow(model, *inputs(batch))
        for c, v, steps in zip(batch, values, paths, strict=True):
            pred = None if v == -1 else v
            ok = pred == c["expected"]
            steps = steps[: steps.index(-1) + 1] if -1 in steps else steps
            correct = steps == c["ref"]
            domain, kind = c["domain"], c["kind"]
            variant = kind.split("_", 1)[-1] if kind.startswith("h") else kind
            if families is not None and kind.startswith("h"):
                depth, variant = kind.split("_", 1)
                family = (domain, depth, ordinal[domain, kind])
                families[family][variant] = correct
                ordinal[domain, kind] += 1
            for acc in (
                total,
                group[domain],
                group[variant],
                group[str(len(c["path"])) + "-hop"],
            ):
                acc["queries"] += 1
                acc["correct"] += int(ok)
                acc["right_trace"] += int(correct)
                acc["missing"] += int(c["expected"] is None)
                acc["wrong_accept"] += int(not ok and pred is not None)
                acc["false_miss"] += int(not ok and pred is None)
            if log is not None:
                key = c["key"]
                for r, i in zip(c["path"], steps):
                    if i == -1:
                        log.append(([key, r], None))
                        break
                    rr, k, v = c["rows"][i]
                    log.append(
                        ([key, r, k, rr, v], v if k == key and r == rr else None)
                    )
                    key = v
    return total, group


def check_fari(log):
    # Replay all proposed steps independently after scoring. No filtering for metrics.
    lines = "".join(json.dumps(row) + "\n" for row, _ in log)
    out = subprocess.check_output([str(HERE / "fari/run.sh")], input=lines, text=True)
    answers = [json.loads(line) for line in out.splitlines()]
    assert answers == [v for _, v in log]
    return dict(
        calls=len(log),
        returned=sum(v is not None for v in answers),
        abstentions=sum(len(row) == 2 for row, _ in log),
        rejected_rows=sum(len(row) == 5 and v is None for row, v in log),
        input_sha256=hashlib.sha256(lines.encode()).hexdigest(),
        output_sha256=hashlib.sha256(out.encode()).hexdigest(),
    )


def panel(generate):
    groups = defaultdict(list)
    digest = hashlib.sha256()
    for c in generate():
        digest.update(
            (json.dumps(c, sort_keys=True, separators=(",", ":")) + "\n").encode()
        )
        answer, steps = trace_ref(c["rows"], c["key"], c["path"])
        assert answer == c["expected"]
        groups[(len(c["rows"]), len(c["path"]))].append(dict(c, ref=steps))
    return groups, digest.hexdigest()


def run(generate):
    groups, digest = panel(generate)
    assert groups
    results = {}
    tests = [("exact", None), ("key_only", None)] + [
        (f"{rec['model']}-{rec['seed']}", rec) for rec in records()
    ]
    for name, rec in tests:
        model = load(rec) if rec else name
        log = [] if name in ("hard-109", "shared-109") else None
        sums, breakdown = defaultdict(int), defaultdict(lambda: defaultdict(int))
        families = defaultdict(dict)
        for group in groups.values():
            counts, sub = tally(group, model, log, families)
            for k, v in counts.items():
                sums[k] += v
            for key, line in sub.items():
                for k, v in line.items():
                    breakdown[key][k] += v
        results[name] = dict(summary=sums, slices=breakdown)
        if families:
            assert all(len(row) == 10 for row in families.values())
            results[name]["complete_families"] = sum(
                all(row.values()) for row in families.values()
            )
            results[name]["paired_traces"] = {
                k: sum(row["base"] and row.get(k, False) for row in families.values())
                for k in sorted({tag for row in families.values() for tag in row})
            }
        if log is not None:
            results[name]["fari"] = check_fari(log)
        print(
            name,
            sums["correct"],
            sums["right_trace"],
            "/",
            sums["queries"],
            results[name].get("fari", {}).get("rejected_rows", ""),
            flush=True,
        )
    return dict(cases_sha256=digest, models=results)


if __name__ == "__main__":
    torch.set_num_threads(1)
    if sys.argv[1:] == ["real"]:
        from real.real import cases

        generate, out = cases, "source.json"
    else:
        generate, out = held_out, "synthetic.json"
    result = run(generate)
    (OUTPUT / out).write_text(json.dumps(result, indent=2) + "\n")
