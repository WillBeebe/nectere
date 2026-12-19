#!/usr/bin/env python3
"""Rebuild the offline data in graph-lab.html from public fixtures and Go.

Prepare the v1.23.1 archive as described in README.md, then run
    python3 graph_lab.py --baseline "$baseline"
Add --check to verify without writing, or --initial DIR to cross-check the
original predictions with the frozen planner in that checkout. The checked-in
HTML is its own template. Requires Python 3.10+ and Go, no Python packages.
"""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess

HERE = Path(__file__).resolve().parent
LAB = Path("experiments/latent-coordination/cogito/lessons/planquality")
PAGE = HERE / "graph-lab.html"
SPLITS = ("dev", "test", "replication")


def report(root, fixture):
    data = subprocess.check_output(
        ["go", "run", ".", "-reference", str(fixture), "-report"],
        cwd=root, env={**os.environ, "CGO_ENABLED": "0", "GOWORK": "off"},
    )
    return json.loads(data)


def compact(row):
    if len(row["alignment"]) != len(row["planner"]):
        raise ValueError("Missing role alignment")
    return {k: row[k] for k in ("planner", "alignment", "score")}


def comparison(split, args):
    fixture = HERE / "testdata" / f"teacher-{split}.json"
    previous = report(args.baseline / LAB, fixture)
    if split in ("dev", "test"):
        # The first two panels must never silently pick up a tuned decoder.
        current = json.loads((HERE / "testdata" / f"initial-{split}.json").read_bytes())
        if current["reference_sha256"] != sha256(fixture.read_bytes()).hexdigest():
            raise ValueError(f"Frozen reference changed: {split}")
        if args.initial:
            replay = report(args.initial / LAB, fixture)
            if ([compact(i) for i in replay["items"]] != current["items"]
                    or replay["scores"] != current["scores"]):
                raise ValueError(f"Frozen replay mismatch: {split}")
    else:
        current = report(HERE, fixture)
    items = []
    for a, b in zip(current["items"], previous["items"], strict=True):
        item = {k: b[k] for k in ("goal", "constraints", "reference")}
        item.update(local=compact(a), previous=compact(b))
        items.append(item)
    return {"items": items, "scores": {**current["scores"], "previous": previous["scores"]["planner"]}}


def review(panel):
    """Decode only the two drafts assessed for each fresh goal."""
    key = json.loads((HERE / "testdata/review-key.json").read_bytes())
    raw = (HERE / "testdata/review-reading.json").read_bytes()
    items = panel["items"]
    graphs = [[x["goal"], x["constraints"], x["reference"], x["local"]["planner"],
               x["previous"]["planner"]] for x in items]
    packed = json.dumps(graphs, sort_keys=True, separators=(",", ":")).encode()
    if sha256(raw).hexdigest() != key["reading_sha256"] or sha256(packed).hexdigest() != key["graphs_sha256"]:
        raise ValueError("The review must stay paired with the exact drafts that were judged")
    rows = zip(items, json.loads(raw), key["revised_by_case"], strict=True)
    for number, (item, row, revised) in enumerate(rows, 1):
        if row["number"] != number or revised not in ("A", "B") or row["preference"] not in ("A", "B", "tie"):
            raise ValueError(f"Invalid review key at goal {number}")
        prior = "B" if revised == "A" else "A"
        names = {revised: "The revised planner", prior: "The prior planner"}
        ids = {task["id"] for task in item["reference"]}
        for arm in names:
            if len(set(row[arm])) != len(row[arm]) or not ids.issuperset(row[arm]):
                raise ValueError(f"Unknown or duplicate reference credit at goal {number}")
        item["review"] = {
            "revised": revised, "prior": prior,
            "winner": {revised: "Revised", prior: "Prior", "tie": "Tie"}[row["preference"]],
            "local": row[revised], "previous": row[prior],
            "reason": re.sub(r"\b[AB]\b", lambda m: names[m[0]], row["reason"]),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--initial", type=Path)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    before, rest = PAGE.read_text(encoding="utf-8").split('<script type="application/json" id="graphs">', 1)
    _, after = rest.split("</script>", 1)
    panels = {name: comparison(name, args) for name in SPLITS}
    review(panels["replication"])
    data = json.dumps(panels, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    data = data.replace("<", r"\u003c").replace(">", r"\u003e").replace("&", r"\u0026")
    rendered = before + '<script type="application/json" id="graphs">\n' + data + "\n</script>" + after
    if args.check:
        if rendered.encode() != PAGE.read_bytes():
            raise SystemExit("Graph report differs. Regenerate graph-lab.html.")
    else:
        PAGE.write_bytes(rendered.encode())


if __name__ == "__main__":
    main()
