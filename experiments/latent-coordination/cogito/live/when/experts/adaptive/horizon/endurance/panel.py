"""Read one split at a time. A gate receives only truncated 8B observations."""
import json
from pathlib import Path

from controller import choice
from puzzles import data

ROOT = Path(__file__).resolve().parent


def load(file):
    return json.loads((ROOT/file).read_text())


def dump(file, obj):
    (ROOT/file).write_text(json.dumps(obj, indent=2, allow_nan=False) + "\n")


def paired(split):
    if split not in ("fit", "cal", "test"):
        raise ValueError(split)
    group = "test" if split == "test" else "fit"
    tasks = data(split)
    def get(size):
        src = load(f"{size}b_{group}.json")["rows"]
        rows = [r for r in src if r["split"] == split]
        assert [r["i"] for r in rows] == list(range(len(tasks)))
        return rows
    return [dict(i=i, family=kind, key=key, x=x, y=y,
                 local=choice(x["checks"][-1]) == key,
                 peer=choice(y["checks"][-1]) == key)
            for i, ((_, key, kind),x,y) in enumerate(zip(tasks,get(8),get(14),strict=True))]


def at(row, j):
    return row["checks"][min(j, len(row["checks"])-1)]
