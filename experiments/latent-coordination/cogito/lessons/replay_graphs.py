"""Read-only coverage replay on Nectere task graphs. Emits aggregate counts only."""
import argparse
import json
from pathlib import Path
import sqlite3

import numpy as np

from train_explorers import DEST, coverage, features


def dependencies(task, limit):
    out = []
    for dep in (task.get("pending_deps") or [])[:limit]:
        name = dep if isinstance(dep, str) else dep.get("task_name") or dep.get("input")
        if name and name not in out:
            out.append(name)
    return out


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("swarms", type=Path)
    args = parser.parse_args()
    x = np.column_stack((features(), np.ones(49)))
    scores = np.fromfile(DEST / "explorers.f32", dtype="<f4").reshape(3, 25) @ x.T
    exact = np.array([d-k for d in range(7) for k in range(7)])
    summary = dict(databases=0, tasks=0, competitive_frontiers=0, readers=0, first_three=0, exact_greedy=0)
    for path in sorted(args.swarms.expanduser().glob("*/nexum.db")):
        db = sqlite3.connect(path.resolve().as_uri()+"?mode=ro", uri=True)
        try:
            tasks = {name: json.loads(row) for name, row in db.execute("select name, task_json from swarm_tasks")}
        finally:
            db.close()
        summary["databases"] += 1
        summary["tasks"] += len(tasks)
        for name, task in tasks.items():
            nodes = [set(dependencies(tasks[n], 6)) for n in dependencies(task, 8)
                     if n != name and n in tasks]
            if len(nodes) <= 3:
                continue
            summary["competitive_frontiers"] += 1
            summary["readers"] += coverage(nodes, scores)
            summary["exact_greedy"] += coverage(nodes, [exact]*3)
            summary["first_three"] += len(set.union(*nodes[:3]))
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
