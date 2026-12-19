"""Fit an offline first-pass acceptance head from signed Codex shadow observations.

Usage from cogito: ./local.sh lessons/train_shadow_round.py DATA_DIR SWARM_ID OUTPUT
Refit from trimmed memory alone: ./local.sh lessons/train_shadow_round.py --verify OUTPUT
"""
import argparse
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime
import json
from pathlib import Path
import re
import sqlite3

import numpy as np
from train_explorers import HERE, SEEDS, features, fit as fit_reader

HOLDOUT = {"timing", "preview_check", "capacity"}
CHECKPOINT = re.compile(
    r"cogitamus_shadow swarm=(\S+) task=(\S+) generation=(\d+) edits=(\d+) "
    r"commands=(\d+) recent_errors=(\d+) graph_rework=(true|false) "
    r"baseline=keep action=(\w+) receipt=(\w+)"
)


def rows(path, query, swarm):
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        return db.execute(query, (swarm,)).fetchall()


def fit(x, counts, accepted):
    # Penalized binomial logistic regression, including a weakly regularized
    # intercept, remains well-defined when an observed cell has only one class.
    beta = np.zeros(x.shape[1])
    penalty = np.eye(len(beta))
    for _ in range(50):
        p = 1 / (1 + np.exp(-np.clip(x @ beta, -40, 40)))
        curvature = x.T @ ((counts * p * (1-p))[:, None] * x) + penalty
        step = np.linalg.solve(curvature, x.T @ (counts * p - accepted) + penalty @ beta)
        beta -= step
        if max(abs(step)) < 1e-10:
            break
    return beta


def refit(x, cells):
    indices, counts, accepted = np.array(cells, dtype=int).T
    return fit(x[indices], counts, accepted)


def refreshed_readers(data, swarm, outcomes, x):
    # Replay distinct declared branches on the fixed study DAG. Each reader
    # gets a deterministic exploration order, bootstrapped from its previously
    # compressed synthetic memory. Withhold the reserved parent frontiers.
    prior = json.loads((HERE / "explorer_memory.json").read_text())["cells"]
    tasks = {n: json.loads(t) for n, t in rows(data / "swarms" / swarm / "nexum.db",
             "select name,task_json from swarm_tasks where swarm_id=?", swarm)}
    def deps(task):
        return list(dict.fromkeys(d["task_name"] for d in tasks[task].get("pending_deps", [])))
    result = []
    for seed, old in zip(SEEDS, prior, strict=True):
        memory = np.zeros((49, 2), dtype=np.int64)
        for degree, known, count, reward in old:
            memory[7*degree+known] = [count,reward]
        updates = np.zeros_like(memory)
        rng = np.random.default_rng(seed)
        for parent in sorted(tasks):
            if parent in HOLDOUT or outcomes.get(parent) not in {"accepted", "rejected"}:
                continue
            seen = set()
            for branch in rng.permutation(deps(parent)[:8]):
                if outcomes.get(branch) not in {"accepted", "rejected"}:
                    continue
                neighbors = set(deps(branch)[:6])
                cell = 7*len(neighbors) + len(neighbors & seen)
                reward = len(neighbors - seen) + int(outcomes[branch] == "rejected")
                updates[cell] += [1, reward]
                seen.update(neighbors)
        result.append(dict(seed=seed, additional_visits=int(updates[:,0].sum()),
                           delta_cells=[[i,int(n),int(r)] for i,(n,r) in enumerate(updates) if n],
                           weights_f32=fit_reader(memory+updates,x).astype("<f4").tolist()))
    return result


def collect(data, swarm, x):
    events = rows(data / "swarms" / swarm / "nexum.db",
                  "select task_name,action,entry_json from board_entries where swarm_id=? order by seq", swarm)
    reports, outcomes = {}, {}
    for task, action, payload in events:
        event = json.loads(payload)
        if action == "work_reported":
            reports.setdefault(task, int(datetime.fromisoformat(event["timestamp"]).timestamp()*1e9))
        if action == "task_finalized":
            outcomes.setdefault(task, event["meta"]["outcome"])
    receipts = dict(rows(data / "jev_shadow.db",
                         "select decision_id,created_at_ns from jev_observations where swarm_id=? "
                         "and hook='model_taper' and model='cogitamus-listener-109-v1' and error_text=''", swarm))
    by_task, action_counts, upstream_rework = defaultdict(list), Counter(), Counter()
    decision_ids, unique, disagreement_tasks = set(), set(), set()
    for line in (data / "daemon.log").open():
        match = CHECKPOINT.search(line)
        if not match:
            continue
        sid, name, generation, edits, commands, errors, graph, action, receipt = match.groups()
        if sid != swarm or receipt not in receipts or receipt in decision_ids:
            continue
        decision_ids.add(receipt)
        action_counts[action] += 1
        if graph == "true":
            upstream_rework[name] += 1
        unique.add((name, generation, edits, commands, errors, graph, action))
        if action != "keep":
            disagreement_tasks.add(name)
        if generation != "1" or receipts[receipt] >= reports.get(name, 0):
            continue
        progress = 1 + min(int(edits), 2) + min(int(commands), 2)
        pressure = 1 + 3 * min(int(errors), 2)
        if graph == "true" and progress >= 4:
            pressure = max(pressure, 4)
        by_task[name].append((receipts[receipt], 7*(progress-1) + pressure-1))
    distinct_by_task = defaultdict(Counter)
    examples = {}
    for name, generation, edits, commands, errors, graph, action in sorted(unique):
        distinct_by_task[name][action] += 1
        if action != "keep":
            examples.setdefault(action, dict(task=name, generation=int(generation), edits=int(edits),
                                             commands=int(commands), recent_errors=int(errors),
                                             graph_rework=(graph == "true")))
    cells, test, raw = defaultdict(lambda: [0, 0]), [], []
    for name, outcome in sorted(outcomes.items()):
        if not by_task[name] or outcome not in {"accepted", "rejected"}:
            continue
        _, idx = max(by_task[name])  # last checkpoint before first report, once per task
        target = int(outcome == "accepted")
        if name in HOLDOUT:
            test.append((name, idx, target))
        else:
            cells[idx][0] += 1
            cells[idx][1] += target
            raw.append((idx, target))
    if not raw:
        raise ValueError("no settled, signed training observations")
    memory = [[idx, *stats] for idx, stats in sorted(cells.items())]
    beta = refit(x, memory)
    expanded = fit(x[[i for i, _ in raw]], np.ones(len(raw)), np.array([y for _, y in raw]))
    np.testing.assert_allclose(beta, expanded, atol=1e-9)
    prior = (sum(y for _, y in raw)+1)/(len(raw)+2)
    held = [dict(task=n, cell=i, accepted=y, p=round(float(1/(1+np.exp(-x[i] @ beta))), 6)) for n,i,y in test]
    def brier(pred):
        return round(float(np.mean([(pred(item)-item['accepted'])**2 for item in held])), 6) if held else None
    return dict(swarm=swarm, graph_reader_candidates=refreshed_readers(data, swarm, outcomes, x),
                graph_reward="new upstream nodes plus one for a dependency rejected on first resolution; offline replay",
                graph_memory_base="explorer_memory.json plus delta_cells; no raw visits retained",
                target="first signed task resolution accepted under native keep policy",
                landmark="last generation-one checkpoint before first signed report", active=False,
                checkpoint_actions=dict(action_counts), distinct_checkpoints=len(unique),
                distinct_actions_by_task=distinct_by_task, example_disagreements=examples,
                observed_upstream_rework_by_task=dict(upstream_rework),
                tasks_with_disagreements=sorted(disagreement_tasks), tasks_resolved=len(outcomes),
                omitted_tasks=sorted(set(outcomes) - {n for n in by_task if by_task[n] and outcomes.get(n) in {'accepted','rejected'}}),
                train_tasks=len(raw), accepted_training_tasks=sum(y for _,y in raw),
                cell_schema=["7*(progress-1)+pressure-1", "tasks", "accepted"], cells=memory,
                frozen_listener_seed=109, logistic_ridge=1, weights_f32=beta.astype('<f4').tolist(),
                reserved_holdout=sorted(HOLDOUT), holdout=held, brier=brier(lambda h:h['p']),
                constant_brier=brier(lambda _:prior), constant_probability=prior)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--verify", type=Path)
    ap.add_argument("inputs", nargs="*")
    a = ap.parse_args()
    x = np.column_stack((features(), np.ones(49)))
    if a.verify:
        saved = json.loads(a.verify.read_text())
        np.testing.assert_array_equal(refit(x, saved["cells"]).astype('<f4'), saved["weights_f32"])
        prior = json.loads((HERE / "explorer_memory.json").read_text())["cells"]
        for head, old in zip(saved["graph_reader_candidates"], prior, strict=True):
            memory = np.zeros((49,2), dtype=np.int64)
            for degree, known, n, reward in old:
                memory[7*degree+known] = [n,reward]
            for idx,n,reward in head["delta_cells"]:
                memory[idx] += [n,reward]
            np.testing.assert_array_equal(fit_reader(memory,x).astype("<f4"),head["weights_f32"])
        print("Reproduced the outcome head and all three graph readouts from trimmed memory.")
    else:
        data, swarm, dest = a.inputs
        report = collect(Path(data), swarm, x)
        Path(dest).write_text(json.dumps(report, indent=2, sort_keys=True)+"\n")
        print({k: report[k] for k in ("checkpoint_actions", "train_tasks", "cells", "brier", "constant_brier")})


if __name__ == "__main__":
    main()
