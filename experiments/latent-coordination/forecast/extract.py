"""Read Nectere board metadata in order, retaining only numeric prefixes without identifiers."""

import argparse
import json
import math
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import datetime
from pathlib import Path

FEATURES = [
    "seconds_to_report",
    "report_bytes",
    "swarm_age",
    "events_since_claim",
    "workers",
    "verifiers",
    "declared",
    "other_in_progress",
    "awaiting_review",
    "prior_reviews",
    "prior_dissents",
    "prior_retries",
    "prior_interventions",
    "prior_posts",
    "prior_review_seconds_mean",
]
TARGETS = ["first_review_dissent", "first_review_over_60s"]
# Do not read messages, artifacts, prompts, actor names, decision digests or task bodies.
QUERY = """
SELECT seq, action, task_name,
    json_extract(CAST(entry_json AS TEXT), '$.timestamp'),
    json_extract(CAST(entry_json AS TEXT), '$.meta.generation'),
    json_extract(CAST(entry_json AS TEXT), '$.meta.role'),
    json_extract(CAST(entry_json AS TEXT), '$.meta.count'),
    json_extract(CAST(entry_json AS TEXT), '$.meta.size'),
    json_extract(CAST(entry_json AS TEXT), '$.meta.outcome'),
    json_extract(CAST(entry_json AS TEXT), '$.meta.dissent')
FROM board_entries WHERE swarm_id = ? ORDER BY seq
"""


def extract(events):
    """Freeze a vector at the first completed generation-one report. Label later."""
    counts = Counter()
    current, pending, frozen = {}, {}, {}
    seen, rows = set(), []
    start = last_seq = None
    review_seconds = []
    for seq, action, name, stamp, generation, role, number, size, outcome, dissent in events:
        if last_seq is not None and seq != last_seq + 1:
            raise ValueError("non-contiguous board")
        last_seq = seq
        t = datetime.fromisoformat(stamp).timestamp()
        if start is None:
            if action != "goal_created":
                raise ValueError("missing goal")
            start = t
        if action == "member_spawned" and role in ("worker", "verifier"):
            counts[role] += 1
        elif action == "tasks_batch_created":
            counts["declared"] += int(number)
        elif action == "task_created":
            counts["declared"] += 1
        elif action == "post":
            counts["posts"] += 1
        elif action in {"model_escalated", "healer_swap_stalled_witness", "ready_task_starved"}:
            counts["interventions"] += 1
        elif action == "task_claimed" and name:
            pending.pop(name, None)
            frozen.pop(name, None)
            current[name] = (t, seq, int(generation))
            if int(generation) > 1:
                counts["retries"] += 1
        elif action == "work_reported" and name:
            claim = current.pop(name, None)
            if claim and claim[2] == 1 and name not in seen:
                seen.add(name)
                counts["generation_one_reports"] += 1
                if outcome == "completed" and t >= claim[0] and size is not None:
                    x = [
                        t - claim[0],
                        int(size),
                        max(0, t - start),
                        seq - claim[1],
                        counts["worker"],
                        counts["verifier"],
                        counts["declared"],
                        len(current),
                        len(pending),
                        counts["reviews"],
                        counts["dissents"],
                        counts["retries"],
                        counts["interventions"],
                        counts["posts"],
                        sum(review_seconds) / max(1, len(review_seconds)),
                    ]
                    frozen[name] = (t, [math.log1p(v) for v in x])
                    counts["eligible"] += 1
            pending.setdefault(name, t)
        elif action == "witness_reviewed" and name:
            previous = pending.pop(name, None)
            if previous is not None and t >= previous:
                review_seconds.append(t - previous)
            sample = frozen.pop(name, None)
            answer = str(dissent).lower()
            if answer in {"true", "false"}:
                counts["reviews"] += 1
                counts["dissents"] += int(answer == "true")
                if sample and t >= sample[0]:
                    rows.append((t, [sample[1], [int(answer == "true"), int(t - sample[0] > 60)]]))
        elif (
            action
            in {"task_finalized", "task_skipped", "task_cancelled", "task_superseded", "task_split"}
            and name
        ):
            for d in (current, pending, frozen):
                d.pop(name, None)
    return start, rows, {k: counts[k] for k in ("generation_one_reports", "eligible")}


def collect(roots):
    swarms = {}
    totals = Counter()
    for root in roots:
        for path in sorted(root.glob("*/nexum.db")):
            with closing(
                sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=3)
            ) as db:
                db.execute("PRAGMA query_only=ON")
                db.execute("BEGIN")
                ids = db.execute("SELECT swarm_id FROM swarm_meta").fetchall()
                for (swarm,) in ids:
                    if swarm in swarms:
                        raise ValueError("duplicate swarm, provide one copy only")
                    start, rows, counts = extract(db.execute(QUERY, (swarm,)))
                    totals.update(counts)
                    totals["boards"] += 1
                    swarms[swarm] = (start, rows)
    # Dates and names stay out of the snapshot. Array order is start order.
    ordered = sorted((s for s in swarms.values() if s[1]), key=lambda s: s[0])
    if len(ordered) < 9:
        raise ValueError("too few swarms for a two-way time split")
    cut = 2 * len(ordered) // 3
    boundary = ordered[cut][0]
    groups = []
    for i, (_, rows) in enumerate(ordered):
        usable = [sample for t, sample in rows if i >= cut or t < boundary]
        totals["overlap_removed"] += len(rows) - len(usable)
        groups.append(usable)
    return {
        "groups": groups,
        "cut": cut,
        "features": FEATURES,
        "targets": TARGETS,
        "totals": dict(totals),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "roots", nargs="+", type=Path, help="one or more Nectere swarms/ directories"
    )
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    if not all(root.is_dir() for root in args.roots):
        parser.error("missing input directory")
    data = collect(args.roots)
    with args.out.open("x") as f:
        json.dump(data, f, separators=(",", ":"), allow_nan=False)
    print(
        data["totals"],
        "usable boards",
        len(data["groups"]),
        "reviewed",
        sum(map(len, data["groups"])),
    )
