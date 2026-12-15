"""Print local, aggregate cohort counts. Does not contact a service."""
import argparse
import json
from pathlib import Path
from statistics import median

SPECIALIST = 'cross-repo-conductor'


def summarize(records):
    # One unit per swarm. Retain the earliest qualifying planning opportunity,
    # including declined or ignored assignments. Never group by actual uptake.
    first = {}
    for row in records:
        if not (row.get("pilot") and row.get("recommendation") == SPECIALIST
                and row.get("reason") == "repository_handoff"
                and row.get("mode") in {"observe", "suggest"}
                and row.get("run") and not row.get("review_step")):
            continue
        prev = first.get(row["run"])
        if prev is None or (row["first_seen"], row["id"]) < (prev["first_seen"], prev["id"]):
            first[row["run"]] = row
    result = {}
    for arm in ("observe", "suggest"):
        rows = [r for r in first.values() if r["mode"] == arm]
        accepted = [r for r in rows if r.get("state") == "accepted"]
        timed = [r["work_ms"] for r in accepted if r.get("work_ms") is not None]
        result[arm] = {
            "eligible_runs": len(rows),
            "advice_rendered": sum(bool(r.get("offered")) for r in rows),
            "declined": sum(bool(r.get("declined")) for r in rows),
            "specialist_assigned": sum(r.get("selected") == SPECIALIST for r in rows),
            "specialist_claimed": sum(r.get("selected") == SPECIALIST and bool(r.get("claimed")) for r in rows),
            "any_report": sum(bool(r.get("reported")) for r in rows),
            "review_dissent": sum(bool(r.get("dissent")) for r in rows),
            "recorded_rework": sum(r.get("rework", 0) > 0 for r in rows),
            "accepted": len(accepted),
            "accepted_timed": len(timed),
            "median_claim_to_report_ms_if_accepted": median(timed) if timed else None,
        }
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ledger", type=Path)
    args = parser.parse_args()
    if args.ledger.stat().st_size > 4 << 20:
        parser.error("expected a bounded v1 ledger")
    print(json.dumps(summarize(json.loads(args.ledger.read_text())), indent=2))
