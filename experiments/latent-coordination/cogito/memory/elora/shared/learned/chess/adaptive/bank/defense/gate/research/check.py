"""Independently replay the chess records and reconstruct the eligibility clock."""
from collections import Counter
import json
import math
import multiprocessing as mp
from pathlib import Path
import random
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import common
from audit_gate import admission, target
from score_gate import check, defense, openings

ROOT = Path("research")
PANELS = ("screen", "tune", "target", "fresh")
WINDOWS = {f"{a}{n}": (a == "hold", n) for a in ("hold", "rest") for n in (2, 4, 8)}


def verify(g, control, threshold, line):
    arm, idx, white = g["arm"], g["opening"], g["white"]
    check(arm in WINDOWS or arm in ("gate", "matched"), "unknown policy")
    check(g["opponent"] == "sf1024" and type(white) is bool, "bad match metadata")
    _, plies = defense.replay(g, line)
    state, duration = WINDOWS.get(arm, (None, 1))
    stats = Counter(games=1, plies=plies, reused=int(g.get("reused", False)))
    # A window ends at an exclusive index on the list of eligible decisions.
    until = spent = 0
    split = None
    rows = zip(g["trace"], g["decisions"], g["guard"], g["routing"], strict=True)
    for i, (t, steps, info, route) in enumerate(rows):
        cap = t[3]
        if i < 42 or not steps:
            check(route == [] and info == ([cap, None] if steps else []), "ineligible route")
            soft = cap
        else:
            score, awake, soft, prediction = route
            check(math.isfinite(score), "invalid score")
            eligible = stats["eligible"]
            if arm == "matched":
                p = g["probability"]
                coin = random.Random(370091 + idx*1024 + int(white)*512 + i).random()
                check(0 <= p <= 1 and score == coin, "incorrect random draw")
                expected = coin < p
            elif eligible < until:
                expected = state
                stats["forced"] += 1
                stats["overrides"] += int(expected != (score >= threshold))
            else:
                expected = score >= threshold
                if expected:
                    until = eligible + duration
            check(awake is expected and awake == (prediction is not None), "wrong defender state")
            check(info == [soft, prediction] and soft == target(i, spent, cap, t[7], prediction),
                  "incorrect soft target")
            stats["eligible"] += 1
            stats["awake"] += int(awake)
        admission(soft, steps, t[2], t[1], t[9], t[10], cap)
        spent += t[1]
        # Check agreement through the probe that caused the first different call.
        if split is None and control is not None:
            u, ref = control["trace"][i], control["routing"][i]
            check(bool(route) == bool(ref), "eligible prefix differs")
            if route and arm != "matched":
                check(route[0] == ref[0], "switch score changed before divergence")
            if route and route[1] != ref[1]:
                split = 6 + 2*i + int(not white)
                check(t[3] == u[3] and t[5:8] == u[5:8] and
                      steps[0][:-1] == control["decisions"][i][0][:-1], "different probe")
            else:
                check(t[:4]+t[5:] == u[:4]+u[5:] and route[1:] == ref[1:] and
                      steps == control["decisions"][i], "different search prefix")
    check(spent <= 1682997, "hard limit exceeded")
    if control is not None:
        check(g["moves"].split()[:split] == control["moves"].split()[:split],
              "different moves before first intervention")
        stats["prefixes"] = 1
        stats["diverged"] = int(split is not None)
    if stats["reused"]:
        check(arm in WINDOWS and split is None, "incorrect control reuse")
    stats["nodes"] = spent
    return stats


def worker(job):
    label, text, ref, threshold, line = job
    try:
        return label, verify(json.loads(text), json.loads(ref) if ref else None, threshold, line)
    except Exception as e:
        raise ValueError(f"{label}: {e}") from e


def jobs():
    lines, _ = openings(False)
    lines.update(enumerate(json.loads((ROOT/"openings.json").read_text()), 961))
    threshold = json.loads(Path("config.json").read_text())["threshold"]
    controls = {}
    for path in (Path("games.jsonl"), Path("holdout.jsonl"), ROOT/"fresh.jsonl"):
        with path.open() as f:
            for text in f:
                g = json.loads(text)
                if g["arm"] == "gate":
                    key = g["opening"], g["white"]
                    check(key not in controls, "duplicate control")
                    controls[key] = text
    for panel in PANELS:
        seen = set()
        with (ROOT/f"{panel}.jsonl").open() as f:
            for text in f:
                g = json.loads(text)
                arm, idx, w = key = g["arm"], g["opening"], g["white"]
                check(type(idx) is int and key not in seen, f"bad key {key}")
                seen.add(key)
                ref = None if arm == "gate" else controls[idx,w]
                yield (panel, *key), text, ref, threshold, lines[idx]
        check(seen, f"empty panel {panel}")


def main(workers):
    report = {panel: Counter() for panel in PANELS}
    with mp.Pool(workers) as pool:
        for (panel, arm, idx, white), stats in pool.imap(worker, jobs(), chunksize=8):
            report[panel].update(stats)
    (ROOT/"check.json").write_text(json.dumps(report, indent=2, sort_keys=True)+"\n")
    print(sum((r for r in report.values()), Counter()))


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv)>1 else 4)
