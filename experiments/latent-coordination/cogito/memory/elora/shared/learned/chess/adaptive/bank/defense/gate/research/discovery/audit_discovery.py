"""Independently check the seven frozen policies and their shared decision prefixes."""
from collections import Counter
import gzip
import json
import math
import multiprocessing as mp
from pathlib import Path
import random
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from check import admission, check, defense, target, verify

ROOT = Path("research/discovery")
ARMS = ("gate", "rest8", "release", "skip", "thin0", "thin1", "thin2")
FIELDS = ("moves", "trace", "decisions", "guard", "routing", "result", "termination")


def prefix(g, ref):
    """The probe and available credit are observed before an intervention."""
    for i, r in enumerate(g["routing"]):
        s = ref["routing"][i]
        t, u = g["trace"][i], ref["trace"][i]
        a, b = g["decisions"][i], ref["decisions"][i]
        check(r[:1] == s[:1], "different pre-call gate score")
        if r and r[1] != s[1]:
            cut = 6 + 2*i + int(not g["white"])
            check(g["moves"].split()[:cut] == ref["moves"].split()[:cut], "different prefix")
            check(t[3] == u[3] and t[5:8] == u[5:8] and a[0][:-1] == b[0][:-1], "different probe")
            return True
        check(t[:4]+t[5:] == u[:4]+u[5:] and a == b and r == s, "different search before split")
    check(g["moves"] == ref["moves"], "different moves without a split")
    return False


def extra(g, gate, rest, line, threshold, p):
    arm = g["arm"]
    _, plies = defense.replay(g, line)
    stats = Counter(games=1, plies=plies, reused=int(g.get("reused", False)), prefixes=1)
    spent = until = 0
    changed = False
    if arm.startswith("thin"):
        check(g["probability"] == p, "different thinning probability")
        seed = 403011 + int(arm[-1])*10000000 + g["opening"]*1024 + int(g["white"])*512
    rows = zip(g["trace"], g["decisions"], g["guard"], g["routing"], strict=True)
    for i, (t, steps, info, r) in enumerate(rows):
        cap = t[3]
        if i < 42 or not steps:
            check(r == [] and info == ([cap, None] if steps else []), "ineligible call")
            soft = cap
        else:
            score, awake, soft, pred = r
            check(math.isfinite(score), "invalid gate score")
            proposal = score >= threshold
            k = stats["eligible"]
            expected = proposal
            if arm.startswith("thin"):
                expected = proposal and random.Random(seed+i).random() < p
            elif proposal and k >= until:
                until = k+8
            elif proposal:
                # The first blocked proposal switches sides exactly once.
                # Subsequent proposals follow the original arm's clock.
                expected = (not changed) if arm == "release" else changed
                changed = True
            check(awake is expected and awake == (pred is not None), "wrong defender state")
            check(info == [soft, pred] and soft == target(i, spent, cap, t[7], pred), "wrong target")
            stats["eligible"] += 1
            stats["awake"] += int(awake)
            stats["overrides"] += int(awake != proposal)
        admission(soft, steps, t[2], t[1], t[9], t[10], cap)
        spent += t[1]
    stats["nodes"] = spent
    stats["diverged"] = int(prefix(g, gate))
    if rest is not None:
        stats["rest_diverged"] = int(prefix(g, rest))
        stats["interventions"] = int(changed)
        key = "rest_diverged" if arm == "release" else "diverged"
        check(stats[key] == int(changed), "intervention mismatch")
    return stats


def audit(job):
    arm, key, raw, control, pause, line, threshold, p = job
    try:
        g = json.loads(raw)
        gate = json.loads(control) if control else None
        rest = json.loads(pause) if pause else None
        if g.get("reused"):
            sources = [gate, rest] if arm == "release" else [gate]
            check(any(s and all(g[f] == s[f] for f in FIELDS) for s in sources), "invalid reuse")
        stats = (verify(g, gate, threshold, line) if arm in ("gate", "rest8")
                 else extra(g, gate, rest, line, threshold, p))
        return arm, stats
    except Exception as exc:
        raise ValueError(f"{arm} {key}: {exc}") from exc


def jobs():
    lines = json.loads((ROOT/"openings.json").read_text())
    threshold = json.loads(Path("config.json").read_text())["threshold"]
    p = json.loads((ROOT/"plan.json").read_text())["probability"]
    check(len(lines) == 512 and 0 <= p <= 1 and math.isfinite(threshold), "invalid plan")
    expected = {(i,w) for i in range(1217,1729) for w in (True,False)}
    gate, rest = {}, {}
    for arm in ARMS:
        seen = set()
        with gzip.open(ROOT/f"{arm}.jsonl.gz","rb") as stream:
            for raw in stream:
                g = json.loads(raw)
                idx, w = key = g["opening"], g["white"]
                check(type(idx) is int and type(w) is bool and key in expected and key not in seen,
                      f"invalid game identity {arm} {key}")
                check(g["arm"] == arm and g["opponent"] == "sf1024", "invalid players")
                seen.add(key)
                if arm == "gate":
                    gate[key] = raw
                if arm == "rest8":
                    rest[key] = raw
                yield (arm, key, raw, gate[key] if arm != "gate" else None,
                       rest[key] if arm in ("release","skip") else None, lines[idx-1217], threshold, p)
        check(seen == expected, f"incomplete {arm} panel")


def main(workers):
    report = {arm:Counter() for arm in ARMS}
    with mp.Pool(workers) as pool:
        for arm, stats in pool.imap(audit, jobs(), chunksize=8):
            report[arm].update(stats)
    check(report["skip"]["interventions"] == report["release"]["interventions"]
          == report["rest8"]["diverged"], "intervention count differs")
    (ROOT/"audit.json").write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
    print(sum(report.values(), Counter()))


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv)>1 else 4)
