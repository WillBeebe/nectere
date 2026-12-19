"""Score matched games from the trust folder. Stops are zero wins and half a point."""
import gzip
import json
import math
from pathlib import Path
from statistics import mean, median, stdev

ROOT = Path("results")
ARMS = ("tiny", "exact", "raw", "trust", "draft", "solo", "blind", "exchange")
SEEDS = range(130001, 130011)
N = 1000
TARGET = 0.444


def inspect(row):
    path = ROOT / "{Seed}-{Arm}.json.gz".format(**row)
    with gzip.open(path, "rt") as f:
        games = json.load(f)
    assert len(games) == N and [g["Game"] for g in games] == list(range(N)), path
    assert sum(len(g["Moves"]) for g in games) == row["Plies"], path
    assert math.isfinite(row["MS"]) and row["MS"] > 0, path
    out = []
    for i, g in enumerate(games):
        outcome = g["Outcome"]
        assert outcome in ("first_wins", "second_wins", "quiet_stop", "repetition_stop", "ply_cap"), path
        if outcome=="ply_cap":
            assert len(g["Moves"])==500
        win = outcome == ("first_wins" if i % 2 == 0 else "second_wins")
        points = 1 if win else 0.5 if outcome.endswith("_stop") or outcome=="ply_cap" else 0
        out.append((points, outcome, " ".join(g["Moves"])))
    for name, value in (("Wins", 1), ("Losses", 0), ("Stops", 0.5)):
        assert row[name] == sum(p == value for p, _, _ in out), (path, name)
    return out


def pct(x):
    return round(100 * x, 3)


def counts(games):
    n = len(games)
    caps = sum(o=="ply_cap" for _,o,_ in games)
    points = [p for p, _, _ in games]
    return dict(games=n, caps=caps, wins=points.count(1), losses=points.count(0), stops=points.count(0.5),
                win_pct=pct(points.count(1) / n), points=sum(points), points_pct=pct(mean(points)))


def summary(rows, games):
    result = counts(games)
    n = len(games)
    p = result["wins"] / n
    # Wilson interval against the fixed historical target, separate from paired inference.
    z = 1.96
    center = (p + z*z/(2*n)) / (1 + z*z/n)
    half = z * math.sqrt(p*(1-p)/n + z*z/(4*n*n)) / (1 + z*z/n)
    totals = {k: sum(row[k] for row in rows)
              for k in ("Plies", "Eligible", "Hits", "Disagree", "Accept", "Switch")}
    return dict(result, first=counts(games[::2]), second=counts(games[1::2]), totals=totals,
                accept_pct=pct(totals["Accept"]/totals["Disagree"]) if totals["Disagree"] else None,
                median_ms=round(median(row["MS"] for row in rows), 3),
                win_95_pct=[pct(center-half), pct(center+half)],
                vs_target_pp=pct(p-TARGET), above_target=p>TARGET, lower_above_target=center-half>TARGET)


def paired(games, reference):
    delta = []
    same_game = same_outcome = 0
    for (p, end, moves), (q, other, trace) in zip(games, reference, strict=True):
        delta.append(int(p == 1) - int(q == 1))
        same_game += (moves == trace and end == other)
        same_outcome += (end == other)
    d = mean(delta)
    radius = 1.96 * stdev(delta) / math.sqrt(len(delta))
    batches = [mean(delta[i:i+N]) for i in range(0, len(delta), N)]
    # Sensitivity check that treats the ten matched seed batches as independent units.
    batch_radius = 2.262 * stdev(batches) / math.sqrt(len(batches))
    return dict(win_gain=delta.count(1), win_loss=delta.count(-1), win_delta_pp=pct(d),
                paired_95_pp=[pct(d-radius), pct(d+radius)], same_game=same_game,
                same_outcome=same_outcome, seed_delta_pp=list(map(pct, batches)),
                seed_95_pp=[pct(d-batch_radius), pct(d+batch_radius)])


def main():
    rows = json.loads((ROOT / "batches.json").read_bytes())
    by_id = {(r["Seed"], r["Arm"]): r for r in rows}
    assert len(rows) == len(by_id) and set(by_id) == {(s, a) for s in SEEDS for a in ARMS}
    records, scores = {}, {}
    for arm in ARMS:
        batches = [by_id[s, arm] for s in SEEDS]
        records[arm] = [g for row in batches for g in inspect(row)]
        scores[arm] = summary(batches, records[arm])
    for arm, totals in scores.items():
        totals["vs"] = {other: paired(records[arm], records[other]) for other in ARMS if other != arm}
        print(arm, totals["win_pct"], "% wins,", totals["median_ms"], "ms per 1000")
    print("trust vs exact", scores["trust"]["vs"]["exact"])
    out = dict(seeds=list(SEEDS), target_pct=pct(TARGET), scores=scores)
    (ROOT / "scores.json").write_text(json.dumps(out, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    main()
