"""Score one 1,000-player panel from results/ in the current working directory."""
import argparse
import gzip
import json
import math
import re
from collections import Counter
from pathlib import Path
from statistics import mean, median, stdev

ROOT = Path("results")
N = 1000
TARGET = 0.80
COLUMNS = ("Plies", "Eligible", "Hits", "Disagree", "Accept", "Switch")
STOPS = {"repetition_stop", "quiet_stop", "ply_cap"}


def pct(x):
    return round(100*x, 3)


def interval(values, difference=False):
    """Equal-size clusters. For missing sizes take the next smaller group count."""
    n = len(values)
    if n < 2:
        return None
    t = {2:12.7063, 3:4.3027, 4:3.1825, 5:2.7765, 6:2.5706, 7:2.4469,
         8:2.3647, 9:2.3061, 10:2.2622, 15:2.1448, 20:2.0931, 25:2.0639,
         30:2.0453, 40:2.0227, 50:2.0096, 100:1.9843, 1000:1.9624}
    half = t[max(k for k in t if k <= n)]*stdev(values)/math.sqrt(n)
    avg = mean(values)
    low, high = avg-half, avg+half
    if not difference:
        low, high = max(0, low), min(1, high)
    return [pct(low), pct(high)]


def histogram(values):
    return {str(k): n for k, n in sorted(Counter(values).items())}


def read_panel(seeds, arms):
    rows = json.loads((ROOT / "batches.json").read_bytes())
    by_key = {}
    for r in rows:
        key = r["Seed"], r["Arm"]
        assert type(r["Seed"]) is int and key not in by_key, key
        assert all(type(r[k]) is int and r[k] >= 0
                   for k in (*COLUMNS, "Wins", "Losses", "Stops")), r
        assert r["Wins"] + r["Losses"] + r["Stops"] == N, r
        assert 0 < r["Plies"] <= 500*N and r["Eligible"] <= r["Plies"], r
        # The arena counts changes to the proposal for both colors.
        assert r["Switch"] <= r["Plies"], r
        assert all(r[k] <= r["Eligible"] for k in ("Hits", "Disagree", "Accept")), r
        assert math.isfinite(r["MS"]) and r["MS"] > 0, r
        by_key[key] = r
    expected = {(s, a) for s in seeds for a in arms}
    assert set(by_key) == expected, f"Unexpected or missing batches {set(by_key) ^ expected}"
    return by_key


def inspect(row):
    path = ROOT / "{Seed}-{Arm}.json.gz".format(**row)
    with gzip.open(path, "rt") as f:
        games = json.load(f)
    assert len(games) == N and sum(len(g["Moves"]) for g in games) == row["Plies"], path
    records = []
    for lane, g in enumerate(games):
        outcome, moves = g["Outcome"], g["Moves"]
        assert g["Game"] == lane and isinstance(moves, list) and 0 < len(moves) <= 500, path
        assert outcome in STOPS or outcome in ("first_wins", "second_wins"), path
        assert outcome != "ply_cap" or len(moves) == 500, path
        own_win = outcome == ("first_wins" if lane % 2 == 0 else "second_wins")
        # Preserve the trace for exact matched-game counts. Stop is never a win.
        records.append((int(own_win), outcome, " ".join(moves)))
    assert sum(w for w, _, _ in records) == row["Wins"], path
    assert sum(o in STOPS for _, o, _ in records) == row["Stops"], path
    return records


def color_counts(records):
    n = len(records)
    wins = sum(r[0] for r in records)
    stops = sum(r[1] in STOPS for r in records)
    return dict(games=n, wins=wins, losses=n-wins-stops, stops=stops, win_pct=pct(wins/n),
                caps=sum(r[1] == "ply_cap" for r in records))


def owner_counts(records, rows):
    owners = [0]*N
    for j, r in enumerate(rows):
        offset = 37*(r["Seed"] % N)
        for i in range(N):
            owners[(i+offset) % N] += records[j*N+i][0]
    assert sum(owners) == sum(r["Wins"] for r in rows)
    return owners


def summarize(rows, records):
    n = N*len(rows)
    wins = sum(r["Wins"] for r in rows)
    stops = sum(r["Stops"] for r in rows)
    rates = [r["Wins"]/N for r in rows]
    p = wins/n
    z = 1.96
    center = (p+z*z/(2*n))/(1+z*z/n)
    half = z*math.sqrt(p*(1-p)/n+z*z/(4*n*n))/(1+z*z/n)
    totals = {k: sum(r[k] for r in rows) for k in COLUMNS}
    result = dict(games=n, wins=wins, losses=n-wins-stops, stops=stops, win_pct=pct(p),
                  win_95_pct=[pct(center-half), pct(center+half)],
                  above_target=p > TARGET, lower_above_target=center-half > TARGET,
                  vs_target_pp=pct(p-TARGET), totals=totals,
                  accept_pct=pct(totals["Accept"]/totals["Eligible"]) if totals["Eligible"] else None,
                  median_ms=round(median(r["MS"] for r in rows), 3),
                  seed_win_pct=list(map(pct, rates)), seed_95_pct=interval(rates),
                  clears_all_lower_bounds=None)
    if records is not None:
        owners = owner_counts(records, rows)
        result.update(first=color_counts(records[::2]), second=color_counts(records[1::2]),
                      caps=sum(r[1] == "ply_cap" for r in records), wins_by_owner=owners,
                      owner_win_histogram=histogram(owners),
                      owner_95_pct=interval([w/len(rows) for w in owners]))
        if len(rows) > 1:
            result["clears_all_lower_bounds"] = (result["lower_above_target"] and
                min(result["owner_95_pct"][0], result["seed_95_pct"][0]) > pct(TARGET))
    return result


def contrast(rows, other, focus, ref):
    rates = [(r["Wins"]-s["Wins"])/N for r, s in zip(rows, other, strict=True)]
    d = mean(rates)
    out = dict(win_delta_pp=pct(d), seed_95_pp=interval(rates, True),
               seed_delta_pp=list(map(pct, rates)), net_wins=sum(r["Wins"]-s["Wins"]
               for r, s in zip(rows, other, strict=True)))
    if focus is None:
        return out
    delta = [x[0]-y[0] for x, y in zip(focus, ref, strict=True)]
    assert sum(delta) == out["net_wins"]
    owners = [x-y for x, y in zip(owner_counts(focus, rows), owner_counts(ref, other), strict=True)]
    half = 1.96*stdev(delta)/math.sqrt(len(delta))
    better = sum(w > 0 for w in owners)
    out.update(pairs=len(delta), win_gain=delta.count(1), win_loss=delta.count(-1),
               paired_95_pp=[pct(d-half), pct(d+half)],
               owner_95_pp=interval([w/len(rows) for w in owners], True),
               owners_improved=better, owners_declined=sum(w < 0 for w in owners),
               owners_tied=owners.count(0), owners_improved_pct=pct(better/N),
               owner_net_win_histogram=histogram(owners),
               same_game=sum(x == y for x, y in zip(focus, ref, strict=True)))
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=int, required=True)
    parser.add_argument("--batches", type=int, required=True)
    parser.add_argument("--arms", nargs="+", required=True)
    parser.add_argument("--focus", required=True)
    parser.add_argument("--compact", action="store_true", help="Batch counts only, no game validation")
    args = parser.parse_args()
    if args.start < 0 or args.batches < 1:
        parser.error("use a nonnegative start and at least one batch")
    if args.focus not in args.arms or len(set(args.arms)) != len(args.arms):
        parser.error("list distinct arms including the focus")
    if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", arm) for arm in args.arms):
        parser.error("invalid arm name")
    seeds = range(args.start, args.start+args.batches)
    by_key = read_panel(seeds, args.arms)
    scores = {}
    focus_rows = focus_games = None
    if args.compact:
        print("Batch counts only. No game validation or owner estimates.")
    for arm in [args.focus] + [a for a in args.arms if a != args.focus]:
        rows = [by_key[s, arm] for s in seeds]
        games = None if args.compact else [g for r in rows for g in inspect(r)]
        result = scores[arm] = summarize(rows, games)
        print(arm, result["win_pct"], result["win_95_pct"], "seed", result["seed_95_pct"],
              "owner", result.get("owner_95_pct"), "ms/1000", result["median_ms"])
        if arm == args.focus:
            focus_rows, focus_games = rows, games
            result["vs"] = {}
        else:
            p = contrast(focus_rows, rows, focus_games, games)
            scores[args.focus]["vs"][arm] = p
            print(args.focus, "vs", arm, p["win_delta_pp"], "pp", p.get("paired_95_pp"),
                  "seed", p["seed_95_pp"], "owner", p.get("owner_95_pp"))
    out = dict(seeds=list(seeds), focus=args.focus, owner_count=N, games_per_owner=len(seeds),
               target_pct=pct(TARGET), scores=scores, compact=args.compact,
               validation=("Batch counts only. No game validation or owner estimates." if args.compact
                           else "Checked outcomes, lane order and ply counts against game records. "
                                "Legal replay is a separate check."),
               intervals="Wilson win fractions count every stop as zero wins. Matched game "
                         "contrasts use normal intervals. Separate Student t intervals by seed "
                         "and recipient are sensitivity checks. One seed has no seed interval.")
    (ROOT / "scores.json").write_text(json.dumps(out, indent=2, sort_keys=True, allow_nan=False)+"\n")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    main()
