"""Paired, population-wide evaluation. Run from the folder containing results/."""
import argparse
import importlib.util
import json
import math
from collections import Counter
from pathlib import Path
from statistics import mean, stdev

# A standalone Elora folder can bundle the current scorer alongside this file.
trust = Path(__file__).resolve().with_name("trust_score.py")
if not trust.is_file():
    trust = Path(__file__).resolve().parents[2] / "score.py"
spec = importlib.util.spec_from_file_location("trust_score", trust)
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)
base.TARGET = 0.60
ARMS = ("prior", "alone", "taught", "random", "sham", "tactical", "ensemble")
N = base.N


def positive(s):
    value = int(s)
    if value <= 0:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return value


def critical(n):
    # Two-sided Student t critical values at .975. Use the next smaller
    # available group count for nonstandard panel sizes (conservative).
    table = {2:12.7063, 3:4.3027, 4:3.1825, 5:2.7765, 6:2.5706, 7:2.4469,
             8:2.3647, 9:2.3061, 10:2.2622, 15:2.1448, 20:2.0931, 25:2.0639,
             30:2.0453, 40:2.0227, 50:2.0096, 100:1.9843, 1000:1.9624}
    return table[max(k for k in table if k <= n)]


def ci(values, paired=False):
    """Equal cluster sizes make an interval on cluster means sufficient."""
    avg = mean(values)
    half = critical(len(values))*stdev(values)/math.sqrt(len(values))
    low, high = avg-half, avg+half
    if not paired:
        low, high = max(0,low), min(1,high)
    return [base.pct(low), base.pct(high)]


def histogram(values):
    return {str(k): v for k,v in sorted(Counter(values).items())}


def by_cluster(wins, seeds):
    assert len(wins) == len(seeds)*N
    owners = [0]*N
    batches = []
    for j,seed in enumerate(seeds):
        part = wins[j*N:(j+1)*N]
        batches.append(mean(part))
        for i,win in enumerate(part):
            owners[(i+37*(seed % N)) % N] += win
    assert sum(owners) == sum(wins)
    return owners, batches


def paired(games, ref, seeds):
    delta = [int(x[0]==1)-int(y[0]==1) for x,y in zip(games,ref,strict=True)]
    owners,batches = by_cluster(delta,seeds)
    n = len(delta)
    d = mean(delta)
    half = 1.96*stdev(delta)/math.sqrt(n)
    better = sum(v > 0 for v in owners)
    worse = sum(v < 0 for v in owners)
    return dict(pairs=n, win_gain=delta.count(1), win_loss=delta.count(-1),
                win_delta_pp=base.pct(d), paired_95_pp=[base.pct(d-half),base.pct(d+half)],
                owner_95_pp=ci([v/len(seeds) for v in owners],paired=True),
                seed_95_pp=ci(batches,paired=True), seed_delta_pp=list(map(base.pct,batches)),
                owners_improved=better, owners_declined=worse, owners_tied=N-better-worse,
                owners_improved_pct=base.pct(better/N),
                owner_net_win_histogram=histogram(owners),
                same_game=sum(x==y for x,y in zip(games,ref,strict=True)))


def summarize(rows, games, seeds):
    result = base.summary(rows,games)
    wins = [int(x[0]==1) for x in games]
    owners,batches = by_cluster(wins,seeds)
    counts = result["totals"]
    result.update(
        accept_pct=base.pct(counts["Accept"]/counts["Eligible"]) if counts["Eligible"] else None,
        wins_by_owner=owners, owner_win_histogram=histogram(owners),
        owner_95_pct=ci([v/len(seeds) for v in owners]),
        seed_95_pct=ci(batches), seed_win_pct=list(map(base.pct,batches)))
    # The unrounded Wilson lower limit is computed in base.summary.
    result["clears_all_lower_bounds"] = (result["lower_above_target"] and
        min(result["owner_95_pct"][0],result["seed_95_pct"][0]) > base.pct(base.TARGET))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start",type=positive,default=340001)
    parser.add_argument("--batches",type=positive,default=20)
    parser.add_argument("--arms",nargs="+",default=ARMS)
    args = parser.parse_args()
    if args.batches < 2:
        parser.error("at least two paired batches are required")
    if "taught" not in args.arms or len(set(args.arms)) != len(args.arms):
        parser.error("list distinct arms including taught")
    if not all(a.replace("_","").isalnum() for a in args.arms):
        parser.error("use alphanumeric arm names with optional underscores")
    seeds = range(args.start,args.start+args.batches)
    rows = json.loads((base.ROOT/"batches.json").read_bytes())
    by_id = {(row["Seed"],row["Arm"]):row for row in rows}
    assert len(rows)==len(by_id)
    assert set(by_id)=={(s,a) for s in seeds for a in args.arms}
    for r in rows:
        assert all(type(r[k]) is int and 0 <= r[k] <= r["Eligible"]
                   for k in ("Accept","Switch","Hits","Disagree","Eligible")), r
        assert 0 < r["Plies"] and r["Eligible"] <= r["Plies"], r
    scores = {}
    refs = {}
    for arm in args.arms:
        panel = [by_id[s,arm] for s in seeds]
        games = [v for row in panel for v in base.inspect(row)]
        refs[arm] = games
        x = scores[arm] = summarize(panel,games,seeds)
        print(arm, x["win_pct"], x["win_95_pct"], "owner",x["owner_95_pct"],
              "seed",x["seed_95_pct"], "ms/1000",x["median_ms"])
    vs = scores["taught"]["vs"] = {}
    for arm in args.arms:
        if arm=="taught":
            continue
        p = vs[arm] = paired(refs["taught"],refs[arm],seeds)
        print("taught vs",arm,p["win_delta_pp"],"pp, owner",p["owner_95_pp"],
              "seed",p["seed_95_pp"],"owners improved",p["owners_improved"])
    out = dict(seeds=list(seeds), owner_count=N, games_per_owner=len(seeds),
               target_pct=base.pct(base.TARGET), scores=scores,
               acceptance="Accept divided by Eligible, null when there were no eligible decisions.",
               owner_note="Observed differences in win counts use short records per learner. "
               "An improved count does not establish an individual skill gain. "
               "For common controls the owner index matches the treated game.",
               intervals="Wilson intervals describe individual game proportions. "
               "The separate owner and seed intervals use Student t on equal-size cluster means. "
               "Neither is joint two-way clustering. Paired contrasts use wins per game, with stops counting zero.")
    (base.ROOT/"scores.json").write_text(json.dumps(out,indent=2,sort_keys=True)+"\n")


if __name__=="__main__":
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    main()
