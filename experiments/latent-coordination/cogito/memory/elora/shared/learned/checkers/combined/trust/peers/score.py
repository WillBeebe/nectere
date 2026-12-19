"""Score the frozen recipients, keeping paired games together across directions."""
import importlib.util
import json
import math
from pathlib import Path
from statistics import mean, stdev


spec = importlib.util.spec_from_file_location("trust_score", Path(__file__).resolve().parents[1] / "score.py")
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)
base.TARGET = 0.5574

SEEDS = range(240001, 240011)
ARMS = ("prior", "A", "B", "A_taught", "B_taught", "A_sham", "B_sham", "both")


def index():
    """Check disjoint training sets and one record file per matched batch."""
    seen = set(SEEDS)
    histories = {}
    for name, start in (("A", 210001), ("B", 220001)):
        seeds = [x["Seed"] for x in json.loads(Path(name, "stats.json").read_bytes())]
        assert sorted(seeds) == list(range(start, start+56)), name
        assert seen.isdisjoint(seeds), name
        histories[name] = seeds
        seen.update(seeds)

    rows = json.loads((base.ROOT / "batches.json").read_bytes())
    batches = {(r["Seed"], r["Arm"]): r for r in rows}
    assert len(batches) == len(rows) and set(batches) == {(s, a) for s in SEEDS for a in ARMS}
    expected = {f"{s}-{a}.json.gz" for s, a in batches}
    assert {p.name for p in base.ROOT.glob("*.json.gz")} == expected
    for row in rows:
        assert 0 <= row["Switch"] <= row["Eligible"] <= row["Plies"]
        if row["Arm"].endswith(("_taught", "_sham")):
            assert 0 <= row["Accept"] <= row["Hits"] <= row["Disagree"] <= row["Eligible"]
    return histories, batches


def interval(delta):
    """One contrast per seed/game ID. Also treat whole batches as units."""
    n = len(delta)
    size = n // len(SEEDS)
    assert size in (base.N, base.N//2) and n == len(SEEDS)*size
    d = mean(delta)
    err = 1.96 * stdev(delta) / math.sqrt(n)
    blocks = [mean(delta[i:i+size]) for i in range(0, n, size)]
    batch_err = (2.010 if len(blocks) == 50 else 2.262) * stdev(blocks) / math.sqrt(len(blocks))
    return dict(pairs=n, win_delta_pp=base.pct(d),
                paired_95_pp=[base.pct(d-err), base.pct(d+err)],
                seed_95_pp=[base.pct(d-batch_err), base.pct(d+batch_err)],
                seed_delta_pp=list(map(base.pct, blocks)))


def contrast(delta):
    return dict(interval(delta), first=interval(delta[::2]), second=interval(delta[1::2]))


def main():
    if not __debug__:
        raise RuntimeError("Scoring requires assertions")
    histories, batches = index()
    games, scores, wins = {}, {}, {}
    for arm in ARMS:
        rows = [batches[s, arm] for s in SEEDS]
        # Parent inspector enforces IDs 0..999, validates plies and tallies, and
        # maps even IDs to moving first and odd IDs to moving second.
        games[arm] = [g for row in rows for g in base.inspect(row)]
        result = base.summary(rows, games[arm])
        scores[arm] = result
        wins[arm] = [int(p == 1) for p, _, _ in games[arm]]
        print(f"{arm:9s} {result['win_pct']:5.2f}%  {result['median_ms']:7.2f} ms/1000")
    for arm in ARMS:
        scores[arm]["vs"] = {ref: base.paired(games[arm], games[ref]) for ref in ARMS if ref != arm}

    # Same test positions and colors in both directions. Average the two
    # within-game contrasts before estimating the sampling uncertainty.
    teaching = {}
    for label, refs in (("before", ("A", "B")), ("sham", ("A_sham", "B_sham")), ("prior", ("prior", "prior"))):
        deltas = []
        for recipient, ref in zip(("A_taught", "B_taught"), refs, strict=True):
            diff = [a-b for a,b in zip(wins[recipient], wins[ref], strict=True)]
            deltas.append(diff)
            scores[recipient]["vs"][ref].update(contrast(diff))
        both = [(a+b)/2 for a,b in zip(*deltas, strict=True)]
        effect = contrast(both)
        teaching[label] = effect
        print(f"Mean taught vs {label}: {effect['win_delta_pp']:+.3f} pp, paired 95% {effect['paired_95_pp']}")
    out = dict(seeds=list(SEEDS), training_and_selection_seeds=histories,
               target_pct=base.pct(base.TARGET), scores=scores, teaching=teaching)
    (base.ROOT / "scores.json").write_text(json.dumps(out, sort_keys=True, indent=2) + "\n")


if __name__ == "__main__":
    main()
