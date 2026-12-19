"""Audit hard-capped game budgets, all scheduling decisions and paired comparisons."""
import json
from pathlib import Path

import audit
import policy
import score

BUDGET = 430_847_247
PER_GAME = BUDGET // 256


def validate(g):
    arm = g["arm"]
    if arm not in ("learned", "strict", "cost"):
        return 0
    count = 0
    for t, group in zip(g["trace"], g["decisions"], strict=True):
        for d, used, cost, gain, positive, go in group:
            # Only the cumulative cost of completed passes enters the policy.
            p = score.CREDIT
            avail = t[3]
            if arm == "cost":
                threshold = 1.5
            else:
                threshold = (1.10 if gain >= .0145 else 1.28 if gain >= .004 else
                             2.35 if gain < 0 or positive < .03 else 1.65)
                fraction = max(0., (avail - 2*p)/(4*p))
                threshold = 1+(threshold-1)*(1-.8*fraction)
            assert ((avail-used) >= threshold*cost) == go
            count += 1
    return count


def key(g):
    return g["arm"], g["opening"], g["white"]


def run(fresh):
    stem = "fresh_" if fresh else ""
    loans = Path(stem + "strict.jsonl")
    ids = range(577,705) if fresh else range(449,577)
    lines = json.loads(Path("openings.json" if fresh else "../openings.json").read_text())
    games = {}
    plies = decisions = 0
    records = []
    source = "fresh.jsonl" if fresh else "games.jsonl"
    for g in audit.rows(source):
        decisions += validate(g)
        if g["arm"] in ("uniform","always_deep","learned"):
            games[key(g)] = g
    if not fresh:
        for a,path in score.HISTORICAL.items():
            for g in audit.rows(Path("..")/path):
                if g["arm"] == a:
                    games[key(g)] = g
    for g in audit.rows(loans):
        a,i,w = key(g)
        assert a == "strict" and i in ids and type(w) is bool and key(g) not in games
        assert g["opponent"] == "sf1024"
        assert sum(t[1] for t in g["trace"]) <= PER_GAME
        decisions += validate(g)
        record,n = score.replay(g,lines[i-ids.start])
        records.append(record)
        plies += n
        games[key(g)] = g
    assert len(records)==256 and len(games)==1024
    Path(stem+"strict.pgn").write_text("\n\n".join(records)+"\n\n")
    result = score.report(games,ids,["strict","uniform","always_deep","learned"],"strict")
    already = json.loads(Path(stem+"scores.json").read_text())["combined"]["arms"]
    for a in ["uniform","always_deep","learned"]:
        assert json.loads(json.dumps(result["arms"][a])) == already[a]
    strict = result["arms"]["strict"]
    high = max(sum(t[1] for t in g["trace"]) for g in games.values() if g["arm"]=="strict")
    assert high <= PER_GAME and strict["nodes"] <= BUDGET
    result.update(verified_strict_plies=plies, verified_all_policy_calls=decisions,
                  per_game_cap=PER_GAME, maximum_actual_game=high, total_cap=BUDGET,
                  headroom=BUDGET-strict["nodes"])
    return result,games


if __name__ == "__main__":
    primary,p = run(False)
    fresh,f = run(True)
    merged = {**p,**f}
    all_ids = range(449,705)
    arms = ["strict","learned","uniform","always_deep"]
    pooled = score.report(merged,all_ids,arms,"strict")
    pooled["paired"].update(score.report(merged,all_ids,arms,"learned")["paired"])
    report = dict(primary=primary, fresh=fresh, pooled=pooled)
    Path("strict_scores.json").write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
    for k,r in report.items():
        print(k,{a:(x["wins"],x["draws"],x["nodes"]) for a,x in r["arms"].items()})
