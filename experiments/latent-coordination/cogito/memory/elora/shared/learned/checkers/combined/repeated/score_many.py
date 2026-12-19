"""Run in combined/. Compare paired win indicators, retaining all stops."""
import json
import sys
from pathlib import Path
from statistics import median

sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
from audit import read_games
from score import read, compare


def outcomes(row):
    games = read_games('roll/{Seed}-{Arm}.json.gz'.format(**row))
    assert len(games)==1000 and row["Plies"]==sum(len(g["Moves"]) for g in games)
    won = [g["Outcome"] == ("first_wins" if i%2==0 else "second_wins") for i,g in enumerate(games)]
    stops = sum(g["Outcome"].endswith("_stop") for g in games)
    assert sum(won)==row["Wins"] and stops==row["Stops"] and row["Losses"]==1000-sum(won)-stops
    return won


def panels(data):
    seeds = sorted({row["Seed"] for row in data})
    assert len(seeds)==3
    scores, wins = {}, {}
    for arm in sorted({row["Arm"] for row in data}):
        samples = sorted([r for r in data if r["Arm"]==arm], key=lambda r:r["Seed"])
        assert [r["Seed"] for r in samples]==seeds
        wins[arm]=[v for r in samples for v in outcomes(r)]
        assert len(wins[arm])==3000
        totals={k:sum(x[k] for x in samples) for k in
                ("Wins","Losses","Stops","Plies","Queries","Consultations","Hits","Overrides")}
        assert totals["Queries"]==0
        scores[arm]=dict(totals, median_ms=median(x["MS"] for x in samples),
                         win_pct=round(100*totals["Wins"]/3000,2))
    for arm,result in scores.items():
        result["win_difference"]={ref:compare(wins[arm],values)
                                   for ref,values in wins.items() if arm!=ref}
    return scores


def main():
    live, frozen, *held_out=read("roll/results.json")
    assert live["Seed"]==frozen["Seed"]==95101
    assert outcomes(live)==outcomes(frozen)
    assert read_games("roll/95101-hybrid.json.gz")==read_games("roll/95101-frozen.json.gz")
    assert frozen["Hits"]==live["Consultations"]==frozen["Consultations"]
    prior={int(k):v for k,v in read("memory/counts.json").items()}
    answers={int(k):v for k,v in read("memory/lessons.json").items()}
    n0=len(answers)
    calls=read("roll/calls.json")
    assert len(calls)==live["Batches"]
    for row in calls:
        req=row["request"]
        assert req["arm"]=="hybrid" and req["seed"]==95101
        assert row["result"]["resident"]==len(req["items"])
        for q,d,pick in zip(req["items"],row["result"]["rows"],row["picks"],strict=True):
            assert d["used"]<64 and pick==int(d["logits"][1]>d["logits"][0])
            for k,risk in zip(q["Keys"],q["Rates"],strict=True):
                x=prior.get(k,0)
                n=(x>>32)+2
                assert risk==(100*((x&0xffffffff)+1)+n//2)//n
            key=1+q["Keys"][0]*2048+q["Keys"][1]
            assert key not in answers
            answers[key]=pick+1
    assert len(answers)==n0+live["Queries"]
    result=dict(start_entries=n0,final_entries=len(answers),live=live,replayed=frozen,
                repeated=panels(held_out),safeguard=panels(read("roll/safeguard.json")))
    for panel in ("repeated","safeguard"):
        for name,stats in result[panel].items():
            print(panel,name,stats["Wins"],stats["Losses"],stats["Stops"],stats["win_pct"],
                  round(stats["median_ms"],1),stats["win_difference"].get("baseline"))
    Path("roll/scores.json").write_text(json.dumps(result,indent=2,sort_keys=True)+"\n")


if __name__=="__main__":
    if not __debug__:
        raise RuntimeError("Enable assertions.")
    main()
