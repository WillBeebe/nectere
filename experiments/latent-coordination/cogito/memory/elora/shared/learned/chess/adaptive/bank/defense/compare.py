"""Reconcile the three panels, including the whole-game scheduling experiment."""
from pathlib import Path
import json

from score_defense import replay, report, check

LIVE = ["guard","pace","survival"]


def load(previous=False):
    games = {}
    for path in ("../strict.jsonl","../fresh_strict.jsonl","../games.jsonl","../fresh.jsonl",
                 "games.jsonl","holdout.jsonl"):
        for raw in Path(path).read_text().splitlines():
            g = json.loads(raw)
            if g["arm"] in ("guard","pace","strict","learned"):
                key = g["arm"],g["opening"],g["white"]
                check(key not in games,"duplicate game")
                games[key] = g
    check(len(games)==3072,"missing reference")
    return games


def main():
    games = load()
    lines = []
    for p in ("../../openings.json","../openings.json","openings.json"):
        lines.extend(json.loads(Path(p).read_text()))
    records = []
    plies = 0
    with open("endgame.jsonl") as source:
        for line in source:
            g = json.loads(line)
            a,i,w = key = g["arm"],g["opening"],g["white"]
            check(a=="survival" and 449<=i<=832 and type(w) is bool and
                  g["opponent"]=="sf1024" and key not in games,"invalid trial")
            record,count = replay(g,lines[i-449])
            plies += count
            records.append(record)
            games[key] = g
    check(len(games)==3840,"missing games")
    result = dict(followup_games=len(records),followup_plies=plies)
    previous = json.loads(Path("scores.json").read_text())
    original = json.loads(Path("holdout_scores.json").read_text())
    for title,ids,ref in (("original",range(449,577),previous["primary"]),
                           ("second",range(577,705),previous["fresh"]),
                           ("new",range(705,833),original["combined"]),
                           ("all", range(449,833),None)):
        group = report(games, ids, LIVE)
        if ref:
            for section in ("arms","paired","recovered"):
                for key,val in ref[section].items():
                    check(group[section][key]==val,"reference changed")
        result[title] = group
        print(title,{a:(r["wins"],r["draws"],r["nodes"]) for a,r in group["arms"].items()})
    Path("comparison.json").write_text(json.dumps(result,indent=2,sort_keys=True,allow_nan=False)+"\n")
    Path("endgame.pgn").write_text("\n\n".join(records)+"\n\n")


if __name__=="__main__":
    main()
