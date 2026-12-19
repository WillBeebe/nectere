"""Verify identical prefixes across policies and report what switching changed."""
from collections import Counter
import json
from pathlib import Path
import common
from score_gate import ARMS, COLORS, SWITCHES, openings, references


def measure(games, ids):
    change = {a:Counter() for a in SWITCHES}
    rescued, lost = [], []
    shared = 0
    for i in ids:
        for w in COLORS:
            rows = {a:games[a,i,w] for a in ARMS}
            cut = 6+2*42+int(not w)
            prefixes = {tuple(g["moves"].split()[:cut]) for g in rows.values()}
            assert len(prefixes)==1,(i,w)
            shared += 1
            for a, counts in change.items():
                v = rows[a]
                calls = []
                visit = 0
                for j,(r,t) in enumerate(zip(v["routing"],v["trace"],strict=True)):
                    if r:
                        baseline = common.trial.target("pace",j,1682997-visit,t[3],None,[],None)
                        counts["eligible"]+=1
                        counts["calls"]+=int(r[1])
                        counts["target_increased"]+=int(r[2]>baseline)
                        counts["target_reduced"]+=int(r[2]<baseline)
                        calls.append(r[1])
                    visit += t[1]
                counts["games"]+=1
                counts["both_used"]+=int(bool(calls) and any(calls) and not all(calls))
                counts["never_woke"]+=int(not any(calls))
                counts["different_line_from_pace"]+=int(rows["pace"]["moves"]!=v["moves"])
                counts["different_line_from_guard"]+=int(rows["guard"]["moves"]!=v["moves"])
                if not any(calls):
                    assert v["moves"]==rows["pace"]["moves"]
                if all(calls):
                    assert v["moves"]==rows["guard"]["moves"]
            pace,guard,gate=[rows[a]["result"] for a in ("pace","guard","gate")]
            if gate==0 and pace==guard==-1:
                rescued.append(dict(opening=i, white=w))
            if gate==-1 and pace==guard==0:
                lost.append(dict(opening=i, white=w))
    for c in change.values():
        c["wake_pct"]=100*c["calls"]/c["eligible"]
    return dict(prefixes_checked=shared, routing=change, drew_when_both_lost=rescued,
                lost_when_both_drew=lost)


if __name__=="__main__":
    lines,groups = openings(False)
    games = {}
    references(games,lines)
    for path in ("games.jsonl","holdout.jsonl"):
        for g in common.records(path):
            key = g["arm"],g["opening"],g["white"]
            assert key not in games
            games[key] = g
    assert len(games)==6144
    groups["pooled"]=range(449,961)
    result = {k:measure(games,ids) for k,ids in groups.items()}
    Path("identity.json").write_text(json.dumps(result,indent=2,sort_keys=True)+"\n")
    print(result["pooled"]["routing"])
