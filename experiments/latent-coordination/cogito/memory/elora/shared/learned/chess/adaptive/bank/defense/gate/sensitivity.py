"""Exploratory replays of the 20 reference draws. No policy selection or refitting."""
from collections import Counter
import json
import multiprocessing as mp
from pathlib import Path
import sys

import common
import routes
import score_gate as scorer

REPEATS = 16


def play(job):
    repeat, key = job
    routes.params["seed"] = 170242 + (repeat+1)*1000003
    game = routes.match(key)
    return dict(repeat=repeat, seed=routes.params["seed"], **game)


def originals():
    lines,_ = scorer.openings(True)
    refs = {}
    scorer.references(refs,lines)
    sources = {(i,w):line for i,line in lines.items() for w in scorer.COLORS
               if i<577 and scorer.defense.category(refs["learned",i,w])=="draw"}
    assert len(sources)==20
    return refs,sources


def generate(workers):
    _, sources = originals()
    jobs = [(n,("random",idx,w,line)) for (idx,w),line in sources.items() for n in range(REPEATS)]
    setup = (*common.weights(),routes.learner.load(),json.loads(Path("config.json").read_text()))
    with open("replays.jsonl","x") as out, mp.Pool(workers,routes.start,setup) as pool:
        for n,g in enumerate(pool.imap(play,jobs),1):
            print(json.dumps(g,separators=(",",":")),file=out,flush=True)
            if n%32==0:
                print(n,flush=True)


def score():
    refs,sources = originals()
    for g in common.records("games.jsonl"):
        if g["opening"]<577:
            refs[g["arm"],g["opening"],g["white"]] = g
    seen, counts, plies = set(), {k:Counter() for k in sources}, 0
    for g in common.records("replays.jsonl"):
        key = g["opening"],g["white"]
        n = g["repeat"]
        assert key in sources and (key,n) not in seen and 0<=n<REPEATS
        assert g["seed"] == 170242 + (n+1)*1000003
        # Nothing about the random wake schedule can affect turns 1..42.
        prefix = 6+2*42+int(not key[1])
        assert g["moves"].split()[:prefix] == refs["gate",*key]["moves"].split()[:prefix]
        seen.add((key,n))
        _,length = scorer.defense.replay(g,sources[key])
        plies += length
        counts[key][scorer.defense.category(g)] += 1
    assert len(seen)==len(sources)*REPEATS
    table = []
    for key,c in counts.items():
        saved = {a:scorer.defense.category(refs[a,*key]) for a in ("strict","pace","guard","gate","random")}
        table.append(dict(opening=key[0],white=key[1],reference=saved,
                          draws=c["draw"],wins=c["win"],losses=c["loss"],stops=c["stop"]))
    result = dict(positions=len(table), repetitions=REPEATS, verified_plies=plies,
                  games=len(seen),draws=sum(r["draws"] for r in table),
                  wins=sum(r["wins"] for r in table),stops=sum(r["stops"] for r in table),
                  fixed_held=sum(any(r["reference"][a]=="draw" for a in ("pace","guard")) for r in table),
                  any_draw=sum(bool(r["draws"]) for r in table),
                  won_or_drew=sum(bool(r["draws"]+r["wins"]) for r in table),
                  every_draw=sum(r["draws"]==REPEATS for r in table),
                  any_draw_when_both_lost=sum(r["draws"]>0 and r["reference"]["guard"]=="loss" and
                                              r["reference"]["pace"]=="loss" for r in table))
    print(result)
    result["cases"] = table
    Path("sensitivity.json").write_text(json.dumps(result,indent=2)+"\n")


if __name__=="__main__":
    if sys.argv[1]!="--verify":
        generate(int(sys.argv[1]))
    score()
