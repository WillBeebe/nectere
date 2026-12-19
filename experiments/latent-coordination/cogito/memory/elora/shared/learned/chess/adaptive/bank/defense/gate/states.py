"""Collect paired actions on independent training openings. Never used at match time."""
import json
import multiprocessing as mp
from pathlib import Path
import random
import sys
import common
from common import trial, play, engine


def run(job):
    idx,white,line = job
    b = common.board(line)
    spent = bank = turn = 0
    cases = []
    rng = random.Random(453890 + idx*2+white)
    while not (end := common.end(b)):
        if b.turn != white:
            common.opponent(b,job)
            continue
        if turn < trial.SWITCH:
            t, _, _ = trial.take_turn("pace",b,turn,spent,bank)
        else:
            cap = trial.available(turn, spent, bank)
            # Collect only at completed depth-three boundaries, just like the live gate.
            x = []
            def choose(h):
                pred = common.model.predict(play.frozen,engine.features(b,h))
                soft = trial.target("pace",turn,trial.TOTAL-spent,cap,b,h,None)
                if not x:
                    x.extend(common.features(b,turn,spent,cap,h,pred,soft))
                return common.policy.decide("learned",soft,h,*pred)
            r, _ = engine.search(play.proc,b,cap,choose)
            t = [r.move,r.nodes,r.depth,cap]
            if x:
                g, _, _ = trial.take_turn("guard",b,turn,spent,bank)
                use = rng.random()<.5
                cases.append(dict(turn=turn,spent=spent,cap=cap,x=x,pace_move=r.move,pace_nodes=r.nodes,
                                  guard_move=g[0],guard_nodes=g[1],used_guard=use))
                if use:
                    t = g
        spent += t[1]
        bank = t[3]-t[1]
        turn += 1
        assert bank>=0 and spent<=trial.TOTAL
        b.push_uci(t[0])
    reason,winner = end
    return dict(opening=idx,white=white,moves=" ".join(map(str,b.move_stack)),cases=cases,
                termination=reason,result=0 if winner is None else 1 if winner==white else -1)


if __name__=="__main__":
    lines = json.loads(Path("../../../../panel.json").read_text())
    jobs = [(idx,w,line) for idx,line in enumerate(lines,193) for w in [True,False]]
    assert len(jobs)==512
    n=changed=different=0
    with open("states.jsonl","x") as out, mp.Pool(int(sys.argv[1]),trial.start,common.weights()) as pool:
        for i,g in enumerate(pool.imap(run,jobs),1):
            print(json.dumps(g,separators=(",",":")),file=out,flush=True)
            n+=len(g["cases"])
            changed+=sum(c["guard_move"]!=c["pace_move"] for c in g["cases"])
            different+=sum(c["guard_nodes"]!=c["pace_nodes"] for c in g["cases"])
            if i%32==0:
                print(i,n,changed,different,flush=True)
