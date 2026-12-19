"""Paired terminal rewards. Intervene on one turn and then play pace on both branches."""
import json
import multiprocessing as mp
import random
import sys
import common
from common import trial


def jobs():
    for g in common.records("states.jsonl"):
        assert 193<=g["opening"]<449
        rng = random.Random(59270+2*g["opening"]+g["white"])
        cases = g["cases"]
        for j in sorted(rng.sample(range(len(cases)),min(32,len(cases)))):
            c = cases[j]
            cut = 6 + 2*c["turn"] + int(not g["white"])
            yield g["opening"],g["white"]," ".join(g["moves"].split()[:cut]),g["result"],c


def branch(arm,b,c):
    white = b.turn
    key = object()
    b.push_uci(c[arm+"_move"])
    spent = c["spent"]+c[arm+"_nodes"]
    bank = c["cap"]-c[arm+"_nodes"]
    turn = c["turn"]+1
    start = b.ply()-1
    while not (end := common.end(b)):
        if b.turn!=white:
            common.opponent(b,key)
        else:
            t,_,_ = trial.take_turn("pace", b,turn,spent,bank)
            b.push_uci(t[0])
            spent += t[1]
            bank = t[3]-t[1]
            turn += 1
    assert spent<=trial.TOTAL and bank>=0
    reason,winner = end
    result = 0 if winner is None else 1 if winner==white else -1
    return result,dict(moves=" ".join(map(str,b.move_stack[start:])),spent=spent,termination=reason)


def paired(job):
    idx,white,line,observed,c = job
    v = dict(opening=idx,white=white,**c)
    if c["pace_move"]==c["guard_move"] and c["pace_nodes"]==c["guard_nodes"]:
        # Equal actions leave identical future state. Their paired difference is
        # zero for every common continuation, including the one already played.
        v["pace_result"] = v["guard_result"] = observed
        return v
    b = common.board(line)
    assert b.turn==white
    for arm in ("pace","guard"):
        v[arm+"_result"],v[arm+"_line"] = branch(arm,b.copy(),c)
    return v


if __name__=="__main__":
    tasks = list(jobs())
    print(len(tasks),"examples",flush=True)
    pairs=diff=0
    with open("labels.jsonl","x") as out, mp.Pool(int(sys.argv[1]),trial.start,common.weights()) as pool:
        for i,v in enumerate(pool.imap(paired,tasks),1):
            print(json.dumps(v,separators=(",",":")),file=out)
            pairs += "guard_line" in v
            diff += v["pace_result"]!=v["guard_result"]
            if i%100==0 or i==len(tasks):
                out.flush()
                print(i,pairs,diff,flush=True)
