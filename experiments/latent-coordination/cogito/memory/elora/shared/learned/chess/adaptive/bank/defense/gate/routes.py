"""Run one learned or randomized wake-up decision per eligible turn."""
import argparse
import json
import math
import multiprocessing as mp
from pathlib import Path
import random
import time

import common
from common import trial, engine, play, model, policy, guard, positions
import learner


def start(router, defender, gate, config):
    global selector, params
    trial.start(router,defender)
    selector,params = gate,config


def inputs(x,i,spent,history,pred,pace):
    n = history[-1].nodes
    median,gain,p = pred
    return [x[j] for j in learner.BASE_INPUTS] + [
        i, spent/trial.TOTAL, n/pace, math.log(median), gain, p,
        max(-5.,min(8.,(pace-n)/median)), int(policy.decide("learned",pace,history,*pred))]


def turn(arm,idx,white,board,i,spent,bank,*,flip_at=None):
    cap = trial.available(i,spent,bank)
    route, steps, details = [],[],[]
    def admit(h):
        x = engine.features(board,h)
        pred = model.predict(play.frozen,x)
        if not details:
            soft = trial.target("pace",i,trial.TOTAL-spent,cap,board,h,None)
            protection = None
            if i >= trial.SWITCH:
                if arm=="gate":
                    score = learner.predict(selector,inputs(x,i,spent,h,pred,soft))
                    awake = score>=params["threshold"]
                    if i == flip_at:  # Post-match single-decision interventions only.
                        awake = not awake
                elif arm=="random":
                    score = random.Random(params.get("seed",170242)+idx*1024+int(white)*512+i).random()
                    awake = score<params["fraction"]
                else:
                    raise ValueError(arm)
                if awake:
                    protection = guard.predict(trial.forecaster,positions.features(board,h))
                    soft = trial.target("guard",i,trial.TOTAL-spent,cap,board,h,protection)
                route.extend([score,awake,soft,protection])
            details.extend([soft,protection])
        go = policy.decide("learned",details[0],h,*pred)
        steps.append([h[-1].depth,h[-1].nodes,*pred,go])
        return go

    started = time.perf_counter_ns()
    r,h = engine.search(play.proc,board,cap,admit)
    us = (time.perf_counter_ns()-started)/1000
    p = h[min(len(h),3)-1] if h else r
    t = [r.move,r.nodes,r.depth,cap,round(us,2),p.move,p.depth,p.score,
         steps[-1][3] if steps else None,r.waste,r.score]
    return t,steps,details,route


def match(job,*,flip_at=None):
    arm,idx,white,line = job
    if arm not in ("gate","random"):
        return trial.match(job)
    b = common.board(line)
    # Force UCI new-game state even if two repetitions have identical keys.
    game_token = object()
    trace,decisions,details,routing = [],[],[],[]
    bank = spent = 0
    while not (end := common.end(b)):
        if b.turn!=white:
            common.opponent(b,game_token)
            continue
        t,steps,info,route = turn(arm,idx,white,b,len(trace),spent,bank,flip_at=flip_at)
        trace.append(t)
        decisions.append(steps)
        details.append(info)
        routing.append(route)
        bank = t[3]-t[1]
        spent += t[1]
        assert spent<=trial.TOTAL and bank>=0
        b.push_uci(t[0])
    reason,winner = end
    return dict(arm=arm,opening=idx,white=white,opponent="sf1024",moves=" ".join(map(str,b.move_stack)),
                trace=trace, decisions=decisions,guard=details,routing=routing,termination=reason,
                result=0 if winner is None else 1 if winner==white else -1)


def configure():
    band = json.loads(Path("training.json").read_text())["calibration"]["utility_top_pct"]["25"]
    with open("config.json","x") as f:
        print(json.dumps(dict(percentile=75,threshold=band["threshold"],fraction=band["rate"]),indent=2),file=f)


def main(workers, fresh):
    if fresh:
        paths = ["openings.json"]
        first,filename = 833,"holdout.jsonl"
        arms = ("gate","random","guard","pace","strict","learned")
    else:
        paths = ["../../../openings.json","../../openings.json","../openings.json"]
        first,filename = 449,"games.jsonl"
        arms = ("gate","random")
    cases = [s for path in paths for s in json.loads(Path(path).read_text())]
    jobs = [(arm,idx,w,line) for idx,line in enumerate(cases,first) for w in (True,False) for arm in arms]
    assert len(jobs)==1536
    args = (*common.weights(),learner.load(),json.loads(Path("config.json").read_text()))
    started = time.monotonic()
    with open(filename,"x") as out, mp.Pool(workers,start,args) as pool:
        for n,g in enumerate(pool.imap(match,jobs),1):
            print(json.dumps(g,separators=(",",":"),allow_nan=False),file=out,flush=True)
            if n%48==0 or n==1:
                print(n,len(jobs),round(time.monotonic()-started,2),flush=True)


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("workers",type=int,nargs="?",default=6)
    p.add_argument("--holdout",action="store_true")
    p.add_argument("--configure",action="store_true")
    args=p.parse_args()
    if args.configure:
        configure()
    else:
        main(args.workers,args.holdout)
