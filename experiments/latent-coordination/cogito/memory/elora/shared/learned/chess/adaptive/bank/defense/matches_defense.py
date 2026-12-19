"""Compare two ways to pace work under the previous hard per-game ceiling."""
import argparse
import json
import multiprocessing as mp
from pathlib import Path
import time

import chess
import chess.engine
import guard
import positions
import engine
import model
import play
import policy

TOTAL = 430847247 // 256
FLOOR = 256
SWITCH = 42


def available(turn, spent, bank):
    # Undrawn grants remain in the principal. No future grant can be borrowed.
    return min(engine.LIMIT, bank+engine.BASE, TOTAL-spent-FLOOR*(252-turn))


def target(arm, turn, left, cap, board, history, forecast):
    if turn < SWITCH:
        return cap
    # Buy an expected number of completed nodes per remaining turn. The soft
    # ceiling includes room for a full iteration beyond this running average.
    horizon = max(34, 152-turn)
    free = max(0, left-FLOOR*(253-turn))
    average = FLOOR + free/horizon
    scale = 1.
    if arm == "guard":
        gain,harm,points = forecast
        if points >= .80 and history[2].score>100 and turn<55:
            # Finish promising attacks without the defensive taper.
            return cap
        scale = multiplier(gain, harm, points)
    return min(cap, round(average*2.15*scale))


def multiplier(gain, harm, points):
    net = gain-harm
    if net >= .02:
        return 2.25
    if net >= .007:
        return 1.55
    if net <= 0 or points < .025 or points > .975:
        return .68
    return 1.


def start(router, protector, endurance=None):
    global forecaster, outlook
    play.start(router)
    forecaster = protector
    outlook = endurance


def take_turn(arm, board, turn, spent, bank):
    cap = available(turn, spent, bank)
    steps, info = [], []
    def next_pass(history):
        if not info:
            prediction = None
            if arm == "guard" and turn >= SWITCH:
                prediction = guard.predict(forecaster, positions.features(board,history))
            if arm == "survival" and turn >= 26:
                import survival
                from endgame import plan
                prediction = survival.predict(outlook, board)
                soft = plan(turn,TOTAL-spent,cap,board,history,prediction)
            else:
                soft = target(arm,turn,TOTAL-spent,cap,board,history,prediction)
            info.extend([soft,prediction])
        pred = model.predict(play.frozen, engine.features(board,history))
        go = policy.decide("learned", info[0], history, *pred)
        steps.append([history[-1].depth, history[-1].nodes, *pred, go])
        return go
    stamp = time.perf_counter_ns()
    r, history = engine.search(play.proc, board, cap, next_pass)
    elapsed = (time.perf_counter_ns()-stamp)/1000
    p = history[min(len(history),3)-1] if history else r
    trace = [r.move,r.nodes,r.depth,cap,round(elapsed,2),p.move,p.depth,p.score,
             steps[-1][3] if steps else None,r.waste,r.score]
    return trace, steps, info


def match(job):
    arm, idx, white, line = job
    if arm in ("strict", "learned"):
        return play.play(job)
    b = chess.Board()
    for uci in line.split():
        b.push_uci(uci)
    trace, decisions, forecasts = [], [], []
    spent = bank = 0
    while True:
        end = b.outcome()
        if end or b.is_repetition(3) or b.is_fifty_moves() or b.ply()>=512:
            break
        if b.turn==white:
            t, steps, info = take_turn(arm,b,len(trace),spent,bank)
            trace.append(t)
            decisions.append(steps)
            forecasts.append(info)
            bank = t[3]-t[1]
            spent += t[1]
            assert bank>=0 and spent<=TOTAL
            b.push_uci(t[0])
        else:
            move = play.sf.play(b,chess.engine.Limit(nodes=1024),game=job).move
            assert b.is_legal(move)
            b.push(move)
    if end:
        reason,winner = end.termination.name,end.winner
    else:
        reason = "THREEFOLD" if b.is_repetition(3) else ("FIFTY" if b.is_fifty_moves() else "CAP")
        winner = None
    result = 0 if winner is None else (1 if white==winner else -1)
    return dict(arm=arm,opening=idx,white=white,opponent="sf1024",trace=trace,
                decisions=decisions,guard=forecasts,moves=" ".join(map(str,b.move_stack)),
                result=result,termination=reason)


def main(workers, new):
    if new:
        cases = json.loads(Path("openings.json").read_text())
        first, filename, arms = 705, "holdout.jsonl", ("guard","pace","strict","learned")
    else:
        cases = json.loads(Path("../../openings.json").read_text()) + json.loads(Path("../openings.json").read_text())
        first, filename, arms = 449, "games.jsonl", ("guard","pace")
    jobs = [(a,i,w,line) for i,line in enumerate(cases,first) for w in (True,False) for a in arms]
    assert len(jobs)==1024
    router, protector = model.load("../router"), guard.load()
    started = time.monotonic()
    with open(filename,"x") as out, mp.Pool(workers,start,(router,protector)) as pool:
        for i,g in enumerate(pool.imap(match,jobs),1):
            print(json.dumps(g,separators=(",",":"),allow_nan=False),file=out,flush=True)
            if i%32==0 or i==1:
                print(i,len(jobs),round(time.monotonic()-started,2),flush=True)


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("workers",type=int)
    p.add_argument("--holdout",action="store_true")
    args = p.parse_args()
    main(args.workers,args.holdout)
