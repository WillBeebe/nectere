"""Collect cheap and deep alternatives at training-only chess positions."""
import json
import multiprocessing as mp
import os
from pathlib import Path
import random
import sys

import chess
import chess.engine
from probe import HIGH, begin, observe, finish


def initialize():
    global engine, referee
    engine=begin()
    referee=chess.engine.SimpleEngine.popen_uci(os.environ["STOCKFISH"])
    referee.configure({"Threads":1,"Hash":16})


def judgment(b,move,nodes=8192):
    after=b.copy(stack=False)
    after.push_uci(move)
    end=after.outcome()
    if end:
        return 0.5 if end.winner is None else float(end.winner==b.turn)
    info=referee.analyse(after,chess.engine.Limit(nodes=nodes),game=object())
    score=info["score"].pov(b.turn)
    return score.wdl(model="sf",ply=b.ply()+1).expectation()


def collect(job):
    idx,ply,fen=job
    b=chess.Board(fen)
    p=observe(engine,b)
    q=finish(engine,p,HIGH)
    lo,hi=p['choice'],q['move']
    left=right=None
    if lo!=hi:
        left,right=judgment(b,lo),judgment(b,hi)
    target=0 if lo==hi else right-left
    return dict(opening=idx,ply=ply,fen=fen,x=p["x"],target=target,
                shallow=lo,deep=hi,shallow_depth=p["depth"],deep_depth=q["depth"],
                shallow_ref=left,deep_ref=right)


def positions():
    for game in json.loads(Path("../train.json").read_text()):
        idx=game["opening"]
        b=chess.Board()
        group=[]
        for token in game['moves'].split():
            if b.ply()>=6 and b.legal_moves.count()>1:
                group.append((idx,b.ply(),b.fen()))
            b.push_uci(token)
        rng=random.Random(3087+idx)
        yield from rng.sample(group,min(32,len(group)))


if __name__=='__main__':
    jobs=list(positions())
    print("Training and calibration positions",len(jobs),flush=True)
    with mp.Pool(int(sys.argv[1]),initializer=initialize) as pool,open("train.jsonl","x") as out:
        for i,r in enumerate(pool.imap(collect,jobs,chunksize=3),1):
            print(json.dumps(r,separators=(',',':')),file=out)
            if i%500==0:
                out.flush()
                print(i,flush=True)
