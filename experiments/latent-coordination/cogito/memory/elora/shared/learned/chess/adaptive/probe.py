"""Protocol shared by the trainer and on-line players. No future evaluations in x."""
import math
import os
import subprocess
import time

LOW, EVEN, HIGH = 8192, 32768, 106496
FEATURES = ["full_move", "pieces", "queens", "options", "captures", "in_check",
            "capture_share", "depth", "absolute_static", "absolute_search", "signed_score",
            "score_vs_static", "last_swing", "two_step_swing", "mean_swing", "max_swing",
            "last_flip", "flip_rate", "different_moves", "choice_is_capture", "choice_is_check",
            "choice_is_promotion", "search_progress", "last_iteration_ratio", "cache_hit_rate",
            "cache_return_rate", "cutoff_rate", "capture_gain", "equal_material_zone",
            "forced_or_mate"]


def begin():
    return subprocess.Popen([os.environ["BUDGET"]],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True)


def observe(engine,board):
    start=time.perf_counter_ns()
    print(board.fen(),file=engine.stdin,flush=True)
    s=engine.stdout.readline().split()
    assert s and s[0]=="P",s
    choice=s[1]
    d,v,n,done,legal,capt,pieces,check,static,queens,number,hits,returns,cuts=map(int,s[2:16])
    assert len(s)==16+3*d and 0<=done<=n<=LOW and legal==board.legal_moves.count()
    move=board.parse_uci(choice)
    moves=s[16::3]
    vals=list(map(int,s[17::3]))
    counts=list(map(int,s[18::3]))
    assert d==0 or (moves[-1]==choice and vals[-1]==v and counts[-1]==done)
    clip=lambda z:max(-1000,min(1000,z))
    scores=[clip(static)]+list(map(clip,vals))
    swings=[abs(b-a) for a,b in zip(scores,scores[1:])] or [0]
    flips=[int(a!=b) for a,b in zip(moves,moves[1:])] or [0]
    capture=board.is_capture(move)
    target=board.piece_type_at(move.to_square)
    attacker=board.piece_type_at(move.from_square)
    values=[0,1,3,3,5,9,0]
    x=[min(number,120),pieces,queens,legal,capt,check,capt/legal,d,abs(clip(static)),abs(clip(v)),clip(v),
       abs(clip(v)-clip(static)),swings[-1],abs(scores[-1]-scores[max(0,len(scores)-3)]),
       sum(swings)/len(swings),max(swings),flips[-1],sum(flips)/len(flips),len(set(moves)),
       int(capture),int(board.gives_check(move)),int(move.promotion is not None),done/max(n,1),
       (counts[-1]-counts[-2])/max(1,counts[-1]) if d>=2 else 1,
       hits/max(n,1),returns/max(n,1),cuts/max(n,1),
       values[target or 0]-values[attacker] if capture else 0,
       int(abs(v)<120),int(n<LOW or abs(v)>29000)]
    assert len(x)==len(FEATURES) and all(map(math.isfinite,x))
    return dict(x=x,choice=choice,depth=d,value=v,nodes=n,start=start)


def finish(engine,probe,allocation):
    print(allocation,file=engine.stdin,flush=True)
    s=engine.stdout.readline().split()
    elapsed=(time.perf_counter_ns()-probe['start'])/1000
    assert s[0]=="R"
    move=s[1]
    d,v,n,waste,hits,returns,cuts=map(int,s[2:])
    assert 0<=waste<=n<=allocation and d>=probe['depth']
    if allocation==LOW:
        assert (move,v,d)==(probe['choice'],probe['value'],probe['depth'])
    return dict(move=move,depth=d,value=v,nodes=n,waste=waste,us=round(elapsed,2))
