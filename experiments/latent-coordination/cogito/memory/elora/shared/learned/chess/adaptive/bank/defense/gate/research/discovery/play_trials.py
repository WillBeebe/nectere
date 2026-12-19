"""Fresh paired trials with a common prefix, independent opponent state and full charges."""
from contextlib import ExitStack
import gzip
import json
import multiprocessing as mp
from pathlib import Path
import random
import sys
import time

import discover as lab
from discover import D, GATE, THRESHOLD, common
import routes

sys.path.insert(0,str(GATE.parents[3]))
import league


def openings():
    league.start({})
    try:
        lines = list(league.openings(1473))
        assert lines[961:1217]==json.loads(Path("research/openings.json").read_text())
        used = {common.board(line).board_fen() for line in lines}
        assert len(used)==1473
        rng = random.Random(6711237)
        # Broader, predominantly flank first moves. Use the same four greedy-filtered plies.
        while len(lines)<1729:
            b = league.chess.Board()
            b.push_uci(rng.choice("a2a3 a2a4 b2b4 c2c3 d2d3 e2e3 f2f3 g2g4 h2h3 h2h4 g1h3 b1a3".split()))
            b.push_uci(rng.choice("e7e5 d7d5 c7c5 g8f6 b8c6 g7g6 e7e6 c7c6".split()))
            for _ in range(4):
                if b.is_game_over():
                    break
                values, _ = league.options(b,1,0)
                low = max(values.values())-55
                moves = sorted((m for m,v in values.items() if v>=low),key=str)
                b.push(rng.choice(moves))
            if not b.is_game_over() and b.board_fen() not in used:
                used.add(b.board_fen())
                lines.append(" ".join(map(str,b.move_stack)))
    finally:
        league.player.stdin.close()
        assert league.player.wait()==0
    lab.save("openings.json",lines[1217:])
    return lines[1217:]


class Policy:
    def __init__(self,arm,idx,white):
        self.arm = arm
        self.left = 0
        self.changed = False
        if arm.startswith("thin"):
            self.seed = 403011 + int(arm[-1])*10000000 + idx*1024 + int(white)*512

    def block(self,i):
        if self.arm.startswith("thin"):
            return random.Random(self.seed+i).random() >= routes.params["probability"]
        if self.arm=="release" and not self.changed:
            return False
        if self.arm=="skip" and self.changed:
            return False
        return self.left>0

    def observe(self,route):
        if not route or self.arm.startswith("thin"):
            return
        if self.left:
            self.left -= 1
            if route[0]>=THRESHOLD:
                self.changed = True
        elif route[0]>=THRESHOLD:
            self.left = lab.WINDOW-1


def branch(arm,control,line):
    idx,white = control["opening"],control["white"]
    policy = Policy(arm,idx,white)
    meta = dict(arm=arm)
    if arm.startswith("thin"):
        meta["probability"] = routes.params["probability"]
    for i,r in enumerate(control["routing"]):
        if r and r[1] and policy.block(i):
            break
        policy.observe(r)
    else:
        return dict(control, **meta, reused=True)

    # Before the first changed call all moves and charges equal the gate. Reconstruct
    # the opponent's hash from its actual play, including the last reply before the split.
    prefix = 6+2*i+int(not white)
    token = object()
    b = common.board(line)
    for move in control["moves"].split()[6:prefix]:
        if b.turn == white:
            b.push_uci(move)
        else:
            common.opponent(b,token)
            assert b.peek().uci()==move
    assert b.turn==white and b.ply()==prefix
    out = dict(control,**meta)
    out["reused"] = False
    fields = ("trace","decisions","guard","routing")
    for key in fields:
        out[key] = control[key][:i]
    spent = sum(t[1] for t in out["trace"])
    last = out["trace"][-1]
    bank = last[3]-last[1]
    while not (end := common.end(b)):
        if b.turn!=white:
            common.opponent(b,token)
            continue
        j = len(out["trace"])
        if policy.block(j):
            routes.params["threshold"] = float("inf")
        try:
            row = routes.turn("gate",idx,white,b,j,spent,bank)
        finally:
            routes.params["threshold"] = THRESHOLD
        if j==i:
            assert row[3][0]==control["routing"][j][0] and not row[3][1]
        policy.observe(row[3])
        for key,field in zip(fields,row,strict=True):
            out[key].append(field)
        t = row[0]
        spent += t[1]
        bank = t[3]-t[1]
        assert spent<=common.trial.TOTAL and bank>=0
        b.push_uci(t[0])
    reason,winner=end
    out.update(moves=" ".join(map(str,b.move_stack)),termination=reason,
               result=0 if winner is None else 1 if winner==white else -1)
    return out


def trials(job):
    idx,white,line = job
    gate = routes.match(("gate",idx,white,line))
    # Serialize only after all arms finish. No result is available to a treatment.
    return [dict(gate,reused=False)] + [branch(a,gate,line) for a in lab.ARMS[1:]]


def run(workers):
    plan = lab.plan()
    assert plan["arms"]==lab.ARMS
    lines = openings()
    files = [D/f"{a}.jsonl.gz" for a in lab.ARMS]
    if any(f.exists() for f in files):
        raise FileExistsError("Use a fresh directory for new games")
    jobs = [(i,w,line) for i,line in enumerate(lines,1217) for w in (True,False)]
    args = (*common.weights(),routes.learner.load(),dict(threshold=THRESHOLD,probability=plan["probability"]))
    start = time.monotonic()
    with ExitStack() as stack, mp.Pool(workers,routes.start,args) as pool:
        streams=[stack.enter_context(gzip.open(f.with_suffix(".partial"),"xt",compresslevel=3)) for f in files]
        for n,games in enumerate(pool.imap(trials,jobs),1):
            for stream,g in zip(streams,games,strict=True):
                print(json.dumps(g,allow_nan=False,separators=(",",":")),file=stream)
            if n==1 or n%32==0:
                print(n,len(jobs),round(time.monotonic()-start,1),flush=True)
    for f in files:
        f.with_suffix(".partial").rename(f)


if __name__=="__main__":
    run(int(sys.argv[1]))
