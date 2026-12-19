"""Estimate game outcomes and remaining decisions from the board alone.

Each row is a pre-move position after the six opening plies. The time target
counts the current decision. No move chosen, outcome, or game length is a feature.
"""
import hashlib
import json
import math
import os
from pathlib import Path
from statistics import fmean
import struct
import subprocess
import sys
import tempfile


WIDTH, EPOCHS, SEED, CLIP, SCALE = 16, 140, 753094, 4., 40.


def features(b):
    us = b.turn
    x = [b.fullmove_number, b.halfmove_clock, int(b.is_check()),
         b.legal_moves.count(), b.occupied.bit_count()]
    sides = []
    for color in (us, not us):
        counts = [b.pieces_mask(k, color).bit_count() for k in range(1,6)]
        material = sum(n*v for n,v in zip(counts, (1,3.2,3.36,5.1,9.35)))
        king = b.king(color)
        file, rank = king % 8, king // 8
        center = abs(file-3.5)+abs(rank-3.5)
        pawns = [sq//8 if color else 7-sq//8 for sq in b.pieces(1,color)]
        attacked = hanging = 0.
        for k,value in enumerate((1,3.2,3.36,5.1,9.35), 1):
            for sq in b.pieces(k,color):
                if b.is_attacked_by(not color,sq):
                    attacked += value
                    if not b.is_attacked_by(color,sq):
                        hanging += value
        sides.append([material, *counts, center, rank if color else 7-rank,
                      max(pawns,default=0), sum(pawns), attacked, hanging])
    gaps = [a-b for a,b in zip(*sides)]
    return x+sides[0]+sides[1]+[gaps[0], abs(gaps[0]), gaps[1], gaps[10], gaps[11]]


def examples(g):
    import chess
    moves = g["moves"].split()
    b = chess.Board()
    rows = []
    turn = 0
    for i, uci in enumerate(moves):
        if i >= 6 and b.turn == g["white"]:
            turn += 1
            if turn >= 16:
                # Only labels use the result and the number of unplayed plies.
                rows.append((features(b), g["result"], (len(moves)-i+1)//2))
        b.push_uci(uci)
    return rows


def fit(rows):
    import numpy as np
    x = np.asarray([r[0] for r in rows], dtype=float)
    y = np.eye(3)[[1-r[1] for r in rows]]
    time = np.asarray([r[2]/SCALE for r in rows])
    n, d = x.shape
    means, inv = x.mean(0), 1/np.maximum(x.std(0),1e-6)
    z = np.clip((x-means)*inv, -CLIP, CLIP)
    rng = np.random.default_rng(SEED)
    w = rng.normal(0., 1/math.sqrt(d), (d, WIDTH))
    b = np.zeros(WIDTH)
    v = rng.normal(0., .05, (WIDTH, 4))
    c = np.log(np.maximum(1e-5, np.r_[y.mean(0), time.mean()]))
    params = [w,b,v,c]
    first = [np.zeros_like(p) for p in params]
    second = [np.zeros_like(p) for p in params]
    for step in range(1,EPOCHS+1):
        h = np.tanh(z@w+b)
        logits = h@v+c
        a = logits[:,:3]
        exp = np.exp(a-a.max(1,keepdims=True))
        # Cross entropy on outcomes and a Poisson loss on scaled turns.
        dy = np.column_stack((exp/exp.sum(1,keepdims=True)-y,
                              .35*(np.exp(logits[:,3])-time)))/n
        dh = (dy@v.T)*(1-h*h)
        grads = [z.T@dh+.0006*w, dh.sum(0), h.T@dy+.0006*v, dy.sum(0)]
        rate = .014*(1-.8*step/EPOCHS)
        for j,(par,grad) in enumerate(zip(params,grads)):
            first[j] = .9*first[j]+.1*grad
            second[j] = .999*second[j]+.001*grad**2
            par -= rate*(first[j]/(1-.9**step))/(np.sqrt(second[j]/(1-.999**step))+1e-8)
    packet = np.concatenate(([4,d,WIDTH,CLIP,SCALE], means,inv,
                             np.column_stack((w.T,b)).ravel(),
                             np.column_stack((v.T,c)).ravel())).astype("<f4")
    return [int(x)+1 for x in packet.view("<u4")]


def unpack(words):
    if not all(1 <= w <= 2**32 for w in words):
        raise ValueError("invalid FARI word")
    raw = struct.pack(f"<{len(words)}I", *(w-1 for w in words))
    a = struct.unpack(f"<{len(words)}f", raw)
    if len(a)<5 or not all(map(math.isfinite,a)) or a[0]!=4:
        raise ValueError("invalid survival packet")
    d,h,clip,scale = a[1:5]
    if not (d.is_integer() and h.is_integer() and min(d,h,clip,scale)>0):
        raise ValueError("bad dimensions")
    d,h = int(d),int(h)
    if len(a)!=5+2*d+(d+1)*h+4*(h+1):
        raise ValueError("unexpected packet length")
    means,inv = a[5:5+d],a[5+d:5+2*d]
    if min(inv)<=0:
        raise ValueError("invalid normalization")
    pos = 5+2*d
    layers = []
    for count,width in ((h,d+1),(4,h+1)):
        layers.append(tuple(a[pos+i*width:pos+(i+1)*width] for i in range(count)))
        pos += count*width
    return means,inv,clip,scale,*layers


def load(path="survival"):
    data = subprocess.check_output([os.environ["WIRE"],"read",path],text=True)
    words = []
    for i,line in enumerate(data.splitlines()):
        k,w = map(int,line.split("\t"))
        if k!=i:
            raise ValueError("missing FARI observation")
        words.append(w)
    return unpack(words)


def _predict(m,x):
    means,inv,clip,scale,w,v = m
    z = [max(-clip,min(clip,(a-b)*r)) for a,b,r in zip(x,means,inv,strict=True)]
    h = [math.tanh(row[-1]+sum(a*b for a,b in zip(row,z))) for row in w]
    out = [row[-1]+sum(a*b for a,b in zip(row,h)) for row in v]
    base = max(out[:3])
    p = [math.exp(a-base) for a in out[:3]]
    return p[0]/sum(p),p[1]/sum(p),max(1.,scale*math.exp(min(10.,out[3])))


def predict(m,board):
    """Win probability, draw probability and expected own turns including now."""
    win,draw,remaining = _predict(m,features(board))
    return win,draw,min(remaining,max(1,(513-board.ply())//2))


def metrics(games,rows,m):
    obs = [(r[1],r[2],*_predict(m,r[0])) for r in rows]
    return dict(games=len(games), openings=len({g["opening"] for g in games}),
                wins=sum(g["result"]==1 for g in games), draws=sum(g["result"]==0 for g in games),
                positions=len(rows), win_rate=fmean(y==1 for y,t,w,d,r in obs),
                draw_rate=fmean(y==0 for y,t,w,d,r in obs),
                predicted_win=fmean(w for y,t,w,d,r in obs),
                predicted_draw=fmean(d for y,t,w,d,r in obs),
                win_brier=fmean((w-(y==1))**2 for y,t,w,d,r in obs),
                draw_brier=fmean((d-(y==0))**2 for y,t,w,d,r in obs),
                actual_turns=fmean(t for y,t,w,d,r in obs),
                predicted_turns=fmean(r for y,t,w,d,r in obs),
                turns_mae=fmean(abs(r-t) for y,t,w,d,r in obs))


def main():
    raw = Path("teacher.jsonl").read_bytes()
    games = list(map(json.loads,raw.splitlines()))
    if not all(type(g["opening"]) is int and 193<=g["opening"]<=448 and
               type(g["white"]) is bool and g["result"] in (-1,0,1) for g in games):
        raise ValueError("unexpected training opening or label")
    if len({(g["opening"],g["white"]) for g in games})!=len(games):
        raise ValueError("duplicate game")
    train = [g for g in games if g["opening"]<401]
    calibration = [g for g in games if g["opening"]>=401]
    rows = [r for g in train for r in examples(g)]
    if not rows:
        raise ValueError("empty training split")
    cmd = [os.environ.get("TRAIN_PYTHON",sys.executable),"-B",__file__,"--fit"]
    words = json.loads(subprocess.check_output(cmd,input=json.dumps(rows),text=True))
    expected = unpack(words)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp)/"weights.tsv"
        path.write_text("".join(f"{i}\t{w}\n" for i,w in enumerate(words)))
        subprocess.run([os.environ["WIRE"],"write","survival",path],check=True)
    m = load()
    if m != expected:
        raise ValueError("FARI round trip failed")
    cal = [r for g in calibration for r in examples(g)]
    d = len(m[0])
    packet = Path("survival/teachers.ftm").read_bytes()
    report = dict(seed=SEED,epochs=EPOCHS,dimensions=[d,WIDTH,4],
                  parameters=(d+1)*WIDTH+(WIDTH+1)*4,packet_bytes=len(packet),
                  packet_sha256=hashlib.sha256(packet).hexdigest(),
                  input_sha256=hashlib.sha256(raw).hexdigest(),
                  metrics_unit="Positions from decision 16 onward. Remaining turns include this turn.",
                  fit=metrics(train,rows,m),calibration=metrics(calibration,cal,m))
    with open("survival.json","x") as out:
        json.dump(report,out,indent=2,allow_nan=False)
        out.write("\n")
    print(json.dumps(report["calibration"],indent=2))


if __name__ == "__main__":
    if sys.argv[1:]==["--fit"]:
        for key in ("OPENBLAS_NUM_THREADS","VECLIB_MAXIMUM_THREADS","OMP_NUM_THREADS"):
            os.environ[key] = "1"
        print(json.dumps(fit(json.load(sys.stdin))))
    else:
        main()
