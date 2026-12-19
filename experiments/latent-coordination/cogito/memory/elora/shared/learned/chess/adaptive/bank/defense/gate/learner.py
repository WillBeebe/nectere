"""Learn when to wake the defender from paired game outcomes and node costs.

The gate observes only x. The two moves, visits and outcomes are supervision.
NumPy is needed for fitting only. Workers load an immutable FARI packet once.
"""
import hashlib
import json
import math
import os
from pathlib import Path
from statistics import fmean
import struct
import subprocess
import tempfile
from typing import NamedTuple


VERSION = 5
WIDTH, SEED, EPOCHS, CLIP, L2 = 6, 682041, 120, 4., .001
# Project the teacher log onto measurements the existing iteration model
# already computed, plus the current budget. No defender features required.
BASE_INPUTS = (0,9,10,12,13,15,16,17,21,22)
INPUTS = BASE_INPUTS + (49,50,53,54,55,56,57,58)
WEIGHTS = (1., 1., .35, .35, .15)
HEADS = ("gain", "harm", "saved", "extra", "changed")
NODE_SCALE, NODE_PRICE = 20000, .02


class Gate(NamedTuple):
    means: tuple
    inverse_sd: tuple
    clip: float
    price: float
    hidden: tuple
    outputs: tuple


def targets(row):
    delta = (row["guard_result"]-row["pace_result"])/2
    saving = max(-1., min(1., (row["pace_nodes"]-row["guard_nodes"])/NODE_SCALE))
    return (max(0.,delta), max(0.,-delta), max(0.,saving), max(0.,-saving),
            float(row["guard_move"] != row["pace_move"]))


def utility(values, price=NODE_PRICE):
    gain, harm, saved, extra, _ = values
    return gain-harm + price*(saved-extra)


def _unpack(words):
    # Each positive FARI decision stores one little-endian float32 pattern + 1.
    if not all(1 <= w <= 2**32 for w in words):
        raise ValueError("invalid gate observation")
    raw = struct.pack(f"<{len(words)}I", *(w-1 for w in words))
    fields = struct.unpack(f"<{len(words)}f", raw)
    if len(fields) < 5 or fields[0] != VERSION or not all(map(math.isfinite, fields)):
        raise ValueError("invalid gate packet")
    d, width, clip, price = fields[1:5]
    if not (d.is_integer() and width.is_integer() and min(d,width,clip,price)>0):
        raise ValueError("invalid gate dimensions")
    d, width = int(d), int(width)
    if len(fields) != 5+2*d+(d+1)*width+len(HEADS)*(width+1):
        raise ValueError("unexpected parameter count")
    means, inv = fields[5:5+d], fields[5+d:5+2*d]
    if min(inv) <= 0:
        raise ValueError("invalid gate normalization")
    offset, layers = 5+2*d, []
    for units, size in [(width,d+1), (len(HEADS),width+1)]:
        layers.append(tuple(fields[offset+i*size:offset+(i+1)*size] for i in range(units)))
        offset += units*size
    return Gate(means, inv, clip, price, *layers)


def load(path="gate"):
    text = subprocess.check_output([os.environ["WIRE"], "read", path], text=True)
    words = []
    for i,line in enumerate(text.splitlines()):
        key, value = map(int,line.split("\t"))
        if i != key:
            raise ValueError("out of order gate observation")
        words.append(value)
    return _unpack(words)


def outputs(m, x):
    if len(x)!=len(m.means) or not all(map(math.isfinite,x)):
        raise ValueError("invalid gate features")
    z = [max(-m.clip,min(m.clip,(u-v)*r)) for u,v,r in zip(x,m.means,m.inverse_sd)]
    h = [math.tanh(row[-1]+sum(a*b for a,b in zip(row,z))) for row in m.hidden]
    logits = [row[-1]+sum(a*b for a,b in zip(row,h)) for row in m.outputs]
    return tuple(1/(1+math.exp(-max(-50.,min(50.,q)))) for q in logits)


def predict(m, x):
    """Estimated game-point advantage of invoking the defender, adjusted for cost."""
    return utility(outputs(m,x), m.price)


def fit(rows):
    import numpy as np
    if not rows or not all(193 <= r["opening"] <= 400 for r in rows):
        raise ValueError("invalid training split")
    x = np.array([r["x"] for r in rows], dtype=float)
    y = np.array([targets(r) for r in rows], dtype=float)
    n, d = x.shape
    mean = x.mean(axis=0)
    inv = 1/np.maximum(x.std(axis=0),1e-6)
    z = np.clip((x-mean)*inv,-CLIP,CLIP)
    rng = np.random.default_rng(SEED)
    w = rng.normal(0.,1/math.sqrt(d),(d,WIDTH))
    b = np.zeros(WIDTH)
    v = np.zeros((WIDTH,len(HEADS)))
    prior = np.clip(y.mean(axis=0),1e-8,1-1e-8)
    c = np.log(prior/(1-prior))
    # A constant target carries no information about how to rank positions.
    active = np.ptp(y,axis=0)>0
    params = [w,b,v,c]
    first = [np.zeros_like(p) for p in params]
    second = [np.zeros_like(p) for p in params]
    for step in range(1,EPOCHS+1):
        h = np.tanh(z@w+b)
        p = 1/(1+np.exp(-np.clip(h@v+c,-50.,50.)))
        # Fractional Bernoulli targets preserve the magnitude of each outcome.
        # The change head only helps learn features shared with the utility heads.
        dy = (p-y)*WEIGHTS*active/n
        dh = (dy@v.T)*(1-h*h)
        grads = [z.T@dh+L2*w, dh.sum(axis=0), h.T@dy+L2*v, dy.sum(axis=0)]
        rate = .015*(1-.8*step/EPOCHS)
        for i,(par,grad) in enumerate(zip(params,grads)):
            first[i] = .9*first[i]+.1*grad
            second[i] = .999*second[i]+.001*grad*grad
            par -= rate*(first[i]/(1-.9**step))/(np.sqrt(second[i]/(1-.999**step))+1e-8)

    floats = np.concatenate(([VERSION,d,WIDTH,CLIP,NODE_PRICE],mean,inv,
                             np.column_stack([w.T,b]).ravel(),
                             np.column_stack([v.T,c]).ravel())).astype("<f4")
    words = [int(u)+1 for u in floats.view("<u4")]
    expected = _unpack(words)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp)/"weights.tsv"
        path.write_text("".join(f"{i}\t{value}\n" for i,value in enumerate(words)))
        subprocess.run([os.environ["WIRE"],"write","gate",path],check=True)
    frozen = load()
    if frozen != expected:
        raise ValueError("FARI round-trip mismatch")
    return frozen


def summary(rows,m):
    expected = [predict(m,r["x"]) for r in rows]
    measured = [targets(r) for r in rows]
    truth = [utility(values) for values in measured]
    ordered = sorted(range(len(rows)),key=expected.__getitem__,reverse=True)
    bands = {}
    for pct in (5,10,15,20,25,33,40,50,60,67,75,90,100):
        threshold = expected[ordered[math.ceil(len(rows)*pct/100)-1]]
        # Preserve ties so the counts match the live score >= threshold rule.
        ids = [i for i in ordered if expected[i]>=threshold]
        bands[str(pct)] = dict(
            n=len(ids), rate=len(ids)/len(rows), threshold=threshold,
            mean_utility=fmean(truth[i] for i in ids),
            mean_predicted=fmean(expected[i] for i in ids),
            net_points=sum(measured[i][0]-measured[i][1] for i in ids),
            better=sum(measured[i][0]>0 for i in ids),
            worse=sum(measured[i][1]>0 for i in ids),
            changed=sum(int(measured[i][4]) for i in ids),
            saved_nodes=sum(rows[i]["pace_nodes"]-rows[i]["guard_nodes"] for i in ids))
    return dict(rows=len(rows), openings=len({r["opening"] for r in rows}),
                utility_top_pct=bands, utility_mse=fmean((a-b)**2 for a,b in zip(expected,truth)),
                utility_positive=sum(a>0 for a in truth), utility_negative=sum(a<0 for a in truth),
                utility_zero=truth.count(0.))


def main():
    for key in ("OPENBLAS_NUM_THREADS","VECLIB_MAXIMUM_THREADS","OMP_NUM_THREADS"):
        os.environ[key] = "1"
    raw = Path("labels.jsonl").read_bytes()
    rows = [json.loads(line) for line in raw.splitlines()]
    for r in rows:
        if not (type(r["opening"]) is int and 193<=r["opening"]<=448 and
                r["x"] and all(map(math.isfinite,r["x"])) and
                all(r[arm+"_result"] in (-1,0,1) and type(r[arm+"_nodes"]) is int and
                    r[arm+"_nodes"]>=0 and isinstance(r[arm+"_move"],str)
                    for arm in ("guard","pace"))):
            raise ValueError("invalid row or unexpected opening")
        r["x"] = [r["x"][i] for i in INPUTS]
    train = [r for r in rows if r["opening"]<401]
    cal = [r for r in rows if r["opening"]>=401]
    if not train or not cal or len({len(r["x"]) for r in rows})!=1:
        raise ValueError("missing split or inconsistent feature width")
    m = fit(train)
    packet = Path("gate/teachers.ftm").read_bytes()
    d = len(m.means)
    report = dict(seed=SEED, epochs=EPOCHS, l2=L2, clip=CLIP, heads=HEADS, loss_weights=WEIGHTS,
                  dimensions=[d,WIDTH,len(HEADS)], parameters=(d+1)*WIDTH+(WIDTH+1)*len(HEADS),
                  node_scale=NODE_SCALE, node_price=NODE_PRICE,
                  input_sha256=hashlib.sha256(raw).hexdigest(),
                  packet_sha256=hashlib.sha256(packet).hexdigest(), packet_bytes=len(packet),
                  fit=summary(train,m), calibration=summary(cal,m))
    with open("training.json","x") as out:
        json.dump(report,out,indent=2,allow_nan=False)
        out.write("\n")
    print(json.dumps(report["calibration"]["utility_top_pct"]["25"],indent=2))


if __name__ == "__main__":
    main()
