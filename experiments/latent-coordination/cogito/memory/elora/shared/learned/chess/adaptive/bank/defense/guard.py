"""Estimate the value of extra defense from pre-search features.

The two observed outcomes are local estimates of game points in [0, 1].
Gain and harm are the positive and negative parts of their difference.
Auxiliary heads learn when the estimates cross from losing to holding or back.
Only fitting requires NumPy. Match workers decode one frozen FARI packet.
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


SEED, WIDTH, EPOCHS, CLIP, L2 = 953431, 16, 160, 4., 0.0003
LOSS_WEIGHTS = (1., 1., .25, .25, .25)
LOST, HOLD = .25, .40
VERSION = 3


class Guard(NamedTuple):
    means: tuple
    inverse_sd: tuple
    clip: float
    hidden: tuple
    outputs: tuple


def _unpack(words):
    # FARI stores each float32 bit pattern as a positive integer.
    if not all(1 <= w <= 2**32 for w in words):
        raise ValueError("invalid FARI weight")
    raw = struct.pack(f"<{len(words)}I", *(w-1 for w in words))
    fields = struct.unpack(f"<{len(words)}f", raw)
    if len(fields) < 4 or fields[0] != VERSION or not all(map(math.isfinite, fields)):
        raise ValueError("invalid defense packet")
    d, width, clip = fields[1:4]
    if not (d.is_integer() and width.is_integer() and min(d, width, clip) > 0):
        raise ValueError("invalid dimensions")
    d, width = int(d), int(width)
    if len(fields) != 4+2*d+(d+1)*width+len(LOSS_WEIGHTS)*(width+1):
        raise ValueError("unexpected parameter count")
    means, inv = fields[4:4+d], fields[4+d:4+2*d]
    if min(inv) <= 0:
        raise ValueError("invalid normalization")
    pos, layers = 4+2*d, []
    for units, size in [(width, d+1), (len(LOSS_WEIGHTS), width+1)]:
        layers.append(tuple(fields[pos+j*size:pos+(j+1)*size] for j in range(units)))
        pos += units*size
    return Guard(means, inv, clip, *layers)


def load(path="guard"):
    lines = subprocess.check_output([os.environ["WIRE"], "read", path], text=True)
    words = []
    for i, line in enumerate(lines.splitlines()):
        key, word = map(int, line.split("\t"))
        if key != i:
            raise ValueError("out of order observation")
        words.append(word)
    return _unpack(words)


def _outputs(m, x):
    if len(x) != len(m.means) or not all(map(math.isfinite, x)):
        raise ValueError("malformed features")
    z = [max(-m.clip, min(m.clip, (u-v)*r)) for u,v,r in zip(x, m.means, m.inverse_sd)]
    hidden = [math.tanh(row[-1]+sum(a*b for a,b in zip(row,z))) for row in m.hidden]
    logits = [row[-1]+sum(a*b for a,b in zip(row,hidden)) for row in m.outputs]
    return tuple(1/(1+math.exp(-max(-50., min(50., q)))) for q in logits)


def predict(m, x):
    """Expected gain, expected harm (both nonnegative), expected cheap points."""
    return _outputs(m, x)[:3]


def probabilities(m, x):
    """P(rescue), P(deterioration) on the local reference estimates."""
    return _outputs(m, x)[3:]


def targets(row):
    cheap, deep = row["cheap"], row["deep"]
    return (max(deep-cheap, 0.), max(cheap-deep, 0.), cheap,
            cheap < LOST and deep >= HOLD, deep < LOST and cheap >= HOLD)


def fit(rows):
    import numpy as np
    if not rows or not all(-5200 <= row["opening"] < 160 or
                           193 <= row["opening"] < 401 for row in rows):
        raise ValueError("unexpected fit opening")
    x = np.asarray([row["x"] for row in rows], dtype=float)
    y = np.asarray([targets(row) for row in rows], dtype=float)
    n, d = x.shape
    mean, inv = x.mean(axis=0), 1/np.maximum(x.std(axis=0), 1e-6)
    z = np.clip((x-mean)*inv, -CLIP, CLIP)
    rng = np.random.default_rng(SEED)
    w = rng.normal(0., 1/math.sqrt(d), (d, WIDTH))
    b = np.zeros(WIDTH)
    v = rng.normal(0., .05, (WIDTH, y.shape[1]))
    # Initialize each intercept near its own marginal rate for sparse events.
    prior = np.clip(y.mean(axis=0), 1e-5, 1-1e-5)
    c = np.log(prior/(1-prior))
    params = [w,b,v,c]
    first = [np.zeros_like(u) for u in params]
    second = [np.zeros_like(u) for u in params]
    for step in range(1, EPOCHS+1):
        h = np.tanh(z@w+b)
        outputs = 1/(1+np.exp(-np.clip(h@v+c, -50., 50.)))
        # Per-output soft Bernoulli losses preserve the scale of expected gains.
        dy = (outputs-y)*LOSS_WEIGHTS/n
        dh = (dy@v.T)*(1-h*h)
        grads = [z.T@dh+L2*w, dh.sum(axis=0), h.T@dy+L2*v, dy.sum(axis=0)]
        rate = .016*(1-.8*step/EPOCHS)
        for i, (param, grad) in enumerate(zip(params, grads)):
            first[i] = .9*first[i]+.1*grad
            second[i] = .999*second[i]+.001*grad**2
            param -= rate*(first[i]/(1-.9**step))/(np.sqrt(second[i]/(1-.999**step))+1e-8)

    floats = np.concatenate(([VERSION, d, WIDTH, CLIP], mean, inv,
                             np.column_stack([w.T, b]).ravel(),
                             np.column_stack([v.T, c]).ravel())).astype("<f4")
    words = [int(u)+1 for u in floats.view("<u4")]
    expected = _unpack(words)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp)/"weights.tsv"
        path.write_text("".join(f"{i}\t{value}\n" for i,value in enumerate(words)))
        subprocess.run([os.environ["WIRE"], "write", "guard", path], check=True)
    frozen = load()
    if frozen != expected:
        raise ValueError("FARI round trip failed")
    return frozen


def summary(rows, m):
    predicted = [_outputs(m,r["x"]) for r in rows]
    actual = [targets(r) for r in rows]
    net = [r[0]-r[1] for r in predicted]
    ranked = sorted(range(len(rows)), key=net.__getitem__, reverse=True)
    bands = {}
    for pct in (10,25,50,75,100):
        ids = ranked[:math.ceil(len(rows)*pct/100)]
        bands[str(pct)] = dict(
            n=len(ids), threshold=net[ids[-1]],
            mean_gain=fmean(actual[i][0]-actual[i][1] for i in ids),
            mean_predicted=fmean(net[i] for i in ids),
            mean_gain_positive=fmean(actual[i][0] for i in ids),
            mean_harm=fmean(actual[i][1] for i in ids),
            positive=sum(actual[i][0]>0 for i in ids),
            negative=sum(actual[i][1]>0 for i in ids),
            rescues=sum(actual[i][3] for i in ids),
            deteriorations=sum(actual[i][4] for i in ids),
            mean_cheap=fmean(rows[i]["cheap"] for i in ids),
            mean_predicted_cheap=fmean(predicted[i][2] for i in ids),
            mean_deep=fmean(rows[i]["deep"] for i in ids),
            cheap_holds=sum(rows[i]["cheap"]>=HOLD for i in ids),
            deep_holds=sum(rows[i]["deep"]>=HOLD for i in ids))
    errors = [fmean((a[k]-p[k])**2 for a,p in zip(actual,predicted)) for k in range(5)]
    return dict(rows=len(rows), openings=len({r["opening"] for r in rows}),
                gain_top_pct=bands, gain_mse=errors[0], harm_mse=errors[1],
                cheap_points_mse=errors[2], rescue_brier=errors[3],
                deterioration_brier=errors[4],
                cheap_hold_accuracy=fmean((a[2]>=HOLD)==(p[2]>=HOLD)
                                          for a,p in zip(actual,predicted)))


def main():
    for key in ("OPENBLAS_NUM_THREADS", "VECLIB_MAXIMUM_THREADS", "OMP_NUM_THREADS"):
        os.environ[key] = "1"
    raw = Path("samples.jsonl").read_bytes()+Path("balanced.jsonl").read_bytes()
    rows = [json.loads(line) for line in raw.splitlines()]
    for r in rows:
        if not (type(r["opening"]) is int and -6400 <= r["opening"] <= 448 and r["opening"] != 192 and
                0 <= r["cheap"] <= 1 and 0 <= r["deep"] <= 1 and
                r["x"] and all(map(math.isfinite,r["x"]))):
            raise ValueError("invalid sample or opening")
    def held_out(row):
        k = row["opening"]
        return k < -5200 or 160 <= k < 192 or k >= 401
    train = [r for r in rows if not held_out(r)]
    calibration = [r for r in rows if held_out(r)]
    if not train or not calibration or len({len(r["x"]) for r in rows}) != 1:
        raise ValueError("missing split or inconsistent features")
    frozen = fit(train)
    d = len(frozen.means)
    packet = Path("guard/teachers.ftm").read_bytes()
    report = dict(seed=SEED, epochs=EPOCHS, clip=CLIP, l2=L2, loss_weights=LOSS_WEIGHTS,
                  dimensions=[d, WIDTH, len(LOSS_WEIGHTS)],
                  parameters=(d+1)*WIDTH+(WIDTH+1)*len(LOSS_WEIGHTS),
                  lost_below=LOST, hold_at_least=HOLD,
                  packet_sha256=hashlib.sha256(packet).hexdigest(), packet_bytes=len(packet),
                  input_sha256=hashlib.sha256(raw).hexdigest(),
                  fit=summary(train,frozen), calibration=summary(calibration,frozen),
                  calibration_sources={label:summary([r for r in calibration if test(r["opening"])],frozen)
                       for label,test in [("constructed",lambda i:i<0),("selfplay",lambda i:0<=i<192),
                                          ("historical",lambda i:i>=401)]})
    with open("guard.json","x") as out:
        json.dump(report,out,indent=2,allow_nan=False)
        out.write("\n")
    print(json.dumps(report["calibration"]["gain_top_pct"]["25"],indent=2))


if __name__ == "__main__":
    main()
