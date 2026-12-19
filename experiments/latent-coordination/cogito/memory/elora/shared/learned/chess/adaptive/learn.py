"""Fit with NumPy, then load and run the frozen FARI router with Python's stdlib.

Two soft-label Bernoulli outputs estimate the expected gain and expected
loss from more search. Their difference estimates the signed benefit.
An auxiliary output predicts the chance of any positive gain.
"""
import hashlib
import json
import math
import os
from pathlib import Path
import statistics
import struct
import subprocess
import tempfile
from typing import NamedTuple


SEED = 316729
WIDTH = 16
EPOCHS = 120
L2 = 0.0004
CLIP = 4.0


class Router(NamedTuple):
    means: tuple
    scales: tuple
    clip: float
    hidden: tuple
    outputs: tuple


def _unpack(words):
    """Each observation carries a float32 bit pattern plus one, including zeros."""
    if not all(1 <= w <= 2**32 for w in words):
        raise ValueError("invalid router words")
    values = struct.unpack(f"<{len(words)}f", struct.pack(f"<{len(words)}I", *(w-1 for w in words)))
    if len(values) < 4 or values[0] != 1 or not all(map(math.isfinite, values)):
        raise ValueError("invalid router payload or version")
    d, width, clip = values[1:4]
    if not (d.is_integer() and width.is_integer() and min(d, width, clip) > 0):
        raise ValueError("invalid router dimensions")
    d, width = int(d), int(width)
    if len(values) != 4+2*d+width*(d+1)+3*(width+1):
        raise ValueError("unexpected parameter count")
    means, scales = values[4:4+d], values[4+d:4+2*d]
    if min(scales) <= 0:
        raise ValueError("invalid feature normalization")
    offset = 4+2*d
    layers = []
    for count, size in [(width, d+1), (3, width+1)]:
        layers.append(tuple(values[offset+i*size:offset+(i+1)*size] for i in range(count)))
        offset += count*size
    return Router(means, scales, clip, *layers)


def load(path="router"):
    raw = subprocess.check_output([os.environ["WIRE"], "read", path], text=True)
    words = []
    for i, line in enumerate(raw.splitlines()):
        key, word = map(int, line.split("\t"))
        if key != i:
            raise ValueError("router observation out of order")
        words.append(word)
    return _unpack(words)


def predict(model, x):
    """One signed advantage score. Larger scores favor deeper search."""
    if len(x) != len(model.means) or not all(map(math.isfinite, x)):
        raise ValueError("invalid feature vector")
    z = [max(-model.clip, min(model.clip, (v-m)*s))
         for v, m, s in zip(x, model.means, model.scales)]
    h = [math.tanh(row[-1]+sum(w*v for w, v in zip(row, z))) for row in model.hidden]
    scores = []
    for row in model.outputs[:2]:
        t = row[-1]+sum(w*v for w, v in zip(row, h))
        scores.append(1/(1+math.exp(-max(-40., min(40., t)))))
    return scores[0]-scores[1]


def fit(rows):
    import numpy as np
    x = np.asarray([r["x"] for r in rows], dtype=np.float64)
    t = np.asarray([r["target"] for r in rows], dtype=np.float64)
    y = np.column_stack([np.maximum(t, 0), np.maximum(-t, 0), t > 0])
    mean = x.mean(axis=0)
    scale = 1/np.maximum(x.std(axis=0), 1e-6)
    z = np.clip((x-mean)*scale, -CLIP, CLIP)
    n, d = z.shape
    rng = np.random.default_rng(SEED)
    prior = np.clip(y.mean(axis=0), 1e-5, 1-1e-5)
    w = rng.normal(0, 1/math.sqrt(d), (d, WIDTH))
    b = np.zeros(WIDTH)
    v = rng.normal(0, 0.05, (WIDTH, 3))
    c = np.log(prior/(1-prior))
    params = [w, b, v, c]
    first = [np.zeros_like(p) for p in params]
    second = [np.zeros_like(p) for p in params]
    # Fixed full-batch Adam schedule. No calibration labels enter training.
    for step in range(1, EPOCHS+1):
        h = np.tanh(z@w+b)
        p = 1/(1+np.exp(-np.clip(h@v+c, -40., 40.)))
        dy = (p-y)*np.array([1., 1., 0.1])/n
        dh = (dy@v.T)*(1-h*h)
        grads = [z.T@dh+L2*w, dh.sum(axis=0), h.T@dy+L2*v, dy.sum(axis=0)]
        rate = 0.015*(1-0.8*step/EPOCHS)
        for i, (par, grad) in enumerate(zip(params, grads)):
            first[i] = 0.9*first[i]+0.1*grad
            second[i] = 0.999*second[i]+0.001*grad**2
            par -= rate*(first[i]/(1-0.9**step))/(np.sqrt(second[i]/(1-0.999**step))+1e-8)

    # Store dimensions, feature normalization and both dense layers, bias last.
    floats = np.concatenate(([1, d, WIDTH, CLIP], mean, scale,
                             np.column_stack((w.T, b)).ravel(),
                             np.column_stack((v.T, c)).ravel())).astype("<f4")
    words = [int(u)+1 for u in floats.view("<u4")]
    expected = _unpack(words)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp)/"entries.tsv"
        path.write_text("".join(f"{i}\t{w}\n" for i, w in enumerate(words)))
        subprocess.run([os.environ["WIRE"], "write", "router", path], check=True)
    actual = load()
    if expected != actual:
        raise ValueError("wire round-trip mismatch")
    return actual


def summary(rows, model):
    t = [r["target"] for r in rows]
    s = [predict(model, r["x"]) for r in rows]
    order = sorted(range(len(t)), key=s.__getitem__, reverse=True)
    top = {}
    for pct in [10, 20, 25, 33, 50, 75, 100]:
        k = math.ceil(len(t)*pct/100)
        ids = order[:k]
        top[str(pct)] = dict(n=k, threshold=s[ids[-1]], mean_target=statistics.fmean(t[i] for i in ids),
                             mean_score=statistics.fmean(s[i] for i in ids))
    return dict(rows=len(rows), openings=len({r["opening"] for r in rows}),
                positive=sum(v > 0 for v in t), negative=sum(v < 0 for v in t),
                zero=t.count(0), top_pct=top,
                mse=statistics.fmean((a-b)**2 for a, b in zip(t, s)))


def write(path, data):
    with open(path, "x") as fp:
        json.dump(data, fp, indent=2, allow_nan=False)
        fp.write("\n")


def main():
    for env in ("OPENBLAS_NUM_THREADS", "VECLIB_MAXIMUM_THREADS", "OMP_NUM_THREADS"):
        os.environ[env] = "1"
    source = Path("train.jsonl")
    rows = [json.loads(line) for line in source.read_text().splitlines()]
    for r in rows:
        if not (type(r["opening"]) is int and 0 <= r["opening"] < 192
                and -1 <= r["target"] <= 1 and r["x"] and all(map(math.isfinite, r["x"]))):
            raise ValueError("invalid training example")
    train = [r for r in rows if r["opening"] < 160]
    cal = [r for r in rows if r["opening"] >= 160]
    if not train or not cal or len({len(r["x"]) for r in rows}) != 1:
        raise ValueError("missing split or inconsistent input width")
    model = fit(train)
    scored = [dict(opening=r["opening"], fen=r["fen"], score=predict(model, r["x"]),
                   target=r["target"]) for r in cal]
    write("calibration.json", scored)
    write("sorted.json", sorted(r["score"] for r in scored))
    raw = Path("router/teachers.ftm").read_bytes()
    d = len(model.means)
    report = dict(seed=SEED, epochs=EPOCHS, l2=L2, dimensions=[d, WIDTH, 3],
                  parameters=(d+1)*WIDTH+(WIDTH+1)*3, clip=CLIP,
                  packet_bytes=len(raw), packet_sha256=hashlib.sha256(raw).hexdigest(),
                  input_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
                  fit=summary(train, model), calibration=summary(cal, model))
    write("training.json", report)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
