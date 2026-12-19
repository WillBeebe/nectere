"""Forecast the next iteration's incremental work and local chess benefit.

The first input is log(nodes in the last completed iteration). Log additional
cost has a logistic distribution centered at that offset plus a learned residual.
The benefit heads model the positive part, negative part, and chance of a gain
on scored moves only. A missing evaluation must never become a zero reward.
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


SEED, WIDTH, EPOCHS, CLIP, L2 = 168091, 16, 160, 4., 0.00025


class Model(NamedTuple):
    means: tuple
    inverse_sd: tuple
    clip: float
    log_cost_scale: float
    hidden: tuple
    outputs: tuple


def _unpack(words):
    # Each FARI event carries one little-endian float32 bit pattern plus one.
    if not all(1 <= w <= 2**32 for w in words):
        raise ValueError("invalid FARI observation")
    raw = struct.pack(f"<{len(words)}I", *(w-1 for w in words))
    fields = struct.unpack(f"<{len(words)}f", raw)
    if len(fields) < 5 or fields[0] != 2 or not all(map(math.isfinite, fields)):
        raise ValueError("invalid model packet")
    d, width, clip, scale = fields[1:5]
    if not (d.is_integer() and width.is_integer() and min(d, width, clip, scale) > 0):
        raise ValueError("invalid model dimensions")
    d, width = int(d), int(width)
    if len(fields) != 5+2*d+(d+1)*width+4*(width+1):
        raise ValueError("invalid model length")
    means, inv = fields[5:5+d], fields[5+d:5+2*d]
    if min(inv) <= 0:
        raise ValueError("invalid model normalization")
    start = 5+2*d
    layers = []
    for units, size in [(width, d+1), (4, width+1)]:
        layers.append(tuple(fields[start+j*size:start+(j+1)*size] for j in range(units)))
        start += units*size
    return Model(means, inv, clip, scale, *layers)


def load(path="router"):
    lines = subprocess.check_output([os.environ["WIRE"], "read", path], text=True)
    words = []
    for line in lines.splitlines():
        key, value = map(int, line.split("\t"))
        if key != len(words):
            raise ValueError("out of order observation")
        words.append(value)
    return _unpack(words)


def _sigmoid(t):
    return 1 / (1 + math.exp(-max(-50., min(50., t))))


def predict(m, x):
    """Return median additional nodes, expected point gain and P(gain > 0)."""
    if len(x) != len(m.means) or not all(map(math.isfinite, x)):
        raise ValueError("malformed features")
    z = [max(-m.clip, min(m.clip, (u-v)*r)) for u, v, r in zip(x, m.means, m.inverse_sd)]
    hidden = [math.tanh(row[-1]+sum(a*b for a, b in zip(row, z))) for row in m.hidden]
    delta, up, down, pos = [row[-1]+sum(a*b for a, b in zip(row, hidden)) for row in m.outputs]
    median = math.exp(min(50., max(0., x[0]+delta)))
    return median, _sigmoid(up)-_sigmoid(down), _sigmoid(pos)


def completion_probability(m, median, remaining_nodes):
    """Probability of finishing from the current iteration boundary."""
    if remaining_nodes < 1:
        return 0.
    return _sigmoid(math.log(remaining_nodes / median) / m.log_cost_scale)


def fit(rows):
    import numpy as np

    x = np.array([r["x"] for r in rows], dtype=float)
    sizes = np.array([r["cost"] for r in rows], dtype=float)
    censored = np.array([r["censored"] for r in rows])
    gain = np.array([r["gain"] for r in rows], dtype=float)
    scored = np.isfinite(gain)
    if not scored.any() or censored.all():
        raise ValueError("need measured iteration costs and gain labels")
    residual = np.log(np.maximum(sizes, 1.)) - x[:, 0]
    t = gain[scored]
    labels = np.column_stack([np.maximum(t, 0), np.maximum(-t, 0), t > 0])
    prior = np.clip(labels.mean(axis=0), 1e-5, 1-1e-5)
    mean, inv = x.mean(axis=0), 1 / np.maximum(x.std(axis=0), 1e-6)
    z = np.clip((x-mean)*inv, -CLIP, CLIP)
    n, d = z.shape
    rng = np.random.default_rng(SEED)
    w = rng.normal(0., 1/math.sqrt(d), (d, WIDTH))
    b = np.zeros(WIDTH)
    v = rng.normal(0., 0.05, (WIDTH, 4))
    c = np.r_[np.median(residual[~censored]), np.log(prior/(1-prior))]
    log_scale = np.array([math.log(.45)])
    params = [w, b, v, c, log_scale]
    first = [np.zeros_like(p) for p in params]
    second = [np.zeros_like(p) for p in params]
    for step in range(1, EPOCHS+1):
        h = np.tanh(z@w+b)
        logits = h@v+c
        scale = math.exp(log_scale[0])
        u = (residual-logits[:, 0])/scale
        cdf = 1 / (1+np.exp(-np.clip(u, -50., 50.)))
        # For exact costs minimize -log density. An unfinished iteration only
        # contributes -log P(cost > lower bound). A zero bound is always true.
        g = np.where(censored, -cdf, 1-2*cdf)
        factor = (sizes > 0) * (0.12 / n)
        ds = np.array([np.sum(factor * ((~censored) + u*g))])
        dy = np.zeros_like(logits)
        dy[:, 0] = factor*g/scale
        p = 1 / (1+np.exp(-np.clip(logits[scored, 1:], -50., 50.)))
        dy[scored, 1:] = (p-labels)*[1., 1., .15]/len(labels)
        dh = (dy@v.T)*(1-h*h)
        grads = [z.T@dh+L2*w, dh.sum(axis=0), h.T@dy+L2*v, dy.sum(axis=0), ds]
        rate = .016*(1-.8*step/EPOCHS)
        for j, (param, grad) in enumerate(zip(params, grads)):
            first[j] = .9*first[j]+.1*grad
            second[j] = .999*second[j]+.001*grad**2
            param -= rate*(first[j]/(1-.9**step))/(np.sqrt(second[j]/(1-.999**step))+1e-8)
        log_scale[0] = np.clip(log_scale[0], -3., 1.)

    floats = np.concatenate(([2, d, WIDTH, CLIP, math.exp(log_scale[0])], mean, inv,
                             np.column_stack([w.T, b]).ravel(),
                             np.column_stack([v.T, c]).ravel())).astype("<f4")
    words = [int(u)+1 for u in floats.view("<u4")]
    expected = _unpack(words)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "weights.tsv"
        path.write_text("".join(f"{i}\t{value}\n" for i, value in enumerate(words)))
        subprocess.run([os.environ["WIRE"], "write", "router", path], check=True)
    frozen = load()
    if frozen != expected:
        raise ValueError("FARI round trip failed")
    return frozen


def summary(rows, m):
    outputs = [predict(m, r["x"]) for r in rows]
    medians, signed, positive = zip(*outputs)
    completed = [i for i, r in enumerate(rows) if not r["censored"]]
    labelled = [i for i, r in enumerate(rows) if r["gain"] is not None]
    n = len(rows)
    log_ratios = sorted(math.log(rows[i]["cost"]/medians[i]) for i in completed)
    quantiles = {str(p): log_ratios[math.ceil(p*len(log_ratios)/100)-1]
                 for p in (10, 25, 50, 75, 80, 90, 95)} if log_ratios else {}
    # Censored costs with a bound below the budget have unknown completion.
    # Report the identification interval instead of discarding those rows.
    budgets = {}
    for cap in (8192, 16384, 32768, 65536, 131072):
        yes = sum(rows[i]["cost"] <= cap for i in completed)
        unknown = sum(r["censored"] and r["cost"] < cap for r in rows)
        budgets[str(cap)] = dict(predicted=fmean(completion_probability(m, s, cap) for s in medians),
                                 observed_bounds=[yes/n, (yes+unknown)/n], unknown=unknown)

    def band(ids):
        truth = [rows[i]["gain"] for i in ids]
        return dict(n=len(ids), positive=sum(y > 0 for y in truth),
                    negative=sum(y < 0 for y in truth), zero=truth.count(0),
                    mean_gain=fmean(truth), mean_predicted=fmean(signed[i] for i in ids),
                    mean_p_positive=fmean(positive[i] for i in ids))

    ranked = sorted(labelled, key=signed.__getitem__, reverse=True)
    gains = {}
    for pct in (10, 25, 50, 75, 100) if ranked else ():
        top = ranked[:math.ceil(len(ranked)*pct/100)]
        gains[str(pct)] = dict(threshold=signed[top[-1]], **band(top))
    return dict(rows=n, openings=len({r["opening"] for r in rows}), completed=len(completed),
                censored=n-len(completed), gain_labels=len(labelled),
                completed_log_actual_over_predicted_pct=quantiles,
                completed_median_factor_error=sorted(map(lambda v: math.exp(abs(v)), log_ratios))[
                    (len(log_ratios)-1)//2] if log_ratios else None,
                completion_by_budget=budgets, gain_top_pct=gains,
                gain_brier=fmean((positive[i]-(rows[i]["gain"] > 0))**2 for i in labelled)
                if labelled else None)


def main():
    for key in ("OPENBLAS_NUM_THREADS", "VECLIB_MAXIMUM_THREADS", "OMP_NUM_THREADS"):
        os.environ[key] = "1"
    src = Path("samples.jsonl")
    rows = [json.loads(line) for line in src.read_text().splitlines()]
    for r in rows:
        if not (type(r["opening"]) is int and 0 <= r["opening"] < 192
                and type(r["censored"]) is bool and type(r["cost"]) is int
                and r["cost"] >= int(not r["censored"]) and r["x"] and all(map(math.isfinite, r["x"]))
                and (r["gain"] is None or (not r["censored"] and -1 <= r["gain"] <= 1))):
            raise ValueError("invalid sample")
    train = [r for r in rows if r["opening"] < 160]
    calibration = [r for r in rows if r["opening"] >= 160]
    if not train or not calibration or len({len(r["x"]) for r in rows}) != 1:
        raise ValueError("missing split or inconsistent features")
    frozen = fit(train)
    d = len(frozen.means)
    raw = Path("router/teachers.ftm").read_bytes()
    report = dict(seed=SEED, epochs=EPOCHS, clip=CLIP, l2=L2, dimensions=[d, WIDTH, 4],
                  parameters=(d+1)*WIDTH+(WIDTH+1)*4+1, log_cost_scale=frozen.log_cost_scale,
                  packet_sha256=hashlib.sha256(raw).hexdigest(), packet_bytes=len(raw),
                  input_sha256=hashlib.sha256(src.read_bytes()).hexdigest(),
                  fit=summary(train, frozen), calibration=summary(calibration, frozen))
    with open("training.json", "x") as f:
        json.dump(report, f, indent=2, allow_nan=False)
        f.write("\n")
    print(json.dumps(report["calibration"], indent=2))


if __name__ == "__main__":
    main()
