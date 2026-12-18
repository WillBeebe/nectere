"""Fit local readouts, freeze policies and prices before opening the test panel."""
import numpy as np

from controller import (CAPS, FIRST, LAST, PREMIUM, RIDGE, TARGETS, UNIT,
                        action, choice, features, labels, predict)
from panel import ROOT, at, dump, paired
from puzzles import FAMILIES
from worker import digest


def fit(rows, j, history):
    vectors, ys = [], []
    for r in rows:
        x, y = r["x"], r["y"]
        if j > FIRST and len(x["checks"]) <= j:
            continue
        prefix = x["checks"][:j+1]
        now = choice(prefix[-1]) == r["key"]
        wait, ask, u, p = labels(now, r["local"], r["peer"])
        vectors.append(features(prefix, j, history))
        ys.append([wait, ask, (x["n"]-prefix[-1]["n"])/UNIT, y["n"]/UNIT, u, p])
    # A never-reached checkpoint has no evidence for further spending.
    if not vectors:
        dim = len(features(rows[0]["x"]["checks"][:FIRST+1], FIRST, history))
        return dict(n=0, mean=[0.]*dim, scale=[1.]*dim, bias=[0.]*len(TARGETS),
                    weights=[[0.]*dim for _ in TARGETS])
    x, y = np.array(vectors), np.array(ys)
    mean, scale = x.mean(axis=0), x.std(axis=0).clip(min=.075)
    z = ((x-mean)/scale).clip(-4., 4.)
    bias = y.mean(axis=0)
    w = np.linalg.solve(z.T @ z + RIDGE*np.eye(z.shape[1]), z.T @ (y-bias))
    return dict(n=len(vectors), mean=mean.tolist(), scale=scale.tolist(),
                bias=bias.tolist(), weights=w.T.tolist())


def calibrate(rows, policy):
    # Compute every *available* state once. Stop reading at the first chosen exit.
    options = []
    for r in rows:
        checks = r["x"]["checks"]
        options.append([(j, at(r["x"],j), predict(checks[:j+1], j, policy))
                        for j in range(FIRST, max(FIRST+1, len(checks)))])
    local = sum(r["x"]["n"] for r in rows)
    candidates = []
    for price in (0., .002, .005, .01, .02, .04, .08, .12, .2, .4, .8, 2., 10., 100.):
        for fee in (0., .01, .02, .03, .04, .06, .08, .1, .15, .2, .3, .5, 1., 100.):
            calls = right = work = 0
            for r, states in zip(rows, options, strict=True):
                for j, c, pred in states:
                    a = action(c, j, pred, price, fee)
                    if a == "wait":
                        continue
                    work += c["n"]
                    if a == "call":
                        work += PREMIUM * r["y"]["n"]
                        calls += 1
                        right += r["peer"]
                    else:
                        right += choice(c) == r["key"]
                    break
                else:
                    raise AssertionError("waited after a final stop")
            if calls <= .25*len(rows) and work <= 1.15*local:
                candidates.append((-right, work, calls, price, fee))
    neg, work, calls, price, fee = min(candidates)
    policy["prices"] = dict(price=price, fee=fee)
    policy["cal"] = dict(n=len(rows), right=-neg, work=work, local=local, calls=calls)


def train(fit_rows, cal):
    policies = {}
    for name,history in (("history",True), ("snapshot",False)):
        policy = dict(history=history, models={str(CAPS[j]):fit(fit_rows, j, history)
                                               for j in range(FIRST, LAST+1)})
        calibrate(cal, policy)
        policies[name] = policy
    family = {}
    for f in FAMILIES:
        changes = [int(r["peer"])-int(r["local"]) for r in fit_rows if r["family"] == f]
        family[f] = sum(changes)/len(changes)
    return dict(policies=policies, family=family, targets=TARGETS, unit=UNIT, ridge=RIDGE,
                inputs={f:digest(ROOT/f) for f in ("8b_fit.json","14b_fit.json","puzzles.py",
                    "worker.py","panel.py","controller.py","train.py","PROTOCOL.md")})


if __name__ == "__main__":
    weights = train(paired("fit"), paired("cal"))
    dump("weights.json", weights)
    for name, p in weights["policies"].items():
        print(name, p["prices"], p["cal"], [m["n"] for m in p["models"].values()])
