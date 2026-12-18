"""Capacity study. Fit and score are separate commands. Requires only NumPy."""
import argparse
import platform
import time

import numpy as np

from controller import FIRST, LAST, features
from panel import ROOT, dump, load, paired
from worker import digest

SHAPES = {"small": (23,24,16,2), "million": (23,1028,946,2)}
SEEDS = range(44,49)
KEYS = ("w1","b1","w2","b2","w3","b3")


def matrix(rows):
    x = [features(r["x"]["checks"][:FIRST+1], FIRST, True) for r in rows]
    y = [[r["local"], r["peer"]] for r in rows]
    return np.array(x,dtype=np.float32), np.array(y,dtype=np.float32)


def init(shape, seed):
    rng = np.random.default_rng(seed)
    out = []
    for a,b in zip(shape,shape[1:]):
        out.extend([rng.standard_normal((a,b),dtype=np.float32)/np.float32(a**.5),
                    np.zeros(b,np.float32)])
    return out


def forward(x, params):
    a,b,c,d,e,f = params
    h = np.tanh(x@a+b)
    g = np.tanh(h@c+d)
    return h,g,g@e+f


def sigmoid(t):
    return 1/(1+np.exp(-np.clip(t,-60.,60.)))


def loss(z,y):
    return float(np.mean(np.logaddexp(0.,z) - y*z))


def gradients(x,y,params):
    h,g,z = forward(x,params)
    dz = (sigmoid(z)-y)/y.size
    dg = (dz@params[4].T)*(1.-g*g)
    dh = (dg@params[2].T)*(1.-h*h)
    return [x.T@dh,dh.sum(axis=0),h.T@dg,dg.sum(axis=0),g.T@dz,dz.sum(axis=0)]


def train(x,y,c,k,shape,seed,steps=120):
    # Retain the earliest checkpoint in a tie. Both output heads have equal weight.
    params = init(shape,seed)
    lr = .015*24/shape[1]
    m = [np.zeros_like(w) for w in params]
    v = [np.zeros_like(w) for w in params]
    best = float("inf")
    for t in range(1,steps+1):
        grads = gradients(x,y,params)
        for w,g,a,b in zip(params,grads,m,v,strict=True):
            a *= .9
            a += .1*g
            b *= .999
            b += .001*g*g
            w -= (lr/(1-.9**t)) * a / (np.sqrt(b/(1-.999**t))+1.e-8)
        cost = loss(forward(c,params)[2],k)
        if cost < best:
            best, epoch, keep = cost, t, [w.copy() for w in params]
    assert all(np.isfinite(w).all() and w.dtype==np.float32 for w in keep)
    return keep,dict(step=epoch,fit_loss=loss(forward(x,keep)[2],y),cal_loss=best)


def normalize(x,mean,scale):
    return ((x-mean)/scale).clip(-4.,4.)


def fit():
    x,y = matrix(paired("fit"))
    c,k = matrix(paired("cal"))
    mean,scale = x.mean(axis=0),x.std(axis=0).clip(min=.075)
    x,c = normalize(x,mean,scale), normalize(c,mean,scale)
    records = {}
    for tag,shape in SHAPES.items():
        start = time.perf_counter()
        logs, frozen = [], dict(mean=mean,scale=scale)
        for seed in SEEDS:
            params,log = train(x,y,c,k,shape,seed)
            logs.append(dict(seed=seed,**log))
            if seed==SEEDS.start:
                frozen.update(dict(zip(KEYS,params,strict=True)))

        filename = f"{tag}.npz"
        np.savez(ROOT/filename,**frozen)
        count = sum(w.size for w in params)
        assert count == (1000000 if tag=="million" else 1010)
        records[tag] = dict(shape=shape,n=count,runs=logs,seconds=time.perf_counter()-start,
                            float32_bytes=sum(w.nbytes for w in params),saved=digest(ROOT/filename))
        print(tag, count, logs[0], round(records[tag]["seconds"],2),"s",flush=True)
    dump("capacity_fit.json",dict(records=records,numpy=np.__version__,system=platform.machine(),
        inputs={f:digest(ROOT/f) for f in ("capacity.py","CAPACITY.md","8b_fit.json",
                                         "14b_fit.json","controller.py","panel.py")}))


def timing(x,params):
    out = {}
    for n in (1,120):
        u = x[:n].copy()
        for _ in range(20):
            sigmoid(forward(u,params)[2])
        samples = []
        for _ in range(300):
            start = time.perf_counter_ns()
            sigmoid(forward(u,params)[2])
            samples.append((time.perf_counter_ns()-start)/1e3)
        out[n] = dict(median_us=float(np.median(samples)),p95_us=float(np.percentile(samples,95)))
    return out


def choices(x,params):
    probs = sigmoid(forward(x,params)[2])
    delta = probs[:,1]-probs[:,0]
    return sorted(int(i) for i in np.argsort(-delta,kind="stable")[:len(x)//4])


def score():
    from evaluate import cluster_ci, evaluate_routes, frozen
    from verify_traces import verify
    from random_calls import evaluate as random_calls
    frozen()
    verify()
    fitting = load("capacity_fit.json")
    for file,sha in fitting["inputs"].items():
        assert digest(ROOT/file)==sha
    test = paired("test")
    x,y = matrix(test)
    baseline = [r["i"] for r in load("routes.json") if "history" in r["called"]]
    assert len(baseline)==len(test)//4
    selections = dict(ridge=baseline)
    results = {}
    for tag in SHAPES:
        filename = ROOT/f"{tag}.npz"
        assert digest(filename)==fitting["records"][tag]["saved"]
        with np.load(filename,allow_pickle=False) as frozen_file:
            u = normalize(x, frozen_file["mean"],frozen_file["scale"])
        a,b = matrix(paired('fit'))
        c,d = matrix(paired('cal'))
        mean,scale = a.mean(axis=0),a.std(axis=0).clip(min=.075)
        reps = []
        for seed in SEEDS:
            if seed==SEEDS.start:
                with np.load(filename,allow_pickle=False) as weights:
                    params = [weights[key] for key in KEYS]
            else:
                # A checkout only needs the main checkpoint. Regenerate the sensitivity fits.
                params,record = train(normalize(a,mean,scale),b,normalize(c,mean,scale),d,SHAPES[tag],seed)
                earlier = fitting["records"][tag]["runs"][seed-SEEDS.start]
                assert abs(record["cal_loss"]-earlier["cal_loss"])<.001
            ids = choices(u,params)
            correct = sum(r["peer"] if i in ids else r["local"] for i,r in enumerate(test))
            reps.append(dict(seed=seed,correct=correct,test_loss=loss(forward(u,params)[2],y)))
            if seed==SEEDS.start:
                selections[tag] = ids
                routes = [(FIRST,True) if i in ids else (LAST,False) for i in range(len(test))]
                out = evaluate_routes(test,routes)
                assert out["correct"]==correct
                out.update(selected=ids,forward=timing(u,params),
                           null=random_calls([(r["family"],r["local"],r["peer"],i in ids)
                                              for i,r in enumerate(test)]))
                results[tag] = out
        results[tag]["seeds"] = reps
        print(tag,[(r["seed"],r["correct"]) for r in reps],results[tag]["forward"])
    for tag in ("ridge","small"):
        results["million_minus_"+tag] = cluster_ci([(i, (int(i in selections["million"]) -
            int(i in selections[tag])) * (int(r["peer"])-int(r["local"]))) for i,r in enumerate(test)])
    dump("capacity.json",results)


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation",choices=["fit","score"])
    (fit if parser.parse_args().operation=="fit" else score)()
