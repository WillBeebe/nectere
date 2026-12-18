"""Fit and freeze controllers on shard A only. Training requires NumPy."""
import json
import numpy as np
from horizon_data import ROOT, cases, validate, digest, metrics
from gate import features, predict, choose


def fit(train,history):
    raw=np.array([features(r["obs"],history) for r in train],dtype=float)
    mean=raw.mean(axis=0)
    scale=raw.std(axis=0).clip(min=.075)
    x=((raw-mean)/scale).clip(-4,4)
    labels=np.eye(8)[[r["joint"] for r in train]]
    # Regression targets, in 1,024-token units, are supervision only.
    work=np.array([[r["x"]["n"]-r["obs"]["used"],r["y"]["n"]] for r in train])/1024
    fitted=dict(history=history,means=mean.tolist(),scales=scale.tolist(),nets=[])
    for seed in [271,382,493,504]:
        rng=np.random.default_rng(seed)
        params=[rng.normal(0,.16,(24,x.shape[1])),np.zeros(24),
                rng.normal(0,.16,(10,24)),np.zeros(10)]
        avg=[np.zeros_like(p) for p in params]
        sq=[np.zeros_like(p) for p in params]
        for step in range(1,121):
            a,b,w,c=params
            h=np.tanh(x@a.T+b)
            out=h@w.T+c
            p=np.exp(out[:,:8]-out[:,:8].max(1,keepdims=True))
            p/=p.sum(1,keepdims=True)
            # Joint cross-entropy plus 0.25 * squared error on each duration.
            dy=np.concatenate((p-labels,.5*(out[:,8:]-work)),axis=1)/len(train)
            dh=(dy@w)*(1-h*h)
            grad=[dh.T@x+.003*a,dh.sum(0),dy.T@h+.003*w,dy.sum(0)]
            for j,g in enumerate(grad):
                avg[j]=.9*avg[j]+.1*g
                sq[j]=.999*sq[j]+.001*g*g
                params[j]-=.009*(avg[j]/(1-.9**step))/(np.sqrt(sq[j]/(1-.999**step))+1e-8)
        fitted["nets"].append([p.tolist() for p in params])
    return fitted


def calibrate(cal,m):
    preds=[predict(r["obs"],m) for r in cal]
    reference=sum(r["x"]["n"] for r in cal)
    options=[]
    for rate in (0,.01,.02,.04,.08,.12,.20,.32,.5,1,2,5,10):
        for fee in (0,.015,.03,.05,.08,.12,.16,.2,.3,.5,1):
            m["prices"]=[rate,fee]
            result=metrics(cal,[choose(p,m) for p in preds])
            if result["weighted_tokens"]>reference*1.10 or result["counts"][2]>.15*len(cal):
                continue
            options.append((-result["correct"],result["weighted_tokens"],rate,fee))
    if not options:raise ValueError("No feasible price pair")
    _,_,rate,fee=min(options)
    m["prices"]=[rate,fee]
    m["calibration"]=metrics(cal,[choose(p,m) for p in preds])
    m["calibration"]["all_local_reference"]=reference


def train_models(rows):
    train=[r for r in rows if r["split"]=="train"]
    cal=[r for r in rows if r["split"]=="cal"]
    assert not {r["stem"] for r in train}.intersection(r["stem"] for r in cal)
    models={}
    for name in ("snapshot","history"):
        m=fit(train,name=="history")
        calibrate(cal,m)
        models[name]=m
    return models


if __name__=="__main__":
    for key in ("a8","a14"):validate(key)
    rows=cases("a")
    assert sum(r["split"]=="train" for r in rows)==608 and len(rows)==800
    models=train_models(rows)
    for name,m in models.items():
        print(name,m["prices"],m["calibration"])
    files=["train.py","horizon_data.py","gate.py","a8_manifest.json","a14_manifest.json"]
    checkpoint=dict(models=models,files={k:digest(k) for k in files},numpy=np.__version__)
    (ROOT/"weights.json").write_text(json.dumps(checkpoint,separators=(",",":"),allow_nan=False)+"\n")
