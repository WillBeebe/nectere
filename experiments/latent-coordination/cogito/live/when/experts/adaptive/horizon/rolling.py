"""Exploratory policy. Reconsider the remaining benefit of local work at four milestones."""
from collections import Counter
import numpy as np
from gate import features
from horizon_data import ROOT, cases, validate, answer, at, observe, PREMIUM, save

STEPS=(256,512,1024,2048)
RIDGE=48.


def state(row,cap):
    obs=observe(row['x'],row['mode'],cap)
    for k in ('p','rep','opened'):
        obs[k]=obs[k][-3:]
    obs['used']*=256/cap
    return features(obs,True)


def fit(rows,cap):
    # Condition on having reached the checkpoint. No answer key or remaining length is in state().
    block=[r for r in rows if cap==256 or r["x"]["n"]>=cap]
    x=np.array([state(r,cap) for r in block])
    y=[]
    for r in block:
        now=int(answer(at(r["x"],cap))==r["target"])
        y.append([r["hits"][1]-now,r["hits"][2]-now,
                  max(0,r["x"]["n"]-cap)/1024,PREMIUM*r["y"]["n"]/1024])
    y=np.array(y)
    mean=x.mean(axis=0)
    scale=x.std(axis=0).clip(min=.075)
    z=((x-mean)/scale).clip(-4,4)
    w=np.linalg.solve(z.T@z+RIDGE*np.eye(z.shape[1]),z.T@(y-y.mean(axis=0)))
    return dict(n=len(block),mean=mean.tolist(),scale=scale.tolist(),w=w.tolist(),bias=y.mean(axis=0).tolist())


def forecast(row,cap,model):
    x=np.array(state(row,cap))
    z=((x-model['mean'])/model['scale']).clip(-4,4)
    return (z@model['w']+model['bias']).tolist()


def plan(rows,models):
    return [[forecast(r,cap,models[cap]) if cap==256 or r["x"]["n"]>=cap else None
             for cap in STEPS] for r in rows]


def decide(row,predictions,price,fee,rolling):
    # Only the current prediction gets read. Later states are unavailable until a continuation.
    for cap,forecasted in zip(STEPS,predictions):
        if forecasted is None:break
        dg,pg,work,peer=forecasted
        values=[0.,dg-price*max(work,0) if row["x"]["n"]>=cap else -100.,
                pg-price*max(peer,0)-fee]
        a=answer(values)
        if a==0:return 'finish',min(row["x"]["n"],cap),cap
        if a==2:return 'ask',min(row["x"]["n"],cap),cap
        if not rolling:break
    return 'continue',row["x"]["n"],4096


def score(rows,plans,prices,rolling=True):
    decisions=Counter()
    success=small=peer=early=0
    for r,p in zip(rows,plans,strict=True):
        action,used,cap=decide(r,p,*prices,rolling)
        small+=used
        if action=="ask":
            peer+=r["y"]["n"]
            success+=r["hits"][2]
        else:
            success+=int(answer(at(r['x'],cap))==r['target'])
        early+=action=="finish" and r['x']['n']>=cap
        decisions[action,cap]+=1
    return dict(n=len(rows),correct=success,early_stops=early,
                counts={f"{a}_{c}":n for (a,c),n in sorted(decisions.items())},
                calls=sum(n for (a,c),n in decisions.items() if a=='ask'),
                tokens8=small,tokens14=peer,weighted_tokens=small+PREMIUM*peer)


def calibrate(cal,plans):
    feasible=[]
    for price in (0,.01,.02,.04,.08,.12,.2,.32,.5,1,2,5,10):
        for fee in (0,.015,.03,.05,.08,.12,.16,.2,.3,.5,1):
            curve=score(cal,plans,(price,fee))
            if curve["calls"]<=.15*len(cal) and curve["weighted_tokens"]<=1.1*sum(r["x"]["n"] for r in cal):
                feasible.append((-curve["correct"],curve["weighted_tokens"],price,fee))
    return min(feasible)[2:]


def run():
    for k in ("a8","a14","b8","b14"):validate(k)
    train=[r for r in cases("a") if r["split"]=="train"]
    cal=[r for r in cases("a") if r["split"]=="cal"]
    models={cap:fit(train,cap) for cap in STEPS}
    cp=plan(cal,models)
    prices=calibrate(cal,cp)
    save("rolling_weights.json",dict(models=models,prices=prices,cal=score(cal,cp,prices)))
    out={}
    for name in ("all","ordinary","paired","challenge"):
        rows=[r for r in cases("b") if name=="all" or r["mode"]==name]
        fp=plan(rows,models)
        out[name]=dict(recheck=score(rows,fp,prices),single=score(rows,fp,prices,False))
    save("rolling.json",out)
    print(prices,out["all"])


if __name__=="__main__":run()
