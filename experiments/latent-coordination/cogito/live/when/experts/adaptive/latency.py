"""One-at-a-time timings on route-balanced calibration examples, with warm resident experts."""
from pathlib import Path
import json
import torch
from engine import build, load, early_pass, branch, timed, top, write, digest, LONG
from policy import gains, decide

def one(x, kind, s, b, gate):
    pp=[s.encode(x)]
    big=[b.encode(x)]
    empty=[[]]
    def routed():
        work,p0,p8,p24=early_pass(s,pp)
        obs=dict(kind=kind,nt=len(pp[0]),used=len(work[0]),
            p=[[round(v,7) for v in p[0]] for p in (p0,p8,p24)])
        mode=decide(gains(obs,gate),gate['cost'],obs['used'])
        if mode==0:return mode,top(p24[0])
        return mode,branch(s if mode==1 else b,pp if mode==1 else big,work,[0],mode==2)[0][1]
    def standalone(model,prompt):
        plan=model.extend(prompt,empty,LONG)
        return top(model.predict(prompt,plan)[0])
    result={}
    runs=[('graph',routed),('full8',lambda:standalone(s,pp)),('full14',lambda:standalone(b,big)),
          ('direct8',lambda:top(s.predict(pp,empty)[0])),('direct14',lambda:top(b.predict(big,empty)[0]))]
    for name,fn in runs:
        val,ms=timed(fn)
        result[name]=ms
        if name=='graph':result['route']=val[0]
    return result

@torch.inference_mode()
def run():
    w=json.loads(Path("weights.json").read_text())['history']
    cal=json.loads(Path("cal.json").read_text())['rows']
    chosen=[[],[],[]]
    for r in cal:
        a=decide(gains(r,w),w['cost'],r['used'])
        if len(chosen[a])<3:chosen[a].append(r['i'])
    s,b=load()
    samples=build()['cal']
    out=[]
    i=0
    one(samples[0][0],samples[0][2],s,b,w)
    for group in zip(*chosen):
        for i in group:
            x,_,k=samples[i]
            row=one(x,k,s,b,w)
            row['index']=i
            out.append(row)
            print(i,row,flush=True)
    write('latency.json',dict(rows=out,source=digest("latency.py"),weights=digest("weights.json")))
    print('done')
if __name__=='__main__':run()
