"""Exploratory length comparison on fixed prefixes. Do not fit a new controller."""
import torch, json, time
from pathlib import Path
from engine import load, build, top, LONG, SHORT, BATCH, write, digest
from replicate import unseen

@torch.inference_mode()
def measure(model,batch):
    pp=[model.encode(x[0]) for x in batch]
    empty=[[] for _ in pp]
    if model.size=='8B':
        plans=model.extend(pp,empty,SHORT)
        plans=model.extend(pp,plans,LONG-SHORT)
    else:
        plans=model.extend(pp,empty,LONG)
    at_limit=[i for i,g in enumerate(plans) if len(g)==LONG]
    final=list(plans)
    if at_limit:
        more=model.extend([pp[i] for i in at_limit],[plans[i] for i in at_limit],256-LONG)
        for i,plan in zip(at_limit,more):
            assert plan[:LONG]==plans[i]
            final[i]=plan
    readouts=[]
    for limit in (88,160,256):
        readouts.append([top(p) for p in model.predict(pp,[x[:limit] for x in final])])
    return [dict(n=len(x),answers=list(values)) for x,values in zip(final,zip(*readouts))]

if __name__=='__main__':
    s,b=load()
    blocks=[]
    for key,items,count in [('unseen',unseen(),320),('rewrite',build()['rewrite'],160)]:
        for off in range(0,count,BATCH):
            batch=items[off:off+BATCH]
            block=dict(name=key,offset=off)
            for model in (s,b):
                block[model.size]=measure(model,batch)
                print(key,off,model.size,time.strftime('%H:%M:%S'),flush=True)
            blocks.append(block)
    files=['length.py','replicate.py','engine.py','tasks.py','fixed_unseen.json','fixed_rewrite.json']
    write('length.json',dict(files={f:digest(f) for f in files},blocks=blocks))
    print("done")
