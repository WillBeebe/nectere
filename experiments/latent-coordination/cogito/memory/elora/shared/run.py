"""Run in a new scratch directory on Elora. All event histories are synthetic."""
import hashlib
import json
import os
import random
import struct
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from world import (CHOICES, POOL, WIDTH, START, TAIL, PROMPT, note, contribute, edits, order,
                   probes, requests, choose, path, answer, render)


def elapsed(t):
    return time.perf_counter_ns()-t


def digest(name):
    return hashlib.sha256(Path(name).read_bytes()).hexdigest()


def save(file,data):
    tmp=Path(file+".tmp")
    tmp.write_text(json.dumps(data,separators=(",",":"),allow_nan=False))
    tmp.replace(file)


class Pipe:
    def __init__(self,*cmd):
        self.proc=subprocess.Popen(cmd,stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True)
        self.info=self.receive()

    def receive(self):
        line=self.proc.stdout.readline()
        if not line:
            raise RuntimeError((self.proc.args,self.proc.poll()))
        return json.loads(line)

    def __call__(self,**req):
        self.proc.stdin.write(json.dumps(req,separators=(",",":"))+"\n")
        self.proc.stdin.flush()
        return self.receive()

    def close(self):
        self.proc.stdin.close()
        self.proc.stdout.close()
        assert self.proc.wait(timeout=60)==0


def gpu():
    return subprocess.check_output(["nvidia-smi","--query-gpu=name,memory.used,memory.free,utilization.gpu",
        "--format=csv,noheader,nounits"],text=True).strip()


def invoke(model,texts):
    result=model(prompts=texts)
    assert len(result["rows"])==len(texts)
    for row in result["rows"]:
        assert 0<row["used"]+1<512 and row["pred"]==row["logits"].index(max(row["logits"]))
    return result


def controls(m):
    digits=[1+(i*5+3)%8 for i in range(100)]
    random.Random(52188).shuffle(digits)
    result=invoke(m,[START+"Please "*((i*17)%5)+f"Output only the digit {d}."+TAIL
                     for i,d in enumerate(digits)])
    assert [x["pred"]+1 for x in result["rows"]]==digits, "copy control failed"
    return result


def check_state(graph,state):
    info=graph(op="audit")
    raw=struct.pack("<80000I",*(state.get(i,0) for i in range(10000,90000)))
    assert info["sha256"]==hashlib.sha256(raw).hexdigest()
    assert info["live"]==sum(bool(v) for v in state.values())
    return info


def steady(graph,state,t,short=False):
    qs=probes({},state,t,False)
    results=[]
    for rep in range(1 if short else 3):
        runs=[(w,mode) for w in (1,10,100) for mode in ("native","directory","memo","direct")]
        random.Random(6283+rep).shuffle(runs)
        for w,mode in runs:
            d=graph(op="measure",readers=w,count=400 if short else 120000,
                    probes=qs,direct=mode=="direct",shortcut=mode=="directory",memo=mode=="memo")
            assert sum(d.pop("failures"))==0
            results.append(dict(d,rep=rep,mode=mode))
    return results


def broad(g,state):
    # Same load, all different keys. No repeated request to benefit the memo.
    ids=POOL.copy()
    random.Random(141592).shuffle(ids)
    qs=[dict(id=k,after=path(state,k),group="pool") for k in ids]
    rows=[]
    for rep in range(3):
        for step in range(4):
            mode=("native","directory","memo","direct")[(rep+step)%4]
            result=g(op="measure",readers=100,count=len(qs),probes=qs,
                     memo=mode=="memo",direct=mode=="direct",shortcut=mode=="directory")
            assert result["hits"]==0 and sum(result.pop("failures"))==0
            rows.append(dict(result,mode=mode,rep=rep))
    return rows


def relay(g,m,state):
    # Fresh sequence per reader. Fetch the actual agent-written records
    # and ask for the current room digit. The answer is already on the page.
    ids=CHOICES.copy()
    random.Random(56175).shuffle(ids)
    t=time.perf_counter_ns()
    result=g(op="fetch",ids=ids)
    prompts=[START+f"Record: Package {key} is in room {answer(p)-91000}. "
             f"Which room is package {key} in? Give just the digit."+TAIL
             for key,p in zip(ids,result["paths"],strict=True)]
    outputs=invoke(m,prompts)
    ns=elapsed(t)
    assert result["paths"]==[path(state,k) for k in ids]
    return dict(ids=ids,paths=result["paths"],wall_ns=ns,inference=outputs)


class Agent:
    """Each actor contributes a feed and its own decision from the shared 8B decoder."""
    def __init__(self,i):
        self.i=i
        self.round=0

    def submit(self,gate,t,digit):
        assert self.round==t
        gate.wait(timeout=30)
        self.round+=1
        return contribute(t,self.i,digit) if t<10 else edits(self.i)


def publish(pool,agents,graph,model,state,t,short=False):
    edit=t==10
    info=dict(t=t,order=order(t))
    # Keep the model unaware of the reference and of all competing feeds.
    decisions=[None]*10
    if not edit:
        notes=[note(t,i) for i in range(10)]
        if model:
            info["inference"]=invoke(model,[txt for txt,key in notes])
            decisions=[1+max(range(7),key=row["logits"].__getitem__)
                       for row in info["inference"]["rows"]]
        else:
            decisions=[key for txt,key in notes]
        info["digits"]=decisions
        info["correct"]=sum(d==key for d,(_,key) in zip(decisions,notes,strict=True))
    barrier=threading.Barrier(10)
    pending=[pool.submit(a.submit,barrier,t,decisions[a.i]) for a in agents]
    bundles=[pending[i].result() for i in order(t)]
    if short:
        bundles=[r[:100] for r in bundles]
    if model and not edit:
        # Tokenize the actual history in whole-record chunks, without evaluation.
        info["tokens"]=[model(count=render(b))["n"] for b in bundles]
        assert info["tokens"]==[WIDTH*13]*10
    info["rows"]=[len(b) for b in bundles]
    info["feeds"]=[hashlib.sha256(render(b).encode()).hexdigest() for b in bundles]
    after=state.copy()
    for b in bundles:
        after.update(b)
    if t==0:
        result=graph(op="commit",bundles=bundles)
    else:
        qs=probes(state,after,min(t,9),True)
        result=graph(op="mixed",bundles=bundles,readers=100,probes=qs,memo=(t%3==2),direct=(t%3==0))
        result["mode"]=("direct","native","memo")[t%3]
        assert len(result["clients"])==100
        for r in result["clients"]:
            assert r["Old"]>0 and r["New"]==128
            assert r["BadOld"]==r["BadNew"]==r["Regressed"]==0
    info["commit"]=result
    state.update(after)
    return info


def fetch(g,ids,state):
    r=g(op="fetch",ids=ids)
    assert r["paths"]==[path(state,k) for k in ids]
    return r


def read_burst(g,m,items,state):
    start=time.perf_counter_ns()
    result=invoke(m,[START+PROMPT+x["text"]+TAIL for x in items])
    ids=[choose(x,y["logits"]) for x,y in zip(items,result["rows"],strict=True)]
    reply=g(op="fetch",ids=ids)
    rooms=[answer(p) for p in reply["paths"]]
    wall=elapsed(start)
    assert reply["paths"]==[path(state,k) for k in ids]
    return dict(ids=ids,rooms=rooms,wall_ns=wall,graph_ns=reply["burst_ns"],inference=result)


def read_test(g,m,state):
    items=requests()
    # The same first 100 cases are replayed at smaller widths. They do not
    # add independent examples. Alternate order to reduce time-order bias.
    out=[]
    for i in range(10):
        widths=[100,10,1] if i%2==0 else [1,10,100]
        for width in widths:
            if width==100:
                starts=[i*100]
            elif width==10:
                starts=[i*10]
            else:
                starts=range(i*10,i*10+10)
            for start in starts:
                b=read_burst(g,m,items[start:start+width],state)
                out.append(dict(start=start,width=width,**b))
        print("readers",i+1,"of 10",flush=True)
    return out


def retention(g,bursts,state):
    records=[]
    for b in bursts:
        if b["width"]==100:
            records.extend(fetch(g,b["ids"],state)["paths"])
    return records

def main():
    if not __debug__:
        raise RuntimeError("assertions required")
    mode=sys.argv[1]
    assert mode in ("race","cpu","trial")
    short=mode=="race"
    directory=Path(mode)
    directory.mkdir(mode=0o700)
    compact=str(directory/"checkpoint")
    t0=time.perf_counter_ns()
    m=None
    output=mode+".json"
    assert not Path(output).exists()
    out=dict(mode=mode,rounds=[],measurements={},audit={})
    if mode=="trial":
        out["files"]={f:digest(f) for f in ("graph","graph.go","batch","batch.cpp",
                                             "world.py","run.py","PROTOCOL.md")}
        out["gpu_before"]=gpu()
        t=time.perf_counter_ns()
        m=Pipe("./batch","qwen.gguf")
        out["model"]=m.info
        out["load_ns"]=elapsed(t)
        out["controls"]=controls(m)
        out["gpu_loaded"]=gpu()
        print("model ready",out["gpu_loaded"],flush=True)
    binary=os.environ.get("GRAPH","./graph")
    g=Pipe(binary,str(directory))
    out["start"]=g.info
    assert g.info["head"]["Events"]==0
    state={}
    agents=[Agent(i) for i in range(10)]
    try:
        with ThreadPoolExecutor(max_workers=10) as pool:
            for t in range(10):
                info=publish(pool,agents,g,m,state,t,short)
                out["rounds"].append(info)
                print("round",t+1,info["commit"]["head"]["Events"],"writer choices",
                      info["correct"],flush=True)
                if t in (0,9):
                    phase="first" if t==0 else "grown"
                    out["audit"][phase]=check_state(g,state)
                    out["measurements"][phase]=steady(g,state,t,short)
                    save(output+".progress",out)
            if m:
                out["broad"]=broad(g,state)
                out["gpu_read"]=gpu()
                out["relay"]=relay(g,m,state)
                out["readers"]=read_test(g,m,state)
                out["gpu_done"]=gpu()
                out["end_control"]=controls(m)
                m.close()
                m=None
                save(output+".progress",out)
            out["edit"]=publish(pool,agents,g,None,state,10,short)
        out["audit"]["edit"]=check_state(g,state)
        out["compact"]=g(op="compact",dir=compact)
        g.close()
        t=time.perf_counter_ns()
        g=Pipe(binary,compact)
        out["restart"]=dict(g.info,process_ns=elapsed(t))
        assert out["compact"]["head"]==g.info["head"]
        out["audit"]["restart"]=check_state(g,state)
        out["measurements"]["restart"]=steady(g,state,9,short)
        if mode=="trial":
            out["retention"]=retention(g,out["readers"],state)
    finally:
        g.close()
        if m:
            m.close()
    out["total_ns"]=elapsed(t0)
    save(output,out)
    print("saved",output,digest(output),flush=True)


if __name__=="__main__":
    main()
