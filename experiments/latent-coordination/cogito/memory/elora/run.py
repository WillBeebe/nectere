"""Run on Elora. Reports anonymous constrained answer IDs, never reads the key."""
import argparse
import contextlib
import hashlib
import json
from pathlib import Path
import subprocess
import time

from world import (INTRO,MAX,SEEDS,SMALL,present,render,roots,suffix,world)

GRAPH = "./cogitamus-elora-graph-linux"
WEIGHTS = {14:"a0dfe649137410b7d82f06a209240508e218f32f5b6fd81b69d6932160cfcd9d",
           8:"408b955510e196121c1c375201744783b5c9a43c7956d73fc78df54c66e883d6"}


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def save(name,value):
    tmp=Path(name+".tmp")
    tmp.write_text(json.dumps(value,separators=(",",":"),allow_nan=False))
    tmp.replace(name)


def us(start):
    return round((time.perf_counter_ns()-start)/1000,3)


class Process:
    def __init__(self,*cmd):
        self.p = subprocess.Popen(cmd,stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True)
    def receive(self):
        raw = self.p.stdout.readline()
        if not raw:
            raise RuntimeError(f"{self.p.args} exited with {self.p.poll()}")
        d=json.loads(raw)
        if d.get("error"):
            raise RuntimeError(d["error"])
        return d
    def __call__(self,**d):
        self.p.stdin.write(json.dumps(d,separators=(",",":"))+"\n")
        self.p.stdin.flush()
        return self.receive()
    def close(self):
        self.p.stdin.close()
        code=self.p.wait(timeout=60)
        self.p.stdout.close()
        if code:
            raise RuntimeError(f"{self.p.args} exited with {code}")


def graph_open(folder,snap):
    t=time.perf_counter_ns()
    g=Process(GRAPH,folder)
    stats=g(op="get",ids=[],depth=1)
    snap["open"]=dict(stats,wall_us=us(t))
    return g


def snapshot(g,op,**fields):
    start=time.perf_counter_ns()
    d=g(op=op,**fields)
    return dict(d,wall_us=us(start))


def graph_retrieve(g,ids,q,seed):
    response=g(op="get",ids=ids,depth=3)
    facts=present(q,response["edges"],seed)
    return facts,response["ns"]


def audit_current(g,records):
    state=dict(records)
    # Check every key, including previously deleted ones. Ignore order and absent vs zero.
    ids=list(state)
    out={}
    for i in range(0,len(ids),4096):
        out.update(g(op="get",ids=ids[i:i+4096],depth=1)["edges"])
    assert all(out.get(k,0)==v for k,v in state.items())
    return dict(keys=len(state),live=sum(bool(v) for v in state.values()))


def session_readout(model,q,out,cap,*,prompt=None,fill=False):
    d=dict(suffix=suffix(q))
    if prompt is not None:
        d.update(prompt=prompt,fill=fill)
    out.update(model(**d))
    assert out["used"]+1<=cap
    if fill:
        assert out["used"]+1==cap


def raw(model,w,cap,width):
    # Use the latest complete records. Each query has an identical token budget.
    qs=w["qs"]
    prefix_n=model(count=INTRO)["n"]
    qn={model(count=suffix(q))["n"] for q in qs}
    assert len(qn)==1
    n=(cap-1-prefix_n-qn.pop())//width
    assert n>0 and len(w["first"])>=n
    prefix=INTRO+render(w["first"][-n:])
    assert model(count=prefix)["n"]==prefix_n+n*width
    rows=[]
    for i,q in enumerate(qs):
        start=time.perf_counter_ns()
        row=dict(i=i)
        session_readout(model,q,row,cap,prompt=prefix if i==0 else None,fill=True)
        row["wall_us"]=us(start)
        rows.append(row)
    return dict(retained=n,rows=rows)


def graph_phase(g,w,model=None):
    rows=[]
    for i,q in enumerate(w["qs"]):
        start=time.perf_counter_ns()
        # The first 36 rows are the fixed, non-target decoy pool.
        ids=roots(q,w["first"],w["seed"])
        facts,ns=graph_retrieve(g,ids,q,w["seed"])
        text=INTRO+render(facts)
        row=dict(i=i,edges=facts,lookup_ns=ns,prep_us=us(start))
        if model:
            session_readout(model,q,row,SMALL,prompt=text)
        row["wall_us"]=us(start)
        rows.append(row)
    return rows


def graph_session(w,folder,model,size,stats):
    g=graph_open(folder,stats)
    assert stats["open"]["rows"]==0
    try:
        stats["initial"]=snapshot(g,"append",edges=w["first"])
        stats["twice"]=graph_phase(g,w,model)
        if size==14:
            return
        stats["growth"]=snapshot(g,"append",edges=w["more"])
        stats["twenty"]=graph_phase(g,w,model)
        assert [r["edges"] for r in stats["twice"]]==[r["edges"] for r in stats["twenty"]]
        stats["edit"]=snapshot(g,"append",edges=w["updates"])
        stats["before"]=graph_phase(g,w)
        stats["compact"]=snapshot(g,"compact")
    finally:
        g.close()
    # Force an independent file open after compaction. Model prompts are reset on every call.
    after={}
    g=graph_open(folder,after)
    try:
        assert stats["compact"]["head"]==after["open"]["head"]
        stats["restart"]=after["open"]
        stats["pruned"]=graph_phase(g,w,model)
        assert [r["edges"] for r in stats["pruned"]]==[r["edges"] for r in stats["before"]]
        stats["verified"]=audit_current(g,w["first"]+w["more"]+w["updates"])
        assert stats["compact"]["rows"]==stats["verified"]["live"]
    finally:
        g.close()


def check_letters(model):
    results=[]
    for i,c in enumerate("ABCDEFGH"):
        r=model(prompt="<|im_start|>user\n",
                suffix=f"Respond with exactly the uppercase letter {c} and no other words."
                       "<|im_end|>\n<|im_start|>assistant\n<think>\n\n</think>\n\n")
        results.append(r["pred"])
    if results!=list(range(8)):
        raise RuntimeError(f"letter readout failed {results}")
    return results


def gpu():
    return subprocess.check_output(["nvidia-smi","--query-gpu=name,memory.used,memory.free",
                                    "--format=csv,noheader,nounits"],text=True).strip()


def run(size,mode,prefix):
    cap=MAX if mode=="full" else SMALL
    name=f"{prefix}_{size}_{mode}.json"
    if Path(name).exists():
        raise FileExistsError(name)
    start=time.perf_counter_ns()
    out=dict(size=size,cap=cap,mode=mode,seeds=SEEDS,panels=[],
             sources={f:digest(f) for f in ("run.py","world.py","readout.cpp",GRAPH,"readout") if size or f!="readout"})
    out["gpu_before"]=gpu()
    t=time.perf_counter_ns()
    with contextlib.ExitStack() as stack:
        model=None
        if size:
            filename=f"Qwen3-{size}B-Q8_0.gguf"
            out["sha256"]=WEIGHTS[size]
            out["file_bytes"]=Path(filename).stat().st_size
            model=stack.enter_context(contextlib.closing(Process("./readout",filename,str(cap))))
            info=model.receive()
            out.update(info=info,load_us=us(t),gpu_loaded=gpu())
            out["copy"]=check_letters(model)
            width=info["row"]
            assert info["limit"]==MAX and info["positions"]==cap and len(set(info["letters"]))==8
            # Run a short throwaway query before timing. No panel prefix is cached.
            q=world(12,width)["qs"][0]
            model(prompt=INTRO,suffix=suffix(q))
        else:
            width=13
        out["width"]=width
        for seed in SEEDS:
            w=world(seed,width)
            s=dict(seed=seed,records=len(w["first"]),growth_records=len(w["more"]))
            if model:
                # Actual counts from the loaded model tokenizer, with no implicit BOS.
                s["stream_tokens"]=model(count=render(w["first"]))["n"]
                assert s["stream_tokens"]==len(w["first"])*width>=2*MAX
            if mode=="full":
                s["full"]=raw(model,w,MAX,width)
            else:
                if size==8:
                    s["short"]=raw(model,w,SMALL,width)
                    s["grown_tokens"]=s["stream_tokens"]+model(count=render(w["more"]))["n"]
                    assert s["grown_tokens"]==(len(w["first"])+len(w["more"]))*width>=20*MAX
                folder=f"{prefix}_{size}_world_{seed}"
                graph_session(w,folder,model,size,s)
            s["gpu"]=gpu() if model else None
            out["panels"].append(s)
            save(name+".progress",out)
            print("panel",name,seed,"completed",round(us(start)/1e6,1),flush=True)
    out["elapsed_s"]=us(start)/1e6
    save(name,out)
    print("saved",name,digest(name),flush=True)


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("size",type=int,choices=[0,8,14])
    p.add_argument("mode",choices=["full","graph"])
    p.add_argument("prefix")
    a=p.parse_args()
    run(a.size,a.mode,a.prefix)
