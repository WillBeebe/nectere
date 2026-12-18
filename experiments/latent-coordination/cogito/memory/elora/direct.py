"""Exploratory follow-up on fresh streams. The final room is already a letter."""
import contextlib
import json
from pathlib import Path
import time

from run import Process, GRAPH, check_letters, digest, graph_open, graph_retrieve, gpu, snapshot, us, save
from world import LETTERS, ROOMS, MAX, SMALL, roots, world

SEEDS=[77563,91723]
HEADER=("<|im_start|>user\nPackages are identified by five digits. Rooms are Room A through Room G. "
        "Each line X -> Y means X is now in Y. Use the last record for each ID. "
        "Follow arrows until you reach a room. Room H means unknown. "
        "If an ID is absent, its room is unknown.\nRecords:\n")


def encode(edges):
    lines=[]
    for a,b in edges:
        label=("Room "+LETTERS[ROOMS.index(b)] if b in ROOMS else
               "Room H" if not b else str(b))
        lines.append(f"{a} -> {label}\n")
    return "".join(lines)


def question(q):
    return (f"Where is package {q['id']}? Answer only with its room letter. "
            "Use H if no room is known.<|im_end|>\n<|im_start|>assistant\n"
            "<think>\n\n</think>\n\nFinal answer:\n")


def reference_log(model,seed):
    # Terminal and nonterminal rows have different token lengths. Find the
    # first whole row crossing the required history budget, using actual IDs.
    w=world(seed,13)
    widths={b:model(count=encode([(12345,b)]))["n"] for b in (*ROOMS,0,12346)}
    # Shorter rendered records need extra filler. Interleave it, preserving
    # the normalized position of each question's evidence.
    first=w["first"]
    start=model(count=encode(first))["n"]
    n=0
    while start<2*MAX:
        start+=widths[w["more"][n][1]]
        n+=1
    assert 0<=n<=len(first)
    rows=[]
    for i,e in enumerate(first):
        rows.append(e)
        if (i+1)*n//len(first)>i*n//len(first):
            rows.append(w["more"][i])
    length=model(count=encode(rows))["n"]
    assert 2*MAX<=length<2*MAX+max(widths.values()) and start==length
    return w,rows,length


def full_prompt(model,edges,q):
    end=model(count=question(q))["n"]+1
    lo,hi=0,len(edges)
    while hi-lo>1:
        mid=(lo+hi)//2
        if model(count=HEADER+encode(edges[mid:]))["n"]+end<=MAX:
            hi=mid
        else:
            lo=mid
    return hi,HEADER+encode(edges[hi:])


def chain(src,found):
    # A separate upper bound. The graph provides the complete ordered path.
    outs=dict(found)
    out=[]
    for _ in range(3):
        if src not in outs:break
        out.append((src,outs[src]))
        src=outs[src]
    return out


def run(size):
    dense=size==14
    cap=MAX if dense else SMALL
    name=f"direct_{size}.json"
    assert not Path(name).exists()
    out=dict(size=size,panels=[],sources={f:digest(f) for f in
        ("world.py","readout","run.py","direct.py",GRAPH)})
    with contextlib.closing(Process("./readout",f"Qwen3-{size}B-Q8_0.gguf",str(cap))) as m:
        out["info"]=m.receive()
        out["copy"]=check_letters(m)
        out["gpu"]=gpu()
        for seed in SEEDS:
            w,log,length=reference_log(m,seed)
            panel=dict(seed=seed,tokens=length,records=len(log),rows=[])
            if dense:
                offset,txt=full_prompt(m,log,w["qs"][0])
                panel["offset"]=offset
                for i,q in enumerate(w["qs"]):
                    t=time.perf_counter_ns()
                    r=m(suffix=question(q),**(dict(prompt=txt,fill=True) if not i else {}))
                    assert r["used"]==MAX-1
                    panel["rows"].append(dict(i=i,wall_us=us(t),**r))
            else:
                panel["paths"]=[]
                g=graph_open(f"direct_{seed}",panel)
                try:
                    assert panel["open"]["rows"]==0
                    panel["initial"]=snapshot(g,"append",edges=log)
                    for i,q in enumerate(w["qs"]):
                        t=time.perf_counter_ns()
                        ids=roots(q,w["first"],seed)
                        facts,ns=graph_retrieve(g,ids,q,seed)
                        r=m(prompt=HEADER+encode(facts),suffix=question(q))
                        panel["rows"].append(dict(i=i,wall_us=us(t),edges=facts,lookup_ns=ns,**r))
                        t=time.perf_counter_ns()
                        ordered=chain(q["id"],g(op="get",ids=[q["id"]],depth=3)["edges"])
                        r=m(prompt=HEADER+encode(ordered),suffix=question(q))
                        panel["paths"].append(dict(i=i,wall_us=us(t),edges=ordered,**r))
                finally:
                    g.close()
            out["panels"].append(panel)
            save(name+".progress",out)
            print("direct",size,seed,length,len(log),flush=True)
    save(name,out)
    print(name,digest(name),flush=True)


if __name__=="__main__":
    import sys
    run(int(sys.argv[1]))
