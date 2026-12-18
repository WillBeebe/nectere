"""Combine the two routed panels once. Keep the replication and length checks separate."""
from statistics import median
import hashlib
import json

from analyze import ROOT, check, read, unpack, grade, matched
from tasks import build
from paired import _bootstrap
from audit_questions import unseen_rows


def combine():
    data=build()
    w=read("weights.json")
    pooled=[]
    actions=[]
    duration=direct=0
    for label in ("test","rewrite"):
        rows,ms=unpack(label,w,data[label],True)
        full=[x["route"] for x in rows]
        actions+=matched([x["static"] for x in rows],full.count(1),full.count(2))
        pooled+=rows
        duration+=ms["total_excluding_direct14_ms"]
        direct+=ms["direct14_ms"]
    full=[x["route"] for x in pooled]
    n=len(pooled)
    routes={"graph":full,"matched_snapshot":actions,"snapshot":[x["now"] for x in pooled],
            "always_short":[0]*n,"always_long":[1]*n,"always_14b":[2]*n}
    result={k:grade(pooled,v) for k,v in routes.items()}
    diffs={}
    for key,alt in routes.items():
        if key=="graph":continue
        diffs[key]=_bootstrap([r['hits'][a]-r['hits'][b] for r,a,b in zip(pooled,full,alt)])
    diffs["direct_14b"]=_bootstrap([r['hits'][a]-int(r["base14"]==r["target"]) for r,a in zip(pooled,full)])
    result["paired_correct_difference"]=diffs
    result["batch_total_ms"]={"graph":round(duration,2),"direct_14b":round(direct,2)}
    result["groups"]={}
    for j in range(3):
        subset=[r for r in pooled if r["route"]==j]
        result["groups"][j]=[sum(r["hits"][i] for r in subset) for i in range(3)]
    return result


def latency():
    d=read("latency.json")
    assert hashlib.sha256((ROOT/"latency.py").read_bytes()).hexdigest()==d["source"]
    assert d["weights"]==read("frozen.json")["files"]["weights.json"]
    rows=d["rows"]
    assert len(set(r['index'] for r in rows))==len(rows)==9
    by_path=[sorted(r['graph'] for r in rows if r['route']==j) for j in range(3)]
    return {"by_path_ms":by_path,"standalone_median_ms":{k:median(r[k] for r in rows)
                for k in ("direct8","direct14","full8","full14")}}


def length():
    blocks=check("length.json")["blocks"]
    assert [(b["name"],b["offset"]) for b in blocks]==[("unseen",0),("unseen",160),("rewrite",0)]
    out={}
    w=read("weights.json")
    for label,items in (("unseen",unseen_rows()),("rewrite",build()["rewrite"])):
        rows,_=unpack("fixed_"+label,w,items,False)
        samples=[b for b in blocks if b["name"]==label]
        pairs={s:[r for b in samples for r in b[s]] for s in ["8B","14B"]}
        n=len(samples)*160
        rows=rows[:n]
        report={"n":n,"counts":[sum(r["route"]==j for r in rows) for j in range(3)]}
        for j,(s,rec) in enumerate(pairs.items(),1):
            assert len(rec)==n
            assert all(0<=d["n"]<=256 and all(0<=a<4 for a in d["answers"]) for d in rec)
            different=sum(r["pred"][j]!=d["answers"][0] for r,d in zip(rows,rec))
            report[s]={"changed_at_88":different,
                "correct":[sum(r["target"]==d["answers"][k] for r,d in zip(rows,rec)) for k in range(3)],
                "reached":[sum(d["n"]>=t for d in rec) for t in (88,160,256)]}
        for j,s in enumerate(["8B","14B"],1):
            report["chosen_"+s]=[sum(r["target"]==d["answers"][k] for r,d in zip(rows,pairs[s])
                    if r["route"]==j) for k in range(3)]
        report["frozen_graph"]=[sum(r["hits"][0] for r in rows if not r["route"])+
                report["chosen_8B"][k]+report["chosen_14B"][k] for k in range(3)]
        out[label]=report
    return out


if __name__=="__main__":
    results={"pooled":combine(),"latency":latency(),"length":length()}
    (ROOT/"overview.json").write_text(json.dumps(results,indent=2)+"\n")
    print(json.dumps(results,indent=2))
