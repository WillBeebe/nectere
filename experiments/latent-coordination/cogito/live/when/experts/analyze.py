"""Verify the returned artifacts and compute paired reference policies."""
import hashlib
import json
import statistics
from collections import defaultdict
from math import comb
from pathlib import Path

TASKS = ["products", "links", "alphabet", "clock", "arrival"]
ROOT = Path(__file__).resolve().parent


def policy(rows, route):
    fixes = losses = right = 0
    for r in rows:
        a = r["small"] == r["target"]
        b = r["big"] == r["target"]
        swap = r["i"] in route
        fixes += swap and b and not a
        losses += swap and a and not b
        right += b if swap else a
    return dict(correct=right, calls=len(route), rescued=fixes, damaged=losses)


def times(rows, key):
    x = sorted(r[key] for r in rows)
    if not x:
        return None
    return dict(n=len(x), mean=round(statistics.mean(x),3), median=round(statistics.median(x),3),
                p95=x[(95*len(x)+99)//100-1], total=round(sum(x),3))


def stratified_random(rows,route):
    """Exact distribution of net gains for random referrals matching each family's call count."""
    mass={0:1.0}
    for kind in range(len(TASKS)):
        rr=[v for v in rows if v["kind"]==kind]
        size=len(rr)
        calls=sum(v["i"] in route for v in rr)
        counts=policy(rr, {v["i"] for v in rr})
        up,down=counts["rescued"],counts["damaged"]
        stay=size-up-down
        changes=defaultdict(float)
        for a in range(min(up,calls)+1):
            for b in range(min(down,calls-a)+1):
                c=calls-a-b
                if 0<=c<=stay:
                    changes[a-b]+=comb(up,a)*comb(down,b)*comb(stay,c)/comb(size,calls)
        updated=defaultdict(float)
        for x,px in mass.items():
            for y,py in changes.items():
                updated[x+y]+=px*py
        mass=updated
    assert abs(sum(mass.values())-1)<1e-7
    baseline=policy(rows,set())["correct"]
    observed=policy(rows,route)["correct"]-baseline
    return dict(expected_correct=baseline+sum(k*p for k,p in mass.items()),
                chance_at_least_observed=sum(p for k,p in mass.items() if k>=observed))


def analyze(doc):
    rows = doc["rows"]
    assert doc["n_test"] == len(rows) and len(rows) in (200,500)
    assert len(set(r["i"] for r in rows)) == len(rows)
    n = set(range(len(rows)))
    route = set()
    for i,r in enumerate(rows):
        assert r["i"]==i and r["stage"] in (0,12,28)
        assert r["action"] == r["big" if r["stage"] else "small"]
        assert all(0 <= r[k] < 4 for k in ["action","big","small","target"])
        if r["stage"]:
            route.add(i)
    assert doc["graph_calls"]==[len(rows), len(route)]
    confidence=sorted(rows,key=lambda r:(r["confidence"],r["i"]))
    match={r["i"] for r in confidence[:len(route)]}
    oracle={r["i"] for r in rows if r["small"]!=r["target"]==r["big"]}
    choices={"small": set(),"big":n,"graph":route,"lowest_confidence":match,"oracle":oracle}
    p={k:policy(rows,v) for k,v in choices.items()}
    p["random_expected_correct"]=p["small"]["correct"]+len(route)/len(rows)*(p["big"]["correct"]-p["small"]["correct"])
    p["same_family_random"]=stratified_random(rows,route)
    p["early_only"]=policy(rows,{r["i"] for r in rows if r["stage"]==12})
    # A fair comparison at the second gate must condition on reaching that gate.
    # Preserve all early decisions and randomize only among the remaining cases.
    survivors=[r for r in rows if r["stage"]!=12]
    late={r["i"] for r in survivors if r["stage"]==28}
    p["after_early_gate"]={
        "eligible":len(survivors),
        "finish_small":policy(survivors,set()),
        "late_gate":policy(survivors,late),
        "same_family_random":stratified_random(survivors,late),
    }
    p["time_ms"]={k:times(rows,k+"_ms") for k in ["small","big","graph"]}
    p["per_stage"]={}
    for stage in (0,12,28):
        block=[r for r in rows if r["stage"]==stage]
        subset={r["i"] for r in block} & route
        p["per_stage"][stage]=dict(time_ms=times(block,"graph_ms"),**policy(block,subset))
    p["groups"]={}
    for i,task in enumerate(TASKS):
        block=[r for r in rows if r["kind"]==i]
        assert len(block)==len(rows)//5
        ids={r["i"] for r in block}
        p["groups"][task]={k:policy(block,v & ids) for k,v in choices.items()}
    return p


if __name__=="__main__":
    for src,script,out in [("study.json","public_benchmark.py","summary.json"),
                           ("shift.json","transfer_test.py","transfer-summary.json")]:
        if src=="shift.json" and not (ROOT/src).is_file(): continue
        raw=json.loads((ROOT/src).read_bytes())
        for key,file in [("source",script),("sha256","gates.safetensors")]:
            assert hashlib.sha256((ROOT/file).read_bytes()).hexdigest()==raw[key],file
        summary=analyze(raw)
        (ROOT/out).write_text(json.dumps(summary,indent=2)+"\n")
        print(src)
        print({k:v for k,v in summary.items() if k not in ("groups","time_ms","per_stage")})
        print(summary["time_ms"])
        for name,p in summary["groups"].items():
            print(name, {k:v["correct"] for k,v in p.items()},p["graph"])
