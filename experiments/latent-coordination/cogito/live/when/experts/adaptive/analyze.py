"""Recreate decisions from checkpoints and compare routes on disjoint public questions."""
import argparse
import hashlib
import json
from pathlib import Path
from paired import compare, matched
from policy import choose
from tasks import build, SKILLS

ROOT = Path(__file__).resolve().parent
NAMES = SKILLS + ["swaps","tiles","travel","calendar","balance"]
ACTIONS = ("stop","continue","ask")


def read(name):
    return json.loads((ROOT/name).read_text())


def check(name):
    doc = read(name)
    for path, expected in doc["files"].items():
        assert hashlib.sha256((ROOT/path).read_bytes()).hexdigest() == expected, path
    return doc


def top(p):
    return p.index(max(p))


def unpack(name, weights, items, real):
    data = read(name+".json")
    batch = data["batches"]
    rows = data["rows"]
    assert len(rows)==len(items)==800
    assert [b["offset"] for b in batch] == list(range(0,len(rows),160))
    for i,(r,(_,target,k)) in enumerate(zip(rows,items,strict=True)):
        assert (r["i"],r["target"],r["kind"])==(i,target,k)
        assert 0 <= r["used"] <= 24 and r["tokens"][0]==0
        assert 0 <= r["tokens"][1] <= 64 and 0 <= r["tokens"][2] <= 88
        assert all(0<=a<4 for a in r["pred"]+[r["base14"]])
        assert all(abs(sum(p)-1)<1e-5 and min(p)>=0 for p in r["p"])
        assert top(r["p"][2])==r["pred"][0]
        obs = {key:r[key] for key in ("kind","nt","used","p")}
        decision = choose(obs,weights)
        if real:
            assert all(r[k]==v for k,v in decision.items()), (name,i,decision)
            assert r["answer"] == r["pred"][r["route"]]
        else:
            r.update(decision)
        r["conf"]=max(r["p"][2])
        r["hits"]=[int(a==target) for a in r["pred"]]
    for b in batch:
        block = rows[b["offset"]:b["offset"]+b["n"]]
        assert len(block)==b["n"]==160
        for j,key in enumerate(("continue_n","ask_n"),1):
            assert b[key]==(sum(r["route"]==j for r in block) if real else len(block))
    times = {key:round(sum(b[key] for b in batch),2)
             for key in ("prefix_ms","gate_ms","continue_ms","ask_ms","direct14_ms")}
    times["total_excluding_direct14_ms"]=round(sum(v for k,v in times.items() if k!="direct14_ms"),2)
    return rows,times


def grade(rows, actions):
    assert len(rows)==len(actions)
    right = fixed = lost = already = same_error = extra = peer = 0
    for r,a in zip(rows,actions):
        base,answer = r["hits"][0],r["hits"][a]
        right += answer
        fixed += answer>base
        lost += answer<base
        already += a!=0 and base==answer==1
        same_error += a!=0 and base==answer==0
        extra += r["tokens"][a] if a==1 else 0
        peer += r["tokens"][a] if a==2 else 0
    assert right==sum(r["hits"][0] for r in rows)+fixed-lost
    assert fixed+lost+already+same_error == sum(a!=0 for a in actions)
    return dict(n=len(rows),correct=right,repaired=fixed,spoiled=lost,kept_correct=already,
                still_wrong=same_error,counts=[actions.count(j) for j in range(3)],
                generated_8b=sum(r["used"] for r in rows)+extra,generated_14b=peer)


def summary(rows,cost):
    n=len(rows)
    route=[r["route"] for r in rows]
    now=[r["now"] for r in rows]
    cont,asks=route.count(1),route.count(2)
    conf=[0]*n
    for rank,i in enumerate(sorted(range(n),key=lambda i:rows[i]["conf"])[:asks+cont]):
        conf[i]=2 if rank<asks else 1
    # Pre-test rule from the training split. Escalate one level for each change of answer.
    flips=[sum(top(x)!=top(y) for x,y in zip(r["p"],r["p"][1:])) for r in rows]
    snapshot=matched([r["static"] for r in rows],cont,asks)
    methods={"short":[0]*n,"long":[1]*n,"large":[2]*n,"history":route,"current":now,
             "matched_current":snapshot,"matched_confidence":conf,"flip_rule":flips,
             "selective_8b":[int(r["score"][0]>cost[0] and r["used"]==24) for r in rows],
             "selective_help":[2*int(r["score"][1]>cost[1]) for r in rows],
             "continue_instead_of_call":[int(a!=0) for a in route],
             "call_instead_of_continue":[2*int(a!=0) for a in route]}
    result={name:grade(rows,a) for name,a in methods.items()}
    result["direct"]={"8b":sum(top(r["p"][0])==r["target"] for r in rows),
                      "14b":sum(r["base14"]==r["target"] for r in rows)}
    result["possible"]=sum(any(r["hits"]) for r in rows)
    result["tests"]=compare(rows)
    group={}
    for j,label in enumerate(ACTIONS):
        subset=[r for r in rows if r["route"]==j]
        group[label]=dict(grade(subset,[j]*len(subset)),alternative_correct=[sum(r['hits'][a] for r in subset) for a in range(3)])
    result["by_decision"]=group
    result["by_family"]={}
    for kind in sorted(set(r["kind"] for r in rows)):
        idx=[i for i,r in enumerate(rows) if r["kind"]==kind]
        subset=[rows[i] for i in idx]
        result["by_family"][NAMES[kind]]={key:grade(subset,[acts[i] for i in idx])["correct"] for key,acts in methods.items()}
    result["by_stability"]={}
    for count in range(3):
        subset=[r for r,k in zip(rows,flips) if k==count]
        result["by_stability"][str(count)]=dict(grade(subset,[r["route"] for r in subset]),
            alternative_correct=[sum(r['hits'][a] for r in subset) for a in range(3)])
    return result

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--partial",action="store_true",help="Check training data and any completed evaluation splits.")
    args=parser.parse_args()
    check("frozen.json")
    weights=read("weights.json")
    data=build()
    from audit_questions import unseen_rows
    data["unseen"]=unseen_rows()
    result={}
    for name in ("train","cal"):
        rows=read(name+".json")["rows"]
        assert len(rows)==len(data[name])
        for i,(r,(_,target,kind)) in enumerate(zip(rows,data[name],strict=True)):
            assert (r['i'],r['kind'],r['target'])==(i,kind,target)
        print(name,len(rows),"outcomes verified")
    for file in ("finished.json","replication.json"):
        if not args.partial or (ROOT/file).exists():
            check(file)
    first={}
    for label in ("test","rewrite","fixed_unseen","fixed_test","fixed_rewrite"):
        if args.partial and not (ROOT/(label+".json")).exists():
            continue
        key=label.removeprefix("fixed_")
        live=key==label
        rows,times=unpack(label,weights,data[key],live)
        s=summary(rows,weights["history"]["cost"])
        s["batch_totals_ms"]=times
        if live:
            first[key]=rows
        elif key in first:
            a=first[key]
            s["compared_to_routed_run"]={
                "history_input_changed":sum(x["p"]!=y["p"] for x,y in zip(rows,a)),
                "route_changed":sum(x["route"]!=y["route"] for x,y in zip(rows,a)),
                "answers_changed":[sum(x["pred"][j]!=y["pred"][j] for x,y in zip(rows,a)) for j in range(3)]}
        result[label]=s
        print(label,s["tests"])
        print({k:v["correct"] for k,v in s.items() if isinstance(v,dict) and "correct" in v})
        print("by path",s["by_decision"])
    if not args.partial:
        (ROOT/"summary.json").write_text(json.dumps(result,indent=2)+"\n")


if __name__=="__main__":
    main()
