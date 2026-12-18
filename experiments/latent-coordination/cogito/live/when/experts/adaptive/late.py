"""Exploratory later decisions on recorded generations. Leave one skill out at a time."""
import json
from collections import Counter
from overview import check, read, ROOT
from policy import choose

def examples():
    weights = read("weights.json")
    out=[]
    for block in check("length.json")["blocks"]:
        base=read("fixed_"+block["name"]+".json")["rows"]
        start=block["offset"]
        for r,x,y in zip(base[start:start+160],block["8B"],block["14B"],strict=True):
            assert x["answers"][0]==r["pred"][1] and y["answers"][0]==r["pred"][2]
            obs={k:r[k] for k in ("kind","nt","p","used")}
            early=choose(obs,weights)["route"]
            # At 160, the only length information available is whether generation already ended.
            active=x["n"]>=160
            flip=x["answers"][0]!=x["answers"][1]
            answers=[x["answers"][1],x["answers"][2],y["answers"][2]]
            if not active:
                assert answers[0]==answers[1]
            out.append(dict(group=block["name"],kind=r["kind"],active=active,flip=flip,
                            correct=[int(a==r["target"]) for a in answers],
                            tokens=[min(x["n"],160),x["n"],min(x["n"],160)+y["n"]],
                            early=early,short=int(r["pred"][0]==r["target"]),peer=y["n"]))
    return out

def fit(rows):
    # Pool four cells toward the training-fold mean, with eight pseudo-examples per cell.
    delta=[[r["correct"][j]-r["correct"][0] for j in (1,2)] for r in rows]
    prior=[sum(col)/len(rows) for col in zip(*delta)]
    table={}
    for active in (False,True):
        for flip in (False,True):
            cell=[v for r,v in zip(rows,delta) if r["active"]==active and r["flip"]==flip]
            score=[(sum(t[j] for t in cell)+8*prior[j])/(len(cell)+8) for j in range(2)]
            if not active:score[0]=0.
            table[active,flip]=dict(n=len(cell),gain=score)
    return table

def key(x):
    return f"{'working' if x[0] else 'finished'}_{'changed' if x[1] else 'stable'}"

def evaluate(rows):
    prices=read("weights.json")["history"]["cost"]
    kinds=sorted({r["kind"] for r in rows})
    assert kinds==list(range(10))
    folds={k:fit([r for r in rows if r["kind"]!=k]) for k in kinds}
    for r in rows:
        cell=folds[r["kind"]][r["active"],r["flip"]]
        values=[0,cell["gain"][0]-prices[0],cell["gain"][1]-prices[1]]
        r["late"]=values.index(max(values))
    result={}
    for name in ("unseen","rewrite","both"):
        group=[r for r in rows if r["group"]==name or name=="both"]
        def grade(acts):
            return dict(correct=sum(r["correct"][a] for a,r in zip(acts,group,strict=True)),
                        counts=[acts.count(j) for j in range(3)],
                        draft_tokens=sum(r["tokens"][a] for a,r in zip(acts,group)))
        result[name]=dict(n=len(group),late=grade([r["late"] for r in group]),
            at160=grade([0]*len(group)),full8=grade([1]*len(group)),
            full14=dict(correct=sum(r["correct"][2] for r in group),draft_tokens=sum(r["peer"] for r in group)),
            original_stop_extended=sum(r["short"] if r["early"]==0 else r["correct"][r["early"]] for r in group),
            keep_all_local_work=sum(r["correct"][2 if r["early"]==2 else 1] for r in group),
            early_asks=sum(r["early"]==2 for r in group))
        result[name]["state_counts"]=dict(Counter(key((r["active"],r["flip"])) for r in group))
        result[name]["late_by_state"]={key((a,f)):[sum(r["active"]==a and r["flip"]==f and r["late"]==j
            for r in group) for j in range(3)] for a in (False,True) for f in (False,True)}
    result["tables"]={k:{key(x):v for x,v in t.items()} for k,t in folds.items()}
    return result

if __name__=="__main__":
    rows=examples()
    result=evaluate(rows)
    candidate=fit(rows)
    result["fit_all_for_future_use"]={key(x):v for x,v in candidate.items()}
    (ROOT/"late.json").write_text(json.dumps(result,indent=2)+"\n")
    for k in ("unseen","rewrite","both","fit_all_for_future_use"):print(k,result[k])
