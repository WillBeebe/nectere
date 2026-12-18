"""Compute paired mode changes and check consistency with the saved scores."""
from collections import Counter
from curves import families, curves
from evaluate import load_model, prepare
from horizon_data import LIMITS, TYPES, answer, at, cases, metrics, read, save, validate
from paired_metrics import cluster_ci


def mode_pairs(groups,model):
    out=[]
    for t in LIMITS:
        a=groups["matched80"]
        b=groups["paired"]
        changes=[]
        lengths=[]
        for x,y in zip(a,b,strict=True):
            assert x["q"]==y["q"] and x["target"]==y["target"]
            first=int(answer(at(x[model],t))==x["target"])
            second=int(answer(at(y[model],t))==y["target"])
            changes.append((y["stem"],second-first))
            lengths.append(min(y[model]["n"],t)-min(x[model]["n"],t))
        out.append(dict(cap=t,extra_tokens=sum(lengths),fixed=sum(v>0 for _,v in changes),
                        spoiled=sum(v<0 for _,v in changes),**cluster_ci(changes)))
    return out


def confusion(rows):
    return {label:dict(Counter(r["actions"]["history"] for r in rows if r["truth"]==label))
            for label in TYPES}


def main():
    for key in ("a8","a14","b8","b14"):validate(key)
    models=load_model()
    rows=cases("b")
    prepare(rows,models)
    groups=families(rows)
    assert read("curves.json")==curves(rows)
    results=read("routing.json")
    for group,d in results.items():
        data=groups[group]
        for key,totals in d["policies"].items():
            if key=="direct14":continue
            assert totals==metrics(data,[r["actions"][key] for r in data])
        for key in ("matched_snapshot","matched_low_confidence"):
            if group in ("ordinary","paired","challenge","all"):
                assert d["policies"][key]["counts"]==d["policies"]["history"]["counts"]
    out={"paired_mode_minus_standard":{size:mode_pairs(groups,key) for key,size in (("x","8B"),("y","14B"))}}
    out["history_choices_by_truth"]={name:confusion(rows) for name,rows in groups.items()}
    out["censored_at_4096"]={k:dict(Counter(r["truth"] for r in rows if r[k]["n"]==4096)) for k in ("x","y")}
    out["same_wrong_choice_at_512_and_1024"]={}
    for key,size in (("x","8B"),("y","14B")):
        stuck=[r for r in groups["challenge"] if answer(at(r[key],512))==
               answer(at(r[key],1024))!=r["target"]]
        out["same_wrong_choice_at_512_and_1024"][size]=dict(
            indices=[r["i"] for r in stuck],n=len(stuck),
            later_correct={cap:sum(answer(at(r[key],cap))==r["target"] for r in stuck)
                           for cap in (2048,4096)})
    out["parameters"]={k:sum(len(row) if isinstance(row,list) else 1 for net in m["nets"]
            for param in net for row in param) for k,m in models.items()}
    for label,group in groups.items():
        if label in ("ordinary","paired","challenge"):
            print(label,len(group),"realized choices by outcome",confusion(group))
    save("overview.json",out)


if __name__=="__main__":main()
