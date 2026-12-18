"""Offline routing, outcome diagnostics and comparisons at matched action counts."""
import importlib.util
from gate import predict, scores, choose
from horizon_data import ROOT, read, save, digest, cases, metrics, validate, PREMIUM, MODES
from paired_metrics import cluster_ci, diagnostic
from curves import families


def equal_counts(pairs,nlocal,npeer):
    path=ROOT.parent/"paired.py"
    spec=importlib.util.spec_from_file_location("assignment",path)
    mod=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.matched(pairs,nlocal,npeer)


def load_model():
    w=read("weights.json")
    for path,expected in w["files"].items():
        assert digest(path)==expected,path
    return w["models"]


def prepare(rows,models):
    for r in rows:
        r["forecasts"]={k:predict(r["obs"],m) for k,m in models.items()}
        r["actions"]={k:choose(r["forecasts"][k],m) for k,m in models.items()}
        r["actions"]["finish"]=0
        r["actions"]["let_8b_finish"]=1 if r["obs"]["active"] else 0
        r["actions"]["ask_all"]=2
    # Retrospective exact-count comparison within each generation mode.
    for mode in MODES:
        block=[r for r in rows if r["mode"]==mode]
        chosen=[r["actions"]["history"] for r in block]
        nlocal,npeer=chosen.count(1),chosen.count(2)
        adjusted=[scores(r["forecasts"]["snapshot"],*models["snapshot"]["prices"]) for r in block]
        match=equal_counts(adjusted,nlocal,npeer)
        for r,a in zip(block,match):
            assert a!=1 or r["obs"]["active"]
            r["actions"]["matched_snapshot"]=a
        # Rank the least confident examples for referral, the next active ones for continuation.
        indices=sorted(range(len(block)),key=lambda i:max(block[i]["obs"]["p"][-1]))
        conf=[0]*len(block)
        for i in indices:
            if npeer and (not block[i]["obs"]["active"] or
                         sum(b["obs"]["active"] and not conf[j] for j,b in enumerate(block))>nlocal):
                conf[i]=2
                npeer-=1
        for i in indices:
            if nlocal and not conf[i] and block[i]["obs"]["active"]:
                conf[i]=1
                nlocal-=1
        assert npeer==nlocal==0
        for r,a in zip(block,conf):r["actions"]["matched_low_confidence"]=a


def delta(rows,alternative):
    return cluster_ci([(r["stem"],r["hits"][r["actions"]["history"]]-r["hits"][r["actions"][alternative]])
                       for r in rows])


def report(rows,inference):
    grades={k:metrics(rows,[r["actions"][k] for r in rows]) for k in rows[0]["actions"]}
    # A direct 14B call does not pay for the 8B prefix.
    peer=grades.pop("ask_all")
    grades["direct14"]=dict(n=len(rows),correct=peer["correct"],tokens14=peer["tokens14"],
                            weighted_tokens=peer["tokens14"]*PREMIUM)
    details={}
    active=[r for r in rows if r["obs"]["active"]]
    for name,group in [("all",rows),("active",active)]:
        details[name]=dict(n=len(group))
        for k in ("history","snapshot"):
            details[name][k]=diagnostic([(r["truth"],r["forecasts"][k]["classes"]) for r in group])
    result=dict(policies=grades,diagnostic=details,oracle=sum(any(r["hits"]) for r in rows),
                history_paths={})
    for a,k in enumerate(("finish","continue","ask")):
        subset=[r for r in rows if r["actions"]["history"]==a]
        result["history_paths"][k]=dict(n=len(subset),possible_correct=[
            sum(r["hits"][j] for r in subset) for j in range(3)])
    if inference:
        result["history_minus"]={k:delta(rows,k) for k in ("snapshot","matched_snapshot","let_8b_finish","ask_all")}
    return result


def run():
    models=load_model()
    for key in ("b8","b14"):validate(key)
    rows=cases("b")
    prepare(rows,models)
    out={}
    for name,group in families(rows).items():
        if name in ("arithmetic","reorder","matched80"):continue
        out[name]=report(group,name in ("all","ordinary","challenge"))
        print(name,{k:(v["correct"],v.get("counts"),v["weighted_tokens"])
                    for k,v in out[name]["policies"].items()})
    save("routing.json",out)
    return out


if __name__=="__main__":
    run()
