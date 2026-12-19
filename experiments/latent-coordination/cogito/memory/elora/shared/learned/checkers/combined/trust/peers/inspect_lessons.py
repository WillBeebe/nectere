"""Reconstruct the lesson selection and express the messages as named conditions."""
import json
import hashlib
from pathlib import Path

LABELS = [
    "best projected exchange", "expected projected exchange", "immediate capture risk",
    "opponent reply count divided by eight", "expected material lost", "opponent promotion probability",
    "response capture probability", "response promotion probability", "exposed response probability",
    "response count divided by eight", "restricted response probability", "no response probability",
    "advancement divided by five", "home row departure", "one step from promotion", "edge",
    "central square", "friendly neighbors divided by two", "exposed landing piece",
    "proposer prefers alternative"
]
CUTS = [-.8,-.44,-.25,-.125,-.06,-.025,-.005,0,.005,.025,.06,.125,.25,.44,.8]


def reproduce(d):
    return json.loads(Path(d).read_bytes())


def term(v):
    i,j=divmod(abs(v)-1,len(CUTS))
    return f"{LABELS[i]} {'<=' if v>0 else '>'} {CUTS[j]:g}"


def inspect(d):
    tree=reproduce(d+"/tree.json")
    validation=reproduce(d+"/validation.json")
    stats=reproduce(d+"/stats.json")
    assert len(tree)==len(validation)<=32
    assert sum(x["Support"] for x in tree)==sum(r["Samples"] for r in stats[40:48])
    assert sum(sum(x["Count"]) for x in validation)==sum(r["Samples"] for r in stats[48:])
    net=reproduce(d+"/refine.json")
    assert len(net["In"])==len(net["Out"])==12 and len(net["Linear"])==20
    assert all(len(row)==20 for row in net["In"])
    lessons=[]
    for before,r in zip(tree,validation,strict=True):
        assert all(before[k]==r[k] for k in ["Path","Change","Support","Margin"])
        assert r["Change"]==(r["Margin"]>0)
        a,b=r["Count"]
        diff=r["Reward"][1]/b-r["Reward"][0]/a if min(a,b) else 0.
        keep=min(a,b)>=40 and (diff>0)==r["Change"] and abs(diff)>=.01
        assert r["Keep"]==keep
        if keep:
            lessons.append(dict(when=[term(k) for k in r["Path"]],
                                action="take alternative" if r["Change"] else "keep fallback",
                                validation_examples=a+b,return_difference=round(diff,5)))
    return dict(teaches="B" if d=="A" else "A",phase="15+ pieces" if d=="A" else "14 or fewer",
                parameters=272,training_examples=sum(r["Samples"] for r in stats[:40]),
                leaves=len(tree),rules=len(lessons),packet_bytes=Path(d+"/lesson.ftm").stat().st_size,
                lessons=sorted(lessons,key=lambda r:-r["validation_examples"]))


if __name__=="__main__":
    if not __debug__:
        raise RuntimeError("Assertions required")
    sealed=reproduce("results/inputs.json")
    assert len(sealed)==len(set(sealed.values()))==4
    for f,digest in sealed.items():
        assert hashlib.sha256(Path(f).read_bytes()).hexdigest()==digest
    report={p:inspect(p) for p in ("A","B")}
    for d,r in report.items():
        print(d,r["rules"],"rules",r["packet_bytes"],"bytes")
    Path("lessons.json").write_text(json.dumps(report,indent=2,ensure_ascii=False)+"\n")
