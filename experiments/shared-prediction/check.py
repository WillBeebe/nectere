"""Independent checks for the recorded forecasts. Python standard library."""
import hashlib
import itertools
import json
import math
from pathlib import Path

root=Path("build")
def read(name):
    return json.loads((root / (name+".json")).read_text())

pool=read("pool")
rooms=pool["versions"]
questions=read("queries")
targets=read("answers")
rows=read("features")
summary=read("score")
assert len(rooms)==32 and len(questions)==len(targets)==len(rows)==256
assert len({q["prefix"] for q in questions})==128
assert len({(q["room"],q["prefix"]) for q in questions})==256
assert all(sum(q["room"]==name for q in questions)==8 for name in rooms)
jobs=dict(read("prompts"))
outputs={}
for line in (root/"logits.jsonl").read_text().splitlines():
    key,nt,z=json.loads(line)
    assert key not in outputs and hashlib.sha256(jobs[key].encode()).hexdigest()==key
    assert len(z)==3 and nt>0 and all(map(math.isfinite,z))
    outputs[key]=z.index(max(z))
assert outputs.keys()==jobs.keys()
for room,versions in rooms.items():
    previous=None
    prior=[0]*27
    for size,version in versions.items():
        buf=(Path(pool["root"])/room/(version+".json")).read_bytes()
        obj=json.loads(buf)
        assert hashlib.sha256(buf).hexdigest()==version and obj["previous"]==previous
        assert obj["group"]==room and obj["writers"]==int(size)
        assert sum(obj["counts"])==int(size)*12
        assert all(x>=y for x,y in zip(obj["counts"],prior))
        previous, prior=version,obj["counts"]
for i,(q,row) in enumerate(zip(questions,rows,strict=True)):
    twin=i^1
    assert q["prefix"]==questions[twin]["prefix"] and row["plain"]==rows[twin]["plain"]
    for size,version in rooms[q["room"]].items():
        mem=json.loads((Path(pool["root"])/q["room"]/(version+".json")).read_text())
        start=int(q["prefix"][-2:],3)*3
        counts=mem["counts"][start:start+3]
        assert [(n+1)/(sum(counts)+3) for n in counts]==row["history"][size]
        if size=="128":
            assert all(f"{letter}={n}" in jobs[row["informed"]] for letter,n in zip("ABC",counts))
            if "rates" in row:
                rates=[math.floor(100*c/sum(counts)+.5) for c in counts]
                assert all(f"{l} {v}%" in jobs[row["rates"]] for l,v in zip("ABC",rates))
            if "advice" in row:
                assert f"pattern is {'ABC'[counts.index(max(counts))]}." in jobs[row["advice"]]

stats={}
for method in ("informed","rates","advice"):
    if method not in rows[0]: continue
    # All prefixes from each pair of populations stay together in a sign flip.
    groups=[0]*16
    same=correct=control=0
    for i,(row,t) in enumerate(zip(rows,targets,strict=True)):
        y=t["natural"]
        guess=outputs[row[method]]
        groups[i//2%16]+=int(guess==y)-int(outputs[row["plain"]]==y)
        correct+=guess==y
        control+=outputs[rows[i^1][method]]==y
        same+=guess==row["history"]["128"].index(max(row["history"]["128"]))
    assert correct==summary["natural"]["qwenShared" if method=="informed" else method]["correct"]
    assert control==summary["natural"]["swapped" if method=="informed" else method+"Swapped"]["correct"]
    tail=sum(abs(sum(a*b for a,b in zip(groups,signs)))>=abs(sum(groups))
             for signs in itertools.product([-1,1],repeat=16))
    if method=="informed":
        assert summary["p"]==tail/65536 and groups==summary["byPair"]
    stats[method]=dict(correct=correct,swapped=control,agrees_fari=same,paired_difference=sum(groups),
                       cluster_sign_flip=tail/65536,cluster_margins=groups)
(root/"checks.json").write_text(json.dumps(stats,indent=2)+"\n")
print("Verified 160 snapshots and",len(jobs),"distinct model inputs.")
