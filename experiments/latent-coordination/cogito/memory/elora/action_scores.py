"""Audit live ID choices and score them independently against the source histories."""
import json
import re
from pathlib import Path

from actions import SEEDS, queries
from audit_world import path
from run import digest, save
from score import stat
from world import world


def run():
    d=json.loads(Path("actions.json").read_text())
    assert d["seeds"]==SEEDS and d["copy"]==list(range(8))
    for name in ("actions.py","readout.cpp","run.py","world.py"):
        assert d["sources"][name]==digest(name)
    rows=[]
    for s,p in zip(SEEDS,d["panels"],strict=True):
        assert s==p["seed"]
        w=world(s,13)
        base=dict(w["first"])
        big=dict(w["first"]+w["more"])
        final=dict(w["first"]+w["more"]+w["updates"])
        assert p["compact"]["head"]==p["restart"]["head"]
        assert p["verified"]==dict(keys=len(final),live=sum(bool(v) for v in final.values()))
        for r,(text,key,kind,pos) in zip(p["calls"],queries(w),strict=True):
            ids=list(map(int,re.findall(r"\b[1-8][0-9]{4}\b",text)))
            assert len(ids)==2 and ids[pos]==key
            output=r["readout"]
            guess=r["key"]
            assert output["cached"]==0 and output["used"]<2048
            assert guess==max(ids,key=lambda k:output["logits"][k//10000-1])
            free_digit=1+output["pred"]
            for info,source in (("first",base),("grown",big),("final",final)):
                mem=r[info]
                room,chain=path(source,guess)
                assert room==mem["room"]
                assert [a for a,b in mem["path"]]==([a for a in chain if source[a]] if info=="final" else chain)
                assert all(source[a]==b for a,b in mem["path"])
            old=path(base,key)[0]
            new=path(final,key)[0]
            assert old==path(big,key)[0]
            rows.append(dict(seed=s,form=kind,pos=pos,selected=guess==key,
                free_first_digit=free_digit==key//10000,
                original=r["first"]["room"]==old,growth=r["grown"]["room"]==old,
                final=r["final"]["room"]==new,changed=old!=new,
                stale=old!=new and r["final"]["room"]==old,ms=r["total_us"]/1000,
                used=output["used"],lookup_us=r["first"]["lookup_ns"]/1000))
    assert len(rows)==160
    def counts(xs):
        return dict(n=len(xs),**{k:sum(r[k] for r in xs) for k in
                    ("selected","free_first_digit","original","growth","final","changed","stale")})
    results=counts(rows)
    for field in ("form","pos","seed"):
        results[field]={v:counts([r for r in rows if r[field]==v]) for v in sorted({r[field] for r in rows})}
    for key in ("ms","used","lookup_us"):
        results[key]=stat([r[key] for r in rows])
    print(counts(rows))
    for k in ("ms","used","lookup_us"):
        print(k,results[k])
    print("forms",[v["selected"] for v in results["form"].values()])
    save("action_scores.json",results)


if __name__=="__main__":
    run()
