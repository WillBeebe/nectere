"""Verify the supplementary timing comparison. Same input cases in both arms."""
import json
from pathlib import Path

from run import digest, save
from score import rows, replay, trace, verify_controls, stats
from world import choose, requests


def run():
    d=json.loads(Path("speed.json").read_text())
    assert d["source"]==digest("trial.json") and d["script"]==digest("speed.py")
    doc=json.loads(Path("trial.json").read_text())
    state,_,_=replay(doc)
    assert doc["audit"]["grown"]["head"]==d["head"]
    items=requests()
    verify_controls(d)
    out={}
    paired={}
    for mode in ("original","short"):
        bs=[r for r in d["bursts"] if r["mode"]==mode]
        assert [r["i"] for r in bs]==list(range(10))
        used=[]
        correct=[]
        room=0
        for b in bs:
            for i,r in enumerate(rows(b["inference"],100)):
                item=items[100*b["i"]+i]
                key=choose(item,r["logits"])
                assert b["ids"][i]==key and b["rooms"][i]==trace(state,key)[0]
                used.append(r["used"])
                correct.append(key==item["key"])
                room+=b["rooms"][i]==trace(state,item["key"])[0]
        paired[mode]=correct
        times=[b["wall_ns"]/1e6 for b in bs]
        gpu=[int(b[k].split(",")[1]) for b in bs for k in ("gpu_before","gpu_after")]
        out[mode]=dict(n=len(correct),correct=sum(correct),room=room,input=stats(used),
                       ms=stats(times),rps=1e6/sum(times),gpu_total_used_mib=[min(gpu),max(gpu)])
    out["lost"]=sum(a and not b for a,b in zip(*paired.values(),strict=True))
    out["gained"]=sum(b and not a for a,b in zip(*paired.values(),strict=True))
    out["source"]=digest("speed.json")
    print(out)
    save("speed_scores.json",out)


if __name__=="__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    run()
