"""Rebuild provisional and retained lessons from the independent game counts."""
import json
import math
from pathlib import Path

ROOT = Path("memory")


def read(name):
    return json.loads((ROOT / (name+".json")).read_bytes())


def rates(c):
    assert len(c["N"]) == len(c["Won"]) == 2
    assert all(0 <= w <= n for w,n in zip(c["Won"], c["N"], strict=True))
    return [w/n if n else 0 for w,n in zip(c["Won"],c["N"],strict=True)]


def uplift(c):
    a,b = rates(c)
    return b-a


def pooled(a,b):
    z = {k: [x+y for x,y in zip(a[k],b[k],strict=True)] for k in ("N","Won")}
    p = sum(z["Won"])/sum(z["N"])
    return uplift(z) / math.sqrt(p*(1-p)*sum(1/n for n in z["N"]))


def explain(key):
    kind,ctx=divmod(int(key),1000)
    assert kind in (1,2,3)
    vulnerability=["adds exposure","unchanged exposure","avoids exposure"][ctx//100]
    diff=["below −0.55","−0.55 to −0.12","−0.12 to −0.015","within ±0.015",
          "+0.015 to +0.12","+0.12 to +0.55","at least +0.55"][(ctx//10)%10]
    position=["gives up near-promotion","leaves home row","less advanced","similar ranks",
              "more advanced","preserves home row","moves near promotion"][ctx%10]
    return f"{vulnerability}, exchange {diff}, {position}"


def main():
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    batches=read("stats")
    assert [r["Seed"] for r in batches]==list(range(110001,110065))+list(range(120001,120033))
    assert all(r["Wins"]+r["Losses"]+r["Stops"]==1000 for r in batches)
    train,prune=read("train"),read("prune")
    out={}
    draft,retained={},{}
    for i,name in enumerate(("trust","solo","blind"),1):
        contexts=[k for k in train if int(k)//1000==i]
        lessons=[]
        for k in contexts:
            c=train[k]
            if min(c["N"])<120 or uplift(c)<=0:
                continue
            draft[k]=max(1,int(uplift(c)*1e6+0.5))
            d=prune.get(k,dict(N=[0,0],Won=[0,0]))
            support=min(d["N"])>=60
            z=pooled(c,d) if support else None
            keep=support and uplift(d)>0 and z>1.5
            if keep:
                retained[k]=draft[k]
            lessons.append(dict(key=k,meaning=explain(k),train=c,prune=d,
                                train_delta_pp=round(uplift(c)*100,3),
                                prune_delta_pp=round(uplift(d)*100,3) if support else None,
                                z=round(z,4) if support else None,kept=keep))
        n=sum(x["kept"] for x in lessons)
        out[name]=dict(contexts=len(contexts),provisional=len(lessons),kept=n,
                       pruned=len(lessons)-n,lessons=sorted(lessons,key=lambda x:x["key"]))
        print(name,len(contexts),"contexts",len(lessons),"provisional",n,"active")
    assert draft==read("draft") and retained==read("active")
    (ROOT/"lessons.json").write_text(json.dumps(out,indent=2,sort_keys=True)+"\n")


if __name__=="__main__":
    main()
