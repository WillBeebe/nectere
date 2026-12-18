"""Run on the Mac. Only the selected integer indices go back to the two GPU hosts."""
import argparse
from horizon_data import ROOT, digest, read, save, observe, answer
from evaluate import load_model
from gate import predict,choose
from walk import fresh


def decisions():
    checkpoint=load_model()["history"]
    doc=read("prefix.json")
    assert doc["script"]==digest("walk.py") and len(doc["rows"])==64
    results=[]
    for r in doc["rows"]:
        assert set(r)=={"n","open","rep","p"} and r["n"]<=256
        obs=observe(r,"ordinary")
        out=predict(obs,checkpoint)
        results.append((choose(out,checkpoint),answer(obs["p"][-1])))
    return results


def schedule(rows):
    import json
    for j,size in ((1,"8B"),(2,"14B")):
        ids=[i for i,(a,_) in enumerate(rows) if a==j]
        path=ROOT/("dispatch"+size+".json")
        data=json.dumps(ids,separators=(",",":"))
        if path.exists():assert path.read_text()==data
        else:path.write_text(data)
        print(size,len(ids),digest(path.name))


def verify(rows):
    outcomes=[a for _,a in rows]
    extra=[0,0,0]
    for j,size in ((1,"8B"),(2,"14B")):
        doc=read("chosen"+size+".json")
        assert doc["script"]==digest("walk.py") and doc["command"]==digest("dispatch"+size+".json")
        assert [r['i'] for r in doc["rows"]]==[i for i,(a,_) in enumerate(rows) if a==j]
        for r in doc["rows"]:
            assert r["a"] in range(4) and (256 if j==1 else 0)<=r["n"]<=4096
            extra[j]+=r["n"]-(256 if j==1 else 0)
            outcomes[r["i"]]=r["a"]
    keys=[y for _,y,_ in fresh()]
    correct=[int(a==y) for a,y in zip(outcomes,keys,strict=True)]
    initial=[int(a==y) for (_,a),y in zip(rows,keys,strict=True)]
    result=dict(counts=[sum(m==k for m,a in rows) for k in range(3)],
        n=len(keys),initial=sum(initial),correct=sum(correct),
        fixed=sum(x>y for x,y in zip(correct,initial)),spoiled=sum(x<y for x,y in zip(correct,initial)),
        initial_tokens=sum(x["n"] for x in read("prefix.json")["rows"]),extra_tokens=extra,
        policy=digest("weights.json"))
    save("live.json",result)
    print(result)


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--score",action="store_true")
    args=p.parse_args()
    d=decisions()
    schedule(d)
    if args.score:verify(d)
