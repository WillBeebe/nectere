"""Fresh conditional run. Only numeric sample IDs are exchanged after the prefix."""
import json,sys,time,hashlib
from pathlib import Path
from tasks import build, jobs, harder


def fresh():
    exclude={q.splitlines()[0] for k in "ab" for _,items in jobs(k) for q,y,t in items}
    exclude.update(q.splitlines()[0] for items in build().values() for q,y,t in items)
    regular=[item for item in build(775623)["train"] if item[0].splitlines()[0] not in exclude][:48]
    data=regular+harder(915636)[:16]
    assert len({q.splitlines()[0] for q,y,k in data}-exclude)==64
    return data


def work(size):
    import torch
    from runner import Reader, CAPS, write, repeat, digest
    torch.set_num_threads(3)
    items=fresh()
    small=size=="8B"
    ids=list(range(len(items)))
    work=[[] for _ in items]
    def command():
        start=time.monotonic()
        path=Path("dispatch"+size+".json")
        while not path.exists() and time.monotonic()-start<900:time.sleep(1)
        selected=json.loads(path.read_text())
        assert isinstance(selected,list) and sorted(set(selected))==selected
        assert all(type(j) is int and j in ids for j in selected)
        return selected

    if not small:
        ids=command()
    with torch.inference_mode():
        reader=Reader(size) if ids else None
        prompts={i:reader.encode(items[i][0],False) for i in ids}
        steps=CAPS
        def advance(indices,previous,end):
            active=[i for i in indices if len(work[i])==previous]
            if not active:return
            inputs=[prompts[i]+work[i] for i in active]
            for j,g in zip(active,reader.extend(inputs,end-previous),strict=True):
                work[j]+=g
        def readout(indices,cap):
            width=max(1,23000//(cap+400))
            out={}
            for j in range(0,len(indices),width):
                group=indices[j:j+width]
                preds=reader.predict([prompts[i] for i in group],[work[i] for i in group],False)
                out.update(zip(group,preds,strict=True))
            return out
        start=0
        if small:
            rows=[dict(p=[],rep=[],open=[],n=0) for _ in ids]
            for end in CAPS[:3]:
                active=[j for j in ids if len(work[j])==start]
                advance(ids,start,end)
                for j,p in readout(active,end).items():
                    rows[j]["p"].append(p)
                    rows[j]["rep"].append(repeat(work[j]))
                    rows[j]["open"].append(0)
                    rows[j]["n"]=len(work[j])
                start=end
            write("prefix.json",dict(rows=rows,script=digest("walk.py")))
            print("prefix ready",flush=True)
            ids=command()
            assert all(len(work[j])==256 for j in ids)
            steps=CAPS[3:]
        print("scheduled",size,len(ids),flush=True)
        for end in steps:
            advance(ids,start,end)
            start=end
        votes=readout(ids,CAPS[-1])
        write("chosen"+size+".json",dict(script=digest("walk.py"),command=digest("dispatch"+size+".json"),
            rows=[dict(i=j,n=len(work[j]),a=votes[j].index(max(votes[j]))) for j in ids]))
        print("finished",flush=True)


if __name__=="__main__":work(sys.argv[1])
