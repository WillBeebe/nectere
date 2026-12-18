"""Live test using only integer scheduling messages and the chosen branches."""
import json, re, sys, time
from puzzles import LETTERS
from pathlib import Path

from worker import CAPS, REVS, Session, digest, save
from puzzles import data


def receive(path, eligible):
    until=time.monotonic()+900
    while not Path(path).exists():
        if time.monotonic()>until:
            raise TimeoutError(path)
        time.sleep(.5)
    result=json.loads(Path(path).read_text())
    assert type(result) is list and all(type(i) is int and i in eligible for i in result)
    assert result==sorted(set(result))
    return result


def format_check(session, tokens):
    """Additional live-only check on formatting. No text retained."""
    if session.close not in tokens:
        return dict(closed=False, letter=None)
    suffix=tokens[tokens.index(session.close)+1:]
    text=session.t.decode(suffix[-256:],skip_special_tokens=True)
    found=re.findall(r'(?i)\bFINAL\s*:\s*(?:[\\*_$\x60{( ]|boxed)*([A-H])\b',text)
    hits=set(h.upper() for h in found)
    return dict(closed=True,letter=LETTERS.index(hits.pop()) if len(hits)==1 else None)


def run(size):
    start=time.perf_counter()
    questions=data("live")
    all_ids=list(range(len(questions)))
    files=["puzzles.py","worker.py","walk.py"]
    small=size=="8B"
    assert small or size=="14B"
    if not small:
        files.append("calls.json")
    ids=all_ids if small else receive("calls.json",all_ids)
    print("dispatch",size,ids,flush=True)
    assigned=ids
    session=Session(size) if ids else None
    pp=[session.encode(q) if i in ids else [] for i,(q,_,_) in enumerate(questions)]
    plans=[[] for _ in pp]
    rows=[dict(i=i,nt=len(p),n=0,ended=False,checks=[]) for i,p in enumerate(pp)]
    log=[]
    prev=0
    for cap in CAPS:
        if not ids:break
        width=max(1,session.capacity//(cap+max(map(len,pp))+16))
        t=time.perf_counter()
        for a in range(0,len(ids),width):
            session.advance(rows,pp,plans,ids[a:a+width],prev,cap)
        log.append(dict(cap=cap,ids=ids,seconds=round(time.perf_counter()-t,4)))
        active=[i for i in ids if not rows[i]["ended"]]
        print("probe",size,cap,len(ids),"active",len(active),flush=True)
        if small and 4096<=cap<CAPS[-1] and active:
            req="live_"+str(cap)+".json"
            res="wait_"+str(cap)+".json"
            save(req,dict(cap=cap,rows=[rows[i] for i in assigned]))
            files.extend([req,res])
            print("waiting",res,flush=True)
            ids=receive(res,active)
        else:
            ids=active
        prev=cap
    name="live_"+size.lower()+".json"
    formats={str(i):format_check(session,plans[i]) for i in assigned if rows[i]["ended"]}
    save(name,dict(model=size,revision=REVS[size],rows=[rows[i] for i in assigned],log=log,formats=formats,
                   elapsed=round(time.perf_counter()-start,4),files={p:digest(p) for p in files}))
    print("complete",name,digest(name),flush=True)


if __name__=="__main__":
    run(sys.argv[1])
