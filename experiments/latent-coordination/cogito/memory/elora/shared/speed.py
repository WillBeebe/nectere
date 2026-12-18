"""Matched replay at 100 concurrent sequences. No edits to the accepted graph."""
import json
import time
from pathlib import Path

from run import Pipe, digest, save, invoke, elapsed, controls, gpu
from world import contribute, order, START, TAIL, PROMPT, choose, requests, path, answer


def main():
    prev=json.loads(Path("trial.json").read_text())
    assert not Path("speed.json").exists()
    assert prev["files"]["batch"]==digest("batch")
    home=Path("timing")
    home.mkdir()
    g=Pipe("./graph",str(home))
    state={}
    for t,entry in enumerate(prev["rounds"]):
        feeds=[contribute(t,i,entry["digits"][i]) for i in order(t)]
        head=g(op="commit",bundles=feeds)["head"]
        assert head==entry["commit"]["head"]
        for b in feeds:
            state.update(b)
    d=dict(source=digest("trial.json"),script=digest("speed.py"),head=head,gpu_before=gpu(),bursts=[])
    m=Pipe("./batch","qwen.gguf")
    try:
        d["controls"]=controls(m)
        items=requests()
        for i in range(10):
            qs=items[100*i:100*i+100]
            for mode in (["original","short"] if i%2==0 else ["short","original"]):
                before=gpu()
                t=time.perf_counter_ns()
                prompts=[START+PROMPT+x["text"]+TAIL if mode=="original" else
                         START+x["text"]+TAIL+"The requested package ID is " for x in qs]
                result=invoke(m,prompts)
                keys=[choose(q,r["logits"]) for q,r in zip(qs,result["rows"],strict=True)]
                packet=g(op="fetch",ids=keys)
                rooms=[answer(p) for p in packet["paths"]]
                ns=elapsed(t)
                after=gpu()
                assert packet["paths"]==[path(state,k) for k in keys]
                d["bursts"].append(dict(i=i,mode=mode,gpu_before=before,gpu_after=after,
                    wall_ns=ns,ids=keys,rooms=rooms,inference=result))
                print(i,mode,ns//1000000,sum(k==q["key"] for k,q in zip(keys,qs)),flush=True)
        d["end_control"]=controls(m)
        save("speed.json",d)
    finally:
        g.close()
        m.close()


if __name__=="__main__":
    main()
