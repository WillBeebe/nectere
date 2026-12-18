"""Secondary comparison. Recreate a private copy of the grown FARI state."""
import json
import random
import time
from pathlib import Path
from run import Pipe, gpu, digest, controls, invoke, elapsed, save, check_state
from world import CHOICES, START, TAIL, contribute, note, order

PREFIX="The package is currently in room "


def fresh():
    rng=random.Random(132191)
    cases=[]
    for i,k in enumerate(CHOICES):
        a,b=rng.sample(range(1,8),2)
        keep=(i//10+i)%2==0
        stmt=(f"Package {k} is in room {a}. The message saying room {b} was incorrect."
              if keep else f"Package {k} left room {a}. Its new location is room {b}.")
        cases.append((START+"What is the current room number? "+stmt+TAIL+PREFIX,a if keep else b))
    return cases


def main():
    assert not Path("follow.json").exists()
    previous=json.loads(Path("trial.json").read_text())
    assert previous["files"]["graph"]==digest("graph")
    home=Path("additional")
    home.mkdir()
    graph=Pipe("./graph",str(home))
    state={}
    for t,row in enumerate(previous["rounds"]):
        bundles=[contribute(t,i,row["digits"][i]) for i in order(t)]
        head=graph(op="commit",bundles=bundles)["head"]
        assert head==row["commit"]["head"]
        for b in bundles:
            state.update(b)
    out=dict(source=digest("trial.json"),script=digest("follow.py"),batch=digest("batch"),
             home=head,gpu_before=gpu())
    model=Pipe("./batch","qwen.gguf")
    try:
        out["controls"]=controls(model)
        out["gpu_loaded"]=gpu()
        pilot=[note(t,i) for t in range(10) for i in range(10)]
        for label,texts in [("plain",[t for t,k in pilot]),("prefix",[t+PREFIX for t,k in pilot]),
                            ("fresh",[t for t,k in fresh()])]:
            result=invoke(model,texts)
            out[label]=result
            expected=[k for t,k in (fresh() if label=="fresh" else pilot)]
            print(label,sum(x["pred"]+1==k for x,k in zip(result["rows"],expected)),result["us"],flush=True)
        # The decoder may choose any valid room, independently of the answer.
        keys=[1+max(range(7),key=x["logits"].__getitem__) for x in out["fresh"]["rows"]]
        updates=[[(CHOICES[j],91000+keys[j]) for j in range(i,100,10)] for i in range(10)]
        out["commit"]=graph(op="commit",bundles=updates)
        for b in updates:
            state.update(b)
        out["audit"]=check_state(graph,state)
        ids=CHOICES.copy()
        random.Random(91644).shuffle(ids)
        start=time.perf_counter_ns()
        records=graph(op="fetch",ids=ids)["paths"]
        assert records==[[state[i],0,0] for i in ids]
        texts=[START+f"Record: Package {i} is in room {r[0]-91000}. "
               f"Which room is package {i} in? Give just the digit."+TAIL+PREFIX
               for i,r in zip(ids,records,strict=True)]
        out["relay"]=dict(ids=ids,inference=invoke(model,texts),wall_ns=elapsed(start))
        out["gpu_done"]=gpu()
        out["end_control"]=controls(model)
        save("follow.json",out)
    finally:
        model.close()
        graph.close()


if __name__=="__main__":
    main()
