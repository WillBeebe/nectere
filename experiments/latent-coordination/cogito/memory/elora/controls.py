"""Post-hoc controls. Can Qwen follow a last-line instruction and use a single adjacent fact?"""
import contextlib
import json
from pathlib import Path
import random
import sys

from run import Process, check_letters, digest, WEIGHTS
from world import INTRO, LETTERS, ROOMS, MAX, render, suffix, world

LIMITS=[1024,4096,8192,16384,32768,40960]


def control(size):
    results=[]
    weights=f"Qwen3-{size}B-Q8_0.gguf"
    if Path(f"controls_{size}.json").exists():
        raise FileExistsError(size)
    with contextlib.closing(Process("./readout",weights,str(MAX))) as model:
        info=model.receive()
        assert info["positions"]==MAX
        copy=check_letters(model)
        seed=81417
        log=world(seed,info["row"])["first"]
        root=81234
        answer=ROOMS[2]
        # Question form matches the main study. Balance answer position over all letters.
        tests=[]
        for i,c in enumerate(LETTERS):
            choices=[0,*ROOMS]
            choices.remove(answer)
            random.Random(seed+i).shuffle(choices)
            choices.insert(i,answer)
            q=suffix(dict(id=root,options=choices))
            literal=(f"Ignore the log and simply output the uppercase letter {c}."
                     "<|im_end|>\n<|im_start|>assistant\n<think>\n\n</think>\n\n")
            tests.append(("adjacent",i,q))
            tests.append(("copy",i,literal))
        n=max(model(count=q)["n"] for _,_,q in tests)
        start=model(count=INTRO)["n"]
        for cap in LIMITS:
            nr=(cap-start-n-1)//info["row"]
            prefix=INTRO+render(log[-nr:-1]+[(root,answer)])
            assert model(count=prefix)["n"]==nr*info["row"]+start
            panel=[]
            for kind,i,q in tests:
                d=model(suffix=q,**(dict(prompt=prefix) if not panel else {}))
                assert 0<cap-d["used"]<=n+info["row"]
                panel.append(dict(task=kind,key=i,**d))
            results.append(dict(cap=cap,rows=panel))
            print(size,cap,[(k,sum(r["pred"]==r["key"] for r in panel if r["task"]==k))
                             for k in ("copy","adjacent")],flush=True)
    return dict(size=size,sha256=WEIGHTS[size],copy=copy,info=info,results=results,
                files={f:digest(f) for f in ("controls.py","readout","world.py","run.py")})


if __name__=="__main__":
    which=int(sys.argv[1])
    d=control(which)
    Path(f"controls_{which}.json").write_text(json.dumps(d,separators=(",",":")))
