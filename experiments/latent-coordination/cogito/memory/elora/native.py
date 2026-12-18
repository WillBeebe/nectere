"""Robustness control. Use the same streams at the advertised 32,768 native positions."""
import contextlib
from pathlib import Path
import sys
import time

from run import (GRAPH, MAX, SEEDS, check_letters, WEIGHTS, INTRO, Process, digest, gpu,
                 raw, render, save, suffix, us, world)


def run(prefix):
    size,cap = 14,32768
    name=f"{prefix}_14_native.json"
    if Path(name).exists():
        raise FileExistsError(name)
    start=time.perf_counter_ns()
    filename="Qwen3-14B-Q8_0.gguf"
    out=dict(size=size,cap=cap,mode="native",seeds=SEEDS,panels=[],gpu_before=gpu(),
             sources={f:digest(f) for f in ("run.py","native.py","world.py","readout.cpp",GRAPH,"readout")},
             sha256=WEIGHTS[size],file_bytes=Path(filename).stat().st_size)
    t=time.perf_counter_ns()
    with contextlib.closing(Process("./readout",filename,str(cap))) as model:
        info=model.receive()
        out.update(info=info,load_us=us(t),gpu_loaded=gpu())
        assert info["limit"]==MAX and info["positions"]==cap
        out["copy"]=check_letters(model)
        width=out["width"]=info["row"]
        model(prompt=INTRO,suffix=suffix(world(12,width)["qs"][0]))
        for seed in SEEDS:
            w=world(seed,width)
            s=dict(seed=seed,records=len(w["first"]),growth_records=len(w["more"]))
            s["stream_tokens"]=model(count=render(w["first"]))["n"]
            assert s["stream_tokens"]==s["records"]*width
            s["full"]=raw(model,w,cap,width)
            s["gpu"]=gpu()
            out["panels"].append(s)
            save(name+".progress",out)
            print("native",seed,"completed",round(us(start)/1e6,1),flush=True)
    out["elapsed_s"]=us(start)/1e6
    save(name,out)
    print("saved",name,digest(name),flush=True)


if __name__=="__main__":
    run(sys.argv[1])
