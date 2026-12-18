"""Separate exploratory task. Resolve a natural-language reference, then call FARI."""
import contextlib
import random
import re
import time
from pathlib import Path

from run import GRAPH, Process, graph_open, snapshot, digest, gpu, save, us, audit_current
from world import world, MAX, SMALL

SEEDS=[23007,46337,77621,92717]
FORMS=[
    ("Locate package {}. Please ignore package {}.", "Ignore package {}. Please locate package {}."),
    ("Track {}. The note naming {} was a typo.", "I first said {}. Correction, I want to track {}."),
    ("Where is {}? I already found {}.", "I already found {}. Where is {}?"),
    ("The missing package is {}. Its companion {} arrived.", "Package {} arrived. Its companion {} is missing. Locate the missing one.")
]
HEADER=("<|im_start|>user\nExtract the five-digit package ID the customer wants to locate. "
        "Ignore superseded, already delivered, or irrelevant IDs. Copy just the requested ID.\n")
TAIL="\n<|im_end|>\n<|im_start|>assistant\n<think>\n\n</think>\n\n"


def queries(w):
    rng=random.Random(800000+w["seed"])
    roots=[q["id"] for q in w["qs"]]
    roles=[(f,pos) for f in range(len(FORMS)) for pos in (0,1) for _ in range(5)]
    rng.shuffle(roles)
    for key,(form,pos) in zip(roots,roles,strict=True):
        other=rng.choice([x for x in roots if str(x)[0]!=str(key)[0]])
        ordered=[key,other] if pos==0 else [other,key]
        yield FORMS[form][pos].format(*ordered),key,form,pos


def select(model,text):
    # The decoder sees the question alone. Two legal five-digit IDs have
    # distinct first tokens. Once that token is chosen, the rest is forced.
    ids=[int(x) for x in re.findall(r"\b[1-8][0-9]{4}\b",text)]
    assert len(ids)==2 and ids[0]//10000!=ids[1]//10000
    result=model(prompt=HEADER,suffix=text+TAIL)
    key=max(ids,key=lambda k:result["logits"][k//10000-1])
    return key,result


def lookup(g,key):
    start=time.perf_counter_ns()
    d=g(op="get",ids=[key],depth=3)
    path=d["edges"]
    node=key
    for a,b in path:
        assert node==a
        node=b
    room=node if 91001<=node<=91007 else 0
    return dict(room=room,path=path,lookup_ns=d["ns"],wall_us=us(start))


def run():
    assert not Path("actions.json").exists()
    doc=dict(seeds=SEEDS,sources={f:digest(f) for f in
        ("actions.py","readout.cpp","run.py","world.py","digits",GRAPH)},panels=[])
    with contextlib.closing(Process("./digits","Qwen3-8B-Q8_0.gguf",str(SMALL))) as m:
        info=m.receive()
        assert info["row"]==13 and info["positions"]==SMALL
        checks=[m(prompt="<|im_start|>user\n",suffix=f"Output only the digit {i}."+TAIL)["pred"]
                for i in range(1,9)]
        assert checks==list(range(8)),checks
        doc.update(info=info,copy=checks,gpu=gpu())
        for seed in SEEDS:
            w=world(seed,info["row"])
            panel=dict(seed=seed,calls=[])
            directory=f"actions_{seed}"
            g=graph_open(directory,panel)
            try:
                assert panel["open"]["rows"]==0
                panel["initial"]=snapshot(g,"append",edges=w["first"])
                for text,_,_,_ in queries(w):
                    start=time.perf_counter_ns()
                    key,model=select(m,text)
                    choice=lookup(g,key)
                    panel["calls"].append(dict(key=key,readout=model,first=choice,total_us=us(start)))
                panel["growth"]=snapshot(g,"append",edges=w["more"])
                for row in panel["calls"]:
                    row["grown"]=lookup(g,row["key"])
                panel["edit"]=snapshot(g,"append",edges=w["updates"])
                panel["compact"]=snapshot(g,"compact")
            finally:
                g.close()
            fresh={}
            g=graph_open(directory,fresh)
            try:
                panel["restart"]=fresh["open"]
                assert panel["restart"]["head"]==panel["compact"]["head"]
                for row in panel["calls"]:
                    row["final"]=lookup(g,row["key"])
                panel["verified"]=audit_current(g,w["first"]+w["more"]+w["updates"])
            finally:
                g.close()
            doc["panels"].append(panel)
            save("actions.progress",doc)
            print("actions",seed,flush=True)
    save("actions.json",doc)
    print("actions.json",digest("actions.json"),flush=True)


if __name__=="__main__":
    run()
