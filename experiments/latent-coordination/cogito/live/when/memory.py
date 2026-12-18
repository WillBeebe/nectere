"""Exact event generator shared by local signed peer and GPU text readout."""
import argparse
import json
import os
from pathlib import Path
import random
import statistics
import subprocess
import time

GAPS = [0,32,128,512]
TRIALS = 12


def world(seed,gap):
    r = random.Random(9283+seed)
    item = r.randrange(100,120)
    bag = r.randrange(200,220)
    room = 300 + seed%4
    old = 300 + (seed+r.randint(1,3))%4
    actions = [[1,item,bag], [1,bag,old]]
    others = sorted(set(range(100,120))-{item})
    bags = sorted(set(range(200,220))-{bag})
    for _ in range(8):
        actions.append([1,r.choice(others),r.choice(bags)])
    actions.append([1,bag,room])
    for _ in range(gap):
        if r.random()<.6:
            actions.append([1,r.choice(bags),r.randrange(300,304)])
        else:
            actions.append([1,r.choice(others),r.choice(bags)])
    return actions, [2,item], [102,item,bag,room]


class Peer:
    def __init__(self):
        self.p = subprocess.Popen([os.getenv("TALK_MIND",str(Path.home()/
                "Library/Caches/cogito-live/distance-peer"))],text=True,
                stdin=subprocess.PIPE,stdout=subprocess.PIPE)
        self.turn = 0

    def ask(self,tokens):
        self.p.stdin.write(json.dumps({"tokens":tokens})+"\n")
        self.p.stdin.flush()
        response=json.loads(self.p.stdout.readline())
        self.turn+=1
        assert response["heard"]==tokens and response["turn"]==self.turn
        assert response["verified"] and response["root"]
        return response["tokens"]

    def close(self):
        self.p.stdin.close()
        assert self.p.wait(timeout=15)==0
        self.p.stdout.close()


def peer_run():
    results=[]
    for gap in GAPS+[2048]:
        hits, latency=0,[]
        for seed in range(TRIALS):
            writes,query,target=world(seed,gap)
            peer=Peer()
            try:
                for tokens in writes:
                    assert peer.ask(tokens)[0]==101
                start=time.monotonic_ns()
                answer=peer.ask(query)
                latency.append(round((time.monotonic_ns()-start)/1000,1))
                hits+=answer==target
            finally:peer.close()
        results.append(dict(gap=gap,correct=hits,n=TRIALS,exchange_us=latency,
                            median_us=statistics.median(latency)))
        print(gap,hits,statistics.median(latency),flush=True)
    peer=Peer()
    try:
        for i in range(64):
            assert peer.ask([1,100+i,300])[:3]==[101,100+i,300]
        overflow=peer.ask([1,164,301])
        correction=peer.ask([1,100,303])
        existing=peer.ask([2,100])
        assert overflow==[117] and correction[0]==101 and existing==[102,100,303]
        assert peer.ask([4,100])[0]==105
        forgotten=peer.ask([2,100])
        assert forgotten[0]==104
        assert peer.ask([1,164,301])[0]==101
    finally:peer.close()
    Path("results/peer.json").write_text(json.dumps(dict(gaps=results,overflow=overflow,
        corrected=existing,forgotten=forgotten,slot_reused=True),indent=2)+"\n")


def prompt(seed,gap,mode):
    writes,query,target=world(seed,gap)
    if mode=="english":
        history="".join(f"Object {a} is now in {b}.\n" for _,a,b in writes)
        desc="Each sentence replaces that object's previous location."
    elif mode=="triples":
        history="".join(f"1 {a} {b}\n" for _,a,b in writes)
        desc="A row '1 X Y' means object X is now in Y and replaces X's old location."
    else:
        raise ValueError(mode)
    text=f"""{desc}
Objects can be inside other objects. Follow the latest links to a final room.
{history}
Which room contains object {query[1]} now? A=300 B=301 C=302 D=303.
Answer with just the single letter."""
    return [{"role":"user","content":text}],target[-1]-300


def readout(size):
    import torch
    from transformers import AutoModelForCausalLM,AutoTokenizer
    from policy import REVS
    model_id="Qwen/Qwen3-"+size
    tokenizer=AutoTokenizer.from_pretrained(model_id,revision=REVS[size])
    model=AutoModelForCausalLM.from_pretrained(model_id,revision=REVS[size],dtype=torch.bfloat16,
            device_map={"":0},use_safetensors=True,attn_implementation="sdpa").eval()
    ix=torch.tensor([tokenizer.encode(c,add_special_tokens=False)[0] for c in "ABCD"],device="cuda")
    report=dict(model=model_id,configured_max=model.config.max_position_embeddings,rows=[])
    with torch.inference_mode():
        for gap in GAPS:
            for mode in ("english","triples"):
                answers=[]
                for seed in range(TRIALS):
                    msg,y=prompt(seed,gap,mode)
                    ids=tokenizer.apply_chat_template(msg,add_generation_prompt=True,enable_thinking=False)
                    x=torch.tensor([ids],device="cuda")
                    logits=model(x,logits_to_keep=1,use_cache=False).logits[0,-1]
                    choice=int(logits.index_select(0,ix).argmax())
                    answers.append(dict(seed=seed,tokens=len(ids),predicted=choice,expected=y))
                hits=sum(r["predicted"]==r["expected"] for r in answers)
                print(gap,mode,hits,answers[0]["tokens"],flush=True)
                report["rows"].append(dict(gap=gap,mode=mode,correct=hits,trials=answers))
                Path("recall.json").write_text(json.dumps(report,indent=2)+"\n")


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("target",choices=["peer","8B","14B"])
    arg=p.parse_args().target
    if arg=="peer":peer_run()
    else:readout(arg)
