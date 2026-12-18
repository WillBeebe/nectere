"""Small supervised turn controller using only text prefixes, role and observed silence."""
import argparse
import json
from pathlib import Path
import re
import time
import zlib

import numpy as np
from policy import training, LABELS, validate

N = 2048


def features(r):
    h = re.findall(r"[a-z0-9']+", r["heard"].lower())
    c = re.findall(r"[a-z0-9']+", r["context"].lower())
    words = ["h/"+x for x in h] + ["c/"+x for x in c]
    words.extend(x+" "+y for x,y in zip(h,h[1:]))
    if h:
        words.extend(("start/"+h[0], "last/"+h[-1]))
    x = np.zeros(N, dtype=np.float32)
    for w in words:
        x[8+zlib.crc32(w.encode())%(N-8)]=1
    x[:8] = (1,r["playing"],len(h)/10,len(c)/20,r["quiet_ms"]/1000,
             "and" in c, len(set(h)&set(c))/5, "or" in h)
    return x


def train():
    import torch
    torch.manual_seed(75)
    torch.use_deterministic_algorithms(True)
    trainset = training()
    x = torch.tensor(np.stack([features(r) for r in trainset]),device="cuda")
    y = torch.tensor([LABELS.index(r["label"]) for r in trainset],device="cuda")
    w = torch.zeros((N,5),device="cuda",requires_grad=True)
    opt = torch.optim.AdamW([w],lr=.05)
    for _ in range(120):
        opt.zero_grad(set_to_none=True)
        loss = torch.nn.functional.cross_entropy(x@w,y)
        loss.backward()
        opt.step()
    weights=w.detach().cpu().numpy()
    Path("tiny.json").write_text(json.dumps(dict(gpu=torch.cuda.get_device_name(),
        weights=weights.tolist(), steps=120, train_loss=loss.item())))
    return weights


def respond(w,r):
    logits = features(r)@w
    if r["playing"]:
        return LABELS[3+int(logits[3:].argmax())]
    return LABELS[int(logits[:3].argmax())]


def score(weights,local):
    out={}
    elapsed=[]
    for panel in sorted(Path("inbox").glob("*.json")):
        packet=json.loads(panel.read_text())
        assert packet["status"]=="accepted"
        rows=packet["rows"]
        validate(rows)
        answers = [respond(weights,r) for r in rows]
        for i in range(100):
            for r in rows:
                start=time.perf_counter_ns()
                respond(weights,r)
                elapsed.append((time.perf_counter_ns()-start)/1000)
        out[panel.stem]=dict(predicted=answers,
                correct=sum(a==r["label"] for a,r in zip(answers,rows)))
    out["microseconds"]=dict(n=len(elapsed),median=float(np.median(elapsed)),
                             p95=float(np.percentile(elapsed,95)))
    dst="results/tiny-mac.json" if local else "tiny-scores.json"
    Path(dst).write_text(json.dumps(out,indent=2)+"\n")
    print({k:v.get("correct",v) for k,v in out.items()})


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--mac",action="store_true")
    args=p.parse_args()
    if args.mac:
        w=np.array(json.loads(Path("results/tiny.json").read_text())["weights"],dtype=np.float32)
    else:
        w=train()
    score(w,args.mac)
