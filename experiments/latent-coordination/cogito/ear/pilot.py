"""Isolated-digit CPU pilot. Uses only temporary system-voice WAV renderings."""
import hashlib
import json
import sys
import wave
from pathlib import Path
from time import perf_counter_ns
import numpy as np
import torch
from torch import nn
from render import DIGITS, VOICES, UNKNOWN, RATES

SEED = 4139
WINDOW = np.hanning(400).astype(np.float32)
BANDS, STEPS = 20, 16
HZ = np.fft.rfftfreq(512, 1/16000)
FREQS = 700*np.expm1(np.linspace(np.log1p(80/700), np.log1p(7600/700), BANDS+2))
FL, FC, FR = FREQS[:-2], FREQS[1:-1], FREQS[2:]
FILTERS = np.maximum(0, np.minimum((HZ[:,None]-FL)/(FC-FL),(FR-HZ[:,None])/(FR-FC))).astype(np.float32)
HOMOPHONES = {"won","to","for"}


def pcm(root, item):
    with wave.open(str(root/item["file"])) as f:
        b = f.readframes(f.getnframes())
    assert hashlib.sha256(b).hexdigest()==item["sha256"]
    return np.frombuffer(b, "<i2").astype(np.float32) / 32768


def features(x):
    if len(x) < 400 or np.max(np.abs(x)) < 0.005:
        return None
    frames = np.lib.stride_tricks.sliding_window_view(x,400)[::160]
    energy = np.mean(frames**2,axis=1)
    activity = np.flatnonzero(energy > energy.max()*0.001)
    if not len(activity):
        return None
    frames = frames[max(0,activity[0]-1):activity[-1]+2]
    mel = (np.abs(np.fft.rfft(frames*WINDOW,n=512))**2) @ FILTERS
    log = np.log(np.maximum(1e-6, mel/max(float(mel.max()),1e-8)))
    positions = np.linspace(0,len(frames)-1,STEPS)
    left = positions.astype(int)
    frac = (positions-left)[:,None]
    y = (1-frac)*log[left] + frac*log[np.minimum(left+1,len(frames)-1)]
    y -= 0.35*y.mean(axis=0)
    return ((y-y.mean())/(y.std()+1e-6)).astype(np.float32)


def augment(matrix, factor):
    # Small frequency shifts on training spectrograms only.
    bins = np.clip(np.arange(BANDS)*factor,0,BANDS-1)
    left = bins.astype(int)
    return (matrix[:,left]*(1-(bins-left))+matrix[:,np.minimum(left+1,BANDS-1)]*(bins-left)).astype(np.float32)


def fit(train):
    torch.manual_seed(SEED)
    torch.set_num_threads(1)
    examples = [(augment(f,k), DIGITS.index(r["word"])) for r,_,f in train for k in (.90,.95,1.,1.05,1.10)]
    x = torch.tensor(np.stack([f.ravel() for f,_ in examples]))
    labels = torch.tensor([y for _,y in examples])
    net = nn.Sequential(nn.Linear(BANDS*STEPS,24),nn.ReLU(),nn.Dropout(0.15),nn.Linear(24,7))
    opt = torch.optim.AdamW(net.parameters(),lr=.004)
    for _ in range(180):
        opt.zero_grad()
        loss = nn.functional.cross_entropy(net(x+0.08*torch.randn_like(x)),labels)
        loss.backward()
        opt.step()
    return [p.detach().numpy().copy() for p in net.parameters()]


def classify(f, weights):
    w,b,v,c=weights
    scores = v @ np.maximum(0,w @ f.ravel()+b) + c
    exp = np.exp(scores-scores.max())
    return DIGITS[int(scores.argmax())], float(exp.max()/exp.sum())


def decide(f,weights,threshold):
    if f is None:
        return None
    label,confidence=classify(f,weights)
    return label if confidence>=threshold else None


def calibrate(rows,weights):
    examples=[(r["word"],*classify(f,weights)) for r,_,f in rows]
    positives=[r for r in examples if r[0] in DIGITS]
    unknowns=[r for r in examples if r[0] not in DIGITS]
    def score(t):
        hits=sum(w==p and v>=t for w,p,v in positives)/len(positives)
        rejects=sum(v<t for w,p,v in unknowns)/len(unknowns)
        return hits+rejects
    return max([i/1000 for i in range(1001)],key=score)


def speed(test,weights,threshold):
    cases=[(x,f) for r,x,f in test if r["word"] in DIGITS]
    math,full=[],[]
    for i in range(-100,2000):
        x,f=cases[i%len(cases)]
        t0=perf_counter_ns()
        a=decide(f,weights,threshold)
        t1=perf_counter_ns()
        b=decide(features(x),weights,threshold)
        t2=perf_counter_ns()
        assert a==b
        if i>=0:
            math.append((t1-t0)/1000)
            full.append((t2-t1)/1000)
    def percentiles(vals):
        return dict(zip(["p50","p95"],np.percentile(vals,[50,95]).round(3).tolist()))
    return dict(warmups=100,calls=2000,model_us=percentiles(math),from_pcm_us=percentiles(full),
                digit_wav_ms=percentiles([len(x)/16 for x,f in cases]))


def evaluate(root):
    rows=json.loads((root/"manifest.json").read_text())
    data={}
    for r in rows:
        x=pcm(root,r)
        f=features(x)
        assert f is not None and r["voice"] in VOICES[r["split"]]
        data.setdefault(r["split"],[]).append((r,x,f))
    weights=fit(data["fit"])
    threshold=calibrate(data["calibrate"],weights)
    out=Path(__file__).parent/"digits.npz"
    np.savez(out,w=weights[0],b=weights[1],v=weights[2],c=weights[3],threshold=threshold)
    with np.load(out) as packed:
        weights=[packed[k] for k in ("w","b","v","c")]
        threshold=float(packed["threshold"])
    test=data["test"]
    def tally(items):
        k=[r for r in items if r[0]["word"] in DIGITS]
        bad=[]
        for r,_,f in k:
            label,conf=classify(f,weights)
            if label!=r["word"] or conf<threshold:
                bad.append([r["voice"],r["speed"],r["word"],label,conf>=threshold])
        return dict(n=len(k),correct_closed=sum(classify(f,weights)[0]==r["word"] for r,_,f in k),
                    correct_gated=len(k)-len(bad),rejected=sum(not a[-1] for a in bad),
                    wrong_accepted=sum(a[-1] for a in bad))
    def negatives(words):
        return {word:[decide(f,weights,threshold) for r,_,f in test if r["word"]==word] for word in words}
    def count_rejects(items):
        return {w:out.count(None) for w,out in negatives(items).items()}
    misses=[[r["voice"],r["speed"],r["word"],classify(f,weights)[0],decide(f,weights,threshold)] for r,_,f in test
            if r["word"] in DIGITS and (classify(f,weights)[0]!=r["word"] or decide(f,weights,threshold)!=r["word"])]
    silence = [np.zeros(i,dtype=np.float32) for i in [800,4000,8000,16000]]
    return dict(seed=SEED,voices=VOICES,rates=RATES,train_wavs=len(data["fit"]),calibrate_wavs=len(data["calibrate"]),
                calibrate_negatives=UNKNOWN["calibrate"],threshold=threshold,chance_closed=1/7,
                test=tally(test),by_voice={v:tally([z for z in test if z[0]["voice"]==v]) for v in VOICES["test"]},
                failed_or_rejected=misses,negative_trials_each=len(RATES)*len(VOICES["test"]),
                rejected_unknown=count_rejects([w for w in UNKNOWN["test"] if w not in HOMOPHONES]),
                rejected_homophones=count_rejects(sorted(HOMOPHONES)),
                silence_rejected=sum(decide(features(x),weights,threshold) is None for x in silence),
                silence_count=len(silence),params=sum(x.size for x in weights),fp32_bytes=sum(x.nbytes for x in weights),
                npz_bytes=out.stat().st_size,npz_sha256=hashlib.sha256(out.read_bytes()).hexdigest(),
                timing=speed(test,weights,threshold),numpy=np.__version__,torch=torch.__version__)


if __name__=="__main__":
    print(json.dumps(evaluate(Path(sys.argv[1])),indent=2))
