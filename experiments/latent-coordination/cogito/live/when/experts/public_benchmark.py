"""Standalone synthetic multiple-choice benchmark for public Qwen models. No external data."""
import json, math, statistics, random, hashlib, time
from pathlib import Path
import torch
import torch.nn.functional as F
from transformers import AutoModelForCausalLM, AutoTokenizer
from safetensors.torch import save_file

def make(seed,n):
    rng=random.Random(seed)
    letters="ABCD"
    items=[]
    for i in range(n):
        kind=i%5
        if kind==0:
            digits=rng.choice([1,2,3,4])
            a,b=rng.sample(range(1,10**digits),2)
            ans=a*b
            q=f"What is {a} times {b}?"
            alternatives=[ans+10**k*rng.choice([-1,1]) for k in range(3)]
        elif kind==1:
            length=rng.randint(1,5)
            path=rng.sample(range(10,100),length+5)
            links=list(zip(path[:length],path[1:length+1]))
            links+=list(zip(path[length+1:-1],path[length+2:]))
            rng.shuffle(links)
            q="Links: "+", ".join(f"{a} to {b}" for a,b in links)+f". Starting at {path[0]}, follow {length} links. Where do you end?"
            ans=path[length]
            alternatives=rng.sample(path[:length]+path[length+1:],3)
        elif kind==2:
            words=rng.sample("willow oak maple ash pine cedar spruce larch beech elm birch poplar".split(),rng.randint(4,9))
            rank=rng.randint(1,len(words))
            q="Sort these words alphabetically: "+", ".join(words)+f". Which word is at position {rank} (counting from 1)?"
            ans=sorted(words)[rank-1]
            alternatives=rng.sample([w for w in words if w!=ans],3)
        elif kind==3:
            start=rng.randrange(1440)
            duration=rng.randrange(5,400)
            fmt=lambda t:f"{(t//60)%24:02d}:{t%60:02d}"
            q=f"A clock shows {fmt(start)}. What time in 24-hour format is it {duration} minutes later?"
            ans=fmt(start+duration)
            alternatives=[fmt(start+duration+k) for k in (60,-10,1)]
        else:
            names=rng.sample("Ana Bao Cleo Dev Erin Finn Gail Hugo Ida Jay Kim Liv Moe Nina Oz".split(),rng.randint(4,8))
            facts=[f"{a} arrived before {b}." for a,b in zip(names,names[1:])]
            rng.shuffle(facts)
            rank=rng.randint(1,len(names))
            q=" ".join(facts)+f" Who arrived in position {rank}, counting from the earliest as 1?"
            ans=names[rank-1]
            alternatives=rng.sample([w for w in names if w!=ans],3)
        opts=alternatives+[ans]
        rng.shuffle(opts)
        assert len(set(opts))==4
        q+='\n'+' '.join(f'{c}. {a}' for c,a in zip(letters,opts))+"\nReply with the correct letter only."
        items.append((q,opts.index(ans),kind))
    rng.shuffle(items)
    return items

# Keep only public model revisions and internally generated arithmetic / ordering examples.
REVISIONS={'8B':'b968826d9c46dd6066d109eabc6255188de91218','14B':'40c069824f4251a91eefaf281ebe4c544efd3e18'}
EARLY,LATE=12,28
STAGES=(EARLY,LATE)
DEVICE="cuda"

class Consult(Exception):
    def __init__(self,stage):
        self.stage=stage

class Expert:
    def __init__(self,size):
        name="Qwen/Qwen3-"+size
        self.tok=AutoTokenizer.from_pretrained(name,revision=REVISIONS[size])
        self.tok.padding_side="left"
        self.net=AutoModelForCausalLM.from_pretrained(name,revision=REVISIONS[size],
               dtype=torch.bfloat16,use_safetensors=True,device_map={"":0},attn_implementation="sdpa").eval()
        self.index=torch.tensor([self.tok.encode(c,add_special_tokens=False)[0] for c in "ABCD"],device=DEVICE)
        self.calls=0
        self.capture=None
        self.gates=None
        self.handles=[]
        self.total_layers=len(self.net.model.layers)

    def encode(self,text):
        return self.tok.apply_chat_template([{"role":"user","content":text}],tokenize=True,
                    add_generation_prompt=True,enable_thinking=False)

    def attach(self):
        for k in STAGES:
            def read(layer,args,out,k=k):
                if self.capture is None and self.gates is None:
                    return
                x=out[0] if isinstance(out,tuple) else out
                state=F.normalize(x[:,-1,:].float(),dim=1)
                if self.capture is not None:
                    self.capture[k].append(state.cpu())
                if self.gates is not None:
                    assert len(state)==1
                    w,b,t=self.gates[k]
                    if (state@w+b>t).item():
                        raise Consult(k)
            self.handles.append(self.net.model.layers[k-1].register_forward_hook(read))

    def forward(self,ids):
        self.calls+=len(ids)
        if len(ids)==1:
            xs={"input_ids":torch.tensor(ids,device=DEVICE)}
        else:
            xs=self.tok.pad({"input_ids":ids},padding=True,return_tensors="pt").to(DEVICE)
            xs["position_ids"]=(xs.attention_mask.cumsum(1)-1).clamp(min=0)
        return self.net(**xs,logits_to_keep=1,use_cache=False).logits[:,-1].float().index_select(1,self.index)

def fit(h,delta):
    # The target is +1 for a rescue, -1 for damage and 0 for no change.
    center=h.mean(0)
    x=(h-center).double()
    y=delta.double()
    gram=x@x.T
    lam=.20*gram.diag().mean()
    w=(x.T@torch.linalg.solve(gram+lam*torch.eye(len(x)),y-y.mean())).float()
    return w,delta.mean()-center@w

def threshold(scores,fraction):
    # Restrict calls to predicted positive gain. Cutoffs are chosen before test.
    return max(0.0,float(torch.quantile(scores,1-fraction)))

def timed(fn):
    torch.cuda.synchronize()
    t=time.perf_counter_ns()
    val=fn()
    torch.cuda.synchronize()
    return val,round((time.perf_counter_ns()-t)/1e6,4)

def choose(small,big,both,gates):
    small.gates=gates
    try:
        z=small.forward([both[0]])
        return int(z.argmax()),0
    except Consult as ask:
        stage=ask.stage
    finally:
        small.gates=None
    return int(big.forward([both[1]]).argmax()),stage

def write(path,doc):
    tmp=Path(path+".tmp")
    tmp.write_text(json.dumps(doc))
    tmp.replace(path)

@torch.inference_mode()
def main():
    torch.set_num_threads(3)
    torch.manual_seed(105)
    fitset=make(82431,600)
    cal=make(198256,150)
    test=make(724055,200)
    allsets=fitset+cal+test
    assert len(set(x[0] for x in allsets))==len(allsets)
    print("loading",flush=True)
    small=Expert("8B")
    big=Expert("14B")
    print("loaded",small.total_layers,big.total_layers,flush=True)
    small.attach()
    small.capture={k:[] for k in STAGES}
    train=fitset+cal
    y=torch.tensor([s[1] for s in train])
    outs=[]
    for model in (small,big):
        enc=[model.encode(x[0]) for x in train]
        z=[]
        for i in range(0,len(enc),16):
            z.append(model.forward(enc[i:i+16]).cpu())
        outs.append(torch.cat(z))
        print("fit actions",len(z),model.total_layers,flush=True)
    states={k:torch.cat(v) for k,v in small.capture.items()}
    small.capture=None
    nf=len(fitset)
    small_hit=outs[0].argmax(1)==y
    big_hit=outs[1].argmax(1)==y
    delta=big_hit.float()-small_hit.float()
    eligible=torch.ones(len(cal),dtype=torch.bool)
    gates={}
    settings={}
    saved={}
    for k,frac in zip(STAGES,(.12,.10)):
        h=states[k]
        w,b=fit(h[:nf],delta[:nf])
        sc=h[nf:]@w+b
        t=threshold(sc[eligible],frac)
        accepted=eligible&(sc>t)
        settings[k]=dict(threshold=t,cal_calls=int(accepted.sum()),cal_delta=int(delta[nf:][accepted].sum()))
        eligible &= ~accepted
        gates[k]=(w.cuda(),b.cuda(),t)
        saved['weight_'+str(k)]=w.contiguous()
        saved['bias_'+str(k)]=b.reshape(1).contiguous()
    save_file(saved,"gates.safetensors")
    print("gates",settings,flush=True)
    metadata=dict(models=REVISIONS,layers=[small.total_layers,big.total_layers],settings=settings,
        gpu=torch.cuda.get_device_name(),source=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        sha256=hashlib.sha256(Path("gates.safetensors").read_bytes()).hexdigest(),
        n_fit=nf,n_cal=len(cal),n_test=len(test),params=sum(x.numel() for x in saved.values()),
        fit_rescues=int((delta[:nf]>0).sum()),fit_harms=int((delta[:nf]<0).sum()),
        cal_calls=int((~eligible).sum()),weights_allocated_with_runtime=torch.cuda.memory_allocated(),
        torch=torch.__version__)
    write("metadata.json",metadata)
    # All test runs use one example at a time. The graph runs first, independently
    # of every counterfactual expert evaluation. All models are already resident.
    enc=[(small.encode(x[0]),big.encode(x[0])) for x in test]
    for item in train[:6]:
        pair=(small.encode(item[0]),big.encode(item[0]))
        choose(small,big,pair,gates)
        small.forward([pair[0]])
        big.forward([pair[1]])
    small.calls=big.calls=0
    rows=[]
    for i,pair in enumerate(enc):
        (a,stage),ms=timed(lambda:choose(small,big,pair,gates))
        rows.append(dict(i=i,action=a,stage=stage,graph_ms=ms,tokens=len(pair[0])))
    metadata["graph_calls"]=[small.calls,big.calls]
    assert small.calls==len(test) and big.calls==sum(bool(r["stage"]) for r in rows)
    print("calls",metadata["graph_calls"],flush=True)
    for i,pair in enumerate(enc):
        zs,ms=timed(lambda:small.forward([pair[0]]).cpu())
        zb,mb=timed(lambda:big.forward([pair[1]]).cpu())
        a,b=int(zs.argmax()),int(zb.argmax())
        assert rows[i]["action"]==(b if rows[i]["stage"] else a)
        rows[i].update(small=a,big=b,small_ms=ms,big_ms=mb,
            confidence=float(zs.softmax(-1).max()),target=test[i][1],kind=test[i][2])
    metadata["rows"]=rows
    write("study.json",metadata)
    print("done",flush=True)

if __name__=="__main__":
    main()
