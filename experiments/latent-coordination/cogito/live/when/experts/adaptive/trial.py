"""Fit small models and evaluate the frozen controllers on two disjoint tests."""
import json, time
from pathlib import Path
import torch
import transformers
from torch import nn
from engine import evaluate, build, load, digest, write, REVS, SHORT, LONG, EARLY
from policy import state, gains, decide, choose

def fit(train,cal,history):
    # Only the three possible actions are supervised. Input contains no text or reference answers.
    x=torch.tensor([state(r,history) for r in train])
    y=torch.tensor([[float(z==r['target']) for z in r['pred']] for r in train])
    target=y[:,1:]-y[:,:1]
    mean=x.mean(0)
    scale=x.std(0).clamp(min=.10)
    x=((x-mean)/scale).clamp(-5,5)
    model=dict(history=history,mean=mean.tolist(),scale=scale.tolist(),nets=[])
    for seed in (271,382,493,504):
        torch.manual_seed(seed)
        net=nn.Sequential(nn.Linear(x.size(1),24),nn.Tanh(),nn.Linear(24,2))
        opt=torch.optim.AdamW(net.parameters(),lr=.012,weight_decay=.03)
        for step in range(120):
            opt.zero_grad()
            loss=(net(x)-target).square().mean()+.00045*sum(p.square().sum() for p in net.parameters())
            loss.backward()
            opt.step()
        model['nets'].append([p.detach().tolist() for p in net.parameters()])
    # Nonnegative prices for target usage of 30% continuations, 20% referrals.
    # Minimize the dual on a fixed grid using calibration predictions only.
    scores=torch.tensor([gains(r,model) for r in cal],dtype=torch.double)
    scores[torch.tensor([r['used']<SHORT for r in cal]),0]=-1.
    grid=torch.arange(0,101,dtype=torch.double)/100
    local=(scores[:,0]-grid[:,None]).clamp(min=0)
    peer=(scores[:,1]-grid[:,None]).clamp(min=0)
    obj=torch.maximum(local[:,None,:],peer[None,:,:]).mean(-1)+.30*grid[:,None]+.20*grid[None,:]
    i,j=divmod(int(obj.argmin()),len(grid))
    model['cost']=[float(grid[i]),float(grid[j])]
    return model

def train_only():
    torch.set_num_threads(2)
    train,cal=[json.loads(Path(s+'.json').read_text())['rows'] for s in ['train','cal']]
    assert (len(train),len(cal))==(2000,400)
    weights={'history':fit(train,cal,True),'snapshot':fit(train,cal,False)}
    write('weights.json',weights)
    for name,m in weights.items():
        acts=[decide(gains(r,m),m['cost'],r['used']) for r in cal]
        print(name,'cost',m['cost'],'counts',[acts.count(i) for i in range(3)],flush=True)
    write('frozen.json',dict(files={p:digest(p) for p in ['engine.py','trial.py','tasks.py','policy.py','weights.json','train.json','cal.json']},
        torch=torch.__version__,transformers=transformers.__version__,revisions=REVS,gpu=torch.cuda.get_device_name(),
        limits=[EARLY,SHORT,LONG],frozen=time.time()))

def test():
    frozen=json.loads(Path('frozen.json').read_text())
    assert all(digest(k)==v for k,v in frozen['files'].items())
    weights=json.loads(Path('weights.json').read_text())
    def gate(obs):return [choose(r,weights) for r in obs]
    data=build()
    small,big=load()
    # Warm up the generation and probe paths using training examples.
    evaluate('warmup',data['train'][:12],small,big)
    for name in ['test','rewrite']:
        if not Path(name+'.json').exists():evaluate(name,data[name],small,big,gate)
    write('finished.json',dict(files={p:digest(p) for p in ['frozen.json','test.json','rewrite.json']},
        finished=time.time(),peak_allocated=torch.cuda.max_memory_allocated()))
    print("done",flush=True)
if __name__=='__main__':
    if not Path('frozen.json').exists():train_only()
    test()
