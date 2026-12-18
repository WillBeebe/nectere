"""Bounded public Qwen3 decoding and independent tentative answer readouts."""
import hashlib, json, time, os
from pathlib import Path
import torch
from transformers import AutoModelForCausalLM, AutoTokenizer
from tasks import build

REVS={'8B':'b968826d9c46dd6066d109eabc6255188de91218','14B':'40c069824f4251a91eefaf281ebe4c544efd3e18'}
EARLY,SHORT,LONG=8,24,88
BATCH=160
def write(path,data):
    tmp=Path(path+".part")
    tmp.write_text(json.dumps(data,separators=(',',':')))
    tmp.replace(path)
def digest(f):
    return hashlib.sha256(Path(f).read_bytes()).hexdigest()
def sync():
    torch.cuda.synchronize()
    return time.perf_counter()
def timed(f):
    t=sync()
    v=f()
    return v,round((sync()-t)*1000,2)

class Model:
    def __init__(self,size):
        self.size=size
        name='Qwen/Qwen3-'+size
        self.t=AutoTokenizer.from_pretrained(name,revision=REVS[size],local_files_only=True)
        self.t.padding_side="left"
        self.net=AutoModelForCausalLM.from_pretrained(name,revision=REVS[size],dtype=torch.bfloat16,
            use_safetensors=True,device_map={"":0},attn_implementation="sdpa",local_files_only=True).eval()
        ids=[self.t.encode(c,add_special_tokens=False) for c in 'ABCD']
        assert all(len(i)==1 for i in ids)
        self.abcd=torch.tensor([i[0] for i in ids],device="cuda")
        self.suffix=self.t.encode('\nFinal choice (letter only):',add_special_tokens=False)
        stop=self.net.generation_config.eos_token_id
        self.stop=set(stop if isinstance(stop,list) else [stop])
        self.stop.add(self.t.pad_token_id)
    def encode(self,q):
        msg=q+"\nSolve in a few brief steps, then give one final choice A, B, C or D."
        return self.t.apply_chat_template([{'role':'user','content':msg}],tokenize=True,add_generation_prompt=True,enable_thinking=False)
    def inputs(self,seqs):
        n=max(map(len,seqs))
        ids=torch.tensor([[self.t.pad_token_id]*(n-len(x))+x for x in seqs],device='cuda')
        attn=torch.arange(n,device='cuda')[None,:]>=n-torch.tensor(list(map(len,seqs)),device='cuda')[:,None]
        return ids,attn.long()
    def predict(self,prompts,plans):
        ids,mask=self.inputs([p+g+self.suffix for p,g in zip(prompts,plans,strict=True)])
        z=self.net(input_ids=ids,attention_mask=mask,position_ids=(mask.cumsum(1)-1).clamp(min=0),
                use_cache=False,logits_to_keep=1).logits[:,-1].float().index_select(1,self.abcd)
        return z.softmax(-1).cpu().tolist()
    def extend(self,prompts,plans,limit):
        result=list(plans)
        active=[i for i,g in enumerate(plans) if limit!=LONG-SHORT or len(g)==SHORT]
        if not active:return result
        ids,mask=self.inputs([prompts[i]+plans[i] for i in active])
        new=self.net.generate(input_ids=ids,attention_mask=mask,do_sample=False,temperature=None,
            top_p=None,top_k=None,max_new_tokens=limit,use_cache=True,pad_token_id=self.t.pad_token_id)
        for i,gen in zip(active,new[:,ids.size(1):].tolist(),strict=True):
            n=next((j for j,t in enumerate(gen) if t in self.stop),len(gen))
            result[i]=plans[i]+gen[:n]
        return result
def top(p):return max(range(4),key=p.__getitem__)

def early_pass(small,prompts):
    empty=[[] for _ in prompts]
    p0=small.predict(prompts,empty)
    plans=small.extend(prompts,empty,SHORT)
    # Read a separate copy of each prefix. The probe suffix never enters a continuation.
    pa=small.predict(prompts,[x[:EARLY] for x in plans])
    pb=small.predict(prompts,plans)
    return plans,p0,pa,pb

def branch(model,prompts,plans,idx,big):
    if not idx:return []
    pp=[prompts[j] for j in idx]
    start=[[] if big else plans[j] for j in idx]
    outputs=model.extend(pp,start,LONG if big else LONG-SHORT)
    choices=model.predict(pp,outputs)
    return [(j,top(p),len(final)-len(init)) for j,p,final,init in zip(idx,choices,outputs,start,strict=True)]

@torch.inference_mode()
def evaluate(split,items,small,big,gate=None):
    # Generate the prefix once. On test, call only elected paths until decisions are sealed.
    rows=[]
    stats=[]
    for off in range(0,len(items),BATCH):
        batch=items[off:off+BATCH]
        n=len(batch)
        xs=[small.encode(q) for q,_,_ in batch]
        ys=[big.encode(q) for q,_,_ in batch]
        (plans,p0,p8,p24),start_ms=timed(lambda:early_pass(small,xs))
        obs=[dict(kind=k,nt=len(x),used=len(g),p=[[round(a,7) for a in vec] for vec in probs])
             for x,g,(_,_,k),probs in zip(xs,plans,batch,zip(p0,p8,p24))]
        if gate is not None:
            actions,gate_ms=timed(lambda:gate(obs))
        else:
            actions=[dict(route=0) for i in range(n)]
            gate_ms=0
        # Run both alternatives on all training examples, selected alternatives only for deployment.
        local=[j for j,a in enumerate(actions) if gate is None or a['route']==1]
        calls=[j for j,a in enumerate(actions) if gate is None or a['route']==2]
        def localwork(idx):return branch(small,xs,plans,idx,False)
        def callwork(idx):return branch(big,ys,plans,idx,True)
        l,ms_l=timed(lambda:localwork(local))
        b,ms_b=timed(lambda:callwork(calls))
        answers=[top(p) for p in p24]
        if gate is not None:
            for j,a,_ in l+b:answers[j]=a
        # Real decisions are now fixed. Only fill the missing alternative outcomes for scoring.
        rest_l=[j for j in range(n) if j not in local]
        rest_b=[j for j in range(n) if j not in calls]
        l+=localwork(rest_l)
        b+=callwork(rest_b)
        assert sorted(x[0] for x in l)==sorted(x[0] for x in b)==list(range(n))
        ll,bb=sorted(l),sorted(b)
        empty=[[] for _ in ys]
        direct,ms_d=timed(lambda:big.predict(ys,empty))
        for j,row in enumerate(obs):
            preds=[top(p24[j]),ll[j][1],bb[j][1]]
            assert answers[j]==preds[actions[j]['route']]
            row.update(i=off+j,target=batch[j][1],pred=preds,base14=top(direct[j]),
                tokens=[0,ll[j][2],bb[j][2]])
            if gate is not None:row.update(actions[j],answer=answers[j])
            rows.append(row)
        stats.append(dict(offset=off,n=n,continue_n=len(local),ask_n=len(calls),prefix_ms=start_ms,
                          gate_ms=gate_ms,continue_ms=ms_l,ask_ms=ms_b,direct14_ms=ms_d))
        print(split,off+n,n,len(local),len(calls),round(start_ms+ms_l+ms_b),time.strftime('%H:%M:%S'),flush=True)
    write(split+'.json',dict(rows=rows,batches=stats))
    return rows

def load():
    torch.set_num_threads(4)
    torch.manual_seed(238)
    print("loading",torch.cuda.get_device_name(),flush=True)
    small,big=Model("8B"),Model("14B")
    print("ready",torch.cuda.memory_allocated(),flush=True)
    return small,big

if __name__=='__main__':
    data=build()
    s,b=load()
    for name in ('train','cal'):
        if not Path(name+'.json').exists():evaluate(name,data[name],s,b)
    print('training outcomes ready',flush=True)
