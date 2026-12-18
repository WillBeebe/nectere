"""Collect causal probes on public reasoning models. No generated draft is exported."""
import hashlib, json, math, os, re, sys, time
from pathlib import Path

from puzzles import data, LETTERS

REVS={'8B':'b968826d9c46dd6066d109eabc6255188de91218','14B':'40c069824f4251a91eefaf281ebe4c544efd3e18'}
CAPS=[1024,2048,4096,8192,16384,32768]
CONTEXT=40960

def digest(filename):
    return hashlib.sha256(Path(filename).read_bytes()).hexdigest()

def save(filename,data):
    f=Path(filename+".tmp")
    f.write_text(json.dumps(data,separators=(",",":"),allow_nan=False))
    f.replace(filename)

def recurrence(ids):
    tail=ids[-256:]
    if len(tail)<6:return 0.
    return round(1.-len(set(zip(*(tail[j:] for j in range(6)))))/(len(tail)-5),5)

def emitted(tokenizer,ids,close):
    if close not in ids:return None
    # Require a complete final marker after the thinking section. Never save the text.
    start=ids.index(close)+1
    text=tokenizer.decode(ids[max(start,len(ids)-128):],skip_special_tokens=True)
    m=re.search(r'(?im)^\s*FINAL:\s*([A-H])\s*$',text)
    return LETTERS.index(m[1].upper()) if m else None


class Session:
    def __init__(self,size):
        from vllm import LLM, SamplingParams
        from vllm.sampling_params import RequestOutputKind
        from huggingface_hub import snapshot_download
        path=snapshot_download("Qwen/Qwen3-"+size,revision=REVS[size],local_files_only=True)
        cfg=json.loads((Path(path)/"config.json").read_text())
        assert cfg["max_position_embeddings"]>=CONTEXT
        self.llm=LLM(model=path,dtype="bfloat16",max_model_len=CONTEXT,
            max_num_seqs=160,max_num_batched_tokens=8192,gpu_memory_utilization=.90,
            enable_prefix_caching=True,logprobs_mode="processed_logprobs",
            generation_config="vllm",seed=42,disable_log_stats=True)
        self.t=self.llm.get_tokenizer()
        self.params=SamplingParams
        self.final=RequestOutputKind.FINAL_ONLY
        enc=lambda s:self.t.encode(s,add_special_tokens=False)
        self.letters=[enc(c)[0] for c in LETTERS]
        assert len(set(self.letters))==8 and all(len(enc(c))==1 for c in LETTERS)
        self.close=enc('</think>')[0]
        self.term=enc('\n</think>\n\n')
        self.tail=enc('\nFINAL:')
        self.capacity=460000 if size=="14B" else 560000
        self.probe=SamplingParams(temperature=0,max_tokens=1,logprobs=8,allowed_token_ids=self.letters,
                                  detokenize=False,output_kind=self.final)
        self.size=size
        print("loaded",size,flush=True)
    def encode(self,q):
        prompt=q+"\nSolve carefully. End with a line of the form FINAL: X where X is a single answer letter A through H."
        p=self.t.apply_chat_template([{"role":"user","content":prompt}],tokenize=True,
                                     add_generation_prompt=True,enable_thinking=True)
        assert len(p)+CAPS[-1]+len(self.term)+len(self.tail)+1<=CONTEXT
        return list(p)
    def readout(self,prompts,plans,indices):
        branch=[dict(prompt_token_ids=prompts[j]+plans[j]+
                     ([] if self.close in plans[j] else self.term)+self.tail) for j in indices]
        vals=self.llm.generate(branch,self.probe,use_tqdm=False)
        result=[]
        for output in vals:
            y=output.outputs[0]
            dist=y.logprobs[0]
            assert y.token_ids[0] in self.letters and set(self.letters)<=set(dist), "incomplete letter distribution"
            p=[math.exp(dist[k].logprob) for k in self.letters]
            den=sum(p)
            result.append([round(x/den,7) for x in p])
        return result

    def advance(self,rows,pp,plans,ids,prev,cap):
        if not ids:return
        new=cap-prev
        g=self.params(temperature=0,max_tokens=new,detokenize=False,output_kind=self.final)
        prompts=[dict(prompt_token_ids=pp[i]+plans[i]) for i in ids]
        batch=self.llm.generate(prompts,g,use_tqdm=False)
        for i,out in zip(ids,batch,strict=True):
            z=out.outputs[0]
            assert z.finish_reason in ('stop','length')
            assert len(plans[i])==prev and (z.finish_reason=='stop' or len(z.token_ids)==new)
            plans[i].extend(z.token_ids)
            rows[i]['ended']=z.finish_reason=='stop'
        probes=self.readout(pp,plans,ids)
        for i,p in zip(ids,probes,strict=True):
            r=rows[i]
            w=plans[i]
            r['n']=len(w)
            r['checks'].append(dict(p=p,n=len(w),active=not r["ended"],
                rep=recurrence(w),open=self.close not in w,mark=emitted(self.t,w,self.close)))

    def run(self,group):
        items=[(s,j,q) for s in group for j,(q,_,_) in enumerate(data(s))]
        pp=[self.encode(q) for s,j,q in items]
        plans=[[] for _ in pp]
        rows=[dict(split=s,i=j,nt=len(p),n=0,ended=False,checks=[]) for (s,j,q),p in zip(items,pp)]
        prefix=self.size.lower()+'_'+group[0]
        print("starting",prefix,len(rows),max(map(len,pp)),flush=True)
        # Check that the installed engine returns all eight conditional probabilities.
        self.readout(pp,plans,[0])
        timings=[]
        prev=0
        for cap in CAPS:
            active=[i for i,r in enumerate(rows) if not r['ended']]
            width=max(1,self.capacity//(cap+max(map(len,pp))+16))
            start=time.perf_counter()
            for a in range(0,len(active),width):
                ids=active[a:a+width]
                self.advance(rows,pp,plans,ids,prev,cap)
                print('block',prefix,cap,a+len(ids),'of',len(active),time.strftime('%H:%M:%S'),flush=True)
            elapsed=round(time.perf_counter()-start,3)
            timings.append(dict(cap=cap,n=len(active),extra=sum(rows[i]['n']-prev for i in active),seconds=elapsed))
            save(prefix+'.partial',dict(rows=rows,timings=timings))
            print("stage",prefix,cap,len(active),"remaining",sum(not r["ended"] for r in rows),elapsed,flush=True)
            prev=cap
        path=prefix+'.json'
        Path(prefix+'.partial').replace(path)
        print("saved",path,flush=True)
        return path


def main():
    import torch,vllm,transformers
    size=sys.argv[1]
    print("boot",size,torch.cuda.get_device_name(),vllm.__version__,flush=True)
    session=Session(size)
    files=['worker.py','puzzles.py']
    for group in (('fit','cal'),('test',)):
        name=size.lower()+'_'+group[0]+'.json'
        if not Path(name).exists():session.run(group)
        files.append(name)
    save(size.lower()+'_manifest.json',dict(revision=REVS[size],model=size,caps=CAPS,context=CONTEXT,
            files={p:digest(p) for p in files},torch=torch.__version__,transformers=transformers.__version__,
            gpu=torch.cuda.get_device_name(),vllm=vllm.__version__))
    print('done',flush=True)

if __name__=='__main__':main()
