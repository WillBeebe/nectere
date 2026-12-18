"""Measure multiple readouts of one evolving answer; export aggregates only."""
import hashlib, json, sys, time
from pathlib import Path
import torch, transformers
from transformers import AutoModelForCausalLM, AutoTokenizer
from tasks import jobs, split

REVS={'8B':'b968826d9c46dd6066d109eabc6255188de91218','14B':'40c069824f4251a91eefaf281ebe4c544efd3e18'}
CAPS=[88,160,256,512,1024,2048,4096]

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def write(path,obj):
    tmp=Path(path+'.tmp')
    tmp.write_text(json.dumps(obj,separators=(',',':'),allow_nan=False))
    tmp.replace(path)
def repeat(g):
    # Fraction of repeated 4-grams in the last 96 tokens.
    tail=g[-96:]
    if len(tail)<4:return 0.
    return round(1-len(set(zip(tail,tail[1:],tail[2:],tail[3:])))/(len(tail)-3),5)
class Reader:
    def __init__(self,size):
        name='Qwen/Qwen3-'+size
        self.t=AutoTokenizer.from_pretrained(name,revision=REVS[size],local_files_only=True)
        self.net=AutoModelForCausalLM.from_pretrained(name,revision=REVS[size],dtype=torch.bfloat16,
            use_safetensors=True,device_map={"":0},attn_implementation="sdpa",local_files_only=True).eval()
        ids=[self.t.encode(c,add_special_tokens=False) for c in 'ABCD']
        assert all(len(i)==1 for i in ids)
        self.abcd=torch.tensor([i[0] for i in ids],device="cuda")
        self.suffix=self.t.encode('\nFinal choice (letter only):',add_special_tokens=False)
        self.close=self.t.encode('\n</think>\n\n',add_special_tokens=False)
        self.closing=self.t.encode('</think>',add_special_tokens=False)
        assert len(self.closing)==1
        stop=self.net.generation_config.eos_token_id
        self.stop=set(stop if isinstance(stop,list) else [stop])
        self.stop.add(self.t.pad_token_id)
    def encode(self,q,deep):
        msg=q+"\nSolve in a few brief steps, then give one final choice A, B, C or D."
        return self.t.apply_chat_template([{'role':'user','content':msg}],tokenize=True,add_generation_prompt=True,enable_thinking=deep)
    def inputs(self,seqs):
        n=max(map(len,seqs))
        ids=torch.tensor([[self.t.pad_token_id]*(n-len(x))+x for x in seqs],device='cuda')
        attn=torch.arange(n,device='cuda')[None,:]>=n-torch.tensor(list(map(len,seqs)),device='cuda')[:,None]
        return ids,attn.long()
    def predict(self,prompts,plans,deep):
        seqs=[p+g+(self.close if deep and self.closing[0] not in g else [])+self.suffix for p,g in zip(prompts,plans)]
        ids,mask=self.inputs(seqs)
        z=self.net(input_ids=ids,attention_mask=mask,position_ids=(mask.cumsum(1)-1).clamp(min=0),
                use_cache=False,logits_to_keep=1).logits[:,-1].float().index_select(1,self.abcd)
        return [[round(x,7) for x in p] for p in z.softmax(-1).cpu().tolist()]
    def extend(self,seqs,limit):
        ids,mask=self.inputs(seqs)
        new=self.net.generate(input_ids=ids,attention_mask=mask,do_sample=False,temperature=None,
            top_p=None,top_k=None,max_new_tokens=limit,use_cache=True,pad_token_id=self.t.pad_token_id)
        for gen in new[:,ids.size(1):].tolist():
            n=next((i for i,t in enumerate(gen) if t in self.stop),len(gen))
            yield gen[:n]

@torch.inference_mode()
def run(reader,batch,mode,offset,shard):
    deep=mode!='ordinary'
    pp=[reader.encode(q,deep) for q,_,_ in batch]
    plans=[[] for p in pp]
    obs=[dict(i=j+offset,kind=k,target=a,split=split(shard,mode,j+offset),p=[],rep=[],open=[],n=0) for j,(_,a,k) in enumerate(batch)]
    prev=0
    for cap in CAPS:
        active=[i for i,g in enumerate(plans) if len(g)==prev]
        start=time.monotonic()
        width=min(160,max(4,84000//(prev+200)))
        for off in range(0,len(active),width):
            ids=active[off:off+width]
            for j,gen in zip(ids,reader.extend([pp[i]+plans[i] for i in ids],cap-prev),strict=True):
                plans[j]+=gen
        width=max(4,26000//(cap+220))
        for off in range(0,len(active),width):
            ids=active[off:off+width]
            probs=reader.predict([pp[i] for i in ids],[plans[i] for i in ids],deep)
            for j,p in zip(ids,probs,strict=True):
                r=obs[j]
                r['p'].append(p)
                r['rep'].append(repeat(plans[j]))
                r['open'].append(int(deep and reader.closing[0] not in plans[j]))
                r['n']=len(plans[j])
        if active:
            print(mode,offset,cap,'started',len(active),'at limit',sum(len(g)==cap for g in plans),round(time.monotonic()-start,2),time.strftime('%H:%M:%S'),flush=True)
        prev=cap
    return obs

def main():
    key=sys.argv[1]
    size=key[1:]+'B'
    torch.set_num_threads(3)
    torch.manual_seed(1182)
    print('loading',key,torch.cuda.get_device_name(),flush=True)
    reader=Reader(size)
    print('loaded',flush=True)
    files=['runner.py','tasks.py']
    for name,data in jobs(key[0]):
        path=key+'_'+name+'.json'
        files.append(path)
        if Path(path).exists():continue
        rows=[]
        step=len(data)
        for off in range(0,len(data),step):
            rows+=run(reader,data[off:off+step],name,off,key[0])
            write(path+'.partial',dict(rows=rows))
        Path(path+'.partial').replace(path)
        print('saved',path,flush=True)
    write(key+'_manifest.json',dict(files={f:digest(f) for f in files},device=torch.cuda.get_device_name(),
        checkpoints=CAPS,model=size,revision=REVS[size],torch=torch.__version__,transformers=transformers.__version__,
        peak=torch.cuda.max_memory_allocated()))
    print('finished',flush=True)
if __name__=='__main__':main()
