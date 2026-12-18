"""Independent validation with fixed batch composition plus five new problem generators."""
import random, time
from engine import load, build, evaluate, write, digest
import torch
NEW=['swaps','tiles','travel','calendar','balance']

def unseen():
    r=random.Random(829141)
    def numeric(ans,steps):
        signs=[-1]*r.randrange(4)
        signs+=[1]*(3-len(signs))
        r.shuffle(signs)
        return [ans+s*d for s,d in zip(signs,steps)]
    data=[]
    seen=set()
    while len(data)<800:
        k=len(data)%5
        if k==0:
            order=r.sample("green yellow red silver gold blue lime purple black white teal pink".split(),5)
            query=r.randrange(5)
            pairs=[r.sample(range(5),2) for _ in range(r.randint(2,5))]
            key=(k,*order,query,*map(tuple,pairs))
            steps=' '.join(f'Swap {a+1} and {b+1}.' for a,b in pairs)
            q=f"Five boxes 1 to 5 hold these colors respectively: {', '.join(order)}. {steps} What color ends in box {query+1}?"
            for a,b in pairs:order[a],order[b]=order[b],order[a]
            ans=order[query]
            opts=r.sample([v for v in order if v!=ans],3)
        elif k==1:
            a,b,c,d=r.sample(range(2,33),4)
            key=(k,a,b,c,d)
            ans=a*b+c*d
            q=f"Two rectangular floors measure {a} by {b} feet and {c} by {d} feet. How many one-square-foot tiles cover both without overlap?"
            opts=numeric(ans,(a,b,10))
        elif k==2:
            dirs=['north','east','south','west']
            moves=[r.randrange(4) for _ in range(r.randint(3,6))]
            steps=[r.randrange(1,14) for _ in moves]
            key=(k,*zip(moves,steps))
            x=y=0
            parts=[]
            for d,n in zip(moves,steps):
                x+=[0,n,0,-n][d]
                y+=[n,0,-n,0][d]
                parts.append(f'{n} blocks {dirs[d]}')
            ans=abs(x)+abs(y)
            q="On a square grid I leave home and go "+', then '.join(parts)+". How many blocks is the shortest route home along grid streets?"
            opts=numeric(ans,(2,4,6))
        elif k==3:
            days='Monday Tuesday Wednesday Thursday Friday Saturday Sunday'.split()
            start=r.randrange(7)
            gap=r.randrange(13,850)
            key=(k,start,gap)
            ans=days[(start+gap)%7]
            opts=r.sample([v for v in days if v!=ans],3)
            q=f"Today is {days[start]}. Which day of the week will it be exactly {gap} days from today?"
        else:
            a,b,c=r.sample(range(3,99),3)
            d=r.randint(2,8)
            key=(k,a,b,c,d)
            ans=a+b*d-c
            if ans<2:continue
            opts=numeric(ans,(1,d,c))
            q=f"An account starts at {a} credits. I add {b} credits on each of {d} days, then spend {c} just once. What is left?"
        if key in seen or len(set(opts+[ans]))!=4:continue
        if k in (1,2,4) and min(opts)<0:continue
        seen.add(key)
        opts.append(ans)
        r.shuffle(opts)
        q+='\n'+' '.join(f'{l}. {v}' for l,v in zip("ABCD",opts))
        data.append((q,opts.index(ans),k+5))
    r.shuffle(data)
    return data

if __name__=='__main__':
    data=build()
    data['unseen']=unseen()
    s,b=load()
    evaluate('warmup',data['train'][:12],s,b)
    for label in ('unseen','rewrite','test'):
        evaluate('fixed_'+label,data[label],s,b)
    files=['fixed_'+x+'.json' for x in ('unseen','rewrite','test')]+['engine.py','tasks.py','replicate.py']
    write('replication.json',dict(files={f:digest(f) for f in files},gpu=torch.cuda.get_device_name(),
         finished=time.time(),peak_allocated=torch.cuda.max_memory_allocated()))
    print('done')
