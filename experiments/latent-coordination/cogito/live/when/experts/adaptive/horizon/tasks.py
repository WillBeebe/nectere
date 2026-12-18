"""Synthetic public multiple-choice problems. Each split is balanced by skill."""
import random
SIZES={'train':2000,'cal':400,'test':800,'rewrite':800}
SKILLS=['product','path','words','clock','order']
def build(base=358012):
    seen=set()
    out={}
    for part, (name,n) in enumerate(SIZES.items()):
        r=random.Random(base+part)
        change=name=='rewrite'
        data=[]
        while len(data)<n:
            k=len(data)%5
            if k==0:
                a=r.randint(11,9999)
                b=r.randint(2,r.choice([9,99,999]))
                ans=a*b
                opts=[ans+r.choice([-1,1])*z for z in r.sample([1,10,100,1000,a,b],3)]
                key=(k,*sorted((a,b)))
                q=f"Compute {a} times {b}." if not change else f"Which value equals the product of {a} and {b}?"
            elif k==1:
                hops=r.randint(2,6)
                path=r.sample(range(10,100),hops+5)
                edges=list(zip(path[:hops],path[1:hops+1]))+list(zip(path[hops+1:-1],path[hops+2:]))
                r.shuffle(edges)
                links=', '.join(f'{a} -> {b}' for a,b in edges)
                ans=path[hops]
                opts=r.sample([x for x in path if x!=ans],3)
                key=(k,*path[:hops+1])
                q=(f"Directed links: {links}. From {path[0]}, follow {hops} links. Where do you end?"
                    if not change else f"Trace {hops} steps from node {path[0]} using these arrows: {links}. Give the destination.")
            elif k==2:
                words=r.sample('cedar beech elm pine spruce ash poplar oak willow maple alder larch birch fir hazel palm walnut pear peach apple'.split(),r.randint(5,10))
                rank=r.randint(1,len(words))
                ans=sorted(words)[rank-1]
                opts=r.sample([w for w in words if w!=ans],3)
                key=(k,rank,*sorted(words))
                text=', '.join(words)
                q=(f"Alphabetize {text}. What is word number {rank} counting from 1?"
                    if not change else f"In dictionary order which entry has rank {rank} (first is 1) among these: {text}?")
            elif k==3:
                t=r.randrange(1440)
                delta=r.randint(20,550)
                def fmt(v):return f"{v//60%24:02d}:{v%60:02d}"
                ans=fmt(t+delta)
                opts=[fmt(t+delta+s) for s in r.sample([1,-1,10,-10,60,-60,40,-40],3)]
                key=(k,t,delta)
                q=(f"It is {fmt(t)}. What time is it {delta} minutes later on a 24 hour clock?"
                    if not change else f"A {delta}-minute trip departs at {fmt(t)}. Find the arrival time (24-hour format).")
            else:
                order=r.sample("Ivy Pia Ava Rae Lea Nina Mei June Lena Sue Jo Mo Max Kay Ada Art Tom Wes Sam Jay Kit".split(),r.randint(4,8))
                rank=r.randint(1,len(order))
                ans=order[rank-1]
                opts=r.sample([w for w in order if w!=ans],3)
                key=(k,rank,*order)
                facts=[f'{x} finished before {y}.' if not change else f'{y} came after {x}.' for x,y in zip(order,order[1:])]
                r.shuffle(facts)
                q=' '.join(facts)+(f' Who finished in position {rank} (first is 1)?' if not change else f' Counting from the earliest as 1, identify person number {rank}.')
            if key in seen or len(set(opts+[ans]))!=4:continue
            seen.add(key)
            opts.append(ans)
            r.shuffle(opts)
            q+='\n'+' '.join(f'{l}. {v}' for l,v in zip("ABCD",opts))
            data.append((q,opts.index(ans),k))
        r.shuffle(data)
        out[name]=data
    return out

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


def harder(seed):
    r=random.Random(seed)
    data=[]
    for i in range(80):
        if i%2==0:
            start=r.randrange(120,980)
            x=start
            ops=[]
            for j in range(6):
                rate=r.randint(2,5)
                cost=r.randint(13,223)
                ops.append(f"multiply by {rate} then subtract {cost}")
                x=x*rate-cost
            ans=x
            q=f"Starting with {start}, apply all six instructions from left to right: "+'; '.join(ops)+". What number results?"
            opts=[ans+r.choice([-1,1])*v for v in r.sample([1,3,10,20,100,200,500,1000],3)]
            kind=10
        else:
            start=r.sample("lime rose red gold silver tan teal orange white purple".split(),8)
            states=start[:]
            steps=[]
            for j in range(13):
                a,b=sorted(r.sample(range(8),2))
                if j%2==0:
                    states[a:b+1]=reversed(states[a:b+1])
                    steps.append(f"reverse {a+1} through {b+1}")
                else:
                    states[a],states[b]=states[b],states[a]
                    steps.append(f"swap {a+1} with {b+1}")
            order=r.sample(range(8),2)
            true=tuple(states[j] for j in order)
            ans='/'.join(true)
            opts=r.sample([a+'/'+b for a in start for b in start if a!=b and (a,b)!=true],3)
            q="Positions 1 through 8 hold "+', '.join(start)+". Apply in sequence (reversals include both endpoints): "+'; '.join(steps)+f". What pair is now in positions {order[0]+1} and {order[1]+1}, in that order?"
            kind=11
        opts.append(ans)
        r.shuffle(opts)
        assert len(set(opts))==4
        q+='\n'+' '.join(f'{l}. {v}' for l,v in zip("ABCD",opts))
        data.append((q,opts.index(ans),kind))
    return data

def jobs(shard):
    old=build()
    if shard=='a':
        base=old['train'][:480]+old['cal'][:160]
        matched=base[:64]+base[480:496]
        hard=harder(124031)
    else:
        prior={q.split('\n')[0] for seq in old.values() for q,_,_ in seq}
        fresh=[v for v in build(628041)['train'] if v[0].split('\n')[0] not in prior][:160]
        base=unseen()[:320]+old['rewrite'][:160]+fresh
        matched=base[480:560]
        hard=harder(233517)
    return [('ordinary',base),('paired',matched),('challenge',hard)]

def split(shard,mode,i):
    if shard=='b':return 'test'
    return 'train' if i < (480 if mode=='ordinary' else 64) else 'cal'
