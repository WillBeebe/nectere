"""Synthetic public multiple-choice problems. Each split is balanced by skill."""
import random
SIZES={'train':2000,'cal':400,'test':800,'rewrite':800}
SKILLS=['product','path','words','clock','order']
def build():
    seen=set()
    out={}
    for part, (name,n) in enumerate(SIZES.items()):
        r=random.Random(358012+part)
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
