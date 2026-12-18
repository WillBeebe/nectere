"""Five deterministic, independently checkable puzzle families. No external examples."""
import itertools
import math
import random

FAMILIES=("lineup","shifts","marbles","journey","bins")
LETTERS="ABCDEFGH"
SPLITS={"fit":(83811,32),"cal":(13571,8),"test":(29773,24),"live":(44501,4)}


def numeric(r,x,scale=1):
    # Choose a uniform answer rank. Sample successive gaps, with no fixed distance from the answer.
    lower=r.randrange(8)
    opts=[str(x)]
    for sign,count in ((-1,lower),(1,7-lower)):
        y=x
        for _ in range(count):
            y+=sign*r.randint(1,3)*scale
            opts.append(str(y))
    return opts


def lineup(r,level):
    names=r.sample("Ava Ben Cy Dev Eve Flo Gus Hal Ira Jan Kim Lia Max Nell Oli Paz".split(),7)
    clues=[]
    # Build constraints once in the solution order; randomize before testing uniqueness.
    for a,b in itertools.combinations(range(7),2):
        x,y=names[a],names[b]
        d=b-a
        clues.append((f"{x} precedes {y}",lambda p,i=a,j=b:p[i]<p[j]))
        if d==1:
            clues.append((f"{x} is next to {y}",lambda p,i=a,j=b:abs(p[i]-p[j])==1))
        if d>=2:
            clues.append((f"Exactly {d-1} between {x} and {y}",lambda p,i=a,j=b,v=d:abs(p[i]-p[j])==v))
    for a,b,c in itertools.combinations(range(7),3):
        clues.append((f"{names[b]} is somewhere between {names[a]} and {names[c]}",
                     lambda p,i=a,j=b,k=c:min(p[i],p[k])<p[j]<max(p[i],p[k])))
    r.shuffle(clues)
    candidates=list(itertools.permutations(range(7)))
    selected=[]
    for desc,check in clues:
        ok=[p for p in candidates if check(p)]
        if len(ok)<len(candidates):
            candidates=ok
            selected.append(desc)
        if len(candidates)==1:break
    assert candidates==[tuple(range(7))]
    indices=r.sample(range(7),2)
    correct='/'.join(names[i] for i in indices)
    for i,entry in enumerate(selected):
        if "precedes" not in entry and r.randrange(2):
            parts=entry.split()
            j=-3 if "between" in entry else 0
            parts[j],parts[-1]=parts[-1],parts[j]
            selected[i]=" ".join(parts)
    r.shuffle(selected)
    r.shuffle(names)
    prompt="Seven people form a line from left to right. Names in no particular order: "+', '.join(names)+". Precedes means anywhere to the left. Clues: "+'; '.join(selected)+f". Who occupies positions {indices[0]+1} and {indices[1]+1}, respectively, counting from 1?"
    return prompt,[correct]+r.sample([a+'/'+b for a,b in itertools.permutations(names,2) if a+'/'+b!=correct],7)


def shifts(r,level):
    count=10+2*level
    cap=r.choice([3,4,5])
    gap=r.choice([1,2,3])
    starts=r.sample(range(0,49),count)
    jobs=[(t,t+r.randint(3,14),r.randint(9,46)) for t in starts]
    def best(t,k):
        if not k:return 0
        return max([0]+[v+best(b+gap,k-1) for a,b,v in jobs if a>=t])
    value=best(0,cap)
    prompt=f"Choose at most {cap} jobs for one worker. A later job must start at or after the previous finish plus {gap}. Jobs are (start,finish,points): "+'; '.join(f'({a},{b},{v})' for a,b,v in jobs)+". What is the maximum total points?"
    return prompt,numeric(r,value)


def marbles(r,level):
    while True:
        sizes=[r.randint(3,7+level) for _ in range(4)]
        total=r.randint(6,9+level)
        parity=r.randrange(2)
        limit=r.randint(1,3)
        ans=0
        for t in itertools.product(*(range(s+1) for s in sizes)):
            a,b,c,d=t
            if sum(t)==total and a>b and c%2==parity and 1<=d<=limit:
                ans+=math.prod(math.comb(s,x) for s,x in zip(sizes,t))
        if ans>500:break
    prompt=("All marbles are individually numbered. There are %d red, %d blue, %d green, %d gold. "%tuple(sizes)
            +f"How many unordered sets of {total} distinct marbles have more red than blue, "
            +("odd" if parity else "even")+f" green count, and 1 through {limit} gold inclusive?")
    # Alternatives of similar size, including changes to non-unit digits.
    scale=10
    return prompt,numeric(r,ans,scale)


def journey(r,level):
    n=8+level
    while True:
        cap=r.randint(4,6)
        checkpoint=r.randint(2,n-3)
        edges=[(a,b,r.randint(9,73)) for a in range(n-1) for b in range(a+1,n)
               if b==a+1 or (b-a<=4 and r.random()<.58)]
        def paths(start,fees,visited):
            if start==n-1:
                if visited:yield sum(fees)-max((v+1)//2 for v in fees)
                return
            if len(fees)<cap:
                for a,b,v in edges:
                    if a==start:yield from paths(b,fees+[v],visited or b==checkpoint)
        costs=list(paths(0,[],False))
        if len(set(costs))>=5 and min(costs)>21:break
    r.shuffle(edges)
    prompt=(f"Travel from 0 to {n-1}, visiting {checkpoint}, with at most {cap} directed legs. "
         +"Use exactly one coupon to replace one fare by half rounded down. Legs (from,to,fare): "
         +'; '.join(f'({a},{b},{v})' for a,b,v in edges)+". What is the minimum total fare paid?")
    return prompt,numeric(r,min(costs))


def bins(r,level):
    labels=r.sample("Amber Blue Copper Denim Elm Flame Gray Hazel Indigo Jade Khaki Lilac".split(),10)
    initial=', '.join(labels)
    ops=[]
    for i in range(13+level*4):
        a,b=sorted(r.sample(range(10),2))
        kind=r.randrange(4)
        if kind==0:
            ops.append(f"reverse {a+1}..{b+1}")
            labels[a:b+1]=reversed(labels[a:b+1])
        elif kind==1:
            ops.append(f"rotate {a+1}..{b+1} right by one")
            labels.insert(a,labels.pop(b))
        elif kind==2:
            ops.append(f"swap {a+1} and {b+1}")
            labels[a],labels[b]=labels[b],labels[a]
        else:
            ops.append(f"rotate {a+1}..{b+1} left by one")
            labels.insert(b,labels.pop(a))
    pos=r.sample(range(10),3)
    ans='/'.join(labels[i] for i in pos)
    # Vary distractors without creating an exploitable majority at any one position.
    opts=[ans]+r.sample(['/'.join(v) for v in itertools.permutations(labels,3) if '/'.join(v)!=ans],7)
    prompt=("Bins at positions 1 through 10 initially hold "+initial+". Apply operations in order. Ranges are inclusive. "
            +"Rotate means cyclically shift the indicated range. Steps: "+'; '.join(ops)
            +". Give labels now at positions "+','.join(str(i+1) for i in pos)+", in that order.")
    return prompt,opts


def data(split):
    seed,n=SPLITS[split]
    r=random.Random(seed)
    rows=[]
    for j,fn in enumerate([lineup,shifts,marbles,journey,bins]):
        for i in range(n):
            stem,options=fn(r,i%3)
            truth=options[0]
            r.shuffle(options)
            assert len(set(options))==len(LETTERS)
            msg=stem+"\n"+" ".join(k+". "+v for k,v in zip(LETTERS,options))
            rows.append((msg,options.index(truth),FAMILIES[j]))
    r.shuffle(rows)
    return rows
