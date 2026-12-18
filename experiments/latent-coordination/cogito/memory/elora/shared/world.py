"""Synthetic event streams. Readers receive only the request, never an answer key."""
import random
import re

IDS = list(range(10000, 90000))
random.Random(20261218).shuffle(IDS)
# 200 permanently anchored paths per round, 100 shared keys, 100
# neural update keys, 100 deliberate absences and 75,700 rotating IDs.
ANCHORS = IDS[:4000]
HOT = IDS[4000:4100]
CHOICES = IDS[4100:4200]
ABSENT = IDS[4200:4300]
POOL = IDS[4300:]
WIDTH = 6310
ROOMS = range(91001, 91008)
START = "<|im_start|>user\n"
TAIL = "\n<|im_end|>\n<|im_start|>assistant\n<think>\n\n</think>\n\n"
PROMPT = ("Extract the five-digit package ID the customer wants to locate. "
          "Ignore superseded, already delivered, or irrelevant IDs. Copy just the requested ID.\n")
FORMS = [
    ("Locate {}. Disregard my earlier request for {}.", "Forget about {}. Please find {}."),
    ("Track {}. The note naming {} was a typo.", "I first said {}. Correction, I want to track {}."),
    ("Did {} get here yet? I have {} already.", "I signed for {}. Where is {}?"),
    ("The missing package is {}. Its companion {} arrived.", "Package {} arrived. Its companion {} is missing. Locate the missing one."),
    ("I need {}. Never mind where {} went.", "It's the second one I need, out of {} and {}."),
]


def roots(t):
    return ANCHORS[400*t:400*t+100], ANCHORS[400*t+100:400*(t+1):3]


def room(t, i):
    return 91001 + (13*i + 5*t) % 7


def note(t, agent):
    key = CHOICES[t*10+agent]
    a = 1+(agent+3*t) % 7
    b = 1+(a+2) % 7
    first, second = (a,b) if (agent+t)%2 == 0 else (b,a)
    question = (f"Package {key} was in room {first}. Update: it moved to room {second}."
                if (agent+t)%2 == 0 else
                f"Package {key} is still in room {first}. Disregard the claim it moved to room {second}.")
    # The destination follows a move. The first room survives a retracted claim.
    truth = second if "Update:" in question else first
    return START + "Give the single digit of the current room. " + question + TAIL, truth


def contribute(t, agent, decision):
    # The agent owns its feed and one model-selected correction. Long paths
    # deliberately cross three contributors, with a different source per link.
    assert 1 <= decision <= 7
    rows = []
    for i in range(100):
        seq = 400*t
        if i%10 == agent:
            rows.append((ANCHORS[seq+i],room(t,i)))
        node = seq+100+3*i
        for depth in range(3):
            if (i+depth)%10 == agent:
                dst = ANCHORS[node+depth+1] if depth<2 else room(t,i+100)
                rows.append((ANCHORS[node+depth],dst))
    rows.append((CHOICES[t*10+agent],91000+decision))
    # All ten agents propose conflicting assignments. Last committed event wins.
    for i,key in enumerate(HOT):
        rows.append((key,0 if (agent+t+i)%11==0 else room(t,agent+i)))
    n = WIDTH-len(rows)
    offset = (10*t+agent)*n
    for i in range(offset,offset+n):
        rows.append((POOL[i%len(POOL)],0 if i%31==0 else room(t,i+agent)))
    random.Random(1234567+agent+10*t).shuffle(rows)
    assert len(rows)==WIDTH
    return rows


def order(t):
    return [(t+i)%10 for i in range(10)]


def edits(agent):
    # Include changes to inner links and complete removals, plus restoration.
    rows=[]
    for t in range(10):
        one,three=roots(t)
        for i in range(agent,100,10):
            if (i+t)%3==0:
                rows.append((one[i],0))
                rows.append((ANCHORS[t*400+100+3*i+1],0))
            elif (i+t)%3==1:
                rows.append((one[i],room(t+1,i)))
                rows.append((ANCHORS[t*400+100+3*i+2],room(t+1,i+100)))
    for i in range(agent,100,10):
        rows.append((HOT[i],room(11,i)))
    for i in range(agent,12000,10):
        rows.append((POOL[i],0 if i%2 else room(11,i)))
    return rows


def path(state, key):
    chain = []
    for _ in range(3):
        key = state.get(key,0)
        chain.append(key)
    return chain


def answer(chain):
    return next((x for x in chain if x in ROOMS),0)


def render(rows):
    return "".join(f"{k:05d} -> {v:05d}\n" for k,v in rows)


def requests():
    rng=random.Random(501237)
    # Ten independent sets, each with 100 targets from its birth round.
    # Each text has two possible IDs and a unique legal first digit per ID.
    pool=[x for t in range(10) for group in roots(t) for x in group]
    items=[]
    for t in range(10):
        targets=[]
        for j,group in enumerate(roots(t)):
            targets.extend((key,1+2*j) for key in rng.sample(group,50))
        rng.shuffle(targets)
        tasks=[(form,pos) for form in range(5) for pos in (0,1) for _ in range(10)]
        rng.shuffle(tasks)
        for (key,hops),(form,pos) in zip(targets,tasks,strict=True):
            other=rng.choice(pool)
            while other//10000==key//10000:
                other=rng.choice(pool)
            ids=[other,key] if pos else [key,other]
            text=FORMS[form][pos].format(*ids)
            items.append(dict(key=key,age=t,form=form,pos=pos,hops=hops,text=text))
    rng.shuffle(items)
    return items


def choose(item, logits):
    ids=[int(x) for x in re.findall(r"\b[1-8][0-9]{4}\b",item["text"])]
    assert len(ids)==2 and ids[0]//10000!=ids[1]//10000
    return max(ids,key=lambda k:logits[k//10000-1])


def probes(before,after,t,mixed):
    groups={}
    if mixed:
        groups.update(conflict=HOT, updated=POOL[:300], absent=ABSENT,
                      actions=CHOICES, oldest=roots(0)[0]+roots(0)[1],
                      newest=roots(t)[0]+roots(t)[1])
    else:
        # Replicate each group equally. At round 1, both labels refer to the
        # same facts, a within-round negative control for apparent age effects.
        for label,epoch in (("old",0),("new",t)):
            groups[label+"1"],groups[label+"3"]=roots(epoch)
    out=[dict(id=k,group=label,before=path(before,k),after=path(after,k))
         for label,keys in groups.items() for k in keys]
    random.Random(17777+t).shuffle(out)
    return out
