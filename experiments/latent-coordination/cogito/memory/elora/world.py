"""Deterministic records. Identical numeric five-digit fields for both tokenizers."""
import random
from math import ceil

MAX = 40960
SMALL = 2048
SEEDS = [337, 6151, 8429, 11239]
KINDS = ["direct","corrected","two","three","deleted"]
BANDS = ["oldest","old","middle","recent"]
ROOMS = tuple(range(91001,91008))
LETTERS = "ABCDEFGH"
INTRO = ("<|im_start|>user\nFind a package's final room from a log. Each line X -> Y means X is "
         "now inside Y. Only the last entry for each X counts. Follow up to three arrows to "
         "a room. Room numbers start with 9. If a link is missing or points to 00000, "
         "the room is unknown (00000).\nLog, oldest first:\n")


def render(edges):
    return "".join(f"{a:05d} -> {b:05d}\n" for a,b in edges)


def suffix(q):
    options = " ".join(f"{x}={y:05d}" for x,y in zip(LETTERS,q["options"],strict=True))
    return (f"Which room contains package {q['id']:05d} now? Follow the latest links.\n"
            + options + "\nAnswer with one letter only.<|im_end|>\n"
            "<|im_start|>assistant\n<think>\n\n</think>\n\n")


def world(seed,width):
    # Unique filler IDs on the first pass. Later history mixes new and revised facts.
    r = random.Random(seed)
    nodes = list(range(10000,90000))
    r.shuffle(nodes)
    assert 11 <= width <= 17
    count = ceil(2*MAX/width)
    reserved = {}
    questions = []
    def put(index,src,dst):
        assert 0 <= index < count and index not in reserved
        reserved[index] = (src,dst)
    for b,center in enumerate((.095,.355,.63,.944)):
        for rep in range(2):
            for k,kind in enumerate(KINDS):
                begin = int(center*count) + 14*(5*rep+k-5)
                # The final five probes per stream are also visible to the 2K suffix.
                if b==3 and rep==1:
                    begin=count-78+14*k
                depth = dict(two=2,three=3).get(kind,1)
                ids = [nodes.pop() for _ in range(depth)]
                dest,old = r.sample(ROOMS,2)
                if kind in ("deleted","corrected"):
                    put(begin-(180 if b==3 and rep==1 else 228),ids[0],old)
                if kind=="deleted":
                    dest = 0
                path = list(zip(ids,ids[1:]+[dest]))
                r.shuffle(path)
                for offset,(src,dst) in enumerate(path):
                    put(begin+offset*3,src,dst)
                opts = list(ROOMS)+[0]
                r.shuffle(opts)
                questions.append(dict(id=ids[0], options=opts,kind=kind,band=BANDS[b]))
    r.shuffle(questions)
    # Room values of unrelated keys never depend on the query or its truth.
    noise = [(a,r.choice(ROOMS)) for a in nodes]
    # Populate the public decoy pool with six chains of each depth. Each chain is disjoint.
    for slot in range(6):
        for offset,length in ((0,1),(1,2),(3,3)):
            start=6*slot+offset
            for j in range(start,start+length-1):
                noise[j]=(noise[j][0],noise[j+1][0])
    first = [reserved[i] if i in reserved else noise[i] for i in range(count)]
    # Grow by 10x relative to the two-window condition. Keep every queried fact unchanged.
    n = ceil(20*MAX/width)
    more = [(noise[i%len(noise)][0],r.choice(ROOMS)) for i in range(count,n)]
    # Some roots are moved, some deleted, others untouched. Reintroduce deleted ones too.
    updates = []
    for i,q in enumerate(questions):
        if i%3 == 0:
            updates.append((q["id"],0))
        elif i%3 == 1:
            updates.append((q["id"],r.choice(ROOMS)))
    # Retire or revise half of the additional records after the growth measurement.
    # Leave the public decoy pool untouched.
    for pos,(a,_) in enumerate(more):
        if pos%4==0:
            updates.append((a,0))
        elif pos%4==1:
            updates.append((a,r.choice(ROOMS)))
    return dict(seed=seed,first=first,more=more,updates=updates,qs=questions)


def roots(q, edges, seed):
    # Public decoy IDs are fixed per world. The graph supplies every destination.
    ids = [edges[i+offset][0] for i in range(0,36,6) for offset in (0,1,3)]
    random.Random(seed*100003+q["id"]).shuffle(ids)
    return [q["id"]] + ids


def present(q,records,seed):
    # Include the requested neighborhood, if present. Match the composition of
    # every packet, even for deletions. Do not compute a room ID or use a key.
    by_src=dict(records)
    internal=set(by_src.values())
    candidates=[q["id"]]+[a for a,b in records if a not in internal and a!=q["id"]]
    quotas={1:5,2:3,3:3}
    edges=[]
    for a in candidates:
        path=[]
        while a in by_src and by_src[a] and len(path)<3:
            path.append((a,by_src[a]))
            a=by_src[a]
        if path and quotas[len(path)]:
            quotas[len(path)]-=1
            edges.extend(path)
    assert not any(quotas.values()) and len(edges)==20
    random.Random(seed*10007+q["id"]).shuffle(edges)
    return edges
