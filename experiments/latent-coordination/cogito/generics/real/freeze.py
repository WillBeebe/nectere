"""Derive a deterministic sample only from tracked Go blobs in the named commit."""
import collections
import hashlib
import json
import os
from pathlib import Path
import subprocess

HERE = Path(__file__).resolve().parent
COMMIT = "04c1a8e82d6a026d52f98abc4bd9c3748a794dc5"


def extract():
    def git(*args, data=None):
        return subprocess.check_output(["git", *args], cwd=HERE, input=data)
    entries = git("ls-tree", "-r", "-z", "--full-tree", COMMIT).split(b"\0")
    blobs = {}
    for entry in entries:
        if not entry:
            continue
        details, path = entry.decode().split("\t", 1)
        mode, kind, oid = details.split()
        if (mode in ("100644", "100755") and kind == "blob" and path.endswith(".go")
            and not path.endswith("_test.go") and "/testdata/" not in path
            and path.split("/")[0] in ("internal", "fari", "fides", "codex", "exthelper", "runtime")):
            blobs[path] = oid
    raw = git("cat-file", "--batch", data="".join(oid+"\n" for oid in blobs.values()).encode())
    files = {}
    pos = 0
    for path, oid in blobs.items():
        end = raw.index(b"\n", pos)
        actual, kind, size = raw[pos:end].decode().split()
        assert (actual,kind) == (oid,"blob")
        pos = end+1
        files[path] = raw[pos:pos+int(size)].decode()
        pos += int(size)+1
    assert pos == len(raw)
    out = subprocess.check_output(["go","run","-mod=readonly","extract.go"],cwd=HERE,
        input=json.dumps(files).encode(),env=dict(os.environ,GOWORK="off",GOPROXY="off",GOTOOLCHAIN="local"))
    return sorted(json.loads(line) for line in out.splitlines())

def freeze():
    import random
    rng = random.Random(57027)
    raw = extract()
    facts, declared = {}, set()
    for k,r,v,f,l in raw:
        if (k,r) in declared:
            raise ValueError(f"duplicate field {k}.{r}")
        declared.add((k,r))
        if v:
            facts[k,r]=(v,f,l)
    edges = collections.defaultdict(list)
    for k,r in facts:
        edges[k].append(r)
    paths = [[(k,[r]) for k,r in facts]]
    def walk(k,path):
        for r in path:
            k = facts[k,r][0]
        return k
    for _ in range(2):
        paths.append([(k,p+[r]) for k,p in paths[-1] for r in edges.get(walk(k,p),[])])
    result = dict(commit=COMMIT,raw_named_fields=len(raw),eligible_fields=len(facts),
                  routes=[len(p) for p in paths],boards=[])
    for pool in paths:
        rng.shuffle(pool)
    seen=set()
    for board in range(4):
        records=set()
        examples=[]
        for count,pool in zip((85,85,80),paths):
            for _ in range(count):
                k,p=pool.pop()
                examples.append((k,p))
                for r in p:
                    records.add((k,r))
                    k=facts[k,r][0]
        if len(records)>500:
            raise ValueError("path union is too large")
        records=sorted(records)+rng.sample(sorted(facts.keys()-records),500-len(records))
        rng.shuffle(records)
        # Keep each prefix and swap only the final relation. Test for absence
        # against every direct named field in the source, even omitted types.
        negatives=[]
        relations=sorted({r for _,r in records})
        for k,p in examples:
            subject=walk(k,p[:-1])
            choices=[r for r in relations if (subject,r) not in declared and
                     (k,tuple(p[:-1]+[r])) not in seen]
            r=rng.choice(choices)
            q=p[:-1]+[r]
            seen.add((k,tuple(q)))
            negatives.append((k,q))
        queries=examples+negatives
        rng.shuffle(queries)
        result["boards"].append(dict(facts=[[k,r,*facts[k,r]] for k,r in records],
                                     queries=queries))
    return json.dumps(result, separators=(",",":"),ensure_ascii=True)+"\n"


if __name__ == "__main__":
    data=freeze()
    (HERE/"snapshot.json").write_text(data)
    print(hashlib.sha256(data.encode()).hexdigest())
