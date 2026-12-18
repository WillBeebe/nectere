"""Verify all population sizes and independent score reconstruction."""
import hashlib
import json
import math
from pathlib import Path

root = Path("build")
trial = root/"scale/build"
def load(file):
    return json.loads(file.read_text())

directory = Path((root/"extended-root").read_text().strip())
tree = load(trial/"tree.json")
entries = load(trial/"data.json")
questions = load(root/"queries.json")
targets = load(root/"answers.json")
scores = load(trial/"score.json")
jobs = dict(load(trial/"prompts.json"))
choices = {}
for line in (trial/"logits.jsonl").read_text().splitlines():
    key, length, z = json.loads(line)
    assert hashlib.sha256(jobs[key].encode()).hexdigest() == key
    choices[key] = z.index(max(z))
assert choices.keys() == jobs.keys()
assert len(tree)==32 and len(entries)==256
for room,versions in tree.items():
    for n,v in versions.items():
        raw = (directory/room/(v+".json")).read_bytes()
        assert hashlib.sha256(raw).hexdigest()==v
        memory = json.loads(raw)
        assert memory["writers"]==int(n) and sum(memory["counts"])==12*int(n)
        assert memory["group"]==room
        registry = (directory/room/(v+".ids")).read_bytes()
        assert hashlib.sha256(registry).hexdigest()==memory["registry"]
        assert len(set(json.loads(registry)))==int(n)
        for event,q in zip(entries,questions,strict=True):
            if q["room"]!=room: continue
            start = int(q["prefix"][-2:],3)*3
            counts = memory["counts"][start:start+3]
            assert counts==event["bySize"][n]["counts"]
            if n=="4096":
                rates=[math.floor(100*c/sum(counts)+0.5) for c in counts]
                assert all(f"{l} {v}%" in jobs[event["key"]] for l,v in zip("ABC",rates))
for split in ("natural","shift","noise"):
    for flip,arm in enumerate(["qwen4096","swapped4096"]):
        assert scores[arm][split]==sum(choices[entries[i^flip]["key"]]==t[split] for i,t in enumerate(targets))
print("Verified 131072 contributor IDs, population counters and matched held-out scores.")
