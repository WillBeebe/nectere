"""Rebuild the small goal decoder with local.sh lessons/train_planner.py.

These authored English lessons teach task roles and *implicit* ordering.
Explicit sequencing stays a grammar constraint. No user goals are training data.
"""
import argparse
import itertools
import random
from pathlib import Path

import torch
from torch import nn

# Same order as the grammar in internal/cogitamus/plan.go. The first list
# supplies intent cues and the second supplies example object context.
lessons = {
    "scope": ("plan scope define clarify propose outline specify organize prepare",
              "requirements boundaries assumptions objectives criteria constraints scope"),
    "survey": ("inspect catalog audit find gather inventory examine survey explore identify research list map trace read study collect investigate discover locate",
               "sources context evidence landscape inventory dependencies interfaces history"),
    "design": ("build implement add create extend develop design make change migrate replace move port integrate connect improve optimize support adapt introduce automate parallelize enable convert refactor redesign prototype update wire ship deploy",
               "design architecture service server implementation deployment integration migration rollout feature changes"),
    "diagnose": ("debug reproduce diagnose troubleshoot isolate",
                 "failure crash bug error outage regression cause problem incident failures"),
    "repair": ("fix repair correct resolve stabilize prevent eliminate patch remedy mitigate",
               "remedy mitigation patch fix recovery fixes"),
    "measure": ("measure benchmark profile quantify time estimate sample calculate evaluate assess analyze",
                "throughput speed latency memory overhead duration cost performance measurements"),
    "validate": ("validate verify check test prove confirm exercise review ensure simulate",
                 "validation tests correctness risks coverage compatibility invariants safety reliability"),
    "compare": ("compare contrast choose rank distinguish select recommend decide prioritize weigh",
                "alternatives options tradeoffs differences candidates comparison choices"),
    "explain": ("explain teach show demonstrate document write draft describe illustrate publish tell present translate visualize generate record",
                "documentation guide manual tutorial article example explanation instructions examples"),
    "synthesize": ("summarize combine consolidate reconcile synthesize merge report conclude collate assemble",
                   "results summary findings conclusion recommendations conclusions report synthesis"),
}

# Correlated pairs seen in examples such as "reproduce the crash and fix it".
# The same cue can be independent or dependent depending on the predecessor.
followers = {
    "survey": "compare diagnose design repair",
    "diagnose": "design validate repair",
    "repair": "measure validate explain",
    "design": "measure validate explain",
    "measure": "compare",
    "scope": "design",
}
torch.manual_seed(109)
torch.set_num_threads(1)
rng = random.Random(109)
roles = list(lessons)
vocab = sorted({word for group in lessons.values() for line in group for word in line.split()})
word_id = {word: i for i, word in enumerate(vocab)}
samples = []
for i, (verbs, context) in enumerate(lessons.values()):
    for verb in verbs.split():
        # Also teach missing cues and a distracting noun from another task.
        for obj in ["", *context.split(), *rng.sample(vocab, 7)]:
            x = torch.zeros(len(vocab))
            x[word_id[verb]] = 3
            if obj:
                x[word_id[obj]] += 1
            samples.append((x, i))
    for obj in context.split():
        x = torch.zeros(len(vocab))
        x[word_id[obj]] = 1
        samples.append((x, i))

# A learned lexical projection is followed by a task readout. The pair head
# consumes two predicted one-hot roles and an anaphora feature.
intent = nn.Sequential(nn.Linear(len(vocab), 16, bias=False), nn.ReLU(), nn.Linear(16, len(roles)))
edge = nn.Sequential(nn.Linear(2 * len(roles) + 1, 16), nn.ReLU(), nn.Linear(16, 2))
pairs = []
for (i, prev), (j, nxt), refers in itertools.product(enumerate(roles), enumerate(roles), (0, 1)):
    x = torch.zeros(2 * len(roles) + 1)
    x[i], x[len(roles)+j], x[-1] = 1, 1, refers
    follows = refers or nxt == "synthesize" or nxt in followers.get(prev, "").split()
    pairs.append((x, int(follows)))


def fit(model, rows):
    x, y = zip(*rows)
    x, y = torch.stack(x), torch.tensor(y)
    optimizer = torch.optim.AdamW(model.parameters(), lr=0.04)
    for _ in range(160):
        loss = nn.functional.cross_entropy(model(x), y)
        optimizer.zero_grad()
        loss.backward()
        optimizer.step()
    fitted = (model(x).argmax(dim=1) == y).sum().item()
    print(f"fit {fitted}/{len(y)} lessons")


parser = argparse.ArgumentParser()
parser.add_argument("--verify", action="store_true", help="compare bytes without writing")
args = parser.parse_args()
fit(intent, samples)
fit(edge, pairs)
dest = Path(__file__).resolve().parents[4] / "internal/cogitamus/plan.f32"
verbs = {word for line, _ in lessons.values() for word in line.split()}
tokens = [w.upper() if w in verbs else w for w in vocab]
data = bytearray((" ".join(tokens) + "\n").encode("ascii"))
for p in [intent[0].weight.T, *intent[2].parameters(), *edge.parameters()]:
    data.extend(p.detach().numpy().astype("<f4").tobytes())
if args.verify:
    if data != dest.read_bytes():
        raise SystemExit("refit differs from the embedded goal decoder")
else:
    dest.write_bytes(data)
print("checkpoint bytes", len(data))
