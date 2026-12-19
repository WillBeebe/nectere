"""Train the graph-token decoder. Run with uv run --python 3.12 --with torch==2.8.0 --with numpy==2.3.5 python train_graph.py.

Each family has alternate lexical cues and a sequence of (edge, action)
symbols. The plans abstract eight development demonstrations plus authored
lessons. No benchmark inputs, live tasks or worker data are read.
"""
import argparse
from collections import Counter
from pathlib import Path
import random
import re
import math
import torch
from torch import nn

# . independent, ^ first, > previous, = sibling, + entire open frontier.
# The ten roles, in the order of train_planner.py, are weak priors. Empty
# cues teach short requests. Specific evidence can override the prior.
roles = "scope survey design diagnose repair measure validate compare explain synthesize".split()
basic = [
    ".scope +synthesize", ".survey +synthesize", ".survey .validate +design",
    ".survey .validate +diagnose", ".diagnose .validate +repair", ".scope +measure",
    ".scope +validate", ".survey .scope +compare", ".survey +explain", ".survey +synthesize",
]
lessons = [
    ("survey scope", "@missing", ".missing +clarify"),
    ("survey scope", "@team", ".needs .data .sources .options .interfaces .limits .cost .impact .check .alternative +brief"),
    ("survey scope compare", "research study explore literature investigate survey evidence landscape", ".needs ^sources ^options ^limits +check >brief"),
    ("survey compare scope", "research recommend|review recommend|explore recommend|investigate recommend|study recommend|survey recommend", ".needs ^data ^options ^limits +tradeoffs >brief"),
    ("compare scope", "@pair", ".workload ^left ^right +tradeoffs >brief"),
    ("compare scope survey", "select choose recommend alternatives tradeoffs versus vs options decide", ".needs ^options ^cost ^limits +tradeoffs >brief"),
    ("design scope survey", "migration migrate migrating transition cutover switch replace upgrade downtime rollout deploy deployment release rollout", ".contract .compat ^mapping +coexist >gates >runbook"),
    ("diagnose repair survey scope measure", "crash crashes failing broken failure incident regression outage slow slowdown spiked hangs flaky intermittent why failures degraded", ".timeline ^change ^traces ^confounders +cause"),
    ("repair diagnose survey scope measure", "fix crash|fix regression|fix failing|fix why|fix slow|fix spiked|fix broken|fix outage|fix failure|fix incident|fix broken|remedy failure|fix why spiked|fix why deploy|fix why latency", ".timeline ^change ^traces ^confounders +cause >repair"),
    ("validate scope survey", "@reviewlist", ".flow ^normal ^fault ^retry +coverage >review"),
    ("validate survey", "review audit correctness risks reliability safety resilience retries duplicate", ".flow ^normal ^fault +coverage >review"),
    ("synthesize explain scope survey", "how works explain walk walkthrough describe summarize overview summary understand", ".trace +explain"),
    ("measure scope", "benchmark profile latency throughput performance memory speed benchmark bottleneck", ".workload ^baseline ^variants +measure >check"),
    ("design scope", "optimize speed accelerate reduce faster improve scale performance", ".workload ^baseline ^traces +design >gates"),
    ("design scope", "build implement develop integrate create support design service system feature application architecture add", ".needs ^contract ^limits +design >validate"),
    ("design scope", "offline battery network recovery resilient loss compatibility durability interrupted mobile offline", ".needs ^contract ^fault +design >gates"),
    ("explain scope", "write document tutorial guide teach onboarding instructions documentation draft", ".scope ^sources ^trace +explain >check"),
    ("scope design", "plan roadmap launch scheduling schedule organize prepare budget event logistics", ".needs ^options ^cost ^limits +design >runbook"),
    ("validate scope", "test tests verify validation coverage check", ".contract ^normal ^fault +validate"),
    ("survey scope", "research compare|research cost|research options|research performance|research impact|research alternatives|research risks", ".needs ^sources ^options ^limits +check >brief"),
    ("survey scope", "research recommend system|research recommend alternatives|research recommend options|research select|research choose|research decide", ".needs ^data ^options ^limits +tradeoffs >brief"),
    ("survey diagnose scope repair", "why slow|why latency|why deployment|why deploy|why performance|why spiked|why failing|investigate regression|investigate outage|investigate incident|investigate slow|investigate crash|investigate failure", ".timeline ^change ^traces ^confounders +cause"),
    ("design scope", "design migration|plan migration|migration downtime|design downtime|migrate downtime|plan rollout|plan upgrade|rollout risks|replace service|migration plan", ".contract .compat ^mapping +coexist >gates >runbook"),
    ("explain synthesize", "how works|explain how|summarize how|explain why|overview|how service|explain system", ".trace +explain"),
    ("survey scope", "sources sources|research papers|evidence report|prior work|literature overview|papers publications|landscape alternatives", ".needs ^sources ^limits +check >brief"),
    ("survey validate", "review code|review risks|review correctness|review performance|audit correctness|review tests|review failure|review service|audit service|check reliability", ".flow ^normal ^fault +coverage >review"),
    ("survey scope", "what happened|root cause|failed|errors|intermittent|investigate broken", ".timeline ^change ^traces ^confounders +cause"),
    ("compare", "cost performance|options compare|choose compare|compare options|tradeoffs|alternatives", ".needs ^options ^cost ^limits +tradeoffs >brief"),
    ("survey scope", "review literature|research report|evidence review|feasibility|feasible|opportunities|market|competitors|landscape|competitors research", ".needs ^sources ^options ^limits +check >brief"),
    ("design scope", "design offline|implement offline|design recovery|design mobile|implement recovery|data loss|build offline|build mobile|offline service|design resilient", ".needs ^contract ^fault +design >gates"),
    ("measure", "benchmark latency|measure latency|benchmark throughput|benchmark memory|evaluate performance|measure performance|profile memory|measure throughput", ".workload ^baseline ^variants +measure >check"),
    ("scope", "context ambiguous|uncertain|unclear", ".scope +synthesize"),
    # Question forms and short, indirect requests. These examples also
    # teach when to stop and ask for the missing subject.
    ("scope survey measure", "how_much how_many how_often impact benefits effective effectiveness effect reduce evidence worthwhile best_way find", ".needs ^sources ^limits +brief"),
    ("scope survey", "should_we should_i choose_between or vs versus either better_than decide_between", ".needs ^options ^design +tradeoffs"),
    ("scope survey measure", "how_fast faster slower speedup performance_gain how_would benchmark", ".workload ^baseline ^variants +synthesize"),
    ("scope survey synthesize", "which where does how_does how_do what_is show_me explain precedence default defaults configured config documentation", ".trace +explain"),
    ("scope survey design", "proposal solution approach implement plan_for prototype_feature build introduce new_feature want add need_to usability accessibility", ".contract ^design >validate >runbook"),
    ("scope survey validate", "verify check boundary cases edge_cases test invalid timeouts input logic", ".scope ^validate ^check +synthesize"),
    ("scope survey validate", "losing fails failed broke missing drops stuck stops crash freezes incomplete happened why did errors regression sometimes wrong inconsistent", ".timeline ^change ^traces ^confounders +cause"),
    ("scope survey", "the_problem that_issue this_issue", ".scope +explain"),
    ("design", "prototype", ".survey .validate +design"),
    ("repair", "fix", ".timeline ^change ^traces ^confounders +cause >repair"),
    ("scope survey", "why stuck|keeps failing|why broken|what failed|not working|why stopped|always slow|crash sometimes", ".timeline ^change ^traces ^confounders +cause"),
    ("scope survey", "investigate_this fix_it check_this it_broke", ".scope +explain"),
    ("scope survey", "research how_much|research public|find options|find ways|find solution|look_into study|which best|how_much reduce", ".needs ^sources ^options +brief"),
    ("scope design", "how_to make|plan how|implementation plan|design plan|design feature|build support|new feature|plan implement", ".contract ^design >validate >runbook"),
    ("scope survey", "how_do know|how_can tell|how_could test|would know|measure faster|how_would faster", ".workload ^variants ^design +synthesize"),
    ("scope survey compare", "worth whether choice deciding decide pick choose should_we should_i should best better cheaper save savings afford cost_effective value worthwhile advice recommend", ".needs ^options ^cost +tradeoffs >brief"),
    ("scope design survey", "how_to design|how_to build|what_would need|feature|make work|make accessible|support new|support devices|roll out|enable|introduce|implement|adding|change|want|need|changes", ".contract ^design >validate >runbook"),
    ("scope design", "switch_to move_from move_to migrate_to replacing conversion convert changeover move moving", ".contract .compat ^mapping +coexist >gates >runbook"),
    ("scope survey measure", "did did_the did_our worked improve increased impact effect improved results how_well difference evidence evaluate assess compare_before benefit", ".needs ^data ^confounders +synthesize"),
    ("scope survey diagnose", "what_went happening driving complaints stopped breaks error wrong problem worse broken freezing losing vanished disappeared dropped sometimes slow crashing", ".timeline ^change ^traces ^confounders +cause"),
    ("scope survey validate", "limits enforced check verify confirm accurate consistent tested compliant valid catch correct covers safe unsafe review_for", ".scope ^validate ^check +synthesize"),
    ("scope survey explain", "walk_me how_do how_does where_is where_are what_does what_is which show why_is mean meaning describe works explain behavior explain_the", ".trace +explain"),
    ("scope survey", "practical way_to ways_to useful find find_a possible recommendations suggestions options research find_out information look_into help_me", ".needs ^sources ^options +brief"),
    ("scope survey", "research risks|research about|literature review|research evidence|public sources|study evidence|evidence for|dig into|what_evidence", ".needs ^sources ^limits +brief"),
    ("scope survey", "what_is best|what_is better|choose or|would_you choose|should_we or|what_are options|decide whether|keep or|compare or|which better", ".needs ^options ^limits +compare >brief"),



]
# Use experiments with explicit wording as well as deliberately weak cues.
torch.manual_seed(641)
torch.set_num_threads(1)
rng = random.Random(641)
examples = []
for role, seq in zip(roles, basic):
    examples.extend([(role, [], seq)] * 22)
for priors, cues, seq in lessons:
    for phrase in cues.split("|" if "|" in cues else " "):
        for role in priors.split():
            examples.extend([(role, phrase.split(), seq)] * 3)
# Vary surface wording and the role prior. Structural slots and compound
# cues have stronger weight than any isolated word in noisy text.
# The independent teacher contributed complete utterances. Teach their
# transferable terms and short phrases rather than memorizing full queries.
terms = {w for _, cues, _ in examples for w in cues}
ignore = set("a about after all am an and any are as at be by can could do for from give has have i if in into is it its just me my of on one our out please some than that the their these they this to us use was we when will with without would you your".split())
pairs = []
for line in Path(__file__).with_name("graph_lessons.tsv").read_text().splitlines():
    goal, seq = line.split("\t")
    text = re.findall("[a-z]+", goal.lower())
    pairs.append((text, seq))
freq = Counter(t for text, _ in pairs for t in set(text))
for text, seq in pairs:
    feats = [w for w in text if w not in ignore and ((freq[w] >= 4 and len(w)>2) or w in terms)]
    feats += [a+"_"+b for a,b in zip(text, text[1:]) if a+"_"+b in terms]
    if not feats:
        continue
    # Train with multiple priors, including conflicts with the first word.
    for role in ["scope", "survey", rng.choice(roles)]:
        examples.append((role, sorted(set(feats)), seq))
# Isolated function words should never steer a plan. Phrases containing
# them retain their own features (e.g. "how_do" or "what_is").
weak = set("for but out new get old two into with our this how would did_the".split())
examples = [(role, [w for w in cues if w not in weak], seq)
            for role, cues, seq in examples if not cues or set(cues)-weak]
words = sorted({w for _, cues, _ in examples for w in cues})
tokens = sorted({t for _, _, seq in examples for t in seq.split()} | {"stop"})
V = len(roles) + len(words)
X, Y = [], []
for role, cues, sequence in examples:
    context = [0.] * V
    context[roles.index(role)] = 1.
    for word in cues:
        context[len(roles)+words.index(word)] = 4. if word.startswith("@") else 1. / math.sqrt(max(1, len(cues)/2))
    if cues and rng.random() < .6:
        context[len(roles)+rng.randrange(len(words))] += .25
    prev = [0.] * len(tokens)
    for step, target in enumerate(sequence.split() + ["stop"]):
        X.append(context + prev + [float(j == step) for j in range(12)])
        Y.append(tokens.index(target))
        prev = [float(t == target) for t in tokens]
x, y = torch.tensor(X), torch.tensor(Y)
net = nn.Sequential(nn.Linear(x.size(1), 64), nn.ReLU(), nn.Linear(64, len(tokens)))
opt = torch.optim.AdamW(net.parameters(), lr=.025)
for epoch in range(200):
    opt.zero_grad()
    out = net(x)
    loss = nn.functional.cross_entropy(out, y)
    loss.backward()
    opt.step()
print(len(examples), "plans,", len(y), "symbols,", int((net(x).argmax(dim=1)==y).sum()), "fit,", sum(p.numel() for p in net.parameters()), "parameters")
dest = Path(__file__).resolve().parents[4] / "internal/cogitamus/graph.f32"
data = (" ".join(words) + "\n" + " ".join(tokens) + "\n").encode()
# One permitted successor set per token plus the start symbol. A path can
# recombine transitions across teachers, but cannot open with a consumer.
transitions = bytearray((len(tokens)+1)*len(tokens))
for _, _, sequence in examples:
    last = len(tokens)
    for action in sequence.split()+["stop"]:
        idx = tokens.index(action)
        transitions[last*len(tokens)+idx] = 1
        last = idx
data += transitions
data += b"".join(p.detach().numpy().astype("<f4").tobytes() for p in net.parameters())
parser = argparse.ArgumentParser()
parser.add_argument("--verify", action="store_true")
if parser.parse_args().verify:
    if data != dest.read_bytes():
        raise SystemExit("graph checkpoint differs")
else:
    dest.write_bytes(data)
