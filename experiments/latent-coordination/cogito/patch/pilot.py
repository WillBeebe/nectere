"""Offline one-question pilot. Hidden tests execute tiny functions, never model code."""

import hashlib
import itertools
import json
import random
from dataclasses import dataclass, field
from pathlib import Path

import torch
from torch import nn
from torch.nn import functional as F


@dataclass(frozen=True)
class Family:
    name: str
    question: str
    # Patches 0/1 implement the "no"/"yes" branches. Two further implementations
    # supply one distractor and one unsupported hypothetical behavior.
    alternatives: tuple
    probes: tuple
    tests: tuple
    expected: object


# A public probe is (argument, configuration). Sealed-from-input checks change
# configuration and compute the expected result through a separate expression.
def threshold_probes(offsets, scale=1):
    return tuple((scale * (20 + i) + v, 20 + i) for i, v in enumerate(offsets))


def boundaries(scale=1):
    return tuple((scale * limit + delta, limit)
                 for limit in (5, 9, 13) for delta in range(-3, 4))


OFFSETS = (-4, -3, -2, -1, 0, 1, 2, 3)
QUOTA = Family(
    "quota", "May a two-unit reservation fill the quota exactly?",
    (lambda used, k: used + 2 < k, lambda used, k: used + 2 <= k,
     lambda used, k: used + 3 < k, lambda used, k: used + 1 <= k),
    threshold_probes(OFFSETS), boundaries(),
    lambda used, k, yes: k - used >= (2 if yes else 3))
BATCH = Family(
    "batch", "Can the final byte land exactly on the block boundary?",
    (lambda n, k: n < k * 8, lambda n, k: n <= k * 8,
     lambda n, k: n + 1 < k * 8, lambda n, k: n - 1 <= k * 8),
    threshold_probes(OFFSETS, 8), boundaries(8),
    lambda n, k, yes: (n - int(yes)) // 8 < k)
GRACE = Family(
    "grace", "Is the end of the grace period excluded?",
    (lambda x, k: abs(x) <= k, lambda x, k: abs(x) < k,
     lambda x, k: abs(x) < k - 1, lambda x, k: abs(x) <= k + 1),
    tuple((-x if i % 2 else x, k) for i, (x, k) in enumerate(threshold_probes(OFFSETS))),
    tuple((s * x, k) for x, k in boundaries() for s in (-1, 1)),
    lambda x, k, yes: x in range(-k + int(yes), k + 1 - int(yes)))
RETRY = Family(
    "retry", "Does the retry limit include the initial attempt?",
    (lambda completed, k: completed <= k, lambda completed, k: completed < k,
     lambda completed, k: completed < k - 1, lambda completed, k: completed <= k + 1),
    threshold_probes((-2, -1, 0, 0, 0, 1, 2, 3)),
    boundaries() + ((3, 3),),
    lambda completed, k, yes: completed + 1 <= (k if yes else k + 1))
FLAGS = Family(
    "flags", "Must all requested flags be present?",
    (lambda bits, mask: bool(bits & mask), lambda bits, mask: bits & mask == mask,
     lambda bits, mask: bits == mask, lambda bits, mask: bits & mask == 0),
    tuple((x, 7) for x in (0, 1, 2, 4, 7, 15, 8, 9)),
    tuple(itertools.product(range(32), (3, 5, 14, 19))),
    lambda bits, mask, yes: (all if yes else any)(
        bool(bits & (1 << i)) for i in range(5) if mask & (1 << i)))


@dataclass
class Cases:
    # [pair, 7, 8]. First three rows describe available patches. The remaining
    # four are two possible reply signatures in each of two field positions.
    public: torch.Tensor
    key: torch.Tensor             # teacher's useful field, never passed to ask()
    answers: torch.Tensor         # [pair, twin, field], used only by the owner
    passes: torch.Tensor          # [pair, twin, candidate], private grade
    refs: list = field(default_factory=list)


def make_cases(families, count, seed, seen):
    rng = random.Random(seed)
    public, keys, answers, grades, refs = [], [], [], [], []
    for family in families:
        assert not set(family.probes).intersection(family.tests)
        signatures = [[int(fn(x, k)) for x, k in family.probes]
                      for fn in family.alternatives]
        assert len({tuple(row) for row in signatures}) == 4
        # Execute every candidate on hidden arguments. No candidate index is a grade.
        verdicts = [[all(fn(x, k) == family.expected(x, k, yes) for x, k in family.tests)
                     for fn in family.alternatives] for yes in (False, True)]
        assert verdicts == [[True, False, False, False], [False, True, False, False]]
        n = 0
        for _ in range(100 * count):
            if n == count:
                break
            extra = rng.choice((2, 3))
            candidates = rng.sample([0, 1, extra], k=3)
            key = rng.randrange(2)
            fields = [None, None]
            fields[key] = rng.sample([0, 1], k=2)
            fields[1 - key] = rng.sample([rng.randrange(2), 5 - extra], k=2)
            columns = rng.sample(range(8), k=8)
            ids = candidates + fields[0] + fields[1]
            obs = tuple(tuple(signatures[i][j] for j in columns) for i in ids)
            if obs in seen:
                continue
            seen.add(obs)
            fixed = rng.randrange(2)
            replies = [[fixed, fixed], [fixed, fixed]]
            order = rng.sample([0, 1], k=2)
            for twin, yes in enumerate(order):
                replies[twin][key] = fields[key].index(yes)
            public.append(obs)
            keys.append(key)
            answers.append(replies)
            grades.append([[verdicts[yes][i] for i in candidates] for yes in order])
            refs.append((family.name, candidates, fields, order))
            n += 1
        assert n == count
    c = Cases(torch.tensor(public, dtype=torch.float32), torch.tensor(keys),
              torch.tensor(answers), torch.tensor(grades), refs)
    assert c.passes.sum(-1).eq(1).all() and c.passes.sum(1).le(1).all()
    assert c.answers[:, 0].ne(c.answers[:, 1]).sum(1).eq(1).all()
    return c


def distances(x):
    # Compare candidate behavior with each hypothetical owner reply.
    candidates, fields = x[:, :3], x[:, 3:].reshape(-1, 2, 2, 8)
    return (fields[:, :, :, None] != candidates[:, None, None]).float().sum(-1)


def reply_row(x, q, answer):
    return x[torch.arange(len(x)), 3 + 2 * q + answer]


def masked_cue(cases):
    """Give both fields the same possible signatures. Cross each observation
    with two assignments of the useful field. No policy can identify the
    useful one on more than half the pairs from these public tensors."""
    n = len(cases.public)
    idx = torch.arange(n)
    alternatives = cases.public[:, 3:].reshape(n, 2, 2, 8)[idx, cases.key]
    x = torch.cat([cases.public[:, :3], alternatives, alternatives], dim=1)
    honest = cases.answers[idx, :, cases.key]
    nuisance = cases.answers[idx, :, 1 - cases.key]
    responses = torch.stack([honest, nuisance], 2)
    return Cases(x.repeat(2, 1, 1), torch.arange(2).repeat_interleave(n),
                 torch.cat([responses, responses.flip(2)]), cases.passes.repeat(2, 1, 1))


class Coverage:
    """Maximize the number of replies with an exact match, then minimize error."""
    def ask(self, x):
        return distances(x).amin(-1).eq(0).sum(-1).float()

    def refer(self, x, q, answer):
        return -distances(x)[torch.arange(len(x)), q, answer]


class First(Coverage):
    def ask(self, x):
        return x.new_zeros(len(x), 2)


class Direct(nn.Module):
    def __init__(self, raw):
        super().__init__()
        self.raw = raw
        self.query = nn.Sequential(nn.Linear(56 if raw else 12, 48), nn.ReLU(),
                                   nn.Linear(48, 24), nn.ReLU(), nn.Linear(24, 2))
        self.select = nn.Sequential(nn.Linear(32 if raw else 3, 32), nn.ReLU(), nn.Linear(32, 3))

    def ask(self, x):
        return self.query((x if self.raw else distances(x)).flatten(1))

    def refer(self, x, q, answer):
        if self.raw:
            row = reply_row(x, q, answer)
            return self.select(torch.cat((x[:, :3].flatten(1), row), 1))
        return self.select(distances(x)[torch.arange(len(x)), q, answer])


class Shared(nn.Module):
    """Learn one score per distance. The gather and pooling operations are fixed."""
    def __init__(self):
        super().__init__()
        self.score = nn.Sequential(nn.Linear(1, 8), nn.Tanh(), nn.Linear(8, 1))

    def logits(self, x):
        return self.score(distances(x).unsqueeze(-1)).squeeze(-1)

    def ask(self, x):
        return self.logits(x).amax(-1).sum(-1)

    def refer(self, x, q, answer):
        return self.logits(x)[torch.arange(len(x)), q, answer]


STEPS = 400
SEEDS = (109, 263, 587)


def fit(kind, train, seed):
    torch.manual_seed(seed)
    model = kind()
    stream = torch.Generator().manual_seed(seed + 1)
    optim = torch.optim.Adam(model.parameters(), lr=0.008)
    for _ in range(STEPS):
        ids = torch.randint(len(train.public), (128,), generator=stream)
        twin = torch.randint(2, (128,), generator=stream)
        x, key = train.public[ids], train.key[ids]
        response = train.answers[ids, twin, key]
        target = train.passes[ids, twin].long().argmax(-1)
        loss = F.cross_entropy(model.ask(x), key)
        loss = loss + F.cross_entropy(model.refer(x, key, response), target)
        optim.zero_grad()
        loss.backward()
        optim.step()
    return model.eval()


@torch.no_grad()
def evaluate(policy, cases):
    # The query is computed once per public observation. Its answer is the only
    # per-twin observation. Neither model stage receives IDs, grades or hidden tests.
    x = cases.public
    query = policy.ask(x).argmax(-1)
    idx = torch.arange(len(x))
    response = cases.answers[idx, :, query]
    assert torch.equal(response[:, 0] != response[:, 1], query == cases.key)
    perm = torch.randperm(response.numel(), generator=torch.Generator().manual_seed(1857))
    controls = {"honest": response, "silent": torch.zeros_like(response),
                "swap_twins": response.flip(1), "shuffle": response.flatten()[perm].view_as(response)}
    stats, picks = {}, {}
    for mode, answer in controls.items():
        chosen = torch.stack([policy.refer(x, query, b).argmax(-1) for b in answer.unbind(1)], 1)
        passed = cases.passes.gather(2, chosen[..., None]).squeeze(2)
        if mode == "silent":
            assert chosen[:, 0].eq(chosen[:, 1]).all()
            assert passed.sum(1).le(1).all()
        if mode == "honest":
            assert passed[query != cases.key].sum(1).le(1).all()
        stats[mode] = {"passes": int(passed.sum()), "both_pass": int(passed.all(1).sum())}
        picks[mode] = chosen
    stats["useful_question"] = int(query.eq(cases.key).sum())
    forced_reply = cases.answers[idx, :, cases.key]
    forced = torch.stack([policy.refer(x, cases.key, b).argmax(-1)
                          for b in forced_reply.unbind(1)], 1)
    stats["passes_if_given_correct_field"] = int(cases.passes.gather(2, forced[..., None]).sum())
    return stats, picks


def demonstration(test, policy):
    _, picks = evaluate(policy, test)
    name, candidates, fields, order = test.refs[0]
    key = test.key[0].item()
    return {
        "family": name, "which": RETRY.question, "which_index": key,
        "candidates_by_reference": [["completed <= limit", "completed < limit",
                                     "completed < limit - 1", "completed <= limit + 1"][p]
                                    for p in candidates],
        "responses_in_field_order": fields[key],
        "limit": 3, "completed": 3,
        "twins": [{"includes_first": bool(yes),
                   "refer": int(picks["honest"][0, i]),
                   "another_attempt_allowed": RETRY.expected(3, 3, yes),
                   "swapped_refer": int(picks["swap_twins"][0, i])}
                  for i, yes in enumerate(order)]}


def main():
    torch.set_num_threads(1)
    torch.use_deterministic_algorithms(True)
    seen = set()
    train = make_cases([QUOTA, BATCH, GRACE], 1024, 173, seen)
    suite = {f.name: make_cases([f], 512, 229 + i, seen) for i, f in enumerate([RETRY, FLAGS])}
    assert len(seen) == 4096
    ambiguous = [masked_cue(c) for c in suite.values()]
    def geometry(c):
        d = distances(c.public)
        return sorted(set(d.sum(-1).sum(-1).sum(-1).int().tolist()))
    report = {
        "scope": "Local CPU feasibility pilot, executable synthetic functions, no wire",
        "pytorch": str(torch.__version__), "seeds": list(SEEDS), "steps": STEPS, "batch_size": 128,
        "train_pairs": len(train.public), "test_pairs_per_family": 512,
        "train_families": [QUOTA.name, BATCH.name, GRACE.name],
        "test_families": list(suite), "unique_public_tensors": len(seen),
        "total_probe_distance_by_pair": {k: geometry(v) for k, v in {"train": train, **suite}.items()},
        "policies": {}}
    def record(name, policy):
        result = {key: evaluate(policy, test)[0] for key, test in suite.items()}
        result["parameters"] = sum(p.numel() for p in policy.parameters()) if isinstance(policy, nn.Module) else 0
        result["total_passes"] = {mode: sum(result[k][mode]["passes"] for k in suite)
                                    for mode in ("honest", "silent", "swap_twins", "shuffle")}
        masked = [evaluate(policy, c)[0] for c in ambiguous]
        assert all(m["useful_question"] == 512 and m["honest"]["passes"] <= 1536 for m in masked)
        result["masked_cue_passes_out_of_4096"] = sum(m["honest"]["passes"] for m in masked)
        report["policies"][name] = result
    record("coverage", Coverage())
    record("first", First())
    for seed in SEEDS:
        torch.manual_seed(seed)
        record(f"untrained_shared_{seed}", Shared().eval())
    for name, kind in [("raw", lambda: Direct(True)), ("distance", lambda: Direct(False)), ("shared", Shared)]:
        for seed in SEEDS:
            policy = fit(kind, train, seed)
            record(f"{name}_{seed}", policy)
            if name == "shared" and seed == SEEDS[0]:
                report["example"] = demonstration(suite["retry"], policy)
    for name, r in report["policies"].items():
        print(name, r["parameters"], r["total_passes"])
    assert report["policies"]["coverage"]["total_passes"]["honest"] == 2048
    assert report["policies"]["coverage"]["total_passes"]["swap_twins"] == 0
    assert report["policies"]["coverage"]["masked_cue_passes_out_of_4096"] == 3072
    out = json.dumps(report, indent=2, sort_keys=True) + "\n"
    Path(__file__).with_name("results.json").write_text(out)
    print("sha256", hashlib.sha256(out.encode()).hexdigest())


if __name__ == "__main__":
    main()
