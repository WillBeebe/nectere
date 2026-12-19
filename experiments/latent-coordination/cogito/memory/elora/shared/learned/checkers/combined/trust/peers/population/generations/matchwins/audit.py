"""Verify the ten match-based selections from the directory containing school/."""
from collections import Counter
from hashlib import sha256
import importlib.util
import json
import math
from pathlib import Path

# Upload the existing lineage reader alongside this file for standalone use.
reader = Path(__file__).resolve().with_name("history.py")
if not reader.exists():
    reader = reader.parent.parent / "history.py"
spec = importlib.util.spec_from_file_location("lineage_reader", reader)
history = importlib.util.module_from_spec(spec)
spec.loader.exec_module(history)
N, K = history.N, history.K
SLOTS = 1470
BASE = Path("school")


class Schedule:
    """Reproduce Go math/rand/v2 PCG-DXSM, IntN and Shuffle for these fixtures."""
    mul = (2549297995355413924 << 64) + 4865540595714422341
    inc = (6364136223846793005 << 64) + 1442695040888963407
    mask = (1 << 64)-1

    def __init__(self, high, low):
        self.state = (high << 64) + low

    def number(self):
        self.state = (self.state*self.mul + self.inc) % (1 << 128)
        high = self.state >> 64
        x = ((high ^ (high >> 32))*0xda942042e4dd58b5) & self.mask
        return ((x ^ (x >> 48))*((self.state & self.mask) | 1)) & self.mask

    def draw(self, n):
        if n & (n-1) == 0:
            return self.number() & (n-1)
        while True:
            product = self.number()*n
            if product & self.mask >= (1 << 64) % n:
                return product >> 64

    def shuffle(self, order):
        for i in range(len(order)-1, 0, -1):
            j = self.draw(i+1)
            order[i], order[j] = order[j], order[i]


def check_fit(folder, gen, seed, digest, seen):
    fit = history.read(folder / "fit.json")
    assert (fit["Generation"], fit["Level"], fit["Inherited"]) == (gen, gen-1, digest)
    history.check_heads(folder / "heads.json.gz", fit["Checkpoint"], seen)
    assert len(seen) == gen*N
    # Each complete training batch contains one game for every permanent lane.
    expected = [("self" if j <= 128 else "ladder", seed+j) for j in range(1, 193)]
    rows = fit["Batches"]
    history.check_batches(rows, expected, True, True)
    assert all(r["Plies"] >= N for r in rows)
    samples = fit["Decisions"]
    assert len(samples) == N and all(type(n) is int and n > 0 for n in samples)
    assert sum(samples) == sum(r["Samples"] for r in rows)
    return dict(checkpoint=fit["Checkpoint"], heads=N, games_per_head=len(rows),
                self_games=128*N, ladder_games=64*N, samples=sum(samples),
                min_samples=min(samples), max_samples=max(samples),
                self_seed_range=[seed+1, seed+128], ladder_seed_range=[seed+129, seed+192])


def nominations(gen, choices, old, fresh):
    assert len(old) == len(fresh) == SLOTS and len(choices) == K
    schedule = Schedule(71001, gen)
    teachers = list(range(N))
    schedule.shuffle(teachers)
    pos = 0
    expected = set()
    for group, options in enumerate(choices):
        ids = sorted(who for k, who in old if k == group)
        assert len(options) == len(ids) > 1 and all(i < gen*N for i in ids)
        schedule.shuffle(ids)
        for previous, c in zip(ids, options, strict=True):
            challenger = gen*N+teachers[pos % N]
            assert (c["Old"], c["New"]) == (previous, challenger), (gen, group, pos)
            expected.add((group, challenger))
            pos += 1
    assert expected == set(fresh) and len({i for _, i in expected}) == N


def screen(folder, seed, choices, discovery):
    schedule = [(side, seed+301+j) for j in range(12) for side in ("left", "right")]
    history.check_batches(discovery, schedule, True, False)
    duels = history.read(folder / "duels.json.gz")
    assert len(duels) == 12*N
    credits = [[[0, 0, 0] for _ in options] for options in choices]
    wins = [0]*len(discovery)
    visits = 0
    for i, duel in enumerate(duels):
        j, lane = divmod(i, N)
        s = seed + 301 + j
        owner = (lane + 37*s) % N
        rng = Schedule(s+57000000, lane)
        left, right = duel["LeftWin"], duel["RightWin"]
        assert type(left) is bool and type(right) is bool
        wins[2*j] += left
        wins[2*j+1] += right
        visited = duel["Visited"]
        assert type(visited) is int and 0 <= visited < 1 << K
        assert visited or left == right
        assert len(duel["Slot"]) == K
        mask = 0
        for k, options in enumerate(choices):
            slot = rng.draw(len(options))
            while options[slot]["New"] % N == owner:
                slot = rng.draw(len(options))
            assert slot == duel["Slot"][k], (folder, i, k, "slot")
            assert options[slot]["New"] % N != owner
            challenger_left = rng.draw(2)
            mask |= challenger_left << k
            if visited & (1 << k):
                credit = credits[k][slot]
                visits += 1
                credit[2] += 1
                if left != right:
                    credit[0 if left == challenger_left else 1] += 1
        assert mask == duel["NewOnLeft"], (folder, i, "side assignment")
    assert wins == [r["Wins"] for r in discovery]
    assert visits <= sum(r["Eligible"] for r in discovery)
    return credits, visits


def build_draft(choices, credits, old, fresh):
    draft = {}
    proposed = 0
    for k, options in enumerate(choices):
        for slot, c in enumerate(options):
            plus, minus, seen = credits[k][slot]
            assert (c["Plus"], c["Minus"], c["Seen"]) == (plus, minus, seen), (k, slot)
            discord = plus + minus
            advance = discord >= 10 and plus-minus > math.isqrt(discord)
            assert c["Advance"] is advance
            if advance:
                key = k, c["New"]
                draft[key] = fresh[key]
                proposed += 1
            else:
                key = k, c["Old"]
                draft[key] = old[key]
    assert len(draft) == SLOTS and len(set(draft)-set(old)) == proposed
    return draft, proposed


def validation(folder, seed, rows, gate):
    schedule = [(side, seed+401+j) for j in range(8) for side in ("keep", "draft")]
    history.check_batches(rows, schedule, True, False)
    pairs = history.read(folder / "validation.json.gz")
    assert len(pairs) == 8*N
    wins = [0]*len(rows)
    results = [[0, 0], [0, 0]]
    for i, (parent, challenger) in enumerate(pairs):
        j = i//N
        assert type(parent) is bool and type(challenger) is bool
        wins[2*j] += parent
        wins[2*j+1] += challenger
        if parent != challenger:
            results[j % 2][int(parent)] += 1
    assert wins == [r["Wins"] for r in rows]
    assert results == gate
    nets = [gain-loss for gain, loss in results]
    discord = sum(sum(row) for row in results)
    passed = min(nets) >= -20 and sum(nets) > math.isqrt(discord)
    opponents = {}
    for j, label in enumerate(("fixed", "champion")):
        keep, draft = sum(wins[2*j::4]), sum(wins[2*j+1::4])
        assert draft-keep == nets[j]
        opponents[label] = dict(pairs=4*N, keep_wins=keep, draft_wins=draft,
                                gained=results[j][0], lost=results[j][1], net=nets[j])
    return dict(passed=passed, net=sum(nets), discordant=discord, **opponents)


def generation(gen, old, digest, seen):
    folder = BASE / f"g{gen:02d}"
    seed = 1100000+1000*gen
    fit = check_fit(folder, gen, seed, digest, seen)
    log = history.read(folder / "selection.json")
    assert (log["Gen"], log["Parent"]) == (gen, digest)
    fresh = history.packet(folder / "challengers/teachers.ftm", 11*N, log["Challenger"])
    choices = log["Choices"]
    nominations(gen, choices, old, fresh)
    credits, visits = screen(folder, seed, choices, log["Discovery"])
    draft, proposed = build_draft(choices, credits, old, fresh)
    assert log["Proposed"] == proposed
    assert draft == history.packet(folder / "draft/teachers.ftm", 11*N, log["Draft"])
    gate = validation(folder, seed, log["Validation"], log["Gate"])
    accepted = proposed if gate["passed"] else 0
    assert log["Accepted"] == accepted
    packet = folder / "teachers.ftm"
    winner = history.packet(packet, 11*N, log["Winner"])
    assert winner == (draft if gate["passed"] else old)
    assert len(set(old)-set(winner)) == len(set(winner)-set(old)) == accepted
    births = Counter(i//N for _, i in winner)
    assert births[gen] == accepted
    # Each preserved inherited slot keeps the exact earlier-generation ID and
    # coefficients. Rejected or retired slots cannot return under a new label.
    report = dict(generation=gen, level=gen-1, **fit, discovery_pairs=12*N,
                  slot_assignments=12*N*K, visited=visits, validation_pairs=8*N,
                  proposed=proposed, accepted=accepted, pruned=accepted,
                  surviving=SLOTS-accepted, teachers=len({i for _, i in winner}),
                  by_birth=[births[i] for i in range(gen+1)], gate=gate,
                  packets={name: log[name] for name in ("Parent", "Challenger", "Draft", "Winner")},
                  packet_bytes=packet.stat().st_size)
    return winner, log["Winner"], report


def main():
    path = Path("lessons/teachers.ftm")
    if not path.is_file():
        path = Path("../../lessons/teachers.ftm")
    old = history.packet(path, N)
    digest = sha256(path.read_bytes()).hexdigest()
    assert len(old) == SLOTS and len({i for _, i in old}) == N
    seen, rows = set(), []
    for gen in range(1, 11):
        old, digest, row = generation(gen, old, digest, seen)
        rows.append(row)
        print(gen, "proposed", row["proposed"], "accepted", row["accepted"],
              "net validation wins", row["gate"]["net"], "births", row["by_birth"], flush=True)
    totals = {k: sum(r[k] for r in rows) for k in (
        "heads", "samples", "self_games", "ladder_games", "discovery_pairs", "slot_assignments",
        "visited", "validation_pairs", "proposed", "accepted", "pruned")}
    totals.update(distinct_heads=len(seen), gates_passed=sum(r["gate"]["passed"] for r in rows),
                  training_games=totals["self_games"]+totals["ladder_games"],
                  final_initial_rules=rows[-1]["by_birth"][0])
    out = dict(generations=rows, totals=totals, slots=SLOTS,
               notes=["Training counts use 192 complete batches per generation with one permanent lane per learner.",
                      "Discovery slots and side assignments were regenerated, checking every challenger against its recipient.",
                      "Credits use the recorded union of visited groups and paired wins. Gate results use the recorded validation wins.",
                      "The logs do not include move traces to replay training, discovery visits or validation decisions.",
                      "By birth counts start with the original packet. Accepted and pruned count rule assignments, not unique people."])
    (BASE / "history.json").write_text(json.dumps(out, indent=2, allow_nan=False)+"\n")
    print(totals)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    main()
