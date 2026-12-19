"""Audit the ten saved generations and their matched cold control, from cwd."""
from collections import Counter
from hashlib import sha256
from pathlib import Path
from statistics import median
import gzip
import json
import math
import struct

BASE = Path("lineage")
N, K, KEEP, FIELDS = 1000, 24, 24, 21


def read(path):
    data = path.read_bytes()
    return json.loads(gzip.decompress(data) if path.suffix == ".gz" else data)


def decode_page(page, first, n):
    """Read only this experiment's FGI2 pages with consecutive ticks and confidence 1."""
    count, tick, key, word, confidence = struct.unpack_from(">IQQQd", page)
    assert (count, tick, confidence) == (n, first, 1.0)
    bits = int.from_bytes(page[36:], "big")
    left = 8*(len(page)-36)
    windows = [(0, 0), (0, 0)]

    def take(size):
        nonlocal left
        left -= size
        assert left >= 0
        return (bits >> left) & ((1 << size)-1)

    def change(column):
        if not take(1):
            return 0
        if take(1):
            lead, width = take(6), take(6)+1
            assert lead+width <= 64
            windows[column] = width, 64-lead-width
        width, tail = windows[column]
        value = take(width)
        assert value
        return value << tail

    yield key, word
    for i in range(1, n):
        assert take(63 if i == 1 else 1) == int(i == 1)
        key ^= change(0)
        word ^= change(1)
        assert take(1) == 0
        yield key, word
    assert left < 8 and bits & ((1 << left)-1) == 0


def packet(path, stride, expected_hash=None):
    data = path.read_bytes()
    if expected_hash is not None:
        assert sha256(data).hexdigest() == expected_hash, path
    assert struct.unpack_from(">4sI", data) == (b"FTG2", len(data)-104), path
    assert data[8:40] == sha256(b"fari/timeline/1\0teachers").digest()
    assert data[40:72] == bytes(32) and data[-32:] == sha256(data[:-32]).digest()
    idx = data[88:-32]
    tag, n, size, pages = struct.unpack_from("<4sIII", idx)
    assert tag == b"FGI2" and size == 32 and pages == (n+31)//32
    assert struct.unpack_from("<QQ", data, 72) == (1, n) and n % FIELDS == 0
    base = 16+8*n
    offsets = struct.unpack_from(f"<{pages+1}I", idx, base)
    assert offsets[0] == base+4*(pages+1) and offsets[-1] == len(idx)
    events = []
    for i in range(pages):
        body = idx[offsets[i]:offsets[i+1]]
        events.extend(decode_page(body, i*size+1, min(size, n-i*size)))
    keys = [key for key, _ in events]
    assert len(set(keys)) == n and sorted(keys) == keys
    expected = sorted(((key * 0x9E3779B97F4A7C15 >> 32) & 0xffffffff, j)
                      for j, key in enumerate(keys))
    assert list(struct.iter_unpack("<II", idx[16:base])) == expected
    rules = {}
    for i in range(0, n, FIELDS):
        key = keys[i]
        assert (key-1) % FIELDS == 0
        assert keys[i:i+FIELDS] == list(range(key, key+FIELDS))
        group, teacher = divmod((key-1)//FIELDS, stride)
        assert 0 <= group < K
        words = [v for _, v in events[i:i+FIELDS]]
        assert all(1 <= v <= 65535 for v in words)
        rules[group, teacher] = tuple((v-32768)/8192 for v in words)
    return rules


def check_heads(path, digest, seen):
    assert sha256(path.read_bytes()).hexdigest() == digest, path
    heads = read(path)
    assert len(heads) == N
    for i, h in enumerate(heads):
        assert len(h["In"]) == len(h["Out"]) == 12 and len(h["Linear"]) == 20
        assert all(len(row) == 20 for row in h["In"])
        values = h["Linear"] + h["Out"] + [x for row in h["In"] for x in row]
        assert all(map(math.isfinite, values))
        token = sha256(struct.pack("<272d", *values)).digest()
        assert token not in seen, (path, i, "duplicate head")
        seen.add(token)


def check_batches(rows, arms_seeds, has_lessons, exploring):
    assert [(r["Arm"], r["Seed"]) for r in rows] == arms_seeds
    for r in rows:
        assert all(type(r[k]) is int and r[k] >= 0 for k in (
            "Wins", "Losses", "Stops", "Plies", "Samples", "Hits", "Eligible", "Accept", "Switch"))
        assert r["Wins"]+r["Losses"]+r["Stops"] == N
        assert 0 <= r["Switch"] <= r["Plies"] <= 500*N
        assert r["Samples"] <= r["Eligible"] <= r["Plies"] and (r["Samples"] > 0) == exploring
        assert r["Hits"] == (r["Eligible"] if has_lessons else 0)
        assert r["Accept"] <= r["Hits"] and math.isfinite(r["MS"]) and r["MS"] > 0


def diagnostic(rows):
    wins = sum(r["Wins"] for r in rows)
    return dict(games=N*len(rows), wins=wins, win_pct=round(100*wins/(N*len(rows)), 3),
                losses=sum(r["Losses"] for r in rows), stops=sum(r["Stops"] for r in rows),
                changed=sum(r["Accept"] for r in rows), eligible=sum(r["Eligible"] for r in rows),
                median_ms=round(median(r["MS"] for r in rows), 3))


def check_selection(folder, gen, log, inherited):
    report = read(folder / "selection.json.gz")
    assert report["Gen"] == gen and len(report["Rules"]) == K
    for part, panel in enumerate(("PanelA", "PanelB")):
        counts = report[panel]
        assert len(counts) == K and all(type(x) is int and x > 0 for x in counts)
        block = log["Validation"][part*3:part*3+3]
        assert sum(counts) == sum(r["Samples"] for r in block)
    old, selected = {}, {}
    new = Counter()
    for k, offers in enumerate(report["Rules"]):
        assert len(offers) >= KEEP
        assert len({rule["ID"] for rule in offers}) == len(offers)
        # The files retain mean A/B rewards, not the individual probe labels.
        def rank(rule):
            a, b = rule["A"], rule["B"]
            q = 0.5*(a+b)-0.25*abs(a-b)
            assert math.isfinite(q) and rule["Quality"] == q, (folder, k, rule["ID"])
            return -q, rule["ID"]
        assert offers == sorted(offers, key=rank), (folder, k, "ranking")
        for j, r in enumerate(offers):
            who, coef = r["ID"], tuple(r["Coef"])
            assert type(who) is int and 0 <= who < (gen+1)*N
            assert len(coef) == FIELDS and all(abs(x) < 4 and (x*8192) % 1 == 0 for x in coef)
            assert r["Retain"] is (j < KEEP)
            if who < gen*N:
                old[k, who] = coef
            else:
                new[who] += 1
            if j < KEEP:
                selected[k, who] = coef
    # The complete inherited set must match the previous wire packet, including
    # coefficients. This disallows retired assignments returning under an old ID.
    assert old == inherited, (folder, "inherited assignments")
    assert new == Counter({gen*N+i: 2 for i in range(N)})
    assert report["Offered"] == 2*N
    path = folder / "teachers.ftm"
    assert selected == packet(path, N*11, log["Packet"]), (folder, "retained packet")
    births = Counter(who//N for _, who in selected)
    assert log["ByBirth"] == report["ByBirth"] == [births[i] for i in range(11)]
    survived = len(set(selected) & set(old))
    for key, n in (("Inherited", len(old)), ("Survived", survived),
                   ("Pruned", len(old)-survived), ("Added", births[gen])):
        assert log[key] == report[key] == n, (folder, key)
    detail = dict(inherited=len(old), survived=survived, pruned=len(old)-survived,
                  offered=2*N, added=births[gen], rejected=2*N-births[gen],
                  retained=len(selected), teachers=len({who for _, who in selected}),
                  by_birth=[births[i] for i in range(gen+1)],
                  by_age=[births[gen-i] for i in range(gen+1)], bytes=path.stat().st_size,
                  sha256=log["Packet"])
    return selected, detail


def check_generation(gen, inherited, seen, cold=False):
    folder = BASE / ("cold" if cold else f"g{gen:02d}")
    log = read(folder / "summary.json")
    assert (log["Gen"], log["Level"]) == (gen, gen-1)
    check_heads(folder / "heads.json.gz", log["Checkpoint"], seen)
    start = 500000+gen*1000
    train = log["Training"]
    check_batches(train, [("self" if j <= 16 else "ladder", start+j)
                          for j in range(1, 25)], not cold, True)
    samples = log["Samples"]
    assert len(samples) == N and all(type(x) is int and x > 0 for x in samples)
    assert sum(samples) == sum(r["Samples"] for r in train)
    out = dict(generation=gen, level=gen-1, heads=N, checkpoint=log["Checkpoint"],
               self_games=16*N, ladder_games=8*N, samples=sum(samples),
               min_samples=min(samples), max_samples=max(samples),
               training_seed_range=[start+1, start+24])
    if cold:
        assert not log["Validation"] and not log["Diagnostic"] and not log["Packet"]
        assert not any(log[k] for k in ("Inherited", "Pruned", "Survived", "Added"))
        assert log["ByBirth"] == [0]*11
        return None, out
    validate = log["Validation"]
    check_batches(validate, [("probe", start+d+j) for d in (101, 111) for j in range(3)],
                  False, True)
    assert all(r["Samples"] == r["Eligible"] for r in validate)
    rows = log["Diagnostic"]
    check_batches(rows, [(arm, start+j) for j in (201, 202) for arm in ("fixed", "ladder")],
                  True, False)
    selected, lessons = check_selection(folder, gen, log, inherited)
    out.update(probe_games=len(validate)*N, probe_samples=sum(r["Samples"] for r in validate),
               diagnostic_seeds=[start+201, start+202], fixed=diagnostic(rows[::2]),
               ladder=diagnostic(rows[1::2]), lessons=lessons)
    return selected, out


def main():
    baseline = Path("lessons/teachers.ftm")
    if not baseline.exists():
        baseline = Path("../lessons/teachers.ftm")
    inherited = packet(baseline, N)
    assert len(inherited) == 1470 and len({i for _, i in inherited}) == N
    seen, history = set(), []
    for gen in range(1, 11):
        inherited, row = check_generation(gen, inherited, seen)
        history.append(row)
        lessons = row["lessons"]
        print(gen, "fixed", row["fixed"]["win_pct"], "ladder", row["ladder"]["win_pct"],
              "survived", lessons["survived"], "new", lessons["added"], "pruned", lessons["pruned"])
    assert len(seen) == 10*N
    _, cold = check_generation(10, None, seen, cold=True)
    assert len(seen) == 11*N
    totals = {k: sum(row[k] for row in history) for k in
              ("heads", "self_games", "ladder_games", "samples", "probe_games", "probe_samples")}
    totals.update({k: sum(row["lessons"][k] for row in history)
                   for k in ("offered", "added", "rejected", "pruned")})
    assert 1470+totals["added"]-totals["pruned"] == K*KEEP
    out = dict(generations=history, cold=cold, totals=totals, distinct_heads_including_cold=len(seen),
               initial_packet=sha256(baseline.read_bytes()).hexdigest(),
               notes=["Totals exclude the separate cold control, which reuses generation 10 seeds.",
                      "Each by_age array starts with new rules. Each by_birth array starts at generation zero.",
                      "Selection ranks use saved A and B scores. Every retained coefficient matches its FARI packet.",
                      "Diagnostics use batch counts. The fixed and ladder games share seeds, and stops count as zero wins."])
    (BASE / "history.json").write_text(json.dumps(out, indent=2, allow_nan=False)+"\n")
    print(totals, "distinct heads including cold", len(seen))


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    main()
