"""Recompute historical searches, then verify sampled policy calls and debits."""
import hashlib
import json
import math
from pathlib import Path
import random

import chess
import engine
import model


SEED = 592017
PRIMARY = 449
FRESH = 577
POLICIES = ("learned", "cost", "carry")


def check(ok, message):
    if not ok:
        raise ValueError(message)


def rows(path):
    with open(path) as src:
        for line in src:
            yield json.loads(line)


def positions(g):
    b = chess.Board()
    turn = 0
    for ply, uci in enumerate(g["moves"].split()):
        if ply >= 6 and b.turn == g["white"]:
            t = g["trace"][turn]
            check(uci == t[0], "recorded move differs from game")
            yield turn, b, t
            turn += 1
        b.push_uci(uci)


def verify_result(result, t, where):
    check(result == (t[0], t[2], t[10], t[1], t[9]), f"search mismatch at {where}")


def historical(proc):
    rng = random.Random(SEED)
    out = {}
    for arm, source, limit in (("uniform", "../games.jsonl", 32768),
                               ("always_deep", "../controls.jsonl", 106496)):
        group = [g for g in rows(source) if g["arm"] == arm]
        check(len(group) == 256, f"missing historical games for {arm}")
        checked = []
        for white in (True, False):
            for g in rng.sample([g for g in group if g["white"] == white], 16):
                i = rng.randrange(len(g["trace"]))
                j, b, t = next(pos for pos in positions(g) if pos[0] == i)
                where = (arm, g["opening"], white, j)
                check(t[3] == limit, f"unexpected fixed cap at {where}")
                result, _ = engine.search(proc, b, limit)
                verify_result(result, t, where)
                checked.append(dict(opening=g["opening"], white=white, turn=j+1))
        out[arm] = dict(turns=len(checked), sample=checked)
    return out


def inputs():
    def placements(path, count):
        lines = json.loads(Path(path).read_text())[:count]
        boards = set()
        for line in lines:
            b = chess.Board()
            for move in line.split():
                b.push_uci(move)
            check(b.ply() == 6, "bad opening length")
            boards.add(b.board_fen())
        check(len(boards) == count, f"incomplete or duplicate boards in {path}")
        return boards

    original = placements("../../openings.json", 192)
    primary = placements("../openings.json", 128)
    fresh = placements("openings.json", 128)
    check(len(original | primary | fresh) == 448, "overlapping opening boards")
    training = list(rows("../train.jsonl"))
    check(len(training) == 6140 and {g["opening"] for g in training} == set(range(192)),
          "unexpected training split")
    train_boards = {g["fen"].split()[0] for g in training}
    check(not train_boards & (primary | fresh), "evaluation opening used as training position")
    metadata = json.loads(Path("training.json").read_text())
    for path, field in [("samples.jsonl", "input_sha256"), ("router/teachers.ftm", "packet_sha256")]:
        check(hashlib.sha256(Path(path).read_bytes()).hexdigest() == metadata[field], f"changed {path}")
    n = 0
    for sample in rows("samples.jsonl"):
        index = sample["position"]
        check(0 <= index < len(training) and training[index]["opening"] == sample["opening"],
              f"training split mismatch for position {index}")
        n += 1
    check(n == metadata["fit"]["rows"] + metadata["calibration"]["rows"], "sample count mismatch")
    return dict(training_positions=len(training), training_samples=n, training_openings=len(original),
                primary_openings=len(primary), fresh_openings=len(fresh), shared_start_boards=0,
                packet_sha256=metadata["packet_sha256"], input_sha256=metadata["input_sha256"])


def replay(proc, g, frozen):
    import play
    arm, idx, white = g["arm"], g["opening"], g["white"]
    balance = turns = calls = stops = 0
    for turn, board, trace in positions(g):
        where = (arm, idx, white, turn)
        available = min(196608, 32768 + balance)
        check(available == trace[3], f"balance mismatch at {where}")
        decisions = g["decisions"][turn]
        used = 0

        def verify(history):
            nonlocal used, stops
            check(used < len(decisions), f"missing decision at {where}")
            d, nodes, cost, gain, p, go = decisions[used]
            used += 1
            last = history[-1]
            check((d, nodes) == (last.depth, last.nodes), f"pass mismatch at {where}")
            pred = model.predict(frozen, engine.features(board, history))
            check(all(math.isclose(a, b, rel_tol=1e-12, abs_tol=1e-12)
                      for a, b in zip(pred, (cost, gain, p), strict=True)),
                  f"prediction mismatch at {where}")
            check(type(go) is bool and go == play.decide(arm, available, history, *pred),
                  f"policy mismatch at {where}")
            stops += int(not go)
            return go

        result, passes = engine.search(proc, board, available, None if arm == "carry" else verify)
        check(used == len(decisions), f"extra calls at {where}")
        verify_result(result, trace, where)
        first = passes[min(2, len(passes)-1)] if passes else result
        check(trace[5:8] == [first.move, first.depth, first.score], f"first pass mismatch at {where}")
        balance = available - result.nodes
        calls += used
        turns += 1
        if turns == 12:
            break
    check(turns == 12, f"short game {arm} {idx} {white}")
    return dict(arm=arm, opening=idx, white=white, turns=turns, decisions=calls, stops=stops)


def banked(proc, frozen):
    rng = random.Random(SEED+1)
    groups = {(a, color): [] for a in POLICIES for color in (True, False)}
    keys = set()
    for g in rows("games.jsonl"):
        key = g["arm"], g["opening"], g["white"]
        check(PRIMARY <= key[1] < FRESH and key not in keys, f"unexpected game {key}")
        keys.add(key)
        if len(g["trace"]) >= 12:
            groups[key[0], key[2]].append(g)
    check(len(keys) == 768, "incomplete match set")
    samples = [replay(proc, g, frozen) for group in groups.values() for g in rng.sample(group, 4)]
    return dict(games=len(samples), turns=sum(s["turns"] for s in samples),
                decisions=sum(s["decisions"] for s in samples), stops=sum(s["stops"] for s in samples),
                sample=samples)


def main():
    report = dict(seed=SEED, inputs=inputs())
    with engine.begin() as proc:
        report["historical"] = historical(proc)
        report["banked"] = banked(proc, model.load())
        proc.stdin.close()
        check(proc.wait() == 0, "unexpected engine termination")
    Path("audit.json").write_text(json.dumps(report, indent=2) + "\n")
    print("Matched 64 historical turns.")
    print({k: v for k, v in report["banked"].items() if k != "sample"})


if __name__ == "__main__":
    main()
