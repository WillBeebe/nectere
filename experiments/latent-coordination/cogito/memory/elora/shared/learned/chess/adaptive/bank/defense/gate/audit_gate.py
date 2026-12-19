"""Check every routing ledger and repeat one eligible decision per game."""
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
import random
from unittest.mock import patch

import common
import learner


SEED = 714295
TOTAL = 1682997
ARMS = ("gate", "random")


def check(condition, message):
    if not condition:
        raise ValueError(message)


def inputs():
    metadata = json.loads(Path("training.json").read_text())
    for name, key in [("gate/teachers.ftm", "packet_sha256"), ("labels.jsonl", "input_sha256")]:
        check(hashlib.sha256(Path(name).read_bytes()).hexdigest() == metadata[key],
              f"Unexpected digest for {name}")
    counts = Counter()
    for row in common.records("labels.jsonl"):
        i = row["opening"]
        check(type(i) is int and 193 <= i <= 448, "Training label outside training split")
        counts["fit" if i < 401 else "calibration"] += 1
    for key in ("fit", "calibration"):
        check(0 < counts[key] == metadata[key]["rows"], f"Incorrect {key} row count")

    # Verify distinct boards even if different sequences lead to the same placement.
    lines = {}
    boards = set()
    for start, size, path in [(193, 256, "../../../../panel.json"),
                              (449, 128, "../../../openings.json"),
                              (577, 128, "../../openings.json"),
                              (705, 128, "../openings.json"),
                              (833, 128, "openings.json")]:
        panel = json.loads(Path(path).read_text())
        check(len(panel) == size, f"Wrong number of openings in {path}")
        for i, line in enumerate(panel, start):
            b = common.board(line)
            check(b.ply() == 6 and b.board_fen() not in boards, f"Duplicate or bad opening {i}")
            lines[i] = line.split()
            boards.add(b.board_fen())
    return lines, dict(rows=counts, training_ids=[193, 400], calibration_ids=[401, 448],
                       test_ids=[449, 960], distinct_starting_boards=len(boards),
                       packet_sha256=metadata["packet_sha256"], input_sha256=metadata["input_sha256"])


def target(i, spent, cap, score, prediction):
    """Independent reconstruction of the two possible soft targets."""
    if i < 42:
        return cap
    scale = 1.
    if prediction is not None:
        check(len(prediction) == 3 and all(0 <= v <= 1 for v in prediction), "Bad defender output")
        gain, harm, points = prediction
        if points >= .8 and score > 100 and i < 55:
            return cap
        if gain - harm >= .02:
            scale = 2.25
        elif gain - harm >= .007:
            scale = 1.55
        elif gain <= harm or points < .025 or points > .975:
            scale = .68
    left = max(0, TOTAL - spent - 256*(253-i))
    return min(cap, round((256 + left/max(34, 152-i))*2.15*scale))


def admission(soft, steps, depth, total, waste, score, cap):
    completed = total - waste
    last = depth >= 3 and depth < 14 and abs(score) <= 29000 and completed < cap
    check(len(steps) == max(0, depth-3) + int(last), "Missing or extra iteration decisions")
    used = 0
    for d, (at, n, cost, gain, p, go) in enumerate(steps, 3):
        check(at == d and used < n <= completed and (n == completed) == (d == depth),
              "Bad decision depth or cumulative cost")
        check(math.isfinite(cost) and cost > 0 and -1 <= gain <= 1 and 0 <= p <= 1,
              "Invalid iteration forecast")
        base = 1.1 if gain >= .0145 else 1.28 if gain >= .004 else 2.35 if gain < 0 or p < .03 else 1.65
        margin = 1 + (base-1)*(1-.8*max(0., (soft-65536)/131072))
        check(go is (soft-n >= margin*cost) and go is (d < depth or waste > 0),
              "Pass approval inconsistent with forecast or final depth")
        used = n


def sample(routes, g, i, spent, bank, moves, t, steps, info, route):
    arm, idx, white = g["arm"], g["opening"], g["white"]
    # Keep the full move stack. Position repetition is an input to the gate.
    board = common.board(" ".join(moves[:6 + 2*i + int(not white)]))
    check(board.turn == white, "Replay color mismatch")
    # Instrument actual forward calls, including any whose output would be discarded.
    with patch.object(common.guard, "_outputs", wraps=common.guard._outputs) as inference:
        trace, calls, details, choice = routes.turn(arm, idx, white, board, i, spent, bank)
    check(inference.call_count == int(route[1]), "Defender invocation count disagrees with gate")
    check(trace[:4] == t[:4] and trace[5:] == t[5:], "Search reply changed on replay")
    check(json.loads(json.dumps([calls, details, choice])) == [steps, info, route],
          "Forecast or route changed on replay")


def verify(g, params, routes):
    arm, idx, white = g["arm"], g["opening"], g["white"]
    records = list(zip(g["trace"], g["decisions"], g["guard"], g["routing"], strict=True))
    moves = g["moves"].split()
    check(len(records) == len(moves[6+int(not white)::2]) <= 253, "Trace length mismatch")
    eligible = [i for i, (_, steps, _, _) in enumerate(records) if i >= 42 and steps]
    rng = random.Random(SEED + 2*idx + white)
    chosen = rng.choice(eligible) if eligible else None
    stats = Counter(games=1, decisions=len(records), games_without_route=int(not eligible))
    spent = bank = 0
    for i, (t, steps, info, route) in enumerate(records):
        cap = min(196608, bank + 32768, TOTAL-spent-256*(252-i))
        n, depth, waste = t[1], t[2], t[9]
        check(t[3] == cap and 0 <= waste <= n <= cap and cap >= bank and 0 <= depth <= 14,
              f"Bad budget at decision {i+1}")
        check(t[0] == moves[6+2*i+int(not white)], "Trace move differs from game")
        check(bool(steps) == bool(info), "Unexpected or missing scheduling metadata")
        if i < 42 or not steps:
            check(route == [] and info == ([cap, None] if steps else []),
                  "Routing before switch or without completed probe")
            soft = cap
        else:
            score, awake, soft, prediction = route
            check(math.isfinite(score), "Invalid route score")
            if arm == "gate":
                expected = score >= params["threshold"]
            else:
                expected_score = random.Random(170242 + idx*1024 + int(white)*512 + i).random()
                check(score == expected_score, "Random route score mismatch")
                expected = score < params["fraction"]
            check(awake is expected and awake == (prediction is not None), "Wrong defender state")
            check(info == [soft, prediction] and soft == target(i, spent, cap, t[7], prediction),
                  "Wrong route target")
            stats["eligible"] += 1
            stats["awake" if awake else "asleep"] += 1
            stats["target_changed"] += int(soft != target(i, spent, cap, t[7], None))
            if i == chosen:
                sample(routes, g, i, spent, bank, moves, t, steps, info, route)
                stats["sampled"] += 1
                stats["sampled_awake" if awake else "sampled_asleep"] += 1
        admission(soft, steps, depth, n, waste, t[10], cap)
        stats["pass_checks"] += len(steps)
        spent += n
        bank = cap - n
    check(spent <= TOTAL, "Game cap exceeded")
    stats["nodes"] = spent
    return stats


def main():
    import routes

    lines, data = inputs()
    params = json.loads(Path("config.json").read_text())
    check(math.isfinite(params["threshold"]) and 0 <= params["fraction"] <= 1, "Bad gate config")
    stats = {a: Counter() for a in ARMS}
    seen = set()
    routes.start(*common.weights(), learner.load(), params)
    try:
        for name, ids in [("games.jsonl", range(449, 833)), ("holdout.jsonl", range(833, 961))]:
            for game in common.records(name):
                arm, idx, white = key = game["arm"], game["opening"], game["white"]
                if arm not in ARMS:
                    continue
                check(idx in ids and type(white) is bool and key not in seen, f"Unexpected key {key}")
                check(game["moves"].split()[:6] == lines[idx], f"Wrong opening at {key}")
                seen.add(key)
                try:
                    stats[arm].update(verify(game, params, routes))
                except (ValueError, IndexError, TypeError) as e:
                    raise ValueError(f"{key}: {e}") from e
    finally:
        common.play.proc.stdin.close()
        common.play.proc.wait()
        common.play.sf.quit()
    check(len(seen) == 2048, "Missing games")
    report = dict(seed=SEED, inputs=data, arms=stats, scope="All ledger, route and pass rules. "
                  "One full inference and move replay for every game with an eligible turn.")
    Path("audit.json").write_text(json.dumps(report, indent=2, sort_keys=True)+"\n")
    print(stats)


if __name__ == "__main__":
    main()
