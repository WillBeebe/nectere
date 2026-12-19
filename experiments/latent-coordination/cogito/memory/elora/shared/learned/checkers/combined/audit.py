"""Independent check of the prior, paired checkpoints and immediate replies.

Run from combined/ with Python 3.11+ and assertions enabled. The Go replay
separately checks complete games, including termination after the checkpoint.
"""
import gzip
import json
from collections import Counter
from pathlib import Path


SQUARE = {c: i for i, c in enumerate(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_")}
DARK = [i for i in range(64) if (i // 8 + i % 8) % 2]
START = [0] * 64
NEIGHBORS = {}
JUMPS = {}
for i in DARK:
    START[i] = int(i < 24) - int(i >= 40)
    NEIGHBORS[i] = [j for j in DARK
                    if abs(i // 8 - j // 8) == abs(i % 8 - j % 8) == 1]
for i in DARK:
    JUMPS[i] = [(j, 2*j-i) for j in NEIGHBORS[i] if 2*j-i in NEIGHBORS[j]]


def jumps(board, origin, side):
    """Yield capturable squares, respecting the direction of uncrowned men."""
    for victim, to in JUMPS[origin]:
        if board[victim] * side < 0 and board[to] == 0:
            if board[origin] == 2 * side or (to - origin) * side > 0:
                yield victim


def victims(board, side):
    return {v for i in DARK if board[i] * side > 0 for v in jumps(board, i, side)}


def capture(move):
    return abs(SQUARE[move[0]] - SQUARE[move[1]]) > 9


def play(board, side, move):
    """Apply a complete turn. Return its motif only for a quiet man step."""
    origin, *path = map(SQUARE.__getitem__, move)
    piece = board[origin]
    assert path and piece * side > 0
    taking = capture(move)
    if not taking:
        assert len(path) == 1 and not victims(board, side)
    dest = origin
    for i, to in enumerate(path):
        assert board[to] == 0
        if taking:
            mid = (dest + to) // 2
            assert (mid, to) in JUMPS[dest] and mid in jumps(board, dest, side)
            board[mid] = 0
        else:
            assert to in NEIGHBORS[dest] and (piece == 2*side or (to-dest)*side > 0)
        crown = piece == side and to // 8 in (0, 7)
        assert not crown or i == len(path)-1
        board[dest], board[to] = 0, piece * (1 + crown)
        dest = to
    if taking:
        assert crown or not list(jumps(board, dest, side))
    elif piece == side and not crown:
        # The only neighbor of the origin that changed is now friendly.
        near = [board[j] * side for j in NEIGHBORS[dest]]
        edge = dest % 8 in (0, 7)
        friend = min(2, sum(x > 0 for x in near))
        enemy = min(2, sum(x < 0 for x in near))
        threat = any(board[j] * side < 0 for j in NEIGHBORS[origin])
        return 1000*edge + 100*friend + 10*enemy + threat
    return None


def read_games(path):
    with gzip.open(path, "rt") as fp:
        games = json.load(fp)
    assert [g["Game"] for g in games] == list(range(1000))
    return games


def position(board, side):
    # Pack signed square values with a nonnegative offset.
    return bytes([side+1] + [board[i]+2 for i in DARK])


def prior():
    total, hits, boards = Counter(), Counter(), set()
    for game in read_games("../games32.json.gz"):
        board, side = START.copy(), 1
        moves = game["Moves"]
        for ply, token in enumerate(moves):
            before = position(board, side)
            key = play(board, side, token)
            if key is not None and ply+1 < len(moves):
                boards.add(before)
                total[key] += 1
                hits[key] += capture(moves[ply+1])
            side *= -1
    return total, hits, boards


def arm(folder, name):
    cases = json.loads((folder / f"{name}.json").read_text())["Cases"]
    assert len(cases) == 1000
    games = read_games(folder / f"{name}.json.gz")
    return list(zip(cases, games, strict=True))


def rate(key, total, hits):
    n = total[key]+2
    return (100*(hits[key]+1) + n//2)//n


def pair(case):
    return tuple(opt["Key"] for opt in case["Options"])


def learned():
    votes = {}
    for case in json.loads(Path("trial16/full.json").read_text())["Cases"]:
        if case["Ready"]:
            votes.setdefault(pair(case), set()).add(case["Pick"])
    return {k: next(iter(v)) for k, v in votes.items() if len(v) == 1}


def inspect_options(case, board, side):
    options = case["Options"]
    assert len(options) == 2 and options[0]["Key"] != options[1]["Key"]
    after = []
    for opt in options:
        moved = board.copy()
        key = play(moved, side, opt["Move"])
        assert key is not None and key == opt["Key"]
        targets = victims(moved, -side)
        assert opt["Unsafe"] == bool(targets)
        assert opt["Exposed"] == (SQUARE[opt["Move"][-1]] in targets)
        after.append(moved)
    return after


def check(folder, lessons, total, hits, boards):
    names = ["baseline", "full", "rule", "bit", "exact"]
    names += {"trial16": ["blind"], "trial32": ["cached"],
              "fresh16": ["blind", "cached", "hybrid"]}[folder.name]
    arms = {name: arm(folder, name) for name in names}
    ready = overlap = 0
    hybrid_misses = {}
    unsafe, replies, taken = Counter(), Counter(), Counter()
    for i, (ref, game) in enumerate(arms["baseline"]):
        if not ref["Ready"]:
            for rows in arms.values():
                case, trace = rows[i]
                assert not case["Ready"] and trace == game
            continue
        ready += 1
        ply, base = ref["Ply"], ref["Base"]
        assert base in (0, 1) and ply >= 0
        prefix = game["Moves"][:ply]
        board, side = START.copy(), 1
        for token in prefix:
            play(board, side, token)
            side *= -1
        assert ref["Game"] == i and ref["Side"] == side
        overlap += position(board, side) in boards
        after = inspect_options(ref, board, side)
        for name, rows in arms.items():
            case, trace = rows[i]
            for field in ("Game", "Ready", "Ply", "Base", "Side"):
                assert ref[field] == case[field], (folder, i, name, field)
            pick = case["Pick"]
            assert pick in (0, 1)
            options = case["Options"]
            for opt, original in zip(options, ref["Options"], strict=True):
                for field in ("Move", "Key", "Unsafe", "Exposed"):
                    assert opt[field] == original[field], (folder, i, name, field)
                expected = rate(opt["Key"], total, hits)
                assert opt["Rate"] == expected, (folder, i, name, opt, expected)
            key = pair(case)
            assert case["Hit"] == (name in ("cached", "hybrid") and key in lessons)
            if case["Hit"]:
                assert pick == lessons[key]
            elif name == "cached":
                assert pick == base
            elif name == "hybrid":
                assert pick == hybrid_misses.setdefault(key, pick)
            if name == "baseline":
                assert pick == base
            if name in ("rule", "bit", "exact"):
                field = {"rule": "Rate", "bit": "Exposed", "exact": "Unsafe"}[name]
                assert pick == min((base, 1-base), key=lambda k: options[k][field])
            moves = trace["Moves"]
            assert moves[:ply] == prefix and moves[ply] == options[pick]["Move"]
            if pick == base:
                assert trace == game
            unsafe[name] += options[pick]["Unsafe"]
            if ply+1 < len(moves):
                reply = moves[ply+1]
                play(after[pick].copy(), -side, reply)
                assert capture(reply) == options[pick]["Unsafe"]
                replies[name] += 1
                taken[name] += capture(reply)
    print(f"{folder}: {ready} matched choices, {overlap} boards also used for prior")
    for name in names:
        print(f"  {name}: {unsafe[name]}/{ready} unsafe, {taken[name]}/{replies[name]} replies captured")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Enable assertions for verification")
    history = prior()
    print(f"Prior from {sum(history[0].values())} observed replies, "
          f"{sum(history[1].values())} captures, {len(history[0])} motifs")
    lessons = learned()
    total, hits, _ = history
    assert json.loads(Path("memory/counts.json").read_text()) == {
        str(k): (n << 32) + hits[k] for k, n in total.items()}
    assert json.loads(Path("memory/lessons.json").read_text()) == {
        str(1 + a*2048 + b): v+1 for (a, b), v in lessons.items()}
    for cohort in ("trial16", "trial32", "fresh16"):
        check(Path(cohort), lessons, *history)
