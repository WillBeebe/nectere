"""Rebuild the portable game viewer with PLAYER and WIRE set as for league.py."""
import json
from pathlib import Path
import chess
import league


def replay(row):
    board = chess.Board()
    san = []
    for move in row["moves"].split():
        m = chess.Move.from_uci(move)
        assert m in board.legal_moves
        san.append(board.san(m))
        board.push(m)
    return dict(m=row["moves"], s=" ".join(san), r=row["result"],
                t=row["termination"], n=row["nodes"], c=row["changed"])


def first_change(search, learned, white, memory):
    board = chess.Board()
    for ply, (a, b) in enumerate(zip(search["m"].split(), learned["m"].split())):
        if a == b:
            board.push_uci(a)
            continue
        # Only label a difference when it was our policy that changed the game.
        if board.turn != white:
            return None
        scores, _ = league.options(board)
        best = max(scores.values())
        local = min((m for m, s in scores.items() if s == best), key=str)
        candidates = [m for m, s in scores.items() if s >= best - 24]
        advice = {m: memory.get(league.key(board, m), 0) for m in candidates}
        picked = min(candidates, key=lambda m: (-scores[m]-advice[m], -scores[m], str(m)))
        assert str(local) == a and str(picked) == b
        return dict(ply=ply, fen=board.board_fen(),
                    actions=[[board.san(m), scores[m], advice[m]] for m in (local, picked)])
    return None


def main():
    games = json.loads(Path("eval.json").read_text())
    memory = league.read_packet()
    league.start(memory)
    pairs = {}
    for g in games:
        key = f"{g['opponent']}-{g['opening']}-{'w' if g['white'] else 'b'}"
        pairs.setdefault(key, {})[g["arm"]] = replay(g)
    assert len(pairs) == 1536
    showcase = []
    for name, p in pairs.items():
        p["fork"] = first_change(p["search"], p["taught"], name.endswith("-w"), memory)
        if p["fork"] and name.startswith("sf1024-") and p["taught"]["r"] == 1 and p["search"]["r"] == -1:
            showcase.append(name)
    league.player.stdin.close()
    league.player.wait()
    # One illustrative game. All paired games, including failures, stay selectable.
    initial = sorted(showcase, key=lambda key: len(pairs[key]["taught"]["s"]))[len(showcase)//2]
    data = json.dumps({"games": pairs, "initial": initial}, separators=(",", ":"))
    html = Path("viewer.template.html").read_text()
    assert html.count("__GAMES__") == 1 and "</script" not in data
    Path("replay.html").write_text(html.replace("__GAMES__", data))
    print(initial, pairs[initial]["fork"], "different first moves", sum(bool(p["fork"]) for p in pairs.values()))


if __name__ == "__main__":
    main()
