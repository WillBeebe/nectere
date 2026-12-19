"""Independently replay defensive schedules and compare paired games by opening."""
import argparse
from collections import Counter
import io
import json
import math
from pathlib import Path
from statistics import mean, median
import sys

import chess
import chess.pgn

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import score as bank
from score_matches import COLORS, LIMIT, check, endpoint, interval, legal

FIRST, SPLIT, END = 449, 577, 705
CREDIT, BANK_LIMIT, GAME_LIMIT = 32768, 196608, 1682997
MAX_TURNS = (LIMIT - 6) // 2
HISTORICAL = ("strict", "learned")
CATEGORIES = ("win", "draw", "loss", "stop")


def replay(game, line):
    moves, trace, decisions = game["moves"].split(), game["trace"], game["decisions"]
    check(moves[:6] == line.split() and 6 <= len(moves) <= LIMIT, "invalid opening or length")
    check(len(trace) == len(decisions), "trace and decision counts differ")
    board = chess.Board()
    turn = balance = spent = issued = 0
    for ply, uci in enumerate(moves):
        check(endpoint(board)[0] is None, f"move after termination on ply {ply+1}")
        move = legal(board, uci)
        if ply >= 6 and board.turn == game["white"]:
            check(turn < len(trace), f"missing decision at turn {turn+1}")
            reserve = 256 * (MAX_TURNS - 1 - turn)
            available = min(BANK_LIMIT, balance + CREDIT, GAME_LIMIT - spent - reserve)
            grant = available - balance
            check(0 <= grant <= CREDIT, "invalid grant")
            issued += grant
            t = trace[turn]
            balance = bank.check_turn(board, uci, game["arm"], t, decisions[turn], 0, available)
            spent += t[1]
            check(issued == spent + balance <= GAME_LIMIT - reserve, "credit imbalance")
            turn += 1
        board.push(move)
    check(turn == len(trace), "extra decisions")
    reason, winner = endpoint(board)
    check(reason and reason == game["termination"], "incorrect game termination")
    result = 0 if winner is None else (1 if winner == game["white"] else -1)
    check(type(game["result"]) is int and result == game["result"], "incorrect game result")

    record = chess.pgn.Game.from_board(board)
    ours, rival = game["arm"], "Stockfish 1024 nodes"
    tag = "*" if reason == "CAP" else ("1/2-1/2" if winner is None else "1-0" if winner else "0-1")
    record.headers.update(Event="Defensive scheduling", Round=str(game["opening"]), Termination=reason,
                          White=ours if game["white"] else rival, Black=rival if game["white"] else ours,
                          Result=tag)
    pgn = str(record)
    parsed = chess.pgn.read_game(io.StringIO(pgn))
    check(parsed and not parsed.errors and parsed.headers == record.headers
          and list(parsed.mainline_moves()) == board.move_stack, "PGN round trip failed")
    return pgn, len(moves)


def category(g):
    if g["termination"] == "CAP":
        return "stop"
    return {1: "win", 0: "draw", -1: "loss"}[g["result"]]


def summarize(rows):
    turns = [t for g in rows for t in g["trace"]]
    times = sorted(t[4]/1000 for t in turns)
    depths = [t[2] for t in turns]
    nodes = sum(t[1] for t in turns)
    waste = sum(t[9] for t in turns)
    per_game = [sum(t[1] for t in g["trace"]) for g in rows]
    counts = Counter(map(category, rows))
    offered = sum(len(group) for g in rows for group in g["decisions"])
    attempts = sum(step[-1] for g in rows for group in g["decisions"] for step in group)
    interrupted = sum(bool(group) and t[9] > 0 for g in rows
                      for t, group in zip(g["trace"], g["decisions"]))
    return dict(games=len(rows), wins=counts["win"], draws=counts["draw"], losses=counts["loss"],
                stops=counts["stop"], points=counts["win"] + (counts["draw"]+counts["stop"])/2,
                endings=dict(Counter(g["termination"] for g in rows)),
                win_rate=interval([int(g["result"] == 1) for g in rows]),
                draw_rate=interval([int(category(g) == "draw") for g in rows]),
                score=interval([(1+g["result"])/2 for g in rows]),
                decisions=len(turns), nodes=nodes, mean_nodes=round(nodes/len(turns), 2),
                max_game_nodes=max(per_game), waste_nodes=waste,
                waste_pct=round(100*waste/max(nodes, 1), 3),
                above_credit_turns=sum(t[1] > CREDIT for t in turns),
                mean_depth=round(mean(depths), 3), depth_10_plus=sum(d >= 10 for d in depths),
                predictions=offered, attempted=attempts, interrupted=interrupted,
                stopped=offered-attempts, completed=attempts-interrupted,
                elapsed_mean_ms=round(mean(times), 5), elapsed_p50_ms=round(median(times), 5),
                elapsed_p95_ms=round(times[math.ceil(.95*len(times))-1], 5))


def compare(rows, baseline):
    pairs = list(zip(rows, baseline, strict=True))
    transitions = {a: dict.fromkeys(CATEGORIES, 0) for a in CATEGORIES}
    for g, b in pairs:
        transitions[category(b)][category(g)] += 1
    def delta(function):
        return interval([function(g)-function(b) for g, b in pairs])
    return dict(win_delta_pp=delta(lambda g: int(g["result"] == 1)),
                draw_delta_pp=delta(lambda g: int(category(g) == "draw")),
                score_delta_pp=delta(lambda g: (1+g["result"])/2),
                retained_wins=transitions["win"]["win"],
                wins_lost=sum(transitions["win"].values())-transitions["win"]["win"],
                gained_wins=sum(g["result"] == 1 and b["result"] != 1 for g, b in pairs),
                losses_to_draws=transitions["loss"]["draw"],
                draws_to_losses=transitions["draw"]["loss"],
                transitions=transitions)


def recovery(rows, strict, learned):
    # Only prior draws that became outright losses belong to the recovery cohort.
    lost = [g for g, s, l in zip(rows, strict, learned, strict=True)
            if category(l) == "draw" and category(s) == "loss"]
    counts = Counter(map(category, lost))
    return dict(prior_lost_draws=len(lost), restored_draws=counts["draw"],
                upgraded_to_win=counts["win"], still_lost=counts["loss"], stops=counts["stop"],
                games=[dict(opening=g["opening"], white=g["white"], outcome=category(g)) for g in lost])


def report(games, ids, live):
    arms = [*live, *HISTORICAL]
    data = {a: [games[a, i, w] for i in ids for w in COLORS] for a in arms}
    pairs = {f"{a}_minus_{b}": compare(data[a], data[b]) for a in live for b in arms if a != b}
    restored = {a: recovery(data[a], data["strict"], data["learned"]) for a in live}
    return dict(first_opening=ids[0], last_opening=ids[-1], openings=len(ids),
                arms={a: summarize(data[a]) for a in arms}, paired=pairs, recovered=restored)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arms", nargs="+", default=["guard", "pace"])
    parser.add_argument("--input", type=Path, default=Path("games.jsonl"))
    parser.add_argument("--scores", type=Path, default=Path("scores.json"))
    parser.add_argument("--pgn", type=Path, default=Path("games.pgn"))
    args = parser.parse_args()
    check(len(set(args.arms)) == len(args.arms)
          and not set(args.arms).intersection((*HISTORICAL, *bank.FIXED, "carry")), "invalid live arms")
    lines, seen = [], set()
    for src in (Path("../../openings.json"), Path("../openings.json")):
        panel = json.loads(src.read_text())
        check(len(panel) == 128, "incomplete opening panel")
        for line in panel:
            b = chess.Board()
            for uci in line.split():
                b.push(legal(b, uci))
            check(b.ply() == 6 and b.board_fen() not in seen, "bad or repeated opening")
            seen.add(b.board_fen())
        lines.extend(panel)

    games, records = {}, []
    plies = old_plies = 0
    sources = [(args.input, None)]
    for stem, path in (("strict", "strict"), ("learned", "games")):
        sources.append((Path("..")/(path+".jsonl"), stem))
        sources.append((Path("..")/("fresh_strict.jsonl" if stem == "strict" else "fresh.jsonl"), stem))
    for path, old in sources:
        with path.open() as src:
            for n, raw in enumerate(src, 1):
                g = json.loads(raw)
                a, i, w = key = g["arm"], g["opening"], g["white"]
                if old and a != old:
                    continue
                check((old or a in args.arms) and type(i) is int and FIRST <= i < END
                      and type(w) is bool and g["opponent"] == "sf1024" and key not in games,
                      f"invalid or duplicate {key}")
                try:
                    if old:
                        _, count = bank.replay(g, lines[i-FIRST])
                        old_plies += count
                    else:
                        pgn, count = replay(g, lines[i-FIRST])
                        records.append(pgn)
                        plies += count
                except (ValueError, TypeError, KeyError, IndexError) as exc:
                    raise ValueError(f"{path} line {n} {key}: {exc}") from exc
                games[key] = g
    check(len(games) == (END-FIRST)*2*(len(args.arms)+len(HISTORICAL)), "incomplete game set")
    summary = dict(games=len(records), verified_plies=plies, historical_games=len(games)-len(records),
                   historical_verified_plies=old_plies, budget=dict(max_credit=CREDIT,
                   max_available=BANK_LIMIT, per_game_cap=GAME_LIMIT, future_turn_reserve=256),
                   method="95% Student t intervals over paired opening means averaging both colors. "
                          "Draws and stops earn half a point. Transition rows are baseline outcomes. "
                          "Columns are live outcomes. Restored draws exclude upgrades to wins and stops.")
    for name, ids in (("primary", range(FIRST, SPLIT)), ("fresh", range(SPLIT, END)),
                      ("pooled", range(FIRST, END))):
        summary[name] = report(games, ids, args.arms)
        print(name, {a: (s["wins"], s["draws"], s["losses"], s["stops"], s["nodes"])
                     for a, s in summary[name]["arms"].items()})
    args.pgn.write_text("\n\n".join(records)+"\n\n")
    args.scores.write_text(json.dumps(summary, indent=2, sort_keys=True, allow_nan=False)+"\n")
    print("Verified plies", plies, "new and", old_plies, "historical")


if __name__ == "__main__":
    main()
