"""Replay banked and historical matches without invoking any chess engine."""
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
from score_matches import COLORS, LIMIT, check, endpoint, interval, legal, replay as replay_fixed

FIRST = 449
COUNT = 128
CREDIT = 32768
MAXIMUM = 196608
POLICIES = ("learned", "cost", "carry")
HISTORICAL = {"uniform": "games.jsonl", "always_deep": "controls.jsonl"}
FIXED = {"uniform": CREDIT, "always_deep": 106496}


def credits(arm):
    if arm != "strict":
        return [CREDIT] * 253
    funds = 430847247 // 256
    schedule = []
    for later in range(252, -1, -1):
        nominal = max(1024, min(CREDIT, funds // 10))
        grant = min(funds - later*256, nominal)
        check(256 <= grant <= CREDIT, "invalid grant")
        funds -= grant
        schedule.append(grant)
    check(funds >= 0, "exceeded per-game ceiling")
    return schedule


def check_turn(board, uci, arm, turn, calls, balance, grant=CREDIT):
    chosen, n, depth, cap, us, first, d, value, route, waste, score = turn
    check(chosen == uci, "trace and game moves differ")
    legal(board, first)
    check(all(type(x) is int for x in (n, depth, cap, d, waste)), "non-integer counts")
    check(cap == FIXED.get(arm, min(MAXIMUM, grant + balance)), "wrong available balance")
    check(0 <= waste <= n <= cap and 0 <= d <= depth <= 14, "invalid nodes or depths")
    check((depth == 0) == (n == waste), "invalid completed iteration cost")
    check(all(map(math.isfinite, (us, value, score))) and us >= 0
          and (route is None or math.isfinite(route)), "invalid timing or score")
    check(route == (calls[-1][3] if calls else None), "route differs from last decision")
    check(d == min(depth, 3), "incorrect first depth")
    if depth == d:
        check((first, value) == (chosen, score), "move changed at unchanged depth")
    else:
        check(abs(value) <= 29000, "continued from mate")
    forced = board.legal_moves.count() == 1
    terminal = forced or abs(score) > 29000 or depth == 14
    check(not forced or n == depth == 0, "search on a forced move")
    check(not waste or (n == cap and not terminal), "unexpected unfinished pass")
    check(n == cap or terminal or (calls and calls[-1][-1] is False), "unexplained early stop")
    if arm == "carry" or arm in FIXED:
        check(not calls, "unconditional search made a model decision")
        return 0 if arm in FIXED else cap - n

    # Each nonterminal completed pass from depth three gets one decision.
    done = n - waste
    expected = max(0, depth - 3) + int(depth >= 3 and not terminal and done < cap)
    check(len(calls) == expected, "missing or extra iteration decisions")
    previous = 0
    for k, (at_depth, used, cost, gain, positive, go) in enumerate(calls, 3):
        check(type(at_depth) is int and at_depth == k and k <= 13, "incorrect decision depth")
        check(type(used) is int and previous < used <= done, "invalid cumulative cost")
        check(math.isfinite(cost) and cost > 0 and -1 <= gain <= 1 and 0 <= positive <= 1,
              "invalid prediction")
        check(type(go) is bool and go == (k < depth or waste > 0), "continued after stop or missing go")
        check((used == done) == (k == depth), "incorrect last completed pass cost")
        previous = used
    return cap - n


def replay(game, line):
    moves = game["moves"].split()
    trace, decisions = game["trace"], game["decisions"]
    check(len(trace) == len(decisions), "mismatched decision lists")
    check(moves[:6] == line.split() and 6 <= len(moves) <= LIMIT, "wrong opening or length")
    board = chess.Board()
    turn = balance = 0
    schedule = credits(game["arm"])
    for i, uci in enumerate(moves):
        check(endpoint(board)[0] is None, f"move after termination at ply {i+1}")
        move = legal(board, uci)
        if i >= 6 and board.turn == game["white"]:
            check(turn < len(trace), "missing trace")
            balance = check_turn(board, uci, game["arm"], trace[turn], decisions[turn], balance,
                                 schedule[turn])
            turn += 1
        board.push(move)
    check(turn == len(trace), "extra trace")
    reason, winner = endpoint(board)
    check(reason and game["termination"] == reason, "incorrect game termination")
    result = 0 if winner is None else (1 if winner == game["white"] else -1)
    check(type(game["result"]) is int and game["result"] == result, "incorrect game result")
    record = chess.pgn.Game.from_board(board)
    player, rival = game["arm"], "Stockfish 1024 nodes"
    score = "*" if reason == "CAP" else ("1/2-1/2" if winner is None else "1-0" if winner else "0-1")
    record.headers.update(Event="Banked search", Round=str(game["opening"]), Termination=reason,
                          White=player if game["white"] else rival, Black=rival if game["white"] else player,
                          Result=score)
    pgn = str(record)
    parsed = chess.pgn.read_game(io.StringIO(pgn))
    check(parsed and not parsed.errors and parsed.headers == record.headers
          and list(parsed.mainline_moves()) == board.move_stack, "PGN round trip failed")
    return pgn, len(moves)


def summarize(rows):
    turns = [t for g in rows for t in g["trace"]]
    times = sorted(t[4] / 1000 for t in turns)
    depths = [t[2] for t in turns]
    nodes = sum(t[1] for t in turns)
    waste = sum(t[9] for t in turns)
    wins = sum(g["result"] == 1 for g in rows)
    losses = sum(g["result"] == -1 for g in rows)
    endings = Counter(g["termination"] for g in rows)
    stops = endings["CAP"]
    stats = dict(games=len(rows), wins=wins, losses=losses, stops=stops, endings=dict(endings),
                 draws=len(rows)-wins-losses-stops,
                 win_rate=interval([int(g["result"] == 1) for g in rows]),
                 score=interval([(1+g["result"])/2 for g in rows]),
                 decisions=len(turns), nodes=nodes, mean_nodes=round(nodes/len(turns), 2),
                 waste_nodes=waste, waste_pct=round(100*waste/max(nodes, 1), 3),
                 completed_nodes=nodes-waste, unfinished_turns=sum(t[9] > 0 for t in turns),
                 above_credit_turns=sum(t[1] > CREDIT for t in turns),
                 mean_depth=round(mean(depths), 3), depth_counts=dict(Counter(depths)),
                 depth_10_plus=sum(d >= 10 for d in depths),
                 elapsed_mean_ms=round(mean(times), 5), elapsed_p50_ms=round(median(times), 5),
                 elapsed_p95_ms=round(times[math.ceil(.95*len(times))-1], 5))
    if rows[0]["arm"] in FIXED:
        return stats
    calls = [p for g in rows for group in g["decisions"] for p in group]
    attempted = sum(p[-1] for p in calls)
    interrupted = sum(bool(group) and t[9] > 0 for g in rows
                      for t, group in zip(g["trace"], g["decisions"]))
    schedule = credits(rows[0]["arm"])
    credited = sum(sum(schedule[:len(g["trace"])]) for g in rows)
    expired = sum(max(0, t[3]-t[1]+schedule[i+1]-MAXIMUM)
                  for g in rows for i,t in enumerate(g["trace"][:-1]))
    left = sum(g["trace"][-1][3] - g["trace"][-1][1] for g in rows if g["trace"])
    check(nodes + expired + left == credited, "bank failed conservation")
    stats.update(credited_nodes=credited, leftover_nodes=left, expired_nodes=expired,
                 withdrawn_nodes=sum(max(0, t[1]-schedule[i]) for g in rows
                                     for i,t in enumerate(g["trace"])),
                 predictions=len(calls), attempted=attempted, stopped=len(calls)-attempted,
                 interrupted=interrupted, completed=attempted-interrupted)
    return stats


def report(games, ids, arms, focus):
    data = {a: [games[a, i, w] for i in ids for w in COLORS] for a in arms}
    paired = {}
    for a in arms:
        if a == focus:
            continue
        pairs = [(g["result"], h["result"]) for g, h in zip(data[focus], data[a])]
        delta = [int(x == 1)-int(y == 1) for x, y in pairs]
        paired[focus + "_minus_" + a] = dict(
            win_delta_pp=interval(delta), score_delta_pp=interval([(x-y)/2 for x, y in pairs]),
            more=delta.count(1), fewer=delta.count(-1))
    return dict(first_opening=ids[0], last_opening=ids[-1], openings=len(ids),
                arms={a: summarize(rows) for a, rows in data.items()}, paired=paired)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fresh", action="store_true", help="Use the second panel and live controls.")
    parser.add_argument("--arms", nargs="+", choices=[*POLICIES, *FIXED])
    parser.add_argument("--focus", choices=[*POLICIES, *FIXED])
    parser.add_argument("--parent", type=Path, default=Path(".."))
    for name in ("input", "scores", "pgn", "openings"):
        parser.add_argument("--"+name, type=Path)
    args = parser.parse_args()
    stem = "fresh" if args.fresh else "games"
    args.input = args.input or Path(stem+".jsonl")
    args.scores = args.scores or Path("fresh_scores.json" if args.fresh else "scores.json")
    args.pgn = args.pgn or Path(stem+".pgn")
    args.arms = args.arms or (["learned", *FIXED] if args.fresh else POLICIES)
    focus = args.focus or args.arms[0]
    historical = {} if args.fresh else HISTORICAL
    arms = [*args.arms, *historical]
    check(len(set(arms)) == len(arms) and focus in args.arms, "invalid arms or focus")
    openings = args.openings or (Path("openings.json") if args.fresh else args.parent / "openings.json")
    lines = json.loads(openings.read_text())
    check(len(lines) == COUNT, "incomplete opening file")
    first = FIRST + COUNT if args.fresh else FIRST
    ids = range(first, first+COUNT)
    seen = set()
    for line in lines:
        board = chess.Board()
        for uci in line.split():
            board.push(legal(board, uci))
        check(board.ply() == 6 and board.board_fen() not in seen, "duplicate or malformed opening")
        seen.add(board.board_fen())

    games, records = {}, []
    plies = old_plies = 0
    sources = [(args.input, None)] + [(args.parent / path, a) for a, path in historical.items()]
    for src, old_arm in sources:
        with src.open() as f:
            for n, raw in enumerate(f, 1):
                g = json.loads(raw)
                arm, i, white = key = (g["arm"], g["opening"], g["white"])
                if old_arm and arm != old_arm:
                    continue
                check((old_arm or arm in args.arms) and type(i) is int and i in ids
                      and type(white) is bool and g["opponent"] == "sf1024" and key not in games,
                      f"invalid or duplicate {key}")
                try:
                    if old_arm:
                        _, count, unverified = replay_fixed(g, lines[i-first])
                        check(not unverified, "unverified historical early stop")
                        old_plies += count
                    else:
                        pgn, count = replay(g, lines[i-first])
                        records.append(pgn)
                        plies += count
                except (KeyError, IndexError, TypeError, ValueError) as exc:
                    raise ValueError(f"{src} line {n} {key}: {exc}") from exc
                games[key] = g
    check(len(games) == COUNT*2*len(arms), "incomplete game panel")
    summary = dict(games=len(records), verified_plies=plies, historical_games=COUNT*2*len(historical),
                   historical_verified_plies=old_plies, focus=focus,
                   method="Paired 95% Student t intervals over opening means with both colors. "
                          "Draws and capped games receive half a point.",
                   budget=dict(nodes_per_turn=CREDIT, max_available=MAXIMUM))
    for key, span in (("combined", ids), ("first", ids[:COUNT//2]), ("second", ids[COUNT//2:])):
        summary[key] = report(games, span, arms, focus)
        print(key, {a: x["wins"] for a, x in summary[key]["arms"].items()})
    args.pgn.write_text("\n\n".join(records) + "\n\n")
    args.scores.write_text(json.dumps(summary, indent=2, sort_keys=True, allow_nan=False) + "\n")
    print("Verified plies", plies, "new and", old_plies, "historical")


if __name__ == "__main__":
    main()
