"""Replay paired games independently of the engine and check the node budget."""
import argparse
from collections import Counter
import io
import json
import math
from pathlib import Path
from statistics import mean, median, stdev

import chess
import chess.pgn

LOW, EVEN, HIGH = 8192, 32768, 106496
LIMIT = 512
COLORS = (True, False)


def check(condition, message):
    if not condition:
        raise ValueError(message)


def endpoint(board):
    end = board.outcome()
    if end:
        return end.termination.name, end.winner
    if board.is_repetition(3):
        return 'THREEFOLD', None
    if board.is_fifty_moves():
        return 'FIFTY', None
    if board.ply() == LIMIT:
        return 'CAP', None
    return None, None


def legal(board, uci):
    move = chess.Move.from_uci(uci)
    check(board.is_legal(move), f'illegal {uci} on ply {board.ply()+1}')
    return move


def check_budget(arm, trace):
    fixed = {"cheap": LOW, "always_deep": HIGH}
    if arm in fixed:
        check(all(t[3] == fixed[arm] for t in trace), f'invalid fixed allowance for {arm}')
        return
    for i in range(0, len(trace), 4):
        caps = [t[3] for t in trace[i:i+4]]
        if arm == 'uniform':
            check(all(c == EVEN for c in caps), f'uniform allowances {caps}')
        else:
            check(all(c in (LOW, HIGH) for c in caps) and caps.count(HIGH) <= 1,
                  f'bad allowances at decision {i+1}: {caps}')
        if len(caps) == 4:
            check(sum(caps) == 4*EVEN, f'unequal budget at decision {i+1}: {caps}')


def check_turn(board, uci, turn):
    chosen, n, depth, cap, us, probe, d, value, route, waste, *final = turn
    check(chosen == uci, f'trace move {chosen} differs from {uci}')
    legal(board, probe)
    check(all(type(k) is int for k in (n, depth, cap, d, waste)), 'noninteger search counts')
    check(0 <= waste <= n <= cap and 0 <= d <= depth <= 14, 'invalid nodes or depths')
    check(math.isfinite(us) and us >= 0 and math.isfinite(value)
          and (route is None or math.isfinite(route)), 'invalid timing or score')
    check(len(final) <= 1 and all(map(math.isfinite, final)), 'invalid final score')
    if depth == d:
        check(probe == chosen and (not final or final[0] == value), 'move changed at same depth')
    if cap == LOW or n < LOW:
        check(depth == d, 'probe depth mismatch')
    if n < cap:
        check(waste == 0, 'unfinished iteration below node limit')
        if depth < 14 and board.legal_moves.count() != 1:
            # Older traces lack the final search score when deepening after the probe.
            if depth > d and not final:
                return 1
            check(abs(final[0] if final else value) > 29000, 'unexplained early stop')
    return 0


def replay(g, opening):
    moves, trace = g['moves'].split(), g['trace']
    check(moves[:6] == opening.split() and 6 <= len(moves) <= LIMIT, 'opening or length mismatch')
    check_budget(g['arm'], trace)
    board = chess.Board()
    turns = unverified = 0
    for i, uci in enumerate(moves):
        check(endpoint(board)[0] is None, f'move after termination on ply {i+1}')
        move = legal(board, uci)
        if i >= 6 and board.turn == g['white']:
            check(turns < len(trace), 'missing decision')
            unverified += check_turn(board, uci, trace[turns])
            turns += 1
        board.push(move)
    check(turns == len(trace), 'extra decisions')
    reason, winner = endpoint(board)
    result = 0 if winner is None else (1 if winner == g['white'] else -1)
    check(reason and reason == g['termination'], f'expected termination {reason}')
    check(type(g['result']) is int and result == g['result'], f'expected result {result}')

    record = chess.pgn.Game.from_board(board)
    player, rival = g['arm'], 'Stockfish 1024 nodes'
    score = '*' if reason == 'CAP' else ('1/2-1/2' if winner is None else '1-0' if winner else '0-1')
    record.headers.update(Event='Adaptive search', Round=str(g['opening']), Termination=reason,
                          White=player if g['white'] else rival, Black=rival if g['white'] else player,
                          Result=score)
    pgn = str(record)
    parsed = chess.pgn.read_game(io.StringIO(pgn))
    check(parsed and not parsed.errors and parsed.headers == record.headers
          and list(parsed.mainline_moves()) == board.move_stack, 'PGN round trip failed')
    return pgn, len(moves), unverified


def interval(values):
    # Input is ordered by opening and then color. Each opening contributes one observation.
    paired = [(a+b)/2 for a, b in zip(values[::2], values[1::2])]
    n = len(paired)
    m = mean(paired)
    bounds = None
    if n >= 2:
        # Two-sided 95% Student-t critical values rounded up, conservative between table entries.
        critical = next(t for size, t in [(128, 1.979), (64, 1.999), (32, 2.040), (16, 2.132),
                                          (8, 2.365), (4, 3.183), (3, 4.303), (2, 12.707)]
                        if n >= size)
        h = critical * stdev(paired) / math.sqrt(n)
        bounds = [round(100*x, 3) for x in (m-h, m+h)]
    return dict(estimate_pct=round(100*m, 3), opening_95_pct=bounds)


def summarize(rows):
    turns = [t for g in rows for t in g['trace']]
    slots = Counter(i % 4 + 1 for g in rows for i, t in enumerate(g['trace']) if t[3] == HIGH)
    deep = [t for t in turns if t[3] == HIGH]
    by_allowance = {}
    for cap in sorted({t[3] for t in turns}):
        subset = [t for t in turns if t[3] == cap]
        by_allowance[cap] = dict(decisions=len(subset), nodes=sum(t[1] for t in subset),
                                changed_from_probe=sum(t[0] != t[5] for t in subset),
                                mean_depth=round(mean(t[2] for t in subset), 3),
                                depth_10_plus=sum(t[2] >= 10 for t in subset),
                                depth_14=sum(t[2] == 14 for t in subset))
    depths = [t[2] for t in turns]
    times = sorted(t[4]/1000 for t in turns)
    endings = Counter(g['termination'] for g in rows)
    stops = endings['CAP']
    wins = sum(g['result'] == 1 for g in rows)
    losses = sum(g['result'] == -1 for g in rows)
    return dict(games=len(rows), wins=wins, losses=losses, stops=stops,
                draws=len(rows)-wins-losses-stops, endings=dict(endings),
                win_rate=interval([int(g['result'] == 1) for g in rows]),
                score=interval([(1+g['result'])/2 for g in rows]),
                decisions=len(turns), nodes=sum(t[1] for t in turns),
                mean_nodes=round(mean(t[1] for t in turns), 2) if turns else None,
                allowed_nodes=sum(t[3] for t in turns), waste_nodes=sum(t[9] for t in turns),
                full_blocks=sum(len(g['trace'])//4 for g in rows),
                partial_blocks=sum(bool(len(g['trace'])%4) for g in rows),
                by_allowance=by_allowance,
                extra_allocations=sum(t[3] == HIGH for t in turns),
                high_by_slot=dict(slots),
                mean_depth_at_high=round(mean(t[2] for t in deep), 3) if deep else None,
                high_no_added_depth=sum(t[2] == t[6] for t in deep),
                changed_from_probe=sum(t[0] != t[5] for t in turns),
                below_cap=sum(t[1] < t[3] for t in turns),
                mean_depth=round(mean(depths), 3) if turns else None,
                elapsed_mean_ms=round(mean(times), 5) if times else None,
                depth_counts=dict(Counter(depths)), depth_10_plus=sum(d >= 10 for d in depths),
                elapsed_p50_ms=round(median(times), 5) if times else None,
                elapsed_p95_ms=round(times[math.ceil(.95*len(times))-1], 5) if times else None)


def report(games, ids, arms, focus):
    data = {a: [games[a, i, w] for i in ids for w in COLORS] for a in arms}
    paired = {}
    for arm in arms:
        if arm == focus:
            continue
        pairs = [(a['result'], b['result']) for a, b in zip(data[focus], data[arm])]
        dw = [int(a == 1)-int(b == 1) for a, b in pairs]
        paired[focus+'_minus_'+arm] = dict(win_delta_pp=interval(dw),
                                           score_delta_pp=interval([(a-b)/2 for a, b in pairs]),
                                           more=dw.count(1), fewer=dw.count(-1))
    return dict(first_opening=ids[0], last_opening=ids[-1], openings=len(ids),
                arms={a: summarize(data[a]) for a in arms}, paired=paired)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--first', type=int, default=449, help='ID of first line in openings file')
    parser.add_argument('--count', type=int, default=128)
    parser.add_argument('--arms', nargs='+', default=['adaptive', 'uniform', 'random', 'volatility'])
    parser.add_argument('--focus', default='adaptive')
    for name, path in [('input', 'games.jsonl'), ('openings', 'openings.json'),
                       ('scores', 'scores.json'), ('pgn', 'games.pgn')]:
        parser.add_argument('--'+name, type=Path, default=Path(path))
    args = parser.parse_args()
    check(len(set(args.arms)) == len(args.arms) and args.focus in args.arms, 'invalid arms or focus')
    lines = json.loads(args.openings.read_text())
    check(0 < args.count <= len(lines), 'invalid opening count')
    ids = range(args.first, args.first+args.count)
    seen = set()
    for line in lines[:args.count]:
        board = chess.Board()
        for uci in line.split():
            board.push(legal(board, uci))
        check(board.ply() == 6 and board.epd() not in seen, 'duplicate or malformed opening')
        seen.add(board.epd())

    games, records = {}, []
    plies = unverified = 0
    with args.input.open() as src:
        for number, line in enumerate(src, 1):
            g = json.loads(line)
            arm, i, white = key = (g['arm'], g['opening'], g['white'])
            check(type(i) is int and i in ids and type(white) is bool and arm in args.arms
                  and g['opponent'] == 'sf1024' and key not in games, f'invalid or duplicate {key}')
            try:
                pgn, count, early = replay(g, lines[i-args.first])
            except (ValueError, TypeError, KeyError) as error:
                raise ValueError(f'line {number} {key}: {error}') from error
            records.append(pgn)
            games[key] = g
            plies += count
            unverified += early
    expected = len(ids)*len(args.arms)*2
    check(len(games) == expected, f'expected {expected} games, received {len(games)}')
    summary = dict(games=len(games), verified_plies=plies, unverified_early_stops=unverified,
                   method='Mean of two colors per opening, paired Student t 95% intervals. '
                          'Score credits draws and capped games 0.5. Only CAP is a stop.',
                   budget=dict(low=LOW, uniform=EVEN, high=HIGH, nodes_per_four_turns=4*EVEN))
    split = len(ids)//2
    for name, panel in [('combined', ids), ('first', ids[:split]), ('second', ids[split:])]:
        if not panel:
            continue
        summary[name] = report(games, panel, args.arms, args.focus)
        print(name, {a: r['win_rate']['estimate_pct'] for a, r in summary[name]['arms'].items()},
              summary[name]['paired'])
    args.pgn.write_text('\n\n'.join(records)+'\n\n')
    args.scores.write_text(json.dumps(summary, indent=2, sort_keys=True)+'\n')
    print('verified games', len(games), 'plies', plies, 'unverified early stops', unverified)


if __name__ == '__main__':
    main()
