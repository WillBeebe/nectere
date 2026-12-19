"""Verify the frozen scheduler and independently replay sampled search iterations."""
import hashlib
import json
import math
import os
from pathlib import Path
import random
import subprocess

import chess
import learn
import matches
import probe
from score_matches import check

SEED = 453571
PER_STRATUM = 2


def first_board(line):
    board = chess.Board()
    for move in line.split():
        board.push_uci(move)
    check(board.ply() == 6, 'invalid opening length')
    return board.board_fen()


def verify_inputs(lines, model, calibration):
    # Compare piece placements even if clocks, castling or en passant rights differ.
    original = json.loads(Path('../openings.json').read_text())
    fit = {first_board(x) for x in original[:160]}
    cal = {first_board(x) for x in original[160:192]}
    test = {first_board(x) for x in lines}
    check(len(lines) == 128 and (len(fit), len(cal), len(test), len(fit | cal | test)) == (160, 32, 128, 320),
          'duplicate or overlapping opening boards')
    for game in json.loads(Path('../train.json').read_text()):
        check(game['moves'].split()[:6] == original[game['opening']].split(), 'bad training opening')

    training = json.loads(Path('training.json').read_text())
    raw = Path('train.jsonl').read_bytes()
    check(hashlib.sha256(raw).hexdigest() == training['input_sha256'], 'training data changed')
    packet = Path('router/teachers.ftm').read_bytes()
    check(hashlib.sha256(packet).hexdigest() == training['packet_sha256'], 'router changed')
    rows = [json.loads(line) for line in raw.splitlines()]
    check(all(r['fen'].split()[0] not in test for r in rows), 'test board in training samples')
    scores = sorted(learn.predict(model, r['x']) for r in rows if 160 <= r['opening'] < 192)
    check(scores == calibration['adaptive'], 'FARI calibration mismatch')
    return dict(training_openings=len(fit), calibration_openings=len(cal), test_openings=len(test),
                common_start_boards=0, training_and_calibration_rows=len(rows),
                calibration_scores_verified=len(scores), packet_sha256=training['packet_sha256'])


def sample(lines):
    games = {}
    for line in Path('games.jsonl').read_text().splitlines():
        game = json.loads(line)
        arm, i, white = key = (game['arm'], game['opening'], game['white'])
        check(key not in games and matches.FIRST <= i < matches.FIRST+128, f'bad key {key}')
        check(game['moves'].split()[:6] == lines[i-matches.FIRST].split(), f'bad opening {key}')
        games[key] = game
    check(len(games) == 1024, 'incomplete match set')
    rng = random.Random(SEED)
    for panel in range(2):
        start = matches.FIRST + 64*panel
        for arm in matches.ARMS:
            for white in (True, False):
                group = [games[arm, i, white] for i in range(start, start+64)]
                eligible = [g for g in group if len(g['trace']) >= 4]
                for game in rng.sample(eligible, PER_STRATUM):
                    yield game, rng.randrange(len(game['trace'])//4)


def replay(game, block, model, calibration, engine, graph):
    key = (game['arm'], game['opening'], game['white'])
    schedule = matches.Schedule(*key, model, calibration)
    board = chess.Board()
    turn = checked = 0
    # Recreate all earlier routing decisions, including the random schedule's RNG state.
    for ply, move in enumerate(game['moves'].split()):
        if ply >= 6 and board.turn == game['white']:
            row = game['trace'][turn]
            p = probe.observe(engine, board)
            cap, score = schedule.choose(p['x'])
            r = probe.finish(engine, p, cap)
            where = f'{key}, decision {turn+1}'
            check(row[5:8] == [p['choice'], p['depth'], p['value']], f'probe mismatch {where}')
            close = score is not None and row[8] is not None and math.isclose(
                score, row[8], abs_tol=1e-12, rel_tol=0)
            check(row[3] == cap and (score == row[8] or close), f'route mismatch {where}')
            check(row[:3] == [r['move'], r['nodes'], r['depth']] and move == r['move']
                  and row[9:] == [r['waste'], r['value']], f'budget mismatch {where}')
            if turn >= block*4 and r['depth'] > 0:
                print('fast', r['depth'], 1, board.fen(), file=graph.stdin, flush=True)
                fields = graph.stdout.readline().split()
                check(fields[:3] == [move, str(r['value']), str(r['nodes']-r['waste'])],
                      f'graph mismatch {where}: {fields[:3]}')
                checked += 1
            turn += 1
            if turn == (block+1)*4:
                break
        board.push_uci(move)
    check(turn == (block+1)*4, f'incomplete block {key}')
    return dict(arm=key[0], opening=key[1], white=key[2], block=block+1,
                replayed_turns=turn, graph_checks=checked)


def main():
    lines = json.loads(Path('openings.json').read_text())
    model, calibration = learn.load(), matches.distributions()
    audit = verify_inputs(lines, model, calibration)
    with probe.begin() as engine, subprocess.Popen(
            [os.environ['ENGINE']], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as graph:
        samples = [replay(g, b, model, calibration, engine, graph) for g, b in sample(lines)]
        for proc in (engine, graph):
            proc.stdin.close()
            check(proc.wait() == 0, 'engine exited unsuccessfully')
    checks = sum(x['graph_checks'] for x in samples)
    audit.update(seed=SEED, blocks=len(samples), blocks_per_arm_panel_color=PER_STRATUM,
                 block_turns=len(samples)*4, graph_checks=checks, zero_depth_skipped=len(samples)*4-checks,
                 schedule_and_budget_checks_including_prefixes=sum(x['replayed_turns'] for x in samples))
    print(json.dumps(audit, indent=2))
    audit['sample'] = samples
    Path('audit.json').write_text(json.dumps(audit, indent=2)+'\n')


if __name__ == '__main__':
    main()
