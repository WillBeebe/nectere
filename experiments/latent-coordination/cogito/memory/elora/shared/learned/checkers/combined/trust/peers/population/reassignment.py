"""Exploratory matched control for the number of teachers and lessons per teacher."""
import json
from collections import Counter
from pathlib import Path

from score import base, paired, summarize


def roster(directory):
    return json.loads((directory / 'ranking/teachers.json').read_bytes())


def load_games(folder, arm, seeds):
    base.ROOT = folder / 'results'
    all_rows = json.loads((base.ROOT / 'batches.json').read_bytes())
    rows = sorted((r for r in all_rows if r['Arm'] == arm), key=lambda r: r['Seed'])
    assert [r['Seed'] for r in rows] == list(seeds)
    games = [g for row in rows for g in base.inspect(row)]
    return games, summarize(rows, games, seeds)


def main():
    fresh = Path('reassigned')
    a, b = roster(Path('.')), roster(fresh)
    assert len(a) == len(b) == 24
    assert list(map(len, a)) == list(map(len, b))
    assert all(len(set(row)) == len(row) for row in a + b)
    teachers = Counter(i for row in a for i in row)
    assert set(teachers) == set(range(1000))
    assert teachers == Counter(i for row in b for i in row)
    seeds = range(350001, 350051)
    taught, first = load_games(Path('confirmation'), 'taught', seeds)
    other, second = load_games(fresh, 'reassigned', seeds)
    diff = paired(taught, other, seeds)
    out = dict(teachers=len(teachers), assignments=sum(teachers.values()),
               same_assignment=sum(len(set(x) & set(y)) for x, y in zip(a,b)),
               seeds=list(seeds), taught=first, reassigned=second,
               taught_minus_reassigned=diff,
               note='Exploratory control. Uses the same taught games as confirmation. '
                    'Each teacher produced the same number of lessons. Cluster sizes are unchanged.')
    (fresh / 'results/scores.json').write_text(json.dumps(out, indent=2, sort_keys=True)+'\n')
    print('Common assignments', out['same_assignment'], 'of', out['assignments'])
    print('taught', first['win_pct'], 'reassigned', second['win_pct'], second['win_95_pct'])
    print('delta', diff['win_delta_pp'], 'paired', diff['paired_95_pp'],
          'owner', diff['owner_95_pp'], 'seed', diff['seed_95_pp'])


if __name__ == '__main__':
    if not __debug__:
        raise RuntimeError('Run with assertions enabled')
    main()
