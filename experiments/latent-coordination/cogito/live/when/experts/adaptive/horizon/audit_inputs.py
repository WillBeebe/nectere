"""Offline answer-key and split checks for the horizon experiment."""
from collections import Counter, defaultdict
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
import sys
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent


def load(path):
    spec = spec_from_file_location(path.stem, path)
    mod = module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


tasks = load(ROOT / 'tasks.py')
# Bind the older solver's "from tasks import build" to its own sibling.
with patch.dict(sys.modules, {'tasks': load(ROOT.parent / 'tasks.py')}):
    previous = load(ROOT.parent / 'audit_questions.py')


def solve(stem, choices):
    if stem.startswith('Starting with '):
        start, steps = re.fullmatch(
            r'Starting with (\d+), apply all six instructions from left to right: (.*)\. '
            r'What number results\?', stem).groups()
        ops = [tuple(map(int, re.fullmatch(r'multiply by (\d+) then subtract (\d+)', op).groups()))
               for op in steps.split('; ')]
        assert len(ops) == 6

        def possible(option):
            n = int(option)
            for scale, cost in reversed(ops):
                n, remainder = divmod(n + cost, scale)
                if remainder:
                    return False
            return n == int(start)

        answer, = filter(possible, choices)
        return 10, answer
    if stem.startswith('Positions '):
        colors, steps, left, right = re.fullmatch(
            r'Positions 1 through 8 hold (.*)\. Apply in sequence \(reversals include both '
            r'endpoints\): (.*)\. What pair is now in positions (\d+) and (\d+), '
            r'in that order\?', stem).groups()
        colors = colors.split(', ')
        assert len(colors) == len(set(colors)) == 8 and left != right
        for choice in choices:
            a, b = choice.split('/')
            assert a != b and {a, b} <= set(colors)
        # Trace only the two queried positions back to their original colors.
        positions = [int(left), int(right)]
        if any(p not in range(1, 9) for p in positions):
            return 11, None
        ops = steps.split('; ')
        assert len(ops) == 13
        for op in reversed(ops):
            reverse = op.startswith('reverse ')
            pattern = r'reverse ([1-8]) through ([1-8])' if reverse else r'swap ([1-8]) with ([1-8])'
            a, b = map(int, re.fullmatch(pattern, op).groups())
            assert a < b
            for i, pos in enumerate(positions):
                if pos in (a, b) or (reverse and a < pos < b):
                    positions[i] = a + b - pos
        return 11, '/'.join(colors[pos - 1] for pos in positions)
    return previous.solve(stem, choices)


def audit():
    old = {**previous.build(), 'unseen': previous.unseen_rows()}
    prior_stems = {q.splitlines()[0] for rows in old.values() for q, _, _ in rows}
    by_stem = {}
    by_split = defaultdict(set)
    counts = Counter()
    invalid = Counter()
    for shard in 'ab':
        ordinary, paired, challenge = jobs = tasks.jobs(shard)
        assert [(name, len(rows)) for name, rows in jobs] == [
            ('ordinary', 640), ('paired', 80), ('challenge', 80)]
        base = ordinary[1]
        if shard == 'a':
            assert base == old['train'][:480] + old['cal'][:160]
            assert paired[1] == base[:64] + base[480:496]
        else:
            assert base[:480] == old['unseen'][:320] + old['rewrite'][:160]
            assert paired[1] == base[480:560]
            assert all(q.splitlines()[0] not in prior_stems for q, _, _ in base[480:])
        assert Counter(k for _, _, k in challenge[1]) == {10: 40, 11: 40}
        for mode, rows in jobs:
            local = set()
            expected = []
            for i, (text, target, kind) in enumerate(rows):
                stem, options = text.splitlines()
                choices = re.fullmatch(r'A\. (\S+) B\. (\S+) C\. (\S+) D\. (\S+)', options).groups()
                assert len(set(choices)) == 4 and 0 <= target < 4
                skill, answer = solve(stem, choices)
                assert skill == kind, (shard, mode, i)
                if answer != choices[target]:
                    reason = ('invalid position' if answer is None else
                              'missing answer' if answer not in choices else 'wrong key')
                    invalid[shard, mode, skill, reason] += 1
                split = tasks.split(shard, mode, i)
                cutoff = 480 if mode == 'ordinary' else 64
                assert split == ('test' if shard == 'b' else 'train' if i < cutoff else 'cal')
                assert stem not in local
                local.add(stem)
                if mode == 'paired':
                    assert by_stem[stem] == (text, split, 'ordinary')
                else:
                    assert stem not in by_stem
                    by_stem[stem] = text, split, mode
                if mode == 'challenge':
                    assert stem not in prior_stems
                counts[mode, split] += 1
                by_split[split].add(stem)
                expected.append((i, target, kind, split))
            for size in ('8', '14'):
                path = ROOT / f'{shard}{size}_{mode}.json'
                if path.exists():
                    saved = json.loads(path.read_text())['rows']
                    assert [(r['i'], r['target'], r['kind'], r['split']) for r in saved] == expected, path
                    print(path.name, 'indices, keys, skills and splits match')
    assert sum(map(len, by_split.values())) == len(by_stem) == 1440
    print('Checked 1,600 rows including 160 intentional within-split pairs.')
    for split in ('train', 'cal', 'test'):
        print(split, len(by_split[split]), 'unique stems, ordinary/paired/challenge',
              [counts[m, split] for m in ('ordinary', 'paired', 'challenge')])
    test = by_split['test']
    assert len(test & prior_stems) == 480
    print('720 distinct test stems. Prior reuse of 320 unseen and 160 rewritten questions.')
    print('160 fresh ordinary and 80 test challenge stems absent from all previous splits.')
    if invalid:
        raise ValueError(f'{sum(invalid.values())} invalid questions: {dict(invalid)}')
    print('All 1,600 rendered questions and answer keys verified.')


if __name__ == '__main__':
    audit()
