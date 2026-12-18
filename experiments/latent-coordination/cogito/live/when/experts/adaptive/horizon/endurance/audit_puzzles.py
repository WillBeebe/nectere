"""Solve the rendered puzzles without access to the generator's answer variables."""
from collections import Counter, defaultdict
from itertools import combinations, permutations
from math import inf
import re

import puzzles


def lineup(stem, choices):
    names, clues, i, j = re.fullmatch(
        r'Seven people form a line from left to right\. Names in no particular order: (.+)\. '
        r'Precedes means anywhere to the left\. '
        r'Clues: (.+)\. Who occupies positions (\d) and (\d), respectively, counting from 1\?',
        stem).groups()
    names = names.split(', ')
    assert len(names) == len(set(names)) == 7 and i != j
    assert all(len(c.split('/')) == len(set(c.split('/'))) == 2
               and set(c.split('/')) <= set(names) for c in choices)
    # Enumerate actual person orders. Only explicit precedence constrains orientation.
    orders = [dict(zip(seq, range(1, 8))) for seq in permutations(names)]
    # Diagnostic: pretend symmetric clues reveal orientation, ignoring distances.
    oriented = orders
    for clue in clues.split('; '):
        if ' is somewhere between ' in clue:
            mid, a, b = re.fullmatch(r'(\w+) is somewhere between (\w+) and (\w+)', clue).groups()
            orders = [p for p in orders if (p[mid]-p[a]) * (p[mid]-p[b]) < 0]
            oriented = [p for p in oriented if p[a] < p[mid] < p[b]]
            continue
        if ' precedes ' in clue:
            a, b = clue.split(' precedes ')
            orders = [p for p in orders if p[a] < p[b]]
        else:
            if ' is next to ' in clue:
                a, b = clue.split(' is next to ')
                distance = 1
            else:
                n, a, b = re.fullmatch(r'Exactly (\d+) between (\w+) and (\w+)', clue).groups()
                distance = int(n) + 1
            orders = [p for p in orders if abs(p[a] - p[b]) == distance]
        oriented = [p for p in oriented if p[a] < p[b]]
    solution, = orders

    def pair(positions):
        by_index = {v: k for k, v in positions.items()}
        return f'{by_index[int(i)]}/{by_index[int(j)]}'

    alternatives = {pair(p) for p in oriented} & set(choices)
    return pair(solution), alternatives


def triples(s):
    return [tuple(map(int, re.fullmatch(r'\((\d+),(\d+),(\d+)\)', item).groups()))
            for item in s.split('; ')]


def shifts(stem):
    n, gap, s = re.fullmatch(
        r'Choose at most (\d+) jobs for one worker\. A later job must start at or after '
        r'the previous finish plus (\d+)\. Jobs are \(start,finish,points\): (.*)\. '
        r'What is the maximum total points\?', stem).groups()
    jobs = sorted(triples(s))
    assert all(a < b for a, b, _ in jobs)
    return max(sum(v for _, _, v in schedule)
               for k in range(int(n) + 1) for schedule in combinations(jobs, k)
               if all(u[1] + int(gap) <= v[0] for u, v in zip(schedule, schedule[1:])))


def marbles(stem):
    red, blue, green, gold, count, parity, limit = re.fullmatch(
        r'All marbles are individually numbered\. There are (\d+) red, (\d+) blue, (\d+) green, '
        r'(\d+) gold\. How many unordered sets of (\d+) distinct marbles have more red than blue, '
        r'(odd|even) green count, and 1 through (\d+) gold inclusive\?', stem).groups()
    # Include or skip each numbered marble once. Track red surplus and green parity.
    states = Counter({(0, 0, 0, 0): 1})
    for color, size in enumerate((red, blue, green, gold)):
        for _ in range(int(size)):
            nxt = states.copy()
            for (n, surplus, odd, g), ways in states.items():
                if n < int(count) and g + (color == 3) <= int(limit):
                    nxt[n+1, surplus+(color == 0)-(color == 1),
                        odd ^ (color == 2), g+(color == 3)] += ways
            states = nxt
    return sum(v for (n, d, odd, g), v in states.items()
               if n == int(count) and d > 0 and odd == (parity == 'odd') and g >= 1)


def journey(stem):
    end, via, count, edges = re.fullmatch(
        r'Travel from 0 to (\d+), visiting (\d+), with at most (\d+) directed legs\. '
        r'Use exactly one coupon to replace one fare by half rounded down\. '
        r'Legs \(from,to,fare\): (.*)\. What is the minimum total fare paid\?', stem).groups()
    legs = triples(edges)
    costs = {(0, False, False): 0}
    for _ in range(int(count)):
        nxt = defaultdict(lambda: inf, costs)
        for (start, seen, used), cost in costs.items():
            for a, b, fare in legs:
                if a != start:
                    continue
                for discount in range(2 - used):
                    state = (b, seen or b == int(via), used or discount)
                    nxt[state] = min(nxt[state], cost + fare // (1 + discount))
        costs = nxt
    return costs[int(end), True, True]


def bins(stem, choices):
    words, ops, indices = re.fullmatch(
        r'Bins at positions 1 through 10 initially hold (.+)\. Apply operations in order\. '
        r'Ranges are inclusive\. Rotate means cyclically shift the indicated range\. '
        r'Steps: (.+)\. Give labels now at positions ([\d,]+), in that order\.', stem).groups()
    labels = words.split(', ')
    assert len(labels) == len(set(labels)) == 10
    assert all(len(c.split('/')) == len(set(c.split('/'))) == 3
               and set(c.split('/')) <= set(labels) for c in choices)
    positions = list(map(int, indices.split(',')))
    assert len(set(positions)) == 3 and 1 <= min(positions) <= max(positions) <= 10
    # Invert the operations on the three requested indices, without moving the bins.
    for op in reversed(ops.split('; ')):
        a, b = map(int, re.findall(r'\d+', op))
        assert 1 <= a < b <= 10
        for i, x in enumerate(positions):
            if not a <= x <= b:
                continue
            if op.startswith('swap '):
                positions[i] = {a: b, b: a}.get(x, x)
            elif op.startswith('reverse '):
                positions[i] = a + b - x
            else:
                direction = re.fullmatch(r'rotate \d+\.\.\d+ (left|right) by one', op)[1]
                positions[i] = a + (x - a + (1 if direction == 'left' else -1)) % (b - a + 1)
    return '/'.join(labels[x-1] for x in positions)


def numeric_candidates(kind, choices):
    # Diagnostic only. Could all the adjacent gaps be sampled given this key?
    possible = set()
    values = sorted(map(int, choices))
    gaps = [b - a for a, b in zip(values, values[1:])]
    for value in choices:
        scale = 10 if kind == 'marbles' else 1
        radius = 3
        if all(0 < e <= radius * scale and e % scale == 0 for e in gaps):
            possible.add(value)
    return possible


def audit():
    seen = set()
    shortcut = defaultdict(Counter)
    for split, n in [('fit', 32), ('cal', 8), ('test', 24), ('live', 4)]:
        rows = puzzles.data(split)
        assert Counter(k for _, _, k in rows) == {k: n for k in puzzles.FAMILIES}
        for i, (prompt, target, kind) in enumerate(rows):
            stem, options = prompt.splitlines()
            assert stem not in seen, (split, i, 'duplicate stem')
            seen.add(stem)
            choices = re.fullmatch(' '.join(letter + r'\. (\S+)' for letter in 'ABCDEFGH'),
                                   options).groups()
            assert len(set(choices)) == 8 and 0 <= target < 8
            if kind == 'lineup':
                answer, candidates = lineup(stem, choices)
            elif kind == 'bins':
                answer = bins(stem, choices)
                candidates = set(choices)
            else:
                assert len(set(map(int, choices))) == 8
                answer = str({'shifts': shifts, 'journey': journey, 'marbles': marbles}[kind](stem))
                candidates = numeric_candidates(kind, choices)
            assert choices[target] == answer, (split, i, kind, answer, choices[target])
            if kind == 'lineup':
                shortcut['orientation'][answer in candidates] += 1
            else:
                assert answer in candidates, (split, i, kind, 'shortcut excludes truth')
            shortcut[kind][len(candidates)] += 1
        print(split, len(rows), 'independently solved')
    assert len(seen) == 340
    print('340 unique stems. Each key matches exactly one of eight options.')
    print('Diagnostic counts by number of remaining choices from orientation or numeric bounds')
    for kind in ('lineup', 'shifts', 'marbles', 'journey'):
        print(kind, dict(sorted(shortcut[kind].items())))
    print('Left-first shortcut retained the key on', shortcut['orientation'][True], 'of 68.')


if __name__ == '__main__':
    audit()
