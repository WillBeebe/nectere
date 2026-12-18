"""Solve every rendered question independently. Requires only the standard library."""
import ast
from collections import Counter
from datetime import datetime, timedelta
import json
from pathlib import Path
import random
import re

from tasks import build

ROOT = Path(__file__).resolve().parent


def unseen_rows():
    # Importing replicate directly also imports the GPU stack.
    path = ROOT / "replicate.py"
    body = ast.parse(path.read_text()).body
    fn, = [f for f in body if isinstance(f, ast.FunctionDef) and f.name == "unseen"]
    namespace = {"random": random}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), str(path), "exec"), namespace)
    return namespace["unseen"]()


def solve(q, choices):
    nums = list(map(int, re.findall(r"\d+", q)))
    if q.startswith(("Compute ", "Which value")):
        a, b = nums
        return 0, str(a * b)
    if q.startswith(("Directed links:", "Trace ")):
        if q.startswith("Trace "):
            hops, node = nums[:2]
        else:
            node, hops = nums[-2:]
        edges = re.findall(r"(\d+) -> (\d+)", q)
        assert set(choices) <= {v for pair in edges for v in pair}
        node = str(node)
        for _ in range(hops):
            node, = [v for u, v in edges if u == node]
        return 1, node
    if q.startswith(("Alphabetize ", "In dictionary")):
        words = re.search(r"(?:Alphabetize |these: )([a-z, ]+)[.?]", q)[1].split(", ")
        assert len(set(words)) == len(words) and set(choices) <= set(words)
        rank, first = nums
        assert first == 1 and 1 <= rank <= len(words)
        return 2, sorted(words)[rank - 1]
    if q.startswith(("It is ", "A ")):
        start = datetime.strptime(re.search(r"\d\d:\d\d", q)[0], "%H:%M")
        delta = int(re.search(r"(\d+)[ -]minute", q)[1])
        for option in choices:
            datetime.strptime(option, "%H:%M")
        return 3, (start + timedelta(minutes=delta)).strftime("%H:%M")
    if "finished before" in q or "came after" in q:
        pairs = re.findall(r"(\w+) finished before (\w+)", q)
        pairs += [(b, a) for a, b in re.findall(r"(\w+) came after (\w+)", q)]
        names = {v for pair in pairs for v in pair}
        assert set(choices) <= names and len(names) == len(pairs) + 1
        rank = int(re.search(r"(?:position|number) (\d+)", q)[1])
        order = []
        while names:
            first, = names - {b for a, b in pairs if a in names}
            names.remove(first)
            order.append(first)
        return 4, order[rank - 1]
    if q.startswith("Five boxes"):
        colors = q.split(": ")[1].split(".")[0].split(", ")
        assert len(set(colors)) == 5 and set(choices) <= set(colors)
        box = nums[-1]
        # Trace the queried box back to its original contents.
        for a, b in reversed(re.findall(r"Swap (\d) and (\d)", q)):
            box = {int(a): int(b), int(b): int(a)}.get(box, box)
        return 5, colors[box - 1]
    if q.startswith("Two rectangular"):
        a, b, c, d = nums
        return 6, str(a * b + c * d)
    if q.startswith("On a square grid"):
        distance = Counter()
        for step, direction in re.findall(r"(\d+) blocks (north|south|east|west)", q):
            distance[direction] += int(step)
        assert sum(distance.values()) == sum(nums)
        return 7, str(sum(abs(distance[a] - distance[b])
                          for a, b in [("north", "south"), ("east", "west")]))
    if q.startswith("Today is "):
        days = "Monday Tuesday Wednesday Thursday Friday Saturday Sunday".split()
        assert set(choices) <= set(days)
        start = datetime(2024, 1, 1) + timedelta(days=days.index(q.split()[2][:-1]))
        gap, = nums
        return 8, days[(start + timedelta(days=gap)).weekday()]
    if q.startswith("An account"):
        initial, amount, days, spent = nums
        return 9, str(initial + sum([amount] * days) - spent)
    raise ValueError(q)


def audit():
    data = {**build(), "unseen": unseen_rows()}
    assert {k: len(v) for k, v in data.items()} == dict(train=2000, cal=400, test=800,
                                                        rewrite=800, unseen=800)
    seen = set()
    smallest = negatives = 0
    for name, rows in data.items():
        expected = range(5, 10) if name == "unseen" else range(5)
        assert Counter(k for _, _, k in rows) == {k: len(rows) // 5 for k in expected}
        for i, (text, target, kind) in enumerate(rows):
            stem, options = text.split("\n")
            assert stem not in seen, (name, i, stem)
            seen.add(stem)
            choices = re.fullmatch(r"A\. (\S+) B\. (\S+) C\. (\S+) D\. (\S+)", options).groups()
            assert len(set(choices)) == 4 and 0 <= target < 4, (name, i, options)
            skill, answer = solve(stem, choices)
            assert (skill, answer) == (kind, choices[target]), (name, i, text, target, answer)
            if skill in (0, 1, 6, 7, 9):
                numbers = list(map(int, choices))
                assert len(set(numbers)) == 4
                negatives += min(numbers) < 0
                smallest += skill == 9 and int(answer) == min(numbers)
        for prefix in ("", "fixed_"):
            path = ROOT / f"{prefix}{name}.json"
            if path.exists():
                saved = json.loads(path.read_text())["rows"]
                assert [(r["i"], r["target"], r["kind"]) for r in saved] == [
                    (i, target, kind) for i, (_, target, kind) in enumerate(rows)]
                print(path.name, "indices and keys match")
        print(name, len(rows), "solved")
    print(len(seen), "distinct stems with four distinct choices and a unique correct key.")
    print("Assumption for 160 travel questions: home is the starting point.")
    print("Balance shortcut: smallest choice correct on", smallest, "of 160.")
    print("Questions with an easily excluded negative distractor:", negatives)


if __name__ == "__main__":
    audit()
