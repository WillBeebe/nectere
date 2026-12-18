"""Can Qwen3-8B benefit from a policy learned on Qwen3-14B errors?"""
import hashlib
import json
from math import log
from pathlib import Path

SOURCE = Path("../latent-coordination/cogito/live/when/experts/adaptive")
SKILLS = ("product", "path", "words", "clock", "order")


def choices(row, who):
    # Direct vs continued generation using the same model on each side.
    if who == 8:
        return max(range(4), key=row["p"][0].__getitem__), row["pred"][1]
    return row["base14"], row["pred"][2]


def fit(rows, writers):
    # Estimate which of the two is more reliable, per task family. Cases
    # where both answers are wrong or identical are uninformative.
    counts = [[1, 1] for _ in SKILLS]
    for row in rows:
        for who in writers:
            pair = choices(row, who)
            if pair[0] != pair[1] and row["target"] in pair:
                counts[row["kind"]][pair.index(row["target"])] += 1
    return [log(a/b) for a, b in counts]


def apply(weights, kind, direct, continued):
    return direct if weights[kind] > 0 else continued


def evaluate(rows, who, library):
    pairs = [choices(r, who) for r in rows]
    keys = [r["target"] for r in rows]
    long = [b == y for (_, b), y in zip(pairs, keys)]
    stats = dict(n=len(rows), direct=sum(a == y for (a, _), y in zip(pairs, keys)),
                 continued=sum(long))
    for name, weights in library.items():
        correct = [apply(weights, r["kind"], a, b) == y
                   for r, (a, b), y in zip(rows, pairs, keys)]
        stats[name] = dict(correct=sum(correct),
                           fixed=sum(c and not l for c, l in zip(correct, long)),
                           broken=sum(l and not c for c, l in zip(correct, long)))
    return stats


def main():
    def read(split):
        data = (SOURCE / f"{split}.json").read_bytes()
        rows = json.loads(data)["rows"]
        assert [r["i"] for r in rows] == list(range(len(rows)))
        return rows, hashlib.sha256(data).hexdigest()

    train, sh = read("train")
    assert len(train) == 2000
    library = {name: fit(train, writers) for name, writers in
               (("from8", [8]), ("from14", [14]), ("shared", [8, 14]))}
    output = dict(skills=SKILLS, train=len(train), weights=library, inputs={"train": sh})
    for split in ["test", "rewrite"]:
        rows, output["inputs"][split] = read(split)
        assert len(rows) == 800
        output[split] = {str(model): evaluate(rows, model, library) for model in (8, 14)}
        print(split, output[split]["8"])
    Path("build/transfer.json").write_text(json.dumps(output, indent=2)+"\n")


if __name__ == "__main__":
    main()
