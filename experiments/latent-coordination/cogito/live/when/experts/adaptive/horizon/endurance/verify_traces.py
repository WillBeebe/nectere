"""Offline consistency checks for the paired worker.py outputs. No model imports.

The manifests bind the artifacts to local sources. They are not signed attestations.
Draft tokens were never saved, so this cannot recompute a model's predictions.
"""
from hashlib import sha256
import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parent
CAPS = (1024, 2048, 4096, 8192, 16384, 32768)
CONTEXT = 40960
REVISIONS = {
    "8B": "b968826d9c46dd6066d109eabc6255188de91218",
    "14B": "40c069824f4251a91eefaf281ebe4c544efd3e18",
}
GROUPS = {"fit": (("fit", 160), ("cal", 40)), "test": (("test", 120),)}


def require(ok, label):
    if not ok:
        raise ValueError(label)


def fields(obj, names, where):
    require(type(obj) is dict and set(obj) == set(names.split()), f"{where}: fields")


def unique(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), "duplicate JSON key")
    return obj


def number(value):
    return type(value) in (int, float) and math.isfinite(value)


def check_row(row, split, index, where, totals):
    fields(row, "split i nt n ended checks", where)
    require(row["split"] == split and type(row["i"]) is int and row["i"] == index,
            f"{where}: split or index")
    # The probe needs at least one token each for closing, suffix and answer.
    require(type(row["nt"]) is int and 0 < row["nt"] <= CONTEXT - CAPS[-1] - 3,
            f"{where}: prompt length")
    checks, ended = row["checks"], row["ended"]
    require(type(checks) is list and 1 <= len(checks) <= len(CAPS), f"{where}: checks")
    require(type(ended) is bool and (ended or len(checks) == len(CAPS)),
            f"{where}: unfinished trace")
    prev, still_open = 0, True
    for j, c in enumerate(checks):
        loc = f"{where}/{CAPS[j]}"
        fields(c, "p n active rep open mark", loc)
        p = c["p"]
        require(type(p) is list and len(p) == 8 and
                all(number(x) and 0 <= x <= 1 and round(x, 7) == x for x in p) and
                abs(math.fsum(p) - 1) <= 4e-7 + 1e-12, f"{loc}: probabilities")
        active = j < len(checks) - 1 or not ended
        require(c["active"] is active, f"{loc}: active/ended mismatch")
        n = c["n"]
        # A stop may coincide with the cap, or produce no additional visible tokens.
        require(type(n) is int and prev <= n <= CAPS[j] and (not active or n == CAPS[j]),
                f"{loc}: cumulative length")
        require(type(c["open"]) is bool and (still_open or not c["open"]) and
                (n > 0 or c["open"]), f"{loc}: thinking section reopened or empty")
        still_open = c["open"]
        mark = c["mark"]
        require(mark is None or (not still_open and type(mark) is int and 0 <= mark < 8),
                f"{loc}: final marker")
        rep = c["rep"]
        require(number(rep) and 0 <= rep < 1, f"{loc}: repetition")
        grams = min(256, n) - 5
        if grams > 0:
            distinct = round((1 - rep) * grams)
            require(1 <= distinct <= grams and round(1 - distinct / grams, 5) == rep,
                    f"{loc}: impossible six-gram fraction")
        else:
            require(rep == 0, f"{loc}: no six-grams")
        totals[j][0] += 1
        totals[j][1] += n - prev
        prev = n
    require(type(row["n"]) is int and row["n"] == prev, f"{where}: final length")


def check_document(doc, group, name):
    fields(doc, "rows timings", name)
    expected = [(s, i) for s, count in GROUPS[group] for i in range(count)]
    rows, times = doc["rows"], doc["timings"]
    require(type(rows) is list and len(rows) == len(expected), f"{name}: row count")
    require(type(times) is list and len(times) == len(CAPS), f"{name}: timing count")
    totals = [[0, 0] for _ in CAPS]
    for (s, i), row in zip(expected, rows):
        check_row(row, s, i, f"{name}/{s}[{i}]", totals)
    for cap, (count, extra), t in zip(CAPS, totals, times):
        where = f"{name}/timing {cap}"
        fields(t, "cap n extra seconds", where)
        for key, val in (("cap", cap), ("n", count), ("extra", extra)):
            require(type(t[key]) is int and t[key] == val, f"{where}: {key}")
        seconds = t["seconds"]
        require(number(seconds) and seconds >= 0 and (not count or seconds > 0),
                f"{where}: seconds")


def verify(root=ROOT):
    """Check both manifests and return the four parsed trace documents by filename."""
    root = Path(root)
    docs = {}
    for model, rev in REVISIONS.items():
        prefix = model.lower()
        filename = prefix + "_manifest.json"
        meta = json.loads((root / filename).read_bytes(), object_pairs_hook=unique)
        fields(meta, "model revision context caps torch transformers gpu vllm files", filename)
        require(meta["model"] == model and meta["revision"] == rev, f"{filename}: model revision")
        require(type(meta["context"]) is int and meta["context"] == CONTEXT and
                meta["caps"] == list(CAPS) and all(type(x) is int for x in meta["caps"]),
                f"{filename}: context schedule")
        for key in ("torch", "transformers", "gpu", "vllm"):
            require(isinstance(meta[key], str) and meta[key].strip(), f"{filename}: {key}")
        files = {f"{prefix}_{group}.json": group for group in GROUPS}
        expected = {"worker.py", "puzzles.py", *files}
        require(type(meta["files"]) is dict and set(meta["files"]) == expected,
                f"{filename}: file inventory")
        for name in sorted(expected):
            raw = (root / name).read_bytes()
            require(sha256(raw).hexdigest() == meta["files"][name], f"{name}: SHA-256 mismatch")
            if name in files:
                docs[name] = json.loads(raw, object_pairs_hook=unique)
                check_document(docs[name], files[name], name)
    for group in GROUPS:
        a, b = (docs[f"{size}_{group}.json"]["rows"] for size in ("8b", "14b"))
        for i, (x, y) in enumerate(zip(a, b, strict=True)):
            require(x["nt"] == y["nt"], f"{group}[{i}]: paired prompt length")
    return docs


if __name__ == "__main__":
    for filename, doc in verify().items():
        print(filename, len(doc["rows"]), "rows verified")
