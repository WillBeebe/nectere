"""Language probes only. Release all reader requests together to the model queue."""
import argparse
import json
import math
import random
import re
import statistics
import struct
import sys
import time
from pathlib import Path

PARENT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PARENT))
from run import Pipe, digest, elapsed, gpu, invoke, save
from world import FORMS, START, TAIL


def root(a, j):
    return (a % 8 + 1) * 100000 + (a // 8) * 5000 + j


def writer_notes():
    rng = random.Random(820310)
    items = []
    for agent in range(100):
        subject = 190000 + agent
        a, b = rng.sample(range(1, 8), 2)
        if agent % 2:
            statement = f"Package {subject} is in room {a}. The message saying room {b} was incorrect."
            current = a
        else:
            statement = f"Package {subject} left room {a}. Its new location is room {b}."
            current = b
        prompt = START + "What is the current room number? " + statement + TAIL
        items.append(dict(agent=agent, subject=subject, target=910000 + current,
                          prompt=prompt + "The package is currently in room "))
    return items


def reader_items():
    rng = random.Random(821004)
    items = []
    for agent in range(100):
        for t, j in enumerate(rng.sample(range(128), 10)):
            target = root(agent, j)
            other = rng.choice([a for a in range(100) if a % 8 != agent % 8])
            distractor = root(other, rng.randrange(128))
            pos = t % 2
            order = [distractor, target] if pos else [target, distractor]
            text = FORMS[t // 2][pos].format(*order)
            items.append(dict(agent=agent, target=target, pos=pos, form=t // 2,
                              prompt=START + text + TAIL + "The requested package ID is "))
    rng.shuffle(items)
    return items


def choose(item, row):
    ids = [int(s) for s in re.findall(r"\b[1-8][0-9]{5}\b", item["prompt"])]
    assert len(ids) == 2 and ids[0] // 100000 != ids[1] // 100000
    return max(ids, key=lambda k: row["logits"][k // 100000 - 1])


def room(row):
    return 910001 + max(range(7), key=row["logits"].__getitem__)


def copy_digits(width):
    digits = [1 + (i * 5 + 3) % 8 for i in range(width)]
    random.Random(823714).shuffle(digits)
    return digits


def check_rows(result, n):
    assert result["us"] > 0 and len(result["rows"]) == n
    for row in result["rows"]:
        logits = row["logits"]
        assert len(logits) == 8 and all(map(math.isfinite, logits))
        assert row["pred"] == logits.index(max(logits)) and 0 < row["used"] + 1 < 512
    return result["rows"]


def control(m, width):
    ds = copy_digits(width)
    result = invoke(m, [START + "Please " * ((i * 17) % 5) + f"Output only the digit {d}." + TAIL
                        for i, d in enumerate(ds)])
    assert [r["pred"] + 1 for r in check_rows(result, width)] == ds
    return result


def samples():
    return [f"{a:06d} -> {b:06d}\n" for a, b in
            [(100000, 0), (190000, 910003), (root(99, 127), root(0, 0)), (899999, 910007)]]


def publish(filename, data):
    tmp = Path(filename + ".tmp")
    tmp.write_bytes(data)
    tmp.replace(filename)


def run(prefix, width, binary):
    assert not Path(prefix + "language.json").exists()
    writers, readers = writer_notes(), reader_items()
    out = dict(width=width, writers=writers, readers=readers, gpu_before=gpu(),
               source=digest(__file__), binary=digest(binary),
               helpers={f: digest(PARENT / f) for f in ("run.py", "world.py")})
    start = time.perf_counter_ns()
    m = Pipe(binary, "qwen.gguf")
    try:
        assert m.info["clients"] >= width
        out.update(model=m.info, load_ns=elapsed(start), gpu_loaded=gpu())
        texts = samples()
        out["example_tokens"] = [m(count=s)["n"] for s in texts]
        out["joined_tokens"] = m(count="".join(texts))["n"]
        print("record lengths", out["example_tokens"], "joined", out["joined_tokens"], flush=True)
        assert out["example_tokens"] == [15] * len(texts) and out["joined_tokens"] == len(texts) * 15
        out["pre"] = control(m, width)
        start = time.perf_counter_ns()
        out["writing"] = invoke(m, [q["prompt"] for q in writers])
        choices = [room(r) for r in out["writing"]["rows"]]
        out["writer_ns"] = elapsed(start)
        publish(prefix + "choices.bin", struct.pack("<100I", *choices))
        print("writers", sum(c == x["target"] for c, x in zip(choices, writers)), "of 100", flush=True)
        waves, pairs = [], []
        # The 1,000 prompts already exist. Every wave's caller-visible completion
        # is measured from this same release. Graph traversal is scored separately.
        release = time.perf_counter_ns()
        for i in range(0, 1000, width):
            batch = readers[i:i + width]
            queued_ns = elapsed(release)
            result = invoke(m, [x["prompt"] for x in batch])
            keys = [choose(q, row) for q, row in zip(batch, result["rows"], strict=True)]
            completion_ns = elapsed(release)
            waves.append(dict(start=i, queue_ns=queued_ns, completion_ns=completion_ns,
                              keys=keys, inference=result))
            pairs.extend((q["target"], k) for q, k in zip(batch, keys, strict=True))
        out["waves"] = waves
        publish(prefix + "queries.bin", b"".join(struct.pack("<II", *p) for p in pairs))
        print("reader choices", sum(t == k for t, k in pairs), "of 1000", waves[-1]["completion_ns"] / 1e9, "s", flush=True)
        out["gpu_done"] = gpu()
        out["post"] = control(m, width)
        out["files"] = {f: digest(prefix + f) for f in ("choices.bin", "queries.bin")}
        save(prefix + "language.json", out)
    finally:
        m.close()


def stats(xs):
    return dict(n=len(xs), p50=statistics.median(xs), p95=sorted(xs)[math.ceil(len(xs) * .95) - 1],
                maximum=max(xs))


def verify(prefix, width):
    d = json.loads(Path(prefix + "language.json").read_text())
    assert d["source"] == digest(__file__) and d["width"] == width and d["model"]["clients"] >= width
    assert d["helpers"] == {f: digest(PARENT / f) for f in ("run.py", "world.py")}
    assert d["example_tokens"] == [15] * len(samples()) and d["joined_tokens"] == len(samples()) * 15
    assert d["writers"] == writer_notes() and d["readers"] == reader_items()
    assert d["files"] == {f: digest(prefix + f) for f in ("choices.bin", "queries.bin")}
    for which in ("pre", "post"):
        assert [r["pred"] + 1 for r in check_rows(d[which], width)] == copy_digits(width)
    writer_rows = check_rows(d["writing"], 100)
    choices = [room(r) for r in writer_rows]
    assert struct.pack("<100I", *choices) == Path(prefix + "choices.bin").read_bytes()
    for item in d["writers"]:
        # Independently extract the room asserted by the current sentence.
        current, = re.findall(r"(?:is in room|new location is room) ([1-7])\.", item["prompt"])
        assert 910000 + int(current) == item["target"]
    valid = {root(a, j) for a in range(100) for j in range(128)}
    assert len(valid) == 12800 and len({q["target"] for q in d["readers"]}) == 1000
    assert not valid.intersection(q["subject"] for q in d["writers"])
    pairs, used, done, durations = [], [], [], []
    unconstrained = 0
    assert len(d["waves"]) == 1000 // width
    for wave in d["waves"]:
        start = len(pairs)
        assert wave["start"] == start and len(wave["keys"]) == width
        assert wave["queue_ns"] >= (done[-1] if done else 0)
        duration = wave["completion_ns"] - wave["queue_ns"]
        assert duration >= wave["inference"]["us"] * 1000
        durations.append(duration / 1e6)
        for i, row in enumerate(check_rows(wave["inference"], width)):
            q = d["readers"][start + i]
            ids = list(map(int, re.findall(r"\d{6}", q["prompt"])))
            assert ids[q["pos"]] == q["target"] and set(ids) <= valid
            selected = max(ids, key=lambda k: row["logits"][int(str(k)[0]) - 1])
            assert wave["keys"][i] == selected
            pairs.append((q["target"], selected))
            unconstrained += row["pred"] + 1 == q["target"] // 100000
            used.append(row["used"])
            done.append(wave["completion_ns"])
    assert pairs == list(struct.iter_unpack("<II", Path(prefix + "queries.bin").read_bytes()))
    summary = dict(width=width, waves=len(durations), controls_per_check=width,
                   record_tokens=d["example_tokens"], writer_ms=d["writer_ns"] / 1e6,
                   writer_correct=sum(v == q["target"] for v, q in zip(choices, d["writers"])),
                   writer_input=stats([r["used"] for r in writer_rows]),
                   reader_correct=sum(k == v for k, v in pairs), first_digit_correct=unconstrained,
                   reader_input=stats(used), wave_ms=stats(durations),
                   completion_ms=stats([ns / 1e6 for ns in done]), selections_per_s=1e12 / done[-1],
                   source=digest(prefix + "language.json"))
    save(prefix + "language_scores.json", summary)
    print(summary)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser()
    parser.add_argument("action", nargs="?", choices=("run", "verify"), default="run")
    parser.add_argument("--wide", action="store_true", help="Separate replay for a compatible 1,000-slot binary")
    args = parser.parse_args()
    prefix, width, binary = ("wide_", 1000, "./wide") if args.wide else ("", 100, "./batch")
    if args.action == "run":
        run(prefix, width, binary)
    verify(prefix, width)
