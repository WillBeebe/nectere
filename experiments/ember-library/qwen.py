"""One local Qwen pass per board. Do not read search scores or features here."""
import hashlib
import json
import sys
import time
from pathlib import Path

REV = "545dc4251c05440727734bcd94334791f6ab0192"
DIGEST = "f2d29621aab300336ad645567ff38c42aac755513006ef4e8a579cf7ef5256d8"


def question(key, side, pair):
    def square(i):
        return "abcdefgh"[i % 8] + str(8 - i // 8)

    def coords(who):
        return " ".join(square(i) + ("*" if c.isupper() else "")
                        for i, c in enumerate(key) if c.lower() == who)

    def move(m):
        i, j = divmod(m, 64)
        if side == -1:
            i, j = 63 - i, 63 - j
        return square(i) + "-" + square(j)

    return (f"Checkers. You move up toward rank 8, opponent down. * means king. "
            f"Jumps mandatory. Avoid losing material.\nYou: {coords('m')}\n"
            f"Opponent: {coords('k')}\nBetter move? A {move(pair[0])} or B {move(pair[1])}. "
            "Reply A or B only.")


def fingerprint(row):
    payload = [row[k] for k in ("key", "side", "pair")]
    return hashlib.sha256(json.dumps(payload).encode()).hexdigest()[:24]


def run(folder):
    import mlx.core as mx
    from mlx_lm import load
    with (folder / "model.safetensors").open("rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != DIGEST:
            raise ValueError("Unexpected model digest")
    model, tok = load(str(folder))
    letters = [tok.encode(c, add_special_tokens=False) for c in "AB"]
    assert all(len(ids) == 1 for ids in letters)
    target = mx.array([a[0] for a in letters])
    jobs = []
    for split in ("dev", "test"):
        for i, row in enumerate(json.loads(Path(f"build/{split}.json").read_text())["rows"]):
            q = question(row["key"], row["side"], row["pair"])
            ids = tok.apply_chat_template([{"role": "user", "content": q}],
                                          add_generation_prompt=True, enable_thinking=False,
                                          tokenize=True)
            if hasattr(ids, "input_ids"):
                ids = ids.input_ids
            jobs.append((split, i, fingerprint(row), ids))
    jobs.sort(key=lambda job: len(job[3]))
    t0 = time.monotonic()
    with open("build/qwen.jsonl", "w") as out:
        for offset in range(0, len(jobs), 8):
            batch = jobs[offset:offset+8]
            lengths = [len(j[3]) for j in batch]
            x = mx.array([j[3] + [0] * (max(lengths) - len(j[3])) for j in batch])
            # Gather the last true token before right padding. Causal attention.
            h = model.model(x)[mx.arange(len(batch)), mx.array(lengths) - 1]
            logits = model.lm_head(h)[:, target].astype(mx.float32)
            for (split, i, key, ids), (a, b) in zip(batch, logits.tolist(), strict=True):
                print(json.dumps([split, i, key, len(ids), a, b]), file=out)
            out.flush()
            if offset % 64 == 0 or offset + 8 >= len(jobs):
                print(offset + len(batch), round(time.monotonic()-t0, 2), "seconds", flush=True)
    print("peak bytes", mx.get_peak_memory())


if __name__ == "__main__":
    run(Path(sys.argv[1]))
