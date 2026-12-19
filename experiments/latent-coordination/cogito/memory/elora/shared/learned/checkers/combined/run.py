"""Elora harness. Inputs are links to prior weights, FP32 records and the two GPU programs."""
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import time


def prompt(item, blind, template):
    lines = []
    for pos, (k, rate) in enumerate(zip(item["Keys"], item["Rates"], strict=True), 1):
        risk = "?" if blind else str(rate)
        features = f"{k//1000}{k//100%10}{k//10%10}{k%10}"
        if template == 0:
            lines.append(f"{pos}: {features} risk {risk}%")
        elif template == 1:
            lines.append(f"Move {pos} ({features}): {risk}%")
        else:
            lines.append(f"{pos} risk {risk}% ({features})")
    header = ["Pick safer move. Edge allies enemies threat\n",
              "Which move has lower capture risk?\n",
              "Choose lower risk. Answer 1 or 2.\n"][template]
    tail = ["The safer move is ", "Move ", "Answer: "][template]
    return ("<|im_start|>user\n" + header + "\n".join(lines)
            + "<|im_end|>\n<|im_start|>assistant\n<think>\n\n</think>\n\n" + tail)


def calibrate(m):
    tests = []
    for i,(low,high) in enumerate([(3,78),(4,5),(22,80),(7,92),(17,25),(43,98),(23,51),(45,46)]):
        pair = [1000, 110] if i%2 else [210, 1001]
        for step in (1,-1):
            tests.append(dict(Keys=pair[::step], Rates=[low,high][::step]))
    trials = []
    for j in range(3):
        size = query(m, count=prompt(dict(Keys=[1221,1011], Rates=[100,100]), False, j))["n"]
        if size > 63:
            continue
        res = query(m, prompts=[prompt(item, False, j) for item in tests])
        picks = [int(r["logits"][1]>r["logits"][0]) for r in res["rows"]]
        n = sum(i%2==v for i,v in enumerate(picks))
        trials.append(dict(template=j, tokens=size, result=res, picks=picks, correct=n))
        print("preflight",j,size,n,picks,flush=True)
        if n>=15:
            return j, tests, trials
    raise RuntimeError("No prompt passed")


def gpu():
    return subprocess.check_output(["nvidia-smi", "--query-gpu=name,memory.used,memory.free,utilization.gpu",
                                    "--format=csv,noheader,nounits"], text=True).strip()


def save(file, data):
    with Path(file).open("x") as f:
        json.dump(data, f, allow_nan=False, separators=(",", ":"))


def launch(*args):
    return subprocess.Popen(args, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE)


def send(proc, data):
    proc.stdin.write(json.dumps(data, separators=(",", ":")) + "\n")
    proc.stdin.flush()


def query(proc, **req):
    send(proc, req)
    return json.loads(proc.stdout.readline())


def finish(proc):
    proc.stdin.close()
    proc.stdout.close()
    if proc.wait(timeout=60):
        raise RuntimeError(proc.args)


def main():
    assert __debug__ and not Path("memory").exists() and not Path("model.json").exists()
    os.umask(0o077)
    meta = {"gpu_before": gpu(),
            "sha256": {file: hashlib.sha256(Path(file).read_bytes()).hexdigest() for file in
                       ("experiment", "wide", "policy", "weights.f32", "games32.json.gz", "run.py")}}
    t = time.perf_counter()
    m = launch("./wide","qwen.gguf")
    try:
        info = json.loads(m.stdout.readline())
        assert info["clients"] == 1000 and info["slots"] == 64
        meta.update(info=info, gpu_loaded=gpu(), load_s=time.perf_counter()-t)
        template, tests, trials = calibrate(m)
        meta.update(template=template, tests=tests, calibration=trials)
        # Warm the model with unrelated digit-copy requests of different lengths.
        controls = ["<|im_start|>user\n" + "Please "*(i%4) + f"Output only the digit {i%8+1}."
                    "<|im_end|>\n<|im_start|>assistant\n<think>\n\n</think>\n\n" for i in range(32)]
        meta["control"] = query(m, prompts=controls)
        assert all(r["pred"]==i%8 for i,r in enumerate(meta["control"]["rows"]))
        save("model.json",meta)
        sim = launch("./experiment")
        try:
            for line in sim.stdout:
                req = json.loads(line)
                t = time.perf_counter()
                texts = [prompt(q, req["arm"]=="blind",template) for q in req["items"]]
                result = query(m,prompts=texts)
                assert result["resident"] == len(result["rows"]) == len(texts)
                picks = []
                for row in result["rows"]:
                    assert 0 < row["used"] < 64 and all(map(math.isfinite,row["logits"]))
                    picks.append(int(row["logits"][1] > row["logits"][0]))
                send(sim,picks)
                wall = time.perf_counter()-t
                name = ("fresh" if req["seed"]==94102 else "trial")+str(req["fp"])
                save(f'{name}/{req["arm"]}_inference.json', dict(request=req, result=result,
                       picks=picks, elapsed_s=wall, gpu=gpu(), prompts=texts))
                print(name,req["arm"],len(picks),wall,flush=True)
        finally:
            finish(sim)
    finally:
        finish(m)
    print("done",gpu())


if __name__ == "__main__":
    main()
