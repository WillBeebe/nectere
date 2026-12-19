"""Elora harness. Inputs are links to prior weights, FP32 records and the two GPU programs."""
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import time


def prompt(item, blind):
    lines = []
    for pos, (k, rate) in enumerate(zip(item["Keys"], item["Rates"], strict=True), 1):
        risk = "?" if blind else str(rate)
        lines.append(f"{pos}:{k//1000},{k//100%10},{k//10%10},{k%10},{risk}")
    return ("<|im_start|>user\nAvoid capture. Edge allies enemies originThreat risk%\n"
            + "\n".join(lines) + "\nPick:<|im_end|>\n<|im_start|>assistant\n<think>\n\n</think>\n\n")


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
        test = prompt(dict(Keys=[1221,1011], Rates=[100,100]), False)
        meta["max_test_tokens"] = query(m, count=test)["n"]
        print(meta, flush=True)
        assert meta["max_test_tokens"] < 64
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
                texts = [prompt(q, req["arm"]=="blind") for q in req["items"]]
                result = query(m,prompts=texts)
                assert result["resident"] == len(result["rows"]) == len(texts)
                picks = []
                for row in result["rows"]:
                    assert 0 < row["used"] < 64 and all(map(math.isfinite,row["logits"]))
                    picks.append(int(row["logits"][1] > row["logits"][0]))
                send(sim,picks)
                wall = time.perf_counter()-t
                name = ("fresh" if req["seed"]==93102 else "trial")+str(req["fp"])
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
