"""Frozen CUDA forward passes. Unlabeled token IDs enter, Go scores locally."""
import argparse
import hashlib
import json
import math
import pathlib
import struct
import time

import numpy as np
import torch

from train import Parser, T


def checksum(path):
    h = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(8 << 20), b""):
            h.update(block)
    return h.hexdigest()


def load(name):
    path = pathlib.Path(name + ".bin")
    meta = json.loads(pathlib.Path(name + ".json").read_text())
    if checksum(path) != meta["sha256"]:
        raise ValueError("weight checksum mismatch")
    d, h = meta["width"], meta["hidden"]
    with path.open("rb") as stream:
        if struct.unpack("<8I", stream.read(32)) != (0x31474F43, 529, d, h, 8, 15, 5, T):
            raise ValueError("bad COG1 header")
    flat = np.memmap(path, mode="c", dtype="<f4", offset=32)
    with torch.device("meta"):
        model = Parser(529, d, h)
    model.to_empty(device="cuda")
    offset = 0
    for p in model.parameters():
        end = offset + p.numel()
        p.copy_(torch.from_numpy(flat[offset:end]).view_as(p))
        offset = end
    if offset != len(flat) or offset != meta["parameters"]:
        raise ValueError("unexpected parameter count")
    return model.eval(), meta["sha256"]


def latency(model, batch, repetitions):
    for _ in range(8):
        model(batch)
    torch.cuda.synchronize()
    times = []
    for _ in range(repetitions):
        start = time.perf_counter_ns()
        model(batch)
        torch.cuda.synchronize()
        times.append((time.perf_counter_ns() - start) / 1000)
    times.sort()
    return dict(batch=len(batch), n=repetitions, p50_us=times[(repetitions-1)//2],
                p95_us=times[math.ceil(0.95*repetitions)-1])


@torch.inference_mode()
def evaluate(name, inputs, lengths, bf16=False):
    model, sha = load(name)
    if bf16:
        model.bfloat16()
    torch.cuda.synchronize()
    torch.cuda.reset_peak_memory_stats()
    results = []
    for batch in inputs.split(64):
        scores, tags = model(batch)
        winners = scores.argmax(-1).tolist()
        confidence = scores.float().softmax(-1).amax(-1).tolist()
        for op, p, labels in zip(winners, confidence, tags.argmax(-1).tolist()):
            n = lengths[len(results)]
            results.append(dict(op=op, tags=labels[:n], confidence=p))
    perf = dict(sha256=sha, latency=[latency(model, inputs[:n], reps)
                                    for n, reps in [(1, 100), (100, 30)]],
                peak_inference_bytes=torch.cuda.max_memory_allocated())
    print(name, len(results), perf, flush=True)
    return results, perf


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--bf16", action="store_true", help="cast frozen parameters, save a separate replay")
    args = parser.parse_args()
    dest = pathlib.Path("bf16" if args.bf16 else ".")
    dest.mkdir(exist_ok=True)
    torch.set_float32_matmul_precision("highest")
    ids = json.loads(pathlib.Path("inputs.json").read_text())
    if len(ids) != 504 or any(not 1 <= len(row) <= T for row in ids):
        raise ValueError("unexpected panel")
    batch = torch.tensor([row + [0]*(T-len(row)) for row in ids], device="cuda")
    output, measurements = {}, {}
    for name in ["small", "large", "billion"]:
        output[name], measurements[name] = evaluate(name, batch, list(map(len, ids)), args.bf16)
    (dest / "gpu.json").write_text(json.dumps(output, allow_nan=False))
    report = dict(gpu=torch.cuda.get_device_name(), torch=torch.__version__,
                  precision="bfloat16" if args.bf16 else "float32", pad_to=T, models=measurements,
                  inputs_sha256=checksum("inputs.json"), gpu_sha256=checksum(dest / "gpu.json"))
    (dest / "timing.json").write_text(json.dumps(report, indent=2))
    print("complete")
