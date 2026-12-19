"""H100 forward pass only. Go owns the labels, reconsideration and scoring."""
import hashlib
import json
from pathlib import Path
import struct

import numpy as np
import torch

from train import Parser, T
from evaluate import latency, checksum

EXPECTED = "f64b89ebc8e70d210e9de78dea3204e1c7d908ec2cffd84b12f34edeb438cff1"


@torch.inference_mode()
def run():
    path = Path("weights.bf16")
    if checksum(path) != EXPECTED:
        raise ValueError("wrong BF16 model")
    with path.open("rb") as f:
        if struct.unpack("<8I", f.read(32)) != (0x31474F43, 529, 3584, 17408, 8, 15, 5, T):
            raise ValueError("wrong header")
    device = torch.cuda.get_device_name()
    if "H100" not in device or not torch.cuda.is_bf16_supported():
        raise ValueError(device)
    with torch.device("meta"):
        model = Parser(529, 3584, 17408).bfloat16()
    model.to_empty(device="cuda")
    model.eval()
    packed = np.memmap(path, mode="c", dtype="<u2", offset=32)
    i = 0
    for p in model.parameters():
        end = i + p.numel()
        p.copy_(torch.from_numpy(packed[i:end]).view(torch.bfloat16).view_as(p))
        i = end
    if i != len(packed) or i != 1000379924:
        raise ValueError("bad model length")
    ids = json.loads(Path("inputs.json").read_text())
    if any(not 1 <= len(row) <= T for row in ids):
        raise ValueError("bad transcript length")
    batch = torch.tensor([row + [0]*(T-len(row)) for row in ids], device="cuda")
    torch.cuda.synchronize()
    torch.cuda.reset_peak_memory_stats()
    rows = []
    for x in batch.split(64):
        scores, tags = model(x)
        if scores.dtype != torch.bfloat16 or tags.dtype != torch.bfloat16:
            raise TypeError("not BF16 inference")
        ops = scores.argmax(-1).tolist()
        conf = scores.float().softmax(-1)
        copy = tags.float().softmax(-1)[:, :, 1]
        for op, probs, span, subject in zip(ops, conf.tolist(), tags.argmax(-1).tolist(), copy.tolist()):
            n = len(ids[len(rows)])
            rows.append(dict(op=op, confidence=probs[op], where=probs[6],
                             tags=span[:n], subject=subject[:n]))
    Path("scores.json").write_text(json.dumps(rows, separators=(",", ":"), allow_nan=False))
    report = dict(parameters=i, gpu=device, torch=torch.__version__, dtype="bfloat16",
                  precision_softmax="float32", weights_sha256=EXPECTED,
                  inputs_sha256=checksum("inputs.json"), scores_sha256=checksum("scores.json"),
                  rows=len(rows), batch=64, pad_to=T,
                  timings=[latency(model, batch[:n], count)
                           for n,count in [(1,100),(64,30),(100,30)]],
                  peak_bytes=torch.cuda.max_memory_allocated())
    Path("timing.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report), flush=True)


if __name__ == "__main__":
    run()
