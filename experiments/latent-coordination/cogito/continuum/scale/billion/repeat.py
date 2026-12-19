"""Two paired replications on one GPU. Only initialization, order and masks vary."""
import gzip
import json
import os
from pathlib import Path

import numpy as np
import torch

import evaluate
import train


def main():
    root = Path.cwd()
    meta = json.loads(Path("data.json").read_text())
    if evaluate.checksum("train.gz") != meta["train_sha256"]:
        raise ValueError("training stream changed")
    tokens = json.loads(Path("inputs.json").read_text())
    pad = torch.tensor([row + [0]*(train.T-len(row)) for row in tokens], device="cuda")
    rows = np.frombuffer(gzip.open("train.gz").read(), "<u2").reshape(-1, 2*train.T+1)
    rows = torch.from_numpy(rows.astype("int64")).cuda()
    torch.set_float32_matmul_precision("highest")
    for seed in (8343, 8344):
        target = root / str(seed)
        target.mkdir()
        os.chdir(target)
        print("seed", seed, flush=True)
        train.SEED = seed
        # The 745K model remains the original reference in each replay.
        predictions = {"small": json.loads((root / "gpu.json").read_text())["small"]}
        timing = {}
        for name, d, h, rate in (("large", 512, 2432, 0.00065),
                                  ("billion", 3584, 17408, 0.00012)):
            train.train(name, d, h, rate, meta["vocab"], rows)
            predictions[name], timing[name] = evaluate.evaluate(name, pad, list(map(len, tokens)))
        Path("gpu.json").write_text(json.dumps(predictions, allow_nan=False))
        Path("timing.json").write_text(json.dumps(dict(models=timing,
            inputs_sha256=evaluate.checksum(root / "inputs.json"),
            gpu_sha256=evaluate.checksum("gpu.json")), indent=2))
        print("completed", seed, flush=True)


if __name__ == "__main__":
    main()
