"""Run in a scratch directory with train.py and three Go-generated streams."""
import gzip
import hashlib
import json
from pathlib import Path

import numpy as np
import torch

import train


def run():
    for name in ("control", "rich", "expanded"):
        root = Path(name)
        meta = json.loads((root / "data.json").read_text())
        data = (root / "train.gz").read_bytes()
        if hashlib.sha256(data).hexdigest() != meta["train_sha256"]:
            raise ValueError("training checksum mismatch")
        rows = np.frombuffer(gzip.decompress(data), "<u2").reshape(-1, 2*train.T+1)
        if len(rows) != meta["size"] or len(rows) != 131072:
            raise ValueError("unexpected stream length")
        inputs = torch.from_numpy(rows.astype("int64")).cuda()
        for seed in (9131, 9132):
            train.SEED = seed
            train.train(f"{name}/{seed}", 512, 2432, .00065, meta["vocab"], inputs)
    print("complete", flush=True)


if __name__ == "__main__":
    run()
