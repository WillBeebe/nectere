"""Run beside the unchanged train.py adapter, data.json and train.gz."""
import gzip
import hashlib
import json
import pathlib

import numpy as np
import torch

from train import BATCH, T, train


if __name__ == "__main__":
    meta = json.loads(pathlib.Path("data.json").read_text())
    payload = pathlib.Path("train.gz").read_bytes()
    if hashlib.sha256(payload).hexdigest() != meta["train_sha256"]:
        raise ValueError("unexpected training data")
    rows = np.frombuffer(gzip.decompress(payload), "<u2").reshape(-1, 2 * T + 1)
    if len(rows) != 131072 or len(rows) % BATCH or meta["vocab"] != 529:
        raise ValueError("unexpected training configuration")
    print(torch.cuda.get_device_name(), torch.__version__, len(rows), flush=True)
    train("billion", 3584, 17408, 0.00012, meta["vocab"],
          torch.from_numpy(rows.astype("int64")).cuda())
    print("complete", flush=True)
