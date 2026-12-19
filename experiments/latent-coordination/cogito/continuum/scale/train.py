"""CUDA training step only. Go supplies the corpus, frozen inference and scoring."""
import gzip
import hashlib
import json
import math
import pathlib
import struct
import time

import numpy as np
import torch
from torch import nn
from torch.nn import functional as F

T = 32
BATCH = 256
EPOCHS = 2
SEED = 8342
DILATIONS = (1, 1, 2, 4, 1, 2, 4, 8)


def normalize(x):
    return F.rms_norm(x, (x.size(-1),), eps=1e-5)


class Block(nn.Module):
    def __init__(self, d, h, distance):
        super().__init__()
        self.distance = distance
        self.up = nn.Linear(d, h)
        self.down = nn.Linear(h, d)

    def forward(self, x, mask):
        k = self.distance
        z = normalize(x)
        a, b, c = z.split([z.shape[-1] // 4] * 2 + [z.shape[-1] // 2], dim=-1)
        left = F.pad(a[:, :-k], (0, 0, k, 0))
        right = F.pad(b[:, k:], (0, 0, 0, k))
        mixed = torch.cat((left, right, c), dim=-1)
        return (x + self.down(F.relu(self.up(mixed)))) * mask


class Parser(nn.Module):
    def __init__(self, vocab, d, h):
        super().__init__()
        self.embedding = nn.Embedding(vocab, d, padding_idx=0)
        self.blocks = nn.ModuleList(Block(d, h, k) for k in DILATIONS)
        self.op = nn.Linear(d, 15)
        self.tags = nn.Linear(d, 5)

    def forward(self, ids):
        mask = ids.ne(0).unsqueeze(-1)
        x = self.embedding(ids)
        for block in self.blocks:
            x = block(x, mask)
        x = normalize(x)
        return self.op(x.sum(1) / mask.sum(1)), self.tags(x)


def export(model, name, d, h, vocab, batch):
    model.eval()
    with torch.no_grad():
        op, tag = model(batch)
        tests = []
        for ids, code, conf, tags in zip(batch.tolist(), op.argmax(1).tolist(),
                                         op.softmax(1).amax(1).tolist(), tag.argmax(2).tolist()):
            ids = [i for i in ids if i]
            tests.append(dict(ids=ids, op=code, confidence=conf, tags=tags[:len(ids)]))
        pathlib.Path(name + ".parity.json").write_text(json.dumps(tests))
        path = pathlib.Path(name + ".bin")
        with path.open("wb") as f:
            f.write(struct.pack("<8I", 0x31474F43, vocab, d, h, 8, 15, 5, T))
            for p in model.parameters():
                f.write(p.detach().cpu().numpy().astype("<f4").tobytes())
        return hashlib.sha256(path.read_bytes()).hexdigest()


def train(name, d, h, peak, vocab, rows):
    torch.manual_seed(SEED)
    rng = torch.Generator(device="cuda").manual_seed(SEED)
    model = Parser(vocab, d, h).cuda()
    n = sum(p.numel() for p in model.parameters())
    print(name, n, "parameters", flush=True)
    optimizer = torch.optim.AdamW(model.parameters(), lr=peak, fused=True)
    steps = EPOCHS * len(rows) // BATCH
    trace = []
    torch.cuda.synchronize()
    torch.cuda.reset_peak_memory_stats()
    start = time.perf_counter()
    step = 0
    for _ in range(EPOCHS):
        for indices in torch.randperm(len(rows), device="cuda", generator=rng).split(BATCH):
            step += 1
            ramp = 60
            rate = min(1.0, step / ramp) * (0.55 + 0.45 * math.cos(math.pi * max(0, step - ramp) / (steps - ramp)))
            optimizer.param_groups[0]["lr"] = peak * rate
            batch = rows[indices]
            ids, tags, op = batch[:, :T], batch[:, T:2*T], batch[:, -1]
            # Random word masking exposes a shared unknown-word vector to training.
            omitted = torch.rand(ids.shape, device="cuda", generator=rng) < 0.09
            ids = torch.where(omitted & (ids != 0), 1, ids)
            optimizer.zero_grad(set_to_none=True)
            with torch.autocast("cuda", dtype=torch.bfloat16):
                logits, spans = model(ids)
                loss = F.cross_entropy(logits, op) + 2 * F.cross_entropy(
                    spans.flatten(0, 1), tags.masked_fill(ids == 0, -100).flatten())
            loss.backward()
            nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            optimizer.step()
            if step == 1 or step % 128 == 0:
                value = loss.item()
                if not math.isfinite(value):
                    raise RuntimeError("non-finite loss")
                trace.append([step, value])
                print(name, step, round(value, 5), round(time.perf_counter() - start, 2), flush=True)
    torch.cuda.synchronize()
    elapsed = time.perf_counter() - start
    peak_bytes = torch.cuda.max_memory_allocated()
    sha = export(model, name, d, h, vocab, rows[:16, :T])
    meta = dict(parameters=n, width=d, hidden=h, peak_lr=peak, steps=step,
                batch_size=BATCH, epochs=EPOCHS, seed=SEED, loss_samples=trace,
                train_seconds=elapsed, peak_allocated_bytes=peak_bytes, sha256=sha,
                gpu=torch.cuda.get_device_name(), torch=torch.__version__)
    pathlib.Path(name + ".json").write_text(json.dumps(meta, indent=2))


if __name__ == "__main__":
    meta = json.loads(pathlib.Path("data.json").read_text())
    assert hashlib.sha256(pathlib.Path("train.gz").read_bytes()).hexdigest() == meta["train_sha256"]
    rows = np.frombuffer(gzip.open("train.gz").read(), "<u2").reshape(-1, 2*T+1)
    assert len(rows) == meta["size"] and len(rows) % BATCH == 0
    rows = torch.from_numpy(rows.astype("int64")).cuda()
    print(torch.cuda.get_device_name(), torch.__version__, len(rows), flush=True)
    train("small", 96, 448, 0.002, meta["vocab"], rows)
    train("large", 512, 2432, 0.00065, meta["vocab"], rows)
    print("complete", flush=True)
