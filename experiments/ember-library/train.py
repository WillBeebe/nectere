"""Stream unique, verified actor contributions into one versioned move policy."""
import hashlib
import json
import os
from pathlib import Path
import tempfile

import numpy as np

ROOT = Path("build/library")
SHAPES = [(48, 64), (64,), (64, 32), (32,), (32, 1), (1,)]
SCHEMA = "ember-48-64-32-v1"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def read(split):
    data = json.loads(Path(f"build/{split}.json").read_text())
    rows = data["rows"]
    assert len(rows) == data["meta"]["target"]
    assert len({r["actor"] for r in rows}) == len(rows)
    assert len({r["key"] for r in rows}) == len(rows)
    x = np.array([r["x"] for r in rows])
    scores = np.array([r["scores"] for r in rows])
    assert np.all(scores[:, 0] != scores[:, 1]) and x.shape == (len(rows), 2, 48)
    return rows, x, scores.argmax(1)


def initial(seed):
    rng = np.random.default_rng(seed)
    return [rng.normal(size=s)*np.sqrt(2/s[0]) if len(s) == 2 else np.zeros(s)
            for s in SHAPES]


def packed(weights):
    a = np.concatenate([w.ravel() for w in weights]).astype("<f4")
    assert np.isfinite(a).all() and a.size == 5249
    return a.tobytes()


def unpack(buf):
    a = np.frombuffer(buf, dtype="<f4").astype(float)
    if a.size != 5249 or not np.isfinite(a).all():
        raise ValueError("invalid policy")
    return [v.reshape(s) for v, s in zip(np.split(a, [3072,3136,5184,5216,5248]), SHAPES)]


def forward(weights, pairs):
    w, b, u, c, v, d = weights
    x = pairs.reshape(-1, 48)
    h = np.maximum(0, x @ w + b)
    z = np.maximum(0, h @ u + c)
    return x, h, z, (z @ v + d).reshape(-1, 2)


def gradient(weights, pairs, labels):
    x, h, z, logits = forward(weights, pairs)
    probs = np.exp(logits - logits.max(1, keepdims=True))
    probs /= probs.sum(1, keepdims=True)
    probs[np.arange(len(labels)), labels] -= 1
    delta = probs.reshape(-1, 1) / len(labels)
    dz = (delta @ weights[4].T) * (z > 0)
    dh = (dz @ weights[2].T) * (h > 0)
    return [x.T @ dh, dh.sum(0), h.T @ dz, dz.sum(0), z.T @ delta, delta.sum(0)]


def metrics(logits, labels):
    gap = logits[np.arange(len(labels)), labels] - logits[np.arange(len(labels)), 1-labels]
    return dict(n=len(labels), correct=int((logits.argmax(1) == labels).sum()),
                loss=round(float(np.logaddexp(0, -gap).mean()), 6))


def publish(root, buf, info):
    """One publisher. Clients pin immutable snapshots for the duration of a game."""
    unpack(buf)
    root.mkdir(parents=True, exist_ok=True)
    sha = digest(buf)
    path = root / (sha + ".f32")
    if not path.exists():
        with tempfile.NamedTemporaryFile(dir=root, delete=False) as f:
            f.write(buf)
        os.replace(f.name, path)
    if digest(path.read_bytes()) != sha:
        raise ValueError("corrupt blob")
    manifest = dict(schema=SCHEMA, sha256=sha, encoder=digest(Path("policy.fari").read_bytes()), **info)
    with tempfile.NamedTemporaryFile(dir=root, delete=False, mode="w") as f:
        json.dump(manifest, f, indent=2)
        f.write("\n")
    os.replace(f.name, root / "current.json")
    return manifest


def fit(train, dev, *, seed=774, shuffled=False, root=None):
    # Adam state lives at the writer. Readers only receive the inference tensors.
    x, y = train
    dx, dy = dev
    if shuffled:
        y = np.random.default_rng(401).permutation(y)
    rng = np.random.default_rng(673)
    params = initial(seed)
    first = [np.zeros_like(w) for w in params]
    second = [np.zeros_like(w) for w in params]
    step, best, history, parent = 0, None, [], None
    for n in (64, 512, 4096, 16384, 32768):
        for epoch in range(4):
            order = rng.permutation(n)
            for lo in range(0, n, 128):
                idx = order[lo:lo+128]
                step += 1
                rate = .002 * np.sqrt(1-.999**step) / (1-.9**step)
                for w, m, v, g in zip(params, first, second, gradient(params, x[idx], y[idx])):
                    m *= .9
                    m += .1*g
                    v *= .999
                    v += .001*g*g
                    w -= rate * m / (np.sqrt(v) + 1e-8)
        buf = packed(params)
        stats = metrics(forward(unpack(buf), dx)[-1], dy)
        accept = best is None or stats["loss"] < best[0]
        info = dict(actors=n, steps=step, dev=stats, promoted=accept, parent=parent)
        history.append((info, buf))
        if accept:
            if root is not None:
                publish(root, buf, info)
            parent = digest(buf)
            best = (stats["loss"], buf)
    return history, best[1]


def main():
    tr, x, y = read("train")
    dv, dx, dy = read("dev")
    assert len(tr) == 32768 and not {r["key"] for r in tr}.intersection(r["key"] for r in dv)
    hist, best = fit((x, y), (dx, dy), root=ROOT)
    _, shuffled = fit((x, y), (dx, dy), shuffled=True)
    Path("build/shuffled.f32").write_bytes(shuffled)
    for info, buf in hist:
        Path(f"build/stage-{info['actors']}.f32").write_bytes(buf)
        print(info["actors"], info["dev"], info["promoted"])
    assert digest(best) == json.loads((ROOT / "current.json").read_text())["sha256"]
    Path("build/stages.json").write_text(json.dumps([i for i, _ in hist], indent=2)+"\n")


if __name__ == "__main__":
    main()
