"""Study one rejected move per training position. Keep the old policy as a candidate."""
import json
from pathlib import Path

import numpy as np

from train import digest, forward, gradient, metrics, packed, publish, read, unpack

BUILD = Path("build")


def dataset(split):
    data = json.loads((BUILD / f"branches-{split}.json").read_text())
    rows = data["rows"]
    x = np.array([r["x"] for r in rows])
    labels = np.array([r["labels"] for r in rows])
    if split == "learn":
        return x, labels, sum(r["same"] for r in rows)
    return x, labels.argmax(1), np.array([r["reply"] for r in rows])


def measure(buf, data):
    x, y, reply = data
    prior = forward(unpack(buf), x)[-1]
    return dict(plain=metrics(prior, y), with_search=metrics(prior + 4*reply, y))


def update(base, replay, pairs, y, dev):
    # Each alternative has 4096 slots. Fill teacher ties with an old pair,
    # so update count, batch size and original examples match across arms.
    w = unpack(base)
    m = [np.zeros_like(t) for t in w]
    v = [np.zeros_like(t) for t in w]
    rng = np.random.default_rng(13227)
    step = 0
    trace = []
    best, best_loss, chosen = base, measure(base, dev)["plain"]["loss"], 0
    for epoch in range(1, 5):
        for ids in np.split(rng.permutation(len(y)), 64):
            old = rng.integers(len(replay[1]), size=64)
            batch = np.concatenate([pairs[ids],replay[0][old]])
            labels = np.concatenate([y[ids],replay[1][old]])
            step += 1
            rate = .0004*np.sqrt(1-.999**step)/(1-.9**step)
            for t, a, b, g in zip(w, m, v, gradient(w,batch,labels)):
                a *= .9
                a += .1*g
                b *= .999
                b += .001*g*g
                t -= rate*a/(np.sqrt(b)+1e-8)
        buf = packed(w)
        result = measure(buf, dev)
        trace.append(result)
        loss = result["plain"]["loss"]
        if loss < best_loss:
            best, best_loss, chosen = buf, loss, epoch
    return best, dict(validation=trace, epoch=chosen, loss=best_loss, sha256=digest(best))


def main():
    lib = BUILD / "library"
    meta = json.loads((lib / "current.json").read_text())
    base = (lib / (meta["sha256"]+".f32")).read_bytes()
    assert digest(base) == meta["sha256"]
    _, rx, ry = read("train")
    x, labels, same = dataset("learn")
    dev = dataset("validation")
    results = dict(same=same, n=len(x), arms={})
    models = {"base":base}
    results["arms"]["base"] = dict(epoch=0, loss=measure(base, dev)["plain"]["loss"], sha256=digest(base))
    idx = np.random.default_rng(143).choice(len(ry),size=len(x),replace=False)
    for name, k in [("replay",0), ("random",1), ("weakest",2)]:
        use = labels[:,0] != labels[:,k]
        xx, yy = rx[idx].copy(), ry[idx].copy()
        xx[use] = x[use][:, [0,k]]
        yy[use] = (labels[use,k] > labels[use,0]).astype(int)
        buf, trace = update(base, (rx,ry), xx, yy, dev)
        models[name] = buf
        results["arms"][name] = dict(**trace, useful=int(use.sum()), surprises=int(yy[use].sum()))
    pick = min(results["arms"], key=lambda k:results["arms"][k]["loss"])
    results["selected"] = pick
    publish(BUILD/"next", models[pick], dict(arm=pick, parent=digest(base), actors=meta["actors"]))
    held = dataset("check")
    for k, buf in models.items():
        results["arms"][k]["test"] = measure(buf, held)
    (BUILD / "branches.json").write_text(json.dumps(results,indent=2)+"\n")
    print("Selected",pick,"same alternatives",same)
    for k,r in results["arms"].items():
        print(k, r["epoch"],r["loss"],r.get("useful"),r.get("surprises"),r["test"])


if __name__ == "__main__":
    main()
