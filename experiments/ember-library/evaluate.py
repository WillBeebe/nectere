"""Evaluate a fixed blend, a development-only calibration and independent controls."""
import json
from math import comb
from pathlib import Path

import numpy as np

from qwen import REV, fingerprint
from train import digest, forward, metrics, read, unpack


def load_logits(path):
    values = {}
    for line in path.read_text().splitlines():
        split, i, key, length, a, b = json.loads(line)
        assert (split, i) not in values and np.isfinite([a, b]).all() and length > 0
        values[split, i] = key, [a, b]
    assert len(values) == 352
    return values


def logit_rows(values, split, rows):
    pairs = []
    for i, row in enumerate(rows):
        key, logits = values[split, i]
        assert fingerprint(row) == key
        pairs.append(logits)
    return np.array(pairs)


def paired(base, candidate, labels):
    # Exact paired test uses only rows with two unambiguous preferences.
    use = (np.abs(base[:,0]-base[:,1]) > 1e-10) & (np.abs(candidate[:,0]-candidate[:,1]) > 1e-10)
    b = base[use].argmax(1) == labels[use]
    c = candidate[use].argmax(1) == labels[use]
    fixed = int((~b & c).sum())
    broken = int((b & ~c).sum())
    n = fixed + broken
    p = min(1, 2*sum(comb(n, i) for i in range(min(fixed, broken)+1))/2**n)
    return dict(n=int(use.sum()), fixed=fixed, broken=broken, paired_p=float(f"{p:.6g}"))


def accuracy(logits, y):
    # Argmax ties count half for rating-only controls.
    d = logits[:, 0] - logits[:, 1]
    tied = np.isclose(d, 0, atol=1e-10, rtol=0)
    hit = int(np.sum(((d < 0) == y) & ~tied))
    return dict(hits=hit, ties=int(tied.sum()), credit=hit+float(tied.sum())/2)


def main():
    root = Path("build")
    library = root / "library"
    meta = json.loads((library / "current.json").read_text())
    buf = (library / (meta["sha256"]+".f32")).read_bytes()
    assert digest(buf) == meta["sha256"]
    params = unpack(buf)
    q = load_logits(root / "qwen.jsonl")
    fari = json.loads((root / "fari.json").read_text())
    dev, dx, dy = read("dev")
    cal = logit_rows(q, "dev", dev)
    prior = np.array([r["prior"] for r in fari["dev"]])
    np.testing.assert_allclose(prior, forward(params, dx)[-1], atol=1e-10)
    grid = (0, .0625, .125, .25, .5, 1, 2, 4)
    loss, a, b = min((metrics(u*cal+v*prior, dy)["loss"], u, v)
                     for u in grid for v in grid if u or v)
    # Freeze all choices before evaluating the test panel.
    test, x, y = read("test")
    train_keys = {r["key"] for r in read("train")[0]}
    assert len(train_keys.union(r["key"] for r in dev+test)) == len(train_keys)+len(dev)+len(test)
    base = logit_rows(q, "test", test)
    scores = {k:np.array([r[k] for r in fari["test"]]) for k in ("ember","raw","prior")}
    np.testing.assert_allclose(scores["prior"], forward(params, x)[-1], atol=1e-10)
    scores.update(teacher=np.array([r["teacher"] for r in test]), qwen=base,
                  fixed=base+scores["prior"], calibrated=a*base+b*scores["prior"],
                  shuffled=forward(unpack((root / "shuffled.f32").read_bytes()), x)[-1],
                  avoid_jump=-x[:, :, 12])
    scores["with_search"] = scores["prior"] + 4*scores["ember"]
    report = dict(qwen_revision=REV, sha256=meta["sha256"], test=len(test), first_move=int((y==0).sum()),
                  dev=dict(n=len(dev), qwen_scale=a, policy_scale=b, loss=loss),
                  scores={k:accuracy(v, y) for k,v in scores.items()},
                  versus_qwen={k:paired(base,scores[k],y) for k in ("prior","fixed","calibrated")},
                  versus_prior={k:paired(scores["prior"], scores[k], y) for k in ("fixed","calibrated")})
    stages = json.loads((root / "stages.json").read_text())
    for info in stages:
        data = (root / f"stage-{info['actors']}.f32").read_bytes()
        info.update(sha256=digest(data), test=metrics(forward(unpack(data),x)[-1], y))
    report["stages"] = stages
    report["inputs"] = {}
    for split in ("train","dev","test"):
        data = (root / (split+".json")).read_bytes()
        report["inputs"][split] = dict(**json.loads(data)["meta"], sha256=digest(data))
    (root/"report.json").write_text(json.dumps(report,indent=2)+"\n")
    print("Test credit", {k:v["credit"] for k,v in report["scores"].items()})
    print("Dev calibration", report["dev"])
    print("Vs Qwen", report["versus_qwen"], "vs prior", report["versus_prior"])


if __name__ == "__main__":
    main()
