"""Cross-check the exported ES modules against the frozen Python model, with no refit."""
from base64 import b64encode
from pathlib import Path
import hashlib
import json
import subprocess
import tempfile

import numpy as np

from export_js import HERE, export
from pilot import classify, features, pcm
from render import DIGITS, VOICES, RATES, UNKNOWN, synthesize
from concurrent.futures import ThreadPoolExecutor


NODE = """
import {readFileSync} from 'node:fs';
import {recognize} from './ear.mjs';
const rows = JSON.parse(readFileSync(0, 'utf8'));
const out = rows.map(s => {
  const bytes = Buffer.from(s,'base64');
  const x = new Float32Array(bytes.length / 4);
  for (let i=0;i<x.length;i++) x[i]=bytes.readFloatLE(4*i);
  return recognize(x);
});
console.log(JSON.stringify(out));
"""


def check(root, rows):
    checkpoint = HERE/"digits.npz"
    report = json.loads((HERE/"results.json").read_text())
    assert report["npz_sha256"] == hashlib.sha256(checkpoint.read_bytes()).hexdigest()
    assert export(checkpoint) == (HERE/"digits.mjs").read_text()
    with np.load(checkpoint) as model:
        weights = [model[name] for name in ("w","b","v","c")]
        threshold = float(model["threshold"])
    clips = [pcm(root,r) for r in rows]
    clips += [np.zeros(n,dtype=np.float32) for n in (0,399,400,16000)]
    inputs = [b64encode(x.astype("<f4").tobytes()).decode("ascii") for x in clips]
    proc = subprocess.run(["node","--input-type=module","-e",NODE],input=json.dumps(inputs),
                          text=True,capture_output=True,check=True,cwd=HERE)
    outputs = json.loads(proc.stdout)
    errors = []
    accepted = 0
    for x, answer in zip(clips,outputs,strict=True):
        f = features(x)
        if f is None:
            assert answer is None
            continue
        label, confidence = classify(f,weights)
        assert answer["digit"] == DIGITS.index(label)+1
        assert answer["accepted"] == (confidence >= threshold)
        errors.append(abs(answer["confidence"]-confidence))
        accepted += answer["accepted"]
    assert len(errors) == len(rows) == 204 and max(errors) < 1e-4
    return {"model_sha256": report["npz_sha256"], "audio_matched":len(errors),
            "null_matched":len(outputs)-len(errors), "max_abs_score_difference":max(errors),
            "matched_gate_accepts":accepted, "matched_gate_rejects":len(errors)-accepted,
            "runtime":subprocess.check_output(["node","--version"],text=True).strip()}


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir=HERE) as tmp:
        jobs = [(voice,rate,word) for voice in VOICES["test"] for rate in RATES
                for word in DIGITS+UNKNOWN["test"]]
        with ThreadPoolExecutor(max_workers=3) as pool:
            rows = list(pool.map(synthesize,[(Path(tmp)/f"{i:04d}.wav","test",*args)
                                              for i,args in enumerate(jobs)]))
        print(json.dumps(check(Path(tmp),rows), indent=2))
