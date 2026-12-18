"""One isolated forward pass per distinct prefix and evidence packet."""
import hashlib
import json
from pathlib import Path
import sys
import time
from mlx_lm import load
import mlx.core as mx

folder = Path(sys.argv[1])
for file, digest in (("model.safetensors","f2d29621aab300336ad645567ff38c42aac755513006ef4e8a579cf7ef5256d8"),
                     ("tokenizer.json","aeb13307a71acd8fe81861d94ad54ab689df773318809eed3cbe794b4492dae4")):
    with (folder / file).open("rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != digest:
            raise ValueError(file)

model, tok = load(str(folder))
abc = [tok.encode(c,add_special_tokens=False) for c in "ABC"]
assert all(len(a)==1 for a in abc)
target = mx.array([a[0] for a in abc])
jobs = []
for key, prompt in json.loads(Path("build/prompts.json").read_text()):
    assert hashlib.sha256(prompt.encode()).hexdigest() == key
    ids = tok.apply_chat_template([{"role":"user","content":prompt}],tokenize=True,
                                  enable_thinking=False,add_generation_prompt=True)
    jobs.append((key,getattr(ids,"input_ids",ids)))
jobs.sort(key=lambda j:len(j[1]))
start=time.monotonic()
with open("build/logits.jsonl","w") as f:
    for pos in range(0,len(jobs),8):
        rows=jobs[pos:pos+8]
        lengths=[len(ids) for _,ids in rows]
        x=mx.array([ids+[0]*(max(lengths)-len(ids)) for _,ids in rows])
        h=model.model(x)[mx.arange(len(rows)),mx.array(lengths)-1]
        z=model.lm_head(h)[:,target].astype(mx.float32)
        for (key,ids),logits in zip(rows,z.tolist(),strict=True):
            print(json.dumps([key,len(ids),logits]),file=f)
        f.flush()
        if pos%96==0: print(pos+len(rows),round(time.monotonic()-start,2),flush=True)
print("done",len(jobs),round(time.monotonic()-start,2),mx.get_peak_memory())
