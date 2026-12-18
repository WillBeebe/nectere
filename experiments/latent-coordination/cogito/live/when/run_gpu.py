"""Resident GPU job, polling for Nectere-reviewed synthetic panels."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import time

import peft
import torch
import transformers
from policy import REVS, LABELS, messages, training, validate, normalized, timer

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def publish(name, data):
    name = Path(name)
    tmp = name.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2)+"\n")
    os.replace(tmp, name)


def quantiles(values):
    return {"median_ms": round(statistics.median(values), 3),
            "min_ms": round(min(values), 3), "max_ms": round(max(values), 3)}


def timed(call):
    torch.cuda.synchronize()
    start = time.perf_counter_ns()
    value = call()
    torch.cuda.synchronize()
    return value, (time.perf_counter_ns()-start)/1e6


@torch.no_grad()
def profile(model, example):
    # Full causal prefill, then an append to that exact prefix. No generation loop.
    out = []
    for n in (256, 1024, 4096, 8192):
        ids = (example * (n//len(example)+2))[-n:]
        x = torch.tensor([ids], device="cuda")
        fresh, cached = [], []
        torch.cuda.reset_peak_memory_stats()
        for i in range(6):
            def fwd(a, cache=None):
                return model(a, past_key_values=cache, logits_to_keep=1, use_cache=True)
            y, full_ms = timed(lambda: fwd(x))
            full = y.logits[0, -1].argmax().item()
            del y
            cache = fwd(x[:, :-16]).past_key_values
            n_cache = sum(t.numel()*t.element_size() for layer in cache.layers
                          for t in (layer.keys, layer.values))
            y, suffix_ms = timed(lambda: fwd(x[:, -16:], cache))
            same = y.logits[0, -1].argmax().item() == full
            assert cache.get_seq_length() == n
            total = sum(t.numel()*t.element_size() for layer in cache.layers
                        for t in (layer.keys, layer.values))
            del cache, y
            if i:
                fresh.append(round(full_ms, 4))
                cached.append(round(suffix_ms, 4))
        row = dict(tokens=n, kv_bytes=total, prefix_bytes=n_cache,
                   peak_allocated_bytes=torch.cuda.max_memory_allocated(),
                   full=quantiles(fresh), append16=quantiles(cached),
                   fresh_ms=fresh, cached_ms=cached, same_top_token=same)
        print("profile", row, flush=True)
        out.append(row)
    return out


def main(size):
    torch.manual_seed(552)
    start = time.monotonic()
    name = "Qwen/Qwen3-"+size
    tokenizer = transformers.AutoTokenizer.from_pretrained(name, revision=REVS[size])
    tokenizer.padding_side = "left"
    model = transformers.AutoModelForCausalLM.from_pretrained(
        name, revision=REVS[size], use_safetensors=True, dtype=torch.bfloat16,
        attn_implementation="sdpa", device_map={"":0}).eval()
    actions = [tokenizer.encode(c, add_special_tokens=False) for c in "ABCDE"]
    assert all(len(a)==1 for a in actions)
    index = torch.tensor([a[0] for a in actions], device="cuda")
    train = training()
    seen = set(map(normalized, train))
    def encode(r):
        return tokenizer.apply_chat_template(messages(r), tokenize=True, add_generation_prompt=True,
                                             enable_thinking=False)
    def batch(rows):
        ids = [encode(r) for r in rows]
        assert max(map(len, ids)) < 512
        xs = tokenizer.pad({"input_ids":ids}, padding=True, return_tensors="pt").to("cuda")
        position = (xs.attention_mask.cumsum(dim=1)-1).clamp(min=0)
        return dict(input_ids=xs.input_ids, attention_mask=xs.attention_mask, position_ids=position,
                    logits_to_keep=1, use_cache=False)
    def scores(xs):
        return model(**xs).logits[:, -1].float().index_select(1,index)
    def decisions(rows):
        logits = torch.cat([scores(batch(rows[i:i+8])) for i in range(0,len(rows),8)])
        prob = logits.softmax(-1)
        return [{"raw": LABELS[p.index(max(p))],
                 "action": max(LABELS[3:] if r["playing"] else LABELS[:3],
                               key=lambda l: p[LABELS.index(l)]),
                 "p": [round(x, 6) for x in p]} for r,p in zip(rows, prob.tolist())]
    cfg = model.config
    meta = dict(model=name, revision=REVS[size], gpu=torch.cuda.get_device_name(),
                versions=[torch.__version__,transformers.__version__,peft.__version__],
                seed=552, actions=LABELS, action_ids=index.tolist(),
                train_rows=len(train), distinct_train=len(seen),
                weights=sum(p.numel() for p in model.parameters()),
                loaded_bytes=torch.cuda.memory_allocated(),
                layers=cfg.num_hidden_layers, kv_heads=cfg.num_key_value_heads,
                head_dim=cfg.head_dim, source={p:digest(p) for p in ["run_gpu.py","policy.py"]})
    print("loaded",meta, flush=True)
    if Path("trained.json").exists():
        recorded=json.loads(Path("trained.json").read_text())
        assert recorded["adapter_sha256"]==digest("adapter/adapter_model.safetensors")
        assert recorded["model"]==name
        model = peft.PeftModel.from_pretrained(model,"adapter").eval()
    else:
        meta["profile"] = profile(model, encode(train[0]))
        publish("profile.json",meta)
        layers = list(range(cfg.num_hidden_layers-8,cfg.num_hidden_layers))
        config = peft.LoraConfig(r=8, lora_alpha=16, target_modules=["q_proj","v_proj"],
                                layers_to_transform=layers, task_type="CAUSAL_LM",lora_dropout=0.0)
        model = peft.get_peft_model(model, config)
        model.train()
        params = [p for p in model.parameters() if p.requires_grad]
        opt = torch.optim.AdamW(params,lr=0.00015)
        meta["trained"]=sum(p.numel() for p in params)
        losses = []
        torch.cuda.reset_peak_memory_stats()
        training_start=time.monotonic()
        for i in range(0,len(train),8):
            rows=train[i:i+8]
            targets=torch.tensor([LABELS.index(r["label"]) for r in rows],device="cuda")
            opt.zero_grad(set_to_none=True)
            loss = torch.nn.functional.cross_entropy(scores(batch(rows)),targets)
            if not torch.isfinite(loss):
                raise ValueError("nonfinite loss")
            loss.backward()
            torch.nn.utils.clip_grad_norm_(params,1.0)
            opt.step()
            losses.append(round(loss.item(), 6))
            if len(losses)%15==0:print("step",len(losses),statistics.mean(losses[-15:]),flush=True)
        model.eval()
        meta.update(steps=len(losses),losses=losses,train_peak_bytes=torch.cuda.max_memory_allocated(),
                    train_seconds=round(time.monotonic()-training_start,2))
        model.save_pretrained("adapter", safe_serialization=True,save_embedding_layers=False)
        meta["adapter_sha256"]=digest("adapter/adapter_model.safetensors")
        with torch.no_grad():
            for count in [1,16,100]:
                xs=batch(train[:count])
                latency=[]
                for j in range(8):
                    _, ms=timed(lambda: scores(xs).argmax(dim=1))
                    if j:latency.append(round(ms,4))
                meta["batch_"+str(count)] = dict(**quantiles(latency),samples=latency,
                                                tokens_per_row=xs["input_ids"].shape[1])
        meta["seconds_before_evaluation"]=round(time.monotonic()-start,2)
        publish("trained.json",meta)
    done = set()
    print("ready for panels",flush=True)
    while time.monotonic()-start < 1800:
        for path in sorted(Path("inbox").glob("*.json")):
            if path.stem in done:continue
            packet=json.loads(path.read_text())
            rows=packet["rows"]
            validate(rows)
            assert packet["status"]=="accepted"
            with torch.no_grad():
                with model.disable_adapter():
                    base=decisions(rows)
                fitted=decisions(rows)
                muted=decisions([dict(r,context="") for r in rows])
                no_gap=decisions([dict(r,quiet_ms=550) for r in rows])
            predictions=dict(base=base,trained=fitted,no_context=muted,fixed_gap=no_gap)
            counts={k:sum(p["action"]==r["label"] for p,r in zip(v,rows)) for k,v in predictions.items()}
            counts["timer"]=sum(timer(r)==r["label"] for r in rows)
            publish("out/"+path.name,dict(panel=path.stem,sha256=packet["sha256"],
                    swarm=packet["swarm"], task=packet["task"],n=len(rows),counts=counts,
                    overlap=[i for i,r in enumerate(rows) if normalized(r) in seen],
                    predictions=predictions))
            print("scored",path.name,counts,flush=True)
            done.add(path.stem)
        if len(done)==5:break
        time.sleep(2)


if __name__ == "__main__":
    p=argparse.ArgumentParser()
    p.add_argument("size",choices=list(REVS))
    main(p.parse_args().size)
