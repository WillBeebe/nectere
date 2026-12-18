"""Small synthetic-only Qwen3 adaptation on CUDA. Export a portable MLX adapter."""
from pathlib import Path
import hashlib
import json
import random
import time

from corpus import data

MODEL = "Qwen/Qwen3-4B-Instruct-2507"
REV = "cdbee75f17c01a7cc42f958dc650907174af0554"
LAYERS, RANK, SCALE = 12, 8, 2
KEYS = ["self_attn.q_proj", "self_attn.v_proj"]
SEED, BATCH, LR = 109, 4, 0.0001


def pack(rows, tok):
    sequences = []
    for ex in rows:
        messages = ex["messages"]
        prompt = tok.apply_chat_template(messages[:-1], tokenize=True, add_generation_prompt=True)
        full = tok.apply_chat_template(messages, tokenize=True)
        assert full[:len(prompt)] == prompt and len(prompt) < len(full) <= 256
        sequences.append((full, len(prompt)))
    return sequences


def batch(rows, tok):
    import torch
    width = max(len(ids) for ids, _ in rows)
    xs, masks, ys = [], [], []
    for ids, start in rows:
        n = width - len(ids)
        xs.append(ids + [tok.pad_token_id] * n)
        masks.append([1] * len(ids) + [0] * n)
        ys.append([-100] * start + ids[start:] + [-100] * n)
    return dict(zip(("input_ids", "attention_mask", "labels"),
                    (torch.tensor(a, device="cuda") for a in (xs, masks, ys))))


def save_mlx(model, dest):
    from safetensors.torch import save_file
    tensors = {}
    for key, value in model.named_parameters():
        if not value.requires_grad:
            continue
        stem, tail = key.removeprefix("base_model.model.").split(".lora_")
        assert stem.startswith("model.layers.") and tail in ("A.default.weight", "B.default.weight")
        # PEFT uses row outputs. MLX multiplies input on the right by A then B.
        tensors[stem + ".lora_" + tail[0].lower()] = value.detach().T.half().cpu().contiguous()
    assert len(tensors) == LAYERS * len(KEYS) * 2
    dest.mkdir(exist_ok=True, parents=True)
    save_file(tensors, dest / "adapters.safetensors")
    config = dict(fine_tune_type="lora", num_layers=LAYERS,
                  lora_parameters=dict(keys=KEYS, rank=RANK, scale=SCALE, dropout=0.))
    (dest / "adapter_config.json").write_text(json.dumps(config, indent=2) + "\n")
    return hashlib.sha256((dest / "adapters.safetensors").read_bytes()).hexdigest()


def main():
    import torch
    import transformers, peft
    from transformers import AutoModelForCausalLM, AutoTokenizer
    from peft import LoraConfig, get_peft_model
    start = time.monotonic()
    torch.manual_seed(SEED)
    random.seed(SEED)
    tok = AutoTokenizer.from_pretrained(MODEL, revision=REV)
    train, valid = [pack(rows, tok) for rows in data()]
    base = AutoModelForCausalLM.from_pretrained(MODEL, revision=REV, torch_dtype=torch.bfloat16,
                                               use_safetensors=True, attn_implementation="sdpa").to("cuda")
    base.config.use_cache = False
    n = base.config.num_hidden_layers
    cfg = LoraConfig(r=RANK, lora_alpha=RANK*SCALE, lora_dropout=0., target_modules=KEYS,
                     layers_to_transform=list(range(n-LAYERS,n)), task_type="CAUSAL_LM")
    model = get_peft_model(base, cfg)
    params = [p for p in model.parameters() if p.requires_grad]
    opt = torch.optim.AdamW(params, lr=LR)
    summary = dict(model=MODEL, revision=REV, gpu=torch.cuda.get_device_name(), seed=SEED,
                   torch=torch.__version__, transformers=transformers.__version__, peft=peft.__version__,
                   trainable=sum(p.numel() for p in params), batch_size=BATCH, lr=LR,
                   examples=len(train), validation=len(valid), checkpoints=[])
    print(summary, flush=True)

    @torch.no_grad()
    def report(step):
        model.eval()
        loss, tokens = 0., 0
        for i in range(0, len(valid), BATCH):
            args = batch(valid[i:i+BATCH], tok)
            count = int((args["labels"] != -100).sum())
            loss += count * model(**args).loss.item()
            tokens += count
        info = dict(step=step, validation_nll=loss/tokens, seconds=round(time.monotonic()-start, 2))
        if step:
            info["mlx_sha256"] = save_mlx(model, Path(f"out/{step}"))
        summary["checkpoints"].append(info)
        Path("gpu-run.json").write_text(json.dumps(summary, indent=2)+"\n")
        print(info, flush=True)
        model.train()

    report(0)
    for i in range(0, len(train), BATCH):
        opt.zero_grad(set_to_none=True)
        loss = model(**batch(train[i:i+BATCH], tok)).loss
        if not torch.isfinite(loss):
            raise ValueError("Nonfinite loss")
        loss.backward()
        torch.nn.utils.clip_grad_norm_(params, 1.)
        opt.step()
        if (i//BATCH + 1) in (25, 50):
            report(i//BATCH + 1)


if __name__ == "__main__":
    main()
