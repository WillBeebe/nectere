"""Test a spoken-language readout from exact retrieval vs a perturbed retrieval."""
import json
from pathlib import Path
import sys
import torch
from transformers import AutoModelForCausalLM,AutoTokenizer
from policy import REVS
from memory import world


@torch.inference_mode()
def main(size):
    name="Qwen/Qwen3-"+size
    tk=AutoTokenizer.from_pretrained(name,revision=REVS[size])
    model=AutoModelForCausalLM.from_pretrained(name,revision=REVS[size],dtype=torch.bfloat16,
            device_map={"":0},use_safetensors=True,attn_implementation="sdpa").eval()
    ix=torch.tensor([tk.encode(c,add_special_tokens=False)[0] for c in "ABCD"],device="cuda")
    summary={}
    for mode in ("correct", "shifted"):
        predictions=[]
        for packet in json.loads(Path("evidence.json").read_text()):
            edges=packet["edges"]
            if mode=="shifted":edges[-1][1]=300+(edges[-1][1]-300+1)%4
            history="".join(f"Object {a} is now in {b}.\n" for a,b in edges)
            text=f"""Each sentence replaces that object's previous location.
Objects can be inside other objects. Follow the latest links to a final room.
{history}
Which room contains object {packet['query']} now? A=300 B=301 C=302 D=303.
Answer with just the single letter."""
            ids=tk.apply_chat_template([{"role":"user","content":text}],add_generation_prompt=True,
                                       enable_thinking=False)
            logits=model(torch.tensor([ids],device="cuda"),logits_to_keep=1,use_cache=False).logits[0,-1]
            choice=int(logits.index_select(0,ix).argmax())
            target=world(packet["seed"],0)[2][-1]-300
            predictions.append(dict(seed=packet["seed"],expected=target,predicted=choice,tokens=len(ids)))
        summary[mode]=predictions
        print(mode,sum(r["expected"]==r["predicted"] for r in predictions),flush=True)
    Path("projection.json").write_text(json.dumps(summary,indent=2)+"\n")


if __name__=="__main__":main(sys.argv[1])
