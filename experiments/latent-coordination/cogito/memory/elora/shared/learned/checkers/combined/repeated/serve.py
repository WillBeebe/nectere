"""Execute in a new folder with the original memory and model linked."""
import json
from pathlib import Path
import os
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
from run import launch, query, send, prompt, finish, gpu, save


def main():
    os.umask(0o077)
    assert __debug__ and not Path("roll").exists()
    template=json.loads(Path("model.json").read_bytes())["template"]
    print(gpu(),flush=True)
    m=launch("./wide","qwen.gguf")
    try:
        assert json.loads(m.stdout.readline())["clients"]==1000
        query(m,prompts=[prompt(dict(Keys=[0,10],Rates=[90,10]),False,template)])
        sim=launch("./experiment")
        calls=[]
        try:
            for line in sim.stdout:
                req=json.loads(line)
                assert req["seed"]==95101 and req["arm"]=="hybrid"
                res=query(m,prompts=[prompt(q,False,template) for q in req["items"]])
                assert len(req["items"])==res["resident"]==len(res["rows"])
                picks=[int(r["logits"][1]>r["logits"][0]) for r in res["rows"]]
                send(sim,picks)
                calls.append(dict(request=req,result=res,picks=picks))
                print("batch",len(calls),len(picks),flush=True)
        finally:
            finish(sim)
        save("roll/calls.json",calls)
    finally:
        finish(m)
    print(gpu())


if __name__=="__main__":
    main()
