"""Independent test of the fixed probes, using fresh seeds and changed wording."""
from public_benchmark import Expert, make, timed, choose, STAGES, write
from safetensors.torch import load_file
from pathlib import Path
import hashlib, json, torch

def variant(q):
    q=q.replace("What is ", "Calculate ").replace(" times ", " multiplied by ")
    q=q.replace("Links:", "Directed edges:").replace("Starting at ", "Begin at ").replace("Where do you end?", "What is your final node?")
    q=q.replace("Sort these words alphabetically:", "Put this list in alphabetical order:")
    q=q.replace("A clock shows ", "The local time is ").replace("What time in 24-hour format is it ", "Find the 24-hour time ")
    q=q.replace(" arrived before ", " came earlier than ").replace("Who arrived in position ", "Which person was in position ")
    return q.replace("Reply with the correct letter only.","Output A, B, C or D and nothing else.")

@torch.inference_mode()
def run():
    torch.set_num_threads(3)
    source=json.loads(Path("study.json").read_text())
    checkpoint=Path("gates.safetensors")
    assert source["sha256"]==hashlib.sha256(checkpoint.read_bytes()).hexdigest()
    state=load_file(str(checkpoint),device="cuda:0")
    gates={k:(state[f"weight_{k}"],state[f"bias_{k}"][0],source["settings"][str(k)]["threshold"]) for k in STAGES}
    small,big=Expert("8B"),Expert("14B")
    small.attach()
    test=make(9200761,500)
    seen={r[0] for seed,n in [(82431,600),(198256,150),(724055,200)] for r in make(seed,n)}
    assert not {r[0] for r in test}&seen
    print("loaded",flush=True)
    enc=[(small.encode(variant(x[0])),big.encode(variant(x[0]))) for x in test]
    rows=[]
    for i,pair in enumerate(enc):
        (a,k),ms=timed(lambda:choose(small,big,pair,gates))
        rows.append(dict(i=i,stage=k,action=a,graph_ms=ms,tokens=len(pair[0])))
    print("real calls",small.calls,big.calls,flush=True)
    calls=[small.calls,big.calls]
    for i,pair in enumerate(enc):
        zs,ms=timed(lambda:small.forward([pair[0]]).cpu())
        zb,mb=timed(lambda:big.forward([pair[1]]).cpu())
        a,b=int(zs.argmax()),int(zb.argmax())
        assert rows[i]["action"]==(b if rows[i]["stage"] else a)
        rows[i].update(small=a,big=b,small_ms=ms,big_ms=mb,confidence=float(zs.softmax(-1).max()),target=test[i][1],kind=test[i][2])
    write("shift.json",dict(sha256=source["sha256"],source=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            n_test=len(rows),graph_calls=calls,rows=rows))
    print("completed",flush=True)

if __name__=="__main__":run()
