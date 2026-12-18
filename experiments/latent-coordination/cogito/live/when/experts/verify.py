"""Offline validation of test prompts, decisions and deployed branch counts."""
import ast
import hashlib
import json
import random
import struct
from types import SimpleNamespace

from analyze import analyze, ROOT
from run_gate import checkpoint, prompt


def sha(name):
    return hashlib.sha256((ROOT/name).read_bytes()).hexdigest()


def offline(script, names):
    # Load just the pure functions from the pinned GPU code without importing torch.
    tree = ast.parse((ROOT/script).read_text())
    body = [node for node in tree.body if isinstance(node, (ast.FunctionDef, ast.ClassDef))
            and node.name in names]
    namespace = {"random": random}
    exec(compile(ast.Module(body=body, type_ignores=[]), script, "exec"), namespace)
    return SimpleNamespace(**{name:namespace[name] for name in names})


def check_branch(api):
    calls = []
    gates = object()

    def early(ids):
        assert small.gates is gates and ids == [[1]]
        calls.append("8B")
        if stage:
            raise api.Consult(stage)
        return SimpleNamespace(argmax=lambda: 1)

    def late(ids):
        assert small.gates is None and ids == [[2]]
        calls.append("14B")
        return SimpleNamespace(argmax=lambda: 3)

    small, big = SimpleNamespace(forward=early), SimpleNamespace(forward=late)
    for stage in (0, 12, 28, 0):
        calls.clear()
        action, referral = api.choose(small, big, ([1], [2]), gates)
        assert small.gates is None and referral == stage
        assert action == (3 if stage else 1)
        assert calls == (["8B", "14B"] if stage else ["8B"])
    assert prompt({"question": "Q?", "options": list("1234")}) == (
        "Q?\nA. 1 B. 2 C. 3 D. 4\nReply with the correct letter only.")


def main():
    checkpoint()
    raw=(ROOT/"gates.safetensors").read_bytes()
    n=struct.unpack("<Q",raw[:8])[0]
    header=json.loads(raw[8:8+n])
    assert set(header)=={"weight_12","weight_28","bias_12","bias_28"}
    assert all(v["dtype"]=="F32" for v in header.values())
    assert all(v["shape"]==([4096] if k.startswith("weight") else [1]) for k,v in header.items())
    assert len(raw)-8-n == 8194*4
    api=offline("public_benchmark.py", {"make", "Consult", "choose"})
    check_branch(api)
    variant=offline("transfer_test.py", {"variant"}).variant
    seen=set()
    rendered=set()
    for seed,count in [(82431,600),(198256,150),(724055,200),(9200761,500)]:
        samples=api.make(seed,count)
        prompts={x[0] for x in samples}
        assert len(prompts)==count and not prompts.intersection(seen)
        seen.update(prompts)
        actual={variant(q) for q in prompts} if count==500 else prompts
        assert len(actual)==count and not actual.intersection(rendered)
        rendered.update(actual)
        if count not in (200,500): continue
        doc,source,output=(("study.json","public_benchmark.py","summary.json") if count==200
                          else ("shift.json","transfer_test.py","transfer-summary.json"))
        study=json.loads((ROOT/doc).read_bytes())
        assert study["sha256"]==sha("gates.safetensors")
        assert study["source"]==sha(source)
        summary=analyze(study)
        assert json.loads(json.dumps(summary))==json.loads((ROOT/output).read_bytes())
        for item,(_,target,kind) in zip(study["rows"],samples,strict=True):
            assert item["target"]==target and item["kind"]==kind
        print(doc,count,"answers, branches, targets and file hashes checked")
    print(len(seen),"distinct questions before and after rewording. Routing checks passed.")


if __name__=="__main__":
    main()
