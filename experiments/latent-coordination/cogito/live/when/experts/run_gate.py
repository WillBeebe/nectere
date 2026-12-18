"""Run the saved two-stage router on A/B/C/D questions. Use one JSON object per line."""
import argparse
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent


def prompt(row):
    options = row["options"]
    question = row["question"]
    if not isinstance(question, str) or not question.strip():
        raise ValueError("Provide a question")
    if (not isinstance(options, list) or len(options) != 4 or
            not all(isinstance(x, str) and x.strip() for x in options) or
            len({x.strip() for x in options}) != 4):
        raise ValueError("Provide four distinct option strings")
    choices = " ".join(f"{letter}. {answer}" for letter, answer in zip("ABCD", options))
    return f"{question}\n{choices}\nReply with the correct letter only."


def checkpoint():
    doc = json.loads((ROOT / "study.json").read_text())
    weights = ROOT / "gates.safetensors"
    for filename, key in [(weights, "sha256"), (ROOT / "public_benchmark.py", "source")]:
        if hashlib.sha256(filename.read_bytes()).hexdigest() != doc[key]:
            raise ValueError(f"File differs from the saved study: {filename}")
    return doc, weights


def start():
    doc, weights = checkpoint()
    import torch
    from safetensors.torch import load_file
    from public_benchmark import Expert, REVISIONS, STAGES, choose
    if doc["models"] != REVISIONS or set(map(int, doc["settings"])) != set(STAGES):
        raise ValueError("Model or routing stages do not match training")
    state = load_file(str(weights), device="cuda:0")
    gates = {k: (state[f"weight_{k}"], state[f"bias_{k}"][0],
                 doc["settings"][str(k)]["threshold"]) for k in STAGES}
    small, big = Expert("8B"), Expert("14B")
    small.attach()

    @torch.inference_mode()
    def predict(text):
        pair = small.encode(text), big.encode(text)
        answer, stage = choose(small, big, pair, gates)
        return {"answer": "ABCD"[answer], "model": "14B" if stage else "8B",
                "referred_at_layer": stage or None}

    return predict


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true",
                        help="Verify files and format prompts offline, without loading models.")
    args = parser.parse_args()
    checkpoint()
    predict = None
    for line in sys.stdin:
        if not line.strip():
            continue
        text = prompt(json.loads(line))
        if args.check:
            print(text)
            continue
        if predict is None:
            predict = start()
        print(json.dumps(predict(text)), flush=True)


if __name__ == "__main__":
    main()
