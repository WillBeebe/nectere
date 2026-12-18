"""Teach a frozen planner the meaning of two verbs using short local demonstrations."""

import argparse
import hashlib
import json
import subprocess
from pathlib import Path

import torch
from torch import nn
from torch.nn import functional as F

from study import World, draw, oracle


class Interpreter(nn.Module):
    """Encode a witnessed verb and its effect as a temporary vector per field."""

    def __init__(self):
        super().__init__()
        self.lesson = nn.Sequential(nn.Linear(2, 12), nn.Tanh())
        self.effect = nn.Sequential(nn.Linear(14, 16), nn.ReLU(), nn.Linear(16, 2))

    def forward(self, both, examples):
        # Each row contains an observed verb and its effect for one check.
        z = self.lesson(examples)
        h = z[:, None].expand(-1, both.size(1), -1, -1)
        return self.effect(torch.cat([h, both], -1))


def conventions():
    masks = ((torch.arange(256)[:, None] >> torch.arange(8)) & 1).float()
    hold = masks.sum(-1) == 4
    return masks[~hold], masks[hold]


def encode(x, key):
    pair = torch.stack((x[:, :, 16:24], x[:, :, 24:]), -1)
    return torch.where(key[:, None, :, None].bool(), pair.flip(-1), pair)


def teach(key, gen, teacher=None):
    verb = torch.randint(2, key.shape, generator=gen).float()
    adds = (verb != key).float()
    if teacher is None:
        result = adds
    else:
        # One ready operation starting from a blank state. The teacher's readout
        # supplies the effects. Only the (field, local verb, observed effect) triples travel.
        row = torch.cat((torch.zeros_like(key), torch.zeros_like(key), adds, 1 - adds), -1)
        x = row[:, None].expand(-1, 3, -1)
        _, predicted = teacher.step(teacher.start(x), x[:, :, 8:])
        result = (predicted[:, 0] > 0).float()
    return torch.stack((verb, result), -1)


def fit(seed):
    torch.manual_seed(seed)
    gen = torch.Generator().manual_seed(7000 + seed)
    net = Interpreter()
    inputs, _ = conventions()
    optimizer = torch.optim.Adam(net.parameters(), lr=0.01)
    for _ in range(400):
        key = inputs[torch.randint(len(inputs), (128,), generator=gen)]
        examples = teach(key, gen)
        x = draw(len(key), "cpu", gen)
        y = torch.stack((x[:, :, 16:24], x[:, :, 24:]), -1)
        loss = F.binary_cross_entropy_with_logits(net(encode(x, key), examples), y)
        optimizer.zero_grad()
        loss.backward()
        optimizer.step()
    return net.eval()


def bridge(binary, examples):
    payload = torch.cat((torch.arange(8)[None, :, None].expand(len(examples), -1, 1), examples), -1)
    lessons = payload.int().reshape(-1, 4, 6).tolist()
    reply = json.loads(
        subprocess.check_output(
            [str(binary.resolve())], input=json.dumps({"lessons": lessons}).encode()
        )
    )
    if reply["lessons"] != lessons or reply["verified_frames"] != len(examples) * 4:
        raise ValueError("lesson changed")
    return torch.tensor(reply["lessons"]).reshape(-1, 8, 3)[:, :, 1:].float()


def fingerprint(*models):
    h = hashlib.sha256()
    for m in models:
        for w in m.state_dict().values():
            h.update(w.detach().cpu().contiguous().numpy().tobytes())
    return h.hexdigest()


@torch.inference_mode()
def evaluate(interpreter, teacher, student, binary):
    gen = torch.Generator().manual_seed(2203)
    _, test = conventions()
    lessons = teach(test, gen, teacher)
    opened = bridge(binary, lessons)
    before = fingerprint(interpreter, student)
    # Every convention gets 64 new queries. Each condition uses exactly the same inputs.
    keys = test.repeat_interleave(64, 0)
    x = draw(len(keys), "cpu", gen, True)
    local = encode(x, keys)
    _, value = oracle(x)
    valid = value == value.amax(-1, keepdim=True)
    unique = valid.sum(1) == 1
    rows = {}
    for name, ctx in [
        ("raw", None),
        ("wrong_lesson", opened.roll(1, 0)),
        ("two_frames", opened),
        ("four_frames", opened),
        ("literal", opened),
    ]:
        if ctx is None:
            pair = local
        elif name == "literal":
            # For this intentionally simple family, the two labels are exact inverses.
            decoded = (ctx[:, :, 0] != ctx[:, :, 1]).repeat_interleave(64, 0)
            pair = torch.where(decoded[:, None, :, None], local.flip(-1), local)
        else:
            pred = interpreter(local, ctx.repeat_interleave(64, 0))
            pair = (pred > 0).float()
            if name == "two_frames":
                pair[:, :, 4:] = local[:, :, 4:]
        visible = torch.cat((x[:, :, :16], pair[:, :, :, 0], pair[:, :, :, 1]), -1)
        predicted = torch.cat([student(z) for z in visible.split(64)]).argmax(1)
        ok = valid.gather(1, predicted[:, None]).flatten()
        rows[name] = {
            "correct": int(ok.sum()),
            "unique_correct": int(ok[unique].sum()),
            "decoded_exact": int((visible == x).all(2).all(1).sum()),
        }
    if fingerprint(interpreter, student) != before:
        raise ValueError("weight mutation")
    return {
        "lesson_sets": len(test),
        "signed_frames": 4 * len(test),
        "queries": len(x),
        "unique": int(unique.sum()),
        "teacher_flags_correct": int(
            (lessons[:, :, 1] == (lessons[:, :, 0] != test).float()).sum()
        ),
        "interpreter_parameters": sum(p.numel() for p in interpreter.parameters()),
        "frozen_sha256": before,
        "results": rows,
    }


def read_model(path):
    state = torch.load(path, map_location="cpu", weights_only=True)
    net = World(state["width"])
    net.load_state_dict(state["world"])
    return net.eval()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("student", type=Path)
    p.add_argument("teacher", type=Path)
    p.add_argument("bridge", type=Path)
    p.add_argument("out", type=Path)
    args = p.parse_args()
    torch.set_num_threads(1)
    student = read_model(args.student)
    teacher = read_model(args.teacher)
    if fingerprint(student) == fingerprint(teacher):
        p.error("use independently initialized networks")
    results = {}
    for seed in [61, 79, 113]:
        interpreter = fit(seed)
        results[seed] = evaluate(interpreter, teacher, student, args.bridge)
        print(seed, results[seed], flush=True)
    args.out.write_text(json.dumps(results, indent=2) + "\n")
