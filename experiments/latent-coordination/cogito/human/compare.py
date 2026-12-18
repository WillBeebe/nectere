"""Evaluate the held-out speaker once per fold, then vary only the four lessons."""
import json
import os
from collections import Counter
from pathlib import Path

import torch

from ear import ROOT, STEPS, decode, encode, load
from pipeline import AudioWire, decide, listener, lab, pack, unpack
from train import NAMES, REV, SEED, corpus


def measurements(x, k, book, ear, threshold, wire, student, worlds, lessons):
    rng = torch.Generator().manual_seed(3101 + k)
    labels = torch.arange(10).repeat_interleave(50)
    valid = (labels >= 1) & (labels <= 7)
    tokens = wire.batch(encode(x, book))
    spec = decode(tokens, book)
    probs = ear(spec).softmax(-1)
    scores, guess = probs.max(-1)
    accept = (scores >= threshold) & (guess >= 1) & (guess <= 7)
    perm = torch.rand(len(x), STEPS, generator=rng).argsort(-1)
    scrambled = decode(tokens.gather(1, perm), book)
    # Pair without replacement within each speaker. No recording occurs twice.
    slots = torch.where(valid)[0][torch.randperm(int(valid.sum()), generator=rng)].view(-1, 2)
    expected = labels[slots]
    heard = guess[slots]
    usable = accept[slots].all(-1)
    exact = (heard == expected).all(-1)
    supported = ((heard >= 1) & (heard <= 7)).all(-1)
    target = lab.truth(worlds, expected[None].expand(len(worlds), -1, -1))
    oracle = decide(student, lessons, expected)
    assert torch.equal(target, oracle)
    route = decide(student, lessons, heard[usable])
    recovered = wire.batch(route)
    right = recovered == target[:, usable]
    return Counter(
        recordings=len(x), correct=int((guess == labels).sum()),
        raw_features_same_weights=int((ear(x).argmax(-1) == labels).sum()),
        shuffled_frames_correct=int((ear(scrambled).argmax(-1) == labels).sum()),
        valid=int(valid.sum()), valid_correct=int(((guess == labels) & valid).sum()),
        valid_accepted=int((valid & accept).sum()),
        accepted_correct=int(((guess == labels) & accept).sum()),
        invalid=int((~valid).sum()), invalid_accepted=int((~valid & accept).sum()),
        pairs=len(slots), pair_in_range=int(supported.sum()), pair_correct=int(exact.sum()),
        pairs_accepted=int(usable.sum()), pairs_accepted_correct=int((usable & exact).sum()),
        oracle_routes=target.numel(), accepted_routes=right.numel(), routes_correct=int(right.sum()),
        correct_all_worlds=int(right.all(0).sum()),
        wrong_pairs_with_some_correct_routes=int((~exact[usable] & right.any(0)).sum()),
    )


@torch.inference_mode()
def main():
    torch.set_num_threads(2)
    data = corpus()
    student = listener()
    before = lab.fingerprint(student)
    _, held = lab.worlds()
    teachers = [lab.load(lab.HERE/'models'/f'{seed}.pt')[j] for j,seed in enumerate([263, 587])]
    wire = AudioWire()
    try:
        examples = lab.teach(teachers, lab.traces(held))
        lessons = unpack(wire.batch(pack(examples)))
        assert torch.equal(examples, lessons)
        total = Counter()
        results = {}
        for k, name in enumerate(NAMES):
            path = Path(os.environ['FOLDS']) / f'{name}.pt'
            state = torch.load(path, weights_only=True)
            assert state['test'] == name and state['calibration'] == NAMES[(k+1)%6]
            book, ear, threshold = load(path)
            row = measurements(data[k], k, book, ear, threshold, wire, student, held, lessons)
            total.update(row)
            results[name] = dict(row, threshold=threshold, calibration=state['calibration'])
            print(name, row['correct'], row['pairs_accepted'], row['pairs_accepted_correct'])
    finally:
        wire.close()
    assert before == lab.fingerprint(student) and len(held) == 72
    report = dict(dataset='Free Spoken Digit Dataset', revision=REV, seed=SEED,
                  codes_per_digit=STEPS, prototypes=book.numel()//6, vocabulary_floats=book.numel(),
                  reader_parameters=sum(p.numel() for p in ear.parameters()),
                  listener_parameters=sum(p.numel() for p in student.parameters()),
                  listener_sha256=before, contexts=len(held), totals=total, speakers=results)
    (ROOT/'results.json').write_text(json.dumps(report, indent=2)+'\n')
    print(json.dumps(total, indent=2))


if __name__ == '__main__':
    main()
