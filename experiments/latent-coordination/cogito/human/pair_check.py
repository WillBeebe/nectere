"""Replay two different digit slots together. These are splices, not fluent speech."""
import json
import os
from collections import Counter
from pathlib import Path

import torch

from ear import ROOT, RATE, read_pcm
from pair import split_words
from pipeline import CONTEXTS, Conversation, decide, unpack, lab


@torch.inference_mode()
def score(chat, speaker, seed):
    rng = torch.Generator().manual_seed(seed)
    items = [(d, read_pcm(Path(os.environ['FSDD'])/'recordings'/f'{d}_{speaker}_{n}.wav'))
             for d in range(1, 8) for n in range(50)]
    lessons = unpack(CONTEXTS)
    report = {k:Counter(pairs=175, segmented=0, exact=0, accepted=0, accepted_exact=0,
                        route_trials=0, routes_correct=0) for k in ('separate','joined')}
    for i, j in torch.randperm(len(items), generator=rng).view(-1,2):
        (a, x), (b, y) = items[i], items[j]
        gap = int(torch.randint(240, 481, (1,), generator=rng))
        recording = bytes(2 * RATE // 4) + x + bytes(gap * 16) + y
        expected = decide(chat.listener, lessons, torch.tensor([[a,b]]))
        for name, row in report.items():
            clips = [x,y]
            if name == 'joined':
                try:
                    clips = split_words(recording[:RATE*6].ljust(RATE*6, b'\0'))
                except ValueError:
                    continue
            row['segmented'] += 1
            digits, _, accepted, _ = zip(*(chat.hear(c) for c in clips))
            exact = digits == (a,b)
            row['exact'] += int(exact)
            if all(accepted):
                row['accepted'] += 1
                row['accepted_exact'] += int(exact)
                routes = decide(chat.listener, lessons, torch.tensor([digits]))
                received = chat.wire.batch(routes)
                row['route_trials'] += len(lessons)
                row['routes_correct'] += int((expected == received).sum())
    return report


if __name__ == '__main__':
    torch.set_num_threads(1)
    chat = Conversation(speak=False)
    try:
        before = lab.fingerprint(chat.listener)
        report = {name:score(chat, name, 9103+i) for i,name in enumerate(('jackson','lucas'))}
        assert before == lab.fingerprint(chat.listener)
    finally:
        chat.close()
    results = json.dumps(report, indent=2)
    print(results)
    (ROOT/'pairs.json').write_text(results+'\n')
