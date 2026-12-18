"""Use the small Speech Commands validation archive as auxiliary training data.

This is a custom split. The official test recordings never fit the model.
"""
import hashlib
import json
from pathlib import Path
import re
import sys
import tarfile

import duckdb
import torch

from ear import ROOT, fit_book, encode, decode
from train import SEED, corpus, fit, choose_threshold
from transfer import SHA, capture

AUX = '06683ef0761319a415ee516939c64b9b7a20be0b6bb17ce8d2b6e36abe373a46'


def verify(path, sha):
    with path.open('rb') as data:
        if hashlib.file_digest(data, 'sha256').hexdigest() != sha:
            raise ValueError(f'Unexpected recording archive {path}')


def records(path, test):
    verify(path, AUX)
    verify(test, SHA)
    with tarfile.open(test) as archive:
        test_ids = {match[1] for n in archive.getnames()
                    if (match := re.search(r'([a-f0-9]+)_nohash_', n))}
    buckets = [[], []]
    ids = [set(), set()]
    missing = 0
    # Omit the long background recording. All words with one speaker ID stay together.
    db = duckdb.connect(config={'threads': 2})
    rows = db.execute('''SELECT speaker_id, label, audio.bytes FROM read_parquet(?)
                         WHERE label < 35 ORDER BY file''', [str(path)])
    while chunk := rows.fetchmany(128):
        for speaker, label, audio in chunk:
            assert speaker and speaker not in test_ids
            k = int(int(hashlib.sha256(speaker.encode()).hexdigest(), 16) % 5 == 0)
            ids[k].add(speaker)
            x = capture(audio)
            if x is None:
                missing += 1
            else:
                # Place the ten digit categories first. Every other word has its own logit.
                idx = label - 10 if 10 <= label < 20 else label + 10 if label < 10 else label
                buckets[k].append((x, idx))
    db.close()
    assert not (ids[0] & ids[1]) and len(test_ids) == 239
    assert sum(map(len, buckets)) + missing == 9981
    report = dict(archive_sha256=AUX, test_sha256=SHA,
                  train_speakers=len(ids[0]), calibration_speakers=len(ids[1]),
                  test_speakers=len(test_ids), speaker_id_overlap=0, no_speech=missing,
                  train_clips=len(buckets[0]), calibration_clips=len(buckets[1]))
    print(json.dumps(report), flush=True)
    splits = []
    for bucket in buckets:
        xs, ys = zip(*bucket)
        splits.append((torch.stack(xs), torch.tensor(ys)))
    return splits, report


def main(aux, test):
    torch.set_num_threads(3)
    torch.use_deterministic_algorithms(True)
    ((x, y), (dev, targets)), report = records(aux, test)
    # Use the same four training speakers as the original Jackson demo fold.
    original = corpus()
    x = torch.cat([x, original[[0, 3, 4, 5]].flatten(0, 1)])
    y = torch.cat([y, torch.arange(10).repeat_interleave(50).repeat(4)])
    torch.manual_seed(SEED + 1)
    book = fit_book(x)
    net = fit(x, y, book, classes=35)
    with torch.inference_mode():
        probs = net(decode(encode(dev, book), book)).softmax(-1)
        threshold = choose_threshold(probs, targets)
        report.update(threshold=threshold, classes=35, extra_fsdd_clips=2000,
                      parameters=sum(p.numel() for p in net.parameters()))
        print(json.dumps(report), flush=True)
        state = dict(book=book, weights=net.state_dict(), threshold=threshold, classes=35)
        path = ROOT/'expanded.pt'
        if path.exists():
            torch.testing.assert_close(state, torch.load(path, weights_only=True), rtol=0, atol=0)
            print('Expanded model, acoustic vocabulary and threshold match exactly.', flush=True)
        else:
            torch.save(state, path)
        (ROOT/'adaptation.json').write_text(json.dumps(report, indent=2)+'\n')


if __name__ == '__main__':
    main(Path(sys.argv[1]), Path(sys.argv[2]))
