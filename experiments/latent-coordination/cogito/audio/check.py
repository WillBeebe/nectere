"""Check the saved measurements and the reconstructed turn using the Python stdlib."""
from pathlib import Path
from statistics import median
import json
import wave

root = Path(__file__).resolve().parent


def load(name):
    return json.loads((root / name).read_text())


def duration(name):
    with wave.open(str(root / name)) as f:
        return f.getnframes() * 1000 / f.getframerate()


wire = load('context/results.json')
encoded = load('bpe.json')['cases']
assert encoded['compact_json']['text'] == wire['json']
assert encoded['english']['text'] == wire['english']
for row in encoded.values():
    assert len(row['ids']) == row['tokens']
    assert len(row['text'].encode('utf8')) == row['utf8_bytes']
for row in wire['measurements'].values():
    assert row['signed_bytes'] == sum(row['signed_packet_bytes'])
    assert row['uint16_bytes'] == 2 * row['tokens']
assert duration('native/answer.wav') == 8
assert duration('native/lesson.wav') == 24
weights = load('../lessons/results.json')['runs'][0]['hash_before']
hashes = {}
for mode in ['cold','warm']:
    data = load(mode + '/results.json')
    assert data['frozen_weights'] == weights
    for delay, group in data['results'].items():
        s, rows = group['summary'], group['cases']
        assert s['total'] == len(rows) == 10
        assert len({r['name'] for r in rows}) == len(rows)
        for key in ('early', 'correct_route', 'exact'):
            assert s[key] == sum(r[key] for r in rows)
        for r in rows:
            assert r['pcm_sha256'] == hashes.setdefault(r['name'], r['pcm_sha256'])
            assert r['early'] == (r['end_ms'] < r['speech_end_ms'])
            assert r['exact'] == (not r['early'] and r['slots'] == r['expected'])
            x,y = r['expected']
            assert r['correct_route'] == (not r['early'] and r['route'] == int(x>=2)+int(y>=7))
            assert all(e['ms'] <= r['end_ms'] for e in r['changes'])
            if s['realtime']:
                assert r['decision_ms'] >= r['end_ms']
                assert r['reply_ready_ms'] > r['decision_ms']
                if r['exact']:
                    approx = r['reply_ready_ms'] - r['speech_end_ms'] + r['lead_silence_ms']
                    assert abs(approx - r['speak_after_ms']) <= 0.02
        for key, stats in s.items():
            if isinstance(stats, dict):
                vals = [r[key] for r in rows if key in r]
                assert len(vals) == stats['count']
                assert abs(median(vals) - stats['median']) < 0.011
        if s['realtime']:
            case = next(r for r in rows if r['name']=='Samantha-late_fix')
            assert case['reply_ready_ms'] < duration(mode+'/late-fix.wav') < case['reply_ready_ms']+3000
            print(mode, s['exact'], 'of', s['total'], s['speak_after_ms']['median'], 'ms')
print("Checked shared inputs, model digest, response timing, WAVs and token accounting.")
