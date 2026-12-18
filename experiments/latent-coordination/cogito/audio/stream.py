"""Causal replay of synthetic speech. No microphone, speaker or cloud service."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import re
import statistics
import subprocess
import sys
import tempfile
import time
import wave
from pathlib import Path

import numpy as np
import torch
from pocketsphinx import Decoder

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / 'lessons'))
from model import load, fingerprint
from replay import round_trip, handle

RATE, FRAME, GATE = 16000, 320, 140
MS = FRAME * 1000 // RATE
WORDS = 'zero one two three four five six seven'.split()
GRAMMAR = """#JSGF V1.0;
grammar routing;
<val> = one | two | three | four | five | six | seven;
public <request> = the first number is <val> the second number is <val> [no make that <val>];
"""
PATTERN = re.compile(r'the first number is (\w+) the second number is (\w+)(?: no make that (\w+))?')
# (name, x, first y, silence before y in milliseconds, corrected y, silence before correction)
SCRIPTS = [('normal', 3, 7, 100, None, 0),
           ('pause', 1, 5, 1100, None, 0),
           ('quick_fix', 3, 1, 100, 7, 200),
           ('late_fix', 1, 2, 100, 7, 640),
           ('change_back', 3, 7, 480, 1, 380)]
VOICES = [('Samantha', 180), ('Karen', 165)]
DELAYS = (240, 480, 800)


def read(path):
    with wave.open(str(path), 'rb') as w:
        if (w.getframerate(), w.getsampwidth(), w.getnchannels()) != (RATE, 2, 1):
            raise ValueError("Need mono 16 kHz s16")
        return np.frombuffer(w.readframes(w.getnframes()), dtype='<i2')


def save(path, samples):
    with wave.open(str(path), 'wb') as w:
        w.setparams((1, 2, RATE, 0, 'NONE', 'not compressed'))
        w.writeframes(samples.astype('<i2').tobytes())


def synth(path, voice, speed, text):
    subprocess.run(['say', '-v', voice, '-r', str(speed), '-o', str(path),
                    '--file-format=WAVE', '--data-format=LEI16@16000', text], check=True)
    return read(path)


def rms(x):
    return np.sqrt(np.mean(x.astype('float64')**2, axis=-1))


def trim(samples):
    blocks = np.pad(samples, (0, (-len(samples)) % FRAME)).reshape(-1, FRAME)
    active = np.flatnonzero(rms(blocks) >= GATE)
    if not len(active):
        raise ValueError('No active speech')
    return blocks[active[0]:active[-1]+1].flatten()


def quiet(ms):
    return np.zeros(round(ms * RATE / 1000), dtype='<i2')


def fixtures(folder):
    for voice, speed in VOICES:
        for name, x, y, pause, correction, later in SCRIPTS:
            def line(text):
                return trim(synth(folder / 'input.wav', voice, speed, text))
            left = line(f'The first number is {WORDS[x]}.')
            right = line(f'The second number is {WORDS[y]}.')
            parts = [left, quiet(pause), right]
            if correction is not None:
                parts.extend([quiet(later), line(f'No, make that {WORDS[correction]}.')])
            yield f'{voice}-{name}', np.concatenate(parts), (x, correction or y)


def slots(text):
    match = PATTERN.fullmatch(text)
    if not match:
        return None
    a, b, correction = match.groups()
    if a not in WORDS[1:] or (correction or b) not in WORDS[1:]:
        return None
    return WORDS.index(a), WORDS.index(correction or b)


def decoder():
    d = Decoder(lm=None, samprate=RATE, loglevel='ERROR')
    d.add_jsgf_string('route', GRAMMAR)
    d.activate_search('route')
    return d


def clock():
    return time.perf_counter_ns() / 1e6


@contextmanager
def resident(binary):
    if binary is None:
        yield None
        return
    with subprocess.Popen([str(binary.resolve())], stdin=subprocess.PIPE, stdout=subprocess.PIPE) as p:
        name = p.stdout.readline().decode().strip()
        if not name.startswith('voice '):
            raise RuntimeError("Resident synthesizer failed to start")
        def speak(text):
            p.stdin.write((text + '\n').encode())
            p.stdin.flush()
            blocks, ready, rate = [], None, None
            while True:
                header = p.stdout.readline()
                if not header:
                    raise RuntimeError("Synthesizer ended early")
                n, hz = map(int, header.split())
                if n == 0:
                    break
                if rate not in (None, hz) or hz <= 0 or n < 0:
                    raise ValueError("Invalid PCM stream")
                rate = hz
                piece = np.frombuffer(p.stdout.read(n*2), dtype='<i2')
                if len(piece) != n:
                    raise ValueError("Truncated speech")
                if ready is None:
                    if not np.any(np.abs(piece.astype(np.int32)) > GATE):
                        continue
                    ready = clock()
                blocks.append(piece)
            if ready is None:
                raise ValueError("Empty speech")
            # For the listen-back artifact only. Timing above stops on the first
            # useful PCM block, before waiting for the rest of the utterance.
            raw = np.concatenate(blocks)
            converted = np.interp(np.arange(0,len(raw),rate/RATE), np.arange(len(raw)), raw)
            return converted.astype('<i2'), ready
        speak('Ready.')
        yield speak
        p.stdin.close()
        if p.wait(timeout=10):
            raise ValueError("Synthesizer exited with an error")


def listen(d, samples, wait, decide, paced, directory, speaker):
    # receives audio only. The labels and true endpoint are held by the scorer.
    d.start_utt()
    trace, state, silent, peak_lag = [], None, 0, 0
    t0 = clock()
    for pos in range(0, len(samples), FRAME):
        end = (pos + FRAME) * 1000 // RATE
        if paced:
            time.sleep(max(0, (t0 + end - clock()) / 1000))
            peak_lag = max(peak_lag, clock() - t0 - end)
        block = samples[pos:pos+FRAME]
        silent = silent + MS if rms(block) < GATE else 0
        d.process_raw(block.tobytes(), False, False)
        h = d.hyp()
        text = h.hypstr if h else ''
        if not trace or trace[-1]['text'] != text:
            state = slots(text)
            trace.append({'ms': end, 'text': text, 'slots': state,
                          'route': decide(state) if state else None})
        # A half-finished request waits even during a long gap. A complete
        # provisional pair may be replaced until the silence policy commits.
        if (state and silent >= wait) or silent >= 1600:
            break
    d.end_utt()
    h = d.hyp()
    final = h.hypstr if h else ''
    pair = slots(final)
    route = decide(pair) if pair else None
    decision = clock() - t0
    result = {'end_ms': end, 'final': final, 'slots': pair, 'route': route, 'changes': trace}
    reply = None
    if paced:
        phrase = f'Route {WORDS[route]}.' if route is not None else 'Could you repeat that?'
        if speaker is None:
            reply = synth(directory / 'reply.wav', 'Samantha', 180, phrase)
            ready = clock() - t0
        else:
            reply, ready = speaker(phrase)
            ready -= t0
        loud = np.flatnonzero(np.abs(reply.astype(np.int32)) > GATE)
        if len(loud) == 0:
            raise ValueError('Empty spoken response')
        result.update(decision_ms=round(decision, 2), reply_ready_ms=round(ready, 2),
                      reply_generation_ms=round(ready-decision, 2), peak_feed_lag_ms=round(peak_lag, 2),
                      lead_silence_ms=round(loud[0]*1000/RATE, 2), reply=phrase)
    return result, reply


def grade(row, last, expected):
    x, y = expected
    # Independent oracle for the first lesson episode.
    right = int(x >= 2) + int(y >= 7)
    row.update(expected=expected, speech_end_ms=last, early=row['end_ms'] < last,
               exact=row['slots'] == expected and row['end_ms'] >= last,
               correct_route=row['route'] == right and row['end_ms'] >= last)
    # When did the final correct tuple first become unbroken? Retrospective
    # only. A causal system cannot know whether a later correction is coming.
    since = None
    for event in row['changes']:
        if event['slots'] != expected:
            since = None
        elif since is None:
            since = event['ms']
    if row['exact']:
        row['stable_vs_end_ms'] = (since if since is not None else row['end_ms']) - last
        if 'reply_ready_ms' in row:
            row['decide_after_ms'] = round(row['decision_ms'] - last, 2)
            row['speak_after_ms'] = round(row['reply_ready_ms'] - last + row['lead_silence_ms'], 2)


@torch.inference_mode()
def run(wire, out, paced, voice):
    out.mkdir(exist_ok=True, parents=True)
    data = json.loads((HERE.parent / 'lessons' / 'results.json').read_text())
    messages = torch.tensor(data['first_episode']['lessons']).reshape(1, 2, 2, 3)
    lessons = round_trip(wire, [messages])[0]
    nets = load(HERE.parent / 'lessons' / 'models' / '109.pt')
    digest = fingerprint(nets)
    assert digest == data['runs'][0]['hash_before']
    def decide(pair):
        q = torch.tensor([[pair]])
        return int(handle(nets[2], lessons, q, 'aligned').item())
    assert decide((3, 7)) == 2
    with tempfile.TemporaryDirectory() as td, resident(voice) as speaker:
        folder = Path(td)
        clips = list(fixtures(folder))
        tests = {}
        for wait in DELAYS:
            realtime = paced and wait == 800
            rows = []
            for name, clip, expected in clips:
                d = decoder()
                signal = np.concatenate([clip, quiet(1800)])
                row, response = listen(d, signal, wait, decide, realtime, folder, speaker)
                row.update(name=name, pcm_sha256=hashlib.sha256(clip.tobytes()).hexdigest())
                grade(row, len(clip)*1000//RATE, expected)
                if realtime and name == 'Samantha-late_fix':
                    # Reconstruct the measured turn. No playback occurs during evaluation.
                    save(out / 'late-fix.wav', np.concatenate(
                        [clip, quiet(max(0, row['reply_ready_ms']-row['speech_end_ms'])), response]))
                rows.append(row)
            recap = {field: sum(r[field] for r in rows) for field in ('exact','early','correct_route')}
            recap.update(total=len(rows), realtime=realtime)
            for field in ('stable_vs_end_ms', 'decide_after_ms', 'speak_after_ms', 'reply_generation_ms','peak_feed_lag_ms'):
                xs = sorted(r[field] for r in rows if field in r)
                if xs:
                    recap[field] = {'count': len(xs), 'median': round(statistics.median(xs),2),
                                    'max': xs[-1], 'min': xs[0]}
            tests[str(wait)] = {'summary': recap, 'cases': rows}
            print(wait, json.dumps(recap), flush=True)
    assert digest == fingerprint(nets)
    (out / 'results.json').write_text(json.dumps({'frozen_weights':digest, 'results':tests}, indent=2)+'\n')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('wire', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--paced', action='store_true')
    parser.add_argument('--voice', type=Path)
    args = parser.parse_args()
    torch.set_num_threads(1)
    run(args.wire, args.output, args.paced, args.voice)
