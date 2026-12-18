"""./run.sh bench  •  Offline, synthetic, paced WebSocket loopback. Never plays audio."""
import argparse
import asyncio
import hashlib
import json
import platform
import re
import subprocess
import tempfile
import time
import wave
from bisect import bisect_right
from pathlib import Path

import aiohttp
import numpy as np
from aiohttp import web

import server
from speech import IN_RATE, OUT_RATE, Speech, Stream, input_pcm
from brain import Brain
from dialogue import DEMO

HERE = Path(__file__).resolve().parent
QUESTIONS = [
    "What color is the sky on a clear day?",
    "What about at sunset?",
    "Name a planet with rings.",
    "Can you spell its name?",
    "What is three plus four?",
]
REPEATS = 2
SEND_MS = 40
MAX_LAG = 100
ENDPOINT_LIMIT = 2500
DEADLINE = 20000
STEP = IN_RATE * SEND_MS // 1000


def now():
    return time.monotonic_ns() / 1e6


def stamp(t0):
    return round(now() - t0, 3)


def rms(raw, rate):
    x = np.frombuffer(raw, '<i2').astype(float) / 32768
    size = rate // 50
    return np.sqrt(np.mean(x[:len(x)//size*size].reshape(-1, size)**2, axis=1))


def fixtures():
    clips = [(text, input_pcm((HERE.parent/'talk/demo'/f'prompt-{i}.wav').read_bytes()))
             for i, text in enumerate(DEMO)]
    with tempfile.TemporaryDirectory() as tmp:
        for i, text in enumerate(QUESTIONS + ["Good morning."]):
            path = Path(tmp)/f'turn-{i}.wav'
            subprocess.run(['say', '-v', 'Samantha', '-r', '170', '-o', str(path),
                            '--file-format=WAVE', '--data-format=LEI16@16000', text], check=True)
            clips.append((text, input_pcm(path.read_bytes())))
    manifest = []
    for i, (text, pcm) in enumerate(clips):
        loud = np.flatnonzero(rms(pcm, IN_RATE) > .01)
        manifest.append(dict(id=i, reference=text, voice='am_michael' if i < len(DEMO) else 'Samantha',
                             frames=len(pcm)//2, sha256=hashlib.sha256(pcm).hexdigest(),
                             first=int(loud[0])*320, last=(int(loud[-1])+1)*320-1))
    return manifest, [raw for _, raw in clips]


# Observers only. One outstanding turn at a time. All timestamps on the same host.
class TimedStream(Stream):
    def finish(self):
        self.stats['auto_flush'] = stamp(self.t0)
        return super().finish()


class TimedSpeech(Speech):
    def stream(self):
        stream = TimedStream(self)
        stream.t0, stream.stats = self.trace
        return stream

    def chunks(self, text):
        t0, stats = self.trace
        for block in super().chunks(text, voice=self.voice):
            stats.setdefault('first_tts', stamp(t0))
            yield block


class TimedBrain(Brain):
    def __init__(self, speech, tuned):
        super().__init__('large-tuned' if tuned else 'large')
        self.speech = speech

    def reply(self, text):
        t0, stats = self.speech.trace
        stats['brain_start'] = stamp(t0)
        for phrase in super().reply(text):
            stats.setdefault('first_model_delta', None if self.first_token_ms is None else
                             round(stats['brain_start'] + self.first_token_ms, 3))
            yield phrase


def analyze(row, raw):
    anchor, blocks = row['anchor'], row['received']
    stats, events = row['server'], row['events']
    result = {}
    endpoint = stats.get('auto_flush')
    row['endpoint_timeout'] = endpoint is None or endpoint > anchor + ENDPOINT_LIMIT
    if endpoint is not None:
        result['endpoint'] = round(endpoint - anchor, 3)
        result['endpoint_minus_last_send'] = round(endpoint - row['sent'][-1][0], 3)
    if 'final' in events:
        result['final'] = round(events['final'] - anchor, 3)
    row['output_frames'] = len(raw)//2
    if not blocks:
        return result
    first = blocks[0][0]
    result['first_pcm'] = round(first - anchor, 3)
    starts, ends = [], []
    cursor = 0
    for receipt, end in blocks:
        previous = ends[-1] if ends else 0
        starts.append(max(receipt, cursor))
        cursor = starts[-1] + (end - previous)*1000/OUT_RATE
        ends.append(end)
    levels = rms(raw, OUT_RATE)
    for threshold, suffix in [(-40, ''), (-35, '_minus35')]:
        loud = levels > 10**(threshold/20)
        hits = np.flatnonzero(loud[1:] & loud[:-1])
        if not len(hits):
            continue
        frame = int(hits[0]) * (OUT_RATE//50)
        i = bisect_right(ends, frame)
        onset = blocks[i][0]
        confirm = blocks[bisect_right(ends, frame + 2*(OUT_RATE//50)-1)][0]
        row['onset_frame'+suffix] = frame
        result['onset'+suffix] = round(onset - anchor, 3)
        result['confirm'+suffix] = round(confirm - anchor, 3)
        if not suffix:
            result['leading_pcm'] = frame*1000/OUT_RATE
            result['onset_minus_pcm'] = round(onset - first, 3)
            result['confirm_minus_pcm'] = round(confirm - first, 3)
            offset = frame - (ends[i-1] if i else 0)
            result['simulated_play_onset'] = round(starts[i]+offset*1000/OUT_RATE-anchor, 3)
    return result


async def turn(ws, speech, name, clip, pcm, cutoff=False):
    row = dict(id=name, fixture=clip['id'], events={}, server={}, sent=[], received=[])
    dialogue = dict(id=name, heard=None, reply='', origin=None)
    raw = bytearray()
    t0 = now()
    speech.trace = t0, row['server']
    await ws.send_json(dict(type='start', auto=True, speak=True))
    assert (await ws.receive_json(timeout=10))['type'] == 'listening'
    base = now()
    row['play_start'] = round(base-t0, 3)
    row['anchor'] = round(base-t0+((STEP * 20 - 1)*1000/IN_RATE if cutoff else clip['last']*1000/IN_RATE), 3)
    events = row['events']

    async def send():
        source = pcm[:STEP*2*20] if cutoff else pcm + bytes(IN_RATE*2)
        for i in range(len(source)//(2*STEP)):
            due = base + (i+1)*SEND_MS
            await asyncio.sleep(max(0, (due-now())/1000))
            if 'final' in events or 'cancel' in events:
                return
            await ws.send_bytes(source[i*STEP*2:(i+1)*STEP*2])
            row['sent'].append([stamp(t0), round(now()-due, 3)])
        if cutoff:
            events['cancel'] = stamp(t0)
            await ws.send_json(dict(type='cancel'))

    sender = asyncio.create_task(send())
    try:
        while True:
            bound = DEADLINE if 'auto_flush' in row['server'] else row['anchor'] + ENDPOINT_LIMIT
            left = bound - (now()-t0)
            try:
                if left <= 0:
                    raise asyncio.TimeoutError
                msg = await ws.receive(timeout=left/1000)
            except asyncio.TimeoutError:
                row['timeout'] = True
                events['cancel'] = stamp(t0)
                await ws.send_json(dict(type='cancel'))
                while (await ws.receive_json(timeout=5))['type'] != 'cancelled':
                    pass
                events['cancelled'] = stamp(t0)
                break
            elapsed = stamp(t0)
            if msg.type == aiohttp.WSMsgType.BINARY:
                if msg.data:
                    raw.extend(msg.data)
                    row['received'].append([elapsed, len(raw)//2])
                continue
            if msg.type != aiohttp.WSMsgType.TEXT:
                raise RuntimeError(f'Unexpected WebSocket state {msg.type}')
            event = msg.json()
            kind = event['type']
            events.setdefault(kind, elapsed)
            if kind == 'final':
                dialogue['heard'] = event['text']
            elif kind == 'phrase':
                dialogue['reply'] = (dialogue['reply']+' '+event['text']).strip()
                dialogue['origin'] = event['origin']
            elif kind in ('error', 'notice'):
                dialogue['error'] = event['message']
            if kind in ('done', 'cancelled', 'error'):
                break
    finally:
        sender.cancel()
        await asyncio.gather(sender, return_exceptions=True)
    if cutoff:
        row['last_pcm_minus_cancel'] = round(row['received'][-1][0]-events['cancel'], 3) if raw else None
    else:
        row['metrics_ms'] = analyze(row, raw)
        row['max_abs_lag'] = max([abs(pair[1]) for pair in row['sent']], default=0)
        row['valid_pacing'] = row['max_abs_lag'] <= MAX_LAG and len(row['sent'])*STEP > clip['last']
        row['missing'] = [key for key in ('first_pcm','onset','confirm') if key not in row['metrics_ms']]
        norm = lambda s: re.findall('[a-z0-9]+', s.lower())
        dialogue['exact_words'] = norm(dialogue['heard'] or '') == norm(clip['reference'])
    print(name, dialogue['heard'], '=>', dialogue['reply'], row.get('metrics_ms', {}).get('confirm'))
    return row, dialogue, raw


def summary(rows):
    good = [r for r in rows if r['valid_pacing']]
    result = dict(n=len(rows), invalid_pacing=len(rows)-len(good),
                  missing_confirmation=sum('confirm' in r['missing'] for r in rows),
                  endpoint_timeouts=sum(r['endpoint_timeout'] for r in rows),
                  timeouts=sum(bool(r.get('timeout')) for r in rows),
                  error_or_notice=sum(bool({'error','notice'} & r['events'].keys()) for r in rows))
    for key in sorted(set().union(*(r['metrics_ms'] for r in good))):
        vals = [r['metrics_ms'][key] for r in good if key in r['metrics_ms']]
        result[key] = dict(n=len(vals), **dict(zip(['min','median','p90','max'],
                            np.round(np.percentile(vals, [0,50,90,100]), 3).tolist())))
    return result


def illustrate(turns):
    audio = bytearray()
    names = []
    for row, pcm, raw in turns:
        if len(audio)/2/OUT_RATE >= 17:
            break
        names.append(row['id'])
        source = np.frombuffer(pcm, '<i2')
        interp = np.interp(np.arange(round(len(source)*OUT_RATE/IN_RATE))*IN_RATE/OUT_RATE,
                           np.arange(len(source)), source)
        start = len(audio)
        audio.extend(np.rint(interp).astype('<i2').tobytes())
        last = 0
        for receipt, end in row['received']:
            due = start + 2*round((receipt-row['play_start'])*OUT_RATE/1000)
            audio.extend(bytes(max(0, due-len(audio))))
            audio.extend(raw[2*last:2*end])
            last = end
        audio.extend(bytes(2*round(OUT_RATE*.4)))
    with wave.open(str(HERE/'demo.wav'), 'wb') as out:
        out.setparams((1, 2, OUT_RATE, 0, 'NONE', ''))
        out.writeframes(audio)
    return dict(turns=names, seconds=round(len(audio)/2/OUT_RATE, 3),
                policy='Original received audio at first availability with underruns, synthetic prompt resampled to 24 kHz. 400 ms pause before next prompt.')


async def main(quick, tuned):
    settings = config(quick, tuned)
    manifest, clips = fixtures()
    output = dict(manifest=manifest, rows=[], conversations=[], connections=[])
    start = now()
    speech = TimedSpeech()
    speech.voice = 'espeak' if quick else 'af_heart'
    output['speech_load_ms'] = stamp(start)
    runner = web.AppRunner(server.create_app(speech, lambda: TimedBrain(speech, tuned)), access_log=None)
    await runner.setup()
    await web.TCPSite(runner, '127.0.0.1', 0).start()
    url = f'http://127.0.0.1:{runner.addresses[0][1]}/ws'
    illustration = []
    try:
        async with aiohttp.ClientSession(trust_env=False) as client:
            schedule = [('warmup', [len(clips)-1])]
            for r in range(REPEATS):
                schedule.extend([(f'{r}-memory', range(len(DEMO))),
                                 (f'{r}-chat', range(len(DEMO),len(clips)-1))])
            for label, indices in schedule:
                opened = now()
                async with client.ws_connect(url) as ws:
                    assert (await ws.receive_json(timeout=90))['type'] == 'ready'
                    conn = dict(name=label, ready_ms=stamp(opened))
                    output['connections'].append(conn)
                    for i in indices:
                        row, dialog, raw = await turn(ws, speech, f'{label}-{i}', manifest[i], clips[i])
                        if label == 'warmup':
                            output['warmup'] = row
                            output['cutoff'] = (await turn(ws, speech, 'cutoff', manifest[0], clips[0], True))[0]
                        else:
                            output['rows'].append(row)
                            output['conversations'].append(dialog)
                            if not quick and not tuned and label == '0-chat':
                                illustration.append((row, clips[i], raw))
                conn['close_ms'] = stamp(opened)
    finally:
        await runner.cleanup()
    if not quick and not tuned:
        output['demo'] = illustrate(illustration)
    output['summary_ms'] = summary(output['rows'])
    for mode in ('memory', 'chat'):
        output[mode+'_ms'] = summary([r for r in output['rows'] if f'-{mode}-' in r['id']])
    output['config'] = settings
    target = HERE/('bench-quick.json' if quick else 'bench-results.json')
    if tuned:
        target = HERE/('bench-tuned-quick.json' if quick else 'bench-tuned.json')
    target.write_text(json.dumps(output, ensure_ascii=False, indent=1)+'\n')
    print(output['summary_ms'], target.name)


def config(quick, tuned):
    voice = 'eSpeak NG en-us' if quick else 'Kokoro af_heart (3 threads)'
    return dict(host=platform.platform(), chip=subprocess.check_output(['sysctl','-n','machdep.cpu.brand_string'], text=True).strip(),
        git_head=subprocess.check_output(['git','rev-parse','HEAD'], text=True).strip(),
        sources={file:hashlib.sha256((HERE/file).read_bytes()).hexdigest() for file in
                 ['bench.py','server.py','brain.py','decoder.py','speech.py','../talk/dialogue.py','../talk/english.py','../talk/mind.go']},
        decoder='mlx-community/Qwen3-4B-Instruct-2507-4bit, greedy, 58 token limit, ' + ('RunPod adapter' if tuned else 'base'),
        speech=f'Sherpa online transducer (2 threads), {voice}, CPU. Mono 16 kHz in, 24 kHz out PCM16LE.',
        protocol='Paced loopback, one warm-up and 800 ms cancellation. Two repeats, fresh histories per topic, resident models. No waiting for playback between timed trials.',
        vad='WebRTC mode 2, 20 ms votes. Automatic endpoint at >=550 ms silence. Server auto_flush marks ASR finish entry immediately after endpoint.',
        timings='Monotonic ms from start command per turn. Client events show first receipt. Server first_model_delta uses Brain first nonempty MLX text delta relative to reply start (null on Fari).',
        sent='[send time ms, lag ms] 640 frames each, scheduled at chunk end. Stop on final. 1 s extra silence available.',
        received='[receipt ms, exclusive cumulative frame count], 40 ms maximum blocks. Simulated zero prebuffer, stall on underrun.',
        detector='Anchor last sample of last complete input 20 ms RMS > -40 dBFS window. Nonquiet onset/confirmation use receipt containing first/last sample of first two consecutive such output windows. Alternate -35.',
        limits_ms=dict(max_abs_send_lag=MAX_LAG,endpoint_from_anchor=ENDPOINT_LIMIT,turn=DEADLINE),
        limitations='Synthetic quiet fixtures, repeated memory examples and fresh chat wording. No independent word alignment, meaningful word times unavailable. No hardware capture, playout, WAN or human latency measured. Small samples. Percentiles on available events with valid pacing only.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--quick', action='store_true',
                        help='Use eSpeak NG and write bench-quick.json without replacing the demo.')
    parser.add_argument('--tuned', action='store_true', help='Test the local copy of the RunPod adapter.')
    args = parser.parse_args()
    asyncio.run(main(args.quick, args.tuned))
