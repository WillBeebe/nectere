"""Reproduce a short, audible comparison and retain the machine signals."""
import base64
import io
import json
import wave

import numpy as np
import torch

from ear import ROOT, RATE
from pipeline import Conversation, lab, unpack
from server import samples

OUTPUT = ROOT / 'demo'
PLAYBACK = 24000


def playback(pcm, rate):
    x = np.frombuffer(pcm, '<i2').astype(float)
    if rate != PLAYBACK:
        x = np.interp(np.arange(len(x)*PLAYBACK//rate) * rate/PLAYBACK, np.arange(len(x)), x)
    return x * (24000 / np.abs(x).max())


def pause(seconds):
    return np.zeros(round(seconds * PLAYBACK))


def demo():
    torch.set_num_threads(1)
    OUTPUT.mkdir(exist_ok=True)
    clips = samples()
    first, second = (playback(pcm, RATE) for pcm in clips)
    conversation = Conversation()
    before = lab.fingerprint(conversation.listener)
    track, runs = [pause(.12)], []
    try:
        for i, name in enumerate('ABC'):
            reply = conversation.listen(clips, i)
            assert reply['digits'] == [3, 7] and reply['route'] == [2, 1, 0][i]
            assert not runs or reply['tokens'] == runs[0]['tokens']
            if not runs:
                for j, tokens in enumerate(reply['tokens'], 1):
                    wav = conversation.wire.deliver(tokens, wave=True)['wav']
                    (OUTPUT/f'digit-{j}.fari.wav').write_bytes(base64.b64decode(wav))
            signal = reply.pop('native')
            assert conversation.wire.send({'wav': signal})['tokens'] == [reply['route']]
            (OUTPUT/f'route-{name}.fari.wav').write_bytes(base64.b64decode(signal))
            voice = base64.b64decode(reply.pop('voice'))
            with wave.open(io.BytesIO(voice)) as wav:
                spoken = playback(wav.readframes(wav.getnframes()), wav.getframerate())
            track.extend([first, pause(.18), second, pause(.32), spoken, pause(.55)])
            runs.append(dict(condition=name, observations=unpack(reply['lessons'])[0].tolist(), **reply))
    finally:
        conversation.close()
    assert before == lab.fingerprint(conversation.listener)
    trace = dict(listener_sha256=before, recordings=['3_jackson_0.wav', '7_jackson_0.wav'],
                 source='https://github.com/Jakobovski/free-spoken-digit-dataset',
                 license='https://creativecommons.org/licenses/by-sa/4.0/', runs=runs)
    (OUTPUT/'trace.json').write_text(json.dumps(trace, indent=2) + '\n')
    with wave.open(str(OUTPUT/'exchange.wav'), 'wb') as wav:
        wav.setparams((1, 2, PLAYBACK, 0, 'NONE', 'not compressed'))
        wav.writeframes(np.rint(np.concatenate(track)).astype('<i2').tobytes())
    print(OUTPUT/'exchange.wav')


if __name__ == '__main__':
    demo()
