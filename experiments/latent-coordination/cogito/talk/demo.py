"""Run a real audio loop with a synthetic speaker. The labels are test assertions."""
import json
import wave

import numpy as np
from dialogue import ROOT, DEMO, Dialogue, samples, input_pcm
from speech import Speech


def render():
    engine = Speech()
    out = ROOT/'demo'
    out.mkdir(exist_ok=True)
    track, rows = [], []
    seen = {}
    with Dialogue() as chat:
        for i, sentence in enumerate(DEMO):
            if sentence not in seen:
                seen[sentence] = engine.say(sentence, 'am_michael')
            prompt = seen[sentence]
            heard = engine.listen(input_pcm(prompt))
            result = chat.talk(heard,engine.pronunciation)
            print(heard, '→', result['reply'], result['tokens'], result['answer'], flush=True)
            voice = engine.say(result['reply'])
            (out/f'prompt-{i}.wav').write_bytes(prompt)
            for clip, pause in [(prompt,.27), (voice,.48)]:
                rate, x = samples(clip)
                assert rate == 24000
                track.extend([x, np.zeros(round(pause * rate), dtype='<i2')])
            rows.append(result)
    assert [row['answer'][0] for row in rows] == [101,101,102,101,102,103]
    assert rows[2]['tokens'] == rows[4]['tokens'] and rows[2]['answer'] != rows[4]['answer']
    assert 'kitchen' in rows[2]['reply'] and 'office' in rows[4]['reply']
    assert rows[5]['answer'][1:] == rows[4]['answer'][1:]
    with wave.open(str(out/'conversation.wav'), 'wb') as f:
        f.setparams((1, 2, rate, 0, 'NONE', 'not compressed'))
        f.writeframes(np.concatenate(track).tobytes())
    (out/'trace.json').write_text(json.dumps({'input':'Synthesized English, am_michael',
        'output':'Synthesized English, af_heart','turns':rows}, indent=2, ensure_ascii=False)+'\n')


if __name__ == '__main__':
    render()
