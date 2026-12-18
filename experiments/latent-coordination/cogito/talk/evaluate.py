"""Descriptive audio checks for the local conversation. Never records the microphone."""
import hashlib
import json
import os
import re
from pathlib import Path
import statistics
import subprocess
from time import perf_counter

from dialogue import Dialogue, ROOT, input_pcm, samples
from speech import Speech

SCENARIOS = [
    ['My keys are in the blue bag.', 'The blue bag is in the kitchen.', 'Where are my keys?',
     'Actually the blue bag is in the office.', 'Where are my keys?', 'How do you know?'],
    ['My red coat is in the closet.', 'My green coat is in my car.', 'Where is my coat?',
     'The green one.', 'What is in my car?'],
    ['I put my phone on the desk.', 'The desk is in the bedroom.', 'Where did I leave my phone?',
     'Is my phone in the bedroom?', 'What is on the desk?'],
    ['My name is Sam.', 'What is my name?', 'My favorite color is green.',
     'Actually my favorite color is blue.', 'What is my favorite color?'],
    ['Where are my glasses?', 'In my backpack.', 'Where are they?', 'Forget my glasses.',
     'Where are my glasses?'],
]
# External clips are optional, hash-pinned, and never included in the demo.
HUMAN = [
    ('659935-CK.mp3','ed6e962d436d61a0bc3767240759f5af8c05800d9a1fd6cdf90dd7d6a5d77c28',
     'where are my keys', ['My keys are in the blue bag.', 'The blue bag is in the kitchen.'],
     'Actually the blue bag is in the office.', ('kitchen','office')),
    ('8017389-Them.mp3','4a17d57389190bca75f00b1809456ce9367bda221f365c8ea0eb7c0bb8c8f70d',
     'where is egypt', ['Egypt is in Africa.'], None, ('Africa',)),
    ('3792839-rul.mp3','37e5593736ea07249dae317844600947c3f69a21840b4341860e429550df14c3',
     'where is this place', [], None, ('don’t know',)),
]


def human(speech, folder):
    checks = []
    for name, sha, target, context, change, expected in HUMAN:
        path = folder/name
        if hashlib.sha256(path.read_bytes()).hexdigest() != sha:
            raise ValueError(f'Unexpected recording {name}')
        pcm = subprocess.check_output(['ffmpeg','-v','error','-i',str(path),
                                       '-ar','16000','-ac','1','-f','s16le','pipe:1'])
        with Dialogue() as chat:
            for fact in context:
                chat.talk(fact)
            turns = []
            for i, key in enumerate(expected):
                if i:
                    chat.talk(change)
                text = speech.listen(pcm)
                row = chat.talk(text,speech.pronunciation)
                reply = speech.say(row['reply'])
                assert text == target and key in row['reply'] and len(samples(reply)[1]) > 6000, (name,text,row['reply'])
                turns.append(dict(input=row['tokens'],output=row['answer'],reply=row['reply']))
            if change:
                assert turns[0]['input'] == turns[1]['input'] and turns[0]['output'] != turns[1]['output']
        checks.append(dict(recording=name, sha256=sha, turns=turns))
    return checks


def check(speech):
    report = []
    for voice in ['am_michael','af_bella','bf_emma']:
        for n, scenario in enumerate(SCENARIOS):
            # Two new independent wire conversations. Misheard facts affect later turns.
            with Dialogue() as expected, Dialogue() as actual:
                for utterance in scenario:
                    reference = expected.talk(utterance)
                    if reference['answer'][0] == 114:
                        raise ValueError('Unhandled reference: ' + utterance)
                    sound = input_pcm(speech.say(utterance, voice))
                    t0 = perf_counter()
                    heard = speech.listen(sound)
                    t1 = perf_counter()
                    result = actual.talk(heard,speech.pronunciation)
                    t2 = perf_counter()
                    speech.say(result['reply'])
                    t3 = perf_counter()
                    same = all(result[k] == reference[k] for k in ('reply','facts','attributes'))
                    row = dict(voice=voice, case=n, utterance=utterance, heard=heard, reply=result['reply'],
                               words_match=re.findall('[a-z]+',utterance.lower()) == re.findall('[a-z]+',heard),
                               outcome_match=same,
                               ms=[round((b-a)*1e3,2) for a,b in [(t0,t1),(t1,t2),(t2,t3)]])
                    report.append(row)
                    if not same:
                        print('Mismatch', row, flush=True)
            print(voice, n, 'done', flush=True)
    return report


def main():
    speech = Speech()
    if os.environ.get('TALK_HUMAN'):
        data = human(speech,Path(os.environ['TALK_HUMAN']))
        (ROOT/'human-check.json').write_text(json.dumps(data,indent=2,ensure_ascii=False)+'\n')
        print('Human clips checked', len(data), flush=True)
    rows = check(speech)
    summary = dict(turns=len(rows), words_match=sum(r['words_match'] for r in rows),
                   outcome_match=sum(r['outcome_match'] for r in rows),
                   median_ms=round(statistics.median(sum(r['ms']) for r in rows),2),
                   timings=['recognition','signed_conversation','synthesis'])
    print(summary)
    (ROOT/'evaluation.json').write_text(json.dumps(dict(summary=summary, rows=rows),
                                           indent=2,ensure_ascii=False)+'\n')


if __name__ == '__main__':
    main()
