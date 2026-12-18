"""Mac-only synthetic data for an isolated, short, English dialogue-act pilot."""
import concurrent.futures
import hashlib
import json
from pathlib import Path
import random
import subprocess
import sys
import wave

ACTS = 'greet thanks bye ask_location tell_location correction other'.split()
VOICES = {
    'train': ['Samantha', 'Daniel', 'Moira', 'Fred', 'Eddy (English (US))', 'Flo (English (US))',
              'Grandma (English (UK))', 'Grandpa (English (UK))'],
    'dev': ['Tessa', 'Reed (English (US))'],
    'test': ['Rishi', 'Karen', 'Sandy (English (UK))', 'Rocko (English (US))'],
}
# Each column of text here represents one class, with all phrases fixed before fitting.
TEXT = {
    'train': [
        'Hello|Hi there|Good morning|Hey there|Hi friend|Hello again|Good afternoon|Hey buddy|Good evening|Hello there|Hi|Hey, how are you',
        'Thanks|Thank you|Thanks a lot|Thank you for that|Much appreciated|Thanks so much|I appreciate it|Thank you very much|Thanks for helping|Thanks again|I appreciate your help|Thank you kindly',
        'Bye|Goodbye|See you|Bye now|Talk later|See you soon|Have a good day|Good night|So long|Bye bye|See you tomorrow|Talk to you later',
        'Where are my keys|Where is the bag|Where did I put the phone|Can you find my wallet|Where is my cup|Where did the pen go|Where are the shoes|Where is the red box|Can you locate the book|Where can I find my coat|Where is my hat|Do you know where my glasses are',
        'My keys are in my bag|The phone is on the table|My wallet is in the hall|The bag is on the floor|I put the cup in the sink|The box is in my room|My pen is under the bed|The book is in my bag|The coat is on the chair|I left my hat in the car|The shoes are in the hall|The glasses are by the door',
        'No, I meant the keys|Actually, the red bag|Sorry, I meant the phone|No, make that the cup|I meant the blue one|Wait, I said the pen|No, it is the box|Correction, the shoes|Actually, I meant the coat|Sorry, make that glasses|No, the hat|Wait, the book',
        'Open the window|Who are you|It is raining|Read me a story|Please turn on the light|Set an alarm|How much does it cost|I am tired|What time is it|Do you like music|Call my friend|Tell me a joke|How old are you|The battery is dead|Can you help me|It looks cold|Play some music|Are you sure|I like coffee|The meeting is over',
    ],
    'dev': [
        'Hello my friend|Good morning everyone|Hey you',
        'Thanks for the help|Thank you so much|I really appreciate it',
        'See you later|Bye for now|Have a nice night',
        'Where is the bottle|Where did my watch go|Can you find my scarf',
        'The bottle is on the desk|My watch is in a drawer|I left the scarf by the stove',
        'No, I meant the watch|Actually, the bottle|Wait, make that the scarf',
        'Call a taxi|How was work|I am hungry|What is the weather|Sing a song|Turn the volume down|Do you know Spanish|Is the oven hot|I have two cats|What did you say|How tall is it|Start again',
    ],
    'test': [
        'Hello everyone|Hi, how is it going|Good morning to you|Hey, nice to see you|Greetings|Nice to meet you',
        'Thanks for that|Thank you for your time|I appreciate this|Thanks a million|That was helpful|Many thanks',
        'Goodbye for now|See you next week|Bye my friend|Talk to you soon|Take care|Until next time',
        'Where is the laptop|Where are my headphones|Can you find my ticket|Where did I leave my jacket|Have you seen my ring|What room is the camera in',
        'The laptop is on the couch|My headphones are in the case|I left my ticket by the lamp|The jacket is behind the gate|Look in the garage for my ring|You will find the camera upstairs',
        'No, the laptop|Actually, I meant the headphones|I meant the ticket|Sorry, the jacket|That is wrong, the ring|Let me rephrase, the camera',
        'Play a podcast|What day is it|Tell me your name|Please speak slowly|Close the door|I like my new coat|What color is the bag|Can you repeat that|Are we there yet|The sky is blue|Good grief|Thanksgiving is in November|Where do you come from|No problem|I meant well|The phone is broken|Bye is a short word|Hello is a greeting',
    ],
}
PHRASES = {k: [a.split('|') for a in v] for k, v in TEXT.items()}


def render_one(job):
    path, row = job
    for _ in range(3):
        try:
            subprocess.run(['say', '-v', row['voice'], '-r', str(row['rate']), '-o', str(path),
                            '--file-format=WAVE', '--data-format=LEI16@16000', row['text']],
                           check=True, timeout=10)
            with wave.open(str(path)) as w:
                assert (w.getframerate(), w.getsampwidth(), w.getnchannels()) == (16000, 2, 1)
                pcm = w.readframes(w.getnframes())
            if 3200 < len(pcm) < 240000 and any(pcm):
                return dict(row, samples=len(pcm)//2, sha256=hashlib.sha256(pcm).hexdigest(), file=path.name)
        except (subprocess.SubprocessError, EOFError, wave.Error):
            pass
    raise RuntimeError(row)


def render(folder):
    rng = random.Random(23751)
    jobs = []
    seen = set()
    for split in ('train', 'dev', 'test', 'known_text'):
        groups = PHRASES[split] if split != 'known_text' else [v[:2] for v in PHRASES['train']]
        if split != 'known_text':
            for phrase in sum(groups, []):
                assert phrase.lower() not in seen
                seen.add(phrase.lower())
        for voice in VOICES.get(split, VOICES['test']):
            for act, phrases in zip(ACTS, groups, strict=True):
                for i, text in enumerate(phrases):
                    row = dict(split=split, voice=voice, rate=rng.choice([155, 175, 195]),
                               act=act, text=text, item=i)
                    jobs.append((folder / f'{len(jobs)}.wav', row))
    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        rows = list(pool.map(render_one, jobs))
    assert len({r['sha256'] for r in rows}) == len(rows), 'duplicate render'
    (folder/'clips.json').write_text(json.dumps(rows))
    print(len(rows), 'synthetic utterances,', sum(x['samples'] for x in rows)*2, 'PCM bytes', flush=True)


if __name__ == '__main__':
    render(Path(sys.argv[1]))
