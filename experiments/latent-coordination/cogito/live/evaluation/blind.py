"""Group identical replies once per turn and hide model names for review."""
import json
from pathlib import Path
import random
import sys

HERE=Path(__file__).resolve().parent
def panel():
    data=json.loads((HERE.parent/'comparison.json').read_text())
    overlap=data.pop('overlap')
    rng=random.Random(821)
    i=0
    for story in json.loads((HERE/'turns.json').read_text()):
        if any(t['text'] in overlap for t in story['turns']):continue
        for t in story['turns']:
            choices={}
            for model,rows in data.items():
                assert rows[i]['text']==t['text']
                choices.setdefault(rows[i]['reply'],[]).append(model)
            answers=list(choices.items())
            rng.shuffle(answers)
            i+=1
            yield i,story['topic'],t,answers

def review():
    for i,topic,t,answers in panel():
        print(i,topic,t['text'],t['expect'].split('The any')[0].strip())
        for j,(reply,_) in enumerate(answers):
            print(' ',chr(65+j),reply)

def tally(path):
    labels=json.loads(Path(path).read_text())
    table={}
    for i,_,t,answers in panel():
        correct=labels[str(i)]
        assert set(correct)<=set("ABCDE"[:len(answers)])
        for j,(_,models) in enumerate(answers):
            for m in models:
                table.setdefault(m,[]).append(int(chr(65+j) in correct))
    for m,results in table.items():
        print(m,sum(results),'/',len(results),'misses',[i+1 for i,p in enumerate(results) if not p])

if __name__=='__main__':
    if len(sys.argv)>1: tally(sys.argv[1])
    else: review()
