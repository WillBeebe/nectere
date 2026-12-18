"""Paired offline transcript replay. Heuristic keyword checks are only a diagnostic."""
import json
import re
import time
from brain import Brain,HERE,DECODERS
from corpus import data

def run(dialogs,mode):
    rows=[]
    for dialog in dialogs:
        b=Brain(mode)
        try:
            for item in dialog['turns']:
                start=time.monotonic()
                stream=b.reply(item['text'])
                first=next(stream)
                latency=1000*(time.monotonic()-start)
                response=' '.join([first,*stream])
                def match(s):
                    return bool(re.search(r'\b'+re.escape(s.casefold())+r'\b',response.casefold()))
                good=(not item['any'] or any(map(match,item['any']))) and not any(map(match,item['avoid']))
                rows.append(dict(topic=dialog['topic'],text=item['text'],reply=response,route=b.origin,
                    keyword_pass=good,token_ms=b.first_token_ms,first_phrase_ms=round(latency,2)))
        finally: b.close()
    return rows

if __name__=='__main__':
    panel=json.loads((HERE/'evaluation/turns.json').read_text())
    def norm(s):return re.sub('[^a-z0-9]','',s.lower())
    seen={norm(t['content']) for row in data()[0] for t in row['messages'] if t['role']=='user'}
    out={'overlap':[t['text'] for d in panel for t in d['turns'] if norm(t['text']) in seen]}
    print(out)
    panel=[d for d in panel if not any(t['text'] in out['overlap'] for t in d['turns'])]
    import sys
    for mode in (sys.argv[1:] or ('rules','base','tuned','large','large-tuned')):
        rows=run(panel,mode)
        if mode in DECODERS: DECODERS.pop(mode).close()
        out[mode]=rows
        print(mode,sum(r['keyword_pass'] for r in rows),len(rows))
    (HERE/'comparison.json').write_text(json.dumps(out,indent=2,ensure_ascii=False)+'\n')
