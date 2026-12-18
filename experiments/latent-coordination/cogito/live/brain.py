"""Use a verified Fari peer for structured memory and a local decoder for open chat."""
import atexit
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import threading
import time
from corpus import SYSTEM

HERE=Path(__file__).resolve().parent
sys.path.append(str(HERE.parent/'talk'))
from dialogue import Dialogue

CACHE=Path(os.environ.get('COGITO_CACHE',Path.home()/'Library/Caches/cogito-live'))
# A running decoder retains its weights. If a cache was evicted between launches,
# prefer the available smaller model, then the peer alone. Never download on start.
DEFAULT = os.environ.get('COGITO_ENGINE') or next((
    mode for mode, directory in (('large', 'large'), ('base', 'qwen'))
    if (CACHE/directory/'model.safetensors').is_file()), 'rules')
LOCK=threading.Lock()
DECODERS={}

class Decoder:
    def __init__(self,mode):
        self.guard=threading.Lock()
        args=[str(CACHE/'env/bin/python'),'-Bu',str(HERE/'decoder.py')]
        if mode in ('tuned','large-tuned'):
            default_adapter = HERE/'adapter-4b' if mode=='large-tuned' else CACHE/'lora'
            args.append(str(Path(os.getenv('COGITO_ADAPTER', default_adapter))))
        elif mode not in ('base','large'):
            raise ValueError('Choose base, tuned, large, large-tuned or rules')
        self.proc=subprocess.Popen(args,text=True,stdin=subprocess.PIPE,stdout=subprocess.PIPE,
            env=dict(os.environ,COGITO_MODEL_DIR='large' if mode.startswith('large') else 'qwen',COGITO_CACHE=str(CACHE),TOKENIZERS_PARALLELISM='false',HF_HUB_OFFLINE='1'))
        if self.proc.stdout.readline().strip()!='ready':
            self.close()
            raise RuntimeError('MLX worker did not start. Run setup.sh first.')

    def close(self):
        if self.proc.stdin.closed: return
        self.proc.stdin.close()
        try: self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        self.proc.stdout.close()

    def tokens(self,messages):
        with self.guard:
            if self.proc.poll() is not None: raise RuntimeError('MLX worker stopped')
            self.proc.stdin.write(json.dumps(messages)+'\n')
            self.proc.stdin.flush()
            line=''
            try:
                for line in self.proc.stdout:
                    token=json.loads(line)
                    if token is None: return
                    if not isinstance(token,str): raise RuntimeError('Decoder could not answer')
                    yield token
                raise RuntimeError('MLX worker ended')
            finally:
                # Drain cancelled generations before another session uses the worker.
                if line.strip()!='null':
                    for rest in self.proc.stdout:
                        if rest.strip()=='null': break

def resident(mode):
    if mode=='rules': return None
    with LOCK:
        if mode not in DECODERS:
            DECODERS[mode]=Decoder(mode)
            atexit.register(DECODERS[mode].close)
        return DECODERS[mode]

def sentences(tokens):
    buf=''
    count=0
    for piece in tokens:
        buf+=piece
        if '</think>' in buf: buf=buf.split('</think>')[-1]
        if re.search(r'[.!?](?:[”"])?\s*$',buf) or (len(buf.split())>=6 and buf.rstrip().endswith(',')):
            ready=buf.strip()
            if ready:
                yield ready
                if ready[-1] in '.!?': count+=1
            buf=''
            if count>=2: return
    if buf.strip() and not count: yield buf.strip()

class Brain:
    def __init__(self,mode=DEFAULT):
        self.decoder=resident(mode)
        self.mode=mode
        self.chat=Dialogue()
        self.history=[]
        self.origin=None
        self.first_token_ms=None

    def close(self):
        self.chat.close()
        self.history.clear()

    def reply(self,text):
        text=' '.join(text.split())[:320].replace('<|','').replace('|>','')
        if not text: return
        if self.chat.turn>=195: raise RuntimeError('Reset to begin another conversation')
        started=time.monotonic()
        record=self.chat.talk(text)
        self.first_token_ms=None
        op=record['tokens'][0]
        answer=record['answer'][0]
        if op in (4,5,18):
            self.history.clear()
        # Use the graph for facts and supported questions. Non-personal unknown
        # topics go to open chat instead of pretending memory contains the answer.
        open_topic=answer==121 and not re.search(r'\b(my|me|mine|i)\b',text.lower())
        if not self.decoder or (op not in (9,10,12,13) and not open_topic):
            self.origin='fari'
            response=record['reply']
            for phrase in re.split(r'(?<=[.!?]) +',response):
                yield phrase
        else:
            self.origin=self.mode
            messages=[{'role':'system','content':SYSTEM},*self.history[-8:],{'role':'user','content':text}]
            pieces=[]
            stream=self.decoder.tokens(messages)
            def measured():
                for token in stream:
                    if self.first_token_ms is None:
                        self.first_token_ms=round(1000*(time.monotonic()-started),2)
                    yield token
            try:
                for phrase in sentences(measured()):
                    pieces.append(phrase)
                    yield phrase
            finally:
                stream.close()
            response=' '.join(pieces)
            if not response:
                response='Could you say that another way?'
                yield response
        if op not in (4,5,18):
            self.history=(self.history+[{'role':'user','content':text},
                         {'role':'assistant','content':response[:480]}])[-8:]
