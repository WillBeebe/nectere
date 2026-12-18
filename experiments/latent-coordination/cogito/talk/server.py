"""Loopback-only, in-memory conversations. No request logs or saved user speech."""
import argparse
import base64
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import secrets
from threading import Lock
from time import monotonic

from dialogue import DEMO, ROOT, Dialogue, input_pcm
from speech import Speech


class Expired(Exception):
    pass


class Lab(ThreadingHTTPServer):
    daemon_threads = False

    def __init__(self, port, speech):
        super().__init__(('127.0.0.1',port), Handler)
        self.speech = speech
        self.chats = {}
        self.lock = Lock()

    def service_actions(self):
        if not self.lock.acquire(blocking=False):
            return
        try:
            for key, chat in list(self.chats.items()):
                if monotonic() - chat.updated > 1800:
                    self.chats.pop(key).close()
        finally:
            self.lock.release()

    def server_close(self):
        super().server_close()
        for key in list(self.chats):
            self.chats.pop(key).close()

    def exchange(self, session, request):
        if list(request) == ['text']:
            source = 'text'
            heard = request['text']
            if not isinstance(heard,str) or not 1 <= len(heard.strip()) <= 280:
                raise ValueError('Please send one short sentence.')
            heard = heard.strip()
        else:
            if list(request) == ['example']:
                i = request['example']
                if type(i) is not int or not 0 <= i < len(DEMO):
                    raise ValueError('Unknown example.')
                source = 'demo'
                prompt = (ROOT/f'demo/prompt-{i}.wav').read_bytes()
                raw = input_pcm(prompt)
            elif list(request) == ['pcm'] and isinstance(request['pcm'], str):
                source = 'voice'
                raw = base64.b64decode(request['pcm'],validate=True)
            else:
                raise ValueError('Send a single message or recording.')
            if len(raw) % 2 or not 3200 <= len(raw) <= 322000:
                raise ValueError('Please say one sentence in ten seconds or less.')
            heard = self.speech.listen(raw)
            if not heard:
                raise ValueError('I couldn’t hear any words. Please try again.')
        with self.lock:
            if not session:
                if len(self.chats) >= 8:
                    raise ValueError('Please reset an open conversation first.')
                session = secrets.token_urlsafe(24)
                self.chats[session] = Dialogue()
            if session not in self.chats:
                raise Expired
            chat = self.chats[session]
            if chat.turn >= 200:
                raise ValueError('This conversation reached 200 turns. Reset to start fresh.')
            try:
                row = chat.talk(heard, None if source == 'text' else self.speech.pronunciation)
            except Exception:
                self.chats.pop(session).close()
                raise
        row.update(session=session, source=source)
        if source == 'demo':
            row.update(prompt=base64.b64encode(prompt).decode())
        # A voice failure must not turn an already committed turn into a retry.
        try:
            row['voice'] = base64.b64encode(self.speech.say(row['reply'])).decode()
        except Exception:
            row['voice'] = None
        return row


class Handler(BaseHTTPRequestHandler):
    timeout = 15

    def log_message(self,*args):
        pass

    def allowed(self):
        host = self.headers.get('Host')
        port = self.server.server_port
        return (host in (f'127.0.0.1:{port}',f'localhost:{port}') and
                self.headers.get('Origin') in (None,'http://' + host))

    def respond(self,obj,status=200):
        html = isinstance(obj,bytes)
        data = obj if html else json.dumps(obj).encode()
        self.send_response(status)
        content = 'text/html' if html else 'application/json'
        self.send_header('Content-Type',content+'; charset=utf-8')
        self.send_header('Content-Length',str(len(data)))
        self.send_header('Cache-Control','no-store')
        self.send_header('Referrer-Policy','no-referrer')
        self.send_header('Permissions-Policy','microphone=(self),camera=()')
        self.send_header('Content-Security-Policy',"default-src 'none'; connect-src 'self'; "
            "script-src 'unsafe-inline' blob:; worker-src blob:; style-src 'unsafe-inline'; "
            "img-src data:; media-src blob: data:; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if not self.allowed():
            return self.respond({},403)
        if self.path != '/':
            return self.respond({},404)
        self.respond((ROOT/'index.html').read_bytes())

    def do_POST(self):
        if not self.allowed():
            return self.respond({},403)
        if self.path not in ('/turn','/reset'):
            return self.respond({},404)
        try:
            size = int(self.headers.get('Content-Length','0'))
            if not (0 < size <= 440000 and self.headers.get_content_type() == 'application/json'):
                raise ValueError('Invalid audio or text payload.')
            payload = json.loads(self.rfile.read(size))
            if not isinstance(payload,dict) or not isinstance(payload.get('session',''), str):
                raise ValueError('Invalid turn.')
            key = payload.pop('session','')
            if self.path == '/reset':
                with self.server.lock:
                    if key in self.server.chats:
                        self.server.chats.pop(key).close()
                return self.respond({})
            result = self.server.exchange(key,payload)
        except Expired:
            return self.respond({'error':'Conversation expired. Press Reset and start fresh.'},410)
        except (TypeError, ValueError, RecursionError) as error:
            return self.respond({'error':str(error)[:100]},400)
        except (OSError, RuntimeError, KeyError, IndexError):
            return self.respond({'error':'The local conversation stopped. Press Reset to start over.'},503)
        self.respond(result)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port',type=int,default=8174)
    args = parser.parse_args()
    with Lab(args.port,Speech()) as server:
        print(f'Conversation lab on http://127.0.0.1:{server.server_port}/',flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
