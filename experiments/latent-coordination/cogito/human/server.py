"""Local voice lab. Loopback only. Never logs or stores microphone data."""
import argparse
import base64
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock

import torch
from ear import ROOT, CAPTURE_FRAMES, read_pcm
from pair import split_words
from pipeline import Conversation


def samples():
    return [read_pcm(ROOT/'samples'/f'{d}_jackson_0.wav') for d in (3, 7)]


class LocalServer(ThreadingHTTPServer):
    # Browsers may hold a speculative connection open. The two workers each
    # have a single ordered pipe, so they still process one exchange at a time.
    def __init__(self, port, chat):
        super().__init__(('127.0.0.1', port), Lab)
        self.chat = chat
        self.lock = Lock()


class Lab(BaseHTTPRequestHandler):
    timeout = 15

    def log_message(self, *_):
        pass

    def allowed(self):
        host = self.headers.get('Host')
        port = self.server.server_port
        return host in (f'127.0.0.1:{port}', f'localhost:{port}') and (
            self.headers.get('Origin') in (None, 'http://' + host))

    def respond(self, payload, code=200):
        html = isinstance(payload, bytes)
        data = payload if html else json.dumps(payload).encode()
        self.send_response(code)
        self.send_header('Content-Type', ('text/html' if html else 'application/json') + '; charset=utf-8')
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Referrer-Policy', 'no-referrer')
        self.send_header('Permissions-Policy', 'microphone=(self), camera=()')
        self.send_header('Content-Security-Policy', "default-src 'none'; connect-src 'self'; "
                         "script-src 'unsafe-inline' blob:; worker-src blob:; style-src 'unsafe-inline'; "
                         "img-src data:; media-src blob: data:; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if not self.allowed():
            return self.respond({}, 403)
        if self.path == '/':
            return self.respond((ROOT/'index.html').read_bytes())
        if self.path == '/sample':
            return self.respond({'clips':[base64.b64encode(c).decode() for c in samples()]})
        self.respond({}, 404)

    def do_POST(self):
        if not self.allowed():
            return self.respond({}, 403)
        if self.path not in ('/listen', '/split'):
            return self.respond({}, 404)
        try:
            size = int(self.headers.get('Content-Length', '0'))
            if not (0 < size <= 130000 and self.headers.get_content_type() == 'application/json'):
                raise ValueError
            body = json.loads(self.rfile.read(size))
            if self.path == '/split':
                recording = base64.b64decode(body['recording'], validate=True)
                try:
                    words = split_words(recording)
                except ValueError as err:
                    return self.respond({'error':str(err)}, 400)
                return self.respond({'clips':[base64.b64encode(w).decode() for w in words]})
            clips = body['clips']
            if not isinstance(clips, list) or len(clips) != 2:
                raise ValueError
            pcm = [base64.b64decode(c, validate=True) for c in clips]
            if any(len(x) % 2 or len(x) > 2 * CAPTURE_FRAMES for x in pcm):
                raise ValueError
            with self.server.lock:
                result = self.server.chat.listen(pcm, body['world'])
        except (TypeError, ValueError, KeyError, RecursionError):
            return self.respond({'error':'Expected two short mono clips and a valid lesson set.'}, 400)
        except (RuntimeError, BrokenPipeError):
            return self.respond({'error':'The local audio worker stopped. Restart the voice lab.'}, 503)
        self.respond(result)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', type=int, default=8173)
    torch.set_num_threads(1)
    port = parser.parse_args().port
    chat = Conversation()
    try:
        with LocalServer(port, chat) as server:
            print(f'Voice lab on http://127.0.0.1:{server.server_port}/', flush=True)
            server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        chat.close()
