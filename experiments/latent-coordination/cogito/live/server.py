"""Private, turn-based Cogito preview. No disk recordings or transcript logs."""
import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
import json
from pathlib import Path

from aiohttp import web, WSMsgType

HERE = Path(__file__).resolve().parent
PROMPTS = HERE.parent / "talk" / "demo"
IN_RATE, OUT_RATE = 16000, 24000
MAX_PCM = 20 * IN_RATE * 2
MAX_TEXT = 320
DEMO_COUNT = 6
ASSETS = {
    "/": ("index.html", "text/html"),
    "/app.js": ("app.js", "text/javascript"),
    "/capture.js": ("capture.js", "text/javascript"),
    "/icon.svg": ("icon.svg", "image/svg+xml"),
    "/style.css": ("style.css", "text/css"),
}


def demo_pcm(index):
    from speech import input_pcm
    return input_pcm((PROMPTS / f"prompt-{index}.wav").read_bytes())


@web.middleware
async def local_only(request, handler):
    # Treat the TCP listener as authoritative, independent of forwarded headers.
    address = request.transport.get_extra_info("sockname")
    port = address[1]
    host = request.headers.get("Host", "")
    origins = request.headers.getall("Origin", [])
    if (request.remote != "127.0.0.1" or
            host not in (f"127.0.0.1:{port}", f"localhost:{port}") or
            (origins and origins != ["http://" + host])):
        raise web.HTTPForbidden(text="Open this page on the local listener.")
    response = await handler(request)
    if not response.prepared:
        response.headers.update({
            "Cache-Control": "no-store",
            "X-Content-Type-Options": "nosniff",
            "Referrer-Policy": "no-referrer",
            "Permissions-Policy": "microphone=(self), camera=()",
            "Content-Security-Policy": (
                f"default-src 'self'; connect-src 'self' ws://{host}; "
                "object-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"
            ),
        })
    return response


async def asset(request):
    name, kind = ASSETS[request.path]
    return web.Response(body=await asyncio.to_thread((HERE / name).read_bytes),
                        content_type=kind, charset="utf-8")


async def sample(request):
    path = PROMPTS / ("prompt-" + request.match_info["index"] + ".wav")
    return web.Response(body=await asyncio.to_thread(path.read_bytes), content_type="audio/wav")


class InvalidTurn(Exception):
    pass


def close_iter(iterator):
    if hasattr(iterator, "close"):
        iterator.close()


class Conversation:
    def __init__(self, socket, speech, loader):
        self.ws = socket
        self.speech = speech
        self.loader = loader
        self.turn = 0
        self.task = self.stream = self.brain = None
        # Cancel stops delivery immediately. Serialized worker calls let in-flight
        # generators unwind before the next reply or close can touch the same brain.
        self.actor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="chat")
        self.voice = ThreadPoolExecutor(max_workers=1, thread_name_prefix="voice")

    async def work(self, pool, fn, *args):
        return await asyncio.get_running_loop().run_in_executor(pool, fn, *args)

    async def event(self, kind, **values):
        await self.ws.send_json({"type": kind, "turn": self.turn, **values})

    async def cancel(self, notify=True):
        self.stream = None
        task, self.task = self.task, None
        if task and not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError, ConnectionError):
                await task
        if notify:
            await self.event("cancelled")

    async def close(self):
        await self.cancel(False)
        try:
            if self.brain:
                await self.work(self.actor, self.brain.close)
        finally:
            self.actor.shutdown(wait=False)
            self.voice.shutdown(wait=False)

    async def push(self, pcm):
        if not pcm or len(pcm) % 2:
            raise InvalidTurn("Use whole 16-bit audio samples.")
        self.received += len(pcm)
        if self.received > MAX_PCM:
            raise InvalidTurn("Try a shorter message, up to 20 seconds.")
        partial = await self.work(self.actor, self.stream.feed, pcm)
        if partial and partial != self.partial:
            self.partial = partial
            await self.event("partial", text=partial)

    async def listen(self, index):
        if index is not None:
            pcm = await asyncio.to_thread(self.loader, index)
            step = IN_RATE * 2 // 25
            start = asyncio.get_running_loop().time()
            for i in range(0, len(pcm), step):
                await self.push(pcm[i:i+step])
                deadline = start + min(i + step, len(pcm)) / (2 * IN_RATE)
                await asyncio.sleep(max(0, deadline - asyncio.get_running_loop().time()))
        stream, self.stream = self.stream, None
        return (await self.work(self.actor, stream.finish) or "").strip()

    async def reply(self, text):
        # Iterating (rather than just creating) either generator may block.
        iterator = await self.work(self.actor, lambda: iter(self.brain.reply(text)))
        have_text = False
        try:
            while (phrase := await self.work(self.actor, next, iterator, None)) is not None:
                if not isinstance(phrase, str) or not phrase.strip():
                    continue
                have_text = True
                await self.event("phrase", text=phrase.strip(), origin=getattr(self.brain, "origin", None))
                if self.speak:
                    try:
                        await self.say(phrase)
                    except ConnectionError:
                        raise
                    except Exception:
                        self.speak = False
                        await self.event("notice", message="Voice unavailable. Showing text instead.")
        finally:
            self.actor.submit(close_iter, iterator)
        if not have_text:
            raise InvalidTurn("No answer came back. Try another sentence.")

    async def say(self, phrase):
        options = {"voice": "espeak"} if self.quick else {}
        chunks = await self.work(self.voice, lambda: iter(self.speech.chunks(phrase, **options)))
        try:
            while (pcm := await self.work(self.voice, next, chunks, None)) is not None:
                if pcm:
                    await self.ws.send_bytes(pcm)
        finally:
            self.voice.submit(close_iter, chunks)

    async def respond(self, text=None, index=None):
        try:
            if text is None:
                text = await self.listen(index)
            if not text:
                raise InvalidTurn("I didn’t catch any words. Try again or type a message.")
            await self.event("final", text=text)
            await self.reply(text)
            await self.event("done")
        except InvalidTurn as exc:
            await self.event("error", message=str(exc))
        except ConnectionError:
            return
        except Exception:
            await self.event("error", message="This turn could not finish. Try typing a short sentence.")
        finally:
            self.stream = None

    def busy(self):
        return self.task and not self.task.done()

    async def receive(self, msg):
        if msg.type == WSMsgType.BINARY:
            # Audio already in flight after an automatic endpoint is harmless.
            if self.stream is None or self.busy():
                return
            await self.push(msg.data)
            if (self.received >= MAX_PCM or
                    (self.auto and self.stream.voiced and self.stream.silence_ms >= 550)):
                self.task = asyncio.create_task(self.respond())
            return
        if msg.type != WSMsgType.TEXT:
            return
        try:
            data = json.loads(msg.data)
        except (ValueError, RecursionError):
            raise InvalidTurn("Expected a JSON message.") from None
        if not isinstance(data, dict):
            raise InvalidTurn("Expected a command.")
        kind = data.get("type")
        if kind == "cancel":
            await self.cancel()
            return
        if kind == "end":
            if self.stream is not None and not self.busy():
                self.task = asyncio.create_task(self.respond())
            return
        if kind not in ("start", "demo", "text"):
            raise InvalidTurn("Unknown command.")
        await self.cancel(False)
        self.turn += 1
        self.speak = data.get("speak", True) is not False
        self.quick = data.get("quick") is True
        if kind == "text":
            text = data.get("text")
            if not isinstance(text, str) or not 1 <= len(text.strip()) <= MAX_TEXT:
                raise InvalidTurn(f"Please send 1–{MAX_TEXT} characters.")
            self.task = asyncio.create_task(self.respond(text=text.strip()))
            return
        index = data.get("index", 0)
        if kind == "demo" and (type(index) is not int or not 0 <= index < DEMO_COUNT):
            raise InvalidTurn("Unknown example.")
        self.partial = ""
        self.received = 0
        self.auto = data.get("auto") is True
        self.stream = await self.work(self.actor, self.speech.stream)
        await self.event("listening")
        if kind == "demo":
            self.task = asyncio.create_task(self.respond(index=index))


def create_app(speech, brain_factory=None, *, loader=demo_pcm):
    if brain_factory is None:
        from bridge import LiveBrain
        brain_factory = LiveBrain
    app = web.Application(middlewares=[local_only])
    sockets = set()

    async def websocket(request):
        if len(sockets) >= 8:
            raise web.HTTPServiceUnavailable(text="Close an unused local conversation first.")
        ws = web.WebSocketResponse(heartbeat=25, compress=False, max_msg_size=65536)
        await ws.prepare(request)
        sockets.add(ws)
        session = Conversation(ws, speech, loader)
        try:
            session.brain = await session.work(session.actor, brain_factory)
            await ws.send_json({"type": "ready", "in_rate": IN_RATE, "out_rate": OUT_RATE})
            async for msg in ws:
                if msg.type == WSMsgType.ERROR:
                    break
                try:
                    await session.receive(msg)
                except InvalidTurn as exc:
                    await session.cancel(False)
                    await session.event("error", message=str(exc))
                except ConnectionError:
                    break
                except Exception:
                    await session.cancel(False)
                    await session.event("error", message="Input unavailable. Try typing your message.")
        except ConnectionError:
            pass
        finally:
            sockets.discard(ws)
            await session.close()
        return ws

    async def shutdown(_app):
        await asyncio.gather(*(ws.close(code=1001) for ws in list(sockets)), return_exceptions=True)

    app.on_shutdown.append(shutdown)
    for path in ASSETS:
        app.router.add_get(path, asset)
    app.router.add_get(r"/demo/{index:[0-5]}.wav", sample)
    app.router.add_get("/ws", websocket)
    return app


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8177)
    args = parser.parse_args()
    from speech import Speech
    speech = Speech()
    web.run_app(create_app(speech), host="127.0.0.1", port=args.port, access_log=None)


if __name__ == "__main__":
    main()
