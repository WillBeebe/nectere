"""Loopback tests with deterministic speech and brain stand-ins, no input device."""
import asyncio
import threading
import unittest

from aiohttp import WSServerHandshakeError
from aiohttp.test_utils import TestClient, TestServer

from server import create_app


class Input:
    voiced = False
    silence_ms = 0

    def feed(self, pcm):
        if any(pcm):
            self.voiced = True
            self.silence_ms = 0
        else:
            self.silence_ms += len(pcm) / 32
        return "my keys" if self.voiced else ""

    def finish(self):
        return "my keys are here" if self.voiced else ""


class Speech:
    def stream(self):
        return Input()

    def chunks(self, phrase, voice="af_heart"):
        if phrase == "broken":
            raise RuntimeError("private details")
        yield {"af_heart": b"\x11\x00", "espeak": b"\x22\x00"}[voice] * 20


class Brain:
    def __init__(self):
        self.actor = threading.get_ident()
        self.history = []
        self.blocked = threading.Event()
        self.release = threading.Event()
        self.closed = threading.Event()

    def reply(self, text):
        if threading.get_ident() != self.actor:
            raise RuntimeError("wrong worker")
        if text == "wait":
            self.blocked.set()
            self.release.wait(timeout=3)
        self.origin = "fari" if text.startswith("my keys") else "large-tuned"
        self.history.append(text)
        yield text
        yield "turn " + str(len(self.history))

    def close(self):
        self.closed.set()


class TestConversation(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.brains = []

        def factory():
            brain = Brain()
            self.brains.append(brain)
            return brain

        app = create_app(Speech(), factory, loader=lambda index: b"\x01\x00" * (index + 1))
        self.client = TestClient(TestServer(app, host="127.0.0.1"))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)

    async def connect(self):
        ws = await self.client.ws_connect("/ws", origin=str(self.client.make_url("/").origin()))
        self.assertEqual(await ws.receive_json(timeout=1), {
            "type": "ready", "in_rate": 16000, "out_rate": 24000,
        })
        return ws

    async def check(self, ws, kind, turn=1, **values):
        msg = await ws.receive_json(timeout=1)
        self.assertEqual(msg["type"], kind, msg)
        self.assertEqual(msg["turn"], turn)
        for key, val in values.items():
            self.assertEqual(msg[key], val)
        return msg

    async def answer(self, ws, text, turn=1, num=1, audio=False):
        await self.check(ws, "final", turn, text=text)
        for phrase in (text, "turn " + str(num)):
            expected = "fari" if text.startswith("my keys") else "large-tuned"
            await self.check(ws, "phrase", turn, text=phrase, origin=expected)
            if audio:
                self.assertEqual(await ws.receive_bytes(timeout=1), b"\x11\x00" * 20)
        await self.check(ws, "done", turn)

    async def test_assets_and_origin(self):
        for path in ["/", "/app.js", "/capture.js", "/icon.svg", "/style.css", "/demo/0.wav"]:
            page = await self.client.get(path)
            self.assertEqual(page.status, 200, path)
            self.assertEqual(page.headers["Cache-Control"], "no-store")
            self.assertIn("frame-ancestors 'none'", page.headers["Content-Security-Policy"])
            body = await page.read()
            self.assertTrue(body)
            if path.endswith(".wav"):
                self.assertEqual(body[:4], b"RIFF")
        self.assertEqual((await self.client.get("/demo/6.wav")).status, 404)
        self.assertEqual((await self.client.get("/brain.py")).status, 404)
        self.assertEqual((await self.client.get("/", headers={"Host": "elsewhere.invalid"})).status, 403)
        with self.assertRaises(WSServerHandshakeError) as ctx:
            await self.client.ws_connect("/ws", origin="https://elsewhere.invalid")
        self.assertEqual(ctx.exception.status, 403)
        self.assertFalse(self.brains)

    async def test_text_chat_and_connection_isolation(self):
        first, second = await self.connect(), await self.connect()
        self.assertNotEqual(self.brains[0].actor, threading.get_ident())
        for ws, text, turn in [(first, "one", 1), (first, "two", 2), (second, "three", 1)]:
            await ws.send_json({"type": "text", "text": text, "speak": False})
            await self.answer(ws, text, turn, turn)
        self.assertEqual([b.history for b in self.brains], [["one", "two"], ["three"]])
        await first.close()
        self.assertTrue(await asyncio.to_thread(self.brains[0].closed.wait, 1))
        self.assertFalse(self.brains[1].closed.is_set())

    async def test_quick_voice_is_opt_in_per_turn(self):
        ws = await self.connect()
        for turn, options in enumerate([{"quick": True}, {}, {"quick": "true"}], 1):
            await ws.send_json({"type": "text", "text": "hello", **options})
            await self.check(ws, "final", turn)
            expected = b"\x22\x00" if turn == 1 else b"\x11\x00"
            for _ in range(2):
                await self.check(ws, "phrase", turn)
                self.assertEqual(await ws.receive_bytes(timeout=1), expected * 20)
            await self.check(ws, "done", turn)

    async def test_pcm_stream_and_manual_end(self):
        ws = await self.connect()
        await ws.send_json({"type": "start"})
        await self.check(ws, "listening")
        await ws.send_bytes(b"\x01\x00" * 640)
        await self.check(ws, "partial", text="my keys")
        await ws.send_bytes(b"\x01\x00" * 640)  # same partial is suppressed
        await ws.send_json({"type": "end"})
        await self.answer(ws, "my keys are here", audio=True)

    async def test_auto_end_and_next_demo(self):
        ws = await self.connect()
        await ws.send_json({"type": "start", "auto": True, "speak": False})
        await self.check(ws, "listening")
        await ws.send_bytes(bytes(18000))  # silence before speech should not end turn
        await ws.send_bytes(b"\x01\x00" * 640)
        await self.check(ws, "partial", text="my keys")
        await ws.send_bytes(bytes(18000))
        await ws.send_bytes(bytes(1280))  # trailing capture after auto endpoint
        await self.answer(ws, "my keys are here")
        await ws.send_json({"type": "demo", "index": 2, "speak": False})
        await self.check(ws, "listening", 2)
        await self.check(ws, "partial", 2, text="my keys")
        await self.answer(ws, "my keys are here", 2, 2)

    async def test_cancel_during_blocked_generation(self):
        ws = await self.connect()
        brain = self.brains[0]
        await ws.send_json({"type": "text", "text": "wait"})
        await self.check(ws, "final", text="wait")
        try:
            self.assertTrue(await asyncio.to_thread(brain.blocked.wait, 1))
            await ws.send_json({"type": "cancel"})
            await self.check(ws, "cancelled")
        finally:
            brain.release.set()
        await ws.send_json({"type": "text", "text": "again", "speak": False})
        await self.answer(ws, "again", 2, 2)

    async def test_bad_input_and_voice_fallback(self):
        ws = await self.connect()
        await ws.send_json({"type": "start"})
        await self.check(ws, "listening")
        await ws.send_bytes(b"\x01")
        await self.check(ws, "error")
        await ws.send_json({"type": "text", "text": " "})
        await self.check(ws, "error", 2)
        await ws.send_json({"type": "demo", "index": -1})
        await self.check(ws, "error", 3)
        await ws.send_json({"type": "text", "text": "broken"})
        await self.check(ws, "final", 4, text="broken")
        await self.check(ws, "phrase", 4, text="broken")
        notice = await self.check(ws, "notice", 4)
        self.assertNotIn("private", notice["message"])
        await self.check(ws, "phrase", 4, text="turn 1")
        await self.check(ws, "done", 4)


if __name__ == "__main__":
    unittest.main()
