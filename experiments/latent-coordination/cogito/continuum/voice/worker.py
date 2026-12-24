"""Self-contained binary-framed local ASR / TTS worker embedded inside Nectere.

Protocol (both stdin and stdout):
  [4-byte LE uint32 header_len][UTF-8 JSON header][4-byte LE uint32 bin_len][raw bytes]

Roles:
  --role asr : Sherpa-ONNX Zipformer streaming ASR + WebRTC VAD (+ optional Silero/Parakeet)
  --role tts : Tuned Kokoro ONNX TTS (CPU arena + spinning + cached styles + silence trim + clause streaming)
"""
from collections import deque
import json
import math
import os
from pathlib import Path
import re
import struct
import sys

import numpy as np

IN_RATE = 16000
OUT_RATE = 24000
FRAME_MS = 20
FRAME_SAMPLES = IN_RATE * FRAME_MS // 1000  # 320 samples (640 bytes)
_LEAD = np.zeros(IN_RATE // 10, dtype=np.float32)  # 100 ms lead context
_TAIL = np.zeros(9600, dtype=np.float32)           # 600 ms max right context
_EMPTY_F32 = np.zeros(0, dtype=np.float32)

VOICES = {
    "atlas": "am_michael",
    "lumen": "af_heart",
    "nova": "af_nova",
    "orion": "am_adam",
    "vega": "af_bella",
    "lyra": "bf_emma",
    "cyrus": "bm_george",
    "echo": "af_sky",
    "solis": "am_echo",
    "kepler": "bm_daniel",
    "mira": "bf_alice",
    "zenith": "am_onyx",
}
ASR_FILES = ("tokens.txt", "encoder.onnx", "decoder.onnx", "joiner.onnx")
TTS_FILES = ("kokoro.onnx", "voices.bin")

_stdin = sys.stdin.buffer
_stdout = sys.stdout.buffer


def read_exact(n: int) -> bytes:
    if n == 0:
        return b""
    buf = bytearray(n)
    view = memoryview(buf)
    got = 0
    while got < n:
        chunk = _stdin.read(n - got)
        if not chunk:
            raise EOFError("pipe closed")
        view[got:got + len(chunk)] = chunk
        got += len(chunk)
    return bytes(buf)


def read_frame():
    hdr_len_raw = _stdin.read(4)
    if not hdr_len_raw:
        return None, None
    if len(hdr_len_raw) < 4:
        raise EOFError("truncated header length")
    (hdr_len,) = struct.unpack("<I", hdr_len_raw)
    hdr = json.loads(read_exact(hdr_len))
    (bin_len,) = struct.unpack("<I", read_exact(4))
    payload = read_exact(bin_len)
    return hdr, payload


def write_frame(hdr: dict, payload: bytes = b""):
    raw_hdr = json.dumps(hdr, separators=(",", ":")).encode("utf-8")
    _stdout.write(struct.pack("<I", len(raw_hdr)))
    _stdout.write(raw_hdr)
    _stdout.write(struct.pack("<I", len(payload)))
    if payload:
        _stdout.write(payload)
    _stdout.flush()


def resolve_assets(required_files) -> Path:
    assets = Path(os.getenv("COGITAMUS_VOICE_DIR", "~/.cache/cogitamus/voice-v1")).expanduser()
    if not all((assets / name).is_file() for name in required_files):
        raise RuntimeError(f"Missing local models in {assets}")
    return assets


def phrases(text: str, max_words: int = 8):
    """Split longer text into natural clauses for fast TTFA without creating tiny orphan fragments."""
    words = text.split()
    if len(words) <= max_words:
        yield text.strip()
        return
    current = []
    n = len(words)
    for idx, word in enumerate(words):
        current.append(word)
        rem = n - idx - 1
        sent_end = bool(re.search(r'[.!?;][”"’)]*$', word))
        clause_end = bool(re.search(r'[:,…][”"’)]*$', word))
        if (sent_end and rem >= 2) or (clause_end and len(current) >= 4 and rem >= 3) or (len(current) >= max_words and rem >= 3):
            yield " ".join(current)
            current = []
    if current:
        yield " ".join(current)


def trim_silence(samples: np.ndarray, sr: int = OUT_RATE) -> np.ndarray:
    """Trim Kokoro leading (~115ms) & trailing (~359ms) silence while preserving smooth ramps."""
    if len(samples) == 0:
        return samples
    mask = np.abs(samples) > 0.004
    if not np.any(mask):
        return samples
    first = int(np.argmax(mask))
    last = len(samples) - int(np.argmax(mask[::-1]))
    lead_pad = int(sr * 0.012)  # 12 ms lead preserves soft initial consonants
    tail_pad = int(sr * 0.024)  # 24 ms tail keeps smooth sentence ending
    start = max(0, first - lead_pad)
    end = min(len(samples), last + tail_pad)
    trimmed = np.array(samples[start:end], dtype=np.float32, copy=True)
    ramp = min(48, len(trimmed) // 4)  # 2 ms fade-in / fade-out
    if ramp > 1:
        fade = np.linspace(0.0, 1.0, ramp, dtype=np.float32)
        trimmed[:ramp] *= fade
        trimmed[-ramp:] *= fade[::-1]
    return trimmed


class CogitoVADModel:
    """Frozen 2-layer Cogito MLP trained to separate speech from silence, room noise, and coughs."""

    def __init__(self, payload: str):
        data = json.loads(payload)
        self.mean = np.array(data["mean"], dtype=np.float32)
        self.std = np.array(data["std"], dtype=np.float32)
        self.w1 = np.array(data["w1"], dtype=np.float32)
        self.b1 = np.array(data["b1"], dtype=np.float32)
        self.w2 = np.array(data["w2"], dtype=np.float32)
        self.b2 = float(data["b2"])
        self.window = np.hanning(FRAME_SAMPLES).astype(np.float32)
        freqs = np.fft.rfftfreq(FRAME_SAMPLES, d=1.0 / IN_RATE)
        self.low_mask = (freqs >= 80) & (freqs < 300)
        self.mid_mask = (freqs >= 300) & (freqs < 2500)
        self.high_mask = (freqs >= 3000) & (freqs <= 8000)
        self.flat_mask = (freqs >= 100) & (freqs <= 7500)

    def score_features(self, feat: np.ndarray) -> float:
        z = (feat - self.mean) / self.std
        h = np.tanh(z @ self.w1 + self.b1)
        logit = float(h @ self.w2 + self.b2)
        return 1.0 / (1.0 + math.exp(-max(-20.0, min(20.0, logit))))


def _load_cogito_vad() -> CogitoVADModel | None:
    raw = os.getenv("COGITAMUS_SILENCE_MODEL_JSON", "")
    if not raw:
        local = Path(__file__).resolve().parent / "silence_model.json" if "__file__" in globals() else None
        if local is not None and local.exists():
            raw = local.read_text()
    return CogitoVADModel(raw) if raw else None


class CogitoVADState:
    """Causal per-turn 14-feature extractor + Cogito MLP speech scorer (~20 us/frame)."""

    def __init__(self, model: CogitoVADModel):
        import webrtcvad
        self.model = model
        self._vad = webrtcvad.Vad(3)
        self.noise_rms = 0.0025
        self.speaker_rms = 0.0
        self.prev_mag = None
        self.prev_db = -60.0
        self.harm_hist = [0.0] * 5
        self.harm_idx = 0
        self.frame_num = 0

    def score(self, raw_bytes: bytes) -> float:
        m = self.model
        raw_i16 = np.frombuffer(raw_bytes, dtype="<i2")
        x = raw_i16.astype(np.float32) / 32768.0
        rms = float(np.sqrt(np.mean(x * x) + 1e-12))
        peak = float(np.max(np.abs(x)))
        log_rms = math.log10(rms + 1e-6)
        rms_db = 20.0 * log_rms

        zcr = float(np.mean((x[1:] >= 0.0) != (x[:-1] >= 0.0)))
        crest = min(peak / (rms + 1e-6), 12.0) / 12.0

        spec = np.fft.rfft(x * m.window)
        mag = np.abs(spec)
        power = mag * mag + 1e-12
        total_p = float(np.sum(power)) + 1e-12
        low_ratio = float(np.sum(power[m.low_mask])) / total_p
        mid_ratio = float(np.sum(power[m.mid_mask])) / total_p
        high_ratio = float(np.sum(power[m.high_mask])) / total_p

        fp = power[m.flat_mask]
        flatness = max(0.0, min(1.0, float(math.exp(float(np.mean(np.log(fp)))) / (float(np.mean(fp)) + 1e-12))))

        xm = x - float(np.mean(x))
        energy = float(np.dot(xm, xm)) + 1e-12
        if rms > 1e-4:
            f_ac = np.fft.rfft(xm, n=512)
            ac = np.fft.irfft(f_ac * np.conj(f_ac), n=512)[38:214]
            pitch_corr = max(0.0, min(1.0, float(np.max(ac)) / energy))
        else:
            pitch_corr = 0.0

        if self.prev_mag is None:
            flux = 0.0
        else:
            diff = np.maximum(0.0, mag - self.prev_mag)
            flux = float(np.sum(diff)) / (float(np.sum(mag)) + 1e-5)
        self.prev_mag = mag

        delta_db = max(-30.0, min(30.0, rms_db - self.prev_db)) / 30.0
        self.prev_db = rms_db

        try:
            vad3 = 1.0 if self._vad.is_speech(raw_bytes, IN_RATE) else 0.0
        except Exception:
            vad3 = 0.0

        harm = pitch_corr * (1.0 - flatness)
        self.harm_hist[self.harm_idx] = harm
        self.harm_idx = (self.harm_idx + 1) % len(self.harm_hist)
        harm_sustained = sum(self.harm_hist) / len(self.harm_hist)

        if self.frame_num < 3:
            self.noise_rms = min(self.noise_rms, max(rms, 1e-5)) if self.frame_num > 0 else max(rms, 1e-5)
        elif rms < self.noise_rms:
            self.noise_rms = 0.85 * self.noise_rms + 0.15 * rms
        elif harm < 0.20 and flatness > 0.30:
            self.noise_rms = 0.96 * self.noise_rms + 0.04 * rms
        else:
            self.noise_rms = 0.995 * self.noise_rms + 0.005 * min(rms, self.noise_rms * 2.0)

        snr_db = max(-10.0, min(45.0, 20.0 * math.log10((rms + 1e-6) / (self.noise_rms + 1e-6)))) / 45.0

        if self.speaker_rms > 1e-5:
            rel_spk_db = max(-35.0, min(10.0, 20.0 * math.log10((rms + 1e-6) / (self.speaker_rms + 1e-6)))) / 35.0
        else:
            rel_spk_db = 0.0

        if pitch_corr > 0.45 and flatness < 0.25 and rms > self.noise_rms * 2.5:
            if self.speaker_rms == 0.0:
                self.speaker_rms = rms
            else:
                self.speaker_rms = 0.94 * self.speaker_rms + 0.06 * rms

        self.frame_num += 1
        feat = np.array([
            (log_rms + 4.0) / 4.0,
            snr_db,
            rel_spk_db,
            zcr,
            crest,
            flatness,
            pitch_corr,
            low_ratio,
            mid_ratio,
            high_ratio,
            min(flux, 2.0) / 2.0,
            delta_db,
            vad3,
            harm_sustained,
        ], dtype=np.float32)
        return m.score_features(feat)


class StreamingTurn:
    """Per-turn streaming Zipformer ASR + Cogito neural silence/cough detector with adaptive flush."""

    def __init__(self, asr, vad_model: CogitoVADModel | None = None):
        import webrtcvad
        self._asr = asr
        self._cogito = CogitoVADState(vad_model) if vad_model is not None else None
        self._vad = webrtcvad.Vad(3)
        self._votes = deque(maxlen=8)
        self._speech_streak = 0
        self._residual = b""
        self.voiced = False
        self.silence_ms = 0
        self.partial = ""
        self._stream = asr.create_stream()
        self._stream.accept_waveform(IN_RATE, _LEAD)

    def _decode(self, samples: np.ndarray, final: bool = False) -> str:
        stream = self._stream
        if len(samples) > 0:
            stream.accept_waveform(IN_RATE, samples)
        if final:
            stream.input_finished()
        while self._asr.is_ready(stream):
            self._asr.decode_stream(stream)
        return self._asr.get_result(stream).strip().lower() if self.voiced else ""

    def feed(self, pcm_bytes: bytes) -> str:
        if self._stream is None:
            raise RuntimeError("Turn already finished")
        if len(pcm_bytes) % 2:
            raise ValueError("Expected whole PCM16 samples")
        if not pcm_bytes:
            return self.partial
        frames = self._residual + pcm_bytes
        width = FRAME_SAMPLES * 2
        end = (len(frames) // width) * width
        for i in range(0, end, width):
            raw = frames[i:i + width]
            if self._cogito is not None:
                active = self._cogito.score(raw) >= 0.55
            else:
                active = (
                    self._vad.is_speech(raw, IN_RATE)
                    and np.frombuffer(raw, dtype="<i2").std() > 0.002 * 32768
                )
            self._votes.append(bool(active))
            if sum(self._votes) >= 5:
                self.voiced = True
            if active:
                self._speech_streak += 1
                # Require 100 ms (5 consecutive speech frames) before resetting silence so
                # transient coughs, throat clears, and clicks never hold the turn open.
                if self._speech_streak >= 5:
                    self.silence_ms = 0
                else:
                    self.silence_ms += FRAME_MS
            else:
                self._speech_streak = 0
                self.silence_ms += FRAME_MS
        self._residual = frames[end:]
        samples = np.frombuffer(pcm_bytes, dtype="<i2").astype(np.float32) / 32768.0
        self.partial = self._decode(samples, final=False)
        return self.partial

    def finish(self) -> str:
        """Adaptive flush: only feed the missing right context beyond silence already received."""
        if self._stream is None:
            raise RuntimeError("Turn already finished")
        try:
            if self.voiced:
                need = max(0, len(_TAIL) - self.silence_ms * (IN_RATE // 1000))
                pad = _TAIL[:need] if need > 0 else _EMPTY_F32
                self.partial = self._decode(pad, final=True)
            return self.partial
        finally:
            self._stream = None
            self._residual = b""


class EnglishModels:
    """Optional Silero VAD + offline Parakeet TDT recognizer when COGITAMUS_SPEECH_MODELS is set."""

    def __init__(self, directory: Path):
        import onnxruntime as ort
        import sherpa_onnx
        config = ort.SessionOptions()
        config.intra_op_num_threads = 1
        config.inter_op_num_threads = 1
        config.log_severity_level = 3
        self.detector = ort.InferenceSession(
            str(directory / "silero_vad.onnx"), config, providers=["CPUExecutionProvider"]
        )
        path = directory / "sherpa-onnx-nemo-parakeet-tdt-0.6b-v2-int8"
        self.asr = sherpa_onnx.OfflineRecognizer.from_transducer(
            encoder=str(path / "encoder.int8.onnx"),
            decoder=str(path / "decoder.int8.onnx"),
            joiner=str(path / "joiner.int8.onnx"),
            tokens=str(path / "tokens.txt"),
            num_threads=4,
            model_type="nemo_transducer",
        )

    def decode(self, samples: np.ndarray) -> str:
        stream = self.asr.create_stream()
        stream.accept_waveform(IN_RATE, samples)
        self.asr.decode_stream(stream)
        return stream.result.text.strip()


class EnglishTurn:
    def __init__(self, models: EnglishModels, preview: StreamingTurn):
        self.models = models
        self.preview = preview
        self.h = np.zeros((2, 1, 64), dtype=np.float32)
        self.c = np.zeros_like(self.h)
        self.pcm = bytearray()
        self.cursor = self.last_voice = self.votes = 0
        self.voiced = False

    @property
    def silence_ms(self) -> int:
        return (len(self.pcm) - self.last_voice) // 32

    def detect(self, flush: bool = False):
        while self.cursor + 1024 <= len(self.pcm) or (flush and self.cursor < len(self.pcm)):
            block = self.pcm[self.cursor:self.cursor + 1024]
            self.cursor += len(block)
            x = np.frombuffer(block.ljust(1024, b"\0"), dtype="<i2").astype(np.float32) / 32768.0
            prob, self.h, self.c = self.models.detector.run(
                None, {"x": x.reshape(1, -1), "h": self.h, "c": self.c}
            )
            active = prob.item() >= (0.35 if self.voiced else 0.5)
            self.votes = ((self.votes << 1) | int(active)) & 31
            if active and self.votes.bit_count() >= 3:
                self.last_voice = self.cursor
                self.voiced = True

    def feed(self, pcm: bytes) -> str:
        self.pcm.extend(pcm)
        self.detect()
        text = self.preview.feed(pcm)
        return text if self.voiced else ""

    def finish(self) -> str:
        self.detect(flush=True)
        if not self.voiced:
            return ""
        samples = np.frombuffer(self.pcm, dtype="<i2").astype(np.float32) / 32768.0
        return self.models.decode(samples)


class ASRWorker:
    def __init__(self, streaming: bool):
        import sherpa_onnx
        assets = resolve_assets(ASR_FILES)
        self._asr = sherpa_onnx.OnlineRecognizer.from_transducer(
            tokens=str(assets / "tokens.txt"),
            encoder=str(assets / "encoder.onnx"),
            decoder=str(assets / "decoder.onnx"),
            joiner=str(assets / "joiner.onnx"),
            num_threads=2,
            sample_rate=IN_RATE,
            feature_dim=80,
            provider="cpu",
        )
        self._streams = {}
        self._vad_model = _load_cogito_vad()
        # Warm Zipformer graph cleanly before marking ready.
        warm = StreamingTurn(self._asr, self._vad_model)
        warm.feed(bytes(IN_RATE * 2))
        warm.finish()

        self._english = None
        directory = os.getenv("COGITAMUS_SPEECH_MODELS")
        if directory and streaming:
            self._english = EnglishModels(Path(directory))
            t = EnglishTurn(self._english, StreamingTurn(self._asr, self._vad_model))
            t.feed(bytes(IN_RATE * 2))
            t.finish()
            self._english.decode(np.zeros(IN_RATE, dtype=np.float32))

    def _new_turn(self):
        base = StreamingTurn(self._asr, self._vad_model)
        if self._english is not None:
            return EnglishTurn(self._english, base)
        return base

    def listen_full(self, pcm_bytes: bytes) -> str:
        import webrtcvad
        if len(pcm_bytes) % 2:
            raise ValueError("Expected whole PCM16 samples")
        samples = np.frombuffer(pcm_bytes, dtype="<i2").astype(np.float32) / 32768.0
        cogito = CogitoVADState(self._vad_model) if self._vad_model is not None else None
        vad = webrtcvad.Vad(3)
        votes = deque(maxlen=8)
        has_voice = False
        for start in range(0, len(samples) - FRAME_SAMPLES + 1, FRAME_SAMPLES):
            end = start + FRAME_SAMPLES
            raw = pcm_bytes[start * 2:end * 2]
            act = (cogito.score(raw) >= 0.55) if cogito is not None else (
                vad.is_speech(raw, IN_RATE) and samples[start:end].std() > 0.002
            )
            votes.append(bool(act))
            if sum(votes) >= 5:
                has_voice = True
                break
        if not has_voice:
            return ""
        peak = float(np.max(np.abs(samples)))
        if 0 < peak < 0.2:
            samples = samples * min(16.0, 0.2 / peak)
        stream = self._asr.create_stream()
        stream.accept_waveform(IN_RATE, _LEAD)
        stream.accept_waveform(IN_RATE, samples)
        stream.accept_waveform(IN_RATE, _TAIL)
        stream.input_finished()
        while self._asr.is_ready(stream):
            self._asr.decode_stream(stream)
        return self._asr.get_result(stream).strip().lower()

    def handle(self, req: dict, payload: bytes):
        op = req["op"]
        if op == "discard":
            self._streams.pop(req["id"], None)
            write_frame({})
            return
        if op == "feed":
            for old in req.get("expired", ()):
                self._streams.pop(old, None)
            key = req["id"]
            turn = self._new_turn() if req.get("begin") else self._streams.pop(key)
            text = turn.feed(payload)
            if req.get("final"):
                text = turn.finish()
            else:
                self._streams[key] = turn
            write_frame({"text": text, "voiced": turn.voiced, "quietMS": turn.silence_ms})
            return
        if op == "listen":
            write_frame({"text": self.listen_full(payload)})
            return
        raise ValueError(f"Unknown ASR op: {op}")


class TTSWorker:
    def __init__(self):
        import onnxruntime as ort
        from kokoro_onnx import Kokoro
        assets = resolve_assets(TTS_FILES)
        ort.set_default_logger_severity(3)
        ort.disable_telemetry_events()
        ort.set_seed(109)
        opts = ort.SessionOptions()
        opts.enable_cpu_mem_arena = True
        opts.enable_mem_pattern = True
        opts.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_ALL
        opts.intra_op_num_threads = 0
        opts.inter_op_num_threads = 1
        opts.log_severity_level = 3
        opts.add_session_config_entry("session.intra_op.allow_spinning", "0")
        session = ort.InferenceSession(
            str(assets / "kokoro.onnx"), sess_options=opts, providers=["CPUExecutionProvider"]
        )
        self._tts = Kokoro.from_session(session, str(assets / "voices.bin"))
        self._styles = {}
        # Eagerly cache all 3 voice styles and run one warm pass to eliminate 7s first-call JIT spike.
        for v in VOICES.values():
            self._styles[v] = self._tts.get_voice_style(v)
        self.synth_pcm("Ready.", "atlas")

    def synth_pcm(self, text: str, mind: str) -> bytes:
        voice = VOICES[mind]
        language = "en-gb" if voice.startswith("b") else "en-us"
        style = self._styles.get(voice)
        if style is None:
            style = self._tts.get_voice_style(voice)
            self._styles[voice] = style
        samples, rate = self._tts.create(text, voice=style, lang=language)
        if rate != OUT_RATE or not np.isfinite(samples).all() or not np.any(samples):
            raise ValueError("Invalid speech output")
        trimmed = trim_silence(samples, OUT_RATE)
        return np.rint(np.clip(trimmed, -1.0, 1.0) * 32767.0).astype("<i2").tobytes()

    def handle(self, req: dict, _payload: bytes):
        op = req["op"]
        if op == "say":
            pcm = self.synth_pcm(req["text"], req["mind"])
            write_frame({"rate": OUT_RATE}, pcm)
            return
        if op == "say_stream":
            mind = req["mind"]
            for clause in phrases(req["text"]):
                pcm = self.synth_pcm(clause, mind)
                if pcm:
                    write_frame({"chunk": True, "rate": OUT_RATE}, pcm)
            write_frame({"done": True})
            return
        raise ValueError(f"Unknown TTS op: {op}")


def main():
    role = "asr"
    streaming = False
    args = sys.argv[1:]
    i = 0
    while i < len(args):
        if args[i] == "--role" and i + 1 < len(args):
            role = args[i + 1]
            i += 2
        elif args[i] == "--streaming":
            streaming = True
            i += 1
        else:
            i += 1
    try:
        handler = TTSWorker() if role == "tts" else ASRWorker(streaming=streaming)
    except (Exception, SystemExit) as exc:
        write_frame({"error": f"Check VOICE_PYTHON and local speech assets. {exc}"})
        sys.exit(1)
    write_frame({"ready": True})
    while True:
        req, payload = read_frame()
        if req is None:
            break
        try:
            handler.handle(req, payload)
        except Exception:
            write_frame({"error": "Unable to process this audio turn"})
        finally:
            req = None
            payload = b""


if __name__ == "__main__":
    main()
