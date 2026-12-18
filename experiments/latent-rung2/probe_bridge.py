#!/usr/bin/env python3
"""Rung 2 latent-space probe & Fari v1 packet bridge (stdlib-only; MLX/vLLM-ready).

Matches Nectere's Go codec in internal/latent/packet.go byte-for-byte:
  - Magic header: 0xfe4c, 0xfe41 (disjoint from UTF-8 0xfd00..0xfdff)
  - 16 big-endian uint16 header words + payload (up to 65,536 total tokens)
  - Finite Scalar Quantization (FSQ) packing into uint16 codebook indices
  - Advisory-only POST /api/telemetry/jev/latent/probe delivery

On an Apple Silicon MLX host or vLLM worker, extract a pooled hidden-state vector
(or 3 calibrated scalar probe scores) from your open-weights forward pass and call
`encode_latent_packet` / `post_probe`.
"""

from __future__ import annotations

import argparse
import hashlib
import http.server
import json
import math
import struct
import threading
import urllib.request
from typing import Iterable, Sequence

MAGIC0 = 0xFE4C
MAGIC1 = 0xFE41
PACKET_VERSION = 1
HEADER_TOKENS = 16
MAX_FRAME_TOKENS = 4096
MAX_STREAM_TOKENS = 65536

KIND_VQ_CODES = 1
KIND_KV_REF = 2
KIND_PROBE_SIGNAL = 3
KIND_STEERING_REF = 4

FLAG_COALITION_TAINT = 1 << 0
FLAG_MODEL_PINNED = 1 << 1

MODEL_DIGEST_DOMAIN = b"nectere.latent.model.v1\x00"
COALITION_DIGEST_DOMAIN = b"nectere.latent.coalition.v1\x00"
DEFAULT_FSQ_LEVELS = (8, 8, 8, 5)


def _prefix8(domain: bytes, text: str) -> bytes:
    cleaned = text.strip()
    if not cleaned:
        return b"\x00" * 8
    return hashlib.sha256(domain + cleaned.encode("utf-8")).digest()[:8]


def _payload_checksum16(payload: Sequence[int]) -> int:
    h = hashlib.sha256()
    if payload:
        h.update(struct.pack(f">{len(payload)}H", *payload))
    return struct.unpack(">H", h.digest()[:2])[0]


def encode_fsq(vec: Sequence[float], levels: Sequence[int] = DEFAULT_FSQ_LEVELS) -> list[int]:
    """Deterministically quantize a float vector into uint16 FSQ codebook indices."""
    if not vec:
        raise ValueError("vec must be non-empty")
    strides: list[int] = []
    prod = 1
    for L in levels:
        if L < 2:
            raise ValueError(f"FSQ level {L} must be >= 2")
        strides.append(prod)
        prod *= L
        if prod > 65536:
            raise ValueError(f"FSQ codebook size {prod} exceeds 65536")
    g = len(levels)
    num_codes = (len(vec) + g - 1) // g
    out: list[int] = []
    for c in range(num_codes):
        idx = 0
        for j, L in enumerate(levels):
            pos = c * g + j
            v = float(vec[pos]) if pos < len(vec) else 0.0
            if not math.isfinite(v):
                raise ValueError(f"non-finite value at index {pos}")
            half = (L - 1) / 2.0
            # Match Go math.Round (round half away from zero).
            raw = math.tanh(v) * half + half
            q = int(math.floor(raw + 0.5)) if raw >= 0 else int(math.ceil(raw - 0.5))
            q = max(0, min(L - 1, q))
            idx += q * strides[j]
        out.append(idx)
    return out


def decode_fsq(
    codes: Sequence[int],
    levels: Sequence[int] = DEFAULT_FSQ_LEVELS,
    orig_dim: int = 0,
) -> list[float]:
    """Unpack FSQ uint16 indices back to bounded coordinates in [-1, 1]."""
    strides: list[int] = []
    prod = 1
    for L in levels:
        strides.append(prod)
        prod *= L
    total = len(codes) * len(levels)
    out_len = orig_dim if orig_dim > 0 else total
    if out_len > total:
        raise ValueError(f"orig_dim {out_len} exceeds capacity {total}")
    out: list[float] = []
    for code in codes:
        for j, L in enumerate(levels):
            q = (int(code) // strides[j]) % L
            half = (L - 1) / 2.0
            out.append((q - half) / half)
            if len(out) == out_len:
                return out
    return out


def encode_latent_packet(
    kind: int,
    payload: Sequence[int],
    *,
    model_fingerprint: str = "",
    taint_id: str = "",
    layer_index: int = 0xFFFF,
    codebook_bits: int = 12,
    group_size: int = 4,
    flags: int = FLAG_COALITION_TAINT,
) -> list[int]:
    """Build a canonical 16-token header + payload matching internal/latent/packet.go."""
    if HEADER_TOKENS + len(payload) > MAX_STREAM_TOKENS:
        raise ValueError("packet exceeds Fari v1 65536-token stream cap")
    if model_fingerprint.strip():
        flags |= FLAG_MODEL_PINNED
    m8 = struct.unpack(">4H", _prefix8(MODEL_DIGEST_DOMAIN, model_fingerprint))
    c8 = struct.unpack(">4H", _prefix8(COALITION_DIGEST_DOMAIN, taint_id))
    header = [
        MAGIC0,
        MAGIC1,
        (PACKET_VERSION << 8) | (kind & 0xFF),
        flags & 0xFFFF,
        *m8,
        *c8,
        layer_index & 0xFFFF,
        ((codebook_bits & 0xFF) << 8) | (group_size & 0xFF),
        len(payload),
        _payload_checksum16(payload),
    ]
    return header + [int(t) & 0xFFFF for t in payload]


def decode_latent_packet(tokens: Sequence[int]) -> tuple[dict, list[int]]:
    """Validate and decode a complete Fari v1 latent token sequence."""
    if len(tokens) < HEADER_TOKENS or tokens[0] != MAGIC0 or tokens[1] != MAGIC1:
        raise ValueError("missing or truncated latent packet header")
    version = tokens[2] >> 8
    kind = tokens[2] & 0xFF
    if version != PACKET_VERSION:
        raise ValueError(f"unsupported packet version {version}")
    plen = tokens[14]
    if len(tokens) != HEADER_TOKENS + plen:
        raise ValueError(f"token length {len(tokens)} != declared {HEADER_TOKENS + plen}")
    payload = list(tokens[HEADER_TOKENS:])
    if _payload_checksum16(payload) != tokens[15]:
        raise ValueError("payload checksum mismatch")
    header = {
        "version": version,
        "kind": kind,
        "flags": tokens[3],
        "layer_index": tokens[12],
        "codebook_bits": tokens[13] >> 8,
        "group_size": tokens[13] & 0xFF,
        "payload_len": plen,
    }
    return header, payload


def chunk_tokens(tokens: Sequence[int]) -> list[list[int]]:
    """Split tokens into <= 4096-token frames for Fari v1 say or part..end."""
    return [list(tokens[i : i + MAX_FRAME_TOKENS]) for i in range(0, len(tokens), MAX_FRAME_TOKENS)]


def post_probe(
    base_url: str,
    token: str,
    *,
    swarm_id: str,
    member_name: str,
    ctx_fill: float,
    calls_elapsed: int,
    sample_count: int = 0,
    scores: dict[str, float] | None = None,
    hidden: Iterable[float] | None = None,
    model_fingerprint: str = "",
    task_name: str = "",
    timeout_sec: float = 5.0,
) -> dict:
    """POST an advisory-only probe reading to Nectere's sidecar endpoint."""
    body: dict = {
        "swarm_id": swarm_id,
        "member_name": member_name,
        "ctx_fill": float(ctx_fill),
        "calls_elapsed": int(calls_elapsed),
    }
    if sample_count:
        body["sample_count"] = int(sample_count)
    if model_fingerprint:
        body["model_fingerprint"] = model_fingerprint
    if task_name:
        body["task_name"] = task_name
    if scores is not None:
        body["scores"] = scores
    elif hidden is not None:
        body["hidden"] = [float(x) for x in hidden]
    else:
        raise ValueError("provide either scores or hidden")

    url = base_url.rstrip("/") + "/api/telemetry/jev/latent/probe"
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _self_test() -> None:
    vec = [math.sin(i * 0.17) * 0.9 for i in range(4096)]
    codes = encode_fsq(vec)
    assert len(codes) == 1024
    rec = decode_fsq(codes, orig_dim=len(vec))
    dot = sum(math.tanh(a) * b for a, b in zip(vec, rec))
    na = math.sqrt(sum(math.tanh(a) ** 2 for a in vec))
    nb = math.sqrt(sum(b ** 2 for b in rec))
    cos = dot / (na * nb)
    assert cos >= 0.96, f"FSQ cosine too low: {cos:.4f}"

    toks = encode_latent_packet(
        KIND_VQ_CODES,
        codes,
        model_fingerprint="qwen3-32b-mlx-4bit",
        taint_id="lt-selftest",
        layer_index=24,
    )
    assert (toks[0] >> 8) != 0xFD
    hdr, payload = decode_latent_packet(toks)
    assert hdr["kind"] == KIND_VQ_CODES and payload == codes
    assert len(chunk_tokens(toks)) == 1
    assert len(chunk_tokens(toks * 5)) == 2

    # Loopback POST smoke test against an ephemeral stdlib server.
    seen: list[dict] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            seen.append(json.loads(self.rfile.read(length).decode("utf-8")))
            resp = json.dumps({"ruling": "defer", "action": "escalate_witness", "shadow": True}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

        def log_message(self, *args: object) -> None:
            pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        out = post_probe(
            f"http://127.0.0.1:{port}",
            "test-tok",
            swarm_id="swm-test",
            member_name="w1",
            ctx_fill=0.72,
            calls_elapsed=6,
            sample_count=30,
            scores={"uncertainty": 0.3, "stall": 0.1, "defect_risk": 0.85},
        )
        assert out["action"] == "escalate_witness" and out["shadow"] is True
        assert seen[0]["swarm_id"] == "swm-test"
    finally:
        srv.shutdown()
        srv.server_close()

    print(
        json.dumps(
            {
                "status": "ok",
                "fsq_dim": len(vec),
                "fsq_tokens": len(codes),
                "packet_tokens": len(toks),
                "packet_bytes": len(toks) * 2,
                "fsq_cosine": round(cos, 4),
            }
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Rung 2 latent probe & Fari v1 bridge")
    parser.add_argument("--self-test", action="store_true", help="Run offline codec and loopback POST self-test")
    args = parser.parse_args()
    if args.self_test:
        _self_test()
        return
    parser.print_help()


if __name__ == "__main__":
    main()
