# Rung 2 Latent Probe & Fari v1 Bridge

Zero-dependency Python bridge (`probe_bridge.py`) pairing an open-weights runtime (Apple Silicon MLX, vLLM, or SGLang) with Nectere’s Rung 2 endpoints and `internal/latent` Fari v1 packet codec.

## Offline self-test

```sh
python3 experiments/latent-rung2/probe_bridge.py --self-test
```

## Streaming a hidden-state probe reading to Nectere

Inside your local inference loop (after computing a mean-pooled hidden vector `h` or 3 calibrated probe probabilities in `[0, 1]`):

```python
from probe_bridge import KIND_VQ_CODES, encode_fsq, encode_latent_packet, post_probe

# 1. Quantize a 4096-dim hidden state to 1024 uint16 tokens (2 KiB) for nex_fari.
codes = encode_fsq(hidden_4096)
tokens = encode_latent_packet(
    KIND_VQ_CODES,
    codes,
    model_fingerprint="qwen3-32b-mlx-4bit",
    taint_id="lt-coalition-1",
    layer_index=24,
)

# 2. Send an advisory-only probe update (default gate mode is shadow).
advisory = post_probe(
    base_url=nectere_sidecar_url,
    token=nectere_token,
    swarm_id=swarm_id,
    member_name="worker-1",
    ctx_fill=0.72,
    calls_elapsed=6,
    sample_count=48,
    scores={"uncertainty": 0.31, "stall": 0.12, "defect_risk": 0.84},
)
```

`POST /api/telemetry/jev/latent/probe` routes every reading through the `faric`-compiled `LatentPolicyProbeAdvisory` gate and can only return `escalate_witness`, `escalate_model`, `compact_candidate`, `taper_candidate`, or `hold` — never `approve` or `skip_witness`. See [`docs/plans/latent-space-rungs.md`](../../docs/plans/latent-space-rungs.md) for Rung 2 details and the saved Rung 1/3 plans.
