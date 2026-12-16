#!/usr/bin/env python3
"""Reusable KV-cache audit and Taper v2 A/B experiment harness (stdlib-only).

Strictly read-only when inspecting SQLite (``jev_shadow.db`` via URI ``?mode=ro``
and ``PRAGMA query_only = ON``) and transcript logs (``transcript.jsonl``). Live
sidecar calls occur ONLY with mutating flags (``--apply-policy``, ``--reset-policy``,
``--execute``) when ``--dry-run`` is NOT set.

Modes:
  - kv-audit: Mine all brain ``transcript.jsonl`` files for consecutive
    ``PLANNER_RESPONSE`` model transitions + TTL/checkpoint baselines, and mine
    ``jev_shadow.db`` switch/escalation telemetry.
  - kv-probe: Plan (``--dry-run``), verify against captured probe transcripts,
    or inspect live catalog readiness for controlled KV-cache survival probes
    with cache-bust break-even gate predictions.
  - cross-model-ab: Evaluate or configure isolated ``model_tier`` (e.g.
    ``pro-next -> flash-next``) A/B cohorts with mean, median, 10%-trimmed-mean,
    SRM chi-square exact p-value, and Taper v2 promotion verdicts.
  - escalation-probe: Audit and plan bidirectional upward/downward ladder
    climbing, escalation outcomes, oscillation checks, and break-even bypass.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
import glob
import json
import math
import os
from pathlib import Path
import re
import sqlite3
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

SCHEMA_VERSION = "nectere.taper_v2.experiment_harness/v1"
DEFAULT_BREAK_EVEN_MARGIN = 1.1
DEFAULT_WARM_TTL_SECONDS = 300.0
DEFAULT_MEDIUM_TTL_SECONDS = 600.0
DEFAULT_SRM_ALPHA = 0.001
DEFAULT_MIN_TRIALS_PER_ARM = 20
DEFAULT_MAX_GEN1_DROP_KEEP_PP = 2.0
DEFAULT_MAX_GEN1_DROP_TOSS_PP = 5.0
DEFAULT_MIN_COST_SAVED_KEEP_PCT = 15.0
DEFAULT_MAX_COST_INCREASE_TOSS_PCT = 5.0

COST_INVALID_NOTE_TOKENS = frozenset(
    {"remote_aggregate_only", "remote_total_tokens_only", "remote_tokens_unavailable"}
)

# Matches internal/swarm/routing/pricing.go PriceRatesForRank.
PRICE_RATES_BY_RANK: dict[int, dict[str, float]] = {
    4: {"input_per_m": 10.0, "cache_read_per_m": 1.0, "cache_write_per_m": 12.5, "output_per_m": 30.0, "per_call_floor": 0.002},
    3: {"input_per_m": 3.0, "cache_read_per_m": 0.30, "cache_write_per_m": 3.75, "output_per_m": 12.0, "per_call_floor": 0.001},
    2: {"input_per_m": 0.50, "cache_read_per_m": 0.05, "cache_write_per_m": 0.625, "output_per_m": 2.50, "per_call_floor": 0.0003},
    1: {"input_per_m": 0.10, "cache_read_per_m": 0.01, "cache_write_per_m": 0.125, "output_per_m": 0.40, "per_call_floor": 0.0001},
}

_EFFORT_SUFFIX_RE = re.compile(r"(?:[-_\s]+|\()(x?high|highest|medium|low|max|lite|tiered)\)?$", re.IGNORECASE)
_TF_VARIANT_RE = re.compile(r"[-_]l[-_]tf$", re.IGNORECASE)

_TTL_BUCKETS: tuple[tuple[str, float, float], ...] = (
    ("0-60s", 0.0, 60.0),
    ("60-180s", 60.0, 180.0),
    ("180-300s", 180.0, 300.0),
    ("300-600s", 300.0, 600.0),
    ("600-1800s", 600.0, 1800.0),
    ("1800-3600s", 1800.0, 3600.0),
    ("3600s+", 3600.0, float("inf")),
)


def _now_utc_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_iso_ts(raw: str | None) -> datetime | None:
    s = str(raw or "").strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt
    except ValueError:
        return None


def _percentile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    if len(s) == 1:
        return s[0]
    pos = max(0.0, min(1.0, q)) * (len(s) - 1)
    lo, hi = int(math.floor(pos)), int(math.ceil(pos))
    return s[lo] if lo == hi else s[lo] * (1.0 - (pos - lo)) + s[hi] * (pos - lo)


def _median(values: list[float]) -> float | None:
    return _percentile(values, 0.50)


def _mean(values: list[float]) -> float | None:
    return sum(values) / len(values) if values else None


def _trimmed_mean(values: list[float], trim_frac: float = 0.10) -> float | None:
    if not values:
        return None
    s = sorted(values)
    k = int(math.floor(len(s) * trim_frac))
    trimmed = s[k:-k] if (k > 0 and 2 * k < len(s)) else s
    return sum(trimmed) / len(trimmed)


def _srm_chi2_p(control_n: int, treat_n: int, expected_treat_pct: float = 50.0) -> dict[str, Any]:
    total = control_n + treat_n
    if total <= 0 or expected_treat_pct <= 0.0 or expected_treat_pct >= 100.0:
        return {
            "control_n": control_n, "treatment_n": treat_n, "total": total,
            "expected_treatment_pct": expected_treat_pct, "chi_square": None, "p_value": None, "status": "INSUFFICIENT_DATA",
        }
    p_treat = expected_treat_pct / 100.0
    exp_t, exp_c = total * p_treat, total * (1.0 - p_treat)
    chi2 = ((treat_n - exp_t) ** 2) / exp_t + ((control_n - exp_c) ** 2) / exp_c
    p_val = math.erfc(math.sqrt(max(0.0, chi2) / 2.0))
    return {
        "control_n": control_n, "treatment_n": treat_n, "total": total,
        "expected_treatment_pct": expected_treat_pct,
        "observed_treatment_pct": round(100.0 * treat_n / total, 2),
        "chi_square": round(chi2, 4), "p_value": p_val,
        "status": "SRM_ALERT" if p_val < DEFAULT_SRM_ALPHA else "OK",
    }


def _repo_root() -> Path:
    return Path(__file__).resolve().parent.parent


def _find_latest_glob(pattern: str) -> Path | None:
    matches = [Path(m) for m in glob.glob(pattern) if Path(m).is_file()]
    if not matches:
        return None
    matches.sort(key=lambda p: p.stat().st_mtime, reverse=True)
    return matches[0]


def _find_default_profile() -> Path | None:
    env_p = os.environ.get("NECTERE_MODEL_PROFILE_FILE", "").strip()
    if env_p and Path(env_p).expanduser().is_file():
        return Path(env_p).expanduser()
    cand = _repo_root() / "internal" / "swarm" / "modelprofile" / "profiles" / "public_default.json"
    return cand if cand.is_file() else None


def _find_default_sidecar_file(env_keys: tuple[str, ...], filename: str) -> Path | None:
    for env_key in env_keys:
        val = os.environ.get(env_key, "").strip()
        if val and Path(val).expanduser().is_file():
            return Path(val).expanduser()
    data_dir = os.environ.get("NECTERE_DATA_DIR", "").strip()
    if data_dir and (Path(data_dir).expanduser() / filename).is_file():
        return Path(data_dir).expanduser() / filename
    preferred = _find_latest_glob(str(Path.home() / ".gemini" / "*" / "sidecar_data" / "*-nectere" / "dag_runner" / "data" / filename))
    return preferred if preferred is not None else _find_latest_glob(str(Path.home() / ".gemini" / "*" / "sidecar_data" / "*" / "dag_runner" / "data" / filename))


def _find_default_db() -> Path | None:
    return _find_default_sidecar_file(("NECTERE_JEV_SHADOW_DB", "NECTERE_SHADOW_DB"), "jev_shadow.db")


def _find_default_runtime_file() -> Path | None:
    return _find_default_sidecar_file(("NECTERE_RUNTIME_FILE",), "runtime.json")


def _default_transcripts_glob() -> str:
    env_g = os.environ.get("NECTERE_TRANSCRIPTS_GLOB", "").strip()
    return str(Path(env_g).expanduser()) if env_g else str(Path.home() / ".gemini" / "*" / "brain" / "*" / ".system_generated" / "logs" / "transcript.jsonl")


def _open_ro_sqlite(db_path: Path) -> sqlite3.Connection:
    resolved = db_path.expanduser().resolve()
    if not resolved.is_file():
        raise FileNotFoundError(f"SQLite database not found: {resolved}")
    conn = sqlite3.connect(f"file:{quote(str(resolved))}?mode=ro", uri=True, timeout=10.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only = ON")
    return conn


def _has_table(conn: sqlite3.Connection, table: str) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone() is not None


@dataclass(frozen=True)
class ModelDescriptor:
    raw: str
    checkpoint: str
    effort: str
    rank: int
    is_auto: bool
    is_thinking_tiered: bool
    family: str = ""
    bucket_unit: str = ""
    bucket_roles: tuple[str, ...] = ()


@dataclass(frozen=True)
class CheckpointPricingInput:
    category: str = ""
    checkpoint: str = ""
    model: str = ""
    family: str = ""
    bucket_unit: str = ""
    bucket_roles: tuple[str, ...] = ()
    base_rank: int = 0
    fallback_rank: int = 2


@dataclass
class ProfileMetadata:
    ranks: dict[str, int]
    checkpoints: dict[str, str]
    families: dict[str, str]
    units: dict[str, str]
    roles: dict[str, tuple[str, ...]]
    cp_families: dict[str, str]
    cp_units: dict[str, str]
    cp_roles: dict[str, tuple[str, ...]]
    cp_default_ranks: dict[str, int]
    catalog_thinking_pairs: list[tuple[str, str]]
    source: str = "builtin"

    @classmethod
    def empty(cls) -> "ProfileMetadata":
        return cls({}, {}, {}, {}, {}, {}, {}, {}, {}, [], "none")


def _parse_role_tokens(raw_roles: Any, role_str: str = "") -> tuple[str, ...]:
    out: list[str] = []
    seen: set[str] = set()
    items = list(raw_roles) if isinstance(raw_roles, (list, tuple)) else []
    if role_str:
        items.append(role_str)
    for item in items:
        for part in re.split(r"[,;/·]+", str(item or "")):
            tok = part.strip().lower().replace(" ", "_")
            if tok and tok not in seen:
                seen.add(tok)
                out.append(tok)
    return tuple(out)


_ROLE_TAG_HINTS: tuple[tuple[str, str], ...] = (
    ("lite", "lite"), ("flash_trust", "flash_trust"), ("flash trust", "flash_trust"), ("primary flash", "flash_trust"),
    ("3p_reserve", "3p_reserve"), ("3p reserve", "3p_reserve"), ("reserve", "3p_reserve"),
    ("wtu_offload", "wtu_offload"), ("wtu offload", "wtu_offload"), ("secondary", "secondary"),
)


def _roles_from_role_tag(role_tag: str) -> tuple[str, ...]:
    low = str(role_tag or "").lower()
    out = [mapped for needle, mapped in _ROLE_TAG_HINTS if needle in low]
    if re.search(r"\bnext\b", low):
        out.append("next")
    return tuple(dict.fromkeys(out))


def _register_meta_entry(
    meta: ProfileMetadata,
    keys: list[str],
    *,
    cp: str,
    rk: int | None,
    fam: str,
    unit: str,
    roles: tuple[str, ...],
) -> None:
    for k in keys:
        kl = k.strip().lower()
        if not kl:
            continue
        if rk is not None:
            meta.ranks[kl] = rk
        if cp:
            meta.checkpoints[kl] = cp
        if fam:
            meta.families[kl] = fam
        if unit:
            meta.units[kl] = unit
        if roles:
            meta.roles[kl] = tuple(dict.fromkeys((*meta.roles.get(kl, ()), *roles)))
    if cp:
        if fam and not meta.cp_families.get(cp):
            meta.cp_families[cp] = fam
        if unit and not meta.cp_units.get(cp):
            meta.cp_units[cp] = unit
        if roles:
            meta.cp_roles[cp] = tuple(dict.fromkeys((*meta.cp_roles.get(cp, ()), *roles)))
        if rk is not None:
            meta.cp_default_ranks[cp] = max(meta.cp_default_ranks.get(cp, 0), rk)


def _load_profile_metadata(profile_path: Path | None, api_url: str | None = None, token: str = "") -> ProfileMetadata:
    meta = ProfileMetadata.empty()
    cp_rungs: dict[str, list[tuple[int, str]]] = defaultdict(list)
    if profile_path is not None and profile_path.is_file():
        try:
            data = json.loads(profile_path.read_text(encoding="utf-8"))
            meta.source = str(profile_path)
            buckets: dict[str, dict[str, Any]] = {}
            for b in data.get("buckets") or []:
                if isinstance(b, dict) and b.get("bucket_id"):
                    buckets[str(b["bucket_id"]).strip().lower()] = b
            for m in data.get("models") or []:
                if not isinstance(m, dict):
                    continue
                cp = str(m.get("checkpoint") or "").strip().lower()
                rk_raw = m.get("rank")
                rk = int(rk_raw) if isinstance(rk_raw, int) and 1 <= rk_raw <= 4 else None
                b_info = buckets.get(str(m.get("bucket_id") or "").strip().lower(), {})
                fam = str(m.get("family") or b_info.get("family") or "").strip().lower()
                unit = str(b_info.get("unit") or "").strip().lower()
                roles = _parse_role_tokens(b_info.get("roles"), str(b_info.get("role") or ""))
                keys = [str(m.get(f) or "").strip() for f in ("code", "alias", "label") if m.get(f)]
                keys.extend(str(a).strip() for a in (m.get("aliases") or []) if a)
                _register_meta_entry(meta, keys, cp=cp, rk=rk, fam=fam, unit=unit, roles=roles)
                alias = str(m.get("alias") or m.get("code") or "").strip().lower()
                if cp and alias and rk is not None:
                    cp_rungs[cp].append((rk, alias))
        except (OSError, json.JSONDecodeError):
            pass

    if api_url:
        try:
            live = _http_json(api_url, "/api/models", "GET", token=token, timeout_s=1.5)
            if isinstance(live, dict) and isinstance(live.get("models"), list):
                meta.source = f"{meta.source}+live_api" if meta.source != "none" else "live_api"
                for m in live["models"]:
                    if not isinstance(m, dict):
                        continue
                    cp = str(m.get("checkpoint") or "").strip().lower()
                    rk_raw = m.get("cost_rank")
                    rk = int(rk_raw) if isinstance(rk_raw, int) and 1 <= rk_raw <= 4 else None
                    fam = str(m.get("family") or "").strip().lower()
                    unit = str(m.get("unit") or "").strip().lower()
                    roles = _roles_from_role_tag(str(m.get("role_tag") or ""))
                    lbl = str(m.get("label") or "").strip()
                    enum = str(m.get("model_enum") or "").strip()
                    keys = [k for k in (enum, lbl) if k]
                    _register_meta_entry(meta, keys, cp=cp, rk=rk, fam=fam, unit=unit, roles=roles)
                    if cp and lbl and rk is not None:
                        cp_rungs[cp].append((rk, lbl))
        except Exception:
            pass

    for cp, entries in sorted(cp_rungs.items()):
        uniq = sorted({(r, name) for r, name in entries}, key=lambda x: (x[0], x[1]))
        if len(uniq) >= 2 and uniq[0][0] != uniq[-1][0]:
            meta.catalog_thinking_pairs.append((uniq[-1][1], uniq[0][1]))
    return meta


def _normalize_pricing_rank(rank: int) -> int:
    return rank if rank in (1, 2, 3, 4) else 2


def _model_token_set(raw: str) -> set[str]:
    return set(re.findall(r"[a-z0-9]+", str(raw or "").strip().lower()))


def _public_checkpoint_pricing_rank(norm_cp: str, raw_model: str, thinking_only: bool) -> int:
    target = norm_cp if norm_cp and norm_cp != "other" else str(raw_model or "").strip().lower()
    if not target:
        return 0
    if not thinking_only and "pro" in _model_token_set(raw_model) and ({"next", "max", "orchestrator"} & _model_token_set(raw_model)):
        return 4
    toks = _model_token_set(target)
    for key, rk in (("lite", 1), ("haiku", 2), ("sonnet", 3), ("opus", 4), ("flash", 2)):
        if key in toks:
            return rk
    if "pro" in toks and ({"next", "max", "orchestrator"} & toks):
        return 4
    return 3 if ("pro" in toks or "codex" in toks) else 0


def checkpoint_pricing_rank(inp: CheckpointPricingInput) -> int:
    """Exact Python mirror of internal/swarm/routing.CheckpointPricingRank."""
    cat = inp.category.strip().lower()
    cp = inp.checkpoint.strip().lower()
    fallback = _normalize_pricing_rank(inp.fallback_rank)
    if cat == "model_tier" or cp in ("next-tier", "next_tier", "next tier", "next"):
        return fallback
    if inp.base_rank > 0:
        return min(inp.base_rank, 4)

    roles = _parse_role_tokens(inp.bucket_roles)
    role_set = set(roles)
    if "next" in role_set and "secondary" not in role_set:
        return fallback

    if pub_rk := _public_checkpoint_pricing_rank(cp, inp.model, cat == "thinking_effort"):
        return pub_rk
    if "lite" in role_set:
        return 1
    if "flash_trust" in role_set:
        return 2
    if "3p_reserve" in role_set:
        return 4
    if "secondary" in role_set or "wtu_offload" in role_set:
        return 3
    if inp.bucket_unit.strip().lower() == "wtu":
        fam = inp.family.strip().lower()
        if fam == "google":
            return 3
        if fam == "anthropic":
            return 4
    return fallback


def classify_model_descriptor(model: str, meta: ProfileMetadata | None = None) -> ModelDescriptor:
    raw = (model or "").strip()
    low = raw.lower()
    if not low or low == "auto":
        return ModelDescriptor(raw=raw or "auto", checkpoint="auto", effort="auto", rank=4, is_auto=True, is_thinking_tiered=False)

    effort = ""
    base = low
    if m_eff := _EFFORT_SUFFIX_RE.search(base):
        effort = m_eff.group(1).lower()
        base = base[: m_eff.start()].rstrip("-_ (")
    base = _TF_VARIANT_RE.sub("", base)
    cp = (meta.checkpoints.get(low) if meta else "") or base or low
    fam = (meta.families.get(low) or meta.cp_families.get(cp)) if meta else ""
    unit = (meta.units.get(low) or meta.cp_units.get(cp)) if meta else ""
    roles = (meta.roles.get(low) or meta.cp_roles.get(cp)) if meta else ()

    rk = meta.ranks.get(low) if meta else None
    if rk is None:
        toks = _model_token_set(low)
        if "lite" in toks:
            rk = 1
        elif "haiku" in toks or "flash" in toks:
            rk = 2
        elif "opus" in toks or ("pro" in toks and ({"next", "max", "orchestrator"} & toks)):
            rk = 4
        elif "pro" in toks or "sonnet" in toks or "codex" in toks:
            rk = 3
        elif effort in ("xhigh", "max", "highest"):
            rk = 4
        elif effort in ("high", "medium", "tiered"):
            rk = 3
        elif effort == "low":
            rk = 2
        else:
            rk = 3
    return ModelDescriptor(
        raw=raw, checkpoint=cp, effort=effort or "default", rank=rk,
        is_auto=False, is_thinking_tiered=bool(effort) and effort != "lite" and "flash" not in low,
        family=fam, bucket_unit=unit, bucket_roles=roles,
    )


def build_checkpoint_pricing_input(
    desc: ModelDescriptor, meta: ProfileMetadata | None, *, category: str = "", shared_fallback_rank: int = 0
) -> CheckpointPricingInput:
    cp = desc.checkpoint
    roles = desc.bucket_roles or (meta.cp_roles.get(cp, ()) if meta else ())
    fam = desc.family or (meta.cp_families.get(cp, "") if meta else "")
    unit = desc.bucket_unit or (meta.cp_units.get(cp, "") if meta else "")
    fb = shared_fallback_rank if shared_fallback_rank > 0 else desc.rank
    return CheckpointPricingInput(
        category=category, checkpoint=cp, model=desc.raw, family=fam,
        bucket_unit=unit, bucket_roles=roles, base_rank=0, fallback_rank=fb,
    )


def evaluate_cache_break_even(
    *,
    from_rank: int = 0,
    to_rank: int = 0,
    from_pricing: CheckpointPricingInput | None = None,
    to_pricing: CheckpointPricingInput | None = None,
    context_tokens: int,
    expected_remaining_calls: int,
    expected_input_per_call: int = 0,
    expected_new_input_per_call: int = 0,
    expected_output_per_call: int = 0,
    expected_saved_output_tokens: int = 0,
    expected_saved_thinking_tokens: int = 0,
    cache_cold: bool = False,
    cache_preserved: bool = False,
    is_escalation: bool = False,
    margin: float = DEFAULT_BREAK_EVEN_MARGIN,
) -> dict[str, Any]:
    """Python mirror of internal/swarm/routing.EvaluateTaperCacheBreakEven."""
    def _resolve(hint: CheckpointPricingInput | None, direct: int) -> int:
        if hint is not None and any((hint.base_rank > 0, bool(hint.bucket_roles), bool(hint.category), bool(hint.checkpoint), bool(hint.model), bool(hint.family), bool(hint.bucket_unit))):
            if hint.fallback_rank == 0 and direct > 0:
                hint = CheckpointPricingInput(**{**hint.__dict__, "fallback_rank": direct})
            return checkpoint_pricing_rank(hint)
        return _normalize_pricing_rank(direct) if direct > 0 else 2

    from_r = _resolve(from_pricing, from_rank)
    to_r = _resolve(to_pricing, to_rank)
    fr, tr = PRICE_RATES_BY_RANK[from_r], PRICE_RATES_BY_RANK[to_r]
    if not math.isfinite(margin) or margin <= 0.0:
        margin = DEFAULT_BREAK_EVEN_MARGIN

    ctx = max(0, int(context_tokens))
    rem_calls = max(0, int(expected_remaining_calls))
    prefix_per_call = max(0, int(expected_input_per_call)) or ctx
    new_in_per_call = max(0, int(expected_new_input_per_call))
    out_per_call = max(0, int(expected_output_per_call))
    total_saved_out = max(0, int(expected_saved_output_tokens)) + max(0, int(expected_saved_thinking_tokens))

    cache_bust_usd = 0.0
    cache_bust_tokens = 0
    expected_savings_usd = 0.0
    if cache_preserved:
        warm_calls = rem_calls
    elif cache_cold:
        if rem_calls > 0:
            expected_savings_usd += prefix_per_call * (fr["input_per_m"] - tr["input_per_m"]) / 1e6
        warm_calls = max(0, rem_calls - 1)
    elif ctx > 0:
        cache_bust_tokens = ctx
        raw_bust = ctx * (tr["input_per_m"] - fr["cache_read_per_m"]) / 1e6
        if raw_bust > 0.0:
            cache_bust_usd = raw_bust
        elif rem_calls > 0:
            expected_savings_usd += -raw_bust
        warm_calls = max(0, rem_calls - 1)
    else:
        warm_calls = rem_calls

    if warm_calls > 0 and prefix_per_call > 0:
        expected_savings_usd += warm_calls * prefix_per_call * (fr["cache_read_per_m"] - tr["cache_read_per_m"]) / 1e6
    if rem_calls > 0 and new_in_per_call > 0:
        expected_savings_usd += rem_calls * new_in_per_call * (fr["input_per_m"] - tr["input_per_m"]) / 1e6

    base_out = rem_calls * out_per_call
    if base_out > 0:
        expected_savings_usd += base_out * (fr["output_per_m"] - tr["output_per_m"]) / 1e6
    if total_saved_out > 0:
        saved_in_base = min(total_saved_out, base_out)
        extra_saved = total_saved_out - saved_in_base
        expected_savings_usd += (saved_in_base * tr["output_per_m"] + extra_saved * fr["output_per_m"]) / 1e6

    req_usd = cache_bust_usd * margin
    if is_escalation:
        allow, blocked, reason = True, False, "escalation_never_blocked"
    elif expected_savings_usd > req_usd:
        allow, blocked, reason = True, False, "cache_break_even_passed"
    elif cache_bust_usd > 0.0:
        allow, blocked, reason = False, True, "cache_bust_exceeds_expected_savings"
    else:
        allow, blocked, reason = False, False, "no_expected_savings"

    return {
        "from_rank": from_r, "to_rank": to_r, "context_tokens": ctx,
        "cache_bust_tokens": cache_bust_tokens, "cache_bust_usd": round(cache_bust_usd, 6),
        "expected_savings_usd": round(expected_savings_usd, 6), "required_savings_usd": round(req_usd, 6),
        "net_savings_usd": round(expected_savings_usd - cache_bust_usd, 6), "margin": margin,
        "allow": allow, "blocked_by_cache_bust": blocked, "reason": reason,
    }


def _classify_transition_type(from_desc: ModelDescriptor, to_desc: ModelDescriptor) -> str:
    if from_desc.is_auto or to_desc.is_auto:
        return "alias_auto"
    if from_desc.checkpoint == to_desc.checkpoint and from_desc.effort != to_desc.effort:
        return "same_checkpoint_thinking"
    return "cross_tier_or_family"


def _classify_kv_outcome(
    *,
    curr_cr: int,
    prev_ctx: int,
    curr_ctx: int,
    cold_start_max_cr: int,
    is_revisit: bool,
    prior_same_model_ctx: int,
) -> tuple[str, float, float]:
    hit_pct = (100.0 * curr_cr / curr_ctx) if curr_ctx > 0 else 0.0
    ret_pct = (100.0 * curr_cr / prev_ctx) if prev_ctx > 0 else 0.0
    if curr_cr <= 0:
        return "busted", hit_pct, ret_pct
    static_ceil = max(cold_start_max_cr, 32000 if (cold_start_max_cr == 0 and prev_ctx > 40000) else cold_start_max_cr)
    if is_revisit:
        if hit_pct >= 50.0 or (prior_same_model_ctx > 0 and curr_cr > max(cold_start_max_cr, 35000)):
            return "revisit_stale_prefix_hit", hit_pct, ret_pct
        return ("static_prefix_only" if curr_cr <= max(cold_start_max_cr, 32000) else "partial_cache_hit"), hit_pct, ret_pct
    if ret_pct >= 50.0 and hit_pct >= 50.0 and curr_cr > static_ceil:
        return "preserved", hit_pct, ret_pct
    return "static_prefix_only", hit_pct, ret_pct


def _summarize_transition_group(rows: list[dict[str, Any]], cold_start_max_cr: int) -> dict[str, Any]:
    warm = [r for r in rows if r["warmth"] == "warm"]
    sub10 = [r for r in rows if r["warmth"] in ("warm", "medium_ttl")]
    outcome_counts = Counter(r["outcome"] for r in rows)
    warm_outcomes = Counter(r["outcome"] for r in warm)
    n_warm, n_all = len(warm), len(rows)
    warm_preserved = warm_outcomes.get("preserved", 0)
    warm_revisit_hit = warm_outcomes.get("revisit_stale_prefix_hit", 0)
    all_preserved = outcome_counts.get("preserved", 0)
    all_ge50 = sum(1 for r in rows if r["hit_pct"] >= 50.0)

    if n_warm > 0:
        if warm_preserved == n_warm:
            verdict = "PRESERVED"
        elif warm_preserved > 0:
            verdict = "PARTIAL_OR_MIXED"
        elif warm_revisit_hit > 0:
            verdict = "STALE_PREFIX_REHIT_ONLY"
        elif warm_outcomes.get("static_prefix_only", 0) > 0 and warm_outcomes.get("busted", 0) == 0:
            verdict = "STATIC_PREFIX_ONLY"
        else:
            verdict = "BUSTED"
    else:
        if all_preserved > 0:
            verdict = "PRESERVED_NON_WARM"
        elif outcome_counts.get("revisit_stale_prefix_hit", 0) > 0:
            verdict = "STALE_PREFIX_REHIT_ONLY"
        elif outcome_counts.get("partial_cache_hit", 0) > 0:
            verdict = "PARTIAL_OR_MIXED"
        elif outcome_counts.get("static_prefix_only", 0) > 0 and outcome_counts.get("busted", 0) == 0:
            verdict = "STATIC_PREFIX_ONLY"
        else:
            verdict = "BUSTED_OR_COLD"

    warm_prev_hits = [r["prev_hit_pct"] for r in warm]
    warm_hits = [r["hit_pct"] for r in warm]
    warm_rets = [r["ret_pct"] for r in warm]
    warm_in = [float(r["curr_in"]) for r in warm]
    warm_prev = [float(r["prev_ctx"]) for r in warm]
    bust_zero_all = [float(r["curr_in"]) for r in rows if r["curr_cr"] == 0]
    bust_zero_warm = [float(r["curr_in"]) for r in warm if r["curr_cr"] == 0]
    return {
        "n_all": n_all, "n_warm": n_warm, "n_sub10m": len(sub10),
        "n_cold_or_ckpt": n_all - len(sub10),
        "all_any_cr": sum(1 for r in rows if r["curr_cr"] > 0),
        "all_ge50_hit": all_ge50, "all_preserved": all_preserved,
        "warm_any_cr": sum(1 for r in warm if r["curr_cr"] > 0),
        "warm_ge50_hit": sum(1 for r in warm if r["hit_pct"] >= 50.0),
        "warm_preserved": warm_preserved,
        "warm_survival_pct": round(100.0 * warm_preserved / n_warm, 1) if n_warm else None,
        "median_prev_hit_pct_all": round(_median([r["prev_hit_pct"] for r in rows]) or 0.0, 1),
        "median_prev_hit_pct_warm": round(_median(warm_prev_hits), 1) if warm_prev_hits else None,
        "median_hit_pct_all": round(_median([r["hit_pct"] for r in rows]) or 0.0, 1),
        "median_hit_pct_warm": round(_median(warm_hits), 1) if warm_hits else None,
        "median_ret_pct_all": round(_median([r["ret_pct"] for r in rows]) or 0.0, 1),
        "median_ret_pct_warm": round(_median(warm_rets), 1) if warm_rets else None,
        "n_cache_bust_zero_cr_all": len(bust_zero_all),
        "median_cache_bust_tokens_all": int(round(_median(bust_zero_all))) if bust_zero_all else None,
        "median_cache_bust_tokens_warm": int(round(_median(bust_zero_warm))) if bust_zero_warm else None,
        "median_prev_ctx_warm": int(round(_median(warm_prev))) if warm_prev else None,
        "median_rewrite_in_warm": int(round(_median(warm_in))) if warm_in else None,
        "target_cold_start_max_cr": cold_start_max_cr,
        "canceled_prev_count": sum(1 for r in rows if "CANCEL" in str(r["prev_status"]).upper()),
        "error_prev_count": sum(1 for r in rows if "ERROR" in str(r["prev_status"]).upper()),
        "canceled_streak_calls_before_switch": sum(int(r.get("prev_canceled_streak") or 0) for r in rows),
        "canceled_or_error_prev": sum(1 for r in rows if r["prev_status"] != "DONE"),
        "outcomes_all": dict(outcome_counts), "outcomes_warm": dict(warm_outcomes), "verdict": verdict,
    }


def _bump_triple(tri: list[int], cr_tok: int, hit_pct: float) -> None:
    tri[0] += 1
    if cr_tok > 0:
        tri[1] += 1
    if hit_pct >= 50.0:
        tri[2] += 1


def run_kv_audit(*, transcripts_glob: str, db_path: Path | None, profile_meta: ProfileMetadata) -> dict[str, Any]:
    files = sorted(glob.glob(transcripts_glob))
    cold_start_crs: dict[str, list[int]] = defaultdict(list)
    same_model_ttl: dict[tuple[str, str], list[int]] = defaultdict(lambda: [0, 0, 0])
    same_model_warm: dict[str, list[int]] = defaultdict(lambda: [0, 0, 0])
    same_checkpoint_stats = [0, 0, 0]
    model_counts: Counter[str] = Counter()
    root_counts: Counter[str] = Counter()
    multi_model_files, total_planner_responses = 0, 0
    transitions: list[dict[str, Any]] = []
    conv_transitions: dict[str, list[dict[str, Any]]] = defaultdict(list)

    for fpath in files:
        parts = Path(fpath).parts
        cid = parts[-4] if len(parts) >= 4 else Path(fpath).stem
        root_bucket = parts[-6] if len(parts) >= 6 else "unknown"
        root_counts[root_bucket] += 1
        prev_pr: dict[str, Any] | None = None
        had_ckpt, first_pr, canceled_streak = False, True, 0
        seen_ctx: dict[str, int] = {}
        file_models: set[str] = set()
        try:
            with open(fpath, "r", encoding="utf-8", errors="replace") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        obj = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    tp = obj.get("type", "")
                    if tp == "CHECKPOINT":
                        had_ckpt = True
                        continue
                    if tp != "PLANNER_RESPONSE":
                        continue
                    total_planner_responses += 1
                    m = str(obj.get("model") or "").strip()
                    if not m:
                        continue
                    file_models.add(m)
                    model_counts[m] += 1
                    in_tok, cr_tok = int(obj.get("input_tokens") or 0), int(obj.get("cache_read_tokens") or 0)
                    out_tok, curr_ctx = int(obj.get("output_tokens") or 0), in_tok + cr_tok
                    status, ts = str(obj.get("status") or ""), _parse_iso_ts(obj.get("created_at"))
                    if first_pr:
                        cold_start_crs[m].append(cr_tok)
                        first_pr = False

                    if prev_pr is not None and curr_ctx > 0:
                        gap_s = (ts - prev_pr["ts"]).total_seconds() if (ts and prev_pr["ts"]) else None
                        hit_pct = 100.0 * cr_tok / curr_ctx
                        if m == prev_pr["model"]:
                            if had_ckpt:
                                _bump_triple(same_checkpoint_stats, cr_tok, hit_pct)
                            elif gap_s is not None and gap_s >= 0.0:
                                if gap_s < DEFAULT_WARM_TTL_SECONDS:
                                    _bump_triple(same_model_warm[m], cr_tok, hit_pct)
                                desc = classify_model_descriptor(m, profile_meta)
                                fam_key = "auto" if desc.is_auto else desc.checkpoint
                                for bname, lo, hi in _TTL_BUCKETS:
                                    if lo <= gap_s < hi:
                                        _bump_triple(same_model_ttl[(fam_key, bname)], cr_tok, hit_pct)
                                        break
                        else:
                            if had_ckpt or gap_s is None or gap_s < 0.0 or gap_s >= DEFAULT_MEDIUM_TTL_SECONDS:
                                warmth = "cold_or_ckpt"
                            elif gap_s < DEFAULT_WARM_TTL_SECONDS:
                                warmth = "warm"
                            else:
                                warmth = "medium_ttl"
                            fd = classify_model_descriptor(prev_pr["model"], profile_meta)
                            td = classify_model_descriptor(m, profile_meta)
                            prev_ctx = prev_pr["in"] + prev_pr["cr"]
                            prev_hit_pct = (100.0 * prev_pr["cr"] / prev_ctx) if prev_ctx > 0 else 0.0
                            t_cls = _classify_transition_type(fd, td)
                            transitions.append({
                                "cid": cid, "step_index": obj.get("step_index"), "ts": obj.get("created_at"),
                                "from_model": prev_pr["model"], "to_model": m,
                                "from_checkpoint": fd.checkpoint, "to_checkpoint": td.checkpoint,
                                "from_rank": fd.rank, "to_rank": td.rank,
                                "transition_class": t_cls,
                                "is_same_checkpoint_thinking": t_cls == "same_checkpoint_thinking",
                                "is_revisit": m in seen_ctx, "prior_same_model_ctx": seen_ctx.get(m, 0),
                                "had_checkpoint": had_ckpt, "gap_s": round(gap_s, 1) if gap_s is not None else None,
                                "warmth": warmth, "prev_status": prev_pr["status"], "curr_status": status,
                                "prev_canceled_streak": canceled_streak,
                                "prev_in": prev_pr["in"], "prev_cr": prev_pr["cr"], "prev_ctx": prev_ctx,
                                "prev_hit_pct": round(prev_hit_pct, 2),
                                "curr_in": in_tok, "curr_cr": cr_tok, "curr_ctx": curr_ctx, "curr_out": out_tok,
                            })
                    canceled_streak = (canceled_streak + 1) if "CANCEL" in status.upper() else 0
                    seen_ctx[m] = max(seen_ctx.get(m, 0), curr_ctx)
                    prev_pr = {"model": m, "in": in_tok, "cr": cr_tok, "ts": ts, "status": status}
                    had_ckpt = False
        except OSError:
            continue
        if len(file_models) > 1:
            multi_model_files += 1

    cold_start_summary: dict[str, Any] = {}
    cold_start_max: dict[str, int] = {}
    for m, crs in sorted(cold_start_crs.items(), key=lambda kv: -len(kv[1])):
        nz = [c for c in crs if c > 0]
        cold_start_max[m] = max(crs) if crs else 0
        cold_start_summary[m] = {
            "n_conversations": len(crs), "nonzero_cr_count": len(nz), "max_cr": cold_start_max[m],
            "median_nonzero_cr": int(round(_median([float(c) for c in nz]))) if nz else 0,
        }

    for r in transitions:
        outcome, hit_pct, ret_pct = _classify_kv_outcome(
            curr_cr=r["curr_cr"], prev_ctx=r["prev_ctx"], curr_ctx=r["curr_ctx"],
            cold_start_max_cr=cold_start_max.get(r["to_model"], 0),
            is_revisit=r["is_revisit"], prior_same_model_ctx=r["prior_same_model_ctx"],
        )
        r["outcome"], r["hit_pct"], r["ret_pct"] = outcome, round(hit_pct, 2), round(ret_pct, 2)
        conv_transitions[r["cid"]].append(r)

    first_visit_rows = [r for r in transitions if not r["is_revisit"]]
    revisit_rows = [r for r in transitions if r["is_revisit"]]

    def build_pair_table(subset: list[dict[str, Any]]) -> list[dict[str, Any]]:
        grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for r in subset:
            grouped[(r["from_model"], r["to_model"])].append(r)
        out_rows = []
        for (fm, tm), grp in sorted(grouped.items(), key=lambda kv: (-len(kv[1]), kv[0])):
            fd = classify_model_descriptor(fm, profile_meta)
            td = classify_model_descriptor(tm, profile_meta)
            out_rows.append({
                "from_model": fm, "to_model": tm, "transition_class": _classify_transition_type(fd, td),
                "from_rank": fd.rank, "to_rank": td.rank,
                **_summarize_transition_group(grp, cold_start_max.get(tm, 0)),
            })
        return out_rows

    def build_class_rollup(subset: list[dict[str, Any]]) -> dict[str, Any]:
        by_cls: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in subset:
            by_cls[r["transition_class"]].append(r)
        return {cls: _summarize_transition_group(grp, 0) for cls, grp in sorted(by_cls.items())}

    ttl_curve: dict[str, dict[str, Any]] = {}
    for (fam, bname), (n, any_c, g50) in sorted(same_model_ttl.items()):
        ttl_curve.setdefault(fam, {})[bname] = {
            "n": n, "any_cr": any_c, "ge50_hit": g50, "ge50_pct": round(100.0 * g50 / n, 1) if n else 0.0,
        }

    return {
        "schema_version": SCHEMA_VERSION, "generated_at_utc": _now_utc_iso(),
        "transcripts_glob": transcripts_glob, "db_path": str(db_path) if db_path else None,
        "profile_source": profile_meta.source,
        "corpus": {
            "transcript_files_scanned": len(files), "transcript_roots_breakdown": dict(root_counts),
            "multi_model_files": multi_model_files,
            "total_planner_responses": total_planner_responses, "distinct_models": dict(model_counts.most_common()),
            "total_model_transitions": len(transitions), "first_visit_transitions": len(first_visit_rows),
            "revisit_transitions": len(revisit_rows),
            "same_model_checkpoint_steps": {
                "total": same_checkpoint_stats[0], "any_cr": same_checkpoint_stats[1], "ge50_hit": same_checkpoint_stats[2],
                "ge50_pct": round(100.0 * same_checkpoint_stats[2] / same_checkpoint_stats[0], 1) if same_checkpoint_stats[0] else None,
            },
        },
        "cold_start_static_prefix_baseline": cold_start_summary,
        "same_model_warm_baseline": [
            {"model": m, "n_warm": n, "any_cr": ac, "ge50_hit": g50, "ge50_pct": round(100.0 * g50 / n, 1) if n else 0.0}
            for m, (n, ac, g50) in sorted(same_model_warm.items(), key=lambda kv: -kv[1][0])
        ],
        "same_model_ttl_curve": ttl_curve,
        "first_visit_class_rollup": build_class_rollup(first_visit_rows),
        "first_visit_transitions_by_pair": build_pair_table(first_visit_rows),
        "revisit_transitions_by_pair": build_pair_table(revisit_rows),
        "all_transitions_by_pair": build_pair_table(transitions),
        "jev_shadow_db": _mine_jev_shadow_db(db_path=db_path, conv_transitions=conv_transitions, profile_meta=profile_meta),
    }


def _is_trial_cost_valid(row: dict[str, Any]) -> bool:
    if row.get("cost_valid") is not None and int(row["cost_valid"]) == 0:
        return False
    try:
        cost = float(row.get("cost_estimate_usd") or 0.0)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(cost) or cost <= 0.0:
        return False
    return not any(tok.strip() in COST_INVALID_NOTE_TOKENS for tok in str(row.get("notes") or "").split(";"))


def _mine_jev_shadow_db(
    *,
    db_path: Path | None,
    conv_transitions: dict[str, list[dict[str, Any]]],
    profile_meta: ProfileMetadata,
) -> dict[str, Any]:
    if db_path is None or not db_path.is_file():
        return {"available": False, "reason": "db_not_found"}
    conn = _open_ro_sqlite(db_path)
    try:
        if not _has_table(conn, "jev_taper_trials"):
            return {"available": False, "reason": "missing_jev_taper_trials_table"}
        has_cv = "cost_valid" in {str(r[1]) for r in conn.execute('PRAGMA table_info("jev_taper_trials")')}
        trials = [dict(r) for r in conn.execute("SELECT * FROM jev_taper_trials ORDER BY created_at_ns ASC")]
        obs_conv = {}
        if _has_table(conn, "jev_observations"):
            for r in conn.execute("SELECT DISTINCT swarm_id, task_name, run_id FROM jev_observations WHERE run_id != ''"):
                obs_conv[(str(r[0]), str(r[1]))] = str(r[2])

        grouped: dict[tuple[str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
        for tr in trials:
            grouped[(str(tr.get("category") or ""), str(tr.get("checkpoint_group") or ""), str(tr.get("mode") or ""), str(tr.get("arm") or ""))].append(tr)
        cohort_summary = []
        for (cat, grp, mode, arm), rows in sorted(grouped.items()):
            costs = [float(r["cost_estimate_usd"]) for r in rows if _is_trial_cost_valid(r)]
            cohort_summary.append({
                "category": cat, "checkpoint_group": grp, "mode": mode, "arm": arm,
                "n": len(rows), "cost_valid_n": len(costs),
                "mean_cost_usd": round(_mean(costs), 4) if costs else None,
                "median_cost_usd": round(_median(costs), 4) if costs else None,
                "trimmed_mean_cost_usd": round(_trimmed_mean(costs), 4) if costs else None,
                "accepted": sum(1 for r in rows if int(r.get("accepted") or 0) == 1),
                "gen1_accepted": sum(1 for r in rows if int(r.get("gen1_accepted") or 0) == 1),
                "switch_events_sum": sum(int(r.get("switch_count") or 0) for r in rows),
                "switched_trials": sum(1 for r in rows if int(r.get("switch_count") or 0) > 0),
                "shadow_switch_sum": sum(int(r.get("shadow_switch_count") or 0) for r in rows),
                "escalation_sum": sum(int(r.get("escalation_count") or 0) for r in rows),
            })

        switch_pairs: Counter[tuple[str, str, str, str]] = Counter()
        action_counts: Counter[tuple[str, str, str]] = Counter()
        esc_transitions: Counter[tuple[str, str, str, str]] = Counter()
        matched, breakeven_audit = [], []
        for tr in trials:
            cat, grp = str(tr.get("category") or ""), str(tr.get("checkpoint_group") or "")
            conv_id = obs_conv.get((str(tr.get("swarm_id") or ""), str(tr.get("task_name") or "")), "")
            if int(tr.get("escalation_count") or 0) > 0:
                esc_transitions[(cat, grp, str(tr.get("initial_model") or ""), str(tr.get("final_model") or ""))] += 1
            raw_sw = str(tr.get("switches_json") or "").strip()
            try:
                parsed = json.loads(raw_sw) if raw_sw else []
                sw_list = [x for x in parsed if isinstance(x, dict)] if isinstance(parsed, list) else []
            except json.JSONDecodeError:
                sw_list = []
            for sw in sw_list:
                act = str(sw.get("action") or "")
                action_counts[(cat, grp, act)] += 1
                switch_pairs[(act, str(sw.get("from_model") or ""), str(sw.get("to_model") or ""), str(sw.get("reason") or ""))] += 1
            tx = conv_transitions.get(conv_id, [])
            if (sw_list or int(tr.get("escalation_count") or 0) > 0) and tx:
                matched.append({
                    "trial_id": tr.get("trial_id"), "category": cat, "checkpoint_group": grp,
                    "arm": tr.get("arm"), "mode": tr.get("mode"), "conv_id": conv_id,
                    "switch_count": tr.get("switch_count"), "escalation_count": tr.get("escalation_count"),
                    "accepted": bool(tr.get("accepted")), "gen1_accepted": bool(tr.get("gen1_accepted")),
                    "transcript_transitions": [
                        {k: t[k] for k in ("from_model", "to_model", "step_index", "gap_s", "prev_ctx", "prev_hit_pct", "curr_in", "curr_cr", "hit_pct", "ret_pct", "outcome", "is_revisit")}
                        for t in tx
                    ],
                })
            mid_sw = [s for s in sw_list if s.get("action") in ("taper_model", "taper_thinking")]
            if mid_sw:
                ctx_tok = tx[0]["prev_ctx"] if tx else int(tr.get("total_tokens") or 0) // max(1, int(tr.get("total_model_calls") or 1))
                sw0 = mid_sw[0]
                rsn = str(sw0.get("reason") or "")
                rsn_target = rsn.split("->", 1)[1].strip() if "->" in rsn else ""
                fm_raw, tm_raw = str(sw0.get("from_model") or ""), str(sw0.get("to_model") or "")
                total_calls = max(1, int(tr.get("total_model_calls") or 4))
                sw_call = int(sw0.get("model_calls") or 0)
                rem_calls = max(1, total_calls - sw_call) if 0 < sw_call < total_calls else max(1, total_calls // 2)
                if cat == "thinking_effort":
                    fm_desc = classify_model_descriptor(fm_raw or grp, profile_meta)
                    tm_desc = classify_model_descriptor(rsn_target or tm_raw or grp, profile_meta)
                    grp_l = grp.strip().lower()
                    cp_roles = profile_meta.cp_roles.get(grp_l) or fm_desc.bucket_roles or tm_desc.bucket_roles
                    cp_fam = profile_meta.cp_families.get(grp_l) or fm_desc.family or tm_desc.family
                    cp_unit = profile_meta.cp_units.get(grp_l) or fm_desc.bucket_unit or tm_desc.bucket_unit
                    shared_fb = profile_meta.cp_default_ranks.get(grp_l) or max(fm_desc.rank, tm_desc.rank)
                    fp = CheckpointPricingInput(
                        category="thinking_effort", checkpoint=grp_l, model=fm_raw or grp_l,
                        family=cp_fam, bucket_unit=cp_unit, bucket_roles=cp_roles, fallback_rank=shared_fb,
                    )
                    tp = CheckpointPricingInput(
                        category="thinking_effort", checkpoint=grp_l, model=rsn_target or tm_raw or grp_l,
                        family=cp_fam, bucket_unit=cp_unit, bucket_roles=cp_roles, fallback_rank=shared_fb,
                    )
                    saved_think = 1200 * rem_calls
                else:
                    to_tok = rsn_target or (tx[0]["to_model"] if tx else tm_raw)
                    td_m = classify_model_descriptor(to_tok, profile_meta)
                    fd_m = classify_model_descriptor(fm_raw, profile_meta)
                    if fm_raw.upper().startswith("MODEL_") and fm_raw.lower() not in profile_meta.ranks:
                        if tx and not classify_model_descriptor(tx[0]["from_model"], profile_meta).is_auto:
                            fd_m = classify_model_descriptor(tx[0]["from_model"], profile_meta)
                        else:
                            infer_rk = 4 if td_m.rank == 2 else (2 if td_m.rank == 1 else min(4, td_m.rank + 1))
                            fd_m = ModelDescriptor(raw=fm_raw, checkpoint="next-tier", effort="default", rank=infer_rk, is_auto=False, is_thinking_tiered=False)
                    fp = build_checkpoint_pricing_input(fd_m, profile_meta, category="model_tier")
                    tp = build_checkpoint_pricing_input(td_m, profile_meta, category="model_tier")
                    saved_think = 0
                be = evaluate_cache_break_even(
                    from_pricing=fp, to_pricing=tp, context_tokens=ctx_tok,
                    expected_remaining_calls=rem_calls, expected_output_per_call=800,
                    expected_saved_thinking_tokens=saved_think,
                )
                breakeven_audit.append({
                    "trial_id": tr.get("trial_id"), "category": cat, "checkpoint_group": grp, "action": sw0.get("action"),
                    "from_rank": be["from_rank"], "to_rank": be["to_rank"], "est_ctx_tokens": ctx_tok,
                    "expected_remaining_calls": rem_calls,
                    "cache_bust_usd": be["cache_bust_usd"], "expected_savings_usd": be["expected_savings_usd"],
                    "gate_allow": be["allow"], "gate_reason": be["reason"],
                })

        return {
            "available": True, "has_cost_valid_column": has_cv, "total_trials": len(trials),
            "cohort_summary": cohort_summary,
            "switch_action_counts": [{"category": k[0], "checkpoint_group": k[1], "action": k[2], "count": v} for k, v in action_counts.most_common()],
            "switch_pairs": [{"action": k[0], "from_model": k[1], "to_model": k[2], "reason": k[3], "count": v} for k, v in switch_pairs.most_common()],
            "escalation_initial_to_final": [{"category": k[0], "checkpoint_group": k[1], "initial_model": k[2], "final_model": k[3], "count": v} for k, v in esc_transitions.most_common()],
            "matched_transcript_trials_count": len(matched), "matched_transcript_trials": matched,
            "breakeven_retrospective_audit": breakeven_audit,
        }
    finally:
        conn.close()


def format_kv_audit_markdown(audit: dict[str, Any]) -> str:
    c = audit["corpus"]
    roots = ", ".join(f"`{k}`={v}" for k, v in sorted(c.get("transcript_roots_breakdown", {}).items()))
    lines = [
        "# Empirical KV-Cache Survival & Taper Switch Audit", "",
        f"- **Generated:** `{audit['generated_at_utc']}`",
        f"- **Transcripts Glob:** `{audit['transcripts_glob']}` ({roots})" if roots else f"- **Transcripts Glob:** `{audit['transcripts_glob']}`",
        f"- **Shadow DB:** `{audit['db_path'] or 'unavailable'}` | **Profile Source:** `{audit.get('profile_source', 'builtin')}`",
        f"- **Corpus:** `{c['transcript_files_scanned']}` transcripts (`{c['multi_model_files']}` multi-model), `{c['total_planner_responses']}` `PLANNER_RESPONSE` calls, `{c['total_model_transitions']}` model transitions (`{c['first_visit_transitions']}` first-visit, `{c['revisit_transitions']}` revisit/ping-pong).",
        "", "## 1. Key Findings (First-Visit Transitions)", "",
    ]
    for cls, st in sorted(audit.get("first_visit_class_rollup", {}).items()):
        bust_tok = f"{st['median_cache_bust_tokens_all']:,}" if st.get("median_cache_bust_tokens_all") is not None else "n/a"
        lines.append(
            f"- **{cls}** (`n={st['n_all']}`, `warm={st['n_warm']}`): "
            f"raw `CR>0`=`{st['all_any_cr']}/{st['n_all']}`, strict warm conv preserved=`{st['warm_preserved']}/{st['n_warm']}` "
            f"({st['warm_survival_pct'] if st['warm_survival_pct'] is not None else 'n/a'}%), "
            f"warm Hit% before->after=`{st['median_prev_hit_pct_warm']}% -> {st['median_hit_pct_warm']}%`, "
            f"median bust tokens (`cr==0`)=`{bust_tok}`, pre-switch `CANCELED`=`{st['canceled_prev_count']}`."
        )
    lines.extend([
        "", "## 2. First-Visit Model Transitions (Never Seen Target Model Earlier in Conversation)", "",
        "| From Model | To Model | Class | n (all) | n (warm) | CR>0 (all) | Warm Preserved | Hit% Before->After (all) | Hit% Before->After (warm) | Med Bust Tok (cr==0) | Canceled Pre-Sw | Cold Max CR | Verdict |",
        "|---|---|---|---:|---:|---:|---:|---|---|---:|---:|---:|---|",
    ])
    for r in audit.get("first_visit_transitions_by_pair", []):
        ha = f"{r['median_prev_hit_pct_all']:.1f}% -> {r['median_hit_pct_all']:.1f}%"
        hw = f"{r['median_prev_hit_pct_warm']:.1f}% -> {r['median_hit_pct_warm']:.1f}%" if r["median_hit_pct_warm"] is not None else "-"
        bt = f"{r['median_cache_bust_tokens_all']:,}" if r["median_cache_bust_tokens_all"] is not None else "-"
        lines.append(
            f"| `{r['from_model']}` | `{r['to_model']}` | `{r['transition_class']}` | "
            f"{r['n_all']} | {r['n_warm']} | {r['all_any_cr']} | {r['warm_preserved']} | "
            f"{ha} | {hw} | {bt} | {r['canceled_prev_count']} | {r['target_cold_start_max_cr']:,} | `{r['verdict']}` |"
        )
    lines.extend([
        "", "## 3. Revisit / Ping-Pong Transitions (`A -> ... -> A`)", "",
        "| From Model | To Model | n (all) | n (warm) | CR>0 (all) | All >=50% Hit | Hit% Before->After (all) | Med Bust Tok (cr==0) | Canceled Pre-Sw | Verdict |",
        "|---|---|---:|---:|---:|---:|---|---:|---:|---|",
    ])
    for r in audit.get("revisit_transitions_by_pair", []):
        ha = f"{r['median_prev_hit_pct_all']:.1f}% -> {r['median_hit_pct_all']:.1f}%"
        bt = f"{r['median_cache_bust_tokens_all']:,}" if r["median_cache_bust_tokens_all"] is not None else "-"
        lines.append(
            f"| `{r['from_model']}` | `{r['to_model']}` | {r['n_all']} | {r['n_warm']} | {r['all_any_cr']} | "
            f"{r['all_ge50_hit']} | {ha} | {bt} | {r['canceled_prev_count']} | `{r['verdict']}` |"
        )
    lines.extend([
        "", "## 4. Same-Model Consecutive TTL Curve (No Checkpoint)", "",
        "| Checkpoint / Family | 0-60s | 60-180s | 180-300s | 300-600s | 600-1800s | 1800-3600s | 3600s+ |",
        "|---|---|---|---|---|---|---|---|",
    ])
    bnames = [b[0] for b in _TTL_BUCKETS]
    for fam, bmap in sorted(audit.get("same_model_ttl_curve", {}).items()):
        cells = [f"{bmap[bn]['ge50_hit']}/{bmap[bn]['n']} ({bmap[bn]['ge50_pct']:.0f}%)" if bn in bmap else "-" for bn in bnames]
        lines.append(f"| `{fam}` | " + " | ".join(cells) + " |")
    ckpt = c["same_model_checkpoint_steps"]
    lines.extend(["", f"- **Same-model `CHECKPOINT` steps:** `{ckpt['ge50_hit']}/{ckpt['total']}` (`{ckpt['ge50_pct']}%`) retained >=50% cache hit.", "", "## 5. `jev_shadow.db` Taper & Escalation Switch Audit", ""])
    db_info = audit.get("jev_shadow_db", {})
    if not db_info.get("available"):
        lines.append(f"- DB unavailable: `{db_info.get('reason')}`")
    else:
        lines.extend([
            f"- **Total `jev_taper_trials`:** `{db_info['total_trials']}` (`cost_valid` column={db_info['has_cost_valid_column']}; matched transcript trials={db_info['matched_transcript_trials_count']}).",
            "", "| Action | From Model | To Model | Reason | Count |", "|---|---|---|---|---:|",
        ])
        for sp in db_info.get("switch_pairs", []):
            lines.append(f"| `{sp['action']}` | `{sp['from_model']}` | `{sp['to_model']}` | {sp['reason']} | {sp['count']} |")
        be_rows = db_info.get("breakeven_retrospective_audit", [])
        if be_rows:
            blocked_cnt = sum(1 for x in be_rows if not x["gate_allow"])
            by_cat: dict[str, list[dict[str, Any]]] = defaultdict(list)
            for bx in be_rows:
                by_cat[str(bx["category"])].append(bx)
            cat_bits = [f"`{k}` (`ranks={sorted({(x['from_rank'], x['to_rank']) for x in v})}`): blocked `{sum(1 for x in v if not x['gate_allow'])}/{len(v)}`" for k, v in sorted(by_cat.items())]
            lines.extend(["", f"- **Retrospective Cache-Bust Break-Even Gate Audit (`margin=1.1`):** `{blocked_cnt}/{len(be_rows)}` blocked overall ({'; '.join(cat_bits)})."])
        esc_rows = db_info.get("escalation_initial_to_final", [])
        if esc_rows:
            lines.extend(["", "| Category | Checkpoint Group | Initial Model | Final Model | Escalated Trials |", "|---|---|---|---|---:|"])
            for er in esc_rows:
                lines.append(f"| `{er['category']}` | `{er['checkpoint_group']}` | `{er['initial_model']}` | `{er['final_model']}` | {er['count']} |")
    return "\n".join(lines) + "\n"


def format_kv_audit_text(audit: dict[str, Any]) -> str:
    c = audit["corpus"]
    lines = [
        "=== Taper v2 KV-Cache Empirical Audit (Read-Only) ===",
        f"Transcripts: {c['transcript_files_scanned']} files ({c['multi_model_files']} multi-model), "
        f"{c['total_planner_responses']} PLANNER_RESPONSE calls, {c['total_model_transitions']} transitions "
        f"(first_visit={c['first_visit_transitions']}, revisit={c['revisit_transitions']})",
        "", "First-Visit Rollup:",
    ]
    for cls, st in sorted(audit.get("first_visit_class_rollup", {}).items()):
        lines.append(f"  {cls:26s} n={st['n_all']:3d} warm={st['n_warm']:3d} cr_all={st['all_any_cr']:2d} warm_pres={st['warm_preserved']:2d} bust_cr0={st['median_cache_bust_tokens_all']} cancel={st['canceled_prev_count']}")
    lines.extend(["", "Top First-Visit Pairs:"])
    for r in audit.get("first_visit_transitions_by_pair", [])[:20]:
        lines.append(f"  {r['from_model']:25s} -> {r['to_model']:25s} n={r['n_all']:2d} cr>0={r['all_any_cr']:2d} w_pres={r['warm_preserved']:2d} hit={r['median_prev_hit_pct_all']:.1f}->{r['median_hit_pct_all']:.1f}% bust={r['median_cache_bust_tokens_all']} verdict={r['verdict']}")
    return "\n".join(lines)


def _parse_pairs_arg(raw: str | None, default_pairs: list[tuple[str, str]]) -> list[tuple[str, str]]:
    if not raw or not raw.strip():
        return default_pairs
    out = []
    for item in raw.split(","):
        if "->" not in item:
            raise ValueError(f"invalid pair {item.strip()!r}: expected 'from->to'")
        a, b = item.strip().split("->", 1)
        out.append((a.strip(), b.strip()))
    return out


def _http_json(api_url: str, path: str, method: str = "GET", token: str = "", payload: dict[str, Any] | None = None, timeout_s: float = 10.0) -> dict[str, Any]:
    url = api_url.rstrip("/") + path
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    if data is not None:
        headers["Content-Type"] = "application/json"
    try:
        with urlopen(Request(url, data=data, headers=headers, method=method), timeout=timeout_s) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return json.loads(raw) if raw.strip() else {}
    except HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace") if exc.fp else ""
        raise RuntimeError(f"HTTP {exc.code} on {method} {url}: {body}") from exc
    except URLError as exc:
        raise RuntimeError(f"Request failed on {method} {url}: {exc.reason}") from exc


def _resolve_api_connection(args: argparse.Namespace) -> tuple[str | None, str]:
    api_url, token = (args.api_url or "").strip(), (args.token or "").strip()
    if api_url:
        return api_url, token
    rt_path = Path(args.runtime_file).expanduser() if args.runtime_file else _find_default_runtime_file()
    if rt_path and rt_path.is_file():
        try:
            rt = json.loads(rt_path.read_text(encoding="utf-8"))
            if int(rt.get("port") or 0) > 0:
                return f"http://127.0.0.1:{int(rt['port'])}", token or str(rt.get("token") or "")
        except (OSError, ValueError, json.JSONDecodeError):
            pass
    return None, token


def _mcp_step(tool_name: str, **arguments: Any) -> dict[str, Any]:
    return {"method": "POST", "path": "/api/mcp", "body": {"name": tool_name, "arguments": arguments}}


def _build_3turn_probe_spec(idx: int, fm: str, tm: str, probe_type: str, context_tokens: int) -> dict[str, Any]:
    task_name = f"kv_probe_{idx}_{re.sub(r'[^a-z0-9]+', '_', fm.lower()).strip('_')}_to_{re.sub(r'[^a-z0-9]+', '_', tm.lower()).strip('_')}"
    return {
        "probe_id": task_name, "from_model": fm, "to_model": tm, "probe_type": probe_type,
        "turns": [
            {"turn": 1, "model": fm, "action": "Seed read-only context prompt to populate KV cache.", "target_context_tokens": context_tokens},
            {"turn": 2, "model": fm, "action": "Verify warm same-model cache_read_tokens / cache_hit_rate baseline before switch."},
            {"turn": 3, "model": tm, "action": "Switch model via POST /api/swarms/{id}/members/w-probe/model and record cache_read_tokens & bust input_tokens."},
        ],
        "dag_runner_http_plan": [
            _mcp_step("nex_swarm_init", title=f"KV Probe {fm} -> {tm}", goal_purpose=f"Isolated 3-turn KV probe ({fm} -> {tm})", auto_dispatch=False, auto_settle=True, max_auto_rework=1),
            _mcp_step("nex_task_create", task_name=task_name, purpose=f"3-turn KV probe {fm} -> {tm}", read_only=True, cost_tier="standard"),
            _mcp_step("nex_worker_spawn", name="w-probe", role="worker", model=fm, strict_model_pin=True, task_name=task_name),
            {"method": "POST", "path": "/api/swarms/{swarm_id}/members/w-probe/model", "body": {"model": tm}},
            {"method": "POST", "path": "/api/swarms/{swarm_id}/finish", "body": {"status": "finished", "kill_members": True}},
        ],
    }


def run_kv_probe(args: argparse.Namespace, meta: ProfileMetadata, api_url: str | None, token: str) -> dict[str, Any]:
    default_pairs: list[tuple[str, str]] = [
        ("opus-high", "opus-low"), ("opus-high", "opus-medium"), ("opus-medium", "opus-low"),
        ("pro-next", "flash-next"), ("flash-next", "flash-lite"), ("flash-lite", "flash-next"), ("flash-next", "pro-next"),
    ]
    seen_pairs = {(a.lower(), b.lower()) for a, b in default_pairs}
    for fm, tm in meta.catalog_thinking_pairs:
        if (fm.lower(), tm.lower()) not in seen_pairs:
            default_pairs.append((fm, tm))
            seen_pairs.add((fm.lower(), tm.lower()))

    matrix = []
    for idx, (fm, tm) in enumerate(_parse_pairs_arg(args.pairs, default_pairs), start=1):
        fd = classify_model_descriptor(fm, meta)
        td = classify_model_descriptor(tm, meta)
        is_same_cp = fd.checkpoint == td.checkpoint and not fd.is_auto and not td.is_auto
        eff_rank = {"lite": 1, "low": 2, "medium": 3, "high": 4, "xhigh": 5, "max": 6, "highest": 6}
        is_esc = (eff_rank.get(td.effort, 3) > eff_rank.get(fd.effort, 3)) if is_same_cp else (td.rank > fd.rank)
        category = "thinking_effort" if is_same_cp else "model_tier"
        shared_fb = (meta.cp_default_ranks.get(fd.checkpoint) or max(fd.rank, td.rank)) if is_same_cp else 0
        fp = build_checkpoint_pricing_input(fd, meta, category=category, shared_fallback_rank=shared_fb)
        tp = build_checkpoint_pricing_input(td, meta, category=category, shared_fallback_rank=shared_fb)
        be = evaluate_cache_break_even(
            from_pricing=fp, to_pricing=tp, context_tokens=args.context_tokens,
            expected_remaining_calls=args.remaining_calls, expected_output_per_call=800,
            expected_saved_thinking_tokens=1200 * args.remaining_calls if is_same_cp and not is_esc else 0,
            is_escalation=is_esc,
        )
        probe_type = "escalation" if is_esc else ("same_checkpoint_thinking" if is_same_cp else "cross_tier_taper")
        matrix.append({
            "from_model": fm, "to_model": tm, "checkpoint": fd.checkpoint if is_same_cp else f"{fd.checkpoint}->{td.checkpoint}",
            "probe_type": probe_type, "from_rank": be["from_rank"], "to_rank": be["to_rank"], "break_even": be,
            "isolated_3turn_probe_spec": _build_3turn_probe_spec(idx, fm, tm, probe_type, args.context_tokens),
        })

    if args.dry_run:
        return {
            "schema_version": SCHEMA_VERSION, "mode": "kv-probe", "dry_run": True,
            "generated_at_utc": _now_utc_iso(), "profile_source": meta.source,
            "context_tokens": args.context_tokens, "remaining_calls": args.remaining_calls,
            "probe_matrix": matrix, "offline_probe_transcripts_glob": args.probe_transcripts or None,
            "live_api_url_discovered": api_url,
            "planned_steps": [
                "1. Resolve checkpoint-aware pricing ranks (collapsing same-checkpoint thinking rungs) & break-even gate predictions.",
                "2. Generate minimal 3-turn isolated swarm probe specs for dag-runner HTTP API.",
                "3. If --probe-transcripts is set, audit captured probe transcripts offline for cache survival.",
                "4. If --execute is set, query /api/models and /api/telemetry/jev/policy on the live sidecar (read-only preflight; never spawns uncontrolled swarms).",
            ],
        }
    result: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION, "mode": "kv-probe", "dry_run": False, "profile_source": meta.source,
        "generated_at_utc": _now_utc_iso(), "context_tokens": args.context_tokens,
        "remaining_calls": args.remaining_calls, "probe_matrix": matrix,
    }
    if args.probe_transcripts:
        audit = run_kv_audit(transcripts_glob=str(Path(args.probe_transcripts).expanduser()), db_path=None, profile_meta=meta)
        result["offline_probe_audit"] = {
            "files_scanned": audit["corpus"]["transcript_files_scanned"],
            "first_visit_transitions_by_pair": audit["first_visit_transitions_by_pair"],
            "revisit_transitions_by_pair": audit["revisit_transitions_by_pair"],
        }
    if args.execute:
        if not api_url:
            raise RuntimeError("--execute requires a reachable sidecar (--api-url or runtime.json)")
        models = _http_json(api_url, "/api/models", "GET", token=token)
        policy = _http_json(api_url, "/api/telemetry/jev/policy", "GET", token=token)
        result["live_probe_preflight"] = {
            "api_url": api_url, "models_count": len(models.get("models") or []) if isinstance(models, dict) else None,
            "taper_policy": policy.get("taper") if isinstance(policy, dict) else None,
        }
    return result


def _summarize_ab_arm(arm_rows: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(arm_rows)
    if n == 0:
        return {"n": 0}
    costs = [float(r["cost_estimate_usd"]) for r in arm_rows if _is_trial_cost_valid(r)]
    toks = [float(r["total_tokens"]) for r in arm_rows if int(r.get("total_tokens") or 0) > 0]
    durs = [float(r["duration_ms"]) for r in arm_rows]
    acc = sum(1 for r in arm_rows if int(r.get("accepted") or 0) == 1)
    gen1 = sum(
        1 for r in arm_rows
        if int(r.get("gen1_accepted") or 0) == 1 or (
            int(r.get("accepted") or 0) == 1 and int(r.get("generation") or 0) == 1
            and int(r.get("dissent_count") or 0) == 0 and int(r.get("rework_count") or 0) == 0
            and int(r.get("escalation_count") or 0) == 0
        )
    )
    return {
        "n": n, "cost_valid_n": len(costs), "excluded_cost_n": n - len(costs),
        "accept_rate_pct": round(100.0 * acc / n, 1), "gen1_accept_rate_pct": round(100.0 * gen1 / n, 1),
        "switch_rate_pct": round(100.0 * sum(1 for r in arm_rows if int(r.get("switch_count") or 0) > 0) / n, 1),
        "escalation_rate_pct": round(100.0 * sum(1 for r in arm_rows if int(r.get("escalation_count") or 0) > 0) / n, 1),
        "mean_cost_usd": round(_mean(costs), 4) if costs else None,
        "median_cost_usd": round(_median(costs), 4) if costs else None,
        "trimmed_mean_cost_usd": round(_trimmed_mean(costs), 4) if costs else None,
        "median_tokens": int(round(_median(toks))) if toks else None,
        "trimmed_mean_tokens": int(round(_trimmed_mean(toks))) if toks else None,
        "p50_duration_ms": round(_median(durs), 1) if durs else None,
    }


def _evaluate_cross_model_cohort(
    db_path: Path | None,
    *,
    experiment_id: str,
    mode_filter: str,
    min_trials: int,
    max_gen1_drop_pp: float,
    min_cost_saved_pct: float,
) -> dict[str, Any]:
    if db_path is None or not db_path.is_file():
        return {"available": False, "reason": "db_not_found"}
    conn = _open_ro_sqlite(db_path)
    try:
        if not _has_table(conn, "jev_taper_trials"):
            return {"available": False, "reason": "missing_jev_taper_trials_table"}
        query, params = "SELECT * FROM jev_taper_trials WHERE lower(category) = 'model_tier'", []
        if experiment_id:
            query += " AND experiment_id = ?"
            params.append(experiment_id)
        if mode_filter:
            query += " AND lower(mode) = ?"
            params.append(mode_filter.lower())
        rows = [dict(r) for r in conn.execute(query, params)]
        arms: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in rows:
            arms[str(r.get("arm") or "unknown")].append(r)

        ctrl, treat = _summarize_ab_arm(arms.get("control", [])), _summarize_ab_arm(arms.get("treatment", []))
        srm = _srm_chi2_p(ctrl.get("n", 0), treat.get("n", 0), 50.0)
        deltas: dict[str, Any] = {}
        if ctrl.get("n", 0) >= min_trials and treat.get("n", 0) >= min_trials:
            gen1_delta = treat["gen1_accept_rate_pct"] - ctrl["gen1_accept_rate_pct"]
            acc_delta = treat["accept_rate_pct"] - ctrl["accept_rate_pct"]
            pct_saved = lambda cv, tv: round(100.0 * (cv - tv) / cv, 2) if (cv and tv is not None) else None
            mean_s, med_s, trim_s = pct_saved(ctrl.get("mean_cost_usd"), treat.get("mean_cost_usd")), pct_saved(ctrl.get("median_cost_usd"), treat.get("median_cost_usd")), pct_saved(ctrl.get("trimmed_mean_cost_usd"), treat.get("trimmed_mean_cost_usd"))
            deltas = {
                "gen1_accept_delta_pp": round(gen1_delta, 1), "accept_delta_pp": round(acc_delta, 1),
                "mean_cost_saved_pct": mean_s, "median_cost_saved_pct": med_s, "trimmed_mean_cost_saved_pct": trim_s,
            }
            robust_pool = [x for x in (med_s, trim_s) if x is not None]
            best_robust = min(robust_pool) if robust_pool else mean_s
            if gen1_delta < -DEFAULT_MAX_GEN1_DROP_TOSS_PP or acc_delta < -DEFAULT_MAX_GEN1_DROP_TOSS_PP:
                verdict, reason = "TOSS", f"quality regression (gen1={gen1_delta:+.1f}pp, acc={acc_delta:+.1f}pp)"
            elif best_robust is not None and best_robust < -DEFAULT_MAX_COST_INCREASE_TOSS_PCT:
                verdict, reason = "TOSS", f"cost regression (robust_saved={best_robust:+.1f}%)"
            elif gen1_delta >= -max_gen1_drop_pp and acc_delta >= -max_gen1_drop_pp and best_robust is not None and best_robust >= min_cost_saved_pct and srm["status"] != "SRM_ALERT":
                verdict, reason = "KEEP", f"passed quality & median/trimmed-mean savings bar (med={med_s}%, trim={trim_s}%, gen1={gen1_delta:+.1f}pp)"
            else:
                verdict, reason = "TUNE", f"hold/tune (srm={srm['status']}, med={med_s}%, trim={trim_s}%, gen1={gen1_delta:+.1f}pp)"
        else:
            verdict, reason = "INSUFFICIENT_DATA", f"need >= {min_trials} trials per arm (control={ctrl.get('n', 0)}, treatment={treat.get('n', 0)})"

        return {
            "available": True, "filter": {"experiment_id": experiment_id or "*", "mode": mode_filter or "*"},
            "total_trials": len(rows), "control": ctrl, "treatment": treat, "srm": srm,
            "deltas": deltas, "verdict": verdict, "verdict_reason": reason,
        }
    finally:
        conn.close()


def run_cross_model_ab(args: argparse.Namespace, db_path: Path | None, api_url: str | None, token: str) -> dict[str, Any]:
    target_policy = {
        "updated_by": "taper_ab_experiment.py",
        "apply_to_active_swarms": bool(args.apply_active),
        "taper": {
            "mode": "ab", "treatment_pct": args.treatment_pct, "start_routing_enabled": False,
            "allow_lite_tail": bool(args.allow_lite_tail), "safe_step_gate": True,
        },
    }
    cli_cmd = (
        f"dag-ctl jev policy set --taper-mode ab --treatment-pct {args.treatment_pct} "
        f"--start-routing=false --allow-lite-tail={'true' if args.allow_lite_tail else 'false'} --safe-step-gate=true"
        + (" --apply-active" if args.apply_active else "")
    )
    matched_pair_spec = {
        "turns_per_arm": 10,
        "arms": [
            {"arm": "control", "model": "pro-next", "strict_model_pin": True, "dynamic_model_policy": {"mode": "off"}, "purpose": "10-turn read-only codebase audit + unit test plan (Pro Next locked)"},
            {"arm": "treatment", "model": "pro-next", "strict_model_pin": False, "dynamic_model_policy": target_policy["taper"], "purpose": "Identical 10-turn matched prompt allowing deferred Pro Next -> Flash Next single-jump taper"},
        ],
        "staging_api_steps": [
            _mcp_step("nex_swarm_init", title="Cross-Model A/B Matched Pair (Control vs Treatment)", auto_dispatch=False, auto_settle=True, max_auto_rework=1),
            _mcp_step("nex_task_create", task_name="ab_10turn_control", read_only=True, cost_tier="complex"),
            _mcp_step("nex_task_create", task_name="ab_10turn_treatment", read_only=True, cost_tier="complex"),
            {"method": "GET", "path": "/api/telemetry/jev/experiments?category=model_tier&checkpoint_group=next-tier", "purpose": "Grade matched arms using cost_valid, median & 10%-trimmed-mean USD, gen1_accept_rate, and SRM check"},
        ],
    }
    cohort = _evaluate_cross_model_cohort(
        db_path, experiment_id=args.experiment_id or "", mode_filter=args.ab_mode_filter,
        min_trials=args.min_trials, max_gen1_drop_pp=args.max_gen1_drop_pp, min_cost_saved_pct=args.min_cost_saved_pct,
    )
    if args.dry_run:
        return {
            "schema_version": SCHEMA_VERSION, "mode": "cross-model-ab", "dry_run": True, "generated_at_utc": _now_utc_iso(),
            "experiment_design": {
                "target_transition": "pro-next -> flash-next (model_tier / next-tier)",
                "planned_policy_patch": target_policy, "equivalent_cli": cli_cmd,
                "isolated_10turn_matched_pair_spec": matched_pair_spec,
                "promotion_gates": {
                    "min_trials_per_arm": args.min_trials, "max_gen1_drop_pp": args.max_gen1_drop_pp,
                    "min_median_or_trimmed_cost_saved_pct": args.min_cost_saved_pct, "srm_alpha": DEFAULT_SRM_ALPHA,
                },
                "live_api_url_discovered": api_url,
            },
            "current_db_snapshot": cohort,
        }
    out: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION, "mode": "cross-model-ab", "dry_run": False, "generated_at_utc": _now_utc_iso(),
        "isolated_10turn_matched_pair_spec": matched_pair_spec, "cohort_evaluation": cohort, "equivalent_cli": cli_cmd,
    }
    if args.apply_policy or args.reset_policy:
        if not api_url:
            raise RuntimeError("--apply-policy/--reset-policy requires reachable sidecar (--api-url or runtime.json)")
        body = {"reset": True, "apply_to_active_swarms": bool(args.apply_active), "updated_by": "taper_ab_experiment.py"} if args.reset_policy else target_policy
        out["policy_update_response"] = _http_json(api_url, "/api/telemetry/jev/policy", "POST", token=token, payload=body)
    return out


def run_escalation_probe(args: argparse.Namespace, db_path: Path | None, meta: ProfileMetadata, api_url: str | None) -> dict[str, Any]:
    start_model = (args.start_model or "flash-lite").strip()
    start_desc = classify_model_descriptor(start_model, meta)
    opus_fp = build_checkpoint_pricing_input(classify_model_descriptor("opus-low", meta), meta, category="thinking_effort", shared_fallback_rank=4)
    opus_tp = build_checkpoint_pricing_input(classify_model_descriptor("opus-medium", meta), meta, category="thinking_effort", shared_fallback_rank=4)
    scenarios = [
        {
            "name": "rank1_to_rank2_mechanical_fail_escalation", "start_model": start_model, "expected_target": "flash-next",
            "trigger": "repeated tool/test failure or cross-file edit escalation",
            "break_even": evaluate_cache_break_even(from_rank=start_desc.rank, to_rank=2, context_tokens=args.context_tokens, expected_remaining_calls=args.remaining_calls, is_escalation=True),
            "invariants": ["IsEscalation=True bypasses cache-bust block unconditionally", "Single-jump upward step (rank 1 -> rank 2)", "Sets AnnealBlockedGen to prevent re-taper-down ping-pong"],
        },
        {
            "name": "rank2_to_rank4_complex_escalation", "start_model": "flash-next", "expected_target": "pro-next",
            "trigger": "unresolved invariant defect or witness blocking dissent rework",
            "break_even": evaluate_cache_break_even(from_rank=2, to_rank=4, context_tokens=args.context_tokens, expected_remaining_calls=args.remaining_calls, is_escalation=True),
            "invariants": ["Upward ladder climbing works mid-task and across gen1->gen2 rework", "CorrelateMidTaperOutcome credits escalate only when actuated"],
        },
        {
            "name": "same_checkpoint_thinking_recovery_escalation", "start_model": "opus-low", "expected_target": "opus-medium",
            "trigger": "error streak or still_hard after thinking step-down",
            "break_even": evaluate_cache_break_even(from_pricing=opus_fp, to_pricing=opus_tp, context_tokens=args.context_tokens, expected_remaining_calls=args.remaining_calls, is_escalation=True),
            "invariants": ["Same-checkpoint upward climb stays inside checkpoint_group at identical pricing rank", "Blocks downward re-tapering during same generation"],
        },
    ]
    staging_spec = {
        "start_model": start_model, "start_rank": start_desc.rank,
        "workload": "Hard synthetic Go/Python concurrency deadlock + lock-ordering bug triage (failing race test + invariant proof)",
        "dag_runner_http_plan": [
            _mcp_step("nex_swarm_init", title=f"Escalation Probe ({start_model})", auto_dispatch=False, auto_settle=True, auto_escalate=True, max_auto_rework=2),
            _mcp_step("nex_task_create", task_name="esc_probe_concurrency_bug", read_only=True, cost_tier="complex"),
            _mcp_step("nex_worker_spawn", name="w-esc", role="worker", model=start_model, allow_spillover=True, task_name="esc_probe_concurrency_bug"),
            {"method": "GET", "path": "/api/swarms/{swarm_id}/telemetry", "purpose": "Verify upward ladder step in switches_json, IsEscalation=True bypass, and zero downward ping-pong"},
        ],
        "live_api_url_discovered": api_url,
    }
    db_esc: dict[str, Any] = {"available": False, "reason": "db_not_found"}
    if db_path is not None and db_path.is_file():
        conn = _open_ro_sqlite(db_path)
        try:
            if _has_table(conn, "jev_taper_trials"):
                rows = [dict(r) for r in conn.execute("SELECT * FROM jev_taper_trials")]
                esc_rows = [r for r in rows if int(r.get("escalation_count") or 0) > 0]
                taper_then_esc, oscillations = 0, 0
                for r in rows:
                    raw_sw = str(r.get("switches_json") or "").strip()
                    try:
                        sws = json.loads(raw_sw) if raw_sw else []
                    except json.JSONDecodeError:
                        sws = []
                    if not isinstance(sws, list):
                        continue
                    if int(r.get("escalation_count") or 0) > 0 and any(isinstance(s, dict) and s.get("action") in ("taper_model", "taper_thinking", "taper_start") for s in sws):
                        taper_then_esc += 1
                    visited: list[str] = []
                    for s in sws:
                        if not isinstance(s, dict):
                            continue
                        fm, tm = str(s.get("from_model") or ""), str(s.get("to_model") or "")
                        if fm and (not visited or visited[-1] != fm):
                            visited.append(fm)
                        if tm:
                            if tm in visited[:-1]:
                                oscillations += 1
                            visited.append(tm)
                db_esc = {
                    "available": True, "total_trials": len(rows), "escalated_trials": len(esc_rows),
                    "escalation_rate_pct": round(100.0 * len(esc_rows) / len(rows), 1) if rows else 0.0,
                    "escalated_accepted_pct": round(100.0 * sum(1 for r in esc_rows if int(r.get("accepted") or 0) == 1) / len(esc_rows), 1) if esc_rows else None,
                    "taper_then_escalated_trials": taper_then_esc, "switch_oscillations_detected": oscillations,
                }
        finally:
            conn.close()
    return {
        "schema_version": SCHEMA_VERSION, "mode": "escalation-probe", "dry_run": bool(args.dry_run),
        "generated_at_utc": _now_utc_iso(), "staging_spec": staging_spec,
        "probe_scenarios": scenarios, "historical_escalation_audit": db_esc,
    }


def _build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Taper v2 KV-cache audit and A/B / escalation experiment harness (stdlib-only).")
    for name, kw in (
        ("--mode", {"required": True, "choices": ["kv-audit", "kv-probe", "cross-model-ab", "escalation-probe"], "help": "Mode to execute"}),
        ("--dry-run", {"action": "store_true", "help": "Output planned execution without heavy scans or live mutations"}),
        ("--json", {"action": "store_true", "help": "Emit JSON to stdout"}),
        ("--out", {"default": "", "help": "Optional path to write JSON output"}),
        ("--out-md", {"default": "", "help": "Optional path to write Markdown report (kv-audit)"}),
        ("--db", {"default": "", "help": "Path to jev_shadow.db (opened strictly ?mode=ro)"}),
        ("--transcripts-glob", {"default": "", "help": "Glob pattern for transcript.jsonl files"}),
        ("--profile", {"default": "", "help": "Optional ModelProfile JSON path"}),
        ("--api-url", {"default": "", "help": "Sidecar base HTTP URL"}),
        ("--token", {"default": "", "help": "Optional bearer token for sidecar HTTP API"}),
        ("--runtime-file", {"default": "", "help": "Optional runtime.json path for sidecar discovery"}),
        ("--pairs", {"default": "", "help": "Comma-separated 'from->to' model pairs for kv-probe"}),
        ("--context-tokens", {"type": int, "default": 150000, "help": "Context tokens for break-even estimates"}),
        ("--remaining-calls", {"type": int, "default": 8, "help": "Expected remaining calls for break-even"}),
        ("--probe-transcripts", {"default": "", "help": "Captured probe transcript.jsonl glob for offline verification"}),
        ("--execute", {"action": "store_true", "help": "Run live sidecar preflight checks in kv-probe"}),
        ("--start-model", {"default": "flash-lite", "help": "Initial model for escalation-probe staging spec"}),
        ("--experiment-id", {"default": "", "help": "Filter experiment_id in cross-model-ab"}),
        ("--ab-mode-filter", {"default": "ab", "help": "Filter mode in cross-model-ab (default: ab)"}),
        ("--treatment-pct", {"type": int, "default": 50, "help": "Treatment split pct for A/B policy"}),
        ("--allow-lite-tail", {"action": "store_true", "help": "Allow lite tail in cross-model-ab policy patch"}),
        ("--apply-policy", {"action": "store_true", "help": "POST A/B policy patch to sidecar"}),
        ("--reset-policy", {"action": "store_true", "help": "POST policy reset to sidecar"}),
        ("--apply-active", {"action": "store_true", "help": "Propagate policy update to active swarms"}),
        ("--min-trials", {"type": int, "default": DEFAULT_MIN_TRIALS_PER_ARM, "help": "Minimum trials per arm"}),
        ("--max-gen1-drop-pp", {"type": float, "default": DEFAULT_MAX_GEN1_DROP_KEEP_PP, "help": "Max gen-1 drop pp for KEEP"}),
        ("--min-cost-saved-pct", {"type": float, "default": DEFAULT_MIN_COST_SAVED_KEEP_PCT, "help": "Min cost saved pct for KEEP"}),
    ):
        p.add_argument(name, **kw)
    return p


def _write_text_atomic(path_str: str, content: str) -> None:
    p = Path(path_str).expanduser()
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(content, encoding="utf-8")
    tmp.replace(p)


def main(argv: list[str] | None = None) -> int:
    args = _build_arg_parser().parse_args(argv)
    db_path = Path(args.db).expanduser() if args.db else _find_default_db()
    transcripts_glob = str(Path(args.transcripts_glob).expanduser()) if args.transcripts_glob else _default_transcripts_glob()
    profile_path = Path(args.profile).expanduser() if args.profile else _find_default_profile()
    api_url, token = _resolve_api_connection(args)
    profile_meta = _load_profile_metadata(profile_path, api_url=api_url, token=token)

    if args.mode == "kv-audit":
        if args.dry_run:
            db_tables: list[str] = []
            if db_path and db_path.is_file():
                conn = _open_ro_sqlite(db_path)
                try:
                    db_tables = [str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
                finally:
                    conn.close()
            payload: dict[str, Any] = {
                "schema_version": SCHEMA_VERSION, "mode": "kv-audit", "dry_run": True, "generated_at_utc": _now_utc_iso(),
                "transcripts_glob": transcripts_glob, "matched_transcript_files": len(glob.glob(transcripts_glob)),
                "db_path": str(db_path) if db_path else None, "db_tables": db_tables,
                "profile_path": str(profile_path) if profile_path else None, "profile_source": profile_meta.source,
                "planned_outputs": {"json": args.out or None, "markdown": args.out_md or None},
            }
        else:
            payload = run_kv_audit(transcripts_glob=transcripts_glob, db_path=db_path, profile_meta=profile_meta)
            if args.out:
                _write_text_atomic(args.out, json.dumps(payload, indent=2, sort_keys=True) + "\n")
            if args.out_md:
                _write_text_atomic(args.out_md, format_kv_audit_markdown(payload))
    elif args.mode in ("kv-probe", "cross-model-ab", "escalation-probe"):
        if args.mode == "kv-probe":
            payload = run_kv_probe(args, profile_meta, api_url, token)
        elif args.mode == "cross-model-ab":
            payload = run_cross_model_ab(args, db_path, api_url, token)
        else:
            payload = run_escalation_probe(args, db_path, profile_meta, api_url)
        if args.out and not args.dry_run:
            _write_text_atomic(args.out, json.dumps(payload, indent=2, sort_keys=True) + "\n")

    print(json.dumps(payload, indent=2, sort_keys=True) if (args.json or args.mode != "kv-audit" or args.dry_run) else format_kv_audit_text(payload))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
