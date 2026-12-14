#!/usr/bin/env python3
"""Declarative experiment grader and kill/promotion gate evaluator for Option C.

Stdlib-only Python module and CLI evaluating:
- Sub-Exp A: S2-Full vs S2-Stripped vs Style #3 (pinned + unpinned arms
  isolating ReadOnly=true 4x tier caps)
- Sub-Exp B: Turn-cap T in [8, 16, 32, 64] x VerifierRotation in [5, 10, 20]
  (local-only KV/cost breakdown, WTU thresholds 48000/64000/80000, quadratic
  growth ratio summary)
- Topology Matrix: T1 (Flat Wide, sidecar_shard_required=true since 18 > 6),
  T2 (2-Level Fractal), T3 (Compactor-Reducer Fan-In), T4 (Generic Monolith)
- E-t04-1: A0 control, A1 DDP, A2 DDP + dag_reflex>=0.70 with exact kill gates
- Red-team guards: G-TRANSPORT, G-QUOTA, G-POWER (rule-of-three descriptive
  relabeling), and strict G-ISOLATION (thinking_effort vs model_tier).
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from decimal import Decimal, InvalidOperation
import json
import math
from pathlib import Path
import sys
from typing import Any

DEFAULT_SPEC_PATH = Path(__file__).with_name("spec.json")

ALLOWED_TAPER_CATEGORIES = frozenset({"thinking_effort", "model_tier"})
POOLED_CATEGORY_TOKENS = frozenset({"pooled", "mixed", "both", "all", "combined"})
MODEL_TIER_GROUPS = frozenset({
    "next-tier", "next_tier", "next tier", "next",
    "pro-next", "pro next", "flash-next", "flash next",
    "flash-lite", "flash lite", "lite",
})
THINKING_CHECKPOINT_PREFIXES = ("alpha", "beta", "peer2", "pro", "opus")
NEXT_TIER_MODEL_TOKENS = (
    "pro-next", "pro_next", "pro next",
    "flash-next", "flash_next", "flash next",
    "flash-lite", "flash_lite", "flash lite",
    "next-tier", "next_tier",
)


def load_spec(spec_path: Path | str | None = None) -> dict[str, Any]:
    """Load the Option C declarative experiment specification JSON."""
    path = Path(spec_path) if spec_path else DEFAULT_SPEC_PATH
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def _first(row: dict[str, Any], *keys: str, default: Any = None) -> Any:
    for key in keys:
        if key in row and row[key] is not None:
            return row[key]
    return default


def _as_int(val: Any, default: int = 0) -> int:
    if val is None or isinstance(val, bool):
        return default
    try:
        return int(val)
    except (TypeError, ValueError):
        try:
            return int(float(val))
        except (TypeError, ValueError):
            return default


def _as_float(val: Any, default: float | None = None) -> float | None:
    if val is None or isinstance(val, bool):
        return default
    if isinstance(val, str) and val.strip().lower() in ("", "null", "none", "nan"):
        return default
    try:
        num = float(val)
    except (TypeError, ValueError):
        return default
    if math.isnan(num) or math.isinf(num):
        return default
    return num


def _as_bool(val: Any, default: bool | None = None) -> bool | None:
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        return bool(val)
    if isinstance(val, str):
        norm = val.strip().lower()
        if norm in ("true", "1", "yes", "y", "on"):
            return True
        if norm in ("false", "0", "no", "n", "off"):
            return False
    return default


def _as_decimal(val: Any) -> Decimal | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, str) and val.strip().lower() in ("", "null", "none", "nan"):
        return None
    try:
        dec = Decimal(str(val).strip())
    except (InvalidOperation, ValueError):
        return None
    if not dec.is_finite():
        return None
    return dec


def percentile(values: list[float], q: float) -> float:
    """Linear-interpolation percentile matching internal/decisions/scorecard.go."""
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1 or q <= 0.0:
        return float(ordered[0])
    if q >= 1.0:
        return float(ordered[-1])
    pos = q * (len(ordered) - 1)
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return float(ordered[lo])
    frac = pos - lo
    return float(ordered[lo] + frac * (ordered[hi] - ordered[lo]))


def _safe_mean(values: list[float]) -> float:
    return sum(values) / len(values) if values else 0.0


def _round_opt(val: float | None, digits: int = 4) -> float | None:
    if val is None:
        return None
    return round(float(val), digits)


def parse_json_or_jsonl(raw_text: str) -> dict[str, Any]:
    """Parse JSON object/array or JSONL lines into a normalized bundle."""
    text = raw_text.strip()
    if not text:
        return {"trials": [], "quota_windows": [], "observations": [], "metadata": {}}

    parsed: Any = None
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        records = []
        for idx, line in enumerate(text.splitlines(), start=1):
            stripped = line.strip()
            if not stripped:
                continue
            try:
                obj = json.loads(stripped)
            except json.JSONDecodeError as exc:
                raise ValueError(f"invalid JSONL at line {idx}: {exc}") from exc
            if not isinstance(obj, dict):
                raise ValueError(f"JSONL line {idx} must be a JSON object")
            records.append(obj)
        parsed = records

    return normalize_bundle(parsed)


def normalize_bundle(payload: Any) -> dict[str, Any]:
    """Normalize a parsed JSON dict/list into trials, quota_windows, observations, metadata."""
    trials: list[dict[str, Any]] = []
    quota_windows: list[dict[str, Any]] = []
    observations: list[dict[str, Any]] = []
    metadata: dict[str, Any] = {}

    if isinstance(payload, dict):
        if any(k in payload for k in (
            "trials", "rows", "records", "swarms",
            "quota_windows", "windows", "quota",
            "observations", "dag_reflex_observations", "metadata", "config",
        )):
            meta = _first(payload, "metadata", "config")
            if isinstance(meta, dict):
                metadata = dict(meta)
            for top_key in ("requires_local_tokens", "claim_type", "requested_claim", "pool_categories", "experiment", "experiment_id"):
                if top_key in payload and top_key not in metadata:
                    metadata[top_key] = payload[top_key]

            raw_trials = _first(payload, "trials", "rows", "records", "swarms") or []
            if not isinstance(raw_trials, list):
                raise ValueError("trials/rows/records/swarms field must be a list")
            for item in raw_trials:
                if not isinstance(item, dict):
                    raise ValueError("each trial record must be a JSON object")
                trials.append(item)

            raw_windows = _first(payload, "quota_windows", "windows", "quota")
            if isinstance(raw_windows, dict):
                quota_windows.append(raw_windows)
            elif isinstance(raw_windows, list):
                for item in raw_windows:
                    if not isinstance(item, dict):
                        raise ValueError("each quota window must be a JSON object")
                    quota_windows.append(item)

            raw_obs = _first(payload, "dag_reflex_observations", "observations") or []
            if not isinstance(raw_obs, list):
                raise ValueError("observations field must be a list")
            for item in raw_obs:
                if not isinstance(item, dict):
                    raise ValueError("each observation must be a JSON object")
                observations.append(item)
            return {
                "trials": trials,
                "quota_windows": quota_windows,
                "observations": observations,
                "metadata": metadata,
            }
        # Single trial/record object.
        payload = [payload]

    if not isinstance(payload, list):
        raise ValueError("input payload must be a JSON object, JSON array, or JSONL stream")

    for item in payload:
        if not isinstance(item, dict):
            raise ValueError("each input row must be a JSON object")
        rec_type = str(_first(item, "record_type", "kind", "type") or "").strip().lower()
        if rec_type in ("quota_window", "quota", "window"):
            quota_windows.append(item)
        elif rec_type in ("observation", "dag_reflex_observation", "hook_observation"):
            observations.append(item)
        elif rec_type == "metadata":
            metadata.update(item)
        elif _first(item, "hook") is not None and _first(item, "experiment", "experiment_id", "style", "variant", "topology", "turn_cap", "arm") is None:
            observations.append(item)
        elif (
            (_first(item, "own_tokens", "OwnTokens", "pool_delta", "PoolDelta", "verifier_remaining_pct", "VerifierRemainingPct") is not None)
            and _first(item, "experiment", "experiment_id", "style", "variant", "topology", "turn_cap", "arm", "swarm_id", "trial_id", "task_name") is None
        ):
            quota_windows.append(item)
        else:
            trials.append(item)

    return {
        "trials": trials,
        "quota_windows": quota_windows,
        "observations": observations,
        "metadata": metadata,
    }


def _row_id(row: dict[str, Any], fallback_idx: int) -> str:
    val = _first(row, "trial_id", "TrialID", "swarm_id", "SwarmID", "window_id", "id", "task_name", "TaskName")
    return str(val) if val not in (None, "") else f"row#{fallback_idx}"


# ---------------------------------------------------------------------------
# Red-Team Guard 1: G-TRANSPORT (local-only KV/cost token breakdown)
# ---------------------------------------------------------------------------

def evaluate_g_transport_row(row: dict[str, Any], requires_local_tokens: bool) -> tuple[bool, str | None]:
    """Enforce G-TRANSPORT local-only rejection for KV/cost evaluation.

    Rejects when requires_local_tokens=true and either transport=='comlink'
    or (cache_read_tokens == 0 with input_tokens > 0). Zero-token exec rows
    (input_tokens == 0 and cache_read_tokens == 0) are allowed.
    """
    if not requires_local_tokens:
        return True, None

    transport = str(_first(row, "transport", "Transport") or "").strip().lower()
    if transport == "comlink":
        return False, "G-TRANSPORT: transport=='comlink' rejected when requires_local_tokens=true"

    input_tokens = _as_int(_first(row, "input_tokens", "InputTokens"), default=0)
    raw_cache = _first(row, "cache_read_tokens", "CacheReadTokens", "cache_read_input_tokens")
    cache_read_tokens = _as_int(raw_cache, default=0) if raw_cache is not None else 0

    if input_tokens > 0 and cache_read_tokens == 0:
        return False, "G-TRANSPORT: cache_read_tokens==0 with input_tokens>0 rejected for KV/cost"

    return True, None


# ---------------------------------------------------------------------------
# Red-Team Guard 2: G-QUOTA (20% own-ledger vs pool-delta gap + reserve <=30%/null)
# ---------------------------------------------------------------------------

def evaluate_g_quota_window(
    window: dict[str, Any],
    idx: int = 0,
    max_gap_ratio: Decimal = Decimal("0.20"),
    min_verifier_pct: float = 30.0,
) -> dict[str, Any]:
    """Validate one quota window against ledger-vs-pool gap and verifier reserve halt."""
    wid = str(_first(window, "window_id", "WindowID", "id", "swarm_id", "SwarmID") or f"window#{idx}")
    own_raw = _first(window, "own_tokens", "OwnTokens", "ledger_tokens", "local_usage_tokens", "used_tokens")
    pool_raw = _first(window, "pool_delta", "PoolDelta", "pool_delta_tokens", "delta_tokens")
    v_raw = _first(window, "verifier_remaining_pct", "VerifierRemainingPct", "remaining_pct")

    reasons: list[str] = []
    halt = False
    gap_ratio: float | None = None

    v_pct = _as_float(v_raw, default=None)
    if v_pct is None:
        halt = True
        reasons.append("G-QUOTA: verifier_remaining_pct is null (halt)")
    elif v_pct <= min_verifier_pct:
        halt = True
        reasons.append(f"G-QUOTA: verifier_remaining_pct={v_pct} <= {min_verifier_pct} (halt)")

    if own_raw is not None or pool_raw is not None:
        own_dec = _as_decimal(own_raw)
        pool_dec = _as_decimal(pool_raw)
        if own_dec is None or pool_dec is None:
            reasons.append("G-QUOTA: incomplete own_tokens/pool_delta pair")
        elif pool_dec < 0:
            reasons.append(f"G-QUOTA: negative pool_delta={pool_dec} (reset/replenishment)")
        elif pool_dec == 0:
            if own_dec != 0:
                gap_ratio = math.inf
                reasons.append(f"G-QUOTA: pool_delta==0 with non-zero own_tokens={own_dec}")
            else:
                gap_ratio = 0.0
        else:
            gap_dec = abs(own_dec - pool_dec) / pool_dec
            gap_ratio = float(gap_dec)
            if gap_dec > max_gap_ratio:
                reasons.append(
                    f"G-QUOTA: |own_tokens - pool_delta| / pool_delta = {gap_dec:.4f} > {max_gap_ratio}"
                )

    rejected = len(reasons) > 0
    return {
        "window_id": wid,
        "valid": not rejected,
        "rejected": rejected,
        "verifier_reserve_halt": halt,
        "verifier_remaining_pct": v_pct,
        "own_tokens": _as_float(own_raw, default=None),
        "pool_delta": _as_float(pool_raw, default=None),
        "gap_ratio": None if gap_ratio is None or math.isinf(gap_ratio) else round(gap_ratio, 6),
        "gap_unbounded": bool(gap_ratio is not None and math.isinf(gap_ratio)),
        "reasons": reasons,
    }


def evaluate_g_quota(
    quota_windows: list[dict[str, Any]],
    trials: list[dict[str, Any]],
    spec: dict[str, Any],
) -> tuple[dict[str, Any], set[str]]:
    """Evaluate all quota windows (explicit and embedded on trials)."""
    guard_cfg = spec.get("red_team_guards", {}).get("G-QUOTA", {})
    max_gap = Decimal(str(guard_cfg.get("max_ledger_pool_delta_gap_ratio", 0.20)))
    min_v_pct = float(guard_cfg.get("verifier_remaining_pct_halt_lte", 30.0))

    combined_windows: list[dict[str, Any]] = list(quota_windows)
    for t_idx, row in enumerate(trials):
        embedded = _first(row, "quota_window", "quota")
        if isinstance(embedded, dict):
            win = dict(embedded)
            if "window_id" not in win and _first(row, "window_id", "swarm_id", "trial_id") is not None:
                win["window_id"] = _first(row, "window_id", "swarm_id", "trial_id")
            combined_windows.append(win)
        elif any(k in row for k in ("verifier_remaining_pct", "VerifierRemainingPct", "own_tokens", "OwnTokens", "pool_delta", "PoolDelta")):
            combined_windows.append({
                "window_id": _first(row, "window_id", "WindowID", "swarm_id", "SwarmID", "trial_id") or f"trial_window#{t_idx}",
                "own_tokens": _first(row, "own_tokens", "OwnTokens"),
                "pool_delta": _first(row, "pool_delta", "PoolDelta"),
                "verifier_remaining_pct": _first(row, "verifier_remaining_pct", "VerifierRemainingPct"),
            })

    results: list[dict[str, Any]] = []
    rejected_window_ids: set[str] = set()
    halt_reasons: list[str] = []
    verifier_halt = False

    for idx, win in enumerate(combined_windows):
        res = evaluate_g_quota_window(win, idx=idx, max_gap_ratio=max_gap, min_verifier_pct=min_v_pct)
        results.append(res)
        if res["rejected"]:
            rejected_window_ids.add(res["window_id"])
        if res["verifier_reserve_halt"]:
            verifier_halt = True
            halt_reasons.extend(res["reasons"])

    summary = {
        "windows_checked": len(results),
        "valid_windows": sum(1 for r in results if r["valid"]),
        "rejected_count": sum(1 for r in results if r["rejected"]),
        "verifier_reserve_halt": verifier_halt,
        "halt_reasons": halt_reasons,
        "rejections": [r for r in results if r["rejected"]],
    }
    return summary, rejected_window_ids


# ---------------------------------------------------------------------------
# Red-Team Guard 3: G-ISOLATION (strict thinking_effort vs model_tier isolation)
# ---------------------------------------------------------------------------

def _is_next_tier_model_token(raw: str) -> bool:
    m = raw.strip().lower()
    if not m:
        return False
    return any(tok in m for tok in NEXT_TIER_MODEL_TOKENS) or "model_synth_lite" in m


def _is_model_tier_group(norm_group: str) -> bool:
    if norm_group in MODEL_TIER_GROUPS:
        return True
    return any(tok in norm_group for tok in (
        "next-tier", "next_tier", "next tier",
        "pro-next", "pro next", "flash-next", "flash next",
        "flash-lite", "flash lite",
    ))


def _normalize_thinking_checkpoint(norm_group: str) -> str:
    if _is_model_tier_group(norm_group):
        return ""
    for prefix in THINKING_CHECKPOINT_PREFIXES:
        if norm_group == prefix or norm_group.startswith(prefix + "-") or norm_group.startswith(prefix + "_"):
            return prefix
    if norm_group == "opus-5.5":
        return "opus"
    return ""


def _detect_thinking_checkpoint_from_model(raw: str) -> str:
    m = raw.strip().lower()
    if not m or _is_next_tier_model_token(m):
        return ""
    for prefix in ("alpha", "beta", "peer2", "opus"):
        if prefix in m:
            return prefix
    if m == "pro" or m.startswith(("pro-", "pro_")) or "gemini-pro" in m or "gemini pro" in m:
        return "pro"
    return ""


def _collect_row_models(row: dict[str, Any]) -> list[str]:
    models: list[str] = []
    for key in ("initial_model", "InitialModel", "final_model", "FinalModel", "model", "Model"):
        val = row.get(key)
        if isinstance(val, str) and val.strip():
            models.append(val.strip())
    switches = _first(row, "switches", "Switches") or []
    if isinstance(switches, list):
        for sw in switches:
            if not isinstance(sw, dict):
                continue
            for key in ("from_model", "FromModel", "to_model", "ToModel"):
                val = sw.get(key)
                if isinstance(val, str) and val.strip():
                    models.append(val.strip())
    return models


def validate_taper_row_isolation(row: dict[str, Any]) -> tuple[bool, str | None]:
    """Validate single-row isolation parity with internal/decisions/taper_store.go."""
    if _as_bool(_first(row, "pooled", "pool_categories"), default=False):
        return False, "G-ISOLATION: row marked pooled/pool_categories refused"

    raw_cat = _first(row, "category", "Category", "experiment_category", "taper_category")
    raw_grp = _first(row, "checkpoint_group", "CheckpointGroup")

    if isinstance(raw_cat, list):
        return False, "G-ISOLATION: multi-category list on row refused"

    cat = str(raw_cat or "").strip().lower()
    grp = str(raw_grp or "").strip().lower()

    if cat in POOLED_CATEGORY_TOKENS or grp in POOLED_CATEGORY_TOKENS:
        return False, f"G-ISOLATION: pooled category/group ({cat or grp}) refused"

    if not cat and not grp:
        return True, None

    if cat not in ALLOWED_TAPER_CATEGORIES:
        return False, f"G-ISOLATION: invalid category {raw_cat!r} (want thinking_effort or model_tier)"

    if not grp:
        # Allow omitted checkpoint_group only if models unambiguously belong to one category,
        # otherwise enforce matching models when present.
        models = _collect_row_models(row)
        if cat == "thinking_effort":
            seen_cp = ""
            for m in models:
                if _is_next_tier_model_token(m):
                    return False, f"G-ISOLATION: thinking_effort trial cannot enroll Next-tier model {m!r}"
                cp = _detect_thinking_checkpoint_from_model(m)
                if cp:
                    if seen_cp and cp != seen_cp:
                        return False, f"G-ISOLATION: thinking_effort trial mixes checkpoints {seen_cp!r} and {cp!r}"
                    seen_cp = cp
        else:
            for m in models:
                cp = _detect_thinking_checkpoint_from_model(m)
                if cp:
                    return False, f"G-ISOLATION: model_tier trial cannot mix thinking-effort model {m!r} ({cp})"
        return True, None

    models = _collect_row_models(row)
    if cat == "thinking_effort":
        if _is_model_tier_group(grp):
            return False, f"G-ISOLATION: thinking_effort cannot use model_tier checkpoint_group {raw_grp!r}"
        want_cp = _normalize_thinking_checkpoint(grp)
        seen_cp = ""
        for m in models:
            if _is_next_tier_model_token(m):
                return False, f"G-ISOLATION: thinking_effort trial cannot enroll Next-tier model {m!r}"
            detected = _detect_thinking_checkpoint_from_model(m)
            if detected:
                if want_cp and detected != want_cp:
                    return False, f"G-ISOLATION: thinking_effort cohort {raw_grp!r} cannot mix model {m!r} ({detected})"
                if seen_cp and detected != seen_cp:
                    return False, f"G-ISOLATION: thinking_effort trial mixes checkpoints {seen_cp!r} and {detected!r}"
                seen_cp = detected
    else:
        if _normalize_thinking_checkpoint(grp):
            return False, f"G-ISOLATION: model_tier cannot use thinking_effort checkpoint_group {raw_grp!r}"
        for m in models:
            detected = _detect_thinking_checkpoint_from_model(m)
            if detected:
                return False, f"G-ISOLATION: model_tier trial cannot mix thinking-effort model {m!r} ({detected})"

    return True, None


def enforce_category_isolation(
    rows: list[dict[str, Any]],
    metadata: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Validate per-row isolation and refuse any cohort/group pooling thinking_effort and model_tier."""
    meta = metadata or {}
    row_rejections: list[dict[str, Any]] = []
    valid_rows: list[dict[str, Any]] = []

    if _as_bool(_first(meta, "pool_categories", "pooled"), default=False):
        return [], {
            "strict": True,
            "row_rejections": [],
            "pooled_cohort_refusals": [{
                "cohort_key": "global",
                "categories": ["thinking_effort", "model_tier"],
                "reason": "G-ISOLATION: pool_categories=true refused; thinking_effort and model_tier must never be pooled",
            }],
            "refused_count": len(rows),
        }

    # Step 1: Validate individual rows.
    for idx, row in enumerate(rows):
        ok, reason = validate_taper_row_isolation(row)
        if not ok:
            row_rejections.append({
                "row_id": _row_id(row, idx),
                "category": _first(row, "category", "Category", "experiment_category"),
                "checkpoint_group": _first(row, "checkpoint_group", "CheckpointGroup"),
                "reason": reason,
            })
        else:
            valid_rows.append(row)

    # Step 2: Detect pooled cohorts/arms mixing thinking_effort and model_tier.
    # Rows with explicit distinct cohort_id values stay isolated; rows sharing the
    # same (experiment, cohort_id) with mixed categories are refused as pooled.
    groups: dict[tuple[str, str], list[tuple[int, dict[str, Any], str]]] = defaultdict(list)
    for idx, row in enumerate(valid_rows):
        cat = str(_first(row, "category", "Category", "experiment_category", "taper_category") or "").strip().lower()
        if not cat:
            continue
        exp = infer_experiment_id(row, default="default")
        cohort_id = str(_first(row, "cohort_id", "CohortID", "cohort", "group_id") or "default").strip()
        groups[(exp, cohort_id)].append((idx, row, cat))

    pooled_refusals: list[dict[str, Any]] = []
    refused_indices: set[int] = set()
    for (exp, cohort_id), entries in sorted(groups.items()):
        cats = sorted({cat for _, _, cat in entries})
        if len(cats) > 1:
            pooled_refusals.append({
                "experiment": exp,
                "cohort_id": cohort_id,
                "categories": cats,
                "row_count": len(entries),
                "reason": (
                    f"G-ISOLATION: refused pooled cohort ({exp}/{cohort_id}) mixing "
                    f"{'+'.join(cats)}; thinking_effort and model_tier cannot be pooled"
                ),
            })
            for idx, _, _ in entries:
                refused_indices.add(idx)

    isolated_rows = [row for idx, row in enumerate(valid_rows) if idx not in refused_indices]
    isolation_report = {
        "strict": True,
        "row_rejections": row_rejections,
        "pooled_cohort_refusals": pooled_refusals,
        "refused_count": len(row_rejections) + len(refused_indices),
    }
    return isolated_rows, isolation_report


# ---------------------------------------------------------------------------
# Red-Team Guard 4: G-POWER (Rule-of-three descriptive relabeling)
# ---------------------------------------------------------------------------

def evaluate_g_power(
    n: int,
    failures: int = 0,
    requested_claim_type: str = "descriptive",
    min_pilot_n: int = 3,
    min_confirmatory_n: int = 30,
    numerator: float = 3.0,
) -> dict[str, Any]:
    """Apply Hanley's Rule-of-Three and never claim confirmatory on undersized N."""
    req_claim = str(requested_claim_type or "descriptive").strip().lower()
    if n <= 0:
        r3_bound = 1.0
        undersized = True
    else:
        r3_bound = min(1.0, numerator / float(n))
        undersized = n < min_confirmatory_n or n < min_pilot_n

    if undersized:
        claim_grade = "descriptive"
        confirmatory_allowed = False
        relabelled = req_claim == "confirmatory"
        reason = (
            f"G-POWER: N={n} < {min_confirmatory_n} (rule-of-three 95% upper bound={r3_bound:.4f}); "
            f"relabeled as descriptive (never confirmatory on undersized N)"
        )
    else:
        claim_grade = "confirmatory"
        confirmatory_allowed = True
        relabelled = False
        reason = f"G-POWER: N={n} >= {min_confirmatory_n} (rule-of-three 95% upper bound={r3_bound:.4f})"

    return {
        "n": n,
        "failures": failures,
        "min_pilot_n": min_pilot_n,
        "min_confirmatory_n": min_confirmatory_n,
        "rule_of_three_upper_bound": round(r3_bound, 6),
        "requested_claim_type": req_claim,
        "claim_grade": claim_grade,
        "confirmatory_allowed": confirmatory_allowed,
        "relabelled_to_descriptive": relabelled,
        "undersized_n": undersized,
        "reason": reason,
    }


# ---------------------------------------------------------------------------
# Normalization & Shared Metric Helpers
# ---------------------------------------------------------------------------

def infer_experiment_id(row: dict[str, Any], default: str = "unknown") -> str:
    """Resolve canonical experiment ID from explicit field or row structure."""
    raw = str(_first(row, "experiment", "experiment_id", "ExperimentID") or "").strip().lower()
    aliases = {
        "sub_exp_a": "sub_exp_a",
        "sub-exp-a": "sub_exp_a",
        "t09_a": "sub_exp_a",
        "sub_exp_b": "sub_exp_b",
        "sub-exp-b": "sub_exp_b",
        "t09_b": "sub_exp_b",
        "topology_matrix": "topology_matrix",
        "topology": "topology_matrix",
        "t1_t4": "topology_matrix",
        "e_t04_1": "e_t04_1",
        "e-t04-1": "e_t04_1",
        "et04_1": "e_t04_1",
    }
    if raw in aliases:
        return aliases[raw]
    if _first(row, "turn_cap", "TurnCap", "verifier_rotation", "VerifierRotation") is not None:
        return "sub_exp_b"
    if _first(row, "style", "variant", "pinning_arm") is not None:
        return "sub_exp_a"
    if _first(row, "topology", "Topology") is not None and isinstance(_first(row, "topology", "Topology"), str):
        return "topology_matrix"
    arm_str = str(_first(row, "arm", "Arm") or "").strip().upper()
    if arm_str in ("A0", "A1", "A2") or _first(
        row, "coordinator_mid_run_actions", "CoordinatorMidRunActions",
        "total_surgery_actions", "TotalSurgeryActions", "graph_difficulty_prior",
    ) is not None:
        return "e_t04_1"
    return default


def _normalize_style(raw: Any) -> str:
    s = str(raw or "").strip().lower().replace("_", "-")
    if s in ("s2-full", "s2 full", "s2full"):
        return "S2-Full"
    if s in ("s2-stripped", "s2 stripped", "s2stripped"):
        return "S2-Stripped"
    if s in ("style #3", "style#3", "style-3", "style3", "exec"):
        return "Style #3"
    return str(raw or "unknown").strip()


def _normalize_pinning_arm(row: dict[str, Any]) -> str:
    raw = str(_first(row, "pinning_arm", "arm", "Arm") or "").strip().lower()
    if raw in ("pinned", "unpinned"):
        return raw
    strict_pin = _as_bool(_first(row, "strict_model_pin", "explicit_model_pin"), default=None)
    if strict_pin is True:
        return "pinned"
    if strict_pin is False:
        return "unpinned"
    return raw or "unspecified"


def _normalize_topology_id(raw: Any) -> str:
    s = str(raw or "").strip().upper()
    aliases = {
        "T1": "T1",
        "FLAT_WIDE": "T1",
        "FLAT WIDE": "T1",
        "T2": "T2",
        "2-LEVEL FRACTAL": "T2",
        "2_LEVEL_FRACTAL": "T2",
        "FRACTAL": "T2",
        "T3": "T3",
        "COMPACTOR-REDUCER FAN-IN": "T3",
        "COMPACTOR_REDUCER_FAN_IN": "T3",
        "COMPACTOR": "T3",
        "T4": "T4",
        "GENERIC MONOLITH": "T4",
        "GENERIC_MONOLITH": "T4",
        "MONOLITH": "T4",
    }
    return aliases.get(s, s or "UNKNOWN")


def _normalize_e_t04_1_arm(raw: Any) -> str:
    s = str(raw or "").strip().upper()
    aliases = {
        "A0": "A0",
        "CONTROL": "A0",
        "A0_CONTROL": "A0",
        "A1": "A1",
        "DDP": "A1",
        "A1_DDP": "A1",
        "A2": "A2",
        "DDP_DAG_REFLEX": "A2",
        "DDP+DAG_REFLEX": "A2",
        "A2_DDP_DAG_REFLEX": "A2",
    }
    return aliases.get(s, s or "UNKNOWN")


def _extract_outcome_flags(row: dict[str, Any]) -> tuple[bool | None, bool | None]:
    accepted = _as_bool(_first(row, "accepted", "Accepted"), default=None)
    gen1 = _as_bool(_first(row, "gen1_accepted", "Gen1Accepted"), default=None)
    status = str(_first(row, "outcome_status", "OutcomeStatus", "status", "Status") or "").strip().lower()
    gen = _as_int(_first(row, "generation", "Generation"), default=0)
    if accepted is None and status in ("accepted", "accept", "completed", "passed"):
        accepted = True
    elif accepted is None and status in ("rejected", "reject", "incomplete", "failed"):
        accepted = False
    if gen1 is None and accepted is not None and gen > 0:
        gen1 = bool(accepted and gen == 1)
    return accepted, gen1


def _extract_duration_ms(row: dict[str, Any]) -> float | None:
    dur = _as_float(_first(row, "duration_ms", "DurationMs", "wall_clock_ms", "WallClockMs"), default=None)
    if dur is not None:
        return dur
    dur_s = _as_float(_first(row, "duration_s", "duration_seconds"), default=None)
    if dur_s is not None:
        return dur_s * 1000.0
    return _as_float(_first(row, "p95_duration_ms", "P95DurationMs"), default=None)


def _summarize_trial_metrics(rows: list[dict[str, Any]]) -> dict[str, Any]:
    inputs: list[float] = []
    cache_reads: list[float] = []
    outputs: list[float] = []
    totals: list[float] = []
    prefills: list[float] = []
    costs: list[float] = []
    durations: list[float] = []
    accepts: list[bool] = []
    gen1_accepts: list[bool] = []
    failures = 0

    for r in rows:
        in_tok = float(_as_int(_first(r, "input_tokens", "InputTokens"), default=0))
        cr_tok = float(_as_int(_first(r, "cache_read_tokens", "CacheReadTokens", "cache_read_input_tokens"), default=0))
        out_tok = float(_as_int(_first(r, "output_tokens", "OutputTokens"), default=0))
        tot_raw = _first(r, "total_tokens", "TotalTokens")
        tot_tok = float(_as_int(tot_raw, default=0)) if tot_raw is not None else (in_tok + cr_tok + out_tok)
        prefill_raw = _first(r, "turn1_prefill_tokens", "Turn1PrefillTokens")
        prefill_tok = float(_as_int(prefill_raw, default=0)) if prefill_raw is not None else in_tok

        inputs.append(in_tok)
        cache_reads.append(cr_tok)
        outputs.append(out_tok)
        totals.append(tot_tok)
        prefills.append(prefill_tok)

        cost = _as_float(_first(r, "cost_usd", "cost_estimate_usd", "CostEstimateUSD"), default=None)
        if cost is not None:
            costs.append(cost)
        dur = _extract_duration_ms(r)
        if dur is not None:
            durations.append(dur)

        acc, gen1 = _extract_outcome_flags(r)
        if acc is not None:
            accepts.append(acc)
            if not acc:
                failures += 1
        if gen1 is not None:
            gen1_accepts.append(gen1)

    denom_kv = sum(inputs) + sum(cache_reads)
    cache_hit_ratio = (sum(cache_reads) / denom_kv) if denom_kv > 0 else None

    return {
        "n": len(rows),
        "failures": failures,
        "mean_input_tokens": round(_safe_mean(inputs), 2),
        "mean_cache_read_tokens": round(_safe_mean(cache_reads), 2),
        "mean_output_tokens": round(_safe_mean(outputs), 2),
        "mean_total_tokens": round(_safe_mean(totals), 2),
        "mean_turn1_prefill_tokens": round(_safe_mean(prefills), 2),
        "cache_hit_ratio": _round_opt(cache_hit_ratio, 4),
        "mean_cost_usd": _round_opt(_safe_mean(costs), 6) if costs else None,
        "total_cost_usd": _round_opt(sum(costs), 6) if costs else None,
        "p50_duration_ms": _round_opt(percentile(durations, 0.50), 2) if durations else None,
        "p95_duration_ms": _round_opt(percentile(durations, 0.95), 2) if durations else None,
        "accept_rate_pct": _round_opt(100.0 * sum(1 for a in accepts if a) / len(accepts), 2) if accepts else None,
        "gen1_accept_rate_pct": _round_opt(100.0 * sum(1 for g in gen1_accepts if g) / len(gen1_accepts), 2) if gen1_accepts else None,
    }


def _filter_rows_for_transport_and_quota(
    rows: list[dict[str, Any]],
    requires_local_tokens: bool,
    rejected_window_ids: set[str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    valid: list[dict[str, Any]] = []
    transport_rejects: list[dict[str, Any]] = []
    quota_excluded: list[dict[str, Any]] = []

    for idx, row in enumerate(rows):
        wid = str(_first(row, "window_id", "WindowID", "swarm_id", "SwarmID") or "")
        if wid and wid in rejected_window_ids:
            quota_excluded.append({"row_id": _row_id(row, idx), "window_id": wid, "reason": "G-QUOTA: rejected quota window"})
            continue
        ok_t, reason_t = evaluate_g_transport_row(row, requires_local_tokens=requires_local_tokens)
        if not ok_t:
            transport_rejects.append({
                "row_id": _row_id(row, idx),
                "experiment": infer_experiment_id(row),
                "transport": _first(row, "transport", "Transport"),
                "input_tokens": _as_int(_first(row, "input_tokens", "InputTokens"), default=0),
                "cache_read_tokens": _as_int(_first(row, "cache_read_tokens", "CacheReadTokens", "cache_read_input_tokens"), default=0),
                "reason": reason_t,
            })
            continue
        valid.append(row)

    return valid, transport_rejects, quota_excluded


# ---------------------------------------------------------------------------
# Sub-Experiment A: S2-Full vs S2-Stripped vs Style #3 x Pinned/Unpinned x ReadOnly
# ---------------------------------------------------------------------------

def grade_sub_exp_a(
    rows: list[dict[str, Any]],
    spec: dict[str, Any],
    rejected_window_ids: set[str] | None = None,
    requires_local_tokens: bool | None = None,
    requested_claim_type: str = "descriptive",
    min_confirmatory_n: int = 30,
) -> dict[str, Any]:
    """Grade Sub-Exp A isolating manifest prefill and ReadOnly=true 4x tier caps."""
    exp_spec = spec.get("experiments", {}).get("sub_exp_a", {})
    req_local = bool(exp_spec.get("requires_local_tokens", True)) if requires_local_tokens is None else requires_local_tokens
    conf_n = int(exp_spec.get("min_confirmatory_n", min_confirmatory_n))

    isolated_rows, isolation_summary = enforce_category_isolation(rows)
    valid, transport_rejects, quota_excluded = _filter_rows_for_transport_and_quota(
        isolated_rows, requires_local_tokens=req_local, rejected_window_ids=rejected_window_ids or set()
    )

    by_cohort_cell: dict[tuple[str, str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
    tier_cap_violations: list[dict[str, Any]] = []

    for idx, row in enumerate(valid):
        cat = str(_first(row, "category", "Category", "experiment_category") or "uncategorized").strip().lower()
        cp = str(_first(row, "checkpoint_group", "CheckpointGroup") or "default").strip().lower()
        style = _normalize_style(_first(row, "style", "variant", "Variant"))
        arm = _normalize_pinning_arm(row)
        ro = _as_bool(_first(row, "read_only", "ReadOnly"), default=False)
        ro_label = "readonly_true" if ro else "readonly_false"
        by_cohort_cell[(cat, cp, arm, ro_label, style)].append(row)

        if arm == "unpinned" and ro and style != "Style #3":
            rank = _as_int(_first(row, "cost_rank", "model_rank", "CostRank"), default=0)
            tier = str(_first(row, "cost_tier", "CostTier") or "").strip().lower()
            if rank > 2 or tier in ("complex", "critical"):
                tier_cap_violations.append({
                    "row_id": _row_id(row, idx),
                    "style": style,
                    "arm": arm,
                    "read_only": True,
                    "cost_rank": rank,
                    "cost_tier": tier,
                    "reason": "unpinned ReadOnly=true exceeded max rank 2 (4x tier cap violation)",
                })

    cells: list[dict[str, Any]] = []
    cell_map: dict[tuple[str, str, str, str, str], dict[str, Any]] = {}
    power_arms: list[dict[str, Any]] = []

    for key in sorted(by_cohort_cell):
        cat, cp, arm, ro_label, style = key
        metrics = _summarize_trial_metrics(by_cohort_cell[key])
        power = evaluate_g_power(
            n=metrics["n"],
            failures=metrics["failures"],
            requested_claim_type=requested_claim_type,
            min_confirmatory_n=conf_n,
        )
        power_arms.append({"experiment": "sub_exp_a", "arm": f"{cat}/{cp}/{arm}/{ro_label}/{style}", **power})
        entry = {
            "category": cat,
            "checkpoint_group": cp,
            "pinning_arm": arm,
            "read_only": ro_label == "readonly_true",
            "style": style,
            **metrics,
            "g_power": power,
        }
        cells.append(entry)
        cell_map[key] = entry

    # Compute style comparisons within each isolated (cat, cp, arm, ro_label) slice.
    style_comparisons: list[dict[str, Any]] = []
    slices_seen = sorted({(k[0], k[1], k[2], k[3]) for k in cell_map})
    for cat, cp, arm, ro_label in slices_seen:
        base = cell_map.get((cat, cp, arm, ro_label, "S2-Full"))
        if not base:
            continue
        for alt_style in ("S2-Stripped", "Style #3"):
            alt = cell_map.get((cat, cp, arm, ro_label, alt_style))
            if not alt:
                continue
            prefill_saved = None
            if base["mean_turn1_prefill_tokens"] > 0:
                prefill_saved = round(
                    100.0 * (base["mean_turn1_prefill_tokens"] - alt["mean_turn1_prefill_tokens"])
                    / base["mean_turn1_prefill_tokens"],
                    2,
                )
            cost_saved = None
            if base["mean_cost_usd"] is not None and base["mean_cost_usd"] > 0 and alt["mean_cost_usd"] is not None:
                cost_saved = round(100.0 * (base["mean_cost_usd"] - alt["mean_cost_usd"]) / base["mean_cost_usd"], 2)
            style_comparisons.append({
                "category": cat,
                "checkpoint_group": cp,
                "pinning_arm": arm,
                "read_only": ro_label == "readonly_true",
                "baseline_style": "S2-Full",
                "treatment_style": alt_style,
                "turn1_prefill_reduction_pct": prefill_saved,
                "cost_saved_pct": cost_saved,
                "claim_grade": (
                    "confirmatory"
                    if base["g_power"]["confirmatory_allowed"] and alt["g_power"]["confirmatory_allowed"]
                    else "descriptive"
                ),
            })

    # Compute ReadOnly=true 4x tier-cap isolation contrast (unpinned vs pinned).
    readonly_isolations: list[dict[str, Any]] = []
    iso_slices = sorted({(k[0], k[1], k[4]) for k in cell_map})
    for cat, cp, style in iso_slices:
        unp_ro = cell_map.get((cat, cp, "unpinned", "readonly_true", style))
        unp_rw = cell_map.get((cat, cp, "unpinned", "readonly_false", style))
        pin_ro = cell_map.get((cat, cp, "pinned", "readonly_true", style))
        pin_rw = cell_map.get((cat, cp, "pinned", "readonly_false", style))
        if unp_ro and unp_rw:
            unp_ratio = (
                round(unp_rw["mean_cost_usd"] / unp_ro["mean_cost_usd"], 4)
                if (unp_ro["mean_cost_usd"] and unp_rw["mean_cost_usd"] and unp_ro["mean_cost_usd"] > 0)
                else None
            )
            pin_ratio = (
                round(pin_rw["mean_cost_usd"] / pin_ro["mean_cost_usd"], 4)
                if (pin_ro and pin_rw and pin_ro["mean_cost_usd"] and pin_rw["mean_cost_usd"] and pin_ro["mean_cost_usd"] > 0)
                else None
            )
            readonly_isolations.append({
                "category": cat,
                "checkpoint_group": cp,
                "style": style,
                "unpinned_rw_to_ro_cost_ratio": unp_ratio,
                "pinned_rw_to_ro_cost_ratio": pin_ratio,
                "tier_cap_multiplier": exp_spec.get("readonly_isolation", {}).get("tier_cap_multiplier", 4),
            })

    return {
        "experiment_id": "sub_exp_a",
        "requires_local_tokens": req_local,
        "total_input_rows": len(rows),
        "valid_rows": len(valid),
        "g_isolation": isolation_summary,
        "g_transport_rejections": transport_rejects,
        "g_quota_excluded": quota_excluded,
        "tier_cap_violations": tier_cap_violations,
        "cells": cells,
        "style_comparisons": style_comparisons,
        "readonly_tier_cap_isolation": readonly_isolations,
        "power_assessments": power_arms,
    }


# ---------------------------------------------------------------------------
# Sub-Experiment B: Turn-Cap x VerifierRotation Local-Only KV/Cost Scaling
# ---------------------------------------------------------------------------

def _compute_quadratic_growth_summary(
    grouped_by_t: dict[int, dict[str, Any]],
    superlinear_exp: float = 1.25,
    quadratic_exp: float = 1.75,
) -> list[dict[str, Any]]:
    turn_caps = sorted(grouped_by_t)
    if len(turn_caps) < 2:
        return []

    pairs: list[tuple[int, int]] = [(turn_caps[i], turn_caps[i + 1]) for i in range(len(turn_caps) - 1)]
    if len(turn_caps) > 2:
        pairs.append((turn_caps[0], turn_caps[-1]))

    summaries: list[dict[str, Any]] = []
    for t_lo, t_hi in pairs:
        if t_lo <= 0 or t_hi <= t_lo:
            continue
        m_lo = grouped_by_t[t_lo]
        m_hi = grouped_by_t[t_hi]
        turn_ratio = t_hi / t_lo
        expected_linear = turn_ratio
        expected_quadratic = turn_ratio ** 2

        tok_lo = m_lo["mean_total_tokens"]
        tok_hi = m_hi["mean_total_tokens"]
        obs_tok_ratio = (tok_hi / tok_lo) if tok_lo > 0 else None
        quad_growth_ratio = (obs_tok_ratio / expected_quadratic) if obs_tok_ratio is not None else None
        linear_growth_ratio = (obs_tok_ratio / expected_linear) if obs_tok_ratio is not None else None
        empirical_exp = (
            math.log(obs_tok_ratio) / math.log(turn_ratio)
            if (obs_tok_ratio is not None and obs_tok_ratio > 0 and turn_ratio > 1)
            else None
        )

        in_lo = m_lo["mean_input_tokens"]
        in_hi = m_hi["mean_input_tokens"]
        obs_in_ratio = (in_hi / in_lo) if in_lo > 0 else None
        in_quad_ratio = (obs_in_ratio / expected_quadratic) if obs_in_ratio is not None else None

        c_lo = m_lo["mean_cost_usd"]
        c_hi = m_hi["mean_cost_usd"]
        obs_cost_ratio = (c_hi / c_lo) if (c_lo is not None and c_lo > 0 and c_hi is not None) else None
        cost_quad_ratio = (obs_cost_ratio / expected_quadratic) if obs_cost_ratio is not None else None

        regime = "insufficient_signal"
        if empirical_exp is not None:
            if empirical_exp >= quadratic_exp:
                regime = "quadratic_or_superquadratic"
            elif empirical_exp >= superlinear_exp:
                regime = "superlinear"
            else:
                regime = "linear_or_sublinear"

        summaries.append({
            "t_from": t_lo,
            "t_to": t_hi,
            "turn_ratio": round(turn_ratio, 4),
            "expected_linear_ratio": round(expected_linear, 4),
            "expected_quadratic_ratio": round(expected_quadratic, 4),
            "observed_token_ratio": _round_opt(obs_tok_ratio, 4),
            "linear_growth_ratio": _round_opt(linear_growth_ratio, 4),
            "quadratic_growth_ratio": _round_opt(quad_growth_ratio, 4),
            "observed_input_token_ratio": _round_opt(obs_in_ratio, 4),
            "input_quadratic_growth_ratio": _round_opt(in_quad_ratio, 4),
            "observed_cost_ratio": _round_opt(obs_cost_ratio, 4),
            "cost_quadratic_growth_ratio": _round_opt(cost_quad_ratio, 4),
            "empirical_scaling_exponent": _round_opt(empirical_exp, 4),
            "scaling_regime": regime,
        })
    return summaries


def grade_sub_exp_b(
    rows: list[dict[str, Any]],
    spec: dict[str, Any],
    rejected_window_ids: set[str] | None = None,
    requires_local_tokens: bool | None = None,
    requested_claim_type: str = "descriptive",
    min_confirmatory_n: int = 30,
) -> dict[str, Any]:
    """Grade Sub-Exp B (local-only token breakdown, WTU thresholds, quadratic growth)."""
    exp_spec = spec.get("experiments", {}).get("sub_exp_b", {})
    # Sub-Exp B ALWAYS enforces requires_local_tokens=true per spec unless explicitly overridden for testing.
    req_local = True if requires_local_tokens is None else requires_local_tokens
    if exp_spec.get("requires_local_tokens", True):
        req_local = True
    conf_n = int(exp_spec.get("min_confirmatory_n", min_confirmatory_n))
    wtu_thresholds = [int(t) for t in exp_spec.get("wtu_thresholds", [48000, 64000, 80000])]

    valid, transport_rejects, quota_excluded = _filter_rows_for_transport_and_quota(
        rows, requires_local_tokens=req_local, rejected_window_ids=rejected_window_ids or set()
    )

    by_cell: dict[tuple[int, int], list[dict[str, Any]]] = defaultdict(list)
    by_vr_t: dict[int, dict[int, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    by_t_overall: dict[int, list[dict[str, Any]]] = defaultdict(list)

    for row in valid:
        t_cap = _as_int(_first(row, "turn_cap", "TurnCap", "T"), default=0)
        vr = _as_int(_first(row, "verifier_rotation", "VerifierRotation", "VR"), default=0)
        by_cell[(t_cap, vr)].append(row)
        by_vr_t[vr][t_cap].append(row)
        by_t_overall[t_cap].append(row)

    cells: list[dict[str, Any]] = []
    power_arms: list[dict[str, Any]] = []
    for t_cap, vr in sorted(by_cell):
        cell_rows = by_cell[(t_cap, vr)]
        metrics = _summarize_trial_metrics(cell_rows)
        power = evaluate_g_power(
            n=metrics["n"],
            failures=metrics["failures"],
            requested_claim_type=requested_claim_type,
            min_confirmatory_n=conf_n,
        )
        power_arms.append({"experiment": "sub_exp_b", "arm": f"T{t_cap}_VR{vr}", **power})

        wtu_exceedances: dict[str, dict[str, Any]] = {}
        ctx_values = []
        for r in cell_rows:
            ctx = _first(r, "est_ctx_tokens", "EstCtxTokens", "peak_ctx_tokens", "ctx_tokens")
            if ctx is None:
                in_t = _as_int(_first(r, "input_tokens", "InputTokens"), default=0)
                cr_t = _as_int(_first(r, "cache_read_tokens", "CacheReadTokens", "cache_read_input_tokens"), default=0)
                ctx_values.append(in_t + cr_t)
            else:
                ctx_values.append(_as_int(ctx, default=0))
        for thresh in wtu_thresholds:
            cnt = sum(1 for v in ctx_values if v >= thresh)
            wtu_exceedances[str(thresh)] = {
                "count": cnt,
                "pct": round(100.0 * cnt / len(ctx_values), 2) if ctx_values else 0.0,
            }

        cells.append({
            "cell_id": f"T{t_cap}_VR{vr}",
            "turn_cap": t_cap,
            "verifier_rotation": vr,
            **metrics,
            "wtu_threshold_exceedances": wtu_exceedances,
            "g_power": power,
        })

    q_cfg = exp_spec.get("quadratic_growth", {})
    sup_exp = float(q_cfg.get("superlinear_exponent_threshold", 1.25))
    quad_exp = float(q_cfg.get("quadratic_exponent_threshold", 1.75))

    overall_metrics_by_t = {t: _summarize_trial_metrics(rlist) for t, rlist in by_t_overall.items() if t > 0}
    by_vr_growth: dict[str, list[dict[str, Any]]] = {}
    for vr in sorted(by_vr_t):
        vr_metrics = {t: _summarize_trial_metrics(rlist) for t, rlist in by_vr_t[vr].items() if t > 0}
        growth = _compute_quadratic_growth_summary(vr_metrics, superlinear_exp=sup_exp, quadratic_exp=quad_exp)
        if growth:
            by_vr_growth[str(vr)] = growth

    return {
        "experiment_id": "sub_exp_b",
        "requires_local_tokens": req_local,
        "remote_comlink_rejection_note": exp_spec.get("remote_comlink_rejection_note", ""),
        "wtu_thresholds": wtu_thresholds,
        "total_input_rows": len(rows),
        "valid_local_rows": len(valid),
        "rejected_remote_or_uncached_rows": len(transport_rejects),
        "g_transport_rejections": transport_rejects,
        "g_quota_excluded": quota_excluded,
        "cells": cells,
        "quadratic_growth_summary": {
            "overall": _compute_quadratic_growth_summary(overall_metrics_by_t, superlinear_exp=sup_exp, quadratic_exp=quad_exp),
            "by_verifier_rotation": by_vr_growth,
        },
        "power_assessments": power_arms,
    }


# ---------------------------------------------------------------------------
# Topology Matrix: T1-T4
# ---------------------------------------------------------------------------

def grade_topology_matrix(
    rows: list[dict[str, Any]],
    spec: dict[str, Any],
    rejected_window_ids: set[str] | None = None,
    requires_local_tokens: bool = False,
    requested_claim_type: str = "descriptive",
    min_confirmatory_n: int = 30,
) -> dict[str, Any]:
    """Grade T1 (Flat Wide), T2 (2-Level Fractal), T3 (Compactor-Reducer), T4 (Monolith)."""
    exp_spec = spec.get("experiments", {}).get("topology_matrix", {})
    topo_specs = exp_spec.get("topologies", {})
    conf_n = int(exp_spec.get("min_confirmatory_n", min_confirmatory_n))

    valid, transport_rejects, quota_excluded = _filter_rows_for_transport_and_quota(
        rows, requires_local_tokens=requires_local_tokens, rejected_window_ids=rejected_window_ids or set()
    )

    by_topo: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in valid:
        tid = _normalize_topology_id(_first(row, "topology", "Topology", "topology_id"))
        by_topo[tid].append(row)

    t1_cap = int(topo_specs.get("T1", {}).get("sidecar_concurrency_cap", 6))
    t1_worst = int(topo_specs.get("T1", {}).get("worst_case_concurrency", 18))

    topo_results: dict[str, Any] = {}
    power_arms: list[dict[str, Any]] = []
    shard_violations: list[dict[str, Any]] = []

    for tid in ("T1", "T2", "T3", "T4"):
        t_rows = by_topo.get(tid, [])
        if not t_rows:
            continue
        metrics = _summarize_trial_metrics(t_rows)
        power = evaluate_g_power(
            n=metrics["n"],
            failures=metrics["failures"],
            requested_claim_type=requested_claim_type,
            min_confirmatory_n=conf_n,
        )
        power_arms.append({"experiment": "topology_matrix", "arm": tid, **power})
        tspec = topo_specs.get(tid, {})
        entry: dict[str, Any] = {
            "topology_id": tid,
            "name": tspec.get("name", tid),
            "sidecar_shard_required": bool(tspec.get("sidecar_shard_required", False)),
            **metrics,
            "g_power": power,
        }
        if tid == "T1":
            entry["worst_case_concurrency"] = t1_worst
            entry["sidecar_concurrency_cap"] = t1_cap
            for idx, r in enumerate(t_rows):
                conc = _as_int(_first(r, "worst_case_concurrency", "concurrency", "max_concurrency", "worker_count", "max_width"), default=0)
                sharded = _as_bool(_first(r, "sidecar_sharded", "sidecar_shard_enabled"), default=None)
                if conc > t1_cap and sharded is False:
                    shard_violations.append({
                        "row_id": _row_id(r, idx),
                        "topology": "T1",
                        "concurrency": conc,
                        "sidecar_concurrency_cap": t1_cap,
                        "reason": f"T1 Flat Wide concurrency={conc} > {t1_cap} without sidecar sharding",
                    })
        topo_results[tid] = entry

    t4_base = topo_results.get("T4")
    if t4_base:
        for tid, entry in topo_results.items():
            if tid == "T4":
                continue
            deltas: dict[str, Any] = {}
            if t4_base["p95_duration_ms"] and entry["p95_duration_ms"] is not None:
                deltas["p95_duration_delta_pct"] = round(
                    100.0 * (entry["p95_duration_ms"] - t4_base["p95_duration_ms"]) / t4_base["p95_duration_ms"], 2
                )
            if t4_base["mean_cost_usd"] and entry["mean_cost_usd"] is not None:
                deltas["cost_saved_pct"] = round(
                    100.0 * (t4_base["mean_cost_usd"] - entry["mean_cost_usd"]) / t4_base["mean_cost_usd"], 2
                )
            if t4_base["accept_rate_pct"] is not None and entry["accept_rate_pct"] is not None:
                deltas["accept_delta_pp"] = round(entry["accept_rate_pct"] - t4_base["accept_rate_pct"], 2)
            entry["vs_T4_monolith"] = deltas

    return {
        "experiment_id": "topology_matrix",
        "total_input_rows": len(rows),
        "valid_rows": len(valid),
        "g_transport_rejections": transport_rejects,
        "g_quota_excluded": quota_excluded,
        "t1_sidecar_shard_violations": shard_violations,
        "topologies": topo_results,
        "power_assessments": power_arms,
    }


# ---------------------------------------------------------------------------
# E-t04-1: Closed-Loop DDP + DAG Surgery & dag_reflex >= 0.70
# ---------------------------------------------------------------------------

def _extract_swarm_topology_counts(row: dict[str, Any]) -> tuple[int, int, int]:
    topo = row.get("topology") if isinstance(row.get("topology"), dict) else {}
    init_nodes = _as_int(
        _first(row, "initial_nodes", "InitialNodes")
        if _first(row, "initial_nodes", "InitialNodes") is not None
        else topo.get("initial_nodes"),
        default=0,
    )
    coord_mid = _as_int(
        _first(row, "coordinator_mid_run_actions", "CoordinatorMidRunActions")
        if _first(row, "coordinator_mid_run_actions", "CoordinatorMidRunActions") is not None
        else topo.get("coordinator_mid_run_actions"),
        default=0,
    )
    surgery = _as_int(
        _first(row, "total_surgery_actions", "TotalSurgeryActions")
        if _first(row, "total_surgery_actions", "TotalSurgeryActions") is not None
        else topo.get("total_surgery_actions"),
        default=0,
    )
    return init_nodes, coord_mid, surgery


def _extract_dag_reflex_stats(
    arm: str,
    arm_rows: list[dict[str, Any]],
    observations: list[dict[str, Any]],
) -> dict[str, Any]:
    latencies_ms: list[float] = []
    total_obs = 0
    error_obs = 0
    arm_swarm_ids = {str(_first(r, "swarm_id", "SwarmID") or "") for r in arm_rows} - {""}

    for obs in observations:
        hook = str(_first(obs, "hook", "Hook") or "").strip().lower()
        if hook and hook != "dag_reflex":
            continue
        obs_arm = _normalize_e_t04_1_arm(_first(obs, "arm", "Arm"))
        obs_sid = str(_first(obs, "swarm_id", "SwarmID") or "")
        if obs_arm != arm and (not obs_sid or obs_sid not in arm_swarm_ids):
            continue
        total_obs += 1
        err_txt = str(_first(obs, "error_text", "ErrorText", "error") or "").strip()
        is_err = _as_bool(_first(obs, "is_error"), default=None)
        if err_txt or is_err is True:
            error_obs += 1
        lat = _as_float(_first(obs, "latency_ms", "LatencyMs"), default=None)
        if lat is None:
            lat_s = _as_float(_first(obs, "latency_s", "latency_seconds"), default=None)
            if lat_s is not None:
                lat = lat_s * 1000.0
        if lat is not None:
            latencies_ms.append(lat)

    # Also inspect arm/swarm-level fields when observations aren't passed individually.
    explicit_error_rates: list[float] = []
    explicit_p95s_ms: list[float] = []
    min_confs: list[float] = []

    for r in arm_rows:
        calls = _as_int(_first(r, "dag_reflex_calls", "dag_reflex_total"), default=0)
        errs = _as_int(_first(r, "dag_reflex_errors"), default=0)
        if calls > 0:
            total_obs += calls
            error_obs += errs
        er = _as_float(_first(r, "dag_reflex_error_rate"), default=None)
        if er is not None:
            explicit_error_rates.append(er)
        p95_ms = _as_float(_first(r, "dag_reflex_p95_ms"), default=None)
        if p95_ms is None:
            p95_s = _as_float(_first(r, "dag_reflex_p95_s"), default=None)
            if p95_s is not None:
                p95_ms = p95_s * 1000.0
        if p95_ms is not None:
            explicit_p95s_ms.append(p95_ms)
        lats = _first(r, "dag_reflex_latencies_ms")
        if isinstance(lats, list):
            for lv in lats:
                f = _as_float(lv, default=None)
                if f is not None:
                    latencies_ms.append(f)
        mc = _as_float(_first(r, "dag_reflex_min_conf"), default=None)
        if mc is not None:
            min_confs.append(mc)

    error_rate: float | None = None
    if total_obs > 0:
        error_rate = error_obs / total_obs
    elif explicit_error_rates:
        error_rate = max(explicit_error_rates)

    p95_ms: float | None = None
    if latencies_ms:
        p95_ms = percentile(latencies_ms, 0.95)
    elif explicit_p95s_ms:
        p95_ms = max(explicit_p95s_ms)

    return {
        "observations": total_obs,
        "errors": error_obs,
        "error_rate": _round_opt(error_rate, 4),
        "p95_ms": _round_opt(p95_ms, 2),
        "min_conf_observed": min(min_confs) if min_confs else None,
    }


def _extract_ddp_non_zero_prior_rate(arm_rows: list[dict[str, Any]]) -> float | None:
    if not arm_rows:
        return None
    total_tasks = 0
    non_zero_tasks = 0
    explicit_rates: list[float] = []

    for r in arm_rows:
        t_cnt = _as_int(_first(r, "total_tasks", "task_count"), default=0)
        nz_cnt = _as_int(_first(r, "non_zero_prior_tasks", "nonzero_prior_tasks"), default=0)
        if t_cnt > 0:
            total_tasks += t_cnt
            non_zero_tasks += nz_cnt
            continue
        rate = _as_float(_first(r, "non_zero_prior_rate", "ddp_non_zero_prior_rate"), default=None)
        if rate is not None:
            explicit_rates.append(rate)
            continue
        pct = _as_float(_first(r, "non_zero_prior_pct", "ddp_non_zero_prior_pct"), default=None)
        if pct is not None:
            explicit_rates.append(pct / 100.0)
            continue
        priors = _first(r, "task_priors", "graph_difficulty_priors")
        if isinstance(priors, list) and priors:
            total_tasks += len(priors)
            non_zero_tasks += sum(1 for p in priors if _as_int(p, default=0) != 0)
            continue
        prior = _first(r, "graph_difficulty_prior", "GraphDifficultyPrior", "ddp_prior")
        if prior is not None:
            total_tasks += 1
            if _as_int(prior, default=0) != 0:
                non_zero_tasks += 1

    if total_tasks > 0:
        return non_zero_tasks / total_tasks
    if explicit_rates:
        return _safe_mean(explicit_rates)
    return 0.0


def grade_e_t04_1(
    rows: list[dict[str, Any]],
    spec: dict[str, Any],
    observations: list[dict[str, Any]] | None = None,
    rejected_window_ids: set[str] | None = None,
    requested_claim_type: str = "descriptive",
    min_confirmatory_n: int = 30,
) -> dict[str, Any]:
    """Evaluate E-t04-1 (A0 control, A1 DDP, A2 DDP + dag_reflex>=0.70) kill/keep/toss gates."""
    exp_spec = spec.get("experiments", {}).get("e_t04_1", {})
    kill_cfg = exp_spec.get("kill_gates", {})
    promo_cfg = exp_spec.get("promotion_gates", {})

    churn_cfg = kill_cfg.get("swarm_churn", {})
    coord_mult = int(churn_cfg.get("coordinator_mid_run_actions_gt_multiplier", 2))
    surg_mult = int(churn_cfg.get("total_surgery_actions_gt_multiplier", 1))
    min_churn_swarms = int(churn_cfg.get("min_violating_swarms", 2))

    max_p95_rel_inc = float(kill_cfg.get("p95_duration", {}).get("max_relative_increase", 0.25))
    dr_cfg = kill_cfg.get("dag_reflex", {})
    dr_min_conf = float(dr_cfg.get("min_confidence", 0.70))
    dr_max_err = float(dr_cfg.get("max_error_rate", 0.25))
    dr_max_p95_ms = float(dr_cfg.get("max_p95_ms", float(dr_cfg.get("max_p95_seconds", 5.0)) * 1000.0))

    ddp_cfg = kill_cfg.get("ddp_non_zero_prior", {})
    min_nz_prior = float(ddp_cfg.get("min_non_zero_prior_rate", 0.15))
    ddp_arms = set(ddp_cfg.get("applies_to_arms", ["A1", "A2"]))

    min_op_n = int(promo_cfg.get("min_operational_swarms_per_arm", 3))
    max_drop_keep = float(promo_cfg.get("max_accept_drop_pp_for_keep", 2.0))
    max_drop_toss = float(promo_cfg.get("max_accept_drop_pp_for_toss", 10.0))
    conf_n = int(exp_spec.get("min_confirmatory_n", min_confirmatory_n))

    valid, _, quota_excluded = _filter_rows_for_transport_and_quota(
        rows, requires_local_tokens=False, rejected_window_ids=rejected_window_ids or set()
    )

    by_arm: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in valid:
        arm = _normalize_e_t04_1_arm(_first(row, "arm", "Arm"))
        by_arm[arm].append(row)

    obs_list = observations or []
    arm_summaries: dict[str, dict[str, Any]] = {}
    power_arms: list[dict[str, Any]] = []

    # First pass: compute descriptive metrics & structural gates per arm.
    for arm in ("A0", "A1", "A2"):
        arm_rows = by_arm.get(arm, [])
        metrics = _summarize_trial_metrics(arm_rows)
        churn_violations: list[dict[str, Any]] = []
        for idx, r in enumerate(arm_rows):
            init_nodes, coord_mid, surgery = _extract_swarm_topology_counts(r)
            coord_breach = coord_mid > coord_mult * init_nodes
            surg_breach = surgery > surg_mult * init_nodes
            if coord_breach or surg_breach:
                churn_violations.append({
                    "swarm_id": _row_id(r, idx),
                    "initial_nodes": init_nodes,
                    "coordinator_mid_run_actions": coord_mid,
                    "total_surgery_actions": surgery,
                    "coordinator_breach": coord_breach,
                    "surgery_breach": surg_breach,
                })

        dr_stats = _extract_dag_reflex_stats(arm, arm_rows, obs_list)
        nz_prior_rate = _extract_ddp_non_zero_prior_rate(arm_rows) if arm in ddp_arms else None
        power = evaluate_g_power(
            n=metrics["n"],
            failures=metrics["failures"],
            requested_claim_type=requested_claim_type,
            min_confirmatory_n=conf_n,
        )
        if arm_rows:
            power_arms.append({"experiment": "e_t04_1", "arm": arm, **power})

        arm_summaries[arm] = {
            "arm": arm,
            **metrics,
            "churn_violating_swarms": len(churn_violations),
            "churn_violations": churn_violations,
            "dag_reflex": dr_stats,
            "non_zero_prior_rate": _round_opt(nz_prior_rate, 4),
            "g_power": power,
            "kill_gates": {},
            "kill_reasons": [],
            "verdict": "INSUFFICIENT_DATA",
            "verdict_reason": "",
        }

    # Second pass: compare against A0 control and evaluate exact kill/keep/toss verdicts.
    a0 = arm_summaries["A0"]
    a0_p95 = a0["p95_duration_ms"]
    a0["kill_gate_triggered"] = False
    if a0["n"] > 0:
        if a0["churn_violating_swarms"] >= min_churn_swarms:
            a0["kill_gate_triggered"] = True
            a0["kill_reasons"].append(
                f"G-KILL-CHURN: {a0['churn_violating_swarms']} >= {min_churn_swarms} swarms exceeded churn/surgery bounds"
            )
        a0["verdict"] = "KILL" if a0["kill_gate_triggered"] else "BASELINE"
        a0["verdict_reason"] = (
            a0["kill_reasons"][0] if a0["kill_gate_triggered"] else f"control baseline (n={a0['n']})"
        )
    else:
        a0["verdict"] = "INSUFFICIENT_DATA"
        a0["verdict_reason"] = "no A0 control swarms recorded"

    for arm in ("A1", "A2"):
        st = arm_summaries[arm]
        if st["n"] == 0:
            st["kill_gate_triggered"] = False
            st["verdict"] = "INSUFFICIENT_DATA"
            st["verdict_reason"] = f"no {arm} swarms recorded"
            continue

        kill_reasons: list[str] = []
        churn_fired = st["churn_violating_swarms"] >= min_churn_swarms
        if churn_fired:
            kill_reasons.append(
                f"G-KILL-CHURN: {st['churn_violating_swarms']} >= {min_churn_swarms} swarms violated "
                f"CoordinatorMidRunActions > 2*InitialNodes or TotalSurgeryActions > InitialNodes"
            )

        p95_rel_inc: float | None = None
        p95_fired = False
        if a0_p95 is not None and a0_p95 > 0 and st["p95_duration_ms"] is not None:
            p95_rel_inc = (st["p95_duration_ms"] - a0_p95) / a0_p95
            if p95_rel_inc > max_p95_rel_inc:
                p95_fired = True
                kill_reasons.append(
                    f"G-KILL-P95-DURATION: P95Duration {st['p95_duration_ms']}ms is "
                    f"+{p95_rel_inc * 100:.1f}% vs A0 ({a0_p95}ms) > +{max_p95_rel_inc * 100:.0f}%"
                )

        dr = st["dag_reflex"]
        dr_err_fired = dr["error_rate"] is not None and dr["error_rate"] > dr_max_err
        dr_p95_fired = dr["p95_ms"] is not None and dr["p95_ms"] > dr_max_p95_ms
        dr_fired = dr_err_fired or dr_p95_fired
        if dr_err_fired:
            kill_reasons.append(f"G-KILL-DAG-REFLEX: error_rate={dr['error_rate']:.4f} > {dr_max_err}")
        if dr_p95_fired:
            kill_reasons.append(f"G-KILL-DAG-REFLEX: p95_ms={dr['p95_ms']:.1f} > {dr_max_p95_ms:.0f}ms")

        nz_fired = False
        if arm in ddp_arms and st["non_zero_prior_rate"] is not None and st["non_zero_prior_rate"] < min_nz_prior:
            nz_fired = True
            kill_reasons.append(
                f"G-KILL-DDP-PRIOR: non_zero_prior_rate={st['non_zero_prior_rate']:.4f} < {min_nz_prior}"
            )

        st["p95_duration_delta_pct"] = _round_opt(p95_rel_inc * 100.0 if p95_rel_inc is not None else None, 2)
        st["kill_gates"] = {
            "swarm_churn_fired": churn_fired,
            "p95_duration_fired": p95_fired,
            "dag_reflex_fired": dr_fired,
            "ddp_non_zero_prior_fired": nz_fired,
        }
        st["kill_reasons"] = kill_reasons
        st["kill_gate_triggered"] = len(kill_reasons) > 0

        if arm == "A2" and dr["min_conf_observed"] is not None and dr["min_conf_observed"] < dr_min_conf:
            st["dag_reflex_conf_warning"] = (
                f"observed dag_reflex_min_conf={dr['min_conf_observed']} < {dr_min_conf}"
            )

        if st["kill_gate_triggered"]:
            st["verdict"] = "KILL"
            st["verdict_reason"] = "; ".join(kill_reasons)
            continue

        if st["n"] < min_op_n or a0["n"] < min_op_n:
            st["verdict"] = "INSUFFICIENT_DATA"
            st["verdict_reason"] = f"insufficient swarms (A0={a0['n']}, {arm}={st['n']}, min={min_op_n})"
            continue

        accept_delta = None
        if st["accept_rate_pct"] is not None and a0["accept_rate_pct"] is not None:
            accept_delta = st["accept_rate_pct"] - a0["accept_rate_pct"]
        gen1_delta = None
        if st["gen1_accept_rate_pct"] is not None and a0["gen1_accept_rate_pct"] is not None:
            gen1_delta = st["gen1_accept_rate_pct"] - a0["gen1_accept_rate_pct"]

        st["accept_delta_pp"] = _round_opt(accept_delta, 2)
        st["gen1_accept_delta_pp"] = _round_opt(gen1_delta, 2)

        if (accept_delta is not None and accept_delta < -max_drop_toss) or (
            gen1_delta is not None and gen1_delta < -max_drop_toss
        ):
            st["verdict"] = "TOSS"
            st["verdict_reason"] = (
                f"quality regression exceeding -{max_drop_toss:.1f}pp "
                f"(accept_delta={accept_delta}, gen1_delta={gen1_delta})"
            )
        elif (accept_delta is not None and accept_delta < -max_drop_keep) or (
            gen1_delta is not None and gen1_delta < -max_drop_keep
        ):
            st["verdict"] = "TUNE"
            st["verdict_reason"] = (
                f"quality delta between -{max_drop_toss:.1f}pp and -{max_drop_keep:.1f}pp "
                f"(accept_delta={accept_delta}, gen1_delta={gen1_delta})"
            )
        else:
            st["verdict"] = "KEEP"
            st["verdict_reason"] = (
                f"all kill gates passed and quality preserved ({st['g_power']['claim_grade']})"
            )

    # Determine overall experiment verdict.
    a1_v, a2_v = arm_summaries["A1"]["verdict"], arm_summaries["A2"]["verdict"]
    recommended_arm = None
    if a2_v == "KEEP":
        overall_verdict = "KEEP"
        recommended_arm = "A2"
    elif a1_v == "KEEP":
        overall_verdict = "KEEP"
        recommended_arm = "A1"
    elif "KILL" in (a1_v, a2_v):
        overall_verdict = "KILL"
    elif "TOSS" in (a1_v, a2_v):
        overall_verdict = "TOSS"
    elif "TUNE" in (a1_v, a2_v):
        overall_verdict = "TUNE"
    else:
        overall_verdict = "INSUFFICIENT_DATA"

    return {
        "experiment_id": "e_t04_1",
        "total_input_rows": len(rows),
        "valid_rows": len(valid),
        "g_quota_excluded": quota_excluded,
        "arms": arm_summaries,
        "verdict": overall_verdict,
        "recommended_arm": recommended_arm,
        "killed_arms": [a for a in ("A0", "A1", "A2") if arm_summaries[a]["verdict"] == "KILL"],
        "power_assessments": power_arms,
    }


# ---------------------------------------------------------------------------
# Unified Grader Entry Point
# ---------------------------------------------------------------------------

def grade_dataset(
    bundle: dict[str, Any] | list[dict[str, Any]],
    spec: dict[str, Any] | None = None,
    target_experiment: str = "all",
    requires_local_tokens: bool | None = None,
    requested_claim_type: str | None = None,
) -> dict[str, Any]:
    """Run all red-team guards and grade matching Option C experiments."""
    active_spec = spec if spec is not None else load_spec()
    norm = normalize_bundle(bundle)
    trials = norm["trials"]
    quota_windows = norm["quota_windows"]
    observations = norm["observations"]
    meta = norm["metadata"]

    claim_type = str(
        requested_claim_type
        or _first(meta, "claim_type", "requested_claim", default="descriptive")
    ).strip().lower()
    min_conf_n = int(
        active_spec.get("red_team_guards", {}).get("G-POWER", {}).get("min_confirmatory_n", 30)
    )

    # 1. Quota & verifier reserve guard across all windows.
    g_quota_summary, rejected_window_ids = evaluate_g_quota(quota_windows, trials, active_spec)

    # 2. Strict thinking_effort vs model_tier isolation check (refuse pooled rows).
    isolated_trials, g_isolation_summary = enforce_category_isolation(trials, metadata=meta)

    # 3. Partition isolated trials by experiment.
    by_exp: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in isolated_trials:
        exp_id = infer_experiment_id(row, default="unknown")
        by_exp[exp_id].append(row)

    target = target_experiment.strip().lower()
    selected = (
        ("sub_exp_a", "sub_exp_b", "topology_matrix", "e_t04_1")
        if target in ("all", "auto", "")
        else (target,)
    )

    experiments_out: dict[str, Any] = {}
    all_transport_rejects: list[dict[str, Any]] = []
    all_power_arms: list[dict[str, Any]] = []

    for exp_id in selected:
        exp_rows = by_exp.get(exp_id, [])
        if not exp_rows and target in ("all", "auto", "") and exp_id != "e_t04_1":
            # Only populate experiments that appear in the dataset (or were explicitly targeted).
            continue
        if exp_id == "sub_exp_a":
            res = grade_sub_exp_a(
                exp_rows, active_spec, rejected_window_ids=rejected_window_ids,
                requires_local_tokens=requires_local_tokens,
                requested_claim_type=claim_type, min_confirmatory_n=min_conf_n,
            )
        elif exp_id == "sub_exp_b":
            res = grade_sub_exp_b(
                exp_rows, active_spec, rejected_window_ids=rejected_window_ids,
                requires_local_tokens=requires_local_tokens,
                requested_claim_type=claim_type, min_confirmatory_n=min_conf_n,
            )
        elif exp_id == "topology_matrix":
            req_loc = bool(requires_local_tokens) if requires_local_tokens is not None else False
            res = grade_topology_matrix(
                exp_rows, active_spec, rejected_window_ids=rejected_window_ids,
                requires_local_tokens=req_loc,
                requested_claim_type=claim_type, min_confirmatory_n=min_conf_n,
            )
        elif exp_id == "e_t04_1":
            if not exp_rows and not observations and target in ("all", "auto", ""):
                continue
            res = grade_e_t04_1(
                exp_rows, active_spec, observations=observations,
                rejected_window_ids=rejected_window_ids,
                requested_claim_type=claim_type, min_confirmatory_n=min_conf_n,
            )
        else:
            raise ValueError(f"unknown target experiment: {exp_id!r}")

        experiments_out[exp_id] = res
        all_transport_rejects.extend(res.get("g_transport_rejections", []))
        all_power_arms.extend(res.get("power_assessments", []))

    relabelled_count = sum(1 for p in all_power_arms if p.get("relabelled_to_descriptive"))
    has_kill = any(
        exp.get("verdict") == "KILL"
        for exp in experiments_out.values()
        if isinstance(exp, dict)
    )
    has_refusal = g_isolation_summary["refused_count"] > 0
    total_valid_rows = sum(
        int(exp.get("valid_rows", exp.get("valid_local_rows", 0)))
        for exp in experiments_out.values()
        if isinstance(exp, dict)
    )

    if g_quota_summary["verifier_reserve_halt"]:
        overall_status = "HALT"
    elif has_kill:
        overall_status = "KILL"
    elif has_refusal and total_valid_rows == 0:
        overall_status = "REFUSED"
    elif total_valid_rows == 0 and (len(all_transport_rejects) > 0 or g_quota_summary["rejected_count"] > 0):
        overall_status = "REJECTED"
    elif not experiments_out or total_valid_rows == 0:
        overall_status = "INSUFFICIENT_DATA"
    elif relabelled_count > 0 or any(p.get("undersized_n") for p in all_power_arms):
        overall_status = "PASS_DESCRIPTIVE"
    else:
        overall_status = "PASS"

    return {
        "schema_version": "t09_topology_grade.v1",
        "spec_version": active_spec.get("schema_version", "t09_topology.v1"),
        "overall_status": overall_status,
        "guards": {
            "g_transport": {
                "total_rows_checked": len(isolated_trials),
                "rejected_count": len(all_transport_rejects),
                "rejections": all_transport_rejects,
            },
            "g_quota": g_quota_summary,
            "g_isolation": g_isolation_summary,
            "g_power": {
                "rule_of_three_numerator": 3.0,
                "min_pilot_n": 3,
                "min_confirmatory_n": min_conf_n,
                "requested_claim_type": claim_type,
                "relabelled_to_descriptive_count": relabelled_count,
                "arms": all_power_arms,
            },
        },
        "experiments": experiments_out,
    }


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Grade Option C (t09 Sub-Exp A/B, T1-T4 topologies, E-t04-1) JSON/JSONL trial logs."
    )
    parser.add_argument("--input", required=True, help="Path to JSON/JSONL trial log file, or '-' for stdin.")
    parser.add_argument("--spec", default=str(DEFAULT_SPEC_PATH), help="Path to declarative spec.json.")
    parser.add_argument(
        "--experiment",
        default="all",
        choices=("all", "sub_exp_a", "sub_exp_b", "topology_matrix", "e_t04_1"),
        help="Target experiment to evaluate (default: all present).",
    )
    parser.add_argument(
        "--requires-local-tokens",
        dest="requires_local_tokens",
        action="store_true",
        default=None,
        help="Force G-TRANSPORT local-only token enforcement on all selected experiments.",
    )
    parser.add_argument(
        "--no-requires-local-tokens",
        dest="requires_local_tokens",
        action="store_false",
        help="Disable global override (Sub-Exp B still enforces requires_local_tokens=true per spec).",
    )
    parser.add_argument(
        "--claim-type",
        default=None,
        choices=("descriptive", "confirmatory"),
        help="Requested statistical claim level (undersized N is relabeled descriptive by G-POWER).",
    )
    parser.add_argument("--output", default=None, help="Optional output path for JSON report (defaults to stdout).")
    parser.add_argument(
        "--strict-exit",
        action="store_true",
        help="Exit with code 2 if overall_status is HALT, KILL, REFUSED, or REJECTED.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_arg_parser().parse_args(argv)
    try:
        spec = load_spec(args.spec)
        if args.input == "-":
            raw_text = sys.stdin.read()
        else:
            raw_text = Path(args.input).read_text(encoding="utf-8")
        bundle = parse_json_or_jsonl(raw_text)
        report = grade_dataset(
            bundle,
            spec=spec,
            target_experiment=args.experiment,
            requires_local_tokens=args.requires_local_tokens,
            requested_claim_type=args.claim_type,
        )
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1

    encoded = json.dumps(report, indent=2, sort_keys=False) + "\n"
    if args.output:
        Path(args.output).write_text(encoded, encoding="utf-8")
    else:
        sys.stdout.write(encoded)

    if args.strict_exit and report["overall_status"] in ("HALT", "KILL", "REFUSED", "REJECTED"):
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
