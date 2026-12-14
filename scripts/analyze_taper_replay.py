#!/usr/bin/env python3
"""Read-only offline audit for Nectere jev_shadow.db taper trials and replay evaluations.

Strictly stdlib-only and strictly read-only (opens SQLite via URI ``?mode=ro`` and
sets ``PRAGMA query_only = ON``). Handles both pre-migration databases (without
``jev_taper_trials.cost_valid``) and post-migration databases (with ``cost_valid``)
via ``PRAGMA table_info``.

Reports:
  (a) Strictly isolated ``thinking_effort`` vs ``model_tier`` cohort summaries
      excluding ``remote_aggregate_only``, ``remote_total_tokens_only``,
      ``remote_tokens_unavailable``, and ``cost_valid=0`` from cost means,
      using dissent-aware gen-1 acceptance.
  (b) Sample Ratio Mismatch (SRM) chi-square statistic and exact p-value via
      ``math.erfc`` (flagging ``p < 0.001``).
  (c) Per-hook accuracy and Brier score grouped by ``swarm_id``, ``source``,
      and model/AB arm (``v5xs`` vs ``v4xs`` / distinct models) WITHOUT silent
      ``baseline_label`` fallback.
  (d) Rank-1 / cheap-tier baseline pass-rate summary flagged as descriptive
      with explicit rule-of-three sample-size warnings (``n < 60`` for <=5%
      claims and ``n < 300`` for <=1% claims).
"""

from __future__ import annotations

import argparse
from collections import defaultdict
import json
import math
from pathlib import Path
import sqlite3
import sys
from typing import Any
from urllib.parse import quote

SRM_ALPHA = 0.001
RULE_OF_THREE_5PCT_MIN_N = 60
RULE_OF_THREE_1PCT_MIN_N = 300

COST_EXCLUDE_NOTE_TOKENS: tuple[str, ...] = (
    "remote_aggregate_only",
    "remote_total_tokens_only",
    "remote_tokens_unavailable",
)

MODEL_TIER_GROUPS = frozenset(
    {
        "next-tier",
        "next_tier",
        "next tier",
        "next",
        "pro-next",
        "pro next",
        "flash-next",
        "flash next",
        "flash-lite",
        "flash lite",
        "lite",
    }
)
MODEL_TIER_SUBSTRINGS: tuple[str, ...] = (
    "next-tier",
    "next_tier",
    "next tier",
    "pro-next",
    "pro next",
    "flash-next",
    "flash next",
    "flash-lite",
    "flash lite",
)
NEXT_TIER_MODEL_TOKENS: tuple[str, ...] = (
    "pro-next",
    "pro_next",
    "pro next",
    "flash-next",
    "flash_next",
    "flash next",
    "flash-lite",
    "flash_lite",
    "flash lite",
    "model_synth_lite",
    "next-tier",
    "next_tier",
)

EXPLICIT_BOOL_TOKENS = frozenset(
    {"true", "false", "yes", "no", "1", "0", "t", "f", "y", "n"}
)
TRUE_POLARITY_TOKENS = frozenset(
    {
        "true",
        "yes",
        "1",
        "t",
        "y",
        "allow",
        "allow_once",
        "allow_conversation",
        "accept",
        "override_accept",
        "approve",
        "approved",
        "keep",
        "pass",
        "passed",
        "ok",
        "none",
        "plan_sound",
        "recoverable",
        "safe",
        "skip_continue",
        "should_prune",
        "prune",
        "prune_lost",
        "prune_stalled",
    }
)
FALSE_POLARITY_TOKENS = frozenset(
    {
        "false",
        "no",
        "0",
        "f",
        "n",
        "deny",
        "denied",
        "reject",
        "reject_or_abort",
        "block",
        "blocked",
        "fail",
        "failed",
        "fail_fast",
        "abort",
        "unsafe",
        "unrecoverable",
    }
)


def _is_model_tier_group(norm_group: str) -> bool:
    if norm_group in MODEL_TIER_GROUPS:
        return True
    return any(sub in norm_group for sub in MODEL_TIER_SUBSTRINGS)


def _normalize_thinking_checkpoint(norm_group: str) -> str:
    if _is_model_tier_group(norm_group):
        return ""
    for prefix in ("alpha", "beta", "peer2", "pro"):
        if (
            norm_group == prefix
            or norm_group.startswith(prefix + "-")
            or norm_group.startswith(prefix + "_")
        ):
            return prefix
    if (
        norm_group == "opus-5.5"
        or norm_group == "opus"
        or norm_group.startswith("opus-")
        or norm_group.startswith("opus_")
    ):
        return "opus"
    return ""


def _is_next_tier_model_token(raw: str) -> bool:
    m = (raw or "").strip().lower()
    if not m:
        return False
    return any(tok in m for tok in NEXT_TIER_MODEL_TOKENS)


def _detect_thinking_checkpoint_from_model(raw: str) -> str:
    m = (raw or "").strip().lower()
    if not m or _is_next_tier_model_token(m):
        return ""
    for tok in ("alpha", "beta", "peer2", "opus"):
        if tok in m:
            return tok
    if (
        m == "pro"
        or m.startswith("pro-")
        or m.startswith("pro_")
        or "gemini-pro" in m
        or "gemini pro" in m
    ):
        return "pro"
    return ""


def _collect_trial_models(row: dict[str, Any]) -> list[str]:
    models: list[str] = []
    for field in ("initial_model", "final_model"):
        val = (row.get(field) or "").strip()
        if val:
            models.append(val)
    raw_switches = (row.get("switches_json") or "").strip()
    if raw_switches:
        try:
            switches = json.loads(raw_switches)
        except json.JSONDecodeError:
            switches = []
        if isinstance(switches, list):
            for sw in switches:
                if not isinstance(sw, dict):
                    continue
                for key in ("from_model", "to_model"):
                    val = str(sw.get(key) or "").strip()
                    if val:
                        models.append(val)
    return models


def validate_taper_trial_isolation(row: dict[str, Any]) -> str | None:
    """Validate strict category & checkpoint isolation matching taper_store.go."""
    cat = (row.get("category") or "").strip().lower()
    grp = (row.get("checkpoint_group") or "").strip().lower()
    arm = (row.get("arm") or "").strip()
    if cat not in ("thinking_effort", "model_tier"):
        return f"invalid category {cat!r}"
    if not grp:
        return "missing checkpoint_group"
    if not arm:
        return "missing arm"

    models = _collect_trial_models(row)
    if cat == "thinking_effort":
        if _is_model_tier_group(grp):
            return f"thinking_effort cannot use model_tier checkpoint_group {grp!r}"
        want_cp = _normalize_thinking_checkpoint(grp)
        seen_cp = ""
        for m in models:
            if _is_next_tier_model_token(m):
                return f"thinking_effort cannot enroll Next-tier model {m!r}"
            detected = _detect_thinking_checkpoint_from_model(m)
            if detected:
                if want_cp and detected != want_cp:
                    return f"thinking_effort cohort {grp!r} cannot mix model {m!r} ({detected})"
                if seen_cp and detected != seen_cp:
                    return f"thinking_effort mixes checkpoints {seen_cp!r} and {detected!r}"
                seen_cp = detected
    else:
        if _normalize_thinking_checkpoint(grp):
            return f"model_tier cannot use thinking_effort checkpoint_group {grp!r}"
        for m in models:
            detected = _detect_thinking_checkpoint_from_model(m)
            if detected:
                return f"model_tier cannot mix thinking-effort model {m!r} ({detected})"
    return None


def classify_model_rank(model: str) -> int | None:
    """Map a model string onto Nectere cost rank 1..4 (None when unspecified)."""
    m = (model or "").strip().lower()
    if not m:
        return None
    rank1_subs = (
        "flash-lite",
        "flash lite",
        "flash_lite",
        "4.0-flash-lite",
        "4-flash-lite",
        "4.0 flash lite",
        "4 flash lite",
        "model_synth_lite",
        "haiku",
        "-mini",
        "_mini",
        " mini",
        "-nano",
        "_nano",
        " nano",
        "composer-2-fast",
    )
    if m in ("lite", "mini", "nano") or any(s in m for s in rank1_subs):
        return 1
    rank4_subs = (
        "pro-max",
        "pro max",
        "pro_max",
        "pro-next",
        "pro next",
        "pro_next",
        "pro-orchestrator",
        "pro orchestrator",
        "opus-high",
        "opus-max",
        "opus (high)",
        "opus (max)",
        "xhigh",
        "_max",
        "-max",
    )
    if any(s in m for s in rank4_subs):
        return 4
    rank2_subs = (
        "flash-next",
        "flash next",
        "flash_next",
        "opus-low",
        "opus (low)",
        "gemini-flash",
        "gemini flash",
        "model_synth_flash",
    )
    if (
        m == "flash"
        or m.startswith("flash-")
        or m.startswith("flash_")
        or m.endswith("-low")
        or m.endswith("_low")
        or any(s in m for s in rank2_subs)
    ):
        return 2
    rank3_subs = (
        "pro-high",
        "pro high",
        "pro_high",
        "gemini-pro",
        "gemini pro",
        "sonnet",
        "opus",
        "alpha",
        "beta",
        "peer2",
        "-med",
        "_med",
        "-high",
        "_high",
    )
    if m == "pro" or any(s in m for s in rank3_subs):
        return 3
    return None


def percentile_float(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    xs = sorted(values)
    if len(xs) == 1:
        return xs[0]
    if q <= 0.0:
        return xs[0]
    if q >= 1.0:
        return xs[-1]
    pos = q * (len(xs) - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return xs[lo]
    return xs[lo] + (pos - lo) * (xs[hi] - xs[lo])


def _finite_float(val: Any, default: float = 0.0) -> float:
    try:
        f = float(val)
    except (TypeError, ValueError):
        return default
    return f if math.isfinite(f) else default


def _cost_exclusion_reasons(row: dict[str, Any], has_cost_valid_col: bool) -> list[str]:
    reasons: list[str] = []
    if has_cost_valid_col:
        cv = row.get("cost_valid")
        if cv is not None:
            try:
                if int(cv) == 0:
                    reasons.append("cost_valid=0")
            except (TypeError, ValueError):
                reasons.append("cost_valid=invalid")
    notes_low = str(row.get("notes") or "").lower()
    for tok in COST_EXCLUDE_NOTE_TOKENS:
        if tok in notes_low:
            reasons.append(tok)
    try:
        cost = float(row.get("cost_estimate_usd") or 0.0)
        if not math.isfinite(cost):
            reasons.append("non_finite_cost")
    except (TypeError, ValueError):
        reasons.append("invalid_cost")
    return reasons


def _dissent_aware_flags(row: dict[str, Any]) -> tuple[bool, bool, bool, bool]:
    """Return (accepted, raw_gen1_accepted, dissent_aware_gen1_accepted, has_dissent_or_rework)."""
    status_low = str(row.get("outcome_status") or "").strip().lower()
    accepted = bool(row.get("accepted")) or bool(row.get("gen1_accepted")) or (status_low == "accepted")
    raw_gen1 = bool(row.get("gen1_accepted")) or (accepted and int(row.get("generation") or 0) == 1)
    gen = int(row.get("generation") or 0)
    dissents = int(row.get("dissent_count") or 0)
    reworks = int(row.get("rework_count") or 0)
    has_dissent_or_rework = (dissents > 0) or (reworks > 0) or (gen > 1)
    dissent_aware_gen1 = (
        accepted
        and (not has_dissent_or_rework)
        and (bool(row.get("gen1_accepted")) or gen == 1)
    )
    return accepted, raw_gen1, dissent_aware_gen1, has_dissent_or_rework


def _summarize_taper_arm(
    arm: str, rows: list[dict[str, Any]], has_cost_valid_col: bool
) -> dict[str, Any]:
    n = len(rows)
    if n == 0:
        return {
            "arm": arm,
            "n": 0,
            "n_cost_valid": 0,
            "n_cost_excluded": 0,
            "cost_excluded_reasons": {},
            "accepted_count": 0,
            "accept_rate_pct": 0.0,
            "raw_gen1_accepted_count": 0,
            "raw_gen1_accept_rate_pct": 0.0,
            "dissent_aware_gen1_accepted_count": 0,
            "dissent_aware_gen1_accept_rate_pct": 0.0,
            "dissent_trial_count": 0,
            "rework_trial_count": 0,
            "total_cost_usd_valid": 0.0,
            "mean_cost_usd": None,
            "mean_heavy_calls": 0.0,
            "mean_total_calls": 0.0,
            "heavy_call_share_pct": 0.0,
            "mean_thinking_tokens": 0.0,
            "mean_total_tokens": 0.0,
            "mean_duration_ms": 0.0,
            "p50_duration_ms": 0.0,
            "p95_duration_ms": 0.0,
            "mean_switches": 0.0,
            "mean_interrupt_overhead_ms": 0.0,
            "mean_dissents": 0.0,
            "mean_reworks": 0.0,
            "escalation_rate_pct": 0.0,
            "mode_counts": {},
        }

    accepted_count = 0
    raw_gen1_count = 0
    da_gen1_count = 0
    dissent_trial_count = 0
    rework_trial_count = 0
    n_cost_valid = 0
    sum_cost_valid = 0.0
    cost_excl_reasons: dict[str, int] = defaultdict(int)
    sum_heavy = 0
    sum_calls = 0
    sum_think = 0
    sum_tok = 0
    sum_dur = 0
    sum_switches = 0
    sum_overhead = 0
    sum_dissents = 0
    sum_reworks = 0
    escalated_trials = 0
    durations: list[float] = []
    mode_counts: dict[str, int] = defaultdict(int)

    for row in rows:
        mode = (row.get("mode") or "").strip().lower() or "<empty>"
        mode_counts[mode] += 1
        acc, raw_g1, da_g1, _ = _dissent_aware_flags(row)
        if acc:
            accepted_count += 1
        if raw_g1:
            raw_gen1_count += 1
        if da_g1:
            da_gen1_count += 1
        d_cnt = int(row.get("dissent_count") or 0)
        r_cnt = int(row.get("rework_count") or 0)
        gen = int(row.get("generation") or 0)
        if d_cnt > 0:
            dissent_trial_count += 1
        if r_cnt > 0 or gen > 1:
            rework_trial_count += 1

        excl = _cost_exclusion_reasons(row, has_cost_valid_col)
        if excl:
            for r in excl:
                cost_excl_reasons[r] += 1
        else:
            n_cost_valid += 1
            sum_cost_valid += float(row.get("cost_estimate_usd") or 0.0)

        sum_heavy += int(row.get("heavy_model_calls") or 0)
        sum_calls += int(row.get("total_model_calls") or 0)
        sum_think += int(row.get("thinking_tokens") or 0)
        sum_tok += int(row.get("total_tokens") or 0)
        dur = float(row.get("duration_ms") or 0)
        sum_dur += int(dur)
        durations.append(dur)
        sw = int(row.get("switch_count") or 0)
        if sw == 0 and (row.get("switches_json") or "").strip():
            try:
                parsed = json.loads(row["switches_json"])
                if isinstance(parsed, list):
                    sw = len(parsed)
            except json.JSONDecodeError:
                pass
        sum_switches += sw
        sum_overhead += int(row.get("interrupt_overhead_ms") or 0)
        sum_dissents += d_cnt
        sum_reworks += r_cnt
        if int(row.get("escalation_count") or 0) > 0:
            escalated_trials += 1

    mean_cost = (sum_cost_valid / n_cost_valid) if n_cost_valid > 0 else None
    return {
        "arm": arm,
        "n": n,
        "n_cost_valid": n_cost_valid,
        "n_cost_excluded": n - n_cost_valid,
        "cost_excluded_reasons": dict(sorted(cost_excl_reasons.items())),
        "accepted_count": accepted_count,
        "accept_rate_pct": 100.0 * accepted_count / n,
        "raw_gen1_accepted_count": raw_gen1_count,
        "raw_gen1_accept_rate_pct": 100.0 * raw_gen1_count / n,
        "dissent_aware_gen1_accepted_count": da_gen1_count,
        "dissent_aware_gen1_accept_rate_pct": 100.0 * da_gen1_count / n,
        "dissent_trial_count": dissent_trial_count,
        "rework_trial_count": rework_trial_count,
        "total_cost_usd_valid": sum_cost_valid,
        "mean_cost_usd": mean_cost,
        "mean_heavy_calls": sum_heavy / n,
        "mean_total_calls": sum_calls / n,
        "heavy_call_share_pct": (100.0 * sum_heavy / sum_calls) if sum_calls > 0 else 0.0,
        "mean_thinking_tokens": sum_think / n,
        "mean_total_tokens": sum_tok / n,
        "mean_duration_ms": sum_dur / n,
        "p50_duration_ms": percentile_float(durations, 0.50),
        "p95_duration_ms": percentile_float(durations, 0.95),
        "mean_switches": sum_switches / n,
        "mean_interrupt_overhead_ms": sum_overhead / n,
        "mean_dissents": sum_dissents / n,
        "mean_reworks": sum_reworks / n,
        "escalation_rate_pct": 100.0 * escalated_trials / n,
        "mode_counts": dict(sorted(mode_counts.items())),
    }


def compute_two_arm_srm(
    control_n: int,
    treatment_n: int,
    expected_treatment_pct: float = 50.0,
) -> dict[str, Any]:
    """Compute 2-arm chi-square SRM statistic and exact df=1 p-value via math.erfc."""
    n_total = control_n + treatment_n
    p_treat = expected_treatment_pct / 100.0
    out: dict[str, Any] = {
        "control_n": control_n,
        "treatment_n": treatment_n,
        "total_n": n_total,
        "expected_treatment_pct": expected_treatment_pct,
        "expected_control_n": None,
        "expected_treatment_n": None,
        "observed_treatment_pct": (100.0 * treatment_n / n_total) if n_total > 0 else None,
        "chi_square": None,
        "df": 1,
        "p_value": None,
        "srm_flagged": False,
        "alpha": SRM_ALPHA,
    }
    if n_total <= 0 or not (0.0 < p_treat < 1.0):
        out["status"] = "insufficient_data" if n_total <= 0 else "invalid_expected_ratio"
        return out

    exp_c = n_total * (1.0 - p_treat)
    exp_t = n_total * p_treat
    chi2 = ((control_n - exp_c) ** 2) / exp_c + ((treatment_n - exp_t) ** 2) / exp_t
    p_val = math.erfc(math.sqrt(max(0.0, chi2) / 2.0))
    flagged = p_val < SRM_ALPHA
    out.update(
        {
            "expected_control_n": exp_c,
            "expected_treatment_n": exp_t,
            "chi_square": chi2,
            "p_value": p_val,
            "srm_flagged": flagged,
            "status": "SRM_ALERT" if flagged else "OK",
        }
    )
    return out


def _apply_control_deltas(treat: dict[str, Any], ctrl: dict[str, Any]) -> None:
    if ctrl["n"] == 0 or treat["n"] == 0:
        treat["deltas_vs_control"] = None
        return
    c_mean = ctrl["mean_cost_usd"]
    t_mean = treat["mean_cost_usd"]
    cost_saved_pct = (
        (100.0 * (c_mean - t_mean) / c_mean)
        if (c_mean is not None and t_mean is not None and c_mean > 0)
        else None
    )
    heavy_red_pct = (
        100.0 * (ctrl["mean_heavy_calls"] - treat["mean_heavy_calls"]) / ctrl["mean_heavy_calls"]
        if ctrl["mean_heavy_calls"] > 0
        else None
    )
    think_saved_pct = (
        100.0 * (ctrl["mean_thinking_tokens"] - treat["mean_thinking_tokens"]) / ctrl["mean_thinking_tokens"]
        if ctrl["mean_thinking_tokens"] > 0
        else None
    )
    dur_delta_pct = (
        100.0 * (treat["mean_duration_ms"] - ctrl["mean_duration_ms"]) / ctrl["mean_duration_ms"]
        if ctrl["mean_duration_ms"] > 0
        else None
    )
    treat["deltas_vs_control"] = {
        "cost_saved_pct": cost_saved_pct,
        "heavy_call_reduction_pct": heavy_red_pct,
        "thinking_token_saved_pct": think_saved_pct,
        "accept_delta_pp": treat["accept_rate_pct"] - ctrl["accept_rate_pct"],
        "dissent_aware_gen1_accept_delta_pp": (
            treat["dissent_aware_gen1_accept_rate_pct"]
            - ctrl["dissent_aware_gen1_accept_rate_pct"]
        ),
        "duration_delta_pct": dur_delta_pct,
    }


def _normalize_label(s: str | None) -> str:
    return (s or "").strip().lower()


def _label_polarity(label: str, explicit: bool | None) -> tuple[bool, bool]:
    norm = _normalize_label(label)
    if (not norm or norm in EXPLICIT_BOOL_TOKENS) and explicit is not None:
        return explicit, True
    if norm in TRUE_POLARITY_TOKENS:
        return True, True
    if norm in FALSE_POLARITY_TOKENS:
        return False, True
    if not norm and explicit is not None:
        return explicit, True
    return False, False


def predictions_match(
    pred_label: str,
    pred_bool: bool | None,
    target_label: str,
    target_bool: bool | None,
) -> bool:
    """Match prediction against target without conflating distinct Choice labels."""
    p_norm = _normalize_label(pred_label)
    t_norm = _normalize_label(target_label)
    if (
        p_norm
        and t_norm
        and p_norm not in EXPLICIT_BOOL_TOKENS
        and t_norm not in EXPLICIT_BOOL_TOKENS
    ):
        return p_norm == t_norm
    if pred_bool is not None and target_bool is not None:
        return pred_bool == target_bool
    if p_norm and t_norm and p_norm == t_norm:
        return True
    if (
        pred_bool is not None
        or target_bool is not None
        or p_norm in EXPLICIT_BOOL_TOKENS
        or t_norm in EXPLICIT_BOOL_TOKENS
    ):
        pb, pok = _label_polarity(p_norm, pred_bool)
        tb, tok = _label_polarity(t_norm, target_bool)
        if pok and tok:
            return pb == tb
    return False


def _to_bool_or_none(val: Any) -> bool | None:
    if val is None:
        return None
    return bool(int(val))


def effective_confidence(row: dict[str, Any]) -> float:
    c = _finite_float(row.get("confidence"), 0.0)
    pred_prob = _finite_float(row.get("predicted_prob"), 0.0)
    qtype = str(row.get("question_type") or "").strip().lower()
    if c <= 0.0 and pred_prob > 0.0:
        if qtype == "noul":
            c = max(pred_prob, 1.0 - pred_prob)
        else:
            c = pred_prob
    if c < 0.0:
        return 0.0
    if c > 1.0:
        return 1.0
    return c


def classify_obs_model_arm(model: str, ab_group: str) -> str:
    m = (model or "").strip().lower()
    g = (ab_group or "").strip().lower()
    if "v5xs" in m or g == "v5xs":
        return "v5xs"
    if "v4xs" in m or g == "v4xs":
        return "v4xs"
    return g if g else "other"


def is_replay_row(row: dict[str, Any]) -> bool:
    run_id = str(row.get("run_id") or "").strip().lower()
    if run_id == "replay" or run_id.startswith("replay:"):
        return True
    dec_id = str(row.get("decision_id") or "").strip().lower()
    if dec_id.startswith("replay-") or dec_id.startswith("jev-replay-"):
        return True
    notes = str(row.get("notes") or "").lower()
    return "source=replay" in notes


def _summarize_cheap_tier_bucket(name: str, rows: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(rows)
    accepted = 0
    da_gen1 = 0
    escalated = 0
    reworked = 0
    dissented = 0
    for r in rows:
        acc, _, g1, _ = _dissent_aware_flags(r)
        if acc:
            accepted += 1
        if g1:
            da_gen1 += 1
        if int(r.get("escalation_count") or 0) > 0:
            escalated += 1
        if int(r.get("rework_count") or 0) > 0 or int(r.get("generation") or 0) > 1:
            reworked += 1
        if int(r.get("dissent_count") or 0) > 0:
            dissented += 1

    failures_gen1 = n - da_gen1
    warnings: list[str] = []
    if n < RULE_OF_THREE_5PCT_MIN_N:
        warnings.append(
            f"RULE-OF-THREE WARNING (DESCRIPTIVE ONLY): n={n} < {RULE_OF_THREE_5PCT_MIN_N} "
            f"(cannot substantiate <=5% failure rate; requires n>={RULE_OF_THREE_5PCT_MIN_N}) "
            f"and n={n} < {RULE_OF_THREE_1PCT_MIN_N} "
            f"(cannot substantiate <=1% failure rate; requires n>={RULE_OF_THREE_1PCT_MIN_N})."
        )
    elif n < RULE_OF_THREE_1PCT_MIN_N:
        warnings.append(
            f"RULE-OF-THREE WARNING (DESCRIPTIVE ONLY): n={n} < {RULE_OF_THREE_1PCT_MIN_N} "
            f"(cannot substantiate <=1% failure rate; requires n>={RULE_OF_THREE_1PCT_MIN_N})."
        )

    upper_95_rule_of_three = (3.0 / n) if n > 0 else None
    exact_zero_fail_upper_95 = (1.0 - (0.05 ** (1.0 / n))) if (n > 0 and failures_gen1 == 0) else None
    return {
        "bucket": name,
        "descriptive_only": True,
        "n": n,
        "accepted_count": accepted,
        "accept_rate_pct": (100.0 * accepted / n) if n > 0 else None,
        "dissent_aware_gen1_accepted_count": da_gen1,
        "dissent_aware_gen1_accept_rate_pct": (100.0 * da_gen1 / n) if n > 0 else None,
        "non_gen1_failures": failures_gen1,
        "escalation_count": escalated,
        "rework_trial_count": reworked,
        "dissent_trial_count": dissented,
        "rule_of_three_upper_95_failure_rate": upper_95_rule_of_three,
        "rule_of_three_upper_95_failure_pct": (100.0 * upper_95_rule_of_three) if upper_95_rule_of_three is not None else None,
        "exact_zero_failure_upper_95_pct": (100.0 * exact_zero_fail_upper_95) if exact_zero_fail_upper_95 is not None else None,
        "supports_le_5pct_failure_claim": n >= RULE_OF_THREE_5PCT_MIN_N,
        "supports_le_1pct_failure_claim": n >= RULE_OF_THREE_1PCT_MIN_N,
        "warnings": warnings,
    }


def _table_columns(conn: sqlite3.Connection, table: str) -> list[str]:
    exists = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (table,),
    ).fetchone()
    if not exists:
        return []
    rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    return [str(r[1]) for r in rows]


def _query_dicts(conn: sqlite3.Connection, sql: str) -> list[dict[str, Any]]:
    cur = conn.execute(sql)
    cols = [desc[0] for desc in cur.description]
    return [dict(zip(cols, rec)) for rec in cur.fetchall()]


def analyze_connection(
    conn: sqlite3.Connection,
    *,
    expected_treatment_pct: float = 50.0,
) -> dict[str, Any]:
    """Run the full read-only audit against an open SQLite connection."""
    taper_cols = _table_columns(conn, "jev_taper_trials")
    obs_cols = _table_columns(conn, "jev_observations")
    out_cols = _table_columns(conn, "jev_outcomes")

    has_taper_table = len(taper_cols) > 0
    has_obs_table = len(obs_cols) > 0
    has_out_table = len(out_cols) > 0
    has_cost_valid_col = "cost_valid" in taper_cols

    # ------------------------------------------------------------------
    # 1. Taper Trials: strict category isolation, cost truth, SRM, rank-1
    # ------------------------------------------------------------------
    taper_rows: list[dict[str, Any]] = []
    if has_taper_table:
        extra_cost_valid = ", cost_valid" if has_cost_valid_col else ""
        taper_rows = _query_dicts(
            conn,
            f"""SELECT
                trial_id, experiment_id, category, checkpoint_group, arm,
                swarm_id, task_name, mode, strategy, start_profile,
                initial_model, final_model, start_decision_id, outcome_status, notes, switches_json,
                cost_estimate_usd, interrupt_overhead_ms, duration_ms,
                total_tokens, input_tokens, output_tokens, thinking_tokens,
                total_model_calls, heavy_model_calls, light_model_calls,
                switch_count, shadow_switch_count, escalation_count,
                generation, dissent_count, rework_count, graph_difficulty_prior, initial_difficulty,
                accepted, gen1_accepted, started_at_ns, completed_at_ns, created_at_ns{extra_cost_valid}
            FROM jev_taper_trials
            ORDER BY created_at_ns ASC, trial_id ASC""",
        )

    cohorts_map: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    rejected_trials: list[dict[str, str]] = []
    valid_trials: list[dict[str, Any]] = []

    for row in taper_rows:
        err = validate_taper_trial_isolation(row)
        if err is not None:
            rejected_trials.append(
                {
                    "trial_id": str(row.get("trial_id") or ""),
                    "category": str(row.get("category") or ""),
                    "checkpoint_group": str(row.get("checkpoint_group") or ""),
                    "reason": err,
                }
            )
            continue
        exp_id = (row.get("experiment_id") or "").strip() or "default"
        cat = (row.get("category") or "").strip().lower()
        grp = (row.get("checkpoint_group") or "").strip().lower()
        row["experiment_id"] = exp_id
        row["category"] = cat
        row["checkpoint_group"] = grp
        row["arm"] = (row.get("arm") or "").strip()
        cohorts_map[(exp_id, cat, grp)].append(row)
        valid_trials.append(row)

    cohorts: list[dict[str, Any]] = []
    cohorts_by_category: dict[str, list[dict[str, Any]]] = {
        "thinking_effort": [],
        "model_tier": [],
    }
    srm_cohorts: list[dict[str, Any]] = []

    for key in sorted(cohorts_map.keys()):
        exp_id, cat, grp = key
        c_rows = cohorts_map[key]
        ctrl_rows = [r for r in c_rows if r["arm"].lower() == "control"]
        treat_by_arm: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in c_rows:
            if r["arm"].lower() != "control":
                treat_by_arm[r["arm"]].append(r)

        ctrl_stats = _summarize_taper_arm("control", ctrl_rows, has_cost_valid_col)
        treatments: list[dict[str, Any]] = []
        for arm_name in sorted(treat_by_arm.keys()):
            tr_stats = _summarize_taper_arm(arm_name, treat_by_arm[arm_name], has_cost_valid_col)
            _apply_control_deltas(tr_stats, ctrl_stats)
            treatments.append(tr_stats)

        treat_n_all = len(treat_by_arm.get("treatment", []))
        other_arms_all = {
            k: len(v)
            for k, v in sorted(treat_by_arm.items())
            if k.lower() != "treatment"
        }
        srm_all = compute_two_arm_srm(
            len(ctrl_rows), treat_n_all, expected_treatment_pct=expected_treatment_pct
        )
        ab_rows = [r for r in c_rows if (r.get("mode") or "").strip().lower() == "ab"]
        srm_ab = None
        if ab_rows:
            ab_ctrl = sum(1 for r in ab_rows if r["arm"].lower() == "control")
            ab_treat = sum(1 for r in ab_rows if r["arm"].lower() == "treatment")
            srm_ab = compute_two_arm_srm(
                ab_ctrl, ab_treat, expected_treatment_pct=expected_treatment_pct
            )

        srm_entry = {
            "experiment_id": exp_id,
            "category": cat,
            "checkpoint_group": grp,
            "all_modes": srm_all,
            "ab_mode_only": srm_ab,
            "other_arms": other_arms_all,
        }
        srm_cohorts.append(srm_entry)

        cohort_entry = {
            "experiment_id": exp_id,
            "category": cat,
            "checkpoint_group": grp,
            "total_trials": len(c_rows),
            "control": ctrl_stats,
            "treatments": treatments,
            "srm": srm_entry,
        }
        cohorts.append(cohort_entry)
        cohorts_by_category[cat].append(cohort_entry)

    global_ctrl = sum(1 for r in valid_trials if r["arm"].lower() == "control")
    global_treat = sum(1 for r in valid_trials if r["arm"].lower() == "treatment")
    global_ab_ctrl = sum(
        1
        for r in valid_trials
        if (r.get("mode") or "").strip().lower() == "ab" and r["arm"].lower() == "control"
    )
    global_ab_treat = sum(
        1
        for r in valid_trials
        if (r.get("mode") or "").strip().lower() == "ab" and r["arm"].lower() == "treatment"
    )

    # ------------------------------------------------------------------
    # 2. Rank-1 / Cheap-Tier Baseline Summary + Rule-of-Three Warnings
    # ------------------------------------------------------------------
    rank1_all: list[dict[str, Any]] = []
    rank2_all: list[dict[str, Any]] = []
    cheap_all: list[dict[str, Any]] = []
    rank1_baseline: list[dict[str, Any]] = []
    cheap_baseline: list[dict[str, Any]] = []

    for row in valid_trials:
        init_rank = classify_model_rank(row.get("initial_model") or "")
        is_baseline_like = (
            row["arm"].lower() == "control" or int(row.get("switch_count") or 0) == 0
        )
        if init_rank == 1:
            rank1_all.append(row)
            cheap_all.append(row)
            if is_baseline_like:
                rank1_baseline.append(row)
                cheap_baseline.append(row)
        elif init_rank == 2:
            rank2_all.append(row)
            cheap_all.append(row)
            if is_baseline_like:
                cheap_baseline.append(row)

    cheap_tier_summary = {
        "descriptive_only": True,
        "rule_of_three_thresholds": {
            "le_5pct_min_n": RULE_OF_THREE_5PCT_MIN_N,
            "le_1pct_min_n": RULE_OF_THREE_1PCT_MIN_N,
        },
        "buckets": {
            "rank_1_all": _summarize_cheap_tier_bucket("rank_1_all", rank1_all),
            "rank_1_baseline": _summarize_cheap_tier_bucket("rank_1_baseline", rank1_baseline),
            "rank_2_all": _summarize_cheap_tier_bucket("rank_2_all", rank2_all),
            "cheap_tier_all": _summarize_cheap_tier_bucket("cheap_tier_all", cheap_all),
            "cheap_tier_baseline": _summarize_cheap_tier_bucket("cheap_tier_baseline", cheap_baseline),
        },
    }

    # ------------------------------------------------------------------
    # 3. Per-Hook Accuracy & Brier Grouped by SwarmID (NO baseline fallback)
    # ------------------------------------------------------------------
    obs_joined_rows: list[dict[str, Any]] = []
    outcomes_total = 0
    if has_out_table:
        outcomes_total = int(conn.execute("SELECT COUNT(*) FROM jev_outcomes").fetchone()[0])
    if has_obs_table:
        if has_out_table:
            obs_joined_rows = _query_dicts(
                conn,
                """SELECT
                    o.decision_id, o.hook, o.question_id, o.question_type, o.model, o.ab_group,
                    o.fallback_used, o.swarm_id, o.task_name, o.run_id, o.node_id,
                    o.predicted_label, o.predicted_bool, o.predicted_prob, o.confidence,
                    o.applicability, o.latency_ms, o.input_tokens, o.blocked, o.error_text,
                    o.created_at_ns,
                    u.decision_id AS out_decision_id,
                    u.baseline_label, u.baseline_bool, u.actual_label, u.actual_bool,
                    u.outcome_success, u.notes
                FROM jev_observations o
                LEFT JOIN jev_outcomes u ON u.decision_id = o.decision_id
                ORDER BY o.hook ASC, o.swarm_id ASC, o.created_at_ns ASC, o.decision_id ASC""",
            )
        else:
            obs_joined_rows = _query_dicts(
                conn,
                """SELECT
                    o.decision_id, o.hook, o.question_id, o.question_type, o.model, o.ab_group,
                    o.fallback_used, o.swarm_id, o.task_name, o.run_id, o.node_id,
                    o.predicted_label, o.predicted_bool, o.predicted_prob, o.confidence,
                    o.applicability, o.latency_ms, o.input_tokens, o.blocked, o.error_text,
                    o.created_at_ns,
                    NULL AS out_decision_id,
                    '' AS baseline_label, NULL AS baseline_bool,
                    '' AS actual_label, NULL AS actual_bool,
                    NULL AS outcome_success, '' AS notes
                FROM jev_observations o
                ORDER BY o.hook ASC, o.swarm_id ASC, o.created_at_ns ASC, o.decision_id ASC""",
            )

    grouped_obs: dict[tuple[str, str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
    obs_v5xs_n = 0
    obs_v4xs_n = 0
    outcomes_joined = 0

    for row in obs_joined_rows:
        if row.get("out_decision_id"):
            outcomes_joined += 1
        hook = (row.get("hook") or "").strip() or "<empty>"
        swarm_id = (row.get("swarm_id") or "").strip() or "<empty>"
        source = "replay" if is_replay_row(row) else "live"
        model = (row.get("model") or "").strip() or "<empty>"
        model_arm = classify_obs_model_arm(model, row.get("ab_group") or "")
        if model_arm == "v5xs":
            obs_v5xs_n += 1
        elif model_arm == "v4xs":
            obs_v4xs_n += 1
        grouped_obs[(hook, swarm_id, source, model_arm, model)].append(row)

    per_hook_swarm_groups: list[dict[str, Any]] = []
    rollup_acc: dict[tuple[str, str, str, str], dict[str, Any]] = {}

    for key in sorted(grouped_obs.keys()):
        hook, swarm_id, source, model_arm, model = key
        rows = grouped_obs[key]
        n_total = len(rows)
        n_errors = 0
        n_blocked = 0
        n_evaluable = 0
        n_actual = 0
        n_baseline_only = 0
        n_unlabeled = 0
        actual_correct = 0
        brier_sum = 0.0
        n_baseline = 0
        baseline_correct = 0

        for r in rows:
            if (r.get("error_text") or "").strip():
                n_errors += 1
                continue
            if int(r.get("blocked") or 0) != 0:
                n_blocked += 1
                continue
            n_evaluable += 1

            pred_label = str(r.get("predicted_label") or "")
            pred_bool = _to_bool_or_none(r.get("predicted_bool"))
            act_label = str(r.get("actual_label") or "")
            act_bool = _to_bool_or_none(r.get("actual_bool"))
            base_label = str(r.get("baseline_label") or "")
            base_bool = _to_bool_or_none(r.get("baseline_bool"))

            has_actual = bool(act_label.strip()) or (act_bool is not None)
            has_base = bool(base_label.strip()) or (base_bool is not None)

            if has_base:
                n_baseline += 1
                if predictions_match(pred_label, pred_bool, base_label, base_bool):
                    baseline_correct += 1

            if has_actual:
                n_actual += 1
                matched = predictions_match(pred_label, pred_bool, act_label, act_bool)
                if matched:
                    actual_correct += 1
                conf = effective_confidence(r)
                y = 1.0 if matched else 0.0
                brier_sum += (conf - y) ** 2
            elif has_base:
                n_baseline_only += 1
            else:
                n_unlabeled += 1

        actual_acc = (actual_correct / n_actual) if n_actual > 0 else None
        brier = (brier_sum / n_actual) if n_actual > 0 else None
        base_agree = (baseline_correct / n_baseline) if n_baseline > 0 else None

        entry = {
            "hook": hook,
            "swarm_id": swarm_id,
            "source": source,
            "model_arm": model_arm,
            "model": model,
            "n_total": n_total,
            "n_errors": n_errors,
            "n_blocked": n_blocked,
            "n_evaluable": n_evaluable,
            "n_actual_labeled": n_actual,
            "n_baseline_only": n_baseline_only,
            "n_unlabeled": n_unlabeled,
            "actual_correct": actual_correct,
            "actual_accuracy": actual_acc,
            "actual_accuracy_pct": (100.0 * actual_acc) if actual_acc is not None else None,
            "brier": brier,
            "n_baseline_labeled": n_baseline,
            "baseline_agreement": base_agree,
            "baseline_agreement_pct": (100.0 * base_agree) if base_agree is not None else None,
        }
        per_hook_swarm_groups.append(entry)

        rkey = (hook, source, model_arm, model)
        if rkey not in rollup_acc:
            rollup_acc[rkey] = {
                "hook": hook,
                "source": source,
                "model_arm": model_arm,
                "model": model,
                "swarm_count": 0,
                "labeled_swarm_count": 0,
                "n_total": 0,
                "n_errors": 0,
                "n_blocked": 0,
                "n_evaluable": 0,
                "n_actual_labeled": 0,
                "n_baseline_only": 0,
                "n_unlabeled": 0,
                "actual_correct": 0,
                "brier_sum": 0.0,
                "n_baseline_labeled": 0,
                "baseline_correct": 0,
                "swarm_accuracies": [],
                "swarm_briers": [],
            }
        ru = rollup_acc[rkey]
        ru["swarm_count"] += 1
        ru["n_total"] += n_total
        ru["n_errors"] += n_errors
        ru["n_blocked"] += n_blocked
        ru["n_evaluable"] += n_evaluable
        ru["n_actual_labeled"] += n_actual
        ru["n_baseline_only"] += n_baseline_only
        ru["n_unlabeled"] += n_unlabeled
        ru["actual_correct"] += actual_correct
        ru["brier_sum"] += brier_sum
        ru["n_baseline_labeled"] += n_baseline
        ru["baseline_correct"] += baseline_correct
        if actual_acc is not None and brier is not None:
            ru["labeled_swarm_count"] += 1
            ru["swarm_accuracies"].append(actual_acc)
            ru["swarm_briers"].append(brier)

    per_hook_model_rollup: list[dict[str, Any]] = []
    for rkey in sorted(rollup_acc.keys()):
        ru = rollup_acc[rkey]
        na = ru["n_actual_labeled"]
        nb = ru["n_baseline_labeled"]
        sw_accs = ru["swarm_accuracies"]
        sw_briers = ru["swarm_briers"]
        pooled_acc = (ru["actual_correct"] / na) if na > 0 else None
        pooled_brier = (ru["brier_sum"] / na) if na > 0 else None
        macro_acc = (sum(sw_accs) / len(sw_accs)) if sw_accs else None
        macro_brier = (sum(sw_briers) / len(sw_briers)) if sw_briers else None
        base_agree = (ru["baseline_correct"] / nb) if nb > 0 else None
        per_hook_model_rollup.append(
            {
                "hook": ru["hook"],
                "source": ru["source"],
                "model_arm": ru["model_arm"],
                "model": ru["model"],
                "swarm_count": ru["swarm_count"],
                "labeled_swarm_count": ru["labeled_swarm_count"],
                "n_total": ru["n_total"],
                "n_errors": ru["n_errors"],
                "n_blocked": ru["n_blocked"],
                "n_evaluable": ru["n_evaluable"],
                "n_actual_labeled": na,
                "n_baseline_only": ru["n_baseline_only"],
                "n_unlabeled": ru["n_unlabeled"],
                "pooled_actual_accuracy": pooled_acc,
                "pooled_actual_accuracy_pct": (100.0 * pooled_acc) if pooled_acc is not None else None,
                "macro_actual_accuracy": macro_acc,
                "macro_actual_accuracy_pct": (100.0 * macro_acc) if macro_acc is not None else None,
                "pooled_brier": pooled_brier,
                "macro_brier": macro_brier,
                "n_baseline_labeled": nb,
                "baseline_agreement": base_agree,
                "baseline_agreement_pct": (100.0 * base_agree) if base_agree is not None else None,
            }
        )

    return {
        "schema_info": {
            "has_taper_trials_table": has_taper_table,
            "has_observations_table": has_obs_table,
            "has_outcomes_table": has_out_table,
            "has_cost_valid_column": has_cost_valid_col,
            "taper_columns": taper_cols,
            "read_only": True,
        },
        "totals": {
            "taper_trials_total": len(taper_rows),
            "taper_trials_valid": len(valid_trials),
            "cross_category_rejected": len(rejected_trials),
            "observations_total": len(obs_joined_rows),
            "outcomes_total": outcomes_total,
            "outcomes_joined": outcomes_joined,
        },
        "taper_cohorts": {
            "category_isolated": True,
            "rejected_trials": rejected_trials,
            "cohorts_by_category": cohorts_by_category,
            "cohorts": cohorts,
        },
        "srm": {
            "expected_treatment_pct": expected_treatment_pct,
            "alpha": SRM_ALPHA,
            "global_all_modes": compute_two_arm_srm(
                global_ctrl, global_treat, expected_treatment_pct=expected_treatment_pct
            ),
            "global_ab_mode_only": compute_two_arm_srm(
                global_ab_ctrl, global_ab_treat, expected_treatment_pct=expected_treatment_pct
            )
            if (global_ab_ctrl + global_ab_treat) > 0
            else None,
            "cohorts": srm_cohorts,
            "observations_ab_v4xs_share_10pct": compute_two_arm_srm(
                obs_v5xs_n, obs_v4xs_n, expected_treatment_pct=10.0
            )
            if (obs_v5xs_n + obs_v4xs_n) > 0
            else None,
        },
        "hook_calibration": {
            "silent_baseline_fallback": False,
            "by_swarm_and_model": per_hook_swarm_groups,
            "rollup_by_hook_and_model": per_hook_model_rollup,
        },
        "cheap_tier_baseline": cheap_tier_summary,
    }


def open_sqlite_readonly(db_path: Path) -> sqlite3.Connection:
    """Open SQLite strictly read-only via URI mode=ro and PRAGMA query_only=ON."""
    resolved = db_path.resolve()
    if not resolved.exists():
        raise FileNotFoundError(f"SQLite database not found: {db_path}")
    if resolved.is_dir():
        raise IsADirectoryError(f"Expected SQLite database file, got directory: {db_path}")
    uri = f"file:{quote(str(resolved), safe='/')}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    conn.execute("PRAGMA query_only = ON")
    return conn


def analyze_db(
    db_path: str | Path,
    *,
    expected_treatment_pct: float = 50.0,
) -> dict[str, Any]:
    conn = open_sqlite_readonly(Path(db_path))
    try:
        return analyze_connection(conn, expected_treatment_pct=expected_treatment_pct)
    finally:
        conn.close()


def _fmt_opt_pct(val: float | None) -> str:
    return f"{val:.1f}%" if val is not None else "n/a"


def _fmt_opt_float(val: float | None, fmt: str = ".4f") -> str:
    return format(val, fmt) if val is not None else "n/a"


def format_report_text(report: dict[str, Any]) -> str:
    lines: list[str] = []
    si = report["schema_info"]
    tot = report["totals"]
    lines.append("=== Taper & Replay Offline Audit (Read-Only) ===")
    lines.append(
        f"Schema: jev_taper_trials={si['has_taper_trials_table']} "
        f"(cost_valid_col={si['has_cost_valid_column']}), "
        f"jev_observations={si['has_observations_table']}, "
        f"jev_outcomes={si['has_outcomes_table']}"
    )
    lines.append(
        f"Totals: taper_trials={tot['taper_trials_valid']}/{tot['taper_trials_total']} "
        f"(cross_category_rejected={tot['cross_category_rejected']}), "
        f"observations={tot['observations_total']}, "
        f"outcomes={tot['outcomes_total']} (joined={tot['outcomes_joined']})"
    )

    lines.append("")
    lines.append("--- (a) Category-Isolated Taper Cohorts (Dissent-Aware Gen-1, Cost-Truth Filtered) ---")
    for cat in ("thinking_effort", "model_tier"):
        cat_cohorts = report["taper_cohorts"]["cohorts_by_category"].get(cat, [])
        lines.append(f"[{cat}] cohorts={len(cat_cohorts)}")
        if not cat_cohorts:
            lines.append("  (none)")
            continue
        for c in cat_cohorts:
            lines.append(
                f"  Cohort ({c['experiment_id']}, {c['category']}, {c['checkpoint_group']}) "
                f"total={c['total_trials']}"
            )
            arms = [c["control"], *c["treatments"]]
            for a in arms:
                if a["n"] == 0 and a["arm"] == "control":
                    lines.append("    arm=control n=0")
                    continue
                delta_str = ""
                if a.get("deltas_vs_control"):
                    d = a["deltas_vs_control"]
                    delta_str = (
                        f" | vs_ctrl: cost_saved={_fmt_opt_pct(d['cost_saved_pct'])} "
                        f"gen1_da_delta={d['dissent_aware_gen1_accept_delta_pp']:+.1f}pp "
                        f"think_saved={_fmt_opt_pct(d['thinking_token_saved_pct'])}"
                    )
                cost_str = _fmt_opt_float(a["mean_cost_usd"], ".4f")
                lines.append(
                    f"    arm={a['arm']} n={a['n']} (cost_valid={a['n_cost_valid']}, excl={a['n_cost_excluded']}) "
                    f"accept={a['accept_rate_pct']:.1f}% gen1_da={a['dissent_aware_gen1_accept_rate_pct']:.1f}% "
                    f"(raw_gen1={a['raw_gen1_accept_rate_pct']:.1f}%) mean_cost=${cost_str} "
                    f"think_tok={a['mean_thinking_tokens']:.1f} heavy_calls={a['mean_heavy_calls']:.2f}"
                    f"{delta_str}"
                )

    lines.append("")
    lines.append("--- (b) Sample Ratio Mismatch (SRM, stdlib math.erfc, alert p < 0.001) ---")
    srm = report["srm"]
    g_all = srm["global_all_modes"]
    lines.append(
        f"Global (all modes, exp_treat={srm['expected_treatment_pct']:.1f}%): "
        f"ctrl={g_all['control_n']} treat={g_all['treatment_n']} "
        f"chi2={_fmt_opt_float(g_all['chi_square'], '.4f')} "
        f"p={_fmt_opt_float(g_all['p_value'], '.6g')} status={g_all['status']}"
    )
    if srm.get("global_ab_mode_only"):
        g_ab = srm["global_ab_mode_only"]
        lines.append(
            f"Global (mode=ab only): ctrl={g_ab['control_n']} treat={g_ab['treatment_n']} "
            f"chi2={_fmt_opt_float(g_ab['chi_square'], '.4f')} "
            f"p={_fmt_opt_float(g_ab['p_value'], '.6g')} status={g_ab['status']}"
        )
    for sc in srm["cohorts"]:
        sa = sc["all_modes"]
        lines.append(
            f"  Cohort ({sc['experiment_id']}, {sc['category']}, {sc['checkpoint_group']}): "
            f"ctrl={sa['control_n']} treat={sa['treatment_n']} "
            f"chi2={_fmt_opt_float(sa['chi_square'], '.4f')} "
            f"p={_fmt_opt_float(sa['p_value'], '.6g')} [{sa['status']}]"
        )
        if sc.get("ab_mode_only"):
            sab = sc["ab_mode_only"]
            lines.append(
                f"    mode=ab only: ctrl={sab['control_n']} treat={sab['treatment_n']} "
                f"chi2={_fmt_opt_float(sab['chi_square'], '.4f')} "
                f"p={_fmt_opt_float(sab['p_value'], '.6g')} [{sab['status']}]"
            )

    lines.append("")
    lines.append("--- (c) Per-Hook Calibration by SwarmID & Model (NO silent baseline fallback) ---")
    groups = report["hook_calibration"]["by_swarm_and_model"]
    if not groups:
        lines.append("  (no observations)")
    else:
        for g in groups:
            lines.append(
                f"  hook={g['hook']} swarm={g['swarm_id']} src={g['source']} "
                f"arm={g['model_arm']} model={g['model']} "
                f"n={g['n_total']} (err={g['n_errors']} blk={g['n_blocked']} "
                f"actual_n={g['n_actual_labeled']} base_only={g['n_baseline_only']} unlbl={g['n_unlabeled']}) "
                f"actual_acc={_fmt_opt_pct(g['actual_accuracy_pct'])} "
                f"brier={_fmt_opt_float(g['brier'], '.4f')} "
                f"base_agree={_fmt_opt_pct(g['baseline_agreement_pct'])}"
            )
        lines.append("  Rollup by (hook, source, model):")
        for r in report["hook_calibration"]["rollup_by_hook_and_model"]:
            lines.append(
                f"    hook={r['hook']} src={r['source']} arm={r['model_arm']} model={r['model']} "
                f"swarms={r['labeled_swarm_count']}/{r['swarm_count']} actual_n={r['n_actual_labeled']} "
                f"base_only={r['n_baseline_only']} macro_acc={_fmt_opt_pct(r['macro_actual_accuracy_pct'])} "
                f"pooled_acc={_fmt_opt_pct(r['pooled_actual_accuracy_pct'])} "
                f"pooled_brier={_fmt_opt_float(r['pooled_brier'], '.4f')}"
            )

    lines.append("")
    lines.append("--- (d) Rank-1 / Cheap-Tier Baseline Summary (DESCRIPTIVE ONLY) ---")
    for bname, b in report["cheap_tier_baseline"]["buckets"].items():
        lines.append(
            f"  {bname}: [DESCRIPTIVE] n={b['n']} accept={_fmt_opt_pct(b['accept_rate_pct'])} "
            f"gen1_da={_fmt_opt_pct(b['dissent_aware_gen1_accept_rate_pct'])} "
            f"rule3_upper95={_fmt_opt_pct(b['rule_of_three_upper_95_failure_pct'])}"
        )
        for w in b["warnings"]:
            lines.append(f"    WARNING: {w}")

    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Read-only offline audit of jev_shadow.db taper trials and decision hooks."
    )
    parser.add_argument("--db", required=True, help="Path to jev_shadow.db SQLite file")
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit full JSON report to stdout instead of formatted text",
    )
    parser.add_argument(
        "--expected-treatment-pct",
        type=float,
        default=50.0,
        help="Expected treatment allocation percentage for SRM chi-square test (default: 50.0)",
    )
    args = parser.parse_args(argv)

    try:
        report = analyze_db(
            args.db, expected_treatment_pct=args.expected_treatment_pct
        )
    except Exception as exc:  # noqa: BLE001
        print(f"error: {exc}", file=sys.stderr)
        return 2

    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
    else:
        print(format_report_text(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
