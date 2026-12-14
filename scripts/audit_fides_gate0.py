#!/usr/bin/env python3
"""Zero-token offline Gate-0 feasibility audit for E-t08-0 (Fides/Vestigium).

Strictly read-only offline evaluator operating inside a single operator trust
domain. Never edits router state and never uses model names as live routing
weights.

Reads either:
  - a SQLite jev_shadow.db via read-only URI (?mode=ro), inspecting
    jev_taper_trials, jev_observations, and jev_outcomes; or
  - a generic JSONL export of attempt records (--input-jsonl).

Evaluates E-t08-0 Gate-0 early-kill criteria:
  - F1 sparsity: fraction of held-out attempts whose (model, task_kind, domain)
    cell has >= --min-cell-attempts (default 30) in the chronological training
    split (KILL_EARLY if < 0.30).
  - F5 label stability: fraction of repeated/re-evaluated attempt keys whose
    terminal outcome label flipped across generations/re-checks/observations
    (KILL_EARLY if > 0.05).

Also reports the training cell-coverage histogram, infra/remote-unbilled share,
and overall Gate-0 verdict (PASS_TO_E_T08_1, KILL_EARLY, or INSUFFICIENT_DATA).
"""

from __future__ import annotations

import argparse
from collections import defaultdict
import contextlib
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re
import sqlite3
import sys
from typing import Any

SCHEMA_VERSION = "nectere.fides.gate0_audit/v1"
DEFAULT_MIN_CELL_ATTEMPTS = 30
DEFAULT_TRAIN_FRAC = 0.70
F1_KILL_BELOW = 0.30
F5_KILL_ABOVE = 0.05

VERDICT_PASS = "PASS_TO_E_T08_1"
VERDICT_KILL = "KILL_EARLY"
VERDICT_INSUFFICIENT = "INSUFFICIENT_DATA"

SINGLE_OPERATOR_DOMAIN_DISCLAIMER = (
    "Single-operator trust domain only. This offline Gate-0 audit is strictly "
    "read-only and makes zero router edits; model names are used solely as "
    "offline audit cell keys and are NEVER used as live routing weights or "
    "cross-operator portable priors."
)

_GEN_SUFFIX_RE = re.compile(
    r"(?::gen?|:attempt|:recheck|#recheck|-gen?|-attempt|-recheck)[_-]?[0-9]+$",
    re.IGNORECASE,
)
_NOTE_KV_RE = re.compile(
    r"\b(archetype|task_kind|domain)\s*=\s*([A-Za-z0-9_.:/-]+)",
    re.IGNORECASE,
)

_OUTCOME_ALIASES = {
    "accept": "accepted",
    "accepted": "accepted",
    "reject": "rejected",
    "rejected": "rejected",
    "skip": "skipped",
    "skipped": "skipped",
    "cancel": "cancelled",
    "canceled": "cancelled",
    "cancelled": "cancelled",
    "supersede": "superseded",
    "superseded": "superseded",
    "incomplete": "incomplete",
}

_INFRA_NOTE_TOKENS = (
    "infra_retry",
    "infra_failure",
    "infra_error",
    "infra_exhausted",
    "circuit_breaker",
    "context deadline",
    "deadline exceeded",
    "transport_error",
    "unavailable",
)

_REMOTE_UNBILLED_TOKENS = (
    "remote_tokens_unavailable",
    "remote_total_tokens_only",
    "remote_unbilled",
)

_HISTOGRAM_BUCKETS: tuple[tuple[str, int, int | None], ...] = (
    ("0 (unseen in train)", 0, 0),
    ("1", 1, 1),
    ("2-4", 2, 4),
    ("5-9", 5, 9),
    ("10-29", 10, 29),
    ("30-99", 30, 99),
    ("100+", 100, None),
)


@dataclass(frozen=True)
class AttemptRecord:
    """Canonical offline attempt record normalized from SQLite or JSONL."""

    source_table: str
    attempt_id: str
    attempt_key: str
    model: str
    task_kind: str
    domain: str
    timestamp_ns: int
    outcome_label: str | None
    is_infra: bool
    is_remote_unbilled: bool
    generation: int
    source_seq: int

    @property
    def cell(self) -> tuple[str, str, str]:
        return (self.model, self.task_kind, self.domain)

    @property
    def sort_key(self) -> tuple[int, str, str, int]:
        return (self.timestamp_ns, self.attempt_id, self.source_table, self.source_seq)


def _norm_token(value: Any, fallback: str = "unknown") -> str:
    if value is None:
        return fallback
    text = str(value).strip().lower()
    return text if text else fallback


def _first_nonempty_str(mapping: dict[str, Any], keys: tuple[str, ...]) -> str:
    for key in keys:
        val = mapping.get(key)
        if val is None:
            continue
        text = str(val).strip()
        if text:
            return text
    return ""


def _parse_int(value: Any, default: int = 0) -> int:
    if value is None or isinstance(value, bool):
        return int(value) if isinstance(value, bool) else default
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return default
        return int(value)
    text = str(value).strip()
    if not text:
        return default
    try:
        return int(float(text))
    except ValueError:
        return default


def _parse_float(value: Any, default: float = 0.0) -> float:
    if value is None or isinstance(value, bool):
        return default
    try:
        num = float(value)
    except (TypeError, ValueError):
        return default
    if math.isnan(num) or math.isinf(num):
        return default
    return num


def _parse_bool_optional(value: Any) -> bool | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
            return None
        return value != 0
    text = str(value).strip().lower()
    if text in ("1", "true", "yes", "y", "t"):
        return True
    if text in ("0", "false", "no", "n", "f"):
        return False
    return None


def _norm_outcome_str(raw: str) -> str | None:
    norm = raw.strip().lower()
    if not norm:
        return None
    return _OUTCOME_ALIASES.get(norm, norm)


def _strip_gen_suffix(identifier: str) -> str:
    return _GEN_SUFFIX_RE.sub("", identifier.strip())


def _parse_note_kv(notes: str) -> dict[str, str]:
    out: dict[str, str] = {}
    if not notes:
        return out
    for match in _NOTE_KV_RE.finditer(notes):
        out[match.group(1).lower()] = match.group(2).strip().lower()
    return out


def _has_infra_signal(text: str) -> bool:
    if not text:
        return False
    lower = text.lower()
    for tok in _REMOTE_UNBILLED_TOKENS:
        lower = lower.replace(tok, " ")
    return any(tok in lower for tok in _INFRA_NOTE_TOKENS)


def _has_remote_unbilled_signal(notes: str) -> bool:
    if not notes:
        return False
    lower = notes.lower()
    return any(tok in lower for tok in _REMOTE_UNBILLED_TOKENS)


def _parse_timestamp_value(raw: Any, field_name: str) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        if isinstance(raw, float) and (math.isnan(raw) or math.isinf(raw)):
            return None
        val = float(raw)
        lname = field_name.lower()
        if lname.endswith("_ns"):
            return int(val)
        if lname.endswith("_ms"):
            return int(val * 1_000_000)
        if lname.endswith("_us"):
            return int(val * 1_000)
        abs_val = abs(val)
        if abs_val >= 1e17:
            return int(val)
        if abs_val >= 1e14:
            return int(val * 1_000)
        if abs_val >= 1e11:
            return int(val * 1_000_000)
        return int(val * 1_000_000_000)
    text = str(raw).strip()
    if not text:
        return None
    try:
        num = float(text)
        return _parse_timestamp_value(num, field_name)
    except ValueError:
        pass
    iso = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        dt = datetime.fromisoformat(iso)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1_000_000_000)


def _extract_timestamp_ns(obj: dict[str, Any]) -> int:
    for field in (
        "created_at_ns",
        "completed_at_ns",
        "started_at_ns",
        "timestamp_ns",
        "ts_ns",
        "timestamp_ms",
        "ts_ms",
        "created_at",
        "completed_at",
        "started_at",
        "timestamp",
        "ts",
        "time",
        "at",
    ):
        if field in obj:
            parsed = _parse_timestamp_value(obj[field], field)
            if parsed is not None:
                return parsed
    return 0


def _table_columns(conn: sqlite3.Connection, table_name: str) -> set[str]:
    rows = conn.execute(f"PRAGMA table_info({table_name})").fetchall()
    return {str(row[1]) for row in rows}


def _select_rows_as_dicts(
    conn: sqlite3.Connection, table_name: str, wanted_cols: tuple[str, ...]
) -> list[dict[str, Any]]:
    available = _table_columns(conn, table_name)
    cols = [c for c in wanted_cols if c in available]
    if not cols:
        return []
    col_sql = ", ".join(cols)
    cursor = conn.execute(f"SELECT {col_sql} FROM {table_name}")
    out: list[dict[str, Any]] = []
    for row in cursor:
        out.append(dict(zip(cols, row)))
    return out


def _extract_switch_decision_ids(switches_json: str) -> set[str]:
    ids: set[str] = set()
    raw = switches_json.strip()
    if not raw:
        return ids
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return ids
    if not isinstance(parsed, list):
        return ids
    for item in parsed:
        if isinstance(item, dict):
            did = str(item.get("decision_id") or "").strip()
            if did:
                ids.add(did)
    return ids


def _build_taper_trial_record(
    row: dict[str, Any], seq: int
) -> tuple[AttemptRecord, set[str]]:
    trial_id = str(row.get("trial_id") or "").strip()
    swarm_id = str(row.get("swarm_id") or "").strip()
    task_name = str(row.get("task_name") or "").strip()
    category = str(row.get("category") or "").strip()
    checkpoint_group = str(row.get("checkpoint_group") or "").strip()
    strategy = str(row.get("strategy") or "").strip()
    start_profile = str(row.get("start_profile") or "").strip()
    initial_model = str(row.get("initial_model") or "").strip()
    final_model = str(row.get("final_model") or "").strip()
    start_decision_id = str(row.get("start_decision_id") or "").strip()
    outcome_status = str(row.get("outcome_status") or "").strip()
    notes = str(row.get("notes") or "").strip()
    switches_json = str(row.get("switches_json") or "").strip()
    experiment_id = str(row.get("experiment_id") or "").strip()

    note_kv = _parse_note_kv(notes)

    model = _norm_token(final_model or initial_model, "unknown")

    if "archetype" in note_kv or "task_kind" in note_kv:
        task_kind = _norm_token(note_kv.get("archetype") or note_kv.get("task_kind"))
    elif strategy and strategy.lower() not in ("model_tier", "thinking_only", "auto"):
        task_kind = _norm_token(
            f"{strategy}/{start_profile}" if start_profile else strategy
        )
    elif start_profile:
        task_kind = _norm_token(start_profile)
    elif task_name:
        task_kind = _norm_token(task_name)
    elif strategy:
        task_kind = _norm_token(strategy)
    else:
        task_kind = "unknown"

    if "domain" in note_kv:
        domain = _norm_token(note_kv["domain"])
    elif category and checkpoint_group and category.lower() != checkpoint_group.lower():
        domain = _norm_token(f"{category}/{checkpoint_group}")
    elif category or checkpoint_group:
        domain = _norm_token(category or checkpoint_group)
    elif experiment_id:
        domain = _norm_token(experiment_id)
    else:
        domain = "unknown"

    outcome_label = _norm_outcome_str(outcome_status)
    if outcome_label is None:
        accepted_flag = _parse_int(row.get("accepted"), 0) != 0
        gen1_flag = _parse_int(row.get("gen1_accepted"), 0) != 0
        outcome_label = "accepted" if (accepted_flag or gen1_flag) else "rejected"

    created_ns = _parse_int(row.get("created_at_ns"), 0)
    completed_ns = _parse_int(row.get("completed_at_ns"), 0)
    started_ns = _parse_int(row.get("started_at_ns"), 0)
    timestamp_ns = created_ns or completed_ns or started_ns

    if swarm_id and task_name:
        attempt_key = f"trial:{swarm_id}:{task_name}"
    elif trial_id:
        stripped = _strip_gen_suffix(trial_id)
        attempt_key = f"trial:{stripped or trial_id}"
    else:
        attempt_key = f"trial:row:{seq}"

    cost_usd = _parse_float(row.get("cost_estimate_usd"), 0.0)
    total_tokens = _parse_int(row.get("total_tokens"), 0)
    input_tokens = _parse_int(row.get("input_tokens"), 0)
    output_tokens = _parse_int(row.get("output_tokens"), 0)
    total_calls = _parse_int(row.get("total_model_calls"), 0)
    has_usage = total_tokens > 0 or input_tokens > 0 or output_tokens > 0 or total_calls > 0

    is_remote_unbilled = _has_remote_unbilled_signal(notes) or (
        cost_usd <= 0.0 and has_usage
    )
    is_infra = _has_infra_signal(notes) or _has_infra_signal(outcome_status)

    linked_ids = _extract_switch_decision_ids(switches_json)
    if start_decision_id:
        linked_ids.add(start_decision_id)

    rec = AttemptRecord(
        source_table="jev_taper_trials",
        attempt_id=trial_id or f"trial-{seq:09d}",
        attempt_key=attempt_key,
        model=model,
        task_kind=task_kind,
        domain=domain,
        timestamp_ns=timestamp_ns,
        outcome_label=outcome_label,
        is_infra=is_infra,
        is_remote_unbilled=is_remote_unbilled,
        generation=_parse_int(row.get("generation"), 0),
        source_seq=seq,
    )
    return rec, linked_ids


def _observation_attempt_key(
    hook: str,
    decision_id: str,
    swarm_id: str,
    task_name: str,
    run_id: str,
    node_id: str,
    input_digest: str,
    seq: int,
) -> str:
    h = _norm_token(hook, "obs")
    if swarm_id and task_name:
        return f"obs:{h}:{swarm_id}:{task_name}"
    if run_id and node_id:
        return f"obs:{h}:run:{run_id}:{node_id}"
    if input_digest:
        return f"obs:{h}:digest:{input_digest}"
    if decision_id:
        return f"obs:{h}:id:{_strip_gen_suffix(decision_id) or decision_id}"
    return f"obs:{h}:row:{seq}"


def _observation_outcome_label(out_row: dict[str, Any] | None) -> str | None:
    if not out_row:
        return None
    actual_label = str(out_row.get("actual_label") or "").strip()
    if actual_label:
        return _norm_outcome_str(actual_label)
    actual_bool = _parse_bool_optional(out_row.get("actual_bool"))
    if actual_bool is not None:
        return "true" if actual_bool else "false"
    outcome_success = _parse_bool_optional(out_row.get("outcome_success"))
    if outcome_success is not None:
        return "success" if outcome_success else "failure"
    return None


def _build_observation_record(
    obs_row: dict[str, Any], out_row: dict[str, Any] | None, seq: int
) -> AttemptRecord:
    decision_id = str(obs_row.get("decision_id") or "").strip()
    hook = str(obs_row.get("hook") or "").strip()
    question_id = str(obs_row.get("question_id") or "").strip()
    question_type = str(obs_row.get("question_type") or "").strip()
    model = _norm_token(obs_row.get("model"), "unknown")
    ab_group = str(obs_row.get("ab_group") or "").strip()
    swarm_id = str(obs_row.get("swarm_id") or "").strip()
    task_name = str(obs_row.get("task_name") or "").strip()
    run_id = str(obs_row.get("run_id") or "").strip()
    node_id = str(obs_row.get("node_id") or "").strip()
    input_digest = str(obs_row.get("input_digest") or "").strip()
    error_text = str(obs_row.get("error_text") or "").strip()
    block_reason = str(obs_row.get("block_reason") or "").strip()
    blocked = _parse_int(obs_row.get("blocked"), 0) != 0
    out_notes = str((out_row or {}).get("notes") or "").strip()

    if hook and question_id and hook.lower() != question_id.lower():
        task_kind = _norm_token(f"{hook}/{question_id}")
    elif hook or question_id:
        task_kind = _norm_token(hook or question_id)
    elif task_name:
        task_kind = _norm_token(task_name)
    else:
        task_kind = "unknown"

    domain = _norm_token(question_type or ab_group, "unknown")

    created_ns = _parse_int(obs_row.get("created_at_ns"), 0)
    if created_ns <= 0 and out_row:
        created_ns = _parse_int(out_row.get("created_at_ns"), 0)

    attempt_key = _observation_attempt_key(
        hook, decision_id, swarm_id, task_name, run_id, node_id, input_digest, seq
    )
    outcome_label = _observation_outcome_label(out_row)

    is_infra = bool(error_text or blocked or block_reason or _has_infra_signal(out_notes))
    is_remote_unbilled = _has_remote_unbilled_signal(out_notes)

    return AttemptRecord(
        source_table="jev_observations",
        attempt_id=decision_id or f"obs-{seq:09d}",
        attempt_key=attempt_key,
        model=model,
        task_kind=task_kind,
        domain=domain,
        timestamp_ns=created_ns,
        outcome_label=outcome_label,
        is_infra=is_infra,
        is_remote_unbilled=is_remote_unbilled,
        generation=0,
        source_seq=seq,
    )


def load_attempts_from_sqlite(db_path: Path) -> tuple[list[AttemptRecord], list[tuple[str, str]], dict[str, Any]]:
    """Read jev_taper_trials / jev_observations / jev_outcomes strictly read-only."""
    if not db_path.exists():
        raise FileNotFoundError(f"SQLite database does not exist: {db_path}")
    if not db_path.is_file():
        raise ValueError(f"SQLite path is not a file: {db_path}")

    uri = f"{db_path.resolve().as_uri()}?mode=ro"
    taper_cols = (
        "trial_id",
        "experiment_id",
        "category",
        "checkpoint_group",
        "arm",
        "swarm_id",
        "task_name",
        "mode",
        "strategy",
        "start_profile",
        "initial_model",
        "final_model",
        "start_decision_id",
        "outcome_status",
        "notes",
        "switches_json",
        "cost_estimate_usd",
        "total_tokens",
        "input_tokens",
        "output_tokens",
        "thinking_tokens",
        "total_model_calls",
        "generation",
        "accepted",
        "gen1_accepted",
        "started_at_ns",
        "completed_at_ns",
        "created_at_ns",
    )
    obs_cols = (
        "decision_id",
        "hook",
        "question_id",
        "question_type",
        "model",
        "ab_group",
        "fallback_used",
        "swarm_id",
        "task_name",
        "run_id",
        "node_id",
        "predicted_label",
        "predicted_bool",
        "latency_ms",
        "input_tokens",
        "blocked",
        "block_reason",
        "error_text",
        "input_digest",
        "created_at_ns",
    )
    out_cols = (
        "decision_id",
        "hook",
        "baseline_label",
        "baseline_bool",
        "actual_label",
        "actual_bool",
        "outcome_success",
        "notes",
        "created_at_ns",
    )

    with contextlib.closing(sqlite3.connect(uri, uri=True)) as conn:
        tables = {
            str(row[0])
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        taper_rows = (
            _select_rows_as_dicts(conn, "jev_taper_trials", taper_cols)
            if "jev_taper_trials" in tables
            else []
        )
        obs_rows = (
            _select_rows_as_dicts(conn, "jev_observations", obs_cols)
            if "jev_observations" in tables
            else []
        )
        outcome_rows = (
            _select_rows_as_dicts(conn, "jev_outcomes", out_cols)
            if "jev_outcomes" in tables
            else []
        )

    outcomes_by_decision: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in outcome_rows:
        did = str(row.get("decision_id") or "").strip()
        if did:
            outcomes_by_decision[did].append(row)

    attempts: list[AttemptRecord] = []
    linked_decision_ids: set[str] = set()
    trial_swarm_tasks: set[tuple[str, str]] = set()
    seq = 0

    for row in taper_rows:
        rec, linked = _build_taper_trial_record(row, seq)
        seq += 1
        attempts.append(rec)
        linked_decision_ids.update(linked)
        swm = str(row.get("swarm_id") or "").strip()
        tn = str(row.get("task_name") or "").strip()
        if swm and tn:
            trial_swarm_tasks.add((swm, tn))

    extra_obs_f5: list[tuple[str, str]] = []
    obs_decision_ids: set[str] = set()
    linked_obs_merged = 0

    for obs_row in obs_rows:
        did = str(obs_row.get("decision_id") or "").strip()
        if did:
            obs_decision_ids.add(did)
        hook = str(obs_row.get("hook") or "").strip().lower()
        swm = str(obs_row.get("swarm_id") or "").strip()
        tn = str(obs_row.get("task_name") or "").strip()
        out_list = outcomes_by_decision.get(did, []) if did else []
        out_row = out_list[-1] if out_list else None
        obs_rec = _build_observation_record(obs_row, out_row, seq)
        seq += 1

        is_linked_trial_obs = bool(did and did in linked_decision_ids) or (
            hook in ("task_start_router", "model_taper")
            and bool(swm and tn and (swm, tn) in trial_swarm_tasks)
        )
        if is_linked_trial_obs:
            linked_obs_merged += 1
            for extra_out in out_list:
                lbl = _observation_outcome_label(extra_out)
                if lbl is not None:
                    extra_obs_f5.append((obs_rec.attempt_key, lbl))
            continue

        for extra_out in out_list[:-1]:
            lbl = _observation_outcome_label(extra_out)
            if lbl is not None:
                extra_obs_f5.append((obs_rec.attempt_key, lbl))
        attempts.append(obs_rec)

    orphan_outcomes = sum(
        1
        for did in outcomes_by_decision
        if did not in obs_decision_ids and did not in linked_decision_ids
    )

    present_tables = [
        name
        for name in ("jev_taper_trials", "jev_observations", "jev_outcomes")
        if name in tables
    ]
    source_meta = {
        "kind": "sqlite_ro",
        "path": str(db_path),
        "tables_present": present_tables,
        "row_counts": {
            "jev_taper_trials": len(taper_rows),
            "jev_observations": len(obs_rows),
            "jev_outcomes": len(outcome_rows),
            "linked_observations_merged": linked_obs_merged,
            "orphan_outcomes": orphan_outcomes,
        },
    }
    return attempts, extra_obs_f5, source_meta


def _flatten_jsonl_record(raw_obj: dict[str, Any]) -> dict[str, Any]:
    """Flatten optional Observation/Outcome or trial wrappers into one dict."""
    obs = raw_obj.get("Observation") or raw_obj.get("observation")
    out = raw_obj.get("Outcome") or raw_obj.get("outcome")
    trial = raw_obj.get("Trial") or raw_obj.get("trial")

    merged: dict[str, Any] = {}
    if isinstance(trial, dict):
        merged.update(trial)
    if isinstance(obs, dict):
        merged.update(obs)
    if isinstance(out, dict):
        for key, val in out.items():
            if key not in merged or merged[key] in (None, ""):
                merged[key] = val
    for key, val in raw_obj.items():
        if key in ("Observation", "observation", "Outcome", "outcome", "Trial", "trial"):
            if isinstance(val, dict):
                continue
        merged[key] = val
    return merged


def _build_jsonl_record(raw_obj: dict[str, Any], seq: int) -> AttemptRecord:
    obj = _flatten_jsonl_record(raw_obj)

    sentinel_id = f"jsonl-{seq:09d}"
    attempt_id = _first_nonempty_str(
        obj, ("attempt_id", "trial_id", "decision_id", "id", "claim_id")
    ) or sentinel_id
    swarm_id = _first_nonempty_str(obj, ("swarm_id", "swarm"))
    task_id = _first_nonempty_str(obj, ("task_id",))
    task_name = _first_nonempty_str(obj, ("task_name", "node_name"))
    claim_id = _first_nonempty_str(obj, ("claim_id",))
    run_id = _first_nonempty_str(obj, ("run_id",))
    node_id = _first_nonempty_str(obj, ("node_id",))
    input_digest = _first_nonempty_str(obj, ("input_digest",))
    hook = _first_nonempty_str(obj, ("hook",))

    model = _norm_token(
        _first_nonempty_str(
            obj,
            (
                "model",
                "final_model",
                "initial_model",
                "used_model",
                "model_id",
                "model_enum",
                "model_label",
            ),
        ),
        "unknown",
    )

    notes = _first_nonempty_str(obj, ("notes", "note"))
    note_kv = _parse_note_kv(notes)

    raw_kind = _first_nonempty_str(
        obj,
        (
            "archetype",
            "task_kind",
            "kind",
            "hook",
            "role",
            "strategy",
            "start_profile",
            "task_type",
            "question_id",
        ),
    ) or note_kv.get("archetype") or note_kv.get("task_kind") or ""
    has_explicit_kind = bool(raw_kind)
    task_kind = _norm_token(raw_kind or task_name, "unknown")

    explicit_domain = _first_nonempty_str(
        obj, ("domain", "area", "cohort")
    ) or note_kv.get("domain") or ""
    category = _first_nonempty_str(obj, ("category",))
    checkpoint_group = _first_nonempty_str(obj, ("checkpoint_group",))
    question_type = _first_nonempty_str(obj, ("question_type",))
    if explicit_domain:
        domain = _norm_token(explicit_domain)
    elif category and checkpoint_group and category.lower() != checkpoint_group.lower():
        domain = _norm_token(f"{category}/{checkpoint_group}")
    elif category or checkpoint_group or question_type:
        domain = _norm_token(category or checkpoint_group or question_type)
    else:
        domain = "unknown"

    outcome_label: str | None = None
    raw_outcome = _first_nonempty_str(
        obj,
        (
            "outcome_label",
            "terminal_outcome",
            "outcome_status",
            "actual_label",
            "outcome",
            "status",
            "label",
            "verdict",
        ),
    )
    if raw_outcome:
        outcome_label = _norm_outcome_str(raw_outcome)
    else:
        for bkey in ("accepted", "passed", "gen1_accepted"):
            if bkey in obj:
                bval = _parse_bool_optional(obj.get(bkey))
                if bval is not None:
                    outcome_label = "accepted" if bval else "rejected"
                    break
        if outcome_label is None and "actual_bool" in obj:
            bval = _parse_bool_optional(obj.get("actual_bool"))
            if bval is not None:
                outcome_label = "true" if bval else "false"
        if outcome_label is None:
            for skey in ("outcome_success", "success"):
                if skey in obj:
                    bval = _parse_bool_optional(obj.get(skey))
                    if bval is not None:
                        outcome_label = "success" if bval else "failure"
                        break

    explicit_key = _first_nonempty_str(
        obj, ("attempt_key", "dedup_key", "recheck_key", "key")
    )
    if explicit_key:
        attempt_key = explicit_key
    elif claim_id:
        attempt_key = f"claim:{claim_id}"
    elif swarm_id and (task_id or task_name):
        target = task_id or task_name
        attempt_key = f"obs:{hook.lower()}:{swarm_id}:{target}" if hook else f"task:{swarm_id}:{target}"
    elif task_id:
        attempt_key = f"task:{task_id}"
    elif run_id and node_id:
        attempt_key = f"run:{run_id}:{node_id}"
    elif input_digest:
        attempt_key = (
            f"digest:{hook.lower()}:{input_digest}" if hook else f"digest:{input_digest}"
        )
    elif has_explicit_kind and task_name:
        attempt_key = f"task_name:{task_name}"
    elif attempt_id != sentinel_id:
        attempt_key = f"id:{_strip_gen_suffix(attempt_id) or attempt_id}"
    else:
        attempt_key = f"jsonl:row:{seq}"

    timestamp_ns = _extract_timestamp_ns(obj)

    error_text = _first_nonempty_str(obj, ("error_text", "error", "block_reason"))
    blocked = _parse_bool_optional(obj.get("blocked")) is True
    infra_flag = any(
        _parse_bool_optional(obj.get(k)) is True
        for k in ("infra", "is_infra", "infra_failure", "infra_retry")
    )
    unbilled_flag = any(
        _parse_bool_optional(obj.get(k)) is True
        for k in ("remote_unbilled", "is_remote_unbilled", "unbilled", "tokens_unavailable")
    )
    is_remote = _parse_bool_optional(obj.get("is_remote")) is True
    cost_usd = _parse_float(
        obj.get("cost_estimate_usd") if "cost_estimate_usd" in obj else obj.get("cost_usd"),
        0.0,
    )
    total_tokens = _parse_int(obj.get("total_tokens"), 0)
    input_tokens = _parse_int(obj.get("input_tokens"), 0)
    output_tokens = _parse_int(obj.get("output_tokens"), 0)
    total_calls = _parse_int(obj.get("total_model_calls"), 0)
    has_usage = total_tokens > 0 or input_tokens > 0 or output_tokens > 0 or total_calls > 0
    has_cost_field = "cost_estimate_usd" in obj or "cost_usd" in obj

    is_infra = bool(
        infra_flag
        or blocked
        or error_text
        or _has_infra_signal(notes)
        or _has_infra_signal(raw_outcome)
    )
    is_remote_unbilled = bool(
        unbilled_flag
        or _has_remote_unbilled_signal(notes)
        or (is_remote and cost_usd <= 0.0)
        or (has_cost_field and cost_usd <= 0.0 and has_usage)
    )

    return AttemptRecord(
        source_table="jsonl",
        attempt_id=attempt_id,
        attempt_key=attempt_key,
        model=model,
        task_kind=task_kind,
        domain=domain,
        timestamp_ns=timestamp_ns,
        outcome_label=outcome_label,
        is_infra=is_infra,
        is_remote_unbilled=is_remote_unbilled,
        generation=_parse_int(obj.get("generation"), 0),
        source_seq=seq,
    )


def load_attempts_from_jsonl(jsonl_path: Path) -> tuple[list[AttemptRecord], list[tuple[str, str]], dict[str, Any]]:
    """Read a generic JSONL export of attempt records."""
    if not jsonl_path.exists():
        raise FileNotFoundError(f"JSONL file does not exist: {jsonl_path}")
    if not jsonl_path.is_file():
        raise ValueError(f"JSONL path is not a file: {jsonl_path}")

    attempts: list[AttemptRecord] = []
    line_count = 0
    with jsonl_path.open("r", encoding="utf-8") as fh:
        for line_no, raw_line in enumerate(fh, start=1):
            stripped = raw_line.strip()
            if not stripped:
                continue
            line_count += 1
            try:
                parsed = json.loads(stripped)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"{jsonl_path}:{line_no}: invalid JSON: {exc}"
                ) from exc
            if not isinstance(parsed, dict):
                raise ValueError(
                    f"{jsonl_path}:{line_no}: expected JSON object per line"
                )
            attempts.append(_build_jsonl_record(parsed, line_count - 1))

    source_meta = {
        "kind": "jsonl",
        "path": str(jsonl_path),
        "tables_present": [],
        "row_counts": {
            "jsonl_records": len(attempts),
        },
    }
    return attempts, [], source_meta


def _bucket_for_train_count(count: int) -> str:
    for label, lo, hi in _HISTOGRAM_BUCKETS:
        if count >= lo and (hi is None or count <= hi):
            return label
    return "100+"


def evaluate_gate0(
    attempts: list[AttemptRecord],
    extra_obs_f5: list[tuple[str, str]],
    source_meta: dict[str, Any],
    *,
    min_cell_attempts: int = DEFAULT_MIN_CELL_ATTEMPTS,
    train_frac: float = DEFAULT_TRAIN_FRAC,
) -> dict[str, Any]:
    """Compute E-t08-0 Gate-0 metrics, histogram, infra share, and verdict."""
    if min_cell_attempts < 1:
        raise ValueError(f"min_cell_attempts must be >= 1, got {min_cell_attempts}")
    if not (0.0 < train_frac < 1.0) or math.isnan(train_frac) or math.isinf(train_frac):
        raise ValueError(f"train_frac must be strictly in (0, 1), got {train_frac}")

    ordered = sorted(attempts, key=lambda rec: rec.sort_key)
    total = len(ordered)

    if total == 0:
        histogram = [
            {
                "bucket": label,
                "min_train_attempts": lo,
                "max_train_attempts": hi,
                "cell_count": 0,
                "train_attempts": 0,
                "heldout_attempts": 0,
                "heldout_share": 0.0,
            }
            for label, lo, hi in _HISTOGRAM_BUCKETS
        ]
        return {
            "schema": SCHEMA_VERSION,
            "experiment": "E-t08-0",
            "trust_domain_boundary": "single_operator_domain",
            "single_operator_domain_disclaimer": SINGLE_OPERATOR_DOMAIN_DISCLAIMER,
            "read_only": True,
            "uses_model_names_as_live_routing_weights": False,
            "source": source_meta,
            "parameters": {
                "min_cell_attempts": min_cell_attempts,
                "train_frac": train_frac,
                "f1_kill_below": F1_KILL_BELOW,
                "f5_kill_above": F5_KILL_ABOVE,
            },
            "verdict": VERDICT_INSUFFICIENT,
            "kill_reasons": [],
            "totals": {
                "total_attempts": 0,
                "labeled_attempts": 0,
                "unlabeled_attempts": 0,
                "train_attempts": 0,
                "heldout_attempts": 0,
                "total_cells": 0,
                "train_cells": 0,
                "heldout_cells": 0,
            },
            "f1_sparsity": {
                "min_cell_attempts": min_cell_attempts,
                "dense_train_cells": 0,
                "heldout_attempts": 0,
                "heldout_covered_attempts": 0,
                "heldout_unseen_cell_attempts": 0,
                "heldout_coverage": 0.0,
                "kill_threshold": F1_KILL_BELOW,
                "killed": False,
            },
            "f5_label_stability": {
                "distinct_attempt_keys": 0,
                "repeated_attempt_keys": 0,
                "flipped_attempt_keys": 0,
                "label_instability_rate": 0.0,
                "kill_threshold": F5_KILL_ABOVE,
                "killed": False,
            },
            "infra_remote_unbilled": {
                "affected_attempts": 0,
                "share": 0.0,
                "infra_error_or_blocked_attempts": 0,
                "remote_unbilled_attempts": 0,
            },
            "cell_coverage_histogram": histogram,
            "top_cells": [],
        }

    if total == 1:
        split_idx = 0
    else:
        split_idx = max(1, min(total - 1, int(math.floor(total * train_frac + 1e-12))))

    train = ordered[:split_idx]
    heldout = ordered[split_idx:]

    train_cell_counts: dict[tuple[str, str, str], int] = defaultdict(int)
    heldout_cell_counts: dict[tuple[str, str, str], int] = defaultdict(int)
    for rec in train:
        train_cell_counts[rec.cell] += 1
    for rec in heldout:
        heldout_cell_counts[rec.cell] += 1

    all_cells = set(train_cell_counts) | set(heldout_cell_counts)
    dense_cells = {
        cell for cell, cnt in train_cell_counts.items() if cnt >= min_cell_attempts
    }
    heldout_covered = sum(1 for rec in heldout if rec.cell in dense_cells)
    heldout_unseen = sum(
        1 for rec in heldout if train_cell_counts.get(rec.cell, 0) == 0
    )
    f1_coverage = (heldout_covered / len(heldout)) if heldout else 0.0
    f1_killed = f1_coverage < F1_KILL_BELOW

    labels_by_key: dict[str, list[str]] = defaultdict(list)
    labeled_attempts = 0
    for rec in ordered:
        if rec.outcome_label is not None:
            labeled_attempts += 1
            labels_by_key[rec.attempt_key].append(rec.outcome_label)
    extra_by_key: dict[str, list[str]] = defaultdict(list)
    for key, label in extra_obs_f5:
        extra_by_key[key].append(label)
    for key, extra_labels in extra_by_key.items():
        if key in labels_by_key or len(extra_labels) >= 2:
            labels_by_key[key].extend(extra_labels)

    repeated_keys = [
        key for key, labels in labels_by_key.items() if len(labels) >= 2
    ]
    flipped_keys = [
        key for key in repeated_keys if len(set(labels_by_key[key])) > 1
    ]
    f5_instability = (
        len(flipped_keys) / len(repeated_keys) if repeated_keys else 0.0
    )
    f5_killed = f5_instability > F5_KILL_ABOVE

    infra_count = sum(1 for rec in ordered if rec.is_infra)
    remote_unbilled_count = sum(1 for rec in ordered if rec.is_remote_unbilled)
    affected_count = sum(
        1 for rec in ordered if rec.is_infra or rec.is_remote_unbilled
    )
    infra_remote_share = affected_count / total

    bucket_cells: dict[str, int] = defaultdict(int)
    bucket_train: dict[str, int] = defaultdict(int)
    bucket_heldout: dict[str, int] = defaultdict(int)
    for cell in all_cells:
        tr_cnt = train_cell_counts.get(cell, 0)
        ho_cnt = heldout_cell_counts.get(cell, 0)
        b_label = _bucket_for_train_count(tr_cnt)
        bucket_cells[b_label] += 1
        bucket_train[b_label] += tr_cnt
        bucket_heldout[b_label] += ho_cnt

    histogram = []
    for label, lo, hi in _HISTOGRAM_BUCKETS:
        ho_cnt = bucket_heldout[label]
        histogram.append(
            {
                "bucket": label,
                "min_train_attempts": lo,
                "max_train_attempts": hi,
                "cell_count": bucket_cells[label],
                "train_attempts": bucket_train[label],
                "heldout_attempts": ho_cnt,
                "heldout_share": (ho_cnt / len(heldout)) if heldout else 0.0,
            }
        )

    sorted_cells = sorted(
        all_cells,
        key=lambda c: (
            -train_cell_counts.get(c, 0),
            -heldout_cell_counts.get(c, 0),
            c[0],
            c[1],
            c[2],
        ),
    )
    top_cells = [
        {
            "model": cell[0],
            "task_kind": cell[1],
            "domain": cell[2],
            "train_attempts": train_cell_counts.get(cell, 0),
            "heldout_attempts": heldout_cell_counts.get(cell, 0),
            "total_attempts": train_cell_counts.get(cell, 0)
            + heldout_cell_counts.get(cell, 0),
            "meets_min_cell_attempts": train_cell_counts.get(cell, 0)
            >= min_cell_attempts,
        }
        for cell in sorted_cells[:10]
    ]

    kill_reasons: list[str] = []
    if f1_killed:
        kill_reasons.append(
            f"F1 sparsity: held-out coverage {f1_coverage:.4f} "
            f"({heldout_covered}/{len(heldout)}) < {F1_KILL_BELOW:.2f} "
            f"in >= {min_cell_attempts}-attempt train cells"
        )
    if f5_killed:
        kill_reasons.append(
            f"F5 label instability: {f5_instability:.4f} "
            f"({len(flipped_keys)}/{len(repeated_keys)}) > {F5_KILL_ABOVE:.2f}"
        )

    verdict = VERDICT_KILL if kill_reasons else VERDICT_PASS

    return {
        "schema": SCHEMA_VERSION,
        "experiment": "E-t08-0",
        "trust_domain_boundary": "single_operator_domain",
        "single_operator_domain_disclaimer": SINGLE_OPERATOR_DOMAIN_DISCLAIMER,
        "read_only": True,
        "uses_model_names_as_live_routing_weights": False,
        "source": source_meta,
        "parameters": {
            "min_cell_attempts": min_cell_attempts,
            "train_frac": train_frac,
            "f1_kill_below": F1_KILL_BELOW,
            "f5_kill_above": F5_KILL_ABOVE,
        },
        "verdict": verdict,
        "kill_reasons": kill_reasons,
        "totals": {
            "total_attempts": total,
            "labeled_attempts": labeled_attempts,
            "unlabeled_attempts": total - labeled_attempts,
            "train_attempts": len(train),
            "heldout_attempts": len(heldout),
            "total_cells": len(all_cells),
            "train_cells": len(train_cell_counts),
            "heldout_cells": len(heldout_cell_counts),
        },
        "f1_sparsity": {
            "min_cell_attempts": min_cell_attempts,
            "dense_train_cells": len(dense_cells),
            "heldout_attempts": len(heldout),
            "heldout_covered_attempts": heldout_covered,
            "heldout_unseen_cell_attempts": heldout_unseen,
            "heldout_coverage": f1_coverage,
            "kill_threshold": F1_KILL_BELOW,
            "killed": f1_killed,
        },
        "f5_label_stability": {
            "distinct_attempt_keys": len(labels_by_key),
            "repeated_attempt_keys": len(repeated_keys),
            "flipped_attempt_keys": len(flipped_keys),
            "label_instability_rate": f5_instability,
            "kill_threshold": F5_KILL_ABOVE,
            "killed": f5_killed,
        },
        "infra_remote_unbilled": {
            "affected_attempts": affected_count,
            "share": infra_remote_share,
            "infra_error_or_blocked_attempts": infra_count,
            "remote_unbilled_attempts": remote_unbilled_count,
        },
        "cell_coverage_histogram": histogram,
        "top_cells": top_cells,
    }


def format_text_report(report: dict[str, Any]) -> str:
    """Render a concise human-readable Gate-0 audit report."""
    src = report["source"]
    params = report["parameters"]
    totals = report["totals"]
    f1 = report["f1_sparsity"]
    f5 = report["f5_label_stability"]
    infra = report["infra_remote_unbilled"]

    lines = [
        "=== E-t08-0 Gate-0 Fides/Vestigium Feasibility Audit ===",
        f"BOUNDARY DISCLAIMER: {report['single_operator_domain_disclaimer']}",
        f"Source: {src['kind']} ({src['path']})",
        f"Row counts: {json.dumps(src['row_counts'], sort_keys=True)}",
        (
            f"Split: total={totals['total_attempts']} "
            f"train={totals['train_attempts']} heldout={totals['heldout_attempts']} "
            f"(train_frac={params['train_frac']:.2f}, "
            f"min_cell_attempts={params['min_cell_attempts']})"
        ),
        (
            f"F1 sparsity: heldout_coverage={f1['heldout_coverage']:.2%} "
            f"({f1['heldout_covered_attempts']}/{f1['heldout_attempts']}) "
            f"dense_train_cells={f1['dense_train_cells']} "
            f"unseen_heldout={f1['heldout_unseen_cell_attempts']} "
            f"[threshold >= {f1['kill_threshold']:.0%}, "
            f"status={'KILL' if f1['killed'] else 'PASS'}]"
        ),
        (
            f"F5 label stability: instability={f5['label_instability_rate']:.2%} "
            f"({f5['flipped_attempt_keys']}/{f5['repeated_attempt_keys']} repeated keys; "
            f"distinct={f5['distinct_attempt_keys']}) "
            f"[threshold <= {f5['kill_threshold']:.0%}, "
            f"status={'KILL' if f5['killed'] else 'PASS'}]"
        ),
        (
            f"Infra / remote-unbilled share: {infra['share']:.2%} "
            f"({infra['affected_attempts']}/{totals['total_attempts']}; "
            f"infra={infra['infra_error_or_blocked_attempts']}, "
            f"remote_unbilled={infra['remote_unbilled_attempts']})"
        ),
        "Cell coverage histogram (by train cell attempts):",
    ]
    for entry in report["cell_coverage_histogram"]:
        lines.append(
            f"  {entry['bucket']:<20} cells={entry['cell_count']:<5} "
            f"train={entry['train_attempts']:<6} "
            f"heldout={entry['heldout_attempts']:<6} "
            f"heldout_share={entry['heldout_share']:.2%}"
        )
    if report["top_cells"]:
        lines.append("Top cells (audit summary only, zero routing weights):")
        for cell in report["top_cells"]:
            lines.append(
                f"  ({cell['model']}, {cell['task_kind']}, {cell['domain']}) "
                f"train={cell['train_attempts']} heldout={cell['heldout_attempts']} "
                f"dense={cell['meets_min_cell_attempts']}"
            )
    if report["kill_reasons"]:
        lines.append("Kill reasons: " + "; ".join(report["kill_reasons"]))
    lines.append(f"VERDICT: {report['verdict']}")
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Offline Gate-0 audit (E-t08-0) for Fides/Vestigium prior ledger "
            "feasibility inside a single operator trust domain."
        )
    )
    src_group = parser.add_mutually_exclusive_group(required=True)
    src_group.add_argument(
        "--db",
        type=Path,
        help="Path to SQLite jev_shadow.db (opened strictly read-only via ?mode=ro).",
    )
    src_group.add_argument(
        "--input-jsonl",
        type=Path,
        help="Path to generic JSONL export of attempt records.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit machine-readable JSON output.",
    )
    parser.add_argument(
        "--min-cell-attempts",
        type=int,
        default=DEFAULT_MIN_CELL_ATTEMPTS,
        help=f"Minimum training attempts per cell for F1 coverage (default: {DEFAULT_MIN_CELL_ATTEMPTS}).",
    )
    parser.add_argument(
        "--train-frac",
        type=float,
        default=DEFAULT_TRAIN_FRAC,
        help=f"Chronological training split fraction in (0, 1) (default: {DEFAULT_TRAIN_FRAC:.2f}).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.min_cell_attempts < 1:
        parser.error("--min-cell-attempts must be >= 1")
    if (
        not (0.0 < args.train_frac < 1.0)
        or math.isnan(args.train_frac)
        or math.isinf(args.train_frac)
    ):
        parser.error("--train-frac must be strictly between 0 and 1")

    try:
        if args.db is not None:
            attempts, extra_obs_f5, source_meta = load_attempts_from_sqlite(args.db)
        else:
            attempts, extra_obs_f5, source_meta = load_attempts_from_jsonl(
                args.input_jsonl
            )
    except (OSError, ValueError, sqlite3.Error) as exc:
        print(f"audit_fides_gate0: {exc}", file=sys.stderr)
        return 1

    report = evaluate_gate0(
        attempts,
        extra_obs_f5,
        source_meta,
        min_cell_attempts=args.min_cell_attempts,
        train_frac=args.train_frac,
    )

    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
    else:
        print(format_text_report(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
