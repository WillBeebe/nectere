#!/usr/bin/env bash
# Parameterized canary-first rolling hot-swap rollout helper for Nectere.
#
# Performs atomic binary/overlay staging (.tmp + mv -f so dag-runner's
# watchSelfBinary triggers a graceful WAL drain & restart), verifies canary
# health before touching remaining fleet targets, and optionally bumps the
# runtime epoch via `dag-ctl exp epoch bump`.
#
# Zero internal hostnames, domains, or codenames; all targets and paths are
# supplied via CLI flags or ROLLOUT_* environment variables.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEFAULT_REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

ROLLOUT_REPO_DIR="${ROLLOUT_REPO_DIR:-$DEFAULT_REPO_DIR}"
ROLLOUT_CANARY="${ROLLOUT_CANARY:-}"
ROLLOUT_TARGETS="${ROLLOUT_TARGETS:-}"
ROLLOUT_OVERLAY_DIR="${ROLLOUT_OVERLAY_DIR:-}"
ROLLOUT_HOST="${ROLLOUT_HOST:-auto}"
ROLLOUT_DATA_DIR="${ROLLOUT_DATA_DIR:-}"
ROLLOUT_RUNTIME_FILE="${ROLLOUT_RUNTIME_FILE:-}"
ROLLOUT_SSH_USER="${ROLLOUT_SSH_USER:-}"
ROLLOUT_SSH_OPTS="${ROLLOUT_SSH_OPTS:-}"
ROLLOUT_REMOTE_REPO_DIR="${ROLLOUT_REMOTE_REPO_DIR:-}"
ROLLOUT_REMOTE_OVERLAY_DIR="${ROLLOUT_REMOTE_OVERLAY_DIR:-}"
ROLLOUT_BUILD_TARGETS="${ROLLOUT_BUILD_TARGETS:-build}"
ROLLOUT_BUMP_EPOCH="${ROLLOUT_BUMP_EPOCH:-false}"
ROLLOUT_GRADUATED_ID="${ROLLOUT_GRADUATED_ID:-}"
ROLLOUT_EPOCH_REASON="${ROLLOUT_EPOCH_REASON:-}"
ROLLOUT_HEALTH_TIMEOUT_SEC="${ROLLOUT_HEALTH_TIMEOUT_SEC:-30}"
ROLLOUT_HEALTH_INTERVAL_SEC="${ROLLOUT_HEALTH_INTERVAL_SEC:-2}"
ROLLOUT_DRY_RUN="${ROLLOUT_DRY_RUN:-false}"
ROLLOUT_SKIP_HEALTH="${ROLLOUT_SKIP_HEALTH:-false}"

usage() {
  cat <<'EOF'
Usage: exp_fleet_rollout.sh [options]

Canary-first rolling hot-swap deployment for Nectere binaries and overlays.

Options:
  --repo-dir DIR            Local repository root (env: ROLLOUT_REPO_DIR)
  --canary TARGET           Canary target rolled out and health-checked first
                            ("local", "/path/to/overlay", or "[user@]host")
                            (env: ROLLOUT_CANARY)
  --targets CSV             Comma-separated fleet targets (env: ROLLOUT_TARGETS)
  --overlay-dir DIR         Optional local overlay dir for `make overlay-dev`
                            (env: ROLLOUT_OVERLAY_DIR)
  --host HOST               Daemon host profile: auto|antigravity|codex|cursor|claude|opencode
                            (env: ROLLOUT_HOST, default: auto)
  --data-dir DIR            Optional daemon data dir passed to `dag-ctl daemon status`
                            (env: ROLLOUT_DATA_DIR)
  --runtime-file PATH       Optional daemon runtime.json passed to `dag-ctl daemon status`
                            (env: ROLLOUT_RUNTIME_FILE)
  --ssh-user USER           Optional SSH user for remote targets (env: ROLLOUT_SSH_USER)
  --ssh-opts OPTS           Extra SSH options (env: ROLLOUT_SSH_OPTS)
  --remote-repo DIR         Repository dir on remote hosts (env: ROLLOUT_REMOTE_REPO_DIR)
  --remote-overlay-dir DIR  Overlay dir on remote hosts (env: ROLLOUT_REMOTE_OVERLAY_DIR)
  --build-targets STR       Make targets to build (env: ROLLOUT_BUILD_TARGETS, default: "build")
  --bump-epoch              Run `dag-ctl exp epoch bump` after successful rollout
                            (env: ROLLOUT_BUMP_EPOCH=true)
  --graduated-id ID         Graduated experiment ID for epoch bump (env: ROLLOUT_GRADUATED_ID)
  --epoch-reason TEXT       Reason text for epoch bump (env: ROLLOUT_EPOCH_REASON)
  --health-timeout SEC      Max seconds waiting for daemon health (default: 30)
  --health-interval SEC     Poll interval in seconds for health check (default: 2)
  --skip-health             Skip daemon health check (build/stage only)
  --dry-run                 Print rollout actions without modifying targets
  -h, --help                Show this help text

Examples:
  scripts/exp_fleet_rollout.sh --dry-run --canary local --targets local
  scripts/exp_fleet_rollout.sh --canary local --overlay-dir /tmp/nectere-overlay --bump-epoch --graduated-id exp-1
  scripts/exp_fleet_rollout.sh --canary node-a.example --targets node-a.example,node-b.example --remote-repo /opt/nectere
EOF
}

log() {
  printf '[exp-rollout] %s\n' "$*"
}

die() {
  printf '[exp-rollout] ERROR: %s\n' "$*" >&2
  exit 1
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --repo-dir)
      ROLLOUT_REPO_DIR="${2:?missing value for --repo-dir}"; shift 2 ;;
    --canary)
      ROLLOUT_CANARY="${2:?missing value for --canary}"; shift 2 ;;
    --targets)
      ROLLOUT_TARGETS="${2:?missing value for --targets}"; shift 2 ;;
    --overlay-dir)
      ROLLOUT_OVERLAY_DIR="${2:?missing value for --overlay-dir}"; shift 2 ;;
    --host)
      ROLLOUT_HOST="${2:?missing value for --host}"; shift 2 ;;
    --data-dir)
      ROLLOUT_DATA_DIR="${2:?missing value for --data-dir}"; shift 2 ;;
    --runtime-file)
      ROLLOUT_RUNTIME_FILE="${2:?missing value for --runtime-file}"; shift 2 ;;
    --ssh-user)
      ROLLOUT_SSH_USER="${2:?missing value for --ssh-user}"; shift 2 ;;
    --ssh-opts)
      ROLLOUT_SSH_OPTS="${2:?missing value for --ssh-opts}"; shift 2 ;;
    --remote-repo)
      ROLLOUT_REMOTE_REPO_DIR="${2:?missing value for --remote-repo}"; shift 2 ;;
    --remote-overlay-dir)
      ROLLOUT_REMOTE_OVERLAY_DIR="${2:?missing value for --remote-overlay-dir}"; shift 2 ;;
    --build-targets)
      ROLLOUT_BUILD_TARGETS="${2:?missing value for --build-targets}"; shift 2 ;;
    --bump-epoch)
      ROLLOUT_BUMP_EPOCH="true"; shift ;;
    --graduated-id)
      ROLLOUT_GRADUATED_ID="${2:?missing value for --graduated-id}"; shift 2 ;;
    --epoch-reason)
      ROLLOUT_EPOCH_REASON="${2:?missing value for --epoch-reason}"; shift 2 ;;
    --health-timeout)
      ROLLOUT_HEALTH_TIMEOUT_SEC="${2:?missing value for --health-timeout}"; shift 2 ;;
    --health-interval)
      ROLLOUT_HEALTH_INTERVAL_SEC="${2:?missing value for --health-interval}"; shift 2 ;;
    --skip-health)
      ROLLOUT_SKIP_HEALTH="true"; shift ;;
    --dry-run)
      ROLLOUT_DRY_RUN="true"; shift ;;
    -h|--help)
      usage; exit 0 ;;
    *)
      die "unknown option: $1 (run --help for usage)" ;;
  esac
done

[[ -d "$ROLLOUT_REPO_DIR" ]] || die "repo directory does not exist: $ROLLOUT_REPO_DIR"
[[ "$ROLLOUT_HEALTH_TIMEOUT_SEC" =~ ^[0-9]+$ ]] || die "--health-timeout must be an integer"
[[ "$ROLLOUT_HEALTH_INTERVAL_SEC" =~ ^[0-9]+$ ]] || die "--health-interval must be an integer"
(( ROLLOUT_HEALTH_INTERVAL_SEC >= 1 )) || die "--health-interval must be >= 1"

export GOCACHE="${GOCACHE:-${HOME}/.cache/go-build}"

run_cmd() {
  if [[ "$ROLLOUT_DRY_RUN" == "true" ]]; then
    printf '[dry-run] %s\n' "$*"
    return 0
  fi
  "$@"
}

json_field_equals() {
  local json_text="$1"
  local field="$2"
  local expected="$3"
  [[ -n "$json_text" ]] && grep -Eq "\"${field}\"[[:space:]]*:[[:space:]]*${expected}([,[:space:]]|$)" <<< "$json_text"
}

wait_for_local_health() {
  local ctl_bin="$1"
  if [[ "$ROLLOUT_SKIP_HEALTH" == "true" ]]; then
    log "skipping local health check (--skip-health)"
    return 0
  fi
  if [[ "$ROLLOUT_DRY_RUN" == "true" ]]; then
    log "[dry-run] wait up to ${ROLLOUT_HEALTH_TIMEOUT_SEC}s for $ctl_bin daemon status / health (host=$ROLLOUT_HOST)"
    return 0
  fi
  if [[ ! -x "$ctl_bin" ]]; then
    die "missing executable dag-ctl at $ctl_bin"
  fi
  local -a status_args=(daemon status --host "$ROLLOUT_HOST" --json)
  if [[ -n "$ROLLOUT_DATA_DIR" ]]; then
    status_args+=(--data-dir "$ROLLOUT_DATA_DIR")
  fi
  if [[ -n "$ROLLOUT_RUNTIME_FILE" ]]; then
    status_args+=(--runtime-file "$ROLLOUT_RUNTIME_FILE")
  fi
  local deadline=$(( $(date +%s) + ROLLOUT_HEALTH_TIMEOUT_SEC ))
  local status_out=""
  while true; do
    status_out="$("$ctl_bin" "${status_args[@]}" 2>/dev/null || true)"
    if json_field_equals "$status_out" "running" "false"; then
      log "local daemon (host=$ROLLOUT_HOST) is stopped; binary hot-swap staged cleanly"
      return 0
    fi
    if json_field_equals "$status_out" "healthy" "true"; then
      log "local daemon health check passed (host=$ROLLOUT_HOST)"
      return 0
    fi
    if [[ "$ROLLOUT_HOST" == "auto" && -z "$ROLLOUT_DATA_DIR" && -z "$ROLLOUT_RUNTIME_FILE" ]]; then
      if "$ctl_bin" health >/dev/null 2>&1; then
        log "local daemon health check passed"
        return 0
      fi
    fi
    if (( $(date +%s) >= deadline )); then
      break
    fi
    sleep "$ROLLOUT_HEALTH_INTERVAL_SEC"
  done
  die "local daemon failed health check within ${ROLLOUT_HEALTH_TIMEOUT_SEC}s (host=$ROLLOUT_HOST)"
}

rollout_local_target() {
  local target="$1"
  local overlay_dir="$ROLLOUT_OVERLAY_DIR"
  if [[ "$target" != "local" ]]; then
    overlay_dir="$target"
  fi

  log "rolling out local target=$target (repo=$ROLLOUT_REPO_DIR overlay=${overlay_dir:-none})"
  if [[ -n "$overlay_dir" ]]; then
    run_cmd make -C "$ROLLOUT_REPO_DIR" GOCACHE="$GOCACHE" overlay-dev OVERLAY_DIR="$overlay_dir"
    wait_for_local_health "$overlay_dir/bin/dag-ctl"
  else
    # Build atomically into bin/ and sidecars/dag_runner/ via Makefile targets.
    # shellcheck disable=SC2086
    run_cmd make -C "$ROLLOUT_REPO_DIR" GOCACHE="$GOCACHE" $ROLLOUT_BUILD_TARGETS
    wait_for_local_health "$ROLLOUT_REPO_DIR/bin/dag-ctl"
  fi
}

rollout_remote_target() {
  local target="$1"
  local ssh_target="$target"
  if [[ -n "$ROLLOUT_SSH_USER" && "$target" != *"@"* ]]; then
    ssh_target="${ROLLOUT_SSH_USER}@${target}"
  fi
  local remote_repo="${ROLLOUT_REMOTE_REPO_DIR:-$ROLLOUT_REPO_DIR}"
  local remote_overlay="$ROLLOUT_REMOTE_OVERLAY_DIR"

  command -v ssh >/dev/null 2>&1 || die "ssh is required for remote target $target"

  local remote_ctl="./bin/dag-ctl"
  local remote_build="make $ROLLOUT_BUILD_TARGETS"
  if [[ -n "$remote_overlay" ]]; then
    remote_ctl="$remote_overlay/bin/dag-ctl"
    remote_build="make overlay-dev OVERLAY_DIR=$(printf '%q' "$remote_overlay")"
  fi

  local remote_cmd="set -euo pipefail; cd $(printf '%q' "$remote_repo") && $remote_build"
  if [[ "$ROLLOUT_SKIP_HEALTH" != "true" ]]; then
    local q_ctl q_host q_status_flags q_timeout q_interval q_fallback
    q_ctl="$(printf '%q' "$remote_ctl")"
    q_host="$(printf '%q' "$ROLLOUT_HOST")"
    q_status_flags=""
    if [[ -n "$ROLLOUT_DATA_DIR" ]]; then
      q_status_flags+=" --data-dir $(printf '%q' "$ROLLOUT_DATA_DIR")"
    fi
    if [[ -n "$ROLLOUT_RUNTIME_FILE" ]]; then
      q_status_flags+=" --runtime-file $(printf '%q' "$ROLLOUT_RUNTIME_FILE")"
    fi
    q_timeout="$(printf '%q' "$ROLLOUT_HEALTH_TIMEOUT_SEC")"
    q_interval="$(printf '%q' "$ROLLOUT_HEALTH_INTERVAL_SEC")"
    q_fallback="false"
    if [[ "$ROLLOUT_HOST" == "auto" && -z "$ROLLOUT_DATA_DIR" && -z "$ROLLOUT_RUNTIME_FILE" ]]; then
      q_fallback="true"
    fi
    remote_cmd+=" && { test -x $q_ctl || { echo \"missing executable dag-ctl at $remote_ctl\" >&2; exit 1; }; deadline=\$(( \$(date +%s) + $q_timeout )); while true; do status_out=\"\$($q_ctl daemon status --host $q_host${q_status_flags} --json 2>/dev/null || true)\"; if [[ -n \"\$status_out\" ]] && grep -Eq '\"running\"[[:space:]]*:[[:space:]]*false([,[:space:]]|\$)' <<< \"\$status_out\"; then echo \"[exp-rollout] remote daemon (host=$ROLLOUT_HOST) is stopped; binary hot-swap staged cleanly\"; break; fi; if [[ -n \"\$status_out\" ]] && grep -Eq '\"healthy\"[[:space:]]*:[[:space:]]*true([,[:space:]]|\$)' <<< \"\$status_out\"; then echo \"[exp-rollout] remote daemon health check passed (host=$ROLLOUT_HOST)\"; break; fi; if [[ \"$q_fallback\" == \"true\" ]] && $q_ctl health >/dev/null 2>&1; then echo \"[exp-rollout] remote daemon health check passed\"; break; fi; if (( \$(date +%s) >= deadline )); then echo \"[exp-rollout] ERROR: remote daemon failed health check within ${ROLLOUT_HEALTH_TIMEOUT_SEC}s\" >&2; exit 1; fi; sleep $q_interval; done; }"
  fi

  log "rolling out remote target=$ssh_target (repo=$remote_repo overlay=${remote_overlay:-none})"
  local -a ssh_args=()
  if [[ -n "$ROLLOUT_SSH_OPTS" ]]; then
    # shellcheck disable=SC2206
    ssh_args=($ROLLOUT_SSH_OPTS)
  fi
  run_cmd ssh "${ssh_args[@]}" "$ssh_target" "bash -lc $(printf '%q' "$remote_cmd")"
}

rollout_target() {
  local target="$1"
  if [[ "$target" == "local" || "$target" == /* || "$target" == ./* || "$target" == ../* ]]; then
    rollout_local_target "$target"
  else
    rollout_remote_target "$target"
  fi
}

# Parse comma/whitespace-separated target list cleanly without duplicates.
declare -a ALL_TARGETS=()
if [[ -n "$ROLLOUT_TARGETS" ]]; then
  IFS=',' read -r -a _raw_targets <<< "${ROLLOUT_TARGETS// /,}"
  for item in "${_raw_targets[@]}"; do
    item="${item#"${item%%[![:space:]]*}"}"
    item="${item%"${item##*[![:space:]]}"}"
    [[ -n "$item" ]] && ALL_TARGETS+=("$item")
  done
fi

if [[ -z "$ROLLOUT_CANARY" ]]; then
  if (( ${#ALL_TARGETS[@]} > 0 )); then
    ROLLOUT_CANARY="${ALL_TARGETS[0]}"
  else
    ROLLOUT_CANARY="local"
  fi
fi

declare -a FLEET_REST=()
for item in "${ALL_TARGETS[@]}"; do
  if [[ "$item" != "$ROLLOUT_CANARY" ]]; then
    FLEET_REST+=("$item")
  fi
done

RUNTIME_VERSION="unknown"
if [[ -f "$ROLLOUT_REPO_DIR/.runtime_version" ]]; then
  RUNTIME_VERSION="$(tr -d '[:space:]' < "$ROLLOUT_REPO_DIR/.runtime_version")"
fi
GIT_SHA="$(git -C "$ROLLOUT_REPO_DIR" rev-parse --short HEAD 2>/dev/null || printf 'unknown')"

log "starting canary rollout (version=$RUNTIME_VERSION sha=$GIT_SHA canary=$ROLLOUT_CANARY fleet_rest=${#FLEET_REST[@]} dry_run=$ROLLOUT_DRY_RUN)"

# Phase 1: Canary target must succeed and pass health before fleet rollout.
rollout_target "$ROLLOUT_CANARY"
log "canary target=$ROLLOUT_CANARY succeeded"

# Phase 2: Rolling hot-swap across remaining fleet targets.
for target in "${FLEET_REST[@]}"; do
  rollout_target "$target"
  log "fleet target=$target succeeded"
done

# Phase 3: Optional runtime epoch bump once fleet hot-swap completes.
if [[ "$ROLLOUT_BUMP_EPOCH" == "true" ]]; then
  reason="${ROLLOUT_EPOCH_REASON:-canary rolling hot-swap $RUNTIME_VERSION ($GIT_SHA)}"
  ctl_bin="$ROLLOUT_REPO_DIR/bin/dag-ctl"
  if [[ -n "$ROLLOUT_OVERLAY_DIR" && -x "$ROLLOUT_OVERLAY_DIR/bin/dag-ctl" ]]; then
    ctl_bin="$ROLLOUT_OVERLAY_DIR/bin/dag-ctl"
  fi
  declare -a epoch_cmd=(
    "$ctl_bin" exp epoch bump
    --reason "$reason"
    --runtime-version "$RUNTIME_VERSION"
    --git-sha "$GIT_SHA"
    --json
  )
  if [[ -n "$ROLLOUT_GRADUATED_ID" ]]; then
    epoch_cmd+=(--graduated-id "$ROLLOUT_GRADUATED_ID")
  fi
  log "bumping runtime epoch via $ctl_bin"
  run_cmd "${epoch_cmd[@]}"
fi

log "rollout complete"
