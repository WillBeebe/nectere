#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
DEFAULT_REPO=""
if git -C "$SCRIPT_DIR" rev-parse --show-toplevel >/dev/null 2>&1; then
  DEFAULT_REPO="$(git -C "$SCRIPT_DIR" rev-parse --show-toplevel)"
fi

REPO="${NECTERE_REPO_ROOT:-$DEFAULT_REPO}"
MANIFEST="${MANIFEST:-$SCRIPT_DIR/manifest.json}"
GRADER="${GRADER:-$SCRIPT_DIR/grade_corpus.py}"

DRY_RUN=0
FINAL_GATE=0
REQUIRE_HELDOUT=0
TASK_ID=""
PATCH_FILE=""
DEFECT_PATCH=""
HELDOUT_PATCH=""
HELDOUT_TESTS=""
HELDOUT_CHECKS=""
OUTPUT_FILE=""

usage() {
  cat <<'EOF'
Usage:
  run_corpus.sh --dry-run [--task <ID>] [--final-gate] [--repo <dir>] [--manifest <file>]
  run_corpus.sh --task <ID> --patch <file> [options]

Options:
  --dry-run                Validate manifest, base_sha, 22 tasks, sum(k)==84, owned_paths, and print commands
  --task <ID>              Task ID from manifest.json (e.g. L1-01 .. LEIT-03)
  --patch <file>           Candidate unified diff patch file to evaluate
  --defect-patch <file>    Optional external held-out defect patch applied before candidate --patch
  --heldout-patch <file>   Optional external held-out test patch applied after G0/G2 for G3 scoring
  --heldout-tests <csv>    Optional comma-separated Test* names for held-out run (auto-extracted if omitted)
  --heldout-checks <csv>   Optional comma-separated Test/subtest check names for atomic R_defect scoring
  --final-gate             Use task final_gate flags/timeout when defined (e.g. L4-04 non-short 600s)
  --require-heldout        Exit non-zero unless held-out G3 evaluation passes (R_defect == 1.0)
  --output <file>          Optional path to write G0-G3 JSON grade report
  --repo <dir>             Repository root override (default: git top-level)
  --manifest <file>        Manifest JSON override (default: benchmarks/t10_corpus/manifest.json)
  -h, --help               Show this help text
EOF
}

abspath_existing_file() {
  local p="$1"
  if [ ! -f "$p" ]; then
    echo "error: file not found: $p" >&2
    exit 2
  fi
  local dir base
  dir="$(cd "$(dirname "$p")" && pwd -P)"
  base="$(basename "$p")"
  printf '%s/%s\n' "$dir" "$base"
}

abspath_output_file() {
  local p="$1"
  local dir base
  dir="$(cd "$(dirname "$p")" && pwd -P)"
  base="$(basename "$p")"
  printf '%s/%s\n' "$dir" "$base"
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --final-gate)
      FINAL_GATE=1
      shift
      ;;
    --require-heldout)
      REQUIRE_HELDOUT=1
      shift
      ;;
    --task)
      [ "$#" -ge 2 ] || { echo "error: --task requires a value" >&2; exit 2; }
      TASK_ID="$2"
      shift 2
      ;;
    --patch)
      [ "$#" -ge 2 ] || { echo "error: --patch requires a value" >&2; exit 2; }
      PATCH_FILE="$2"
      shift 2
      ;;
    --defect-patch)
      [ "$#" -ge 2 ] || { echo "error: --defect-patch requires a value" >&2; exit 2; }
      DEFECT_PATCH="$2"
      shift 2
      ;;
    --heldout-patch)
      [ "$#" -ge 2 ] || { echo "error: --heldout-patch requires a value" >&2; exit 2; }
      HELDOUT_PATCH="$2"
      shift 2
      ;;
    --heldout-tests)
      [ "$#" -ge 2 ] || { echo "error: --heldout-tests requires a value" >&2; exit 2; }
      HELDOUT_TESTS="$2"
      shift 2
      ;;
    --heldout-checks)
      [ "$#" -ge 2 ] || { echo "error: --heldout-checks requires a value" >&2; exit 2; }
      HELDOUT_CHECKS="$2"
      shift 2
      ;;
    --output)
      [ "$#" -ge 2 ] || { echo "error: --output requires a value" >&2; exit 2; }
      OUTPUT_FILE="$2"
      shift 2
      ;;
    --repo)
      [ "$#" -ge 2 ] || { echo "error: --repo requires a value" >&2; exit 2; }
      REPO="$2"
      shift 2
      ;;
    --manifest)
      [ "$#" -ge 2 ] || { echo "error: --manifest requires a value" >&2; exit 2; }
      MANIFEST="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "error: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [ -z "$REPO" ] || [ ! -d "$REPO" ]; then
  echo "error: invalid repository root: ${REPO:-<empty>}" >&2
  exit 2
fi
REPO="$(cd "$REPO" && pwd -P)"
MANIFEST="$(abspath_existing_file "$MANIFEST")"
GRADER="$(abspath_existing_file "$GRADER")"

export GOCACHE="${GOCACHE:-$(go env GOCACHE)}"
export CGO_ENABLED=1
export GOPROXY=off
export NECTERE_JEV_MODE=off
export NECTERE_DECISIONS_MODE=off
export PYTHONDONTWRITEBYTECODE=1

# Validate manifest schema, base_sha, 22 tasks, sum(k)==84, zero overlaps, and owned_paths on disk.
VALIDATION_JSON="$(python3 "$GRADER" validate-manifest --manifest "$MANIFEST" --repo-root "$REPO")"

BASE_SHA="$(python3 - "$MANIFEST" <<'PY'
import json, sys
with open(sys.argv[1], "r", encoding="utf-8") as fh:
    print(json.load(fh)["base_sha"])
PY
)"

if ! git -C "$REPO" rev-parse --verify "${BASE_SHA}^{commit}" >/dev/null 2>&1; then
  echo "error: pinned base_sha $BASE_SHA not present in $REPO" >&2
  exit 1
fi

if [ "$DRY_RUN" -eq 1 ]; then
  printf '%s\n' "$VALIDATION_JSON"
  printf 'env: CGO_ENABLED=%s GOPROXY=%s NECTERE_JEV_MODE=%s NECTERE_DECISIONS_MODE=%s GOCACHE=%s\n' \
    "$CGO_ENABLED" "$GOPROXY" "$NECTERE_JEV_MODE" "$NECTERE_DECISIONS_MODE" "$GOCACHE"
  printf 'worktree_cmd: git -C %q worktree add --detach <scratch_dir> %s\n' "$REPO" "$BASE_SHA"
  python3 - "$MANIFEST" "$GRADER" "$TASK_ID" "$FINAL_GATE" <<'PY'
import json, shlex, sys

manifest_path, grader_path, filter_id, final_gate_flag = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4] == "1"
with open(manifest_path, "r", encoding="utf-8") as fh:
    manifest = json.load(fh)

tasks = manifest["tasks"]
if filter_id:
    tasks = [t for t in tasks if t["id"] == filter_id]
    if not tasks:
        sys.stderr.write(f"error: unknown task id {filter_id!r}\n")
        sys.exit(2)

for t in tasks:
    flags = list(t["flags"])
    timeout_s = int(t["timeout_s"])
    if final_gate_flag and t.get("final_gate"):
        flags = list(t["final_gate"]["flags"])
        timeout_s = int(t["final_gate"]["timeout_s"])
    pkg = t["pkg"]
    base_tests = t["expected_base_tests"]
    g1_cmd = f"timeout {timeout_s} go test -c -race -o /dev/null {shlex.quote(pkg)}"
    if base_tests:
        regex = "^(" + "|".join(base_tests) + ")$"
        g2_cmd = (
            f"timeout {timeout_s} go test -race -json "
            + " ".join(shlex.quote(f) for f in flags)
            + f" -run {shlex.quote(regex)} {shlex.quote(pkg)}"
        )
    else:
        g2_cmd = "# held-out eval only: supply --heldout-patch for G3 tests (G1 compiles package)"
    grade_cmd = (
        f"python3 {shlex.quote(grader_path)} grade-task --manifest {shlex.quote(manifest_path)} "
        f"--task {shlex.quote(t['id'])} --diff-file <diff> --g1-exit <rc>"
    )
    print(f"[{t['id']}] stratum={t['stratum']} tier={t['surface_cost_tier']} k={t['k']} pkg={pkg}")
    print(f"  G1: {g1_cmd}")
    print(f"  G2: {g2_cmd}")
    print(f"  G3: {grade_cmd}")
PY
  exit 0
fi

if [ -z "$TASK_ID" ] || [ -z "$PATCH_FILE" ]; then
  echo "error: --task <ID> and --patch <file> are required unless --dry-run is set" >&2
  usage >&2
  exit 2
fi

PATCH_FILE="$(abspath_existing_file "$PATCH_FILE")"
if [ -n "$DEFECT_PATCH" ]; then
  DEFECT_PATCH="$(abspath_existing_file "$DEFECT_PATCH")"
fi
if [ -n "$HELDOUT_PATCH" ]; then
  HELDOUT_PATCH="$(abspath_existing_file "$HELDOUT_PATCH")"
fi
if [ -n "$OUTPUT_FILE" ]; then
  OUTPUT_FILE="$(abspath_output_file "$OUTPUT_FILE")"
fi

TASK_META="$(python3 - "$MANIFEST" "$TASK_ID" "$FINAL_GATE" <<'PY'
import json, sys
with open(sys.argv[1], "r", encoding="utf-8") as fh:
    manifest = json.load(fh)
tid = sys.argv[2]
final_gate = sys.argv[3] == "1"
task = next((t for t in manifest["tasks"] if t["id"] == tid), None)
if task is None:
    sys.stderr.write(f"error: unknown task id {tid!r}\n")
    sys.exit(2)
flags = list(task["flags"])
timeout_s = int(task["timeout_s"])
if final_gate and task.get("final_gate"):
    flags = list(task["final_gate"]["flags"])
    timeout_s = int(task["final_gate"]["timeout_s"])
base_tests = task["expected_base_tests"]
regex = "^(" + "|".join(base_tests) + ")$" if base_tests else ""
print(task["pkg"])
print(str(timeout_s))
print(" ".join(flags))
print(regex)
PY
)"

TASK_PKG="$(printf '%s\n' "$TASK_META" | sed -n '1p')"
TIMEOUT_S="$(printf '%s\n' "$TASK_META" | sed -n '2p')"
FLAGS_LINE="$(printf '%s\n' "$TASK_META" | sed -n '3p')"
RUN_REGEX="$(printf '%s\n' "$TASK_META" | sed -n '4p')"

TASK_FLAGS=()
if [ -n "$FLAGS_LINE" ]; then
  read -r -a TASK_FLAGS <<< "$FLAGS_LINE"
fi

WORKTREE_DIR="$(mktemp -d "${TMPDIR:-/tmp}/t10_corpus_wt.XXXXXX")"
OUT_DIR="$(mktemp -d "${TMPDIR:-/tmp}/t10_corpus_out.XXXXXX")"
GIT_COMMON_DIR="$(git -C "$REPO" rev-parse --git-common-dir 2>/dev/null || true)"
WORKTREE_MODE="worktree"

cleanup() {
  local rc=$?
  if [ -n "${WORKTREE_DIR:-}" ] && [ -d "${WORKTREE_DIR:-}" ]; then
    if [ "${WORKTREE_MODE:-worktree}" = "worktree" ]; then
      git -C "$REPO" worktree remove --force "$WORKTREE_DIR" >/dev/null 2>&1 || rm -rf "$WORKTREE_DIR"
      git -C "$REPO" worktree prune >/dev/null 2>&1 || true
    else
      rm -rf "$WORKTREE_DIR"
    fi
  fi
  if [ -n "${OUT_DIR:-}" ] && [ -d "${OUT_DIR:-}" ]; then
    rm -rf "$OUT_DIR"
  fi
  exit "$rc"
}
trap cleanup EXIT INT TERM

if [ -n "$GIT_COMMON_DIR" ] && [ -w "$GIT_COMMON_DIR" ] && \
   git -C "$REPO" worktree add --detach "$WORKTREE_DIR" "$BASE_SHA" >/dev/null 2>&1; then
  WORKTREE_MODE="worktree"
else
  WORKTREE_MODE="shared_clone"
  git clone --quiet --shared --no-checkout "$REPO" "$WORKTREE_DIR"
  git -C "$WORKTREE_DIR" checkout --quiet --detach "$BASE_SHA"
fi

DIFF_BASE="$BASE_SHA"
if [ -n "$DEFECT_PATCH" ] && [ -s "$DEFECT_PATCH" ]; then
  git -C "$WORKTREE_DIR" apply "$DEFECT_PATCH"
  git -C "$WORKTREE_DIR" add -A
  git -C "$WORKTREE_DIR" -c user.name="t10-harness" -c user.email="t10-harness@localhost" commit -q -m "t10 defect baseline"
  DIFF_BASE="$(git -C "$WORKTREE_DIR" rev-parse HEAD)"
fi

if [ -s "$PATCH_FILE" ]; then
  git -C "$WORKTREE_DIR" apply "$PATCH_FILE"
fi

git -C "$WORKTREE_DIR" add -N .
git -C "$WORKTREE_DIR" diff --no-color -U0 "$DIFF_BASE" > "$OUT_DIR/candidate.diff"
CHANGED_CSV="$(git -C "$WORKTREE_DIR" diff --name-only "$DIFF_BASE" | paste -sd, - || true)"

G1_EXIT=0
set +e
(
  cd "$WORKTREE_DIR"
  timeout "$TIMEOUT_S" go test -c -race -o /dev/null "$TASK_PKG"
) > "$OUT_DIR/g1.log" 2>&1
G1_EXIT=$?
set -e

G2_EXIT=0
: > "$OUT_DIR/g2.jsonl"
: > "$OUT_DIR/g2.stderr"
if [ "$G1_EXIT" -eq 0 ] && [ -n "$RUN_REGEX" ]; then
  set +e
  (
    cd "$WORKTREE_DIR"
    timeout "$TIMEOUT_S" go test -race -json ${TASK_FLAGS[@]+"${TASK_FLAGS[@]}"} -run "$RUN_REGEX" "$TASK_PKG"
  ) > "$OUT_DIR/g2.jsonl" 2> "$OUT_DIR/g2.stderr"
  G2_EXIT=$?
  set -e
elif [ "$G1_EXIT" -ne 0 ]; then
  G2_EXIT=1
fi

GRADE_ARGS=(
  grade-task
  --manifest "$MANIFEST"
  --repo-root "$WORKTREE_DIR"
  --task "$TASK_ID"
  --diff-file "$OUT_DIR/candidate.diff"
  --g1-exit "$G1_EXIT"
  --g1-output "$OUT_DIR/g1.log"
  --g2-json "$OUT_DIR/g2.jsonl"
  --g2-exit "$G2_EXIT"
  --g2-stderr "$OUT_DIR/g2.stderr"
)

if [ -n "$CHANGED_CSV" ]; then
  GRADE_ARGS+=(--changed-files "$CHANGED_CSV")
fi
if [ "$FINAL_GATE" -eq 1 ]; then
  GRADE_ARGS+=(--final-gate)
fi
if [ "$REQUIRE_HELDOUT" -eq 1 ]; then
  GRADE_ARGS+=(--require-heldout)
fi
if [ -n "$OUTPUT_FILE" ]; then
  GRADE_ARGS+=(--output "$OUTPUT_FILE")
fi

if [ -n "$HELDOUT_PATCH" ]; then
  G3_EXIT=0
  : > "$OUT_DIR/g3.jsonl"
  : > "$OUT_DIR/g3.stderr"
  if [ "$G1_EXIT" -eq 0 ]; then
    if [ -s "$HELDOUT_PATCH" ]; then
      git -C "$WORKTREE_DIR" apply "$HELDOUT_PATCH"
    fi
    if [ -z "$HELDOUT_TESTS" ]; then
      HELDOUT_TESTS="$(python3 "$GRADER" extract-heldout-tests --patch "$HELDOUT_PATCH")"
    fi
    if [ -n "$HELDOUT_TESTS" ]; then
      HELDOUT_REGEX="^($(printf '%s' "$HELDOUT_TESTS" | tr ',' '|'))$"
      set +e
      (
        cd "$WORKTREE_DIR"
        timeout "$TIMEOUT_S" go test -race -json ${TASK_FLAGS[@]+"${TASK_FLAGS[@]}"} -run "$HELDOUT_REGEX" "$TASK_PKG"
      ) > "$OUT_DIR/g3.jsonl" 2> "$OUT_DIR/g3.stderr"
      G3_EXIT=$?
      set -e
    else
      G3_EXIT=1
    fi
  else
    G3_EXIT=1
  fi
  GRADE_ARGS+=(
    --heldout-json "$OUT_DIR/g3.jsonl"
    --heldout-exit "$G3_EXIT"
    --heldout-stderr "$OUT_DIR/g3.stderr"
  )
  if [ -n "$HELDOUT_TESTS" ]; then
    GRADE_ARGS+=(--heldout-tests "$HELDOUT_TESTS")
  fi
  if [ -n "$HELDOUT_CHECKS" ]; then
    GRADE_ARGS+=(--heldout-checks "$HELDOUT_CHECKS")
  fi
fi

python3 "$GRADER" "${GRADE_ARGS[@]}"
