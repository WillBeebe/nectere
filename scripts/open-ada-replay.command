#!/bin/sh
# Keep private recordings separate from the workspace daemon.
set -eu
umask 077
cd "$(dirname "$0")/.."
url=$(bin/dag-ctl daemon url --ensure --host codex \
  --data-dir "$HOME/Library/Application Support/nectere/ada-live" \
  --runner "$PWD/sidecars/dag_runner/dag-runner")
case "$url" in
  http://127.0.0.1:*) open "${url}#ada-agents" ;;
  *) echo "Expected a local Nectere dashboard." >&2; exit 1 ;;
esac
