#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p build
faric=${FARIC:-../../../fari/games/tell/build/faric}
"$faric" game shared.fari >build/collective.cjs
