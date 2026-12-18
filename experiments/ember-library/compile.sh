#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
game=${GAME:-../../../fari/games/checkers}
mkdir -p build
if [[ ! -x "$game/build/faric" ]]; then make -C "$game" build/faric; fi
cat "$game"/{rules,features,weights,opponent,fixtures}.fari policy.fari "$game"/scene.fari > build/library.fari
"$game/build/faric" game build/library.fari >build/library.cjs
