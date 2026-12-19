#!/bin/sh
set -eu
root=$(pwd)
scorer=../score.py
if [ -f score.py ]; then scorer=score.py; fi
for dir in fixed champion diagnostics
do
  case "$dir" in
    fixed) start=1400001 ;;
    champion) start=1410001 ;;
    diagnostics) start=1420001 ;;
  esac
  (
    cd "$dir"
    echo "$dir"
    if [ "$dir" = diagnostics ]
    then
      python3 -B "$root/$scorer" --start "$start" --batches 6 --arms g1 g2 g3 g4 g5 g6 g7 g8 g9 g10 --focus g10
    else
      python3 -B "$root/$scorer" --start "$start" --batches 18 --arms g1 g10 previous alone founder draft random --focus g10
    fi
    if [ -n "${RUNNER:-}" ]; then "$RUNNER" verify; fi
  )
done
