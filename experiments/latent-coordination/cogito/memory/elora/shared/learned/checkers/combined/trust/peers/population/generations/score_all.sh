#!/bin/sh
set -eu
root=$(CDPATH= cd "$(dirname "$0")" && pwd)
for name in fixed champion wide_fixed wide_champion equal
do
  case "$name" in
    fixed|wide_fixed) seed=640001 ;;
    champion|wide_champion) seed=650001 ;;
    equal) seed=660001 ;;
  esac
  case "$name" in
    fixed|champion) arms="g1 g10 previous alone cold" ;;
    *) arms="g1 g10 search alone" ;;
  esac
  (
    cd "tests/$name"
    echo "$name"
    python3 -B "$root/score.py" --start "$seed" --batches 12 --arms $arms --focus g10
    if [ -n "${RUNNER:-}" ]
    then
        "$RUNNER" verify
    fi
  )
done
