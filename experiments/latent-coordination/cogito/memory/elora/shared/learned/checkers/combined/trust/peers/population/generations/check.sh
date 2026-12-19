#!/bin/sh
# From generations/, using the saved output.
set -eu
runner=$(sh build.sh)
(cd tests && shasum -a 256 -c ../locked.sha256)
python3 -B history.py
(cd calibration && "$runner" verify && python3 -B ../score.py --start 610001 --batches 6 --arms level0 level1 level2 level3 level4 level5 level6 level7 level8 level9 --focus level9)
(cd preview && "$runner" verify)
RUNNER="$runner" sh score_all.sh
for name in fixed champion
do
  seed=640001
  if [ "$name" = champion ]; then seed=650001; fi
  for f in "tests/$name/results/"*-g10.json.gz
  do
    cmp "$f" "replacement/$name/results/$(basename "$f")"
  done
  (cd "replacement/$name" && "$runner" verify && python3 -B ../../score.py --start "$seed" --batches 12 --arms g10 founder unpruned --focus g10)
done
