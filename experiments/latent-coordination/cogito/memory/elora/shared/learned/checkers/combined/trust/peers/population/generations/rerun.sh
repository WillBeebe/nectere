#!/bin/sh
# Execute from a new child directory of the previous population experiment.
set -eu
umask 077
export GOMAXPROCS=12 CUDA_VISIBLE_DEVICES=0
test -x ./population
test -f ../confirmation/results/350001-taught.json.gz
test -f ../models/refined.json.gz
test -f ../lessons/teachers.ftm
for file in models lessons
do
  ln -s "../$file" "$file"
done
nvcc -std=c++17 -O3 -arch=sm_86 policy.cu -o policy
if [ -s ../probe/map.gz ]
then
  mkdir probe
  ln -s ../../probe/map.gz probe/map.gz
else
  ./population collect
fi
./population calibrate
(cd calibration && ../population verify && python3 -B ../score.py --start 610001 --batches 6 --arms level0 level1 level2 level3 level4 level5 level6 level7 level8 level9 --focus level9)
./population evolve
python3 -B history.py
./population preview
(cd preview && ../population verify)
mkdir final
cd final
for item in models lessons weights.f32 lineage calibration population
do
  ln -s "../$item" "$item"
done
sed 's/N=1000,L=128/N=6000,L=128/' ../policy.cu > wider.cu
nvcc -std=c++17 -O3 -arch=sm_86 wider.cu -o policy
sha256sum ../PROTOCOL.md > locked.sha256
./population early > early.log
./population late > late.log
sha256sum -c locked.sha256
RUNNER="$PWD/population" sh ../score_all.sh
./population compare
for name in fixed champion
do
  seed=640001
  if [ "$name" = champion ]; then seed=650001; fi
  (cd "replacement/$name" && ../../population verify && python3 -B ../../../score.py --start "$seed" --batches 12 --arms g10 founder unpruned --focus g10)
done
