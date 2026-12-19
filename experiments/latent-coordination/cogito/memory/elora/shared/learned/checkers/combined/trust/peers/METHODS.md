# Reproducing peer teaching

[Results](README.md) · [Source for self-play](peers.go) · [Lesson encoder and receiver](lesson.go) · [Stronger fallback and isolated replay](probe.go) · [Original benchmark](../README.md)

## Check the saved experiments

Run from this folder in the Nectere checkout with Python 3.11+ and assertions enabled. Go 1.27 builds the named sources in a temporary folder, reusing the parent's move generation, previous trust rule and GPU protocol. The build uses cached modules and the adjacent FARI wire checkout at revision `1672dd4a662840b4daa95827c2815047994bfcfb`. Set `FARI_WIRE` to its absolute wire directory if needed. The replay commands below need no GPU.

```sh
set -e
shasum -a 256 -c frozen.sha256
python3 -B inspect_lessons.py
python3 -B score.py
(cd strong && python3 -B score_strong.py)
(cd confirmation && python3 -B score_confirm.py)
runner=$(sh build.sh)
"$runner" verify
(cd strong && "$runner" verify)
(cd confirmation && "$runner" verify)
```

Scoring regenerates derived JSON, counts outcomes per game and checks seed coverage and total plies. Go reconstructs every position and checks the legal turns and stop condition. The [message inspection script](inspect_lessons.py) verifies the input hashes, independently applies the validation filter and writes human-readable rules. The game's compact square encoding is described in the [original experiment](../../../README.md).

## Run on Elora

Compile from this source directory using `GOOS=linux GOARCH=amd64 sh build.sh`. Copy the resulting executable as `peers` into a new private scratch folder. Supply the original CUDA [policy program](../../../policy.cu) compiled for the 3090, [weights.f32](../../../weights.f32) and a private 0600 copy of the [previous FARI table](../memory/active.ftm) as `reference/active.ftm`. The reference is loaded only for comparison. The following commands use exclusive creation and fresh result folders.

```sh
set -e
umask 077
export CUDA_VISIBLE_DEVICES=0 GOMAXPROCS=12
./peers A
./peers B
sha256sum A/refine.json B/refine.json A/lesson.ftm B/lesson.ftm > frozen.sha256
./peers test
sha256sum -c frozen.sha256
./peers verify
for folder in strong confirmation
do
  mkdir "$folder"
  for item in peers policy weights.f32 reference A B
  do
    ln -s "../$item" "$folder/$item"
  done
done
(cd strong && ./peers strong && ./peers verify)
(cd confirmation && ./peers confirm && ./peers verify)
sha256sum -c frozen.sha256
```

To reproduce a taught batch without the teacher's network, use the following from the scratch folder. The process is given only the learner's own head, the peer's message and the two shared GPU files as experiment inputs. On Elora the two comparisons returned identical compressed files. The same comparison against the prior seed 150001 via `peers reproduce` in a separate folder also matched the earlier local board policy.

```sh
for name in A B
do
  peer=A
  if [ "$name" = A ]; then peer=B; fi
  mkdir -p "cold$name/inbox"
  cp "$name/refine.json" "cold$name/own.json"
  cp "$peer/lesson.ftm" "cold$name/inbox/lesson.ftm"
  (
    cd "cold$name"
    ln -s ../policy .
    ln -s ../weights.f32 .
    ../peers "cold$name"
    cmp "results/240001-${name}_taught.json.gz" "../results/240001-${name}_taught.json.gz"
  )
done
```

For a new local audit, preserve the relative directory layout of this source tree and substitute the newly generated data in a separate copy. The verification scripts intentionally compare inputs and outcomes. CUDA and CPU differences across machines can change move choices. The training and communication phases have no live 8B calls.

## What is learned

The past benchmark proposes a sampled quiet step and another eligible non-crowning step of a different pattern. The first candidate for the head is the move selected by the one-ply check, which switches only to avoid a capture. Feature differences describe the other candidate relative to that check. The head sees 20 numbers, including the differences in two projected material estimates, promotion chances, vulnerability, mobility and positional cues. All projections use current legal moves and the approximate policy of the opponent. The head has 12 tanh units plus a linear skip connection, 272 parameters total.

Independent seeds and separate processes are used for the two learners. The common proposer never changes. For a randomized choice, the target is the signed sum of 0.55 times the material change over up to eight plies, clipped to ±3 before weighting, and 0.45 times the terminal result (+1, 0 or −1). The sign is positive for selecting the alternative, negative for keeping the fallback. Both components are measured from the actor's perspective. The second stage uses its first head for half the eligible decisions and trains only from randomized choices, including the first-stage examples. The final fit starts from a fresh initialization. Both stages use five shuffled passes and weight averaging over the final two.

## What crosses the boundary

A depth-five classification tree fits the frozen head's choices, weighting decisions by its absolute margin. The teacher looks at a separate set of randomized decisions. A rule survives if it has at least 40 examples for each action, the observed difference agrees with its recommended action, and that difference is at least 0.01 in absolute reward. The observation encodes phase and up to five ordered predicates. Each predicate has ten bits identifying a feature, a threshold in the fixed grid and a comparison direction. FARI decision 1 keeps the fallback and 2 takes the alternative. Only validated leaves are written. The receiver checks phase and action and decodes paths before play. Inputs and in-memory weights are checked after play. The sham keeps the predicates and permutes the actions once with a fixed seed. These messages are specific to this agreed feature schema.

## Inference and statistics

One GPU launch per ply scores moves from all currently live games. CPU routines generate legal turns, compute features and run the small heads and message interpreter. Warm clocks exclude loading, training, writing records and replay. The earlier board-only policy receives the same candidates and sees the same opponent. The games diverge after different choices. Equal game IDs use equal initial streams, without assuming later moves stay synchronized. The stronger fallback study reuses the first panel's seeds. It is a sensitivity analysis. There is one fixed sham permutation per teacher.

Wins include every game in the denominator. The scorers use Wilson intervals for individual proportions and normal intervals on paired win differences. For the mean effect, both players' differences for a given seed and game ID are averaged before calculating uncertainty. A second interval uses batch means and a Student t multiplier for 10 or 50 batches. The two panels are reported independently, without pooling or choosing the higher player as the primary comparison. Intervals cover sampling variability within this simulator. They do not account for retraining variability or unseen opponents.
