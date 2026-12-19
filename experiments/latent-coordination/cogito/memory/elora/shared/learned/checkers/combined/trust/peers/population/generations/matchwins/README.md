# Can game wins select better FARI lessons?

**The final population won 61.14% against the fixed checkers opponent.** Ten generations of 1,000 learners each played 192 training games per learner. No generation produced a combination of replacements strong enough to pass the game-level check. The original 1,470 rules stayed in service. This run did not reach 80%.

[Protocol](PROTOCOL.md) · [Training and retention audit](school/history.json) · [Fixed benchmark](fixed/results/scores.json) · [Champion matches](champion/results/scores.json) · [All generations](diagnostics/results/scores.json)

## What we learned

With generation 10's private heads held fixed, the founder rules yielded **291 additional wins** in 18,000 games over the unaided players (+1.617 percentage points, paired 95% interval +0.767 to +2.466). Against the earlier champion they yielded **261 additional wins** (+1.450 points, +0.607 to +2.293). The paired difference from generation 1 on the original opponent was only +0.039 points (−0.216 to +0.294). Restoring the founder library reproduced every final move in both panels, as expected.

| Player | Fixed opponent | Previous champion |
|---|---:|---:|
| Original trained population | 61.278% | 34.122% |
| Generation 1 | 61.100% | 34.111% |
| Generation 10 | **61.139%** | **34.044%** |
| Generation 10 with no messages | 59.522% | 32.594% |
| Generation 10 with original packet | 61.139% | 34.044% |
| Generation 10 with its rejected draft | 61.189% | 33.950% |
| Generation 10 with random replacements | 61.000% | 34.011% |

Each column uses 18,000 matched games per policy, nine per color for every learner. The primary result was 11,005 wins, 2,817 losses and 4,178 stops (Wilson 95% interval 60.424–61.849%). Against the champion it was 6,128 wins, 6,147 losses and 5,725 stops. All stops count as zero wins. Intervals cover variation over game streams for one lineage. They do not describe the variation between training runs.

## What was retained

The [screen](retain.go) puts an incumbent and challenger into matched games with opposite assignments for each decision type. It credits only differences in wins, including stops as zero. Several rules are randomized in each game, so the estimate for any single rule is noisy. A second, independent comparison tests the complete proposed library against its predecessor. The 1,742 replacements suggested by discovery produced the following net wins on fresh games.

| Generation | Proposed changes | Net wins in 8,000 validation pairs | Changes accepted |
|---|---:|---:|---:|
| 1 | 175 | −58 | 0 |
| 2 | 185 | +4 | 0 |
| 3 | 172 | +8 | 0 |
| 4 | 150 | −4 | 0 |
| 5 | 173 | +12 | 0 |
| 6 | 168 | −25 | 0 |
| 7 | 172 | +14 | 0 |
| 8 | 185 | −14 | 0 |
| 9 | 194 | +19 | 0 |
| 10 | 168 | −2 | 0 |

The acceptance margin in the [protocol](PROTOCOL.md) makes small positive differences insufficient. Rejection does not prove that every candidate is bad. The benchmark supports keeping the current library. It gives little evidence of progress through inheritance. This run also changed the training budget from 24 to 192 games, so attributing the difference from the earlier 57.23% result solely to the new retention method would overstate the evidence.

## Implementation and verification

The [runner](engine.go) retains the original eligibility, two-candidate rule, board features and limited capture forecast. The build excludes expanded search. Elora's 3090 ran the frozen FP16 proposer in batches of up to six seeds. The CPU trained 10,000 distinct 272-parameter heads on 28,638,475 randomized examples from 1.28 million self-play and 640,000 ladder games. Private neural fitting still uses material and terminal outcomes. Only whole-game wins drive retention. The first batch of 6,000 champion games matched the earlier calibration traces byte for byte.

The audit reconstructs the 120,000 discovery pairs' assignments, counts credit using the recorded situation visits and terminal wins, checks the 80,000 validation pairs and decodes each FARI packet independently. These stages retain summaries and decisions. They do not include full move histories. All 312,000 final and diagnostic games replayed legally on the Mac, covering 43,820,457 half-moves. Scores matched Elora's. The same seeds appear across conditions.

To verify, run these commands from here with the [parent builder's dependencies](../METHODS.md).

```sh
set -e
shasum -a 256 -c protocol.sha256
shasum -a 256 -c frozen.sha256
python3 -B audit.py
RUNNER="$(sh build.sh)" sh scores.sh
```

To rerun on Linux amd64, use a fresh child folder of the preceding generations run on Elora, with its calibration traces and upstream symbolic links intact. Supply the output from `GOOS=linux GOARCH=amd64 sh build.sh` as `population`, along with this protocol, scores.sh, audit.py and the parent history.py and score.py. The policy binary must support 6,000 games per call. The transport assumes the checked amd64 native layout. Stage the original mapping examples as described in the parent methods if the raw probe directory is absent.

```sh
set -eu
umask 077
export GOMAXPROCS=14 GOMEMLIMIT=10GiB GOGC=200 CUDA_VISIBLE_DEVICES=0
for x in models lessons probe weights.f32
do
  ln -s "../$x" "$x"
done
ln -s ../final/policy policy
./population parity
./population cycle
sha256sum school/g*/teachers.ftm school/g*/heads.json.gz > frozen.sha256
./population panels
./population diagnostics
sha256sum -c frozen.sha256
python3 -B audit.py
RUNNER="$PWD/population" sh scores.sh
```

[Earlier 24-game experiment](../README.md) · [Separate chess stress test](../../../../../../../chess/README.md)
