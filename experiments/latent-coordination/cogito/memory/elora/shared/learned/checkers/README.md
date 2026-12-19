# One GPU, 1,000 concurrent checkers games

[Next experiment with the 8B model and FARI memory](combined/README.md)

On Elora’s RTX 3090, 1,000 games of self-play took **228 ms in FP16 and 232 ms in FP32** at the median. The 1.6% difference falls within the run-to-run spread. Kernel execution accounted for less than 2% of elapsed time. The CPU generated legal moves and board features, and the host exchanged each batch with the GPU through a local pipe.

| Precision | Plies | Decisive | Repetition stops | Quiet stops | All games, median | CUDA kernels, total median |
|---|---:|---:|---:|---:|---:|---:|
| FP16 | 130,394 | 766 | 128 | 106 | 228.22 ms | 3.763 ms |
| FP32 | 131,123 | 764 | 134 | 102 | 231.96 ms | 3.847 ms |

[Three measured runs per precision](clean/runs.json) produced identical trajectories within each precision. GPU samples [before](clean/gpu_before.csv) and [after](clean/gpu_after.csv) showed 24,094 MiB free. In the [first, shared-host measurement](runs.json), contention pushed the first two runs above 900 ms. Both experiments produced the same games and weights. Neither hit the 500-ply cap.

On the same 131,123 FP32 positions, 117,728 had multiple legal choices. The two precisions agreed on 130,796 greedy decisions (99.75%) and 131,045 sampled decisions (99.94%). In independent self-play, 928 paired games had identical moves and 955 ended in the same outcome category. Winning counts alone do not measure relative playing strength because both sides use the same precision.

## What ran

- Each private game starts at a barrier, with one goroutine per active game per ply. Games advance in lockstep. Each GPU launch assigns one CUDA block per live board and one thread per complete legal turn. The batch shrinks as games finish. The timer starts at barrier release and stops when all games terminate. Training, kernel warmup and trace verification are excluded. CUDA events time device execution separately from transfers.
- The shared [449-parameter scorer](model.go) has 12 features, 32 ReLU units and one output. It learned a tactical heuristic from 29,588 random legal turns over 500 games. RMSE on 6,069 turns from 100 separate games fell from 0.588 to 0.00934. This is an imitation benchmark. It uses no language model, FARI store or learned shortcut policy.
- [CUDA](policy.cu) runs scalar FP32 or FP16 fused multiply-adds including accumulation, with weights from the same [FP32 checkpoint](weights.f32). Seeded Gumbel exploration at temperature 0.1 and the final comparison use FP32 in both modes. Each game uses seed pair (82100, game ID). Both players use the same network.
- English checkers rules include mandatory captures, complete jump sequences, forward-only men and crowning ending the turn. Both sides read an immutable four-ply opening move table. A side with no legal turn loses. Three visits to the same position with the same side to move, 80 consecutive noncapturing king plies and the safety cap are experimental stops. No official draw adjudication is claimed.

## Verify or rerun

The [FP16](games16.json.gz) and [FP32](games32.json.gz) archives contain all 2,000 games. Each string in Moves encodes one turn, starting square followed by landing squares, indexed by the alphabet in [selfplay.go](selfplay.go). Replay regenerates legal turns from scratch without the opening table, verifies termination and prints hashes for comparison with the Digest fields.

```sh
go test main.go model.go selfplay.go main_test.go
go run main.go model.go selfplay.go verify
```

For a new run, use a fresh folder with the source files, Go 1.27, CUDA 13.1 and the RTX 3090. This writes outputs in the working directory.

```sh
nvcc -std=c++17 -O3 -arch=sm_86 policy.cu -o policy
go build -o play main.go model.go selfplay.go
CUDA_VISIBLE_DEVICES=0 ./play > runs.json
./play verify
```
