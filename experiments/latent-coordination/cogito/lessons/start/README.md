# Fit the task-start router in Go and Fari 4

Run from the Nectere root. The second command opts into the complete 500-step fit. By default it prints results and leaves the filesystem checkpoints alone.

```sh
CGO_ENABLED=0 go test ./experiments/latent-coordination/cogito/lessons/start/...
CGO_ENABLED=0 go run ./experiments/latent-coordination/cogito/lessons/start
```

Append `-out "$PWD/candidate.f32"` to the run command for a new 1,040-byte candidate. Existing paths are refused. No deployment or model selection happens here.

The [authored examples](../train_start.py) cover 12,500 possible combinations of cost rank, prior, path count, two edge counts, read-only status and rework. Go computes pressure from the weighted workload at thresholds 4, 8 and 16. The [Fari 4 rule](labels.fari) combines pressure with responsibility, shifted prior and rework to label each example. The tests compare these labels against an independent calculation on the entire grid. The generated Go package is included. To check it with the corresponding Fari compiler, run the following from this directory.

```sh
faric go -package labels labels.fari | cmp - labels/policy_gen.go
```

This is a fresh fit. PCG seeds (109, 1) shuffle the grid for a new split, different from the historical PyTorch permutation. The first 2,500 rows remain held out. PCG seeds (109, 2) initialize the weights and biases uniformly within ±1/√fan-in. The 11→16→4 ReLU network uses full-batch AdamW, a 0.04 learning rate and inverse-square-root class frequency weights. Training and optimizer state use float64. Evaluation uses the exported float32 layout. The frozen comparison calls the resident router through signed, in-process Fari requests after training.

| Local check | Agreements |
| --- | ---: |
| Candidate and authored policy, training | 10,000 / 10,000 |
| Candidate and authored policy, held out | 2,500 / 2,500 |
| Frozen router and authored policy, full grid | 12,500 / 12,500 |
| Candidate and frozen router, full grid | 12,500 / 12,500 |

Two local runs produced identical candidate files. The candidate and frozen checkpoint have different bytes. The command reports any change in signed profile choices and fails on disagreement with the published labels.

Confidence matters because the host checks it before changing a model or its effort level. On this run, 4,504 of 12,500 confidence values differed at Fari's 16-bit precision. The largest absolute difference was 0.507073. At each of the [default thresholds](../../../../../internal/swarm/model_taper_policy.go) of 0.68 and 0.75, two examples became eligible for a switch and two lost eligibility. The counts at the two thresholds can overlap. Other constraints also apply to real tasks. Keep the candidate offline pending a routing trial.
