# Replaying the billion-parameter study

Run the commands below from the parent `scale` directory. The test reconstructs the unlabeled inputs from the dictionary and panels, checks CUDA prediction digests, and uses Go and the generated Fari policy to rescore every case. This path requires no GPU, checkpoints or Python.

```sh
go test -run 'TestBillionEvidence|TestCopyLimits|TestScoreBillion' .
```

## With the saved checkpoints

The working copy has an ignored `checkpoints` directory. The initial 1B file contains 4,001,519,728 bytes, including its COG1 header. On a 64-bit machine, allow at least 4 GB of free memory plus room for the Go runtime. The CLI streams the digest first. Only the explicit large loader accepts this size.

```sh
go run . -task billion-verify
go run . -task predict -model billion "my keys are in the blue bag no actually in the green bag"
go run . -task billion-local
go run . -task billion-inputs
go run . -task billion-score
go run . -task billion-report
```

The local benchmark checks 16 training probes and 17 clean prompts. The final command uses all four saved trial directories and writes `checkpoints/study.json`. It never overwrites registered evidence. The original model comparison page stays on its three smaller, read-only parsers.

## Training and CUDA evaluation

1. Run `go run . -task prepare -dir fresh` and `go run . -task billion-inputs -dir fresh`. Check that the training digest matches the [original study](../results.json) and there are zero panel matches. The model inputs contain neither original strings nor gold labels. The forced split excludes duplicates at the word-ID level. This does not exclude similar sentences or shared grammar.
2. Use a scratch directory on a CUDA machine with PyTorch 2.8.0, CUDA 12.8 and NumPy. Copy `train.py`, `billion/fit.py`, `billion/evaluate.py`, `billion/repeat.py`, `fresh/data.json` and `fresh/train.gz` into it. Run `python fit.py`. It imports the original training adapter. For the controls, use the two archived checkpoints with their metadata or run `python train.py` to regenerate them. Regeneration can change low-order bits and the frozen comparison.
3. Copy `fresh/inputs.json` to the same directory once training has finished. Run `python evaluate.py`, then `python repeat.py`, then `python evaluate.py --bf16`. Each repeated pair saves separate weights. Allow space for three 4 GB checkpoints and the two smaller controls. The second and third 745K prediction arrays reuse the first 745K run. They do not represent further training. Only the original checkpoints were retained locally after this experiment.
4. Retrieve the first models, their metadata and parity probes, `gpu.json`, `timing.json`, and the 8343, 8344 and bf16 subdirectories containing fresh prediction and timing files. The repeats also need `large.json` and `billion.json`. Work under `fresh`. Place copies of `inputs.json` and `vocab.json` in each subdirectory. Run the local commands above with `-dir fresh`. The regression section compares the original results against the previous study. Differences on new seeds or BF16 are expected.

See the [protocol](PROTOCOL.md) for the measurement boundaries and the [report](results.json) for the pinned results.
