# Replay the trained speaker through Nectere Fari

The [full held-out run](results.json) verified 5,120 frames in 1,536 synthetic
dialogues. The generator provided 1,536 initial `say` frames. The learned
policy chose 1,024 `which`, 1,024 `clarify` and 1,536 `refer` responses.
The renderer copied the values and supplied the references. See the
[speaker experiment](../speaker/) for semantic accuracy.

## Reproduce

Run from `experiments/latent-coordination` with Go 1.26, uv, Python 3.12
and cached dependencies. To check the 24 saved examples, use the following
commands. The report should count 80 frames.

```sh
export GOPROXY=off
go test -mod=readonly -race ./framecheck
go vet -mod=readonly ./framecheck
go run -mod=readonly ./framecheck -bundle speaker/speaker.npz < speaker/dialogues.jsonl
```

To re-run inference from the checkpoint on the full `pairs` split and
compare both digests and counts, use Bash or Zsh on macOS or Linux.

```sh
set -o pipefail
uv run --offline --python 3.12 --with numpy==2.5.5 python -B speaker/speaker.py export \
  --all-dialogues /dev/stdout |
  GOPROXY=off go run -mod=readonly ./framecheck -bundle speaker/speaker.npz |
  diff -u framecheck/results.json -
```

## What passes

Each line contains a unique dialogue ID and a list of frames. A `ref`
counts from 1 within the list. The adapter resolves it to the prior frame’s
signed ID. For each dialogue it creates two disposable Nexum identities and
two [Fari v1 streams](../../../fari/README.md) pinned to the same ordered
authors, ID and SHA-256 of the supplied checkpoint. Each turn must use the
experiment’s token vocabulary, pass `SignAs` at its sender and `Open` at
its peer, preserve the tokens and reference and leave both history roots
equal. Any failure exits before printing a summary. The report hashes
the JSONL bytes separately to make drift visible.

The [tests](main_test.go) change a signed dispute (`22`) into a match (`21`).
The receiver rejects the change, accepts the original and rejects its replay.
Both readings pass when chosen **before** signing. Other controls cover
a different bundle, a self-directed question, a second answer to a question,
an invalid reference and an unknown token.

This checks the generated utterances offline. A single local process controls
both endpoints and signs the supplied examples. Checking a bundle digest
alone cannot establish model provenance, whether the answer was correct or
whether a real participant agreed. Keys, signed packets and roots are
ephemeral. No mesh call, live identity, delegation or settlement is involved.
