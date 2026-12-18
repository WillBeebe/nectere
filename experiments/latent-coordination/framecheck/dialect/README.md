# Check a learned Fari word

From `experiments/latent-coordination`, run the saved [dialect](../../dialect/)
through Nectere’s Fari v1 package.

```sh
export GOPROXY=off
go test -mod=readonly -race ./framecheck/...
go run -mod=readonly ./framecheck/dialect < dialect/wire.json
```

To confirm the supplied tables and bundle digest come from the saved model,
recompute the tables and compare the [whole report](results.json). With cached
dependencies, run the following in Bash or Zsh.

```sh
set -o pipefail
uv run --offline --python 3.12 --with numpy==2.5.5 python -B dialect/learn.py wire dialect/model.json |
  GOPROXY=off go run -mod=readonly ./framecheck/dialect |
  diff -u framecheck/dialect/results.json -
```

Each of 64 possible worlds has six binary flags. A fresh pair of disposable
identities pins the supplied checkpoint digest. The sender signs a `say`
with token `301 + words[world]`. After opening the message, the peer indexes
one of eight answer rows using only the received token minus 301. It signs a
`refer` citing that utterance with six tokens of 401 or 402. The evaluator
opens the response and compares each decoded bit with the corresponding flag
of the world, least significant bit first. Both endpoints must agree on the
signed history after each turn.

The saved model (seed 31, fold 0) passed all **128 frames**. It recovered
300 of 384 bits and 6 of 64 worlds overall. On the 16 held-out worlds it
recovered **70 of 96 bits** and **zero complete worlds**. These counts cover
one frozen model. The [full study](../../dialect/results.json) includes other
seeds, folds and fixed baselines.

This checks message integrity and scores the meaning separately. The
[control](main_test.go) swaps word assignments to flip one answer per world.
All signatures remain valid and exactly 64 more bits are wrong. Both
endpoints and tables live in one local process. No network or persistent
identities participate.
