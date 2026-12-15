# Verified swarm tasks

Use `nex_task_create` to require a reproduced binary, a verified numerical aggregate or a behavioral check. Set the digest on one task or on each applicable entry in `tasks`. Use a separate task for each method. Declare one primary output (default `output`). Nectere adds the evidence slot, binds the method and policy to the signed task, and generates both artifacts. The worker cannot fill the evidence slot. Unpinned tasks keep the existing acceptance hash.

Before reporting, approve sharing the binary, signed summaries or behavioral evidence with the swarm. Reviewers and downstream consumers can read both artifacts. Keep credentials, private keys, source data and machine paths out of task content. The operator controls the staging directory, trusted keys and the choice of policy.

## Reproduce a build

1. Choose the owner and witness, source digest and recipe digest independently. Create a signed request with Testis. The [policy](../internal/reproduction/reproduction.go) contains `pair` (the public Tessera pair), `inputs` (fields `source_sha256` and `recipe_sha256`), `request` (the signed Testis packet), and `owner_id` and `witness_id` (the trusted Nexum identity IDs).
2. Set `NECTERE_REPRODUCTION_DIR` to the same private, absolute directory for the daemon and the CLI. Run `dag-ctl reproduce --policy policy.json`. The CLI also accepts `--dir DIR`. It writes the validated policy to `<dir>/<digest>/policy.json`. Copy `result.reproduction_sha256` into the task.

```json
{"name":"release","purpose":"Verify the release binary","reproduction_sha256":"<policy digest>"}
```

3. Have the two operators build independently and sign their Speculum replies to that request. Put the signed envelopes in the `owner` and `witness` fields of `evidence.json`. Supply both files locally.

```sh
dag-ctl reproduce --policy policy.json --evidence evidence.json --owner owner.bin --witness witness.bin
```

4. After verification, submit `nex_work_report` with `content` exactly `sha256:<owner digest>`, using the lowercase artifact digest in the signed owner reply. Portus publishes the approved binary into the swarm store. The `reproduction` slot holds the public policy, replies and verdict. Nectere checks request lifetime, replies, files, returned bytes and signed commitments again before acceptance. Keep staging intact through settlement.

Portus resumes interrupted transfers and accepts identical retries. A different existing file blocks publication. With an absent witness, omit the witness envelope and `--witness`. The CLI reports an unavailable witness or a signed disagreement as `attention` and exits nonzero. Invalid evidence fails verification. Use a fresh request and task when the previous challenge expires. These commands perform local checks and delivery. Operators still run the builds and exchange the replies.

## Combine measurements

Prepare a [Concordia input](../internal/aggregation/aggregation.go) with `schema` set to `nectere.concordia-input/v1`, an approved `study`, a separately trusted public `keyring`, and `summaries` set to `[]`. Optional `min_labs` and `min_samples_per_lab` can raise the study thresholds.

```sh
dag-ctl aggregate --input study.json
```

Use `result.aggregation_sha256` as the task's `aggregation_sha256`. This digest covers the study, normalized trusted keys and effective thresholds. You can obtain it before any labs respond. Have the worker fill `summaries` with signed lab summaries and supply the complete JSON document as the `content` string of `nex_work_report`.

Nectere checks the policy digest and each signature and calculates the sample-count-weighted result. The primary artifact is a Legatus report. The `aggregation` slot holds the exact submitted JSON. A missing lab is visible in the report even when quorum is met. Below quorum, the CLI returns an attention report without a mean and a completed swarm report fails. The verifier recomputes the result at acceptance. The signed summaries disclose counts and statistics. This workflow provides no differential privacy.

## Require a behavioral check

[Instantia](https://github.com/WillBeebe/instantia/tree/v0.1.0) checks whether a calendar formatter preserves the date in the supplied time zone. Nectere runs the installed calendar adapter locally. It supports the fixed suite and a bounded exploration regenerated from an approved seed. The evidence cannot supply a command, executable or file path.

1. Review the candidate, rule, cases and signing identities. Retain the signed claim’s SHA-256 from the approved `instantia open` result independently of the worker’s proof. Put this digest in `counterexample_sha256` when creating the task. For batch creation, set it inside each applicable `tasks` entry.

```json
{"name":"calendar","purpose":"Preserve the date at the supplied offset","counterexample_sha256":"<approved claim SHA-256>"}
```

2. Have the challenger and reviewer [sign their observations](https://github.com/WillBeebe/instantia/blob/v0.1.0/docs/PROTOCOL.md). For a local preview, run `instantia gate -proof evidence.json -pin "$pin"` with the retained digest. The proof includes public identities, inputs, expectations and actual outputs. Share it only with an approved swarm.
3. Submit the canonical JSON from `evidence.json` as the `content` string of `nex_work_report`. Nectere verifies the claim and both observations and recomputes the cases. Only `no_counterexample_in_suite` permits a completed report. A confirmed counterexample, an inconclusive run or invalid evidence blocks completion. Passing covers only the tested inputs.

The primary artifact contains the computed Instantia result. The reserved `counterexample` slot holds the exact submitted proof bytes. At acceptance, Nectere repeats verification and checks the result and proof against the signed report. The method hash is `nex.Hash([2]string{"nectere/instantia-gate/v1", pin})`. A revised candidate requires a new approved claim and task. A receipt for delivering evidence alone cannot pass this check.

## Find available peers

`dag-ctl discover --input request.json` checks Forum listings against local trust, allowed peers and availability. To filter the live Comlink snapshot, set the daemon's `NECTERE_FORUM_INPUT` to the operator-controlled file and include a mapping to full 128-character lowercase base36 Comlink numbers. Replace the placeholders with the trusted key, signed listing objects and real numbers.

```json
{
  "query": {"capabilities": ["build"]},
  "allowed_peers": ["worker-a"],
  "availability": {"worker-a": true},
  "peer_numbers": {"worker-a": "<full Comlink number>"},
  "trust": {"schema": "forum.trust/v1", "issuers": [{"issuer_id": "ops", "public_key": "<base64 public key>"}]},
  "directory": {"schema": "forum.directory/v1", "listings": ["<signed listing object>"]}
}
```

Call `nex_federation_peers` with `{"forum":true,"limit":10}`. Nectere ranks only online, eligible peers with a free slot. At the 256-peer snapshot cap it reports an incomplete snapshot. Discovery grants no work permission, starts no connection and cannot be combined with `refresh_profiles`. Retain Forum revision high-water marks in `watermarks` across runs to detect rollback.

## Check prior handoffs with Fides

Use [Fides](FIDES.md) to check a worker's disclosed history before offering work. Supply independently retained task IDs and result hashes alongside a raw proof export. For cross-swarm history, use `standing propose` and `standing accept` to link each worker key to one principal and goal. Pass one `--binding` per link. Selected exports can omit prior attempts. To check completeness within a scope, supply `--attestation` with a checkpoint obtained independently from the observer.

```sh
dag-ctl standing compute --pins pins.json --proofs proofs.json > standing.json
dag-ctl standing verify --pins pins.json --proofs proofs.json --standing standing.json
```

## Inspect results and recheck evidence

For finalized handoffs, the swarm or DAG run directory receives a Legatus report under `reports/<result hash>.json`. Accepted handoffs also create Vestigium claims named `task-<task ID>` in `vestigium.json`, linked by signed dependency pins. The default expiry is 24 hours. Override it with a positive Go duration in `NECTERE_EVIDENCE_TTL`. Replaying a settlement never renews expired evidence. A missing upstream or a projection error leaves the signed settlement intact and raises attention when the report can be written.

```sh
legatus render -strict -dir reports -out overview.html
dag-ctl recheck --graph vestigium.json --bindings bindings.json --plan
```

Use [trusted pipeline bindings](VESTIGIUM.md) to recheck stale claims. Inspect the plan before running or watching a graph. Discovery, a dashboard status and a fresh claim cannot grant permission to run a pipeline.

## Test both repositories locally

The default build uses the released Nexum module. To check all three methods against a sibling checkout containing `nex.VerifyRequiredMethod`, run the following from Nectere. The temporary module file keeps local paths out of `go.mod`.

```sh
scratch=$(mktemp -d)
cp go.mod go.sum "$scratch/"
go mod edit -modfile="$scratch/go.mod" -replace="github.com/WillBeebe/nexum/v3=$PWD/../nexum"
go test -modfile="$scratch/go.mod" -tags=nexum_integration ./internal/swarm -run '^TestNexumRequiredMethods$'
```

Each subtest settles a real signed task locally, exports its handoff and verifies it with Nexum. Both a one-byte proof change and a different policy digest must fail.
