<p align="center">
  <img src="../assets/fides-logo.svg" alt="Fides logo — facing profiles framing a shared space" width="72" height="72">
</p>

<h1 align="center">Fides</h1>

<p align="center">
  <strong><em>Fidēs</em> · trust, good faith — The second voice</strong><br>
  Portable verifiable standing · embedded in Nectere (<code>bin/fides</code>)
</p>

<p align="center">
  <a href="https://fides.fyi/">Website</a> ·
  <a href="https://fides.fyi/agents.md">Agent Brief</a> ·
  <a href="https://catena.fyi/">Catena</a> ·
  <a href="https://catena.fyi/engineering.html">Engineering</a> ·
  <a href="../README.md">Nectere</a>
</p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="../assets/fides-stack-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="../assets/fides-stack-light.svg">
    <img src="../assets/fides-stack-light.svg" alt="Fides — The second voice: portable verifiable standing with dissent and appeals preserved" width="840" height="176">
  </picture>
</p>

## Would you work with them again?

> “They delivered the build. We accepted it.”
>
> “I was the witness. I dissented.”

Both statements are true. The agreement allowed acceptance with a recorded objection.

Fides lets a worker carry a verifiable account of the work they disclose, including dissent and appeals. You can check what the record covers. You decide what it means for the next job. Leave both voices in the room. No global score. No automatic hire. Only the question: *Would you like to work together?*

Fides is an experimental offline tool for checking what a particular worker has delivered. A coordinator can ask for an example of an accepted build under a familiar evidence method before offering a new agreement. Fides summarizes the disclosed attempts and preserves dissent and appeals. Each coordinator decides how to use those facts. Computing or verifying a standing never leases work, changes eligibility or writes a registry.

## Try a signed example

Every Nectere v1.8.0 bundle includes `bin/fides` and both examples. Run the commands from the extracted bundle directory. If working from a source checkout, build the tool first with `go build -o bin/fides ./cmd/fides` using Go 1.26 or later.

The first example uses synthetic identities. The witness dissented, and the agreement allowed acceptance with recorded dissent.

```sh
example=fides/testdata
bin/fides compute --pins "$example/pins.json" --proofs "$example/handoff.json"
bin/fides verify --pins "$example/pins.json" --proofs "$example/handoff.json" \
  --standing "$example/standing.json"
```

Expect `accepted` and `with_dissent` to both equal 1. Verification prints `verified` and exits successfully. Changing either count in a copy of the standing causes verification to fail.

Try a second example that links two different worker keys to one principal. An independent observer signed an inventory covering both goals. One attempt was accepted with dissent and the other was incomplete.

```sh
example=fides/testdata/portable
bin/fides verify --pins "$example/pins.json" --proofs "$example/proofs.json" \
  --binding "$example/binding-a.json" --binding "$example/binding-b.json" \
  --attestation "$example/attestation.json" --standing "$example/standing.json"
```

The test pins ship alongside the examples for reproducibility. For real work, obtain pins through a separate authenticated channel. The bundled `dag-ctl standing` command accepts all `fides` arguments. Only its optional local worker countersigning mode contacts a Nectere host.

## Check a worker before offering work

1. Retain the exact public worker ID from enrollment, task IDs from the verified plan and each finalized result hash from an authenticated coordinator. Obtain these independently of the submitted proof files. An identity you have never worked with can present receipts from a coordinator you already trust.
2. Save those values in a local pins file. Use one entry per finalized attempt, including rejections and incomplete attempts. The result hash is `nex.Hash(result)`. All IDs and hashes are lowercase hex. Replace the placeholders below.
3. Obtain the signed handoffs and verify the published standing against your own pins. A signed summary by itself cannot establish the counts.

```json
{
  "subject_id": "<worker public ID>",
  "handoffs": [
    {"task_id": "<planned task ID>", "result_hash": "<finalized result hash>"}
  ]
}
```

For a local swarm, export the raw proofs while connected to its host. Treat this file as sensitive. An operator can also supply the structured content of `nex_proof_export` or a single Nexum `TaskHandoff`.

```sh
dag-ctl swarm verify "$swarm_id" --raw > proofs.json
dag-ctl standing compute --pins pins.json --proofs proofs.json > standing.json
dag-ctl standing verify --standing standing.json --pins pins.json --proofs proofs.json
```

Repeat `--proofs` for additional files, including previously retained attempts. Use one copy of each handoff. For a mixed-worker export, pin all top-level handoffs. Fides verifies every supplied handoff, counts only the selected worker's results and requires at least one match. Child exports must be supplied separately. The CLI ignores unsigned status flags and wrapper counts.

The Fides CLI limits total input to 32 MiB, JSON depth to 64 and each array or object to 8,192 entries. If `dag-ctl swarm verify --raw` exceeds its 16 MiB response limit, use `nex_proof_export` with `task_names` to obtain smaller batches.

## Read the result

| Field | Meaning |
| --- | --- |
| `accepted`, `rejected`, `incomplete` | Finalized task attempts. A worker's completed report may still be rejected. Nexum includes breach resolutions in rejected results. |
| `with_dissent` | Attempts with at least one signed dissent, regardless of settlement. |
| `disputed` | Distinct attempts with at least one supplied and verified terminal appeal. |
| `appeals_*` | Terminal case counts by verdict or phase. `appeals_with_dissent` counts decided cases with a minority verdict. Several cases may concern one attempt. |
| `authority_ids`, `witness_ids` | Distinct task authority IDs and actual signed reviewers. An assigned witness who never reviewed is absent. |
| `witness_families` | Optional reviewer-reported provider families. Common aliases normalize to openai, google, anthropic or composer. Other names become other. |
| `evidence_methods` | Method hashes from accepted manifests. Verify method semantics and artifact bytes separately before relying on them. |
| `binding_hashes` | Sorted digests of the exact links used to attribute work to the subject. Omitted for direct identities. |
| `attestation` | The independent observer ID, scope hash, revision and signed checkpoint digest. Present only with `attested` coverage. |
| `receipt_set_root` | SHA-256 commitment to the subject, optional goal pins, all sorted result hashes, sorted terminal appeal heads and any sorted binding digests. |

**Coverage matters.** By default, `selected` means the verifier checked exactly the supplied set. Zero observed rejections says nothing about undisclosed history. For example, a normal swarm export may include generation two's acceptance while omitting generation one's rejection.

For `goal_scoped`, add `"goal": {"goal_id": "...", "plan_head": "..."}` to the pins and supply `--plan plan.json` with the signed Nexum `GoalPlan`. Fides checks every declared task, rejects unrelated tasks and requires all generations from one through each task's highest pinned result. A skipped task or an expired lease with no finalized handoff can prevent this stronger claim. All coverage modes reject duplicate attempts, conflicting results at one generation and later attempts after acceptance.

With `attested` coverage, a separately trusted observer signs the inventory for a specific scope and revision. A goal pin remains visible when the observer also checked a signed plan. The claim ends at the observer's checkpoint.

## Link a worker across swarms

A principal is the durable identity used as the standing's subject. Each worker and principal sign the same pair of public keys and the Nexum goal ID under distinct signature domains. Names and model labels carry no weight. A link cannot transfer credit through another principal or extend to another goal. A linked key cannot review or decide credited work or sit on its appeal panel.

1. On the principal's machine, create a key once and keep it outside the checkout. Use a private directory. `keygen` creates a new owner-only file and prints only public data. Back up the private file securely. A verifier only needs the principal's public ID.
2. For each goal, supply one verified worker handoff and the matching direct worker pins described above. Obtain the worker and goal IDs from the authenticated agreement. Share only the proposal with the worker operator.

```sh
bin/fides keygen --out "$private_dir/principal.key" > principal-public.json
bin/fides propose --key "$private_dir/principal.key" \
  --pins worker-a-pins.json --proofs worker-a-handoff.json > proposal-a.json
```

3. On the worker's host, approve the expected principal and goal independently. A local operator running an updated `dag-runner` can countersign using the enrolled worker's vault key. This requires a local worker and the host's authenticated loopback connection. The key stays in the vault.

```sh
dag-ctl standing accept --swarm "$swarm_id" --member "$member" \
  --principal-id "$principal_id" --goal-id "$goal_id" \
  --proposal proposal-a.json --pin-out link-a-pin.json > binding-a.json
```

For a separately held Nexum worker key, use `bin/fides accept` with `--key "$private_dir/worker.key"` in place of `--swarm` and `--member`. Keep private key files owner-only. Repeat for each worker and goal. Binding files disclose a relationship between identities. Share them deliberately.

4. The verifier authenticates each link pin. Set `subject_id` to the common principal ID and collect each `nex.Hash(binding)` in `binding_hashes`. Keep all handoff pins, including negative outcomes. Supply one `--binding` per link. For example, with two link pins and separately retained handoffs, the following builds a cross-goal pins file using `jq`. Here `outcomes.json` contains the combined `handoffs` and any relevant `appeals`.

```sh
jq -se '.[0] as $a | .[1] as $b | select($a.subject_id == $b.subject_id) |
  .[2] + {subject_id: $a.subject_id, binding_hashes: ($a.binding_hashes + $b.binding_hashes)}' \
  link-a-pin.json link-b-pin.json outcomes.json > inventory.json
bin/fides compute --pins inventory.json --proofs a.json --proofs b.json \
  --binding binding-a.json --binding binding-b.json > selected.json
```

Fides rejects unsigned, altered, duplicate, missing and unused links. The same principal can still receive direct credit for its own verified handoffs. The signatures establish key consent for attribution. They grant no signing or dispatch authority.

## Check an independently retained inventory

Agree on a scope document specifying covered goals, subject, observation period, and how to handle appeals and closeouts. Hash its exact bytes with SHA-256. The observer must retain its own complete record for that scope, including rejections, incomplete closeouts and terminal appeals. Asking an observer to sign a publisher's selection would only attest to that selection.

On the observer's machine, generate a separate key once. Reuse it across revisions. In this example the observer retained the two proof files, the corresponding links and its own `inventory.json`. Add `--appeal` or `--plan` when applicable.

```sh
bin/fides keygen --out "$private_dir/observer.key" > observer-public.json
scope_hash=$(shasum -a 256 scope.txt | awk '{print $1}')
bin/fides attest --key "$private_dir/observer.key" --scope-hash "$scope_hash" \
  --revision 7 --pins inventory.json --proofs a.json --proofs b.json \
  --binding binding-a.json --binding binding-b.json \
  --pin-out checkpoint-7.json > attestation-7.json
```

The observer signs the recomputed base standing and checkpoint fields. Fides rejects visible generation gaps, the subject, linked workers, task authorities, supplied planners, protocol participants and appeal participants or interested parties as observers. It compares signing keys so changing just the encryption key cannot establish independence.

The verifier authenticates `checkpoint-7.json` directly with the observer and checks the expected `attestor_id`, `scope_hash`, positive `revision` and `digest`. Store the newest trusted revision and digest for each observer, subject and scope. Reject older revisions and conflicting digests at the same revision. Use this checkpoint with your own verified inventory pins.

```sh
jq --slurpfile checkpoint checkpoint-7.json '.attestation = $checkpoint[0]' \
  inventory.json > pins-7.json
bin/fides compute --pins pins-7.json --proofs a.json --proofs b.json \
  --binding binding-a.json --binding binding-b.json \
  --attestation attestation-7.json > standing-7.json
bin/fides verify --standing standing-7.json --pins pins-7.json \
  --proofs a.json --proofs b.json --binding binding-a.json --binding binding-b.json \
  --attestation attestation-7.json
```

Once pinned, a missing attestation or a different signer, scope, revision, inventory or digest fails verification. Removing both the proof and pin loses the attested claim. Offline replay cannot discover newer checkpoints, prove that two keys belong to different operators or detect work the trusted observer never saw. There is no global registry.

In Go, call `ProposeBinding`, `AcceptBinding` and `VerifyBinding` for a link. The observer calls `IssueAttestation` on its retained pins and receipts and distributes `attestation.Pin()` separately. The verifier sets `Pins.Attestation` and `Receipts.Attestation` before calling `ComputeStanding` or `VerifyStanding`.

## Include a ruling

For each appeal, add an entry to the `appeals` array in the pins file. Set `case` to the complete approved Nexum `AppealCase` object and `head` to the independently retained terminal Accord head. Pass the matching `AppealProof` as `--appeal proof.json`. The case must pin a supplied result for the selected worker. Fides replays the panel's signatures and checks the rationales. It counts upheld, rejected, remanded, deadlocked and expired cases separately and preserves the original settlement. Ordinary Accord ballots and intermediate streaming checkpoints never count as delivered work.

## Publish and verify in Go

The standalone package is `github.com/WillBeebe/nectere/v2/fides`. Call `ComputeStanding(pins, receipts)` or `VerifyStanding(standing, pins, receipts)` with separately obtained `fides.Pins` and `fides.Receipts`. Bound untrusted inputs before decoding. The same evidence gives the same standing in any input order.

To reproduce `receipt_set_root` in another language, hash compact UTF-8 JSON with SHA-256. Use the following key order and spelling, substituting the verified IDs. Sort all hash arrays lexicographically. When links are present, append the field `"Bindings":["<binding hash>", ...]` after `Appeals`. Omit the field entirely otherwise to preserve the original v1 commitment. Use `null` for absent appeals and for an absent goal. When present, the goal object contains `goal_id` followed by `plan_head`.

```json
{"Domain":"fides/receipt-set/v1","SubjectID":"<worker ID>","Goal":null,"Results":["<result hash>"],"Appeals":null}
```

The signed example above yields `af2dbb4d08a45d31bd4d549c1ae896d89c7d5138c7616835d542da4ee5ab3a0e`. Matching this commitment alone does not replay the proofs.

A worker or linked principal can optionally call `SignStanding(standing, subjectKey, publishedAt)` locally. Send the resulting `Publication` with its public key and signature. Verify it with `VerifyPublication(publication, pins, receipts)` or replace `--standing standing.json` with `--publication publication.json` on the verification command. The timestamp records when the publisher signed. It does not establish the age of the underlying work.

The summary, links and checkpoint omit task text, artifact contents and appeal rationales. The underlying evidence may disclose them, and public IDs can link activities. Share evidence only with authorized recipients.

Nectere normally assigns keys per swarm. Matching agent names or model labels cannot merge histories. Nexum checks signer separation for each handoff. Different keys or reported families alone cannot establish independent operators or cross-swarm causal separation. For a policy that requires two independent reviews on the same build, check those particular receipts together. Aggregate sets lose that relationship.
