# Fari model guides

A model guide decides whether a model can take an assignment, how strongly to
prefer it, and what to put in its brief. Start with the
[implementation specialist](../internal/modelguide/guides/implementation-specialist.fari),
[review specialist](../internal/modelguide/guides/review-specialist.fari) and
[architecture example](../internal/modelguide/guides/astra.fari). They express
operator preferences. Scores are editable starting points, never measured
probabilities.

## Try two assignments

Run these commands at the repository root. A built distribution also contains
`bin/nectere-guides`. The inspector runs locally without invoking a provider.

```sh
go run ./cmd/nectere-guides -model review-specialist -role review -read-only
go run ./cmd/nectere-guides -model review-specialist -role implement -tier standard
go run ./cmd/nectere-guides -model implementation-specialist -role implement -tier standard
go run ./cmd/nectere-guides -model gpt-6.3-astra -role design -tier complex
```

The first call returns a review brief and score 95. The second returns a
denial. A writable task stays writable even if its title says “review”.
The last two calls return different briefs and the same score of 90.
The guide names above identify programs. A host must still advertise an
eligible model for an actual assignment. Run the inspector with no arguments
to list installed programs.

For a swarm, declare a bounded read-only task named `review-handler` with the
patch and acceptance criteria, and a separate writable `implement-handler`
task. Use automatic selection and leave independent review enabled. Inspect
`model_guide` on the task claim for the selected guide, exact source SHA-256,
work inputs, score and instructions. The claim board event also records the
guide, digest and score.

## How Nectere uses the decision

* **Role.** Verifier turns use read-only review. Planner turns use planning.
  Worker leases use the task's read-only flag, required agent, name and
  purpose. Review and planning cues specialize read-only work. Other reads
  default to research. Architecture cues select design. Other writable work
  defaults to implementation, using standard when no tier was provided.
* **Selection.** A denial removes that candidate. An explicit pin to a denied
  model fails. For automatic selection the host's existing choice wins ties.
  Scores range from 0 to 100, with 50 neutral. Higher scores can break ties
  between eligible workers and prioritize work in a worker's queue. Dedicated
  prefixes, leases, scope, capability checks, cost ceilings, quota, and
  independent witness requirements still apply. Load-aware review selection
  weights the existing cost by `1 + (50 - score) / 100`. Round robin still
  rotates and named reviewers remain explicit.
* **Delivery.** Spawn, claim, review and model-switch prompts include the
  applicable instructions. Comlink sends the selected guide ID, digest and
  task classification. Updated receivers check the requested guide and
  evaluate the actual local model again. Resolve a revision mismatch by
  installing the same trusted collection on both hosts. Earlier peers can
  omit guide metadata. The guide itself grants no tools or permissions.
* **Attribution.** A signed Nexum claim and report delimit the worker attempt.
  Nectere freezes the model fingerprint at claim and checks it at report.
  Switching models mid-attempt, including switching back, excludes that
  result from score proposals. A later change after reporting leaves the
  completed attempt intact. A remote worker needs a comparable attestation.

## Author and compile a guide

Each entry in [catalog.json](../internal/modelguide/guides/catalog.json)
names one file and its exact aliases. Give a new checkpoint its own ID to
collect separate evidence. Different spellings of the same model can share
an alias. Keep restricted names and operator observations outside public
source control.

A guide uses one Fari 2 decision called `assignment`. For example, save this
as `patch-reader.fari` alongside a `catalog.json` containing
`{"patch-reader":["example-provider/reviewer"]}`.

```text
fari 2
decision assignment
    input role ""
    input tier ""
    input read_only false

    match role | tier | read_only
        "review" | _ | true -> grant "85" because "Cite a failing input and the line that mishandles it."
        _        | _ | _    -> deny because "This model only reviews read-only patches."
    end
end
```

The compiler evaluates all 50 combinations of five roles, five tiers
(including unspecified), and two access modes. A grant returns a decimal
score string and a brief. A denial gives a reason. The generated
`fari/model-guides/v1` bundle preserves source, aliases, digests and exact
results. A star in a compiled rule represents identical results at all
tiers. Serving a decision requires no compiler or model inference.

For the public catalog run `make generate-model-guides` and
`make check-model-guides` with `faric` on PATH or set `FARIC`. The normal
build uses the embedded output when source and aliases match. The release
check recompiles every combination.

For private guides use a directory you control. These commands assume the
sources already exist. Review edits and keep a copy of the previous bundle
before replacing it.

```sh
root="$HOME/.config/nectere/model-guides"
go run ./internal/modelguide/cmd/guidegen -dir "$root/guides" -out "$root/bundle.json"
go run ./internal/modelguide/cmd/guidegen -dir "$root/guides" -out "$root/bundle.json" -check
```

On startup Nectere overlays this file on the built-ins. Set
`NECTERE_MODEL_GUIDES` to an absolute bundle path to select another overlay,
or `builtin` for only the public collection. Restart the daemon to activate
a new bundle. Missing explicitly configured or invalid bundles block startup.
An overlay can specialize a shared alias and replace an existing guide by
ID. It cannot point another guide's primary ID at a different program.
Unknown IDs use the neutral `default` guide. A digest identifies the source.
Install bundles only from trusted sources and recompile to verify their rules.

## Review what changed

Nectere writes coordinator-signed observations in the swarm directory under
`model-guides/*.guide.json`. A receipt links the Nexum protocol head and
generation to the guide revision, role, tier, access, score, brief digest
and outcome. It omits the prompt, code, report, assessment, task title and
user identifiers. The files stay local. A write failure is logged and cannot
reverse a committed result.

Set `SWARM_DIR` to a swarm's directory or a trusted parent of several swarms.
Use `-coordinator` with an independently known Nexum public ID when importing
another operator's observations. The inspector verifies every signature,
deduplicates heads and fails on conflicting records.

```sh
go run ./cmd/nectere-guides -evidence "$SWARM_DIR"
go run ./cmd/nectere-guides -evidence "$SWARM_DIR" -propose ./candidate-guides
```

Proposals require at least 12 completed, single-model, accepted or rejected
attempts under the same guide revision, score, brief, role, tier and access
mode. The initial heuristic suggests five points up at 90% acceptance or
better, and five down at 50% or below. Scores remain within 0–100. Reviewer
approvals and dissents are separate counts. They say nothing by themselves
about review quality. Mixed attempts, incomplete work, breaches and the
shared fallback never generate proposals. No eligible change leaves the
candidate directory uncreated.

When a proposal exists, inspect its Fari source, edit the instructions if
appropriate and replay it before adoption.

```sh
go run ./internal/modelguide/cmd/guidegen -dir ./candidate-guides -out ./candidate.json
go run ./cmd/nectere-guides -evidence "$SWARM_DIR" -candidate ./candidate.json
```

Replay shows what the candidate would have decided for those past inputs.
Compare the candidate with the current guide on fresh, comparable work to
measure quality, rework and cost. After review, merge just the selected
source changes into the original collection and rebuild it. The proposal
command never installs changes or relaxes a denial. Restore the old bundle
and restart to roll back.

## Exchange across the ecosystem

Fari is the source language. Nectere runs the compiled decisions, Comlink
carries the assignment and returns model attestations, and Nexum signatures
connect the evidence to the committed work. Ada exposes a model guide to
authorized callers with `GET /v1/model-guides?model=…` and accepts optional
`role`, `read_only` and `tier` for evaluation. Catena's collection includes
an interactive preview and the public `/guides/v1.json` bundle with a
separate checksum. Private overlays stay out of that distribution.
