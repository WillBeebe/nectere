# First-draft graph quality

[Explore the teacher and local graphs](graph-lab.html) · [Blind comparisons](#teacher-comparisons) · [Coordinator review](#blind-coordinator-review) · [Replay](#regenerate-the-page)

Run the offline comparison and allocation benchmark from the repository root.

```sh
CGO_ENABLED=0 go run ./experiments/latent-coordination/cogito/lessons/planquality
CGO_ENABLED=0 go test -count=1 -bench=FirstDraft -benchtime=1000x ./experiments/latent-coordination/cogito/lessons/planquality
```

The [30 English requests](testdata/requests.tsv) and their rubric were written independently of the candidate implementation, using the previous planner's role vocabulary. The [original drafts](testdata/original.jsonl) came from the v1.23.1 decoder before changes. Both fixtures have integrity checks. This small panel is now public. Keep it out of training and use fresh requests for future blind tests. No scenario runs a worker, loads a live model service or writes lessons.

Six single objectives score whether any assignment has the right role and topic. Their supporting work is underdetermined. The other 24 requests specify 75 objectives and 55 direct dependencies. In the TSV, each objective has a role, a literal topic word and optional one-based prerequisite digits. Each digit refers to one earlier objective.

- **Role only** counts matched task roles with duplicates capped by the requested count. Roles come from the planner's task ID suffix.
- **Focused nodes** also require the topic word in that assignment's purpose, ignoring case, with no competing topic word from the same request. Repeating the entire goal earns no focus credit. Each expected node can count once.
- **Direct edges** match by topic alone, independent of role accuracy. Ambiguous endpoints earn no credit. Node and edge F1 each use twice the total hits divided by the sum of requested and predicted counts. Extra tasks and links therefore cost precision.
- **Shape** compares directed graphs after ignoring text and labels and allowing arbitrary node order. **Exact** requires all focused nodes and direct links with no extras.

The fixed control pastes the goal into survey and validation tasks feeding a design task. It scored 25/75 on roles and 8/24 on shape. The original reached 61/75 roles, 59/75 focused objectives across 84 tasks, 31/55 direct dependencies across 63 links, 12/24 shapes and 7/24 exact graphs. Both found 2/6 single objectives. The chain control preserves the current planner's task text and order and replaces dependencies with a single sequence. It isolates the contribution of wiring the graph.

Literal topics penalize paraphrases and cross-references. A plausible role can still carry a poor assignment. Alternative graphs can be reasonable. The scores measure agreement with one authored decomposition. A separate execution and human review study would be needed to establish usefulness.

Timing starts at the in-process Go call and ends on the first returned draft. The initial call is one observation. Warm samples run the same 30 requests 100 times, reporting nearest-rank percentiles. Process startup, signing, publication, coordinator handoff and visible browser paint are outside this measurement.

## Optional local coordinator comparison

```sh
CGO_ENABLED=0 go run ./experiments/latent-coordination/cogito/lessons/planquality -saved /path/to/saved/swarms
```

Pass one or more directories of **offline, checkpointed copies**. Each child directory may contain a nexum.db. The command uses immutable read-only SQLite and skips pending journals, WAL data and nonregular files. Only aggregate statistics are printed. The saved mode runs separately from the authored panel. Keep private inputs outside the repository.

To approximate the first batch, include unique goals with a coordinator recorded, 2–12 tasks created within the same UTC second, nonempty purposes and no Cogitamus-prefixed task IDs. A saved projection can include revisions, additional context and synthetic smoke tests. It cannot establish the authorship or quality of a graph.

The purpose score maximizes one-to-one matches of case-folded word sets, using twice the shared words divided by the sum of set sizes for each match. Twice the sum of those similarities divided by total reference and draft tasks penalizes unequal counts. This lexical proxy rewards reused words. The structural measures compare task, direct dependency and initially ready task counts. Equal counts alone do not show equal wiring.

The constrained pass counts the requests with their complete short constraint sentence visible in at least one task and in all tasks. Literal propagation is a check on the assignment interface. Compliance still depends on execution.

## Compare another planner offline

```sh
CGO_ENABLED=0 go run ./experiments/latent-coordination/cogito/lessons/planquality -reference /path/to/references.json
```

Supply a JSON array of objects with a goal, optional constraints and a list of 1–12 tasks. Each task needs a unique id within its graph, a role in the resident vocabulary, purpose, acceptance and depends_on IDs. The command validates graphs and prints aggregates. This minimal synthetic example shows the fields.

```json
[{
  "goal": "Survey the soil. Then design a terrarium.",
  "constraints": "Reuse glass.",
  "tasks": [
    {"id":"a","role":"survey","purpose":"Survey soil","acceptance":"Report pH","depends_on":[]},
    {"id":"b","role":"design","purpose":"Design a terrarium","acceptance":"Show a drainage plan","depends_on":["a"]}
  ]
}]
```

Purpose uses the same unrestricted matching as the saved comparison, averaged over goals. For the other scores we match as many equal roles as possible one-to-one. The assignment maximizes purpose word overlap among those matches and breaks remaining ties by deterministic traversal order. It never inspects edges or acceptance criteria. Acceptance uses the sum of matched acceptance word similarities multiplied by two and divided by total requested and predicted tasks. Role and edge F1 use pooled counts, including all unmatched predictions. Shape ignores all task labels. Role and edge exactness requires every role and every direct edge to match under the alignment. Text overlap can reward copying and penalize legitimate rephrasing. Agreement with another planner does not establish which answer is better.

For the v1.23.1 baseline, copy this evaluation into a fresh archive of that tag and adapt the missing two-argument API to its original goal-only call. Run both versions on the identical reference file.

```sh
baseline=$(mktemp -d)
path=experiments/latent-coordination/cogito/lessons/planquality
git archive v1.23.1 | tar -xf - -C "$baseline"
cp -R "$path" "$baseline/$path"
printf '%s\n' 'package cogitamus' 'func PlanWithConstraints(goal, _ string) ([]PlanTask, error) { return Plan(goal) }' > "$baseline/internal/cogitamus/compat.go"
(cd "$baseline" && CGO_ENABLED=0 go run "./$path" -reference /path/to/references.json)
```

For a replay of **public fixtures only**, append `-report` after the file name. This explicit export writes the full goal, constraints, reference tasks, planner drafts, per-case scores and aggregate scores as JSON. Omit it for aggregate-only output. The alignment array gives the one-based index of the matched reference task for each draft task, or zero for no match. The same flag works in the baseline archive.

```sh
path=experiments/latent-coordination/cogito/lessons/planquality
CGO_ENABLED=0 go run "./$path" -reference "$path/testdata/teacher-dev.json" -report
```

Keep the eight development examples separate from independent evaluation. Once a comparison has informed changes to a candidate, use fresh examples to verify those changes.

## Teacher comparisons

Open [graph-lab.html](graph-lab.html) in a browser. It works offline, includes all 36 synthetic goals and opens on the fresh blind set. Select a node to compare the two briefs and acceptance criteria. An unpaired task has no corresponding role under the scorer’s alignment. The planner menu also shows the v1.23.1 result for the same case.

| Set | Planner | Role F1 | Direct link F1 | Purpose | Acceptance | Shape | Exact |
|---|---|---:|---:|---:|---:|---:|---:|
| [Development](testdata/teacher-dev.json) | Initial | 1.0000 | 1.0000 | 0.2782 | 0.1475 | 8/8 | 8/8 |
| [Initial blind](testdata/teacher-test.json) | Initial | 0.4348 | 0.1429 | 0.1490 | 0.0579 | 1/12 | 0/12 |
| [Fresh blind](testdata/teacher-replication.json) | Revised | 0.5806 | 0.2727 | 0.1562 | 0.0850 | 5/16 | 3/16 |
| Fresh blind | v1.23.1 | 0.3878 | 0.0270 | 0.1432 | 0.0546 | 3/16 | 0/16 |

The first eight goals informed development. The first planner was frozen before scoring the following twelve. Those results then informed a revision, measured on sixteen different goals after a second freeze. The blind panels differ in difficulty and content. Compare each planner with its controls on the same goals. These public fixtures can now serve as regression cases.

On the fresh set the revised planner and the teacher each proposed 62 tasks. The scorer paired 36 roles and matched 15 of 54 reference links among 56 proposed links. Replacing those dependencies with a chain scored 0.2000 link F1. The fixed graph scored slightly better on purpose overlap at 0.1586. Matching a graph can still conceal differences in the work assigned. In the charging locker example the teacher names site and maintenance questions while the local planner asks for more general evidence. These are proposed tasks without execution or outcome labels.

### Blind coordinator review

In a separate comparison, one teacher judge reviewed the same 16 fresh goals and their constraints. Each pair contained the revised draft and the prior v1.23.1 draft. The judge saw anonymous A and B labels with the assignment randomized for each goal. The judge chose a preferred draft or a tie and credited reference tasks only where an assignment covered the core work well enough for a worker to proceed without major rewriting. A generic role or restating a constraint earned no credit.

| Measure | Revised | Prior v1.23.1 |
|---|---:|---:|
| Preferred draft | 12/16 | 3/16 |
| Reference tasks covered without major rewriting | 11/62 | 0/62 |
| Goals with at least one reusable assignment | 8/16 | 0/16 |

The remaining comparison tied. On four of the revised planner’s 12 wins, neither draft earned any reusable assignments. In the charging locker case, the revised planner matched all four roles and all four links. The judge preferred its parallel research structure but still wanted work on rider demand, site conditions, operating evidence and the pilot decision. The refund walkthrough earned credit for both reference tasks despite an unnecessary concurrency investigation.

The [graph explorer](graph-lab.html#review) shows the reasoning and credited reference briefs. The [anonymous decisions](testdata/review-reading.json) retain the original wording. Each A or B array lists credited IDs from the corresponding [fresh reference graph](testdata/teacher-replication.json). The [assignment key](testdata/review-key.json) records the revised label in case order. The other label is the prior release. The generator checks both artifact digests, decodes the labels and verifies the IDs against each case. The graph digest covers the ordered goals, constraints, reference tasks and both sets of planner tasks.

These judgments came from a single reviewer on one small panel. Version names were hidden, but style can reveal which draft is which. The exercise measured perceived readiness. No worker executed a task and no second judge checked agreement. Rebuilding the page replays the recorded review without asking for new judgments.

### Regenerate the page

Run from the repository root after preparing the v1.23.1 archive above. The Python 3.10+ script uses only the standard library. The Go scorer regenerates all three baseline runs and the revised planner’s fresh run. The page doubles as its own HTML template. Only its embedded JSON changes.

```sh
path=experiments/latent-coordination/cogito/lessons/planquality
CGO_ENABLED=0 go run "./$path" -reference "$path/testdata/teacher-replication.json"
python3 "$path/graph_lab.py" --baseline "$baseline" --check
python3 "$path/graph_lab.py" --baseline "$baseline"
```

The script verifies the reference file digests and reuses the original [development](testdata/initial-dev.json) and [initial blind](testdata/initial-test.json) outputs. This keeps the later decoder out of the initial comparison. If a checkout of the frozen first planner with the same report interface is available, append `--initial DIR` to verify its drafts, pairings and scores too.

| Planner | SHA-256 of `internal/cogitamus/graph.f32` |
|---|---|
| Initial | `55e1ed131e93591ef6900626e9b6ee6f1cbe2f1bd6bb8266e959e788c05506ef` |
| Revised | `f9be769f1c23a8284d33e115fb757d687f4b03801ca664b9e74481b3380660dc` |
