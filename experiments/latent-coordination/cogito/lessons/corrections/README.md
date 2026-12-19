# Which edits stick?

Open [the standalone graph lab](graph-lab.html) to inspect a draft, a corrected plan and the reference side by side. Select a task to see its purpose, acceptance criteria and direct dependencies. The complete replay is embedded in the HTML file.

## What transferred

One independent coordinator reviewed 24 synthetic drafts. Each family had its own recurring requirement. The reviewer could accept the graph or insert one read-only task with a chosen role, incoming edges and one consumer. All 24 received an insertion. The [reviews](reviews.json) record the reviewer’s choices against the original one-based task positions.

| Workspace convention | First two demonstrations | Four new subjects |
| --- | --- | --- |
| Energy procurement needs field measurements | Tidal turbines and sodium batteries | Wells, wind, algae and heat pumps |
| Service selection needs matched load tests | Two pairs of services | Four new pairs |
| Production queue reviews need incident reconstruction | Two queues | Four new queues |
| An unattended recorder needs a power budget | Meadow and marsh recorders | Forest, seabed, glacier and cave recorders |

The first two reviews per family supplied eight lessons. Two more authored examples in a separate workspace disagreed about what to add. All ten entered the same in-memory bank. Each test starts with the same bank and cannot teach the next test.

The unmodified decoder matched **0/16** reviewed structures. Replaying the lessons matched **16/16**. Exact agreement here requires the same ordered role sequence and the same set of direct prerequisite indices per position. Wording receives no credit. For example, a generic request for field measurements can miss the teacher’s specific efficiency metric. The scorer also treats equivalent independent node permutations as different.

The ten additional controls use the original draft as their target. Four changed a request or constraint, two had conflicting demonstrations, and four had unfamiliar objectives. All ten kept the original graph. These are checks of restraint. They provide no independent assessment of the original graph’s quality.

## Where it stopped working

A second reviewer wrote [20 free-form requests](challenge.json) after the structured replay. The [first pass](first-pass.json) missed all 12 expected insertions and made one unwanted insertion in eight controls. That panel became development data. We limited structural transfer to short requests and evaluated a broader [language classifier](evidence.go) on word and character features from [authored examples](evidence.tsv). It could propose only evidence categories demonstrated in this workspace. On the development panel it proposed 4/12 expected additions and one unwanted addition.

We froze the classifier before an independent reviewer supplied [24 new prompts](blind.json). Each prompt has a labeled evidence need and a reason. The score asks which *additional* check was proposed. It ignores incidental mentions in the original draft.

| Fresh requests | Matching evidence on 16 positive cases | Wrong type | No addition on a positive | Left controls alone |
| --- | ---: | ---: | ---: | ---: |
| Default structural transfer | 0 | 0 | 16 | 8/8 |
| Experimental classifier | 2 | 1 | 13 | 8/8 |

The experimental classifier stays in this directory. Its mistaken power-budget proposal for an electricity-generation question illustrates the risk of transferring a check on vocabulary alone. Repetition within a narrow family helps. These results do not establish general conversational planning, improved worker outcomes or lower spending.

## Reproduce

From this directory, run the following commands with the repository’s Go toolchain.

```sh
go run .
go run ./render
go test ./...
```

The replay writes [results.json](results.json). The renderer refreshes the embedded data. No live model call, worker, network service or private swarm history is needed. The [signed integration tests](../../../../../internal/swarm/cogitamus_learning_test.go) exercise the separate path through real revisions, recovery, acceptance, proof verification, local persistence and a fresh signed swarm. See the [operator guide](../../../../../docs/cogitamus-planning.md) for scope and controls.
