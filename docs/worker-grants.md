# Bound a lease worker

An operator can give a Linux worker a subset of a workspace. The profile sets the maximum access. A strict Fabrica request can narrow it for a job. Public compute offers identify the provider profile by a digest and keep the provider's directory names private. A caller who supplies explicit path grants is disclosing those paths to the provider.

## Give a worker one input file and an output folder

Save a trusted profile outside the workspace and set `NECTERE_WORKER_PROFILES` to its absolute filename. Provision the input and the output directory before starting the job. Use the [Linux lease worker setup](../README.md) for the host requirements and DAG example.

```json
{
  "parser": {
    "workspace": "/srv/parser-project",
    "command": ["/bin/sh", "-ec", "cat src/input.json > results/copy.json"],
    "workspace_scopes": [
      {"kind": "file", "path": "/srv/parser-project/src/input.json", "access": "read"},
      {"kind": "directory", "path": "/srv/parser-project/results", "access": "read_write"}
    ],
    "memory_bytes": 2147483648,
    "cpu_percent": 100,
    "timeout_seconds": 600
  }
}
```

The worker sees the two paths at `/workspace/src/input.json` and `/workspace/results`. It cannot list the other host files in `src`. To let the worker update just one file, pre-create it and grant that file `read_write`. Replacing it by creating a sibling and renaming it requires a directory grant. A `repo` grant covers a directory with a local `.git` directory, including the repository metadata and history. For a source-only view grant selected files or subdirectories. Linked Git worktrees with a `.git` file are unsupported.

| Profile input | Workspace visible to the worker |
| --- | --- |
| No `workspace_scopes` | Legacy whole workspace read access with writes under `write_dirs` |
| `"workspace_scopes": []` | No host workspace files |
| One or more scopes | Only the specified mounts, with their individual access modes |
| Null, overlapping scopes, or scopes with nonempty `write_dirs` | Rejected |

Use clean absolute host paths under one canonical workspace. The launcher rejects ambiguous links, nested mounts and unsupported file types. The Linux runner checks the installed cgroup limits and uses pinned descriptors for the mounts. A private read-only workspace root holds the selected mounts unless the whole root was granted. The command still has runtime binaries and libraries, a private temporary directory, process information inside its namespace and an output channel. A grant describes authorized access. It cannot establish whether any particular file was opened or read.

Keep the launcher, credentials, scheduler state and operator profiles outside the granted trees. Use trusted, dedicated templates with no concurrent host writers. For concurrent jobs configure separate private copies under the compute provider's `workspace_root`. A scoped job copies only the selected entries and their parent directories. Linux `openat2` checks each entry relative to its parent and rejects mount crossings and links. The command runner checks the original template digest and only accepts result files inside writable grants. Editing a shared checkout concurrently would require separate coordination.

## Fabrica admission and spending

When Fabrica admission is enabled, the local worker profile above requests 1,000 CPU millicores, 2,048 MiB of memory and the same two workspace scopes in `grants.workspace`. The provider's inventory must advertise compatible controls. A scoped profile cannot use a cooperative runner. The [pinned Fabrica revision](dependencies.md#pinned-sibling-modules-root-gomod) supports strict admission. Older capacity-only releases cannot admit scoped requests. The optional [Conspectus observer](conspectus.md) records checkpoints separately from enforcement. A standalone Linux worker can enforce its own profile without a Fabrica inventory.

For a model-serving provider, see the Fabrica repository's `strict-grants.md`, `examples/strict-inventory.json` and `examples/strict-request.json`. The model gate reserves a conservative maximum for the entire call before dispatch. A provider must enforce that maximum on the request and settle from trusted usage. Uncertain calls retain the hold. Missing models are denied in a strict grant. Compute credits and model spend have separate units.

The isolated command runner blocks sockets and rejects requests that require model access. Existing interactive model clients are outside this mechanism. They need a provider adapter that controls every billable call before a hard cap can be promised.

## Verify on a provisioned Linux host

```sh
NECTERE_TEST_LEASE_WORKER=1 go test -count=1 -run '^TestLinuxWorkerScopedWorkspace$' ./internal/leaseworker
```

The integration test reads a permitted file, checks that its sibling is invisible, rejects writing the input and creating a new file, then confirms a write to the one granted output file.
