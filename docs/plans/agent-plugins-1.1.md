# Agent Plugins 1.1 support

## Goal

Ship Nectere as an installable Agent Plugins 1.1.0 directory for compatible
clients. Bundle its skills, MCP server and portable lifecycle hooks. Keep native
Antigravity, Codex, Cursor and other existing distributions available.

This proposal covers producing and packaging Nectere. Building a general
plugin host inside Nectere is outside this release. Do not claim support for a
client until its installation and runtime behavior have been checked.

## Current state

- Root `plugin.json` and `hooks.json` describe the native Antigravity package;
  the hooks file has a different shape from the portable schema.
- `mcp_config.json` lacks the portable schema identifier and explicit transport.
- `cmd/plugin-gen/targets.go` generates native host bundles; Codex manifests and
  hooks come from `cmd/internal/plugingen/codex.go`.
- `cmd/nectere-hook` already implements host adapters. Native hook output and
  identity handling cannot be assumed to match the portable contract.

## Package

Add `plugin-gen --target=agent-plugins` with an independent output directory:

```text
nectere/
  plugin.json
  mcp.json
  hooks.json
  skills/nectere/SKILL.md
  skills/<other-skill>/SKILL.md
  bin/nectere-mcp
  bin/nectere-hook
  assets/icon.png                 # optional
```

Include skill resources and any runtime files needed by the binaries. The
repository root remains the source of metadata and skills; the generator owns
the portable manifest and component configuration. Do not overwrite native
root files. Use a staging directory in release artifacts and make the binaries
executable. Build archives per supported OS and architecture; document the
matching download and install steps. A source checkout alone is not a runnable
bundle unless the binaries have been built.

Example generated manifest:

```json
{
  "$schema": "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json",
  "name": "nectere",
  "displayName": "Nectere",
  "version": "<release version>",
  "description": "Coordinate and review multi-agent swarms.",
  "author": {"name": "Will Beebe"},
  "homepage": "https://nectere.fyi",
  "repository": "https://github.com/WillBeebe/nectere"
}
```

Emit a string repository URL, not the native repository object. Copy only
portable manifest fields. Preserve release version resolution used by the
existing generator. Discover components at fixed locations; do not add native
manifest path fields. If needed, place client settings under a documented
reverse-domain extension namespace and keep portable behavior independent of
extensions.

```json
{
  "$schema": "https://agent-plugins.org/schemas/1.1.0/mcp.schema.json",
  "mcpServers": {
    "nectere": {
      "type": "stdio",
      "command": "./bin/nectere-mcp",
      "args": [],
      "env": {"NECTERE_AUTO_DAEMON": "1", "NECTERE_HOST": "agent-plugins"}
    }
  }
}
```

Confirm that `agent-plugins` is supported by host identity and daemon routing
before using it. If a host needs its own identity, use a documented adapter or
explicit configuration and verify it end to end. Do not silently impersonate
another host. The client supplies `PLUGIN_ROOT` and `PLUGIN_DATA`; use the
latter for writable plugin state where compatible with Nectere's data directory
configuration. Do not put credentials in generated files.

```json
{
  "$schema": "https://agent-plugins.org/schemas/1.1.0/hooks.schema.json",
  "hooks": {
    "SessionStart": [{"command": "./bin/nectere-hook", "args": ["--format=agent-plugins", "session-start"]}],
    "UserPromptSubmit": [{"command": "./bin/nectere-hook", "args": ["--format=agent-plugins", "user-prompt-submit"]}],
    "PreToolUse": [{"command": "./bin/nectere-hook", "args": ["--format=agent-plugins", "pre-tool-use"]}],
    "PostToolUse": [{"command": "./bin/nectere-hook", "args": ["--format=agent-plugins", "post-tool-use"]}],
    "Stop": [{"command": "./bin/nectere-hook", "args": ["--format=agent-plugins", "stop"]}]
  }
}
```

These are proposed adapter flags. Portable handlers have a command token and
separate arguments; native matchers, shell strings and timeout fields do not
belong in the portable file.

## Runtime adapter

Add an explicit portable format to `cmd/nectere-hook`. Decode the portable
JSON event from stdin, map supported events into existing internal operations,
and encode portable results on stdout. Keep diagnostic output on stderr.
Use the root session ID as an opaque identifier and the event's absolute cwd
as agent context. The handler process runs in the plugin root, which may differ
from the workspace. Never infer a workspace from the process cwd.

| Event | Behavior |
| --- | --- |
| SessionStart | Supply existing session guidance as `additional_context` when present. Runs once for a new root session. |
| UserPromptSubmit | Use the current `prompt`; return `additional_context` or a structured `deny` with a reason when policy requires it. |
| PreToolUse | Inspect the native name/input and optional profile. Map MCP calls to existing Nectere handling only when server identity is known. Return `allow`, `deny` with reason, or no opinion. |
| PostToolUse | Observe the actual tool result and project file changes when represented. Return supported additional context if applicable; do not attempt to rewrite tool results. |
| Stop | At a normal root response boundary, read `continuation_active`. Return `{"decision":"continue","reason":"..."}` only when further work is needed; otherwise emit no opinion. Bound continuation behavior to avoid loops. |

Use the normative event schemas for exact fields and result shapes. An empty
stdout is no opinion; `{}` is not. Exit status is not a portable policy
decision. Handle unknown input fields and absent profiles gracefully. Avoid
logging prompts, tool arguments or credentials by default.

Portable profiles include `mcp`, `shell`, `file.read`, `file.modify`,
`web.fetch` and `web.search`. The MCP profile does not identify the server.
Do not sign or authorize a call based on its unqualified tool name. Portable
pre-tool results cannot rewrite tool input, and an allow cannot override
client policy. Existing native signing or argument mutation may therefore
require a client extension or an authenticated transport. Treat this as a
release gate for workflows that require signed caller identity: document
which clients supply trustworthy server identity and how identity reaches
the MCP server. If a client cannot satisfy this, report the limitation and
direct users to the native integration; do not weaken authorization.

The existing hooks may depend on native inputs or outputs. Audit each operation
before reusing it. Keep the lightweight hook dependency boundary and passive
fast path. Propagate cancellation and bound execution and output; surface
failures through stderr. Portable hook failures contribute no decision, so
mandatory authorization must also be enforced at the MCP boundary.

## Generator and release work

1. Add the target to target validation, dispatch, CLI help and build recipes.
   Render deterministic JSON from typed structures, collect skills and assets,
   and apply profile rewriting where existing targets do so.
2. Separate text generation from binary staging. Stage platform binaries with
   executable permissions after generation; fail packaging if a required file
   is missing. Ensure relative commands resolve within the bundle, including
   through symlinks. Do not rely on shell expansion.
3. Add the portable hook adapter and host identity routing. Document supported
   transports, state directories, required client capabilities and limitations.
4. Add installation instructions for a local directory and release archives.
   Link the portable target from the distribution documentation.
5. Add CI coverage and release checks described below before announcing support.

## Acceptance criteria

- Generated manifest, MCP config and hooks validate against the pinned 1.1.0
  schemas. Check schema version agreement and fixed component locations.
- Generator output is deterministic and native target output remains unchanged.
- Package contents include runnable binaries and complete skill resources;
  verify file permissions and platform selection.
- Adapter tests cover all five events, empty output, valid decisions, unknown
  fields, missing profiles, malformed input, and native versus portable output.
  Check that no hook decision grants access without the MCP server's own
  authorization. Exercise session and workspace identity across separate roots.
- Exercise a real compatible client: discover skills, connect to the MCP server,
  invoke a read-only Nectere operation, and observe hook context and decisions.
  Verify a denied call never runs and that native integrations still work.
- Publish a client support matrix with tested versions, identity limitations
  and installation instructions. Mark unverified clients as unverified.

## References

- [Agent Plugins specification](https://agent-plugins.org/specification), especially
  sections 4–11 and the conformance checklist.
- [Portable hooks guide](https://agent-plugins.org/plugin-authors/hooks)
- [Antigravity plugin documentation](https://antigravity.google/docs/build-plugins/)
