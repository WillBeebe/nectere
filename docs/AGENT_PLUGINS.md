# Nectere with Agent Plugins

Nectere is distributed from this GitHub repository. The portable plugin is a
directory inside a release archive. It shares the source and release process
with the Antigravity, Codex, Cursor, Claude and OpenCode bundles.

## Install

1. Download `agent-plugins-nectere-<os>-<arch>.tar.gz` from the repository's
   releases. Choose the archive matching the machine that runs the agent.
2. Check its SHA-256 against the release's `SHA256SUMS` and extract it.
3. In a client that supports Agent Plugins 1.1, install the extracted
   `agent-plugins-nectere` directory using the client's local plugin installer.
   The directory containing `plugin.json` is the plugin root.
4. Enable the plugin and allow its MCP server and hooks according to the
   client's settings. Start a new session and confirm that the `nectere` MCP
   tools and the Nectere skill are available.

Client installation commands vary. Use the native Nectere bundle when the client
only supports its own plugin format. The portable format requires a client that
supports skills, stdio MCP and the five lifecycle hooks to use all features.
Client compatibility depends on the client's implementation of the standard.

## Package contents

The root contains `plugin.json`, `mcp.json` and `hooks.json`. Skills live
under `skills/` and platform executables under `bin/`. The client supplies
`PLUGIN_ROOT` and `PLUGIN_DATA` to subprocesses. Nectere uses the latter for
its daemon state. Keep that directory writable and retain it across upgrades
when the client supports persistent plugin data.

The portable hooks provide session and tool feedback where available. Portable
pre-tool hooks cannot rewrite tool arguments. Nectere uses the existing MCP
bridge identity for portable calls. By default each bridge process receives
its own identity. A client that restarts or shares the bridge across sessions
can change how Nectere associates calls with sessions. Native integrations can
provide closer session integration where supported.

Agent Plugins does not define a worker runtime. To launch local swarm workers,
set `NECTERE_WORKER_HOST` in the MCP server environment to an installed
Nectere driver such as `codex`, `opencode`, `claude`, `cursor` or
`antigravity`. The daemon reads this setting when it starts. Without a
configured driver the daemon runs in offline mode, which cannot launch model
workers. Restart the daemon after changing the setting.

## Build from source

From the repository root, run `make dist-agent-plugins` on the desired
platform. Set `TARGET_OS` and `TARGET_ARCH` to cross build, for example
`make dist-agent-plugins TARGET_OS=linux TARGET_ARCH=amd64`.
The archive is written to `dist/` and the unpacked package to
`dist/staging/agent-plugins-nectere/`.

For manifest and skill changes, run `make agent-plugins` to regenerate
`agent-plugins/`. Run `make agent-plugins-check` to check generated files.
This source directory lacks the platform binaries. The distribution build
stages those binaries and the signed extensions into the release package.
`make dist-all` includes the portable archives in the release set.

The format is documented in the [Agent Plugins specification](https://agent-plugins.org/specification).
