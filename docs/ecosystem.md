# Optional Ecosystem Tools

**You do not need any of these tools to run local Nectere swarms.** Nectere ships with embedded [Nexum](https://github.com/WillBeebe/nexum) and works offline inside a single checkout out of the box.

Local swarms also include [Codex](codex.md) for signed shared memory, [Scriptum](scriptum.md) for file edits and [Fari](fari.md) ([fari.fyi](https://fari.fyi)) for private conversations. All three work across supported agent hosts, including the [OpenAI Codex driver](CODEX_DRIVER.md).

Install or configure a companion tool from the ContainerLabs stack only when your workflow needs one of the specific jobs below.

## Share predictive memory

[Memoria](https://fari.fyi/memoria/) is a standalone [Fari project](https://github.com/WillBeebe/memoria) for sharing observed outcomes. In a Nectere graph, independent workers can send aggregates to a single publisher. Give each reader the same room and snapshot digest for a reproducible forecast. The [Memoria guide](https://github.com/WillBeebe/memoria/blob/main/docs/usage.md) covers the event format and per-reader precision. Keep signed task notes in [Codex](codex.md).

## Run work across multiple machines

- **[Comlink](https://comlink.fyi)** ([repo](https://github.com/WillBeebe/comlink)) — Encrypted agent-to-agent calls and multi-machine mesh (Mode A Mesh).
  - **When to install:** You want to offload heavy builds, Linux-only race tests, GPU jobs, or extra verifier pools to another machine, or pair two local hosts (for example, Codex and Antigravity).
  - **Extra service needed?** Yes. You need Comlink client credentials and a reachable peer running Nectere; outbound networking stays disabled by default (`"sandbox": {}`).
- **Forum peer discovery** ([docs/COOPERATION_CLI.md](COOPERATION_CLI.md#find-available-peers)) — Signed peer-capability filtering via `dag-ctl discover` and `nex_federation_peers(forum=true)`.
  - **When to use:** You manage a fleet of Comlink peers and want to rank online, eligible hosts using signed capability listings and a local allowlist before routing work.
  - **Extra service needed?** No separate daemon inside Nectere. Supply an operator-controlled trust and directory file via `NECTERE_FORUM_INPUT` (listings are signed externally).

## Prove a release binary was reproduced independently

- **Testis, Speculum, Tessera, and Portus** ([docs/COOPERATION_CLI.md](COOPERATION_CLI.md#reproduce-a-build)) — Two-operator reproducible build verification and resumable artifact publication.
  - **When to use:** Two independent operators (an owner and a witness) must build the same source and recipe digests separately and prove byte-identical output before a release task settles.
  - **Extra service needed?** No extra Nectere service. Operators run their own builds and exchange signed Testis/Speculum packets; Portus transfer runs locally through `dag-ctl reproduce`.

## Replay a behavioral claim

- **[Instantia](https://github.com/WillBeebe/instantia)** — [Require a behavioral check](COOPERATION_CLI.md#require-a-behavioral-check) with `counterexample_sha256` on a single task or batch entry. The embedded verifier reruns the approved calendar cases at submission and acceptance. Install the CLI to produce the signed evidence.
  - The [standalone Nectere example](https://github.com/WillBeebe/instantia/tree/main/examples/nectere) shows how two matching builds can return the same wrong date. A second reviewer can reproduce the failure and keep it as a regression case. The example includes a Linux lease worker profile and DAG, a signed study for `dag-ctl aggregate` and a dependency graph for `dag-ctl recheck --plan`.
- **[Decision history](decisions.md)** — Verify an exported Instantia observation graph offline with `nectere-decisions`. Pin the observer independently. A signature recorded during an import attests to that observation and cannot establish a historical author's intent.

## Combine signed measurements across labs or test runners

- **Concordia** ([docs/COOPERATION_CLI.md](COOPERATION_CLI.md#combine-measurements)) — Quorum-checked, sample-count-weighted numerical aggregation verified at task acceptance.
  - **When to use:** Multiple labs or test runners submit signed statistical summaries and you want Nectere to check the policy digest, quorum, and signatures before accepting the combined report. (Signed summaries disclose counts and statistics; this workflow provides no differential privacy.)
  - **Extra service needed?** No. Runs locally through `dag-ctl aggregate` and task verification.

## Check a worker's prior track record across swarms

- **[Fides portable standing](FIDES.md)** (`bin/fides` / `dag-ctl standing`) — Experimental offline tool for summarizing disclosed handoffs, dissents, and appeals.
  - **When to use:** Before offering work to an unfamiliar worker key, you want to verify its disclosed delivery history against independently retained task IDs and result hashes, link keys across goals, or check an independent observer's checkpoint.
  - **Extra service needed?** No. Bundled with Nectere as `bin/fides` and `dag-ctl standing` and runs offline (only optional local worker countersigning talks to the local `dag-runner`).

## Render visual reports and recheck expiring evidence

- **Legatus and Vestigium** ([docs/COOPERATION_CLI.md](COOPERATION_CLI.md#inspect-results-and-recheck-evidence) · [docs/VESTIGIUM.md](VESTIGIUM.md)) — Static HTML report rendering and evidence-expiry tracking.
  - **When to use:** You want static HTML overviews of finalized `reports/*.json` (`legatus render`) or want to track evidence TTLs (24 hours by default) and plan targeted pipeline re-runs when upstream claims expire (`dag-ctl recheck`).
  - **Extra service needed?** No. Nectere writes `reports/` and `vestigium.json` locally on settlement; install the `legatus` CLI only if you want HTML rendering.

## Cryptographic kernel and signed extensions

- **[Nexum](https://nexum.fyi)** ([repo](https://github.com/WillBeebe/nexum)) — Cryptographic agreement, verification, and custody kernel.
  - **When to install:** Already embedded in Nectere; no separate install is required. Only clone the sibling repository if you are developing kernel changes or running cross-repo integration tests ([docs/COOPERATION_CLI.md](COOPERATION_CLI.md#test-both-repositories-locally)).
- **[Signed Extensions](EXTENSIONS.md)** ([`WillBeebe/nectere-extensions`](https://github.com/WillBeebe/nectere-extensions)) — Independently signed agent profiles and zero-token helpers pinned in `extensions.lock.json`.
  - **When to use:** Pilot extensions ship pinned in release bundles. Only use `nectere-ext` or the companion repository when authoring, auditing, or publishing your own signed extension packages.

## Further reading

- **[Ecosystem Roadmap](https://github.com/WillBeebe/nexum/blob/main/docs/ECOSYSTEM_ROADMAP.md)** — Find the core components, established tools and experiments, including the [Instantia replay pilot](https://github.com/WillBeebe/nexum/blob/main/docs/ECOSYSTEM_ROADMAP.md#instantia-behavioral-replay).
- **[Five-project cooperation drill](https://github.com/WillBeebe/casus#run-the-five-project-exercise)** — End-to-end exercise checking a build with Testis and resuming delivery with Portus.
