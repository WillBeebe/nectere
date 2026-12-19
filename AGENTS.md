# AGENTS.md — `nectere`

## New experiments

**Default to Go and Fari for every new experiment, including model training and fine-tuning wherever practical.** The priorities are memory safety and making more of the logic expressible directly in Fari.

- Make each result reusable. Record what worked, what failed and what remains uncertain, with the evidence and its limits. Store verified observations in the appropriate Memoria room, keeping forecasts and held-out evaluation data separate from training. Turn validated lessons into shared Cogito or Cogitamus behavior with regression tests.
- Start in Go when practical. Put reusable logic behind a small, stable package API so experiments and the runtime can call the same implementation. Reuse existing libraries before adding new ones.
- Express decision rules, state transitions and message contracts in Fari where supported. When replacing Go logic with Fari, keep the API stable and replay the same cases against both implementations. Check outputs that affect downstream behavior, including confidence thresholds and state changes.
- Prefer pure Go for orchestration, data generation, numerical training, inference, scoring, replay and tests. Favor memory-safe APIs and avoid `unsafe` and cgo where practical.
- Preserve historical experiments and their original toolchains for reproducibility. Python and other specialist tools are fine for speech processing, website tooling and training that needs them. Keep those dependencies local to the relevant step so the native runtime and verification can run independently.

## Thin-Overlay Boundary

- Downstream private host overlays contain **zero forked Go code** and layer their own `overlay/profile.json`, wrappers, and manifests onto the public binaries built here.
- **Skip compiling for overlay installs:** For end-user installs and rollouts of a thin overlay, always reuse prebuilt `nectere-<os>-<arch>.tar.gz` GitHub Release binaries (or a shared pre-staged bundle) via the overlay's `scripts/install.sh` plus pre-rendered `agents/` — do not instruct users to compile all 19 binaries with `make overlay-dev` (reserve `make overlay-dev` for local development of unreleased Go/UI changes).
- **Public-repo hygiene:** Never introduce internal brand names, internal model codenames, internal enums, or internal filesystem paths into this repository; keep all host-specific mappings parameterized through `modelprofile` and the overlay's `overlay/profile.json`.
