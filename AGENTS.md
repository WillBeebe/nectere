# AGENTS.md — `nectere`

## Thin-Overlay Boundary

- Downstream private host overlays contain **zero forked Go code** and layer their own `overlay/profile.json`, wrappers, and manifests onto the public binaries built here.
- **Skip compiling for overlay installs:** For end-user installs and rollouts of a thin overlay, always reuse prebuilt `nectere-<os>-<arch>.tar.gz` GitHub Release binaries (or a shared pre-staged bundle) via the overlay's `scripts/install.sh` plus pre-rendered `agents/` — do not instruct users to compile all 19 binaries with `make overlay-dev` (reserve `make overlay-dev` for local development of unreleased Go/UI changes).
- **Public-repo hygiene:** Never introduce internal brand names, internal model codenames, internal enums, or internal filesystem paths into this repository; keep all host-specific mappings parameterized through `modelprofile` and the overlay's `overlay/profile.json`.
