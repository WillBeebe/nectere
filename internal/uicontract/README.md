# Nectere UI Contracts Pilot (`internal/uicontract`)

## 1. Local Command

Run the full Phase 1 contract join suite (Chrome-backed `mock-dom` checks, `gjs`-backed `product-svg` checks, Fari 5 compiler cross-target checks, and pure-Go join unit tests):

```bash
GOWORK=off \
  FARI_WIRE=/path/to/fari/wire \
  FARIC=/path/to/faric \
  NECTERE_TEST_CHROME=/path/to/google-chrome \
  NECTERE_CONTRACT_MOCK=/path/to/historical-mock.html \
  NECTERE_CONTRACT_MANIFEST_OUT=/path/to/manifest.json \
  go test -C /path/to/nectere -mod=readonly -count=1 -v ./internal/server -run '^(TestUIContractPilot|TestUIContractJoin_)'
```

Run the pure-Go join unit tests without Chrome or `faric`:

```bash
GOWORK=off go test -C /path/to/nectere -mod=readonly -count=1 -v ./internal/server -run '^TestUIContractJoin_'
```

## 2. Environment Variables

| Variable | Purpose |
| --- | --- |
| `NECTERE_TEST_CHROME` | Path to executable Chrome/Chromium binary for real-browser `mockprobe` runs. When unset, `TestUIContractPilot` skips (`not_run`) unless `NECTERE_CONTRACT_REQUIRE_CHROME=1`. |
| `NECTERE_CONTRACT_REQUIRE_CHROME` | Set to `1` to fail instead of skip when `NECTERE_TEST_CHROME` is unset. |
| `NECTERE_CONTRACT_MOCK` | Path to an external historical mock HTML file for `primary / mock-dom-historical`. Setting this without `NECTERE_TEST_CHROME` fails immediately. Substituting a synthetic fixture (`controlled`, `faithful`, or `broken`) is rejected by SHA-256. |
| `NECTERE_CONTRACT_MOCK_SHA256` | Optional expected 64-hex SHA-256 digest for `NECTERE_CONTRACT_MOCK`; fails immediately on mismatch. |
| `NECTERE_CONTRACT_REQUIRE_MOCK` | Set to `1` to fail instead of recording `not_run` when `NECTERE_CONTRACT_MOCK` is unset. |
| `NECTERE_CONTRACT_STRICT_HISTORICAL` | Default mode preserves and asserts the exact pinned historical divergence `(seq: 7, field: "owner", expected: "none", observed: "A")` with `conformance: false`. Set to `1` to require `status: "pass"` and `conformance: true` instead. |
| `FARIC` | Path to `faric` compiler binary. Runs `faric test -experimental-app -seed 42 -targets eval,go,js -json` against `.fari` + `.fari.spec` and validates every scenario independently (all three targets present, `passed=true`, `status="ok"`, identical non-empty `canonical_digest`). |
| `FARI_WIRE` | Path to Fari wire runtime directory when invoking `FARIC`. |
| `NECTERE_CONTRACT_EXPECTED_MANIFEST` | Optional path to an independently supplied baseline `ui-contract-pilot-manifest/v1` JSON. Pins are verified against it before writing `NECTERE_CONTRACT_MANIFEST_OUT`. |
| `NECTERE_CONTRACT_MANIFEST_OUT` | Optional output path to write the sanitized `ui-contract-pilot-manifest/v1` JSON report atomically (temp file + rename) after pin checks pass. If the file already exists and `NECTERE_CONTRACT_EXPECTED_MANIFEST` is unset, pins are checked against the existing file before overwriting unless `NECTERE_CONTRACT_UPDATE_MANIFEST=1`. |
| `NECTERE_CONTRACT_UPDATE_MANIFEST` | Set to `1` to intentionally overwrite a pre-existing `NECTERE_CONTRACT_MANIFEST_OUT` when updating baseline pins (still checked against `NECTERE_CONTRACT_EXPECTED_MANIFEST` if set). |
| `NECTERE_CONTRACT_SNAPSHOT_NOTE` | Optional provenance note; hashed as `sha256:<hex>` in `base_snapshot_note` (never copied verbatim into the sanitized manifest; `""` when unset). |

## 3. Manifest Schema & Status Semantics

`TestUIContractPilot` emits `ui-contract-pilot-manifest/v1` containing pinned SHA-256 digests (`contract`, `compiler`, `mock`, `fixtures`, `adapters`, `environment`) and per-surface `SurfaceResult` records (`case`, `surface`, `status`, `conformance`, `structural_only`, `capabilities`, `frame_count`, `first_divergence`, `notes`).

- **`pass`**: Every frame matched the case oracle with zero `null` observation fields and all required capabilities measured (`chain == "rendered-edges"`, `dimmed` and `camera_moved` non-`unsupported`). For `primary`, the authoritative oracle is the generated Fari 5 Go library `hoverfixture.TryAccepts` (cross-checked fail-closed against `hover-focus.intent.json` `Steps[i].Expect`). For `opposite_ordering` (swapped A/B fixture), `export.ParseIntent` + `export.EmitFari` validate and emit the swapped `.fari`/`.fari.spec` (cross-checked across `eval,go,js` via `faric test` when `FARIC` is set), and frame-level trace checks use Go step comparison (`expectAcceptsFromSteps`) because `hoverfixture_gen.go` is compiled for `primary` only.
- **`mismatch`**: Every observation field was measurable, and at least one frame diverged from the oracle (`first_divergence` records the earliest divergent `seq` and field). `conformance` is always `false`.
- **`unsupported`**: One or more observation fields returned JSON `null` (unmeasurable). Treated strictly as non-passing (`conformance: false`); never coerced to `false` or `"none"`.
- **`infra_error`**: Missing/unreadable requested mock, missing/broken browser binary, or invalid/unparseable probe output.
- **`not_run`**: Surface check was skipped (e.g., `NECTERE_CONTRACT_MOCK` unset). `conformance` is always `false`.

## 4. `proposed_fixture` vs. Production Approval

- `export.ParseIntent` and `export.EmitFari` reject `"proposed_fixture"` (and bare `"approved"` strings) in strict mode unless `AllowProposedFixture: true` is explicitly passed; strict loading requires an independent `approval` object binding `digest`, `revision`, and `fixture`.
- `hover-focus.intent.json` (the primary `focus_during_hover_gap` contract) is at **revision 2** with a bound `approval` object (`status: "approved"`, `approver: "design-owner"`), parsed and emitted strictly (`AllowProposedFixture: false`). Accordingly, `manifest.contract.approval` is `"approved"` and `manifest.contract.production_approved` is `true` (note: this binds the *contract specification*, independent of surface-level `conformance` — e.g., `product-svg` under `gjs` `dom-shim` still reports `conformance: false, structural_only: true`).
- **Revision 1 → 2 adjudication (135 ms blur-close divergence):**
  - Revision 1 canonical digest (`proposed_fixture`): `6a4b504fe73b981a1737450e7d038b71d6e7bfcb8eaea30256bcf6159aa86fd9`
  - Revision 2 canonical digest (`approved`): `9c99b35c16bb96a401224b3a86a3ee2763ef9ec47d05b991900710fac6b559e5`
  - Semantic diff: `revision: 1 -> 2` (all 8 steps unchanged; generated `hover_focus.fari`, `hover_focus.fari.spec`, and `hoverfixture_gen.go` are unchanged).
  - Decision: **keep 0 ms immediate blur-close at step 7 (`550 ms`, `keyboard_blur A` → `owner: "none", chain: "none", sheets: 0`)**, matching the shipping product controller and `internal/server/graph_step_ui_test.go`. The older preview mock's 135 ms delayed blur-close (`endLens()`) is explicitly recorded as superseded; the historical mock and `mockprobe/testdata/faithful.html` stay unmodified and continue recording explicit `mismatch` with `conformance: false` at `seq: 7`.
- The in-test `opposite_ordering` fixture (`focus_during_hover_gap_swapped`) remains an unpromoted `proposed_fixture` verified via `AllowProposedFixture: true`.

## 5. `dom-shim` Structural Trace vs. Real-Browser Conformance

- **`product-svg`** runs real dashboard JS modules inside `gjs` with `graphDOMShim` (`capabilities.mode == "dom-shim"`, `dimmed == "structural-class"`, `camera_moved == "structural-attr"`, `geometry == "unsupported"`). Passing this check sets `status: "pass"`, `structural_only: true`, and `conformance: false` — a JS DOM shim never claims full browser conformance.
- **`mock-dom-synthetic-controlled`** (**contract-faithful positive-control fixture**): generated in-test into `t.TempDir()` using generic actions-only rules (250 ms hover open, 135 ms pointer-leave bridge, immediate `focusin` open, immediate `focusout` `clearAll()`). Runs in headless Chrome (`mode == "real-browser"`, `dimmed == "computed-css"`, `camera_moved == "transform-or-scroll"`, `geometry == "real-browser"`), reporting `status: "pass"`, `structural_only: false`, `conformance: true`.
- **`mock-dom-synthetic-faithful`** (**unmodified historical-mock replica**, `internal/uicontract/mockprobe/testdata/faithful.html`): intentionally preserved unmodified; mirrors the older preview mock's 135 ms `focusout` delay (`scheduleClose()`), which is superseded by reviewed intent revision 2 (0 ms immediate blur-close). Both `primary` (`observed: "A"`) and `opposite_ordering` (`observed: "B"`) continue to report `status: "mismatch"` at `seq: 7, field: "owner"` with `conformance: false`.
- **`mock-dom-negative`** (`internal/uicontract/mockprobe/testdata/broken.html`): deliberate failing control; must mismatch at exact `(seq: 1, field: "owner", expected: "none", observed: "B")` with `conformance: false`.

## 6. Offline Measurement Calibration

Run offline history timing, overlap, interruption, and cost calibration against a bounded JSON history log:

```bash
GOWORK=off NECTERE_MEASURE_HISTORY=/path/to/history.json \
  go test -C /path/to/nectere -mod=readonly -count=1 -v ./internal/uicontract/measurement -run '^TestCalibrationFromEnv$'
```

## 7. Sample Divergence Output

```json
{
  "case": "primary",
  "surface": "mock-dom-historical",
  "status": "mismatch",
  "conformance": false,
  "structural_only": false,
  "frame_count": 8,
  "first_divergence": {
    "case": "primary",
    "surface": "mock-dom-historical",
    "seq": 7,
    "field": "owner",
    "expected": "none",
    "observed": "A"
  }
}
```
