# Starter Memoria Renewal Runbook

This runbook defines the offline qualification, review, packaging, release gating, overlay staging, and rollback procedures for Nectere's embedded Starter Memoria asset ([`internal/cogitamus/startermemoria/starter_bundle_v1.json`](../internal/cogitamus/startermemoria/starter_bundle_v1.json)).

## 1. Current Baseline & Contract E Schedule

- **Embedded asset:** `internal/cogitamus/startermemoria/starter_bundle_v1.json` (1,029 bytes, `nectere/starter-memoria/v1`).
- **Baseline timestamps:** `created_at_unix = 1797724800` (`2026-12-20T00:00:00Z`), `expires_at_unix = 1805500800` (`2027-03-20T00:00:00Z`), bounded by runtime `DefaultMaxAge = 90d` (`internal/cogitamus/startermemoria/types.go`).
- **Baseline digests:**
  - Full canonical file SHA-256 (`EmbeddedBundleSHA256`): `473eef5584e2eee81b0f00ba6a9b0a43877cc61df8b9e6d5fb030dc4cc80c8d9`
  - Inner `bundle_sha256` payload digest: `795726091382d819a3abaf7fe8a0051672f6a99ba26a284fd3ad7b657a34900d`
- **Schedule rule:** Always derive future milestone dates dynamically from `created_at_unix`, `expires_at_unix`, and `DefaultMaxAge` (`min(expires_at, created_at + max_age)`), never from `bundle_version`, and **never** extend `created_at_unix` or `expires_at_unix` on an unrenewed bundle without qualified evidence.

| Effective Lead Time | Current Asset UTC Date | CI / CLI Check | Operator Action |
|---|---|---|---|
| `45d` remaining | `2027-02-03T00:00:00Z` | `starter-check --mode=report` warns `review_45d` | Open/refresh one review manifest per incumbent digest; verify approved `release-eligible` sources. |
| `30d` remaining | `2027-02-18T00:00:00Z` | `starter-check --mode=report` warns `candidate_due_30d` | Determine whether fresh approved `release-eligible` data exist; otherwise prepare blocked-renewal receipt. |
| `14d` remaining | `2027-03-06T00:00:00Z` | `starter-check --mode=release` blocks (`release_block_14d`) | `.github/workflows/release.yml` & `native-release.yml` block release unless renewed (or explicitly reviewed no-starter release). |
| `7d` remaining | `2027-03-13T00:00:00Z` | `starter-check --mode=report` escalates (`escalate_7d`) | Rehearse `dag-runner` local-only fallback and verify old-pin abstention on staged binaries. |
| `0d` (expiry) | `2027-03-20T00:00:00Z` | `starter-check` returns `expired_or_stale` | Existing binaries fail closed cleanly to `expired_or_stale` and continue pure local forecasts; zero emergency repins. |

## 2. Strictly Separate Local Overlays vs. Release-Eligible Candidates

- **Local-only overlays (`overlay_cli.go`):** Operators training against site-local telemetry (`--from-data-dir --sign-key ... --emit-overlay ...`) emit `source: "signed-local"` starter weights inside `nectere/cogito-overlay/v1`. This path **must remain local-only**; never relabel a `signed-local` overlay as `embedded-pinned`, and never pass `--allow-baseline-export` as promotion evidence.
- **Release-eligible embedded candidates (`starter build` -> `score` -> `renew`):** Only approved `release-eligible` root-disjoint splits (`B1`), deterministic fixed-12-prior fitting (`B2`), and non-fixture `B3` held-out evaluation returning `verdict = "pass"` (`can_promote_release = true`) may advance to embedded packaging.

## 3. Blocked Renewal Path (No Qualified Data Exists)

When no approved `release-eligible` corpus or `B3` `pass` scorecard exists, generate an explicit **blocked renewal receipt** and verify pure local fallback:

```bash
GOWORK=off go run ./internal/cogitamus/cmd/train-targeted-cogitos starter renew \
  --no-candidate \
  --as-of 2027-02-18T00:00:00Z \
  --builder-revision <git-rev> \
  --out-dir /tmp/starter-renewal-blocked \
  --json
```

Requirements verified by this path:
- `status = "blocked"`, `promotable = false`, `authorized_for_release = false`.
- No synthetic tables, proxy labels, or extended `expires_at_unix` values are generated.
- `fallback_proof` exercises an isolated ephemeral `experience.Store` in both `DisableStarter` (`NECTERE_STARTER_MEMORIA=off` posture) and post-expiry (`expires_at_unix + 60s`), proving `expired_or_stale` abstention, exact local forecast preservation, and zero inflation of real `Evidence >= 24`.

## 4. Candidate Qualification, Review Manifest & Packaging Staging

1. **Split & Build Candidate (B1 + B2):**
   ```bash
   GOWORK=off go run ./internal/cogitamus/cmd/train-targeted-cogitos starter build \
     --split-json /path/to/release_eligible_split.json \
     --as-of <UTC-RFC3339> \
     --source-revision <git-rev> \
     --require-release-eligible \
     --manifest-sha256 <manifest-sha256> \
     --incumbent-sha256 473eef5584e2eee81b0f00ba6a9b0a43877cc61df8b9e6d5fb030dc4cc80c8d9 \
     --out-dir /tmp/starter-cand-out
   ```
   Both provenance `--source-revision` (in `starter build`) and `--builder-revision` (in `starter renew`) must be concrete non-empty values for promotion; omitting either (or passing `unspecified`) produces a blocked receipt.
2. **Held-Out Specialist Scorecard (B3):**
   ```bash
   GOWORK=off go run ./internal/cogitamus/cmd/train-targeted-cogitos starter score \
     --split-json /path/to/release_eligible_split.json \
     --candidate-json /tmp/starter-cand-out/candidate_starter_bundle.json \
     --provenance-json /tmp/starter-cand-out/candidate_provenance.json \
     --candidate-sha256 <candidate-bundle-sha256> \
     --out-dir /tmp/starter-score-out \
     --require-pass
   ```
3. **Offline Renewal Review & Dry-Run Packaging (`E3`):**
   ```bash
   GOWORK=off go run ./internal/cogitamus/cmd/train-targeted-cogitos starter renew \
     --candidate-json /tmp/starter-cand-out/candidate_starter_bundle.json \
     --provenance-json /tmp/starter-cand-out/candidate_provenance.json \
     --scorecard-json /tmp/starter-score-out/starter_scorecard.json \
     --candidate-sha256 <candidate-bundle-sha256> \
     --as-of <UTC-RFC3339> \
     --builder-revision <git-rev> \
     --out-dir /tmp/starter-renewal-stage \
     --stage-embedded-copy \
     --require-promotable
   ```
   Dry runs write strictly to an explicit new private `0700` directory and leave repository assets untouched.

## 5. Approved Embedded Promotion Checklist (Requires Separate Approval)

1. Package the reviewed candidate's canonical JSON into `internal/cogitamus/startermemoria/starter_bundle_v1.json` (source `"embedded-pinned"`, inner `bundle_sha256` recomputed first via `CanonicalPayloadBytes()`) and update `EmbeddedBundleSHA256` in `internal/cogitamus/startermemoria/bundle.go` **in the same commit/change**. Also update Section 1 of this runbook (and any intentionally asset-pinned baseline test constants — currently `embeddedCreatedUnix`, `embeddedExpiresUnix`, `embeddedPayloadSHA`, `embeddedBundleVer`, and the `EmbeddedBundleSHA256` assertion in `cmd/starter-check/starter_check_test.go`) in the same commit.
2. Confirm non-starter model & Fari policy artifacts (`rework/weights*.json`, `critic/weights.json`, `training/targeted_cogitos_v1.json`, `*.f32`) are byte-for-byte unchanged (`SnapshotModelArtifacts()`).
3. Verify freshness & runtime gates:
   ```bash
   GOWORK=off go run ./cmd/starter-check --mode=release --json
   GOWORK=off go test -count=1 ./internal/cogitamus/startermemoria/... ./internal/cogitamus/experience/... ./cmd/starter-check/...
   GOWORK=off go test -count=1 ./internal/cogitamus/cmd/train-targeted-cogitos -run TestStarterRenewal
   ```
4. Build `cmd/dag-runner` into an isolated temp directory (`t.TempDir()`), verify the binary contains exact candidate bytes, and smoke-test `fresh`, `stale`, `tampered`, `absent`, `shadow`, `off`, and `local-takeover` modes plus old-pin abstention/recovery.
5. For an actual Nectere + overlay release, align and verify versions, validate plugin metadata, tag/publish release tarballs, and stage prebuilt binaries atomically — **never** fork Go source code into the overlay repo:
   ```bash
   GOWORK=off make bump-version VERSION=<X.Y.Z> OVERLAY_DIR=<overlay-dir>
   GOWORK=off make version-check OVERLAY_DIR=<overlay-dir>
   <host-cli> plugin validate <overlay-dir>
   ```

## 6. Rollback & Mitigation Controls

- **Rollback embedded starter together:** Revert `starter_bundle_v1.json` and `EmbeddedBundleSHA256` together **only** to a prior asset whose `expires_at_unix` and `DefaultMaxAge` remain valid. Never mix a new JSON with an old digest pin (or vice versa).
- **Expired / degraded emergency posture (`no-starter` local-only):** Do not re-stamp timestamps or force expired pins. Disable starter priors cleanly while keeping local empirical forecasts intact:
  - Environment kill switches: `NECTERE_STARTER_MEMORIA=off` (`0`) for full local-only mode, `NECTERE_STARTER_MEMORIA=shadow` for non-actuating shadow diagnostics, and `NECTERE_COGITO_OVERLAY=builtin` to disable private overlays.
  - Persisted roots carrying an older digest pin automatically abstain fail-closed with `digest_mismatch` or `expired_or_stale` on restart without corrupting local empirical counts.
