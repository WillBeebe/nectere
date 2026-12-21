# Native Speculum Reproduction in Nectere

`nectere/internal/reproduction` natively verifies Speculum verification modes,
multi-builder `k`-of-`n` quorums, anti-Sybil independence policies, signed
`.faris` receipts (`fari/file/signed/v1`), and portable `.speculum` capsules
(`speculum/capsule/v1`) without requiring `go.mod` `replace` directives or
executing external build commands.

All legacy two-party APIs (`Policy`, `Evidence`, `ValidatePolicy`, `Verify`,
`Deliver`, `Stage`, `CheckPolicy`, `VerifiedOutput`, `PublishOutput`, `Proof`)
remain 100% backward compatible.

---

## 1. Declarative `ReproductionSpec` (YAML & JSON)

Parse declarative policies with `ParseReproductionSpec` (auto-detects JSON or
YAML), `ParseReproductionSpecYAML`, or `ParseReproductionSpecJSON`. Duplicate
keys (including case-variant keys), YAML aliases, multi-document YAML streams,
and unknown fields are rejected fail-closed.

```yaml
schema: nectere/reproduction-spec/v1
method: numerical # byte | structural | behavioral | numerical | statistical | environment | provenance
method_policy:
  schema: speculum/method-policy/v1
  method: numerical
  numerical:
    max_abs_error: 0.01
    max_rel_error: 0.001
source_revision: git:deadbeef
recipe_digest: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
builders:
  - builder_id: builder-a
    role: owner
    key:
      signing_key: "<base64 32B Ed25519 public key>"
      encryption_key: "<base64 32B X25519 public key>"
    operator_id: op-alpha
    host_id: host-us-east-1
  - builder_id: builder-b
    role: witness
    key:
      signing_key: "<base64 32B Ed25519 public key>"
      encryption_key: "<base64 32B X25519 public key>"
    operator_id: op-beta
    host_id: host-eu-west-1
  - builder_id: builder-c
    role: reproducer
    key:
      signing_key: "<base64 32B Ed25519 public key>"
      encryption_key: "<base64 32B X25519 public key>"
    operator_id: op-gamma
    host_id: host-ap-south-1
quorum:
  k: 2
  n: 3
independence:
  distinct_identities: true
  distinct_hosts: true
  distinct_operators: true
evidence:
  encrypted: false
  retain_receipts: true
  max_age_seconds: 86400
on_disagreement: escalate # fail | escalate | record
```

### Field Reference
- **`method`**: One of the 7 pre-agreed Speculum modes (`byte`, `structural`, `behavioral`, `numerical`, `statistical`, `environment`, `provenance`). Optional `method_policy` and `method_policy_sha256` pin canonical tolerance/mode parameters.
- **`builders`**: Pinned eligible builders (`builder_id`, `role`, `key` (`nex.Public`), optional pinned `operator_id`, `host_id`, `isolation_domain`).
- **`quorum`**: `{k, n}` (or integer shorthand `k`, defaulting `n` to `len(builders)`), requiring `1 <= k <= n == len(builders)`.
- **`independence`**:
  - `distinct_identities`: Distinct Nexum signing keys (`Key.ID()` and Ed25519 pubkeys).
  - `distinct_hosts` / `min_distinct_hosts`: Requires explicit distinct `host_id` evidence on agreeing builders.
  - `distinct_operators` / `min_distinct_operators`: Requires explicit distinct `operator_id` evidence on agreeing builders.
- **`evidence`**:
  - `encrypted`: Requires encrypted disclosure (`disclosure_mode: "encrypted"` with valid `.farix` envelopes / outer Ed25519 signatures).
  - `retain_receipts`: Retains verified `.faris` receipt digests (and staged receipt bytes), rejecting `retention.mode == "ephemeral"`.
  - `max_age_seconds`: Fails closed with `expired` once `now - created_at_utc >= max_age_seconds`.
- **`on_disagreement`**: `fail | escalate | record`.

---

## 2. Anti-Sybil Independence Invariant

**Distinct cryptographic keys NEVER satisfy operator or host independence.**

- `operator_id` and `host_id` MUST come from explicit pinned `BuilderSpec` fields and/or signed `.faris` receipt evidence (`payload` fields or signed `.faris` labels).
- If both pinned spec and signed receipt supply `operator_id` or `host_id`, they MUST agree; any contradiction returns `unverifiable`.
- Missing `operator_id` or `host_id` contributes `0` distinct operators/hosts when independence is required and fails closed as `unverifiable` (`insufficient_independence`).
- Shared `operator_id` or `host_id` across agreeing builders yields `unverifiable` (`same_operator` / `same_host`).
- Supplying the same local file (`os.SameFile`) for two builders fails closed as `unverifiable`.

---

## 3. Signed `.faris` Receipts & `.speculum` Capsules

### `VerifyCapsuleReceipt(receiptBytes, pinnedKey, opts)`
Verifies embedded (`Flags=0`) or detached (`Flags=1`) `.faris` files (`FARIS1\x00\x01`, `fari/file/signed/v1`) or sealed `.speculum` ZIP archives against a caller-pinned `nex.Public`:
- Enforces constant-time `FooterSHA256`, canonical compact `SignedHeader` JSON (rejecting duplicate/unknown keys), exact `SignerPublic == pinnedKey`, Ed25519 verification over `"fari/file/signed/v1\x00" || Flags || HeaderLen || HeaderBytes || ContentSize || raw32(ContentSHA256)`, payload digest/size match, retention window invariants, and exact boundary expiry (`!now.Before(expiresAt)` -> `ErrExpired` / `expired`).
- Accepts signed payloads of schema `nectere/capsule-receipt/v1`, `speculum/capsule/v1`, `testis/witness-payload/v1`, `speculum/quorum-report/v1`, `speculum/comparison-report/v1`, or embedded `.speculum` ZIPs.

### `VerifyCapsule(opts)`
Verifies `.speculum` deterministic ZIP archives (`manifest.json`, `seal.faris`, `policy/method.json`, `policy/quorum.json`, `verdict/comparison.json`, `disclosure/redactions.json`, `artifacts/*.farix`, `revocations/*.json`):
- Enforces ZIP bounds (`<= 1024` entries, `<= 64 MiB`/entry, `<= 128 MiB` total), clean POSIX paths (no `..`, symlinks, duplicates, or undeclared files), canonical `tree_sha256` (`speculum/capsule-tree/v1\x00`), redaction commitments, and `.farix` (`FARIX1\x00\x01`) structure + outer Ed25519 signature verification.

---

## 4. Eight Lifecycle States & `on_disagreement` Semantics

`EvaluateCapsulePolicy(spec, input)` enforces deterministic fail-closed precedence (`unverifiable` > `revoked` > `expired` > `stale` > quorum & independence > `inconclusive` / `signed_mismatch` / `unavailable`):

| Verdict | Report Status | `Allowed` | Action (`on_disagreement`) | Meaning |
| --- | --- | --- | --- | --- |
| `reproduced` | `ok` | `true` | `allow` | `>= k` valid agreeing builders meet independence, method, and evidence rules |
| `signed_mismatch` | `attention` | `false` | `fail` \| `escalate` \| `record` | Cryptographic disagreement across builders; remaining cannot reach `k` |
| `unavailable` | `attention` | `false` | `fail` \| `escalate` \| `record` | Valid replies `< k`, unsubmitted builders could still reach `k` |
| `inconclusive` | `attention` | `false` | `fail` \| `escalate` \| `record` | Statistical/numerical indeterminate band, `< min_samples`, or split tie |
| `stale` | `attention` | `false` | `fail` \| `escalate` \| `record` | Upstream dependency staleness marker set |
| `unverifiable` | `error` | `false` | `fail` (always fail-closed) | Tamper, bad signature, method/policy mismatch, or anti-Sybil failure |
| `expired` | `error` | `false` | `fail` (always fail-closed) | `.faris`, manifest, or `max_age_seconds` elapsed |
| `revoked` | `error` | `false` | `fail` (always fail-closed) | Verified `speculum/revocation/v1` record invalidated target or quorum |

Security-critical states (`unverifiable`, `expired`, `revoked`) **always** return `Action: "fail"` and `Allowed: false`, even when `on_disagreement: record` or `escalate`.

---

## 5. Atomic Staging, Recovery & Interoperability

`StageCapsule(ctx, dir, opts)` stages `policy.json`, `capsule.speculum`, retained `receipts/*.faris`, and the resumable Portus `owner` deliverable before committing the visibility point `capsule-evidence.json`:
- **Before commit** (policy-only, `unavailable`, `signed_mismatch`, or interrupted Portus transfer): `Proof(dir, pin, now)` returns `os.ErrNotExist`; retrying `StageCapsule` safely resumes and recovers one consistent state.
- **After commit**: `Proof(dir, pin, now)` re-reads and cryptographically re-verifies all staged bytes on disk at `now`, emitting a deterministic `nectere/reproduction-receipt/v1` JSON document directly consumable by `VerifiedOutput`, `PublishOutput`, Vestigium (`IngestReceipt`), and Legatus (`ExtractReproductionsFromReport`).

### Fari 5 aggregate receipts

The [timing fixture](../internal/reproduction/testdata/fari5/aggregate.json)
contains embedded and detached `.faris` attestations from Fari's writer.
The signed labels bind `program_sha256` to the source bytes of
`examples/fari5/timing.fari`, `interface_sha256` to the compiler's public
contract and `report_sha256` to the exact aggregate JSON bytes.
Its trial counts and public test identity are synthetic. Never use the fixture
as release evidence or its identity for a real receipt.

From the Nectere root, verify both readers against the published module pins
and exercise interruption, recovery and selective rechecking.

```sh
GOWORK=off go test -mod=readonly -race -count=1 ./internal/reproduction \
  -run '^Test(Fari5AggregateReceipt|StageCapsuleVisibilityInterruptionRecoveryAndTamper)$'
```

Nectere and Speculum must agree on both forms and reject a changed detached
report. When the program changes and the public contract stays fixed, Vestigium
queues only the measurement and its dependent receipt.

To compare a Fari 5 candidate with the pinned vector, set `FARI_ROOT` to its
checkout. Run the [generator](../internal/reproduction/testdata/fari5/generate.go)
from the candidate's wire module, leaving both module graphs intact.

```sh
fixture="$PWD/internal/reproduction/testdata/fari5"
GOWORK=off go -C "$FARI_ROOT/wire" run -mod=readonly "$fixture/generate.go" | cmp - "$fixture/aggregate.json"
```
