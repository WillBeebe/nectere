// Package speculumattest bridges internal/buildbroker's stdlib-only ExecutionReceipt
// into Speculum Tier-1 ExtendedAttestationEnvelope signing and offline verification.
package speculumattest

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/speculum"
)

const (
	// VerdictAttested indicates a valid Speculum ExtendedAttestationEnvelope was signed.
	VerdictAttested = "attested"
	// VerdictUnverifiable indicates inputs were mutable or incomplete, so an
	// unverifiable marker was attached instead of silently omitting attestation.
	VerdictUnverifiable = "unverifiable"

	x25519DeriveDomain = "nectere/buildbroker/speculum-x25519/v1\x00"
	defaultArtifact    = "buildbroker-execution-receipt.json"
)

// DeriveNexIdentity derives a deterministic, Speculum-valid nex.Identity
// (Ed25519 signing key + RFC 7748 clamped X25519 key) from a BuildBroker
// Ed25519 private key and validates it with speculum.ValidatePrivateKey.
func DeriveNexIdentity(edPriv ed25519.PrivateKey) (nex.Identity, nex.Public, error) {
	if len(edPriv) != ed25519.PrivateKeySize {
		return nex.Identity{}, nex.Public{}, fmt.Errorf("speculumattest: invalid ed25519 private key length %d", len(edPriv))
	}
	seed := edPriv.Seed()
	h := sha256.New()
	_, _ = h.Write([]byte(x25519DeriveDomain))
	_, _ = h.Write(seed)
	var x [32]byte
	h.Sum(x[:0])
	// Standard RFC 7748 clamping ensures non-zero, non-low-order X25519 scalar.
	x[0] &= 248
	x[31] &= 127
	x[31] |= 64

	id := nex.Identity{
		Signing:    append(ed25519.PrivateKey(nil), edPriv...),
		Encryption: append([]byte(nil), x[:]...),
	}
	pub, err := speculum.ValidatePrivateKey(id)
	if err != nil {
		return nex.Identity{}, nex.Public{}, fmt.Errorf("speculumattest: validate derived identity: %w", err)
	}
	return id, pub, nil
}

// AttestReceipt implements buildbroker.AttestFunc, signing a Tier-1 Speculum
// ExtendedAttestationEnvelope over a BuildBroker ExecutionReceipt.
// Mutable or incomplete runs return an explicit VerdictUnverifiable ref rather
// than silently skipping attestation.
func AttestReceipt(ctx context.Context, receipt buildbroker.ExecutionReceipt, privKey ed25519.PrivateKey, prov buildbroker.ProvenanceIdentity) (*buildbroker.AttestationRef, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if receipt.InputManifest != nil && (receipt.InputManifest.Mutable || !receipt.InputManifest.Complete) {
		reason := strings.TrimSpace(receipt.InputManifest.IncompleteReason)
		if reason == "" {
			if receipt.InputManifest.Mutable {
				reason = "mutable execution inputs"
			} else {
				reason = "incomplete execution input manifest"
			}
		}
		return &buildbroker.AttestationRef{
			Verdict: VerdictUnverifiable,
			Reason:  reason,
		}, nil
	}

	id, pub, err := DeriveNexIdentity(privKey)
	if err != nil {
		return nil, err
	}

	artifactBytes, err := json.Marshal(receipt)
	if err != nil {
		return nil, fmt.Errorf("speculumattest: marshal receipt: %w", err)
	}

	sourceRev := strings.TrimSpace(receipt.BaseCommitSHA)
	if sourceRev == "" {
		sourceRev = strings.TrimSpace(receipt.TreeSHA256)
	}
	if sourceRev == "" {
		sourceRev = "unknown"
	}

	recipeDigest := computeRecipeDigest(receipt)
	now := receipt.TimestampUTC
	if now.IsZero() {
		now = time.Now().UTC()
	}

	mp := speculum.MethodPolicy{
		Schema: speculum.MethodPolicySchema,
		Method: speculum.MethodByte,
	}

	builderLabel := strings.TrimSpace(receipt.RunnerID)
	if builderLabel == "" {
		builderLabel = "buildbroker"
	}
	hostID := strings.TrimSpace(prov.HostID)
	if hostID == "" {
		hostID = builderLabel
	}
	operatorID := strings.TrimSpace(prov.OperatorID)
	if operatorID == "" {
		operatorID = "local"
	}

	env, err := speculum.AttestExtended(speculum.ExtendedAttestOptions{
		Identity:        id,
		ArtifactBytes:   artifactBytes,
		ArtifactName:    defaultArtifact,
		SourceRevision:  sourceRev,
		RecipeDigest:    recipeDigest,
		RecipeNote:      strings.Join(receipt.CommandArgv, " "),
		BuilderLabel:    builderLabel,
		MethodPolicy:    &mp,
		OperatorID:      operatorID,
		HostID:          hostID,
		IsolationDomain: strings.TrimSpace(prov.IsolationDomain),
		Now:             now.UTC(),
	})
	if err != nil {
		return nil, fmt.Errorf("speculumattest: AttestExtended: %w", err)
	}

	envJSON, err := json.Marshal(env)
	if err != nil {
		return nil, fmt.Errorf("speculumattest: marshal envelope: %w", err)
	}
	pubJSON, err := json.Marshal(pub)
	if err != nil {
		return nil, fmt.Errorf("speculumattest: marshal public key: %w", err)
	}
	sum := sha256.Sum256(envJSON)

	return &buildbroker.AttestationRef{
		EnvelopeJSON:  envJSON,
		Digest:        hex.EncodeToString(sum[:]),
		Verdict:       VerdictAttested,
		PublicKeyJSON: pubJSON,
		SignerID:      pub.ID(),
	}, nil
}

// VerifyAttestationRef verifies a buildbroker.AttestationRef offline using
// speculum.VerifyExtendedAttestation against its embedded pinned nex.Public.
func VerifyAttestationRef(ref *buildbroker.AttestationRef) (speculum.ExtendedAttestation, string, error) {
	if ref == nil {
		return speculum.ExtendedAttestation{}, "", errors.New("speculumattest: nil attestation ref")
	}
	if ref.Verdict == VerdictUnverifiable {
		return speculum.ExtendedAttestation{}, "", fmt.Errorf("speculumattest: attestation is unverifiable (%s)", ref.Reason)
	}
	if len(ref.EnvelopeJSON) == 0 {
		return speculum.ExtendedAttestation{}, "", errors.New("speculumattest: missing envelope_json")
	}
	if len(ref.PublicKeyJSON) == 0 {
		return speculum.ExtendedAttestation{}, "", errors.New("speculumattest: missing public_key_json")
	}
	sum := sha256.Sum256(ref.EnvelopeJSON)
	gotDigest := hex.EncodeToString(sum[:])
	if ref.Digest != "" && ref.Digest != gotDigest {
		return speculum.ExtendedAttestation{}, "", fmt.Errorf("speculumattest: envelope digest mismatch: got %q want %q", ref.Digest, gotDigest)
	}
	var env speculum.ExtendedAttestationEnvelope
	if err := json.Unmarshal(ref.EnvelopeJSON, &env); err != nil {
		return speculum.ExtendedAttestation{}, "", fmt.Errorf("speculumattest: decode envelope: %w", err)
	}
	var pub nex.Public
	if err := json.Unmarshal(ref.PublicKeyJSON, &pub); err != nil {
		return speculum.ExtendedAttestation{}, "", fmt.Errorf("speculumattest: decode public key: %w", err)
	}
	att, digest, err := speculum.VerifyExtendedAttestation(&env, pub)
	if err != nil {
		return speculum.ExtendedAttestation{}, "", fmt.Errorf("speculumattest: VerifyExtendedAttestation: %w", err)
	}
	return att, digest, nil
}

func computeRecipeDigest(receipt buildbroker.ExecutionReceipt) string {
	raw, _ := json.Marshal(struct {
		Argv           []string `json:"argv"`
		PkgClosureHash string   `json:"pkg_closure_hash,omitempty"`
		InputManifest  string   `json:"input_manifest_sha256,omitempty"`
		RunClass       string   `json:"run_class,omitempty"`
		OutputArtifact string   `json:"output_artifact_sha256,omitempty"`
	}{
		Argv:           receipt.CommandArgv,
		PkgClosureHash: receipt.PkgClosureHash,
		InputManifest:  receipt.InputManifestSHA256,
		RunClass:       string(receipt.RunClass),
		OutputArtifact: receipt.OutputArtifactSHA256,
	})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
