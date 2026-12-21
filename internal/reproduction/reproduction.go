// Package reproduction verifies locally pinned reproduction requests and replies.
package reproduction

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/portus"
	"github.com/WillBeebe/speculum"
	specwitness "github.com/WillBeebe/speculum/witness"
)

// Policy is trusted local configuration. OwnerID and WitnessID are independently
// retained identity fingerprints, and Inputs are independently selected source
// and recipe digests. Request is the signed, single-use challenge to be checked.
// The policy must remain unchanged for the lifetime of a workflow.
//
// Additive Speculum fields (Method, MethodPolicyJSON, MethodPolicySHA256,
// Quorum, MaxAgeSeconds, Spec) are all omitempty so legacy byte-mode policies
// retain identical JSON serialization and policy digests.
type Policy struct {
	Pair               specwitness.Pair       `json:"pair"`
	Inputs             specwitness.Inputs     `json:"inputs"`
	Request            nex.SignedPacket  `json:"request"`
	OwnerID            string            `json:"owner_id"`
	WitnessID          string            `json:"witness_id"`
	Method             string            `json:"method,omitempty"`
	MethodPolicyJSON   json.RawMessage   `json:"method_policy_json,omitempty"`
	MethodPolicySHA256 string            `json:"method_policy_sha256,omitempty"`
	Quorum             *QuorumPolicy     `json:"quorum,omitempty"`
	MaxAgeSeconds      int64             `json:"max_age_seconds,omitempty"`
	Spec               *ReproductionSpec `json:"spec,omitempty"`
}

// Evidence contains only signed replies, never credentials or paths.
type Evidence struct {
	Owner         *speculum.AttestationEnvelope `json:"owner,omitempty"`
	Witness       *speculum.AttestationEnvelope `json:"witness,omitempty"`
	Witnesses     []WitnessRecord               `json:"witnesses,omitempty"`
	CapsuleBytes  []byte                        `json:"capsule_bytes,omitempty"`
	CapsuleSHA256 string                        `json:"capsule_sha256,omitempty"`
	Revocations   []json.RawMessage             `json:"revocations,omitempty"`
}

func validatePolicyExtensions(p Policy) error {
	if p.Method != "" {
		if err := ValidateMethod(p.Method); err != nil {
			return err
		}
	}
	if p.MethodPolicySHA256 != "" && speculum.ValidateSHA256(p.MethodPolicySHA256) != nil {
		return fmt.Errorf("%w: method_policy_sha256 requires a lowercase SHA-256 digest", ErrInvalidSpec)
	}
	if len(bytes.TrimSpace(p.MethodPolicyJSON)) > 0 {
		canon, err := canonicalizeMethodPolicyJSON(p.MethodPolicyJSON, p.Method)
		if err != nil {
			return err
		}
		if p.MethodPolicySHA256 != "" && digestBytes(canon) != p.MethodPolicySHA256 {
			return fmt.Errorf("%w: method_policy_json digest does not match method_policy_sha256", ErrInvalidSpec)
		}
	}
	if p.Quorum != nil {
		if err := p.Quorum.Validate(); err != nil {
			return err
		}
	}
	if p.MaxAgeSeconds < 0 {
		return fmt.Errorf("%w: max_age_seconds cannot be negative", ErrInvalidSpec)
	}
	if p.Spec != nil {
		if err := p.Spec.Validate(); err != nil {
			return err
		}
		if p.Method != "" && p.Spec.Method != p.Method {
			return fmt.Errorf("%w: policy method %q disagrees with spec method %q", ErrInvalidSpec, p.Method, p.Spec.Method)
		}
	}
	return nil
}

func (p Policy) isCapsuleOnlyPolicy() bool {
	return p.Spec != nil && p.OwnerID == "" && p.WitnessID == "" && len(p.Request.Signature) == 0
}

func open(p Policy, now time.Time) (*specwitness.Job, error) {
	if err := validatePolicyExtensions(p); err != nil {
		return nil, fmt.Errorf("reproduction: invalid extended policy: %w", err)
	}
	if err := p.Pair.Validate(); err != nil {
		return nil, fmt.Errorf("reproduction: invalid pair: %w", err)
	}
	if p.OwnerID == "" || p.WitnessID == "" || p.OwnerID != p.Pair.Owner.ID() || p.WitnessID != p.Pair.Witness.ID() {
		return nil, fmt.Errorf("reproduction: independently retained identity pins do not match pair")
	}
	job, err := specwitness.Open(p.Pair, p.Inputs, p.Request, now)
	if err != nil {
		return nil, fmt.Errorf("reproduction: invalid request: %w", err)
	}
	return job, nil
}

// ValidatePolicy verifies all trusted pins and the signed request (or
// declarative Speculum ReproductionSpec) at now.
func ValidatePolicy(p Policy, now time.Time) error {
	if p.isCapsuleOnlyPolicy() {
		return validatePolicyExtensions(p)
	}
	_, err := open(p, now)
	return err
}

// Verify checks both signed responses and the actual local files. Only an absent
// witness response yields unavailable; malformed evidence or artifacts are errors.
func Verify(p Policy, e Evidence, ownerPath, witnessPath string, now time.Time) (specwitness.Result, error) {
	result, err := verify(p, e, ownerPath, witnessPath, now)
	recordVerification(err == nil && result.Verdict == "reproduced")
	return result, err
}

func recordVerification(ok bool) {
	if ok {
		telemetry.RecordUsage("testis_ok", 1)
		return
	}
	telemetry.RecordUsage("testis_error", 1)
}

func verify(p Policy, e Evidence, ownerPath, witnessPath string, now time.Time) (specwitness.Result, error) {
	job, err := open(p, now)
	if err != nil {
		return specwitness.Result{Verdict: "unverifiable"}, err
	}
	return job.Compare(e.Owner, e.Witness, ownerPath, witnessPath, now)
}

// Deliver authenticates the witness response for this request, then transfers
// only its approved content from the locally chosen reader to the locally
// chosen destination. The caller authorizes the transfer and controls both.
// Repeat with the same policy, destination and reply to resume an interruption.
func Deliver(ctx context.Context, p Policy, witness *speculum.AttestationEnvelope, src io.ReaderAt, dest string, now time.Time, opts portus.Options) (portus.Result, error) {
	job, err := open(p, now)
	if err != nil {
		recordVerification(false)
		return portus.Result{}, err
	}
	digest, err := job.Verify(specwitness.Witness, witness, now)
	recordVerification(err == nil)
	if err != nil {
		return portus.Result{}, fmt.Errorf("reproduction: invalid witness reply: %w", err)
	}
	return portus.Transfer(ctx, src, dest, portus.Approval{SHA256: digest.SHA256, Size: digest.Size}, opts)
}
