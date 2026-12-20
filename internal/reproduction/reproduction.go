// Package reproduction verifies locally pinned reproduction requests and replies.
package reproduction

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/portus"
	"github.com/WillBeebe/speculum"
	specwitness "github.com/WillBeebe/speculum/witness"
)

// Policy is trusted local configuration. OwnerID and WitnessID are independently
// retained identity fingerprints, and Inputs are independently selected source
// and recipe digests. Request is the signed, single-use challenge to be checked.
// The policy must remain unchanged for the lifetime of a workflow.
type Policy struct {
	Pair      specwitness.Pair   `json:"pair"`
	Inputs    specwitness.Inputs `json:"inputs"`
	Request   nex.SignedPacket   `json:"request"`
	OwnerID   string             `json:"owner_id"`
	WitnessID string             `json:"witness_id"`
}

// Evidence contains only signed replies, never credentials or paths.
type Evidence struct {
	Owner   *speculum.AttestationEnvelope `json:"owner,omitempty"`
	Witness *speculum.AttestationEnvelope `json:"witness,omitempty"`
}

func open(p Policy, now time.Time) (*specwitness.Job, error) {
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

// ValidatePolicy verifies all trusted pins and the signed request at now.
func ValidatePolicy(p Policy, now time.Time) error { _, err := open(p, now); return err }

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
