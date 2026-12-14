package nexumledger

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

const workerScope = "dag/worker/"

func validateGrantDigest(digest string) error {
	if len(digest) != 2*sha256.Size || strings.ToLower(digest) != digest {
		return errors.New("worker grant requires a lowercase SHA-256 digest")
	}
	_, err := hex.DecodeString(digest)
	return err
}

// The immutable protocol ID covers this commitment. The task authority signs
// that ID in the claim, so extending a deadline requires a new signed attempt.
// WorkerLimitsHash returns the domain-separated commitment binding a worker
// grant digest and wall-clock deadline inside a Nexum ProtocolSpec worker role.
func WorkerLimitsHash(grantDigest string, deadline time.Time) string {
	return workerLimitsHash(grantDigest, deadline)
}

func workerLimitsHash(grantDigest string, deadline time.Time) string {
	return nex.Hash(struct{ Domain, GrantDigest, DeadlineUTC string }{
		"nectere/worker-limit/v1", grantDigest, deadline.UTC().Format(time.RFC3339Nano),
	})
}

func hasWorkerCutoff(spec nex.ProtocolSpec, workerID, grantDigest string, deadline time.Time) bool {
	if deadline.IsZero() {
		return false
	}
	for _, role := range spec.Roles {
		if role.ID == "worker" {
			return role.Actor == workerID && role.LimitsHash == workerLimitsHash(grantDigest, deadline)
		}
	}
	return false
}

// CheckWorkerLease verifies the signed grant and consults the encrypted authority
// stores for the current holder, generation, and status at the run's logical height.
// The launcher repeats this check while the worker lives. Finalization additionally
// uses the coordination store's atomic generation comparison at publication.
func (l *RunLedger) CheckWorkerLease(attempt *ActiveAttempt, grantDigest string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.checkWorkerAuthorityLocked(attempt, grantDigest); err != nil {
		return err
	}
	if !time.Now().Before(attempt.WorkerDeadline) {
		return context.DeadlineExceeded
	}
	return nil
}

func (l *RunLedger) checkWorkerAuthorityLocked(a *ActiveAttempt, grantDigest string) error {
	if err := validateGrantDigest(grantDigest); err != nil {
		return err
	}
	if a == nil {
		return nex.ErrTaskStale
	}
	claim := a.Claim
	if claim.GoalID != l.goalID || a.Task.GoalID != l.goalID || a.Task.Authority.ID() != l.planner.public.ID() ||
		a.Task.Scope != workerScope+sanitizeName(a.NodeID) || a.Task.SpecificationHash != grantDigest ||
		a.Task.ID() != claim.TaskID || a.Spec.TaskID != claim.TaskID || a.Spec.SpecificationHash != grantDigest ||
		nex.Hash(a.Spec) != claim.ProtocolID || a.Worker.public.ID() != claim.WorkerID ||
		!hasWorkerCutoff(a.Spec, claim.WorkerID, grantDigest, a.WorkerDeadline) {
		return fmt.Errorf("%w: worker grant or attempt binding differs", nex.ErrTaskStale)
	}
	if err := nex.Verify(l.planner.public, nex.ClaimSignatureDomain, claim, a.ClaimSig); err != nil {
		return fmt.Errorf("worker claim signature: %w", err)
	}
	signedLease := nex.TaskLease{
		GoalID: claim.GoalID, TaskID: claim.TaskID, ProtocolID: claim.ProtocolID,
		WorkerID: claim.WorkerID, RequestID: claim.RequestID, Generation: claim.ExpectedGeneration + 1,
		LeaseUntilHeight: claim.LeaseUntilHeight, ParentLease: claim.ParentLease, Envelope: claim.Envelope,
	}
	if !nex.TaskLeasesEqual(signedLease, a.Lease) || l.height >= a.Spec.WorkByHeight {
		return nex.ErrTaskStale
	}
	status, err := l.tasks.StatusAt(claim.GoalID, claim.TaskID, l.height)
	if err != nil {
		return err
	}
	if status != "active" {
		return fmt.Errorf("%w: worker lease is %s", nex.ErrTaskStale, status)
	}
	current, err := l.tasks.Current(claim.GoalID, claim.TaskID)
	if err != nil {
		return err
	}
	if !nex.TaskLeasesEqual(current, signedLease) {
		return nex.ErrTaskStale
	}
	return nil
}

// VerifyWorkerHandoff checks a saved worker result against the expected grant and
// the artifact bytes before a resumed run reanchors the result in its new plan.
func VerifyWorkerHandoff(fin FinalizedNode, grantDigest, outputContent string) error {
	if err := validateGrantDigest(grantDigest); err != nil {
		return err
	}
	var handoff nex.TaskHandoff
	if err := json.Unmarshal(fin.HandoffJSON, &handoff); err != nil {
		return err
	}
	if handoff.Task.Scope != workerScope+sanitizeName(fin.NodeID) || handoff.Task.SpecificationHash != grantDigest ||
		!hasWorkerCutoff(handoff.Protocol.Spec, handoff.Claim.WorkerID, grantDigest, fin.WorkerDeadline) ||
		fin.ProtocolID != fin.Result.Lease.ProtocolID || fin.Outcome != fin.Result.Outcome || fin.Head != fin.Result.Head {
		return nex.ErrTaskHandoff
	}
	_, err := verifyUpstreamArtifact(handoff, fin, fin.NodeID, outputContent)
	return err
}
