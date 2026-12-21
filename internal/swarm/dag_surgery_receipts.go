package swarm

import (
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func cloneTaskLifecycleReceiptPtr(r *TaskLifecycleReceipt) *TaskLifecycleReceipt {
	return model.CloneTaskLifecycleReceiptPtr(r)
}

func taskLifecycleReceiptPreimage(r TaskLifecycleReceipt) TaskLifecycleReceipt {
	pre := r
	pre.Signature = ""
	pre.SupersededBy = slices.Clone(r.SupersededBy)
	return pre
}

// CollectTrustedLifecycleAuthorities builds a trust-anchor map (pubID -> nex.Public)
// from candidate public keys (e.g. GoalSpec.Planners or KeyVault keys) matching
// RoleCoordinator or RolePlanner entries in snap.Members. When snap is nil, all
// valid candidate public keys are included.
func CollectTrustedLifecycleAuthorities(snap *SwarmSnapshot, candidatePubs ...nex.Public) map[string]nex.Public {
	var allowedIDs map[string]bool
	if snap != nil && len(snap.Members) > 0 {
		allowedIDs = make(map[string]bool)
		for _, mem := range snap.Members {
			if mem == nil {
				continue
			}
			if (mem.Role == RoleCoordinator || mem.Role == RolePlanner) && strings.TrimSpace(mem.PublicID) != "" {
				allowedIDs[strings.TrimSpace(mem.PublicID)] = true
			}
		}
	}
	trusted := make(map[string]nex.Public, len(candidatePubs))
	for _, pub := range candidatePubs {
		if err := pub.Validate(); err != nil {
			continue
		}
		id := pub.ID()
		if id == "" {
			continue
		}
		if allowedIDs != nil && !allowedIDs[id] {
			continue
		}
		trusted[id] = pub
	}
	return trusted
}

func (ls *liveSwarm) trustedLifecycleAuthoritiesLocked() map[string]nex.Public {
	trusted := make(map[string]nex.Public)
	if ls == nil || !ls.aggregate.Hydrated() || ls.vault == nil {
		return trusted
	}
	for name, mem := range ls.aggregate.Members() {
		if mem == nil || (mem.Role != RoleCoordinator && mem.Role != RolePlanner) {
			continue
		}
		if pub, ok, err := ls.vault.PublicKey(name); err == nil && ok {
			if mem.PublicID == "" || pub.ID() == mem.PublicID {
				trusted[pub.ID()] = pub
			}
		}
	}
	if pub, ok, err := ls.vault.PublicKey(RoleCoordinator); err == nil && ok {
		cm := ls.aggregate.Member(RoleCoordinator)
		if cm == nil || cm.PublicID == "" || pub.ID() == cm.PublicID {
			trusted[pub.ID()] = pub
		}
	}
	return trusted
}

// VerifyTaskLifecycleReceipt verifies the Ed25519 signature, structural fields,
// and trust-anchor membership of a TaskLifecycleReceipt offline under TaskLifecycleReceiptDomain.
// trusted must map trusted authority public IDs (e.g. coordinator/planner roster or
// GoalSpec.Planners) to their expected nex.Public keys; empty trusted maps or
// untrusted/mismatched signer keys fail closed.
func VerifyTaskLifecycleReceipt(r *TaskLifecycleReceipt, trusted map[string]nex.Public) error {
	if r == nil {
		return errors.New("lifecycle receipt is nil")
	}
	if len(trusted) == 0 {
		return errors.New("lifecycle receipt verification requires non-empty trusted authority key map")
	}
	if r.Version != 1 {
		return fmt.Errorf("unsupported lifecycle receipt version %d", r.Version)
	}
	if strings.TrimSpace(r.SwarmID) == "" || strings.TrimSpace(r.TaskName) == "" ||
		strings.TrimSpace(r.FromStatus) == "" || strings.TrimSpace(r.Actor) == "" {
		return errors.New("lifecycle receipt missing required identity or transition fields")
	}
	switch r.ToStatus {
	case TaskStatusSkipped, TaskStatusCancelled, TaskStatusSuperseded, TaskStatusBypassed:
	default:
		return fmt.Errorf("invalid lifecycle receipt to_status %q", r.ToStatus)
	}
	if r.ToStatus == TaskStatusSuperseded && len(r.SupersededBy) == 0 {
		return errors.New("superseded lifecycle receipt requires non-empty superseded_by")
	}
	if r.Timestamp.IsZero() {
		return errors.New("lifecycle receipt missing timestamp")
	}
	if err := r.AuthorityPub.Validate(); err != nil {
		return fmt.Errorf("invalid lifecycle receipt authority_pub: %w", err)
	}
	if r.AuthorityPubID == "" || r.AuthorityPub.ID() != r.AuthorityPubID {
		return fmt.Errorf("lifecycle receipt authority_pub_id %q does not match authority_pub.ID() %q", r.AuthorityPubID, r.AuthorityPub.ID())
	}
	trustedPub, ok := trusted[r.AuthorityPubID]
	if !ok {
		return fmt.Errorf("lifecycle receipt signer @%s (%s) is not in trusted authority set", r.Actor, r.AuthorityPubID)
	}
	if err := trustedPub.Validate(); err != nil {
		return fmt.Errorf("invalid trusted authority key %q: %w", r.AuthorityPubID, err)
	}
	if trustedPub.ID() != r.AuthorityPubID ||
		!slices.Equal(trustedPub.Signing, r.AuthorityPub.Signing) ||
		!slices.Equal(trustedPub.Encryption, r.AuthorityPub.Encryption) {
		return fmt.Errorf("lifecycle receipt authority_pub for %s does not match trusted authority key", r.AuthorityPubID)
	}
	sigHex := strings.TrimSpace(r.Signature)
	if sigHex == "" {
		return errors.New("lifecycle receipt missing signature")
	}
	sig, err := hex.DecodeString(sigHex)
	if err != nil || len(sig) == 0 {
		return fmt.Errorf("invalid lifecycle receipt signature hex: %w", err)
	}
	pre := taskLifecycleReceiptPreimage(*r)
	if err := nex.Verify(trustedPub, TaskLifecycleReceiptDomain, pre, sig); err != nil {
		return fmt.Errorf("lifecycle receipt signature verification failed: %w", err)
	}
	return nil
}

// CollectLifecycleReceipts extracts all TaskLifecycleReceipts recorded on tasks in
// snap in deterministic task order.
func CollectLifecycleReceipts(snap *SwarmSnapshot) []TaskLifecycleReceipt {
	tasks := orderedTasksFromSnapshot(snap)
	if len(tasks) == 0 {
		return nil
	}
	var out []TaskLifecycleReceipt
	for _, t := range tasks {
		if t.LifecycleReceipt != nil {
			out = append(out, *cloneTaskLifecycleReceiptPtr(t.LifecycleReceipt))
		}
	}
	return out
}

func (ls *liveSwarm) signLifecycleReceiptWithTargetsLocked(
	actor string,
	taskName, taskID string,
	fromStatus, toStatus, reason string,
	supersededBy []string,
	bypassedByTask, bypassedByGate string,
	now time.Time,
) (*TaskLifecycleReceipt, error) {
	if ls == nil || !ls.aggregate.Hydrated() || ls.vault == nil {
		return nil, errors.New("swarm keyvault unavailable for lifecycle receipt signing")
	}
	if strings.TrimSpace(taskName) == "" {
		return nil, errors.New("empty task name for lifecycle receipt signing")
	}
	signerName := normalizeMemberName(actor)
	if signerName == "" {
		signerName = RoleCoordinator
	}
	pub, ok, err := ls.vault.PublicKey(signerName)
	if (err != nil || !ok) && signerName != RoleCoordinator {
		signerName = RoleCoordinator
		pub, ok, err = ls.vault.PublicKey(RoleCoordinator)
	}
	if err != nil || !ok {
		return nil, fmt.Errorf("signing key missing for @%s: %v", signerName, err)
	}
	ts := now.UTC()
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	r := TaskLifecycleReceipt{
		Version:        1,
		SwarmID:        ls.aggregate.SwarmID(),
		TaskName:       taskName,
		TaskID:         taskID,
		FromStatus:     fromStatus,
		ToStatus:       toStatus,
		Reason:         strings.TrimSpace(reason),
		SupersededBy:   slices.Clone(supersededBy),
		BypassedByTask: bypassedByTask,
		BypassedByGate: bypassedByGate,
		Actor:          signerName,
		AuthorityPubID: pub.ID(),
		AuthorityPub:   pub,
		Timestamp:      ts,
	}
	sig, sErr := ls.vault.SignDomain(signerName, TaskLifecycleReceiptDomain, r)
	if sErr != nil {
		return nil, fmt.Errorf("sign TaskLifecycleReceipt(%s -> %s): %w", taskName, toStatus, sErr)
	}
	r.Signature = hex.EncodeToString(sig)
	return &r, nil
}

func (ls *liveSwarm) signLifecycleReceiptLocked(
	actor string,
	rec *TaskRecord,
	fromStatus, toStatus, reason, bypassedByTask, bypassedByGate string,
	now time.Time,
) (*TaskLifecycleReceipt, error) {
	if rec == nil {
		return nil, errors.New("nil task record for lifecycle receipt signing")
	}
	return ls.signLifecycleReceiptWithTargetsLocked(
		actor, rec.Name, rec.TaskID, fromStatus, toStatus, reason,
		rec.SupersededBy, bypassedByTask, bypassedByGate, now,
	)
}
