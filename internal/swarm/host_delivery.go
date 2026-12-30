package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

const hostWakeKind = "host_wake_v1"

// Keep the original bytes and recipient for idempotent host retries. A successful
// RPC confirms message acceptance. Task completion requires its own commitment.
type hostWakePayload struct {
	Message           lsclient.SendMessageParams
	Observation       swarmruntime.WakeObservation
	Enrollment        time.Time
	PolicySHA         string `json:"policy_sha256,omitempty"`
	MemberModelEnum   string `json:"member_model_enum,omitempty"`
	MemberModelSHA256 string `json:"member_model_sha256,omitempty"`
}

func (m *Manager) journalHostWake(ctx context.Context, o swarmruntime.WakeObservation, msg lsclient.SendMessageParams) error {
	ls, err := m.getLive(o.SwarmID)
	if err != nil {
		return err
	}
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	mem := ls.aggregate.Member(o.MemberName)
	if ls.aggregate.Status() != SwarmStatusActive || mem == nil || mem.State == MemberStateKilled ||
		mem.ConversationID != o.ConversationID || strings.TrimSpace(msg.CascadeID) != strings.TrimSpace(o.ConversationID) {
		ls.mu.RUnlock()
		return errors.New("host wake enrollment changed")
	}
	if eligErr := m.checkWakeObservationEligibilityLocked(ls, o, msg, ""); eligErr != nil {
		ls.mu.RUnlock()
		return eligErr
	}
	policySHA := modelguide.EligibilityPolicySHA()
	memberModelEnum := mem.ModelEnum
	memberModelSHA := claimModelSHA256(mem)
	enrolled := mem.CreatedAt
	o.Enrollment = enrolled
	rootID := ls.swarmID
	if ls.aggregate.Lineage() != nil && ls.aggregate.Lineage().RootSwarmID != "" {
		rootID = ls.aggregate.Lineage().RootSwarmID
	}
	ls.mu.RUnlock()
	j := m.operationJournal
	id := hostWakeKind + "/" + msg.ClientMessageID + "/" + enrolled.UTC().Format(time.RFC3339Nano)
	rec, err := j.Get(o.SwarmID, id)
	if errors.Is(err, os.ErrNotExist) {
		payload, err := json.Marshal(hostWakePayload{
			Message: msg, Observation: o, Enrollment: enrolled,
			PolicySHA: policySHA, MemberModelEnum: memberModelEnum, MemberModelSHA256: memberModelSHA,
		})
		if err != nil {
			return err
		}
		hash, err := j.PutPayload(o.SwarmID, payload)
		if err != nil {
			return err
		}
		rec, err = j.Begin(state.OperationRecord{FormatVersion: state.OperationFormatVersion, OperationID: id, Revision: 1, Kind: hostWakeKind, Phase: state.OperationIntended, Actor: o.MemberName, FenceOwner: o.ConversationID, RootSwarmID: rootID, SwarmID: o.SwarmID, ExpectedGeneration: o.Seq, PayloadHash: hash, CreatedAt: enrolled, UpdatedAt: time.Now().UTC()})
		if err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	_, err = m.sendRecordedHostWake(ctx, rec)
	return err
}

func (m *Manager) sendRecordedHostWake(ctx context.Context, rec state.OperationRecord) (swarmruntime.WakeObservation, error) {
	var p hostWakePayload
	j := m.operationJournal
	raw, err := j.ReadPayload(rec.SwarmID, rec.PayloadHash)
	if err != nil {
		return p.Observation, err
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return p.Observation, err
	}
	o := p.Observation
	if o.ConversationID != rec.FenceOwner || o.Seq != rec.ExpectedGeneration || o.SwarmID != rec.SwarmID || o.MemberName != rec.Actor || p.Message.CascadeID != o.ConversationID || p.Message.ClientMessageID == "" {
		return o, errors.New("host wake record does not match its original recipient")
	}
	if rec.Phase == state.OperationQuarantined {
		return o, errors.New("host wake quarantined")
	}
	ls, err := m.getLiveShallow(rec.SwarmID)
	if err != nil {
		return o, err
	}
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	mem := ls.aggregate.Member(rec.Actor)
	valid := ls.aggregate.Status() == SwarmStatusActive && mem != nil && mem.State != MemberStateKilled && p.Enrollment.Equal(mem.CreatedAt) && mem.ConversationID == o.ConversationID
	read := valid && o.Seq != 0 && o.DeliveryKey == "" && mem.LastReadSeq >= o.Seq
	var eligErr error
	if valid && rec.Phase != state.OperationConfirmed && !read {
		curPolicySHA := modelguide.EligibilityPolicySHA()
		switch {
		case curPolicySHA == "" || modelguide.Err() != nil || modelguide.Active() == nil:
			eligErr = errors.New("host wake model eligibility policy unavailable")
		case strings.TrimSpace(p.PolicySHA) == "" || p.PolicySHA != curPolicySHA:
			eligErr = fmt.Errorf("host wake eligibility policy_sha256 mismatch (got %q, want %q)", p.PolicySHA, curPolicySHA)
		case mem.Transport != TransportExec && p.MemberModelEnum != "" && !strings.EqualFold(p.MemberModelEnum, mem.ModelEnum):
			eligErr = fmt.Errorf("host wake member @%s model changed (%q -> %q)", mem.Name, p.MemberModelEnum, mem.ModelEnum)
		case mem.Transport != TransportExec && p.MemberModelSHA256 != "" && p.MemberModelSHA256 != claimModelSHA256(mem):
			eligErr = fmt.Errorf("host wake member @%s model fingerprint changed", mem.Name)
		default:
			eligErr = m.checkWakeObservationEligibilityLocked(ls, o, p.Message, p.PolicySHA)
		}
	}
	ls.mu.RUnlock()
	if !valid {
		return o, errors.New("host wake enrollment expired")
	}
	if rec.Phase == state.OperationConfirmed {
		return o, nil
	}
	advance := func(phase string) error {
		rec.Revision++
		rec.Phase = phase
		rec.UpdatedAt = maxTime(time.Now().UTC(), rec.UpdatedAt)
		_, err := j.Advance(rec, rec.Revision-1)
		return err
	}
	if eligErr != nil {
		rec.Reason = eligErr.Error()
		return o, errors.Join(eligErr, advance(state.OperationQuarantined))
	}
	if rec.Phase == state.OperationIntended {
		if err := advance(state.OperationDispatching); err != nil {
			return o, err
		}
	}
	outcome := "accepted"
	if read {
		outcome = "read"
	} else {
		if err := m.hostRuntime.SendUserCascadeMessage(ctx, p.Message); err != nil {
			rec.Reason = err.Error()
			return o, errors.Join(err, advance(state.OperationUnknown))
		}
	}
	receipt, err := json.Marshal(struct{ MessageID, Outcome string }{p.Message.ClientMessageID, outcome})
	if err != nil {
		return o, err
	}
	rec.Reason = ""
	rec.CompletedStages = []string{outcome}
	rec.LastVerifiedReceipt, rec.ReceiptHash = receipt, state.OperationDigest(receipt)
	return o, advance(state.OperationConfirmed)
}

// At restart the host can safely accept the original clientMessageId again.
// Restore the observation too if an earlier acknowledgement preceded a crash.
func (m *Manager) resumeHostWakes(ctx context.Context) error {
	if m.operationJournal == nil || m.ls == nil {
		return nil
	}
	var errs []error
	for _, summary := range m.ListSwarmSummaries() {
		if summary.Status != SwarmStatusActive {
			continue
		}
		records, err := m.operationJournal.List(summary.SwarmID)
		if err != nil {
			return err
		}
		for _, rec := range records {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if rec.Kind != hostWakeKind || rec.Phase == state.OperationQuarantined {
				continue
			}
			if ls, err := m.getLiveShallow(rec.SwarmID); err == nil {
				m.refreshChildEligibilitySnapshot(ls)
				ls.mu.RLock()
				mem := ls.aggregate.Member(rec.Actor)
				skip := mem == nil || mem.State == MemberStateKilled || mem.ConversationID != rec.FenceOwner || (rec.Phase == state.OperationConfirmed && mem.LastWokenSeq >= rec.ExpectedGeneration)
				ls.mu.RUnlock()
				if skip {
					continue
				}
			}
			deadline, cancel := context.WithTimeout(ctx, 20*time.Second)
			o, err := m.sendRecordedHostWake(deadline, rec)
			cancel()
			if err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", rec.OperationID, err))
				continue
			}
			m.onWakeObservation(o)
		}
	}
	return errors.Join(errs...)
}
