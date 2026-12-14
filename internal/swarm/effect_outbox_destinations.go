package swarm

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/adapter"
	"github.com/WillBeebe/nexum/v3/nex"
)

// --- Built-in Capability-Fenced Destinations ---

func (m *Manager) readManifestEffectRecord(tenant, effectID string) ExternalEffectRecord {
	if eo, _ := m.SwarmEffectOutbox(tenant); eo != nil {
		return eo.manifestRecord(effectID)
	}
	return ExternalEffectRecord{}
}

type idempotentReceiptDest[T any] struct {
	ns         string
	idempotent bool
	store      encryptedReceiptStore[T]
	execFn     func(adapter.EffectRef, adapter.Fence) (adapter.DestinationOutcome, T, error)
	queryFn    func(adapter.EffectRef, adapter.Fence) (adapter.DestinationOutcome, error)
}

func (d *idempotentReceiptDest[T]) Namespace() string       { return d.ns }
func (d *idempotentReceiptDest[T]) DurableIdempotent() bool { return d.idempotent }
func (d *idempotentReceiptDest[T]) Execute(_ adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	return d.store.executeIdempotent(ref, func() (adapter.DestinationOutcome, T, error) { return d.execFn(ref, fence) })
}
func (d *idempotentReceiptDest[T]) Query(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	if out, err := d.store.queryOutcome(ref); err != nil || out == adapter.OutcomeConfirmed || d.queryFn == nil {
		return out, err
	}
	return d.queryFn(ref, fence)
}

type blackboardEffectDestination struct{ mgr *Manager }

type blackboardEffectPayload struct {
	Kind         string   `json:"kind,omitempty"`
	Domain       string   `json:"domain,omitempty"`
	Title        string   `json:"title,omitempty"`
	Body         string   `json:"body,omitempty"`
	Files        []string `json:"files,omitempty"`
	Status       string   `json:"status,omitempty"`
	SupersedesID string   `json:"supersedes_id,omitempty"`
	EvidenceRef  string   `json:"evidence_ref,omitempty"`
	Author       string   `json:"author,omitempty"`
}

func (d *blackboardEffectDestination) Namespace() string       { return EffectNamespaceBlackboard }
func (d *blackboardEffectDestination) DurableIdempotent() bool { return true }
func (d *blackboardEffectDestination) Execute(_ adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	ls, err := d.mgr.getLiveShallow(ref.Tenant)
	if err != nil {
		return adapter.OutcomeNotDispatched, err
	}
	bb, err := ls.getOrInitBlackboard()
	if err != nil {
		return adapter.OutcomeNotDispatched, err
	}
	entryID := "eff-bb-" + shortDigest(ref.Digest, 24)
	if _, exists := bb.GetByID(entryID); exists {
		return adapter.OutcomeConfirmed, nil
	}
	var p blackboardEffectPayload
	rec := d.mgr.readManifestEffectRecord(ref.Tenant, ref.EffectID)
	if len(rec.Payload) > 0 {
		_ = json.Unmarshal(rec.Payload, &p)
	}
	kind := cmp.Or(strings.ToLower(strings.TrimSpace(p.Kind)), BlackboardKindFinding)
	if err := ValidateBlackboardKind(kind); err != nil {
		return adapter.OutcomeNotDispatched, fmt.Errorf("%w: %v", adapter.ErrEffectRejected, err)
	}
	status := cmp.Or(strings.ToLower(strings.TrimSpace(p.Status)), BlackboardStatusOpen)
	if err := ValidateBlackboardStatus(status); err != nil {
		return adapter.OutcomeNotDispatched, fmt.Errorf("%w: %v", adapter.ErrEffectRejected, err)
	}
	_, err = bb.Put(BlackboardEntry{
		SwarmID: ref.Tenant, ID: entryID, Kind: kind, Domain: cmp.Or(strings.TrimSpace(p.Domain), "external_effect"), Files: p.Files,
		Title:  cmp.Or(strings.TrimSpace(p.Title), "External effect "+ref.EffectID),
		Body:   cmp.Or(p.Body, fmt.Sprintf("Confirmed fenced effect %s (agreement=%s, digest=%s, fence_gen=%d)", ref.EffectID, ref.AgreementID, shortDigest(ref.Digest, 16), fence.Generation)),
		Status: status, SupersedesID: strings.TrimSpace(p.SupersedesID), EvidenceRef: cmp.Or(strings.TrimSpace(p.EvidenceRef), ref.Digest),
		Author: cmp.Or(strings.TrimSpace(cmp.Or(p.Author, rec.RequestedBy)), RoleCoordinator), CreatedAt: time.Now().UTC(),
	})
	if err != nil && !errors.Is(err, ErrDuplicateBlackboardID) {
		return adapter.OutcomeNotDispatched, err
	}
	return adapter.OutcomeConfirmed, nil
}
func (d *blackboardEffectDestination) Query(ref adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
	ls, err := d.mgr.getLiveShallow(ref.Tenant)
	if err != nil {
		return adapter.OutcomeUnknown, err
	}
	bb, err := ls.getOrInitBlackboard()
	if err != nil {
		return adapter.OutcomeUnknown, err
	}
	if _, exists := bb.GetByID("eff-bb-" + shortDigest(ref.Digest, 24)); exists {
		return adapter.OutcomeConfirmed, nil
	}
	return adapter.OutcomeNotDispatched, nil
}

type accordActuationReceipt struct {
	EffectID, AccordID, Head, WinningOptionID, WinningCommitment, Digest string
	FenceGeneration                                                      uint64
	ConfirmedAt                                                          time.Time
}

func newAccordActuationDestination(m *Manager) adapter.EffectDestination {
	return &idempotentReceiptDest[accordActuationReceipt]{
		ns: EffectNamespaceAccordActuation, idempotent: true,
		store: encryptedReceiptStore[accordActuationReceipt]{mgr: m, filename: "accord_actuations.enc", aadPrefix: "nectere/accord-actuations/v1:"},
		execFn: func(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, accordActuationReceipt, error) {
			act := AccordBindingActuation{EffectID: ref.EffectID, SwarmID: ref.Tenant, AccordID: ref.AgreementID, Digest: ref.Digest, FenceGeneration: fence.Generation}
			if rec := m.readManifestEffectRecord(ref.Tenant, ref.EffectID); rec.EffectID != "" {
				act.GateID, act.AccordID = rec.AccordGateID, cmp.Or(rec.AccordID, ref.AgreementID)
				act.Head, act.WinningOptionID, act.WinningCommitment = rec.AccordHead, rec.WinningOptionID, rec.WinningCommitment
				if len(rec.Payload) > 0 {
					var p struct {
						GateID, AccordID, Head, WinningOptionID, WinningCommitment string
						Binding                                                    *nex.OptionBinding `json:"binding"`
					}
					if json.Unmarshal(rec.Payload, &p) == nil {
						act.GateID, act.AccordID = cmp.Or(act.GateID, p.GateID), cmp.Or(act.AccordID, p.AccordID)
						act.Head, act.WinningOptionID, act.WinningCommitment = cmp.Or(act.Head, p.Head), cmp.Or(act.WinningOptionID, p.WinningOptionID), cmp.Or(act.WinningCommitment, p.WinningCommitment)
						act.Binding = p.Binding
					}
				}
			}
			var fn AccordActuationHandler
			m.withEffectsState(func(s *effectManagerState) {
				if fn = s.inFlightActFns[ref.EffectID]; fn == nil {
					fn = s.accordActHandler
				}
			})
			if fn != nil {
				if err := fn(context.Background(), act); err != nil {
					if errors.Is(err, adapter.ErrEffectRejected) {
						return adapter.OutcomeNotDispatched, accordActuationReceipt{}, err
					}
					return adapter.OutcomeUnknown, accordActuationReceipt{}, err
				}
			}
			return adapter.OutcomeConfirmed, accordActuationReceipt{
				EffectID: ref.EffectID, AccordID: act.AccordID, Head: act.Head, WinningOptionID: act.WinningOptionID,
				WinningCommitment: act.WinningCommitment, Digest: ref.Digest, FenceGeneration: fence.Generation, ConfirmedAt: time.Now().UTC(),
			}, nil
		},
	}
}

type comlinkDispatchReceipt struct {
	EffectID        string    `json:"effect_id"`
	Digest          string    `json:"digest"`
	FenceGeneration uint64    `json:"fence_generation"`
	ConfirmedAt     time.Time `json:"confirmed_at"`
}

type comlinkDispatchPayload struct {
	Op             string           `json:"op,omitempty"`
	Peer           string           `json:"peer,omitempty"`
	ParentSwarmID  string           `json:"parent_swarm_id,omitempty"`
	ParentTaskName string           `json:"parent_task_name,omitempty"`
	ChildSwarmID   string           `json:"child_swarm_id,omitempty"`
	MemberName     string           `json:"member_name,omitempty"`
	GateID         string           `json:"gate_id,omitempty"`
	Reason         string           `json:"reason,omitempty"`
	Entry          *BlackboardEntry `json:"entry,omitempty"`
	VotePayload    json.RawMessage  `json:"vote_payload,omitempty"`
}

func newComlinkDispatchDestination(m *Manager) adapter.EffectDestination {
	return &idempotentReceiptDest[comlinkDispatchReceipt]{
		ns: EffectNamespaceComlinkDispatch, idempotent: false,
		store: encryptedReceiptStore[comlinkDispatchReceipt]{mgr: m, filename: "comlink_dispatches.enc", aadPrefix: "nectere/comlink-dispatches/v1:"},
		execFn: func(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, comlinkDispatchReceipt, error) {
			recOut := comlinkDispatchReceipt{EffectID: ref.EffectID, Digest: ref.Digest, FenceGeneration: fence.Generation, ConfirmedAt: time.Now().UTC()}
			payloadRaw := slices.Clone(m.readManifestEffectRecord(ref.Tenant, ref.EffectID).Payload)
			var handler ComlinkEffectHandler
			m.withEffectsState(func(s *effectManagerState) { handler = s.comlinkHandler })
			if handler != nil {
				out, err := handler.ExecuteComlinkEffect(context.Background(), ref.Tenant, payloadRaw, ref, fence)
				return out, recOut, err
			}
			var p comlinkDispatchPayload
			if len(payloadRaw) > 0 && json.Unmarshal(payloadRaw, &p) != nil {
				return adapter.OutcomeNotDispatched, recOut, fmt.Errorf("%w: invalid comlink_dispatch payload", adapter.ErrEffectRejected)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			var dispErr error
			switch strings.ToLower(strings.TrimSpace(p.Op)) {
			case "promote_blackboard":
				if p.Entry == nil {
					return adapter.OutcomeNotDispatched, recOut, fmt.Errorf("%w: promote_blackboard requires entry", adapter.ErrEffectRejected)
				}
				dispErr = m.PromoteBlackboardToRemoteParent(ctx, p.Peer, cmp.Or(p.ParentSwarmID, ref.Tenant), *p.Entry)
			case "prune_child_swarm":
				dispErr = m.PruneRemoteChildSwarm(ctx, p.Peer, cmp.Or(p.ParentSwarmID, ref.Tenant), p.ChildSwarmID, p.Reason)
			case "return_child_rollup":
				dispErr = m.ReturnRemoteChildRollup(ctx, p.Peer, cmp.Or(p.ParentSwarmID, ref.Tenant), p.ParentTaskName, p.ChildSwarmID)
			case "request_accord_vote":
				var vp any
				if len(p.VotePayload) > 0 {
					vp = p.VotePayload
				}
				dispErr = m.RequestRemoteAccordVote(ctx, p.Peer, ref.Tenant, p.MemberName, p.GateID, vp)
			default:
				if m.getFederationRawDispatcher() == nil {
					return adapter.OutcomeNotDispatched, recOut, ErrRemoteParentUnsupported
				}
				return adapter.OutcomeNotDispatched, recOut, fmt.Errorf("%w: unsupported comlink_dispatch op %q", adapter.ErrEffectRejected, p.Op)
			}
			if dispErr != nil {
				if errors.Is(dispErr, ErrRemoteParentUnsupported) {
					return adapter.OutcomeNotDispatched, recOut, dispErr
				}
				return adapter.OutcomeUnknown, recOut, dispErr
			}
			return adapter.OutcomeConfirmed, recOut, nil
		},
		queryFn: func(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			var handler ComlinkEffectHandler
			m.withEffectsState(func(s *effectManagerState) { handler = s.comlinkHandler })
			if handler != nil {
				return handler.QueryComlinkEffect(context.Background(), ref.Tenant, ref, fence)
			}
			return adapter.OutcomeUnknown, nil
		},
	}
}
