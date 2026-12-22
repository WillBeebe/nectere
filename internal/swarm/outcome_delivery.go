package swarm

import (
	"fmt"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/views/progress"
	"github.com/WillBeebe/nexum/v3/adapter"
	"github.com/WillBeebe/nexum/v3/nex"
)

// OutcomeForCaller deliberately avoids ListExternalEffects. That API opens
// durable storage and reconciles adapter state. A status read may only look
// at the existing cache, without permission to refresh, retry or execute it.
func (m *Manager) OutcomeForCaller(s *SwarmSnapshot, stats EffectiveTaskStats, callerConvID string) Outcome {
	if m == nil || m.effects == nil || s == nil || callerConvID == "" || callerConvID != s.CoordinatorConvID {
		return outcomeProof(s, BuildOutcome(s, stats), false)
	}
	m.effects.mu.Lock()
	box := m.effects.outboxes[s.SwarmID]
	m.effects.mu.Unlock()
	return outcomeProof(s, buildOutcome(s, stats, recentDeliveries(box, s.SwarmID)), true)
}

// A target may be an internal URL. Render an opaque identifier alongside the
// destination class, never the payload, path, credentials or peer address.
// The projection matches these recent observations with the hashed checklist.
func recentDeliveries(box *SwarmEffectOutbox, swarmID string) []progress.OutcomeDelivery {
	if box == nil {
		return nil
	}
	box.mu.Lock()
	defer box.mu.Unlock()
	if box.closed || box.swarmID != swarmID {
		return nil
	}
	order := box.manifest.Order
	var records []progress.OutcomeDelivery
	for i := len(order) - 1; i >= max(0, len(order)-64); i-- {
		rec, ok := box.manifest.Effects[order[i]]
		if !ok || rec.EffectID != order[i] || rec.SwarmID != swarmID || rec.DryRun {
			continue
		}
		switch rec.Namespace {
		case EffectNamespaceRelease, EffectNamespaceGitPush, EffectNamespaceWebhook, EffectNamespaceCI:
		default:
			continue
		}
		item := progress.OutcomeDelivery{
			Namespace:  rec.Namespace,
			Target:     rec.Namespace,
			State:      "unknown",
			AttemptRef: nex.Hash(rec.EffectID),
		}
		if rec.Target != "" {
			item.TargetRef = deliveryTargetDigest(rec.Target)
			item.Target = fmt.Sprintf("%s · %.10s", rec.Namespace, item.TargetRef)
		}
		if !rec.UpdatedAt.IsZero() {
			item.ObservedAt = rec.UpdatedAt.UTC().Format(time.RFC3339Nano)
		}
		if len(rec.PayloadSHA256) == 64 && isHex64(rec.PayloadSHA256) {
			item.InputRef = rec.PayloadSHA256
		}
		switch rec.Phase {
		case adapter.EffectPhaseIntended:
			item.State = "planned"
		case adapter.EffectPhaseDispatching:
			item.State = "attempted"
		case adapter.EffectPhaseQuarantined:
			item.State = "quarantined"
		case adapter.EffectPhaseConfirmed:
			if rec.Confirmed && !rec.Reconcile && rec.Digest != "" && rec.ConfirmEvidence != "" && rec.ReceiptHash == lifecycle.ComputeExternalEffectReceiptHash(rec) {
				item.State = "observed"
				item.Ref = rec.ReceiptHash
			}
		}
		records = append(records, item)
	}
	return records
}
