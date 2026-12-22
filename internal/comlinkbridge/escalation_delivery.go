package comlinkbridge

import (
	"context"
	"log"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type revisionAttentionAPI interface {
	ResolveAttentionDecision(context.Context, string, string, swarm.AttentionDecision) error
	EscalationPending(swarm.EscalationEvent) bool
}

// One bridge has one owner destination. A swarm-local event ID alone is
// ambiguous when several workspaces ask a question on the same call.
type escalationKey struct{ swarmID, eventID string }

func keyForEscalation(ev swarm.EscalationEvent) escalationKey {
	return escalationKey{ev.SwarmID, ev.EventID}
}

func (b *EscalationBridge) lookupLocked(swarmID, id string) *pendingEscalation {
	if swarmID != "" {
		return b.pending[escalationKey{swarmID, id}]
	}
	var match *pendingEscalation
	for key, pe := range b.pending {
		if key.eventID == id {
			if match != nil {
				return nil
			}
			match = pe
		}
	}
	return match
}

func (b *EscalationBridge) current(ev swarm.EscalationEvent) bool {
	if m, ok := b.swarms.(revisionAttentionAPI); ok {
		return m.EscalationPending(ev)
	}
	return true
}

func (b *EscalationBridge) NotifyEscalation(ev swarm.EscalationEvent) {
	if b == nil || b.client == nil || b.ownerSpec == "" || !swarm.IsEscalatableAttentionKind(ev.Kind) || !b.current(ev) {
		return
	}
	key := keyForEscalation(ev)
	b.mu.Lock()
	if pe := b.pending[key]; pe != nil && pe.Event == ev {
		b.mu.Unlock()
		return
	}
	ttl := b.cardTTL
	if ttl <= 0 {
		ttl = defaultActionCardTTL
	}
	pe := &pendingEscalation{Event: ev, Nonce: generateRandomHex(16), ExpiresAt: time.Now().UTC().Add(ttl)}
	b.pending[key] = pe
	b.unsent = slices.DeleteFunc(b.unsent, func(old *pendingEscalation) bool { return keyForEscalation(old.Event) == key })
	b.mu.Unlock()
	b.routePrompt(pe)
}

// Dial once even if different pending decisions arrive concurrently. Retry
// only transport failures, with the same nonce, never a submitted answer.
func (b *EscalationBridge) routePrompt(pe *pendingEscalation) {
	key := keyForEscalation(pe.Event)
	current := b.current(pe.Event)
	b.mu.Lock()
	if b.pending[key] != pe || pe.Delivered || pe.Sending {
		b.mu.Unlock()
		return
	}
	if !current || time.Now().After(pe.ExpiresAt) {
		delete(b.pending, key)
		b.mu.Unlock()
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if call := b.activeCall; call != "" && b.answered {
		b.mu.Unlock()
		b.deliverPrompt(ctx, call, pe)
		return
	}
	if !slices.Contains(b.unsent, pe) {
		b.unsent = append(b.unsent, pe)
	}
	if b.dialing || b.activeCall != "" {
		b.mu.Unlock()
		return
	}
	b.dialing = true
	b.mu.Unlock()
	num, err := b.resolveOwnerNumber(ctx)
	var call string
	if err == nil {
		call, err = b.client.Dial(ctx, num)
	}
	b.mu.Lock()
	b.dialing = false
	if b.activeCall == "" {
		if err == nil {
			b.activeCall, b.answered = call, false
		} else {
			for _, queued := range b.unsent {
				b.retryLocked(queued)
			}
		}
	}
	b.mu.Unlock()
}

func (b *EscalationBridge) deliverPrompt(ctx context.Context, call string, pe *pendingEscalation) {
	key := keyForEscalation(pe.Event)
	current := b.current(pe.Event)
	b.mu.Lock()
	if b.pending[key] != pe || pe.Sending || pe.Delivered {
		b.mu.Unlock()
		return
	}
	if !current || time.Now().After(pe.ExpiresAt) {
		delete(b.pending, key)
		b.mu.Unlock()
		return
	}
	pe.Sending = true
	b.mu.Unlock()
	err := b.sendBlockerPrompt(ctx, call, pe)
	b.mu.Lock()
	pe.Sending = false
	if err == nil {
		pe.Delivered = true
	} else {
		b.retryLocked(pe)
	}
	b.mu.Unlock()
}

func (b *EscalationBridge) retryLocked(pe *pendingEscalation) {
	if b.pending[keyForEscalation(pe.Event)] != pe {
		return
	}
	if pe.Retries >= 3 {
		log.Printf("[comlinkbridge/escalation] delivery failed after retries, pending in dashboard")
		return
	}
	delay := time.Second << pe.Retries
	pe.Retries++
	time.AfterFunc(delay, func() {
		select {
		case <-b.client.Done():
			return
		default:
			b.routePrompt(pe)
		}
	})
}
