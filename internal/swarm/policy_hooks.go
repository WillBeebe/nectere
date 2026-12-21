package swarm

import (
	"context"

	"github.com/WillBeebe/nectere/v2/internal/codevents"
)

// SetPostRetrainHook registers (or clears when fn == nil) a callback invoked
// off-lock after a scheduled wake finishes retraining the contextual bandit.
func (m *Manager) SetPostRetrainHook(fn func(context.Context, string)) {
	if m == nil {
		return
	}
	if fn == nil {
		m.onPostRetrain.Store(nil)
		return
	}
	m.onPostRetrain.Store(&fn)
}

func (m *Manager) runPostRetrainHook(ctx context.Context, reason string) {
	if m == nil {
		return
	}
	if fn := m.onPostRetrain.Load(); fn != nil && *fn != nil {
		(*fn)(ctx, reason)
	}
}

// SetCodifiableSink attaches (or clears when s == nil) the non-blocking
// signed codifiable event sink used for KV-cache and taper trial observations.
func (m *Manager) SetCodifiableSink(s *codevents.Sink) {
	if m == nil {
		return
	}
	m.codifiableSink.Store(s)
}

// EmitCodifiableEvent enqueues r without blocking the caller.
func (m *Manager) EmitCodifiableEvent(r codevents.Record) {
	if m == nil {
		return
	}
	if s := m.codifiableSink.Load(); s != nil {
		s.Enqueue(r)
	}
}
