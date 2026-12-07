package telemetry

import (
	"slices"
	"time"
)

const maxExtraEntries = 16

// Event represents a Phase 2 closed-vocabulary telemetry event ready for
// downstream analytics export or local JSONL emission.
type Event struct {
	Timestamp  time.Time         `json:"ts"`
	Component  string            `json:"component"`
	Action     string            `json:"action"`
	Outcome    string            `json:"outcome,omitempty"`
	DurationMs int64             `json:"duration_ms,omitempty"`
	Bytes      int64             `json:"bytes,omitempty"`
	Extra      map[string]string `json:"extra,omitempty"`
}

// Sink receives sanitized Phase 2 telemetry events.
type Sink interface {
	Emit(ev Event)
}

// NopSink is a zero-overhead Sink that discards all events.
type NopSink struct{}

// Emit discards the event.
func (NopSink) Emit(Event) {}

// SanitizeExtra returns a bounded, deterministic, PII-free copy of extra attributes.
// Keys that fail SanitizeToken are dropped; values that fail are replaced
// with "other". Returns nil if no valid entries remain.
func SanitizeExtra(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	keys := make([]string, 0, len(in))
	for k := range in {
		if sk, ok := SanitizeToken(k); ok {
			keys = append(keys, sk)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	if len(keys) > maxExtraEntries {
		keys = keys[:maxExtraEntries]
	}
	out := make(map[string]string, len(keys))
	for _, sk := range keys {
		if v, ok := in[sk]; ok {
			out[sk] = SanitizeOrOther(v)
			continue
		}
		// Fallback when raw key had leading/trailing whitespace before trimming.
		for rawK, rawV := range in {
			if tok, ok := SanitizeToken(rawK); ok && tok == sk {
				out[sk] = SanitizeOrOther(rawV)
				break
			}
		}
	}
	return out
}
