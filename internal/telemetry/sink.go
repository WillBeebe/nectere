package telemetry

import (
	"slices"
	"time"
)

const maxExtraEntries = 16

type Event struct {
	Timestamp  time.Time         `json:"ts"`
	Component  string            `json:"component"`
	Action     string            `json:"action"`
	Outcome    string            `json:"outcome,omitempty"`
	DurationMs int64             `json:"duration_ms,omitempty"`
	Bytes      int64             `json:"bytes,omitempty"`
	Extra      map[string]string `json:"extra,omitempty"`
}

type Sink interface{ Emit(ev Event) }
type NopSink struct{}

func (NopSink) Emit(Event) {}

func SanitizeExtra(in map[string]string) map[string]string {
	norm := make(map[string]string, len(in))
	for k, v := range in {
		if sk, ok := SanitizeToken(k); ok {
			if _, exists := norm[sk]; !exists || k == sk {
				norm[sk] = v
			}
		}
	}
	if len(norm) == 0 {
		return nil
	}
	keys := make([]string, 0, len(norm))
	for k := range norm {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	keys = keys[:min(len(keys), maxExtraEntries)]
	out := make(map[string]string, len(keys))
	for _, k := range keys {
		out[k] = SanitizeOrOther(norm[k])
	}
	return out
}
