// Package decision caches a versioned result independently of its effects.
// Callers serialize work on each scope and own the delivery of any effects.
// It delegates to github.com/WillBeebe/mater/decision while preserving the
// Nectere v2.0.0 runtime API and Version golden vectors.
package decision

import (
	"context"

	materdecision "github.com/WillBeebe/mater/decision"
)

// Version hashes the JSON array of ordered evidence fields. Preserve the
// variadic slice as supplied, including the distinction between nil and empty.
func Version(parts ...string) string { return materdecision.Version(parts...) }

// Store retains application-defined records and persistent attempt counters.
type Store[D any] = materdecision.Store[D]

// Request supplies application-specific inference and validation.
type Request[D any] = materdecision.Request[D]

// Cached returns an existing decision or persists a validated new one.
func Cached[D any](ctx context.Context, store Store[D], req Request[D]) (D, error) {
	return materdecision.Cached(ctx, store, req)
}
