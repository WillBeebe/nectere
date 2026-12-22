// Package activity schedules serialized passes over durable work. A wake is
// a hint to read the host store, never the evidence or authority to act.
// It delegates to github.com/WillBeebe/mater/activity while preserving the
// Nectere v2.0.0 runtime API.
package activity

import materactivity "github.com/WillBeebe/mater/activity"

// Cause distinguishes prompt handling from periodic reconciliation.
type Cause = materactivity.Cause

const (
	Changed   = materactivity.Changed
	Reconcile = materactivity.Reconcile
)

// Loop allows a single active consumer. Create it with New. Do not copy it.
type Loop = materactivity.Loop

// New returns a new serialized activity Loop backed by Mater.
func New() *Loop { return materactivity.New() }
