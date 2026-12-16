package dispatchtrack

import (
	"encoding/json"
	"fmt"
	"time"
)

const (
	CompletionDeadline = 16 * time.Hour
	RecoveryGrace      = 20 * time.Minute
	RecoverySpacing    = 10 * time.Minute
	maxRetries         = 2
)

// Request contains the initial dispatch and any fault it is expected to clear.
type Request struct {
	Seat, WakeKey, Body, Family, Priority, RequiredReceiptID string
	FaultKind, FaultSubject                                  string
	Timeout                                                  time.Duration
}

// NewWork starts attempt zero. A valid caller-supplied receipt ID takes
// precedence over the default ID derived from the seat and wake key.
func NewWork(req Request, now time.Time) Work {
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = CompletionDeadline
	}
	if req.Priority == "now" && timeout > 4*time.Hour {
		timeout = 4 * time.Hour
	}
	id := req.RequiredReceiptID
	if !ValidID(id) {
		id = ID(req.Seat, req.WakeKey)
	}
	return Work{
		ID: id, WakeKey: req.WakeKey, Body: req.Body, Family: req.Family,
		FaultKind: req.FaultKind, FaultSubject: req.FaultSubject,
		Priority: req.Priority, Status: "pending", Created: now,
		Timeout: timeout, Deadline: now.Add(timeout),
	}
}

// Observation reports the health of one specific subject in the current pass.
type Observation struct {
	Kind, Subject, Severity string
}

// Advance applies one pass of evidence. A missing or mismatched receipt
// leaves deadline and recovery checks active. Callers should persist the
// returned state, effects and failure together before delivery.
func Advance(w Work, r *Receipt, obs []Observation, now time.Time) (Work, []Effect, *Failure) {
	if w.Status == "done" || w.Status == "recovered" {
		return w, nil, nil
	}
	reason := ""
	if r != nil && r.Matches(w, now) {
		raw, err := json.Marshal(r)
		if hash := ID(string(raw)); err == nil && hash != w.ReceiptHash {
			w.ReceiptHash = hash
			w.Evidence = r.Evidence
			switch r.Status {
			case "running":
				if w.Status == "pending" {
					w.Status = "running"
				}
			case "done":
				if w.FaultKind == "" {
					w.Status = "done"
					return w, nil, nil
				}
				w.Status = "verifying"
				w.VerifyAfter = now.Add(RecoveryGrace)
			case "blocked":
				reason = "blocked"
			}
		}
	}
	if w.FaultKind != "" {
		observed, healthy := false, false
		for _, o := range obs {
			if o.Kind == w.FaultKind && o.Subject == w.FaultSubject {
				observed = true
				healthy = o.Severity == "info"
				break
			}
		}
		if healthy {
			if w.HealthySince.IsZero() {
				w.HealthySince = now
			}
			if !now.Before(w.HealthySince.Add(RecoverySpacing)) {
				w.Status = "recovered"
				w.Evidence = "Two fresh healthy observations: " + w.FaultKind + " " + w.FaultSubject
				return w, nil, nil
			}
			// Give a first healthy observation time to stabilize before retrying.
			if reason == "" {
				return w, nil, nil
			}
		} else {
			w.HealthySince = time.Time{}
		}
		if w.Status == "verifying" && !now.Before(w.VerifyAfter) {
			if observed {
				reason = "recovery_failed"
			} else {
				reason = "recovery_unobserved"
			}
		}
	}
	if w.Status == "escalated" {
		return w, nil, nil
	}
	if reason == "" && w.Status != "verifying" && !now.Before(w.Deadline) {
		reason = "completion_timeout"
	}
	if reason == "" {
		return w, nil, nil
	}
	return fail(w, reason, now)
}

func fail(w Work, reason string, now time.Time) (Work, []Effect, *Failure) {
	failure := &Failure{
		ID: ID(w.ID, fmt.Sprint(w.Attempt)), WorkID: w.ID,
		Family: w.Family + ":" + reason, Reason: reason, Evidence: w.Evidence, At: now,
	}
	if failure.Evidence == "" {
		failure.Evidence = "No completion receipt before deadline " + w.Deadline.Format(time.RFC3339)
	}
	e := Effect{Kind: "dispatch", WorkID: w.ID}
	if w.Attempt >= maxRetries {
		w.Status = "escalated"
		e.ID = ID(w.ID, "escalated")
		e.Body = fmt.Sprintf("REVIEW REQUIRED: dispatch %s exhausted two retries (%s). Evidence: %s. Stop automatic retries; review the blocker and decide the next bounded action. Original work: %s", w.ID, reason, failure.Evidence, w.Body)
	} else {
		w.Attempt++
		w.Status = "pending"
		after := w.Timeout
		if after <= 0 {
			after = CompletionDeadline
		}
		w.Deadline = now.Add(after)
		w.ReceiptHash = ""
		w.VerifyAfter = time.Time{}
		w.HealthySince = time.Time{}
		e.ID = ID(w.ID, fmt.Sprint(w.Attempt), "retry")
		e.Priority = w.Priority
		e.Body = fmt.Sprintf("Follow-up %d/2: %s. Previous evidence: %s. Verify current state before repeating any action.\n%s", w.Attempt, reason, failure.Evidence, w.Dispatch())
	}
	e.Attempt = w.Attempt
	return w, []Effect{e}, failure
}
