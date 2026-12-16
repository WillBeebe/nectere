// Package dispatchtrack reconciles dispatch receipts and observations into
// bounded follow-ups. Callers supply the clock, storage and delivery policy.
package dispatchtrack

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
	"time"
)

var refPattern = regexp.MustCompile(`(?m)^DISPATCH_REF: ([a-f0-9]{64}):([0-9]+)$`)

// ID binds the ordered bytes of each field, including its decimal length.
func ID(parts ...string) string {
	h := sha256.New()
	for _, s := range parts {
		fmt.Fprintf(h, "%d:%s", len(s), s)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// ValidID reports whether s is a lowercase, hex-encoded SHA-256 digest.
func ValidID(s string) bool {
	if len(s) != 64 || s != strings.ToLower(s) {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

// Ref renders a reference to a particular attempt.
func Ref(id string, attempt int) string { return fmt.Sprintf("DISPATCH_REF: %s:%d", id, attempt) }

// References keeps the latest supported attempt for each complete reference line.
func References(s string) map[string]int {
	out := map[string]int{}
	for _, m := range refPattern.FindAllStringSubmatch(s, -1) {
		var n int
		if _, err := fmt.Sscan(m[2], &n); err == nil && n >= 0 && n <= maxRetries {
			if old, ok := out[m[1]]; !ok || n > old {
				out[m[1]] = n
			}
		}
	}
	return out
}

// Receipt records one worker's evidence for an attempt. Its caller must
// authenticate the source independently before admitting it.
type Receipt struct {
	ID       string    `json:"id"`
	Attempt  int       `json:"attempt"`
	Status   string    `json:"status"`
	Evidence string    `json:"evidence"`
	At       time.Time `json:"at"`
	Session  string    `json:"session"`
}

func (r Receipt) Filename() string { return fmt.Sprintf("%s-%d.json", r.ID, r.Attempt) }
func (r Receipt) Valid() bool {
	return ValidID(r.ID) && r.Attempt >= 0 && r.Attempt <= maxRetries &&
		(r.Status == "running" || r.Status == "done" || r.Status == "blocked") &&
		strings.TrimSpace(r.Evidence) != "" && len(r.Evidence) <= 2000 &&
		!r.At.IsZero() && r.Session != ""
}

// Matches allows up to one minute of clock skew in a worker's timestamp.
func (r Receipt) Matches(w Work, now time.Time) bool {
	return r.Valid() && r.ID == w.ID && r.Attempt == w.Attempt &&
		!r.At.Before(w.Created) && !r.At.After(now.Add(time.Minute))
}

// Work is the durable state of one dispatch across all its attempts.
type Work struct {
	WakeKey      string        `json:"wake_key"`
	ID           string        `json:"id"`
	Body         string        `json:"body"`
	Family       string        `json:"family"`
	FaultKind    string        `json:"fault_kind,omitempty"`
	FaultSubject string        `json:"fault_subject,omitempty"`
	Priority     string        `json:"priority,omitempty"`
	Status       string        `json:"status"`
	Attempt      int           `json:"attempt"`
	Created      time.Time     `json:"created"`
	Timeout      time.Duration `json:"timeout"`
	Deadline     time.Time     `json:"deadline"`
	ReceiptHash  string        `json:"receipt_hash,omitempty"`
	Evidence     string        `json:"evidence,omitempty"`
	HealthySince time.Time     `json:"healthy_since,omitempty"`
	VerifyAfter  time.Time     `json:"verify_after,omitempty"`
}

// Terminal indicates no more automatic attempts. An escalated item remains
// visible for review and can still receive completion evidence.
func (w Work) Terminal() bool {
	return w.Status == "done" || w.Status == "recovered" || w.Status == "escalated"
}
func (w Work) Dispatch() string {
	return w.Body + "\n" + Ref(w.ID, w.Attempt)
}

// Effect describes a proposed output. Callers can use ID to deduplicate delivery.
type Effect struct {
	Attempt  int
	ID       string
	Kind     string
	Body     string
	WorkID   string
	Priority string
}

// Failure captures one failed attempt.
type Failure struct {
	ID       string
	WorkID   string
	Family   string
	Reason   string
	Evidence string
	At       time.Time
}

// Proposal groups recurring failures for review.
type Proposal struct {
	ID              string    `json:"id"`
	Family          string    `json:"family"`
	Body            string    `json:"body"`
	Evidence        string    `json:"evidence"`
	Created         time.Time `json:"created"`
	EnhanceAfter    time.Time `json:"enhance_after"`
	EnhanceAttempts int       `json:"enhance_attempts"`
	Enhanced        bool      `json:"enhanced"`
}

// Snapshot is a bounded review view of open work and recent proposals.
type Snapshot struct {
	Open      []Work     `json:"open"`
	Proposals []Proposal `json:"proposals"`
}
