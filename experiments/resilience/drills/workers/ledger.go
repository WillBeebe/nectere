package workers

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

const attemptLedgerDomain = "workers.attempt-ledger.v1\x00"

// AttemptOutcome classifies the terminal state of a worker drill attempt.
type AttemptOutcome string

const (
	OutcomeSucceeded AttemptOutcome = "succeeded"
	OutcomeFailed    AttemptOutcome = "failed"
	OutcomeAborted   AttemptOutcome = "aborted"
	OutcomeFenced    AttemptOutcome = "fenced"
)

// FailureMode classifies the specific fault or failure mode observed on an attempt.
type FailureMode string

const (
	FailureNone             FailureMode = ""
	FailureCrashSIGKILL     FailureMode = "crash_sigkill"
	FailureCrashNonZeroExit FailureMode = "crash_nonzero_exit"
	FailureTimeoutHang      FailureMode = "timeout_hang"
	FailurePartialReply     FailureMode = "partial_reply"
	FailureFencedStale      FailureMode = "fenced_stale"
	FailureBudgetExceeded   FailureMode = "budget_exceeded"
	FailureProtocol         FailureMode = "protocol_error"
)

// BudgetBounds configures fail-closed attempt, latency, token, and byte bounds.
type BudgetBounds struct {
	MaxAttempts     int           `json:"max_attempts,omitempty"`
	AttemptTimeout  time.Duration `json:"attempt_timeout,omitempty"`
	MaxAbortSlack   time.Duration `json:"max_abort_slack,omitempty"`
	MaxTotalLatency time.Duration `json:"max_total_latency,omitempty"`
	MaxTokens       uint64        `json:"max_tokens,omitempty"`
	MaxBytes        uint64        `json:"max_bytes,omitempty"`
}

// Validate checks that all configured bounds are non-negative.
func (b BudgetBounds) Validate() error {
	if b.MaxAttempts < 0 || b.AttemptTimeout < 0 || b.MaxAbortSlack < 0 || b.MaxTotalLatency < 0 {
		return fmt.Errorf("%w: budget attempts and durations must be >= 0", ErrInvalidConfig)
	}
	return nil
}

// AttemptRecord is one immutable, hash-chained entry in AttemptLedger.
type AttemptRecord struct {
	Seq           uint64         `json:"seq"`
	AttemptID     string         `json:"attempt_id"`
	Generation    uint64         `json:"generation"`
	CallID        string         `json:"call_id"`
	Scope         string         `json:"scope"`
	FaultInjected string         `json:"fault_injected,omitempty"`
	ChildPID      int            `json:"child_pid"`
	StartedAt     time.Time      `json:"started_at"`
	FinishedAt    time.Time      `json:"finished_at"`
	Latency       time.Duration  `json:"latency"`
	BudgetTimeout time.Duration  `json:"budget_timeout,omitempty"`
	Outcome       AttemptOutcome `json:"outcome"`
	FailureMode   FailureMode    `json:"failure_mode,omitempty"`
	Signal        string         `json:"signal,omitempty"`
	ExitCode      int            `json:"exit_code"`
	Reaped        bool           `json:"reaped"`
	BytesSent     uint64         `json:"bytes_sent"`
	BytesRecv     uint64         `json:"bytes_recv"`
	TokensCharged uint64         `json:"tokens_charged"`
	WithinBudget  bool           `json:"within_budget"`
	ReceiptDigest string         `json:"receipt_digest,omitempty"`
	Error         string         `json:"error,omitempty"`
	PrevDigest    string         `json:"prev_digest"`
	EntryDigest   string         `json:"entry_digest"`
}

// LedgerSummary captures aggregate counts, failure classifications, resource
// consumption, reap status, and hash-chain integrity across an AttemptLedger.
type LedgerSummary struct {
	TotalAttempts   int                 `json:"total_attempts"`
	Succeeded       int                 `json:"succeeded"`
	Failed          int                 `json:"failed"`
	Aborted         int                 `json:"aborted"`
	Fenced          int                 `json:"fenced"`
	FailureCounts   map[FailureMode]int `json:"failure_counts"`
	TotalTokens     uint64              `json:"total_tokens"`
	TotalBytesSent  uint64              `json:"total_bytes_sent"`
	TotalBytesRecv  uint64              `json:"total_bytes_recv"`
	TotalLatency    time.Duration       `json:"total_latency"`
	MaxLatency      time.Duration       `json:"max_latency"`
	UnreapedCount   int                 `json:"unreaped_count"`
	AllReaped       bool                `json:"all_reaped"`
	AllWithinBudget bool                `json:"all_within_budget"`
	ChainValid      bool                `json:"chain_valid"`
}

// AttemptLedger maintains an append-only, SHA-256 hash-chained accounting ledger
// across worker drill attempts.
type AttemptLedger struct {
	bounds  BudgetBounds
	mu      sync.Mutex
	records []AttemptRecord
}

// NewAttemptLedger constructs a new AttemptLedger validated against bounds.
func NewAttemptLedger(bounds BudgetBounds) (*AttemptLedger, error) {
	if err := bounds.Validate(); err != nil {
		return nil, err
	}
	return &AttemptLedger{bounds: bounds}, nil
}

// Bounds returns a copy of the ledger's configured BudgetBounds.
func (l *AttemptLedger) Bounds() BudgetBounds {
	if l == nil {
		return BudgetBounds{}
	}
	return l.bounds
}

// Record appends rec to the hash-chained ledger, computing Latency, WithinBudget,
// Seq, PrevDigest, and EntryDigest atomically.
func (l *AttemptLedger) Record(rec AttemptRecord) AttemptRecord {
	l.mu.Lock()
	defer l.mu.Unlock()

	rec.StartedAt = rec.StartedAt.UTC()
	rec.FinishedAt = rec.FinishedAt.UTC()
	if rec.FinishedAt.Before(rec.StartedAt) {
		rec.FinishedAt = rec.StartedAt
	}
	rec.Latency = rec.FinishedAt.Sub(rec.StartedAt)
	if rec.BudgetTimeout == 0 {
		rec.BudgetTimeout = l.bounds.AttemptTimeout
	}

	var cumTokens uint64
	var cumBytes uint64
	var cumLatency time.Duration
	for _, r := range l.records {
		cumTokens += r.TokensCharged
		cumBytes += r.BytesSent + r.BytesRecv
		cumLatency += r.Latency
	}
	cumTokens += rec.TokensCharged
	cumBytes += rec.BytesSent + rec.BytesRecv
	cumLatency += rec.Latency

	within := true
	if rec.BudgetTimeout > 0 && rec.Latency > rec.BudgetTimeout+l.bounds.MaxAbortSlack {
		within = false
	}
	if l.bounds.MaxTotalLatency > 0 && cumLatency > l.bounds.MaxTotalLatency {
		within = false
	}
	if l.bounds.MaxTokens > 0 && cumTokens > l.bounds.MaxTokens {
		within = false
	}
	if l.bounds.MaxBytes > 0 && cumBytes > l.bounds.MaxBytes {
		within = false
	}
	if l.bounds.MaxAttempts > 0 && len(l.records)+1 > l.bounds.MaxAttempts {
		within = false
	}
	if rec.FailureMode == FailureBudgetExceeded {
		within = false
	}
	rec.WithinBudget = within

	prev := strings.Repeat("0", 64)
	if n := len(l.records); n > 0 {
		prev = l.records[n-1].EntryDigest
	}
	rec.Seq = uint64(len(l.records) + 1)
	rec.PrevDigest = prev
	rec.EntryDigest = RecordDigest(rec)
	l.records = append(l.records, rec)
	return rec
}

// Records returns a snapshot copy of all recorded attempts in sequence order.
func (l *AttemptLedger) Records() []AttemptRecord {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.records)
}

// Verify checks sequence numbering, PrevDigest links, and SHA-256 EntryDigest
// integrity across the entire ledger, failing closed with ErrLedgerTampered.
func (l *AttemptLedger) Verify() error {
	if l == nil {
		return ErrLedgerTampered
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return verifyRecordsLocked(l.records)
}

func verifyRecordsLocked(records []AttemptRecord) error {
	prev := strings.Repeat("0", 64)
	for i, rec := range records {
		wantSeq := uint64(i + 1)
		if rec.Seq != wantSeq {
			return fmt.Errorf("%w: seq %d != expected %d", ErrLedgerTampered, rec.Seq, wantSeq)
		}
		if rec.PrevDigest != prev {
			return fmt.Errorf("%w: seq %d prev_digest mismatch", ErrLedgerTampered, rec.Seq)
		}
		want := RecordDigest(rec)
		if rec.EntryDigest != want {
			return fmt.Errorf("%w: seq %d entry_digest mismatch", ErrLedgerTampered, rec.Seq)
		}
		prev = rec.EntryDigest
	}
	return nil
}

// Summary computes aggregate statistics and verifies chain integrity over l.
func (l *AttemptLedger) Summary() LedgerSummary {
	if l == nil {
		return LedgerSummary{}
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	sum := LedgerSummary{
		TotalAttempts:   len(l.records),
		FailureCounts:   make(map[FailureMode]int),
		AllReaped:       true,
		AllWithinBudget: true,
		ChainValid:      verifyRecordsLocked(l.records) == nil,
	}
	for _, rec := range l.records {
		switch rec.Outcome {
		case OutcomeSucceeded:
			sum.Succeeded++
		case OutcomeFailed:
			sum.Failed++
		case OutcomeAborted:
			sum.Aborted++
		case OutcomeFenced:
			sum.Fenced++
		}
		if rec.FailureMode != FailureNone {
			sum.FailureCounts[rec.FailureMode]++
		}
		sum.TotalTokens += rec.TokensCharged
		sum.TotalBytesSent += rec.BytesSent
		sum.TotalBytesRecv += rec.BytesRecv
		sum.TotalLatency += rec.Latency
		if rec.Latency > sum.MaxLatency {
			sum.MaxLatency = rec.Latency
		}
		if rec.ChildPID > 0 && !rec.Reaped {
			sum.UnreapedCount++
			sum.AllReaped = false
		}
		if !rec.WithinBudget {
			sum.AllWithinBudget = false
		}
	}
	if l.bounds.MaxTotalLatency > 0 && sum.TotalLatency > l.bounds.MaxTotalLatency {
		sum.AllWithinBudget = false
	}
	if l.bounds.MaxTokens > 0 && sum.TotalTokens > l.bounds.MaxTokens {
		sum.AllWithinBudget = false
	}
	if l.bounds.MaxBytes > 0 && (sum.TotalBytesSent+sum.TotalBytesRecv) > l.bounds.MaxBytes {
		sum.AllWithinBudget = false
	}
	if l.bounds.MaxAttempts > 0 && sum.TotalAttempts > l.bounds.MaxAttempts {
		sum.AllWithinBudget = false
	}
	return sum
}

// RecordDigest computes the domain-separated SHA-256 digest of rec
// (excluding EntryDigest itself) chained over rec.PrevDigest.
func RecordDigest(rec AttemptRecord) string {
	var buf bytes.Buffer
	buf.WriteString(attemptLedgerDomain)
	writeU64(&buf, rec.Seq)
	writeStr(&buf, rec.AttemptID)
	writeU64(&buf, rec.Generation)
	writeStr(&buf, rec.CallID)
	writeStr(&buf, rec.Scope)
	writeStr(&buf, rec.FaultInjected)
	writeU64(&buf, uint64(rec.ChildPID))
	writeStr(&buf, rec.StartedAt.UTC().Format(time.RFC3339Nano))
	writeStr(&buf, rec.FinishedAt.UTC().Format(time.RFC3339Nano))
	writeU64(&buf, uint64(rec.Latency))
	writeU64(&buf, uint64(rec.BudgetTimeout))
	writeStr(&buf, string(rec.Outcome))
	writeStr(&buf, string(rec.FailureMode))
	writeStr(&buf, rec.Signal)
	writeU64(&buf, uint64(int64(rec.ExitCode)))
	if rec.Reaped {
		buf.WriteByte(1)
	} else {
		buf.WriteByte(0)
	}
	writeU64(&buf, rec.BytesSent)
	writeU64(&buf, rec.BytesRecv)
	writeU64(&buf, rec.TokensCharged)
	if rec.WithinBudget {
		buf.WriteByte(1)
	} else {
		buf.WriteByte(0)
	}
	writeStr(&buf, rec.ReceiptDigest)
	writeStr(&buf, rec.Error)
	writeStr(&buf, rec.PrevDigest)
	sum := sha256.Sum256(buf.Bytes())
	return hex.EncodeToString(sum[:])
}

func writeU64(buf *bytes.Buffer, v uint64) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	buf.Write(b[:])
}

func writeStr(buf *bytes.Buffer, s string) {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], uint32(len(s)))
	buf.Write(b[:])
	buf.WriteString(s)
}
