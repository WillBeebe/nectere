package continuity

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

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	ledgerDigestDomain = "continuity.gen-ledger.v1\x00"
	ledgerSignDomain   = "nectere/resilience/continuity/ledger/v1"
)

// Tier identifies an architectural tier subject to generational replacement.
type Tier string

const (
	TierWorker             Tier = "worker"
	TierNectereCoordinator Tier = "nectere_coordinator"
	TierMemoriaCoordinator Tier = "memoria_coordinator"
	TierReplica            Tier = "replica"
)

// AllTiers returns the four continuity tiers in canonical order.
func AllTiers() []Tier {
	return []Tier{
		TierWorker,
		TierNectereCoordinator,
		TierMemoriaCoordinator,
		TierReplica,
	}
}

// Valid reports whether t is a known continuity tier.
func (t Tier) Valid() bool {
	switch t {
	case TierWorker, TierNectereCoordinator, TierMemoriaCoordinator, TierReplica:
		return true
	default:
		return false
	}
}

// InstanceState tracks the immutable lifecycle progression of a tier instance.
type InstanceState string

const (
	StateActive   InstanceState = "active"
	StateDraining InstanceState = "draining"
	StateRetired  InstanceState = "retired"
)

// Valid reports whether s is a valid instance lifecycle state.
func (s InstanceState) Valid() bool {
	switch s {
	case StateActive, StateDraining, StateRetired:
		return true
	default:
		return false
	}
}

// LedgerEventKind identifies each recorded continuity or lifecycle transition.
type LedgerEventKind string

const (
	EventInstanceRegistered LedgerEventKind = "instance_registered"
	EventInstanceDraining   LedgerEventKind = "instance_draining"
	EventInstanceRetired    LedgerEventKind = "instance_retired"
	EventWriteSuspended     LedgerEventKind = "write_suspended"
	EventWriteResumed       LedgerEventKind = "write_resumed"
	EventHandoffStarted     LedgerEventKind = "handoff_started"
	EventHandoffCompleted   LedgerEventKind = "handoff_completed"
	EventFactCommitted      LedgerEventKind = "fact_committed"
	EventFactWithdrawn      LedgerEventKind = "fact_withdrawn"
	EventCheckpointCreated  LedgerEventKind = "checkpoint_created"
	EventRollbackExecuted   LedgerEventKind = "rollback_executed"
	EventStaleRejected      LedgerEventKind = "stale_rejected"
	EventDrainTimeout       LedgerEventKind = "drain_timeout"
)

// TierGenCount captures exact instance counts for one (Generation, Tier) pair.
type TierGenCount struct {
	Generation uint64 `json:"generation"`
	Tier       Tier   `json:"tier"`
	Active     uint64 `json:"active"`
	Draining   uint64 `json:"draining"`
	Retired    uint64 `json:"retired"`
}

// LedgerEntry is a single tamper-evident, hash-chained, Nexum-signed record
// in GenerationLedger.
type LedgerEntry struct {
	Seq         uint64          `json:"seq"`
	Timestamp   time.Time       `json:"timestamp"`
	Generation  uint64          `json:"generation"`
	Epoch       uint64          `json:"epoch"`
	EventKind   LedgerEventKind `json:"event_kind"`
	Tier        Tier            `json:"tier,omitempty"`
	InstanceID  string          `json:"instance_id,omitempty"`
	PrevState   InstanceState   `json:"prev_state,omitempty"`
	NewState    InstanceState   `json:"new_state,omitempty"`
	TargetSeq   uint64          `json:"target_seq,omitempty"`
	FactID      string          `json:"fact_id,omitempty"`
	ReplacedID  string          `json:"replaced_id,omitempty"`
	Details     string          `json:"details,omitempty"`
	Population  []TierGenCount  `json:"population"`
	PrevDigest  string          `json:"prev_digest"`
	EntryDigest string          `json:"entry_digest"`
	Signer      nex.Public      `json:"signer"`
	Signature   []byte          `json:"signature"`
}

// Clone returns an independent deep copy of e.
func (e LedgerEntry) Clone() LedgerEntry {
	cp := e
	cp.Timestamp = e.Timestamp.UTC()
	cp.Population = slices.Clone(e.Population)
	cp.Signer.Signing = slices.Clone(e.Signer.Signing)
	cp.Signer.Encryption = slices.Clone(e.Signer.Encryption)
	cp.Signature = slices.Clone(e.Signature)
	return cp
}

type unsignedLedgerEntry struct {
	Seq         uint64          `json:"seq"`
	Timestamp   string          `json:"timestamp"`
	Generation  uint64          `json:"generation"`
	Epoch       uint64          `json:"epoch"`
	EventKind   LedgerEventKind `json:"event_kind"`
	Tier        Tier            `json:"tier,omitempty"`
	InstanceID  string          `json:"instance_id,omitempty"`
	PrevState   InstanceState   `json:"prev_state,omitempty"`
	NewState    InstanceState   `json:"new_state,omitempty"`
	TargetSeq   uint64          `json:"target_seq,omitempty"`
	FactID      string          `json:"fact_id,omitempty"`
	ReplacedID  string          `json:"replaced_id,omitempty"`
	Details     string          `json:"details,omitempty"`
	Population  []TierGenCount  `json:"population"`
	PrevDigest  string          `json:"prev_digest"`
	EntryDigest string          `json:"entry_digest"`
	Signer      nex.Public      `json:"signer"`
}

func (e LedgerEntry) unsigned() unsignedLedgerEntry {
	return unsignedLedgerEntry{
		Seq:         e.Seq,
		Timestamp:   e.Timestamp.UTC().Format(time.RFC3339Nano),
		Generation:  e.Generation,
		Epoch:       e.Epoch,
		EventKind:   e.EventKind,
		Tier:        e.Tier,
		InstanceID:  e.InstanceID,
		PrevState:   e.PrevState,
		NewState:    e.NewState,
		TargetSeq:   e.TargetSeq,
		FactID:      e.FactID,
		ReplacedID:  e.ReplacedID,
		Details:     e.Details,
		Population:  e.Population,
		PrevDigest:  e.PrevDigest,
		EntryDigest: e.EntryDigest,
		Signer:      e.Signer,
	}
}

type ledgerInstance struct {
	gen   uint64
	tier  Tier
	state InstanceState
}

// GenerationLedger maintains an append-only, hash-chained, Nexum-signed audit
// log of all instance lifecycle transitions (active/draining/retired per
// generation and tier), suspension windows, commits, retractions, and rollbacks.
type GenerationLedger struct {
	mu        sync.RWMutex
	signer    nex.Identity
	signerPub nex.Public
	entries   []LedgerEntry
	instances map[string]ledgerInstance
}

// NewGenerationLedger creates an empty tamper-evident ledger signed by signer.
func NewGenerationLedger(signer nex.Identity) (*GenerationLedger, error) {
	pub, err := signer.Public()
	if err != nil {
		return nil, fmt.Errorf("%w: ledger signer public key: %v", ErrInvalidConfig, err)
	}
	if err := pub.Validate(); err != nil {
		return nil, fmt.Errorf("%w: invalid ledger signer: %v", ErrInvalidConfig, err)
	}
	return &GenerationLedger{
		signer:    signer,
		signerPub: pub,
		instances: make(map[string]ledgerInstance),
	}, nil
}

// SignerPublic returns the Nexum public key signing ledger entries.
func (l *GenerationLedger) SignerPublic() nex.Public {
	return l.signerPub
}

// Append validates the transition, updates tracked population counts, computes
// the chained SHA-256 EntryDigest, signs the entry, and appends it.
func (l *GenerationLedger) Append(entry LedgerEntry) (LedgerEntry, error) {
	if l == nil {
		return LedgerEntry{}, ErrLedgerTampered
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	if entry.Timestamp.IsZero() {
		return LedgerEntry{}, fmt.Errorf("%w: zero timestamp", ErrLedgerTampered)
	}
	entry.Timestamp = entry.Timestamp.UTC()
	if len(l.entries) > 0 {
		last := l.entries[len(l.entries)-1]
		if entry.Timestamp.Before(last.Timestamp) {
			return LedgerEntry{}, fmt.Errorf("%w: non-monotonic timestamp %s < %s", ErrLedgerTampered, entry.Timestamp, last.Timestamp)
		}
		if entry.Epoch < last.Epoch {
			return LedgerEntry{}, fmt.Errorf("%w: epoch regression %d < %d", ErrLedgerTampered, entry.Epoch, last.Epoch)
		}
	}

	if err := applyInstanceTransition(l.instances, &entry); err != nil {
		return LedgerEntry{}, err
	}

	entry.Seq = uint64(len(l.entries) + 1)
	entry.PrevDigest = strings.Repeat("0", 64)
	if len(l.entries) > 0 {
		entry.PrevDigest = l.entries[len(l.entries)-1].EntryDigest
	}
	entry.Population = buildSortedPopulation(l.instances)
	entry.Signer = l.signerPub
	entry.EntryDigest = ComputeLedgerEntryDigest(entry)
	entry.Signature = nex.Sign(l.signer, ledgerSignDomain, entry.unsigned())
	if len(entry.Signature) == 0 {
		return LedgerEntry{}, fmt.Errorf("%w: failed to sign ledger entry", ErrLedgerTampered)
	}

	stored := entry.Clone()
	l.entries = append(l.entries, stored)
	return stored.Clone(), nil
}

// Entries returns an independent deep copy of all ledger entries in order.
func (l *GenerationLedger) Entries() []LedgerEntry {
	if l == nil {
		return nil
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]LedgerEntry, len(l.entries))
	for i, e := range l.entries {
		out[i] = e.Clone()
	}
	return out
}

// Population returns the current per-(Generation, Tier) Active/Draining/Retired counts.
func (l *GenerationLedger) Population() []TierGenCount {
	if l == nil {
		return nil
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	return buildSortedPopulation(l.instances)
}

// Verify checks the entire ledger chain, signatures, monotonic fields,
// lifecycle transitions, and population counts against expectedSigner.
func (l *GenerationLedger) Verify(expectedSigner nex.Public) error {
	if l == nil {
		return ErrLedgerTampered
	}
	entries := l.Entries()
	return VerifyLedgerEntries(entries, expectedSigner)
}

// VerifyLedgerEntries walks entries from genesis (Seq == 1, PrevDigest == 64*'0')
// and fails closed with ErrLedgerTampered on any mutation, signature failure,
// sequence/hash mismatch, illegal instance resurrection, or population mismatch.
func VerifyLedgerEntries(entries []LedgerEntry, expectedSigner nex.Public) error {
	if len(expectedSigner.Signing) == 0 {
		return fmt.Errorf("%w: missing expected signer", ErrLedgerTampered)
	}
	prevDigest := strings.Repeat("0", 64)
	var prevTS time.Time
	var prevEpoch uint64
	replayed := make(map[string]ledgerInstance)

	for i, e := range entries {
		wantSeq := uint64(i + 1)
		if e.Seq != wantSeq {
			return fmt.Errorf("%w: entry[%d] seq=%d, want %d", ErrLedgerTampered, i, e.Seq, wantSeq)
		}
		if e.PrevDigest != prevDigest {
			return fmt.Errorf("%w: entry[%d] prev_digest %q != %q", ErrLedgerTampered, i, e.PrevDigest, prevDigest)
		}
		if e.Timestamp.IsZero() {
			return fmt.Errorf("%w: entry[%d] zero timestamp", ErrLedgerTampered, i)
		}
		ts := e.Timestamp.UTC()
		if i > 0 && ts.Before(prevTS) {
			return fmt.Errorf("%w: entry[%d] timestamp regressed %s < %s", ErrLedgerTampered, i, ts, prevTS)
		}
		if i > 0 && e.Epoch < prevEpoch {
			return fmt.Errorf("%w: entry[%d] epoch regressed %d < %d", ErrLedgerTampered, i, e.Epoch, prevEpoch)
		}

		wantDigest := ComputeLedgerEntryDigest(e)
		if e.EntryDigest != wantDigest {
			return fmt.Errorf("%w: entry[%d] entry_digest %q != %q", ErrLedgerTampered, i, e.EntryDigest, wantDigest)
		}
		if len(expectedSigner.Signing) == 0 || !bytes.Equal(e.Signer.Signing, expectedSigner.Signing) {
			return fmt.Errorf("%w: entry[%d] signer mismatch", ErrLedgerTampered, i)
		}
		if err := nex.Verify(e.Signer, ledgerSignDomain, e.unsigned(), e.Signature); err != nil {
			return fmt.Errorf("%w: entry[%d] invalid signature: %v", ErrLedgerTampered, i, err)
		}

		if err := replayVerifyTransition(replayed, e); err != nil {
			return fmt.Errorf("%w: entry[%d]: %v", ErrLedgerTampered, i, err)
		}
		wantPop := buildSortedPopulation(replayed)
		if !slices.Equal(e.Population, wantPop) {
			return fmt.Errorf("%w: entry[%d] population mismatch", ErrLedgerTampered, i)
		}

		prevDigest = e.EntryDigest
		prevTS = ts
		prevEpoch = e.Epoch
	}
	return nil
}

func applyInstanceTransition(instances map[string]ledgerInstance, e *LedgerEntry) error {
	switch e.EventKind {
	case EventInstanceRegistered:
		if !e.Tier.Valid() || e.Generation == 0 || strings.TrimSpace(e.InstanceID) == "" {
			return fmt.Errorf("%w: invalid registration metadata", ErrInvalidTransition)
		}
		if _, exists := instances[e.InstanceID]; exists {
			return fmt.Errorf("%w: duplicate instance registration %q", ErrInvalidTransition, e.InstanceID)
		}
		if e.NewState == "" {
			e.NewState = StateActive
		}
		if e.PrevState != "" || e.NewState != StateActive {
			return fmt.Errorf("%w: registration must transition empty -> active", ErrInvalidTransition)
		}
		instances[e.InstanceID] = ledgerInstance{gen: e.Generation, tier: e.Tier, state: StateActive}
	case EventInstanceDraining:
		cur, exists := instances[e.InstanceID]
		if !exists {
			return fmt.Errorf("%w: unknown instance %q", ErrInvalidTransition, e.InstanceID)
		}
		if cur.state != StateActive {
			return fmt.Errorf("%w: cannot drain %q from state %q", ErrInvalidTransition, e.InstanceID, cur.state)
		}
		if e.PrevState == "" {
			e.PrevState = cur.state
		}
		if e.NewState == "" {
			e.NewState = StateDraining
		}
		if e.PrevState != StateActive || e.NewState != StateDraining || cur.gen != e.Generation || cur.tier != e.Tier {
			return fmt.Errorf("%w: invalid draining metadata for %q", ErrInvalidTransition, e.InstanceID)
		}
		cur.state = StateDraining
		instances[e.InstanceID] = cur
	case EventInstanceRetired:
		cur, exists := instances[e.InstanceID]
		if !exists {
			return fmt.Errorf("%w: unknown instance %q", ErrInvalidTransition, e.InstanceID)
		}
		if cur.state == StateRetired {
			return fmt.Errorf("%w: instance %q already retired", ErrInvalidTransition, e.InstanceID)
		}
		if e.PrevState == "" {
			e.PrevState = cur.state
		}
		if e.NewState == "" {
			e.NewState = StateRetired
		}
		if e.PrevState != cur.state || e.NewState != StateRetired || cur.gen != e.Generation || cur.tier != e.Tier {
			return fmt.Errorf("%w: invalid retirement metadata for %q", ErrInvalidTransition, e.InstanceID)
		}
		cur.state = StateRetired
		instances[e.InstanceID] = cur
	}
	return nil
}

func replayVerifyTransition(instances map[string]ledgerInstance, e LedgerEntry) error {
	switch e.EventKind {
	case EventInstanceRegistered:
		if !e.Tier.Valid() || e.Generation == 0 || strings.TrimSpace(e.InstanceID) == "" {
			return fmt.Errorf("invalid registration metadata")
		}
		if _, exists := instances[e.InstanceID]; exists {
			return fmt.Errorf("duplicate instance registration %q", e.InstanceID)
		}
		if e.PrevState != "" || e.NewState != StateActive {
			return fmt.Errorf("registration must transition empty -> active")
		}
		instances[e.InstanceID] = ledgerInstance{gen: e.Generation, tier: e.Tier, state: StateActive}
	case EventInstanceDraining:
		cur, exists := instances[e.InstanceID]
		if !exists || cur.state != StateActive || e.PrevState != StateActive || e.NewState != StateDraining || cur.gen != e.Generation || cur.tier != e.Tier {
			return fmt.Errorf("invalid draining transition for %q", e.InstanceID)
		}
		cur.state = StateDraining
		instances[e.InstanceID] = cur
	case EventInstanceRetired:
		cur, exists := instances[e.InstanceID]
		if !exists || cur.state == StateRetired || e.PrevState != cur.state || e.NewState != StateRetired || cur.gen != e.Generation || cur.tier != e.Tier {
			return fmt.Errorf("invalid retirement transition for %q", e.InstanceID)
		}
		cur.state = StateRetired
		instances[e.InstanceID] = cur
	}
	return nil
}

func buildSortedPopulation(instances map[string]ledgerInstance) []TierGenCount {
	type key struct {
		gen  uint64
		tier Tier
	}
	agg := make(map[key]*TierGenCount)
	for _, inst := range instances {
		k := key{gen: inst.gen, tier: inst.tier}
		c := agg[k]
		if c == nil {
			c = &TierGenCount{Generation: inst.gen, Tier: inst.tier}
			agg[k] = c
		}
		switch inst.state {
		case StateActive:
			c.Active++
		case StateDraining:
			c.Draining++
		case StateRetired:
			c.Retired++
		}
	}
	out := make([]TierGenCount, 0, len(agg))
	for _, c := range agg {
		out = append(out, *c)
	}
	slices.SortFunc(out, func(a, b TierGenCount) int {
		if a.Generation != b.Generation {
			if a.Generation < b.Generation {
				return -1
			}
			return 1
		}
		return strings.Compare(string(a.Tier), string(b.Tier))
	})
	return out
}

// ComputeLedgerEntryDigest computes the domain-separated SHA-256 digest of e
// covering all semantic fields, sorted population counts, signer, and PrevDigest.
func ComputeLedgerEntryDigest(e LedgerEntry) string {
	var buf bytes.Buffer
	buf.WriteString(ledgerDigestDomain)
	writeU64(&buf, e.Seq)
	writeStr(&buf, e.Timestamp.UTC().Format(time.RFC3339Nano))
	writeU64(&buf, e.Generation)
	writeU64(&buf, e.Epoch)
	writeStr(&buf, string(e.EventKind))
	writeStr(&buf, string(e.Tier))
	writeStr(&buf, e.InstanceID)
	writeStr(&buf, string(e.PrevState))
	writeStr(&buf, string(e.NewState))
	writeU64(&buf, e.TargetSeq)
	writeStr(&buf, e.FactID)
	writeStr(&buf, e.ReplacedID)
	writeStr(&buf, e.Details)

	writeU32(&buf, uint32(len(e.Population)))
	for _, p := range e.Population {
		writeU64(&buf, p.Generation)
		writeStr(&buf, string(p.Tier))
		writeU64(&buf, p.Active)
		writeU64(&buf, p.Draining)
		writeU64(&buf, p.Retired)
	}

	writeStr(&buf, e.PrevDigest)
	writeBytes(&buf, e.Signer.Signing)
	writeBytes(&buf, e.Signer.Encryption)

	sum := sha256.Sum256(buf.Bytes())
	return hex.EncodeToString(sum[:])
}

func writeU32(buf *bytes.Buffer, v uint32) {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	buf.Write(b[:])
}

func writeU64(buf *bytes.Buffer, v uint64) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	buf.Write(b[:])
}

func writeBytes(buf *bytes.Buffer, b []byte) {
	writeU32(buf, uint32(len(b)))
	buf.Write(b)
}

func writeStr(buf *bytes.Buffer, s string) {
	writeU32(buf, uint32(len(s)))
	buf.WriteString(s)
}
