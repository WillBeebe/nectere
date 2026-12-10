package swarm

import (
	"bufio"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// BlackboardKind enumerates the allowed typed blackboard record kinds.
type BlackboardKind = string

const (
	BlackboardKindFinding              BlackboardKind = "finding"
	BlackboardKindContract             BlackboardKind = "contract"
	BlackboardKindHazard               BlackboardKind = "hazard"
	BlackboardKindInterfaceReservation BlackboardKind = "interface_reservation"
)

// BlackboardStatus enumerates the allowed lifecycle statuses for blackboard records.
type BlackboardStatus = string

const (
	BlackboardStatusOpen       BlackboardStatus = "open"
	BlackboardStatusConfirmed  BlackboardStatus = "confirmed"
	BlackboardStatusSuperseded BlackboardStatus = "superseded"
	BlackboardStatusResolved   BlackboardStatus = "resolved"
)

const blackboardEntryHashDomain = "nectere/blackboard-entry/v1"

var (
	// ErrDuplicateBlackboardID is returned when inserting an entry whose ID already exists in the swarm.
	// Revisions must use a new ID pointing to the prior entry via SupersedesID.
	ErrDuplicateBlackboardID = errors.New("duplicate blackboard entry id")

	// ErrRemoteParentUnsupported is returned when promote_to_parent is requested against a v1 remote Comlink peer.
	ErrRemoteParentUnsupported = errors.New("blackboard promote_to_parent unsupported on v1 remote parent")

	// ErrInvalidBlackboardKind is returned when an entry carries an unrecognized BlackboardKind.
	ErrInvalidBlackboardKind = errors.New("invalid blackboard kind")

	// ErrInvalidBlackboardStatus is returned when an entry carries an unrecognized BlackboardStatus.
	ErrInvalidBlackboardStatus = errors.New("invalid blackboard status")

	// ErrBlackboardChainCorrupted is returned by VerifyChain when sequence numbers, PrevSHA256 links, or EntrySHA256 digests fail verification.
	ErrBlackboardChainCorrupted = errors.New("blackboard hash chain corrupted")
)

// IsValidBlackboardKind reports whether kind is one of the allowed BlackboardKind values.
func IsValidBlackboardKind(kind string) bool {
	switch kind {
	case BlackboardKindFinding, BlackboardKindContract, BlackboardKindHazard, BlackboardKindInterfaceReservation:
		return true
	default:
		return false
	}
}

// ValidateBlackboardKind returns ErrInvalidBlackboardKind if kind is not a valid BlackboardKind.
func ValidateBlackboardKind(kind string) error {
	if !IsValidBlackboardKind(kind) {
		return fmt.Errorf("%w: %q", ErrInvalidBlackboardKind, kind)
	}
	return nil
}

// IsValidBlackboardStatus reports whether status is one of the allowed BlackboardStatus values.
func IsValidBlackboardStatus(status string) bool {
	switch status {
	case BlackboardStatusOpen, BlackboardStatusConfirmed, BlackboardStatusSuperseded, BlackboardStatusResolved:
		return true
	default:
		return false
	}
}

// ValidateBlackboardStatus returns ErrInvalidBlackboardStatus if status is not a valid BlackboardStatus.
func ValidateBlackboardStatus(status string) error {
	if !IsValidBlackboardStatus(status) {
		return fmt.Errorf("%w: %q", ErrInvalidBlackboardStatus, status)
	}
	return nil
}

// BlackboardEntry is a single tamper-evident, hash-chained typed entry in a swarm's blackboard.
type BlackboardEntry struct {
	SwarmID      string    `json:"swarm_id"`
	Seq          uint64    `json:"seq"`
	ID           string    `json:"id"`
	Kind         string    `json:"kind"`
	Domain       string    `json:"domain"`
	Files        []string  `json:"files,omitempty"`
	Title        string    `json:"title"`
	Body         string    `json:"body"`
	Status       string    `json:"status"`
	SupersedesID string    `json:"supersedes_id,omitempty"`
	EvidenceRef  string    `json:"evidence_ref,omitempty"`
	Author       string    `json:"author"`
	CreatedAt    time.Time `json:"created_at"`
	PrevSHA256   string    `json:"prev_sha256"`
	EntrySHA256  string    `json:"entry_sha256"`
}

// BlackboardQuery specifies multi-criteria filtering over blackboard entries.
type BlackboardQuery struct {
	Kind       string `json:"kind,omitempty"`
	Domain     string `json:"domain,omitempty"`
	Status     string `json:"status,omitempty"`
	FilePrefix string `json:"file_prefix,omitempty"`
	SinceSeq   uint64 `json:"since_seq,omitempty"`
	Limit      int    `json:"limit,omitempty"`
}

// BlackboardPersistence abstracts durable storage for append-only blackboard records.
// Implementations include JSONLBlackboardPersistence (local backend) and sqlStateStore (SQLite WAL).
type BlackboardPersistence interface {
	LoadBlackboard(swarmID string) ([]BlackboardEntry, error)
	AppendBlackboard(swarmID string, entry BlackboardEntry) error
	QueryBlackboard(swarmID string, q BlackboardQuery) ([]BlackboardEntry, error)
}

// JSONLBlackboardPersistence persists blackboard entries in an append-only 0600 JSONL file.
type JSONLBlackboardPersistence struct {
	mu   sync.Mutex
	path string
}

// NewJSONLBlackboardPersistence creates a file-backed append-only blackboard persistence store at path.
func NewJSONLBlackboardPersistence(path string) *JSONLBlackboardPersistence {
	return &JSONLBlackboardPersistence{path: path}
}

// Path returns the underlying JSONL file path.
func (p *JSONLBlackboardPersistence) Path() string {
	if p == nil {
		return ""
	}
	return p.path
}

// LoadBlackboard reads all persisted entries from the JSONL file in append order.
func (p *JSONLBlackboardPersistence) LoadBlackboard(swarmID string) ([]BlackboardEntry, error) {
	if p == nil {
		return nil, errors.New("nil jsonl blackboard persistence")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.loadLocked()
}

func (p *JSONLBlackboardPersistence) loadLocked() ([]BlackboardEntry, error) {
	f, err := os.Open(p.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open blackboard jsonl: %w", err)
	}
	defer f.Close()

	var out []BlackboardEntry
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	lineNum := 0
	for sc.Scan() {
		lineNum++
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var e BlackboardEntry
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			return nil, fmt.Errorf("parse blackboard jsonl line %d: %w", lineNum, err)
		}
		out = append(out, cloneBlackboardEntry(e))
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("scan blackboard jsonl: %w", err)
	}
	return out, nil
}

// AppendBlackboard appends a single entry as one line of JSON with 0600 permissions.
func (p *JSONLBlackboardPersistence) AppendBlackboard(swarmID string, entry BlackboardEntry) error {
	if p == nil {
		return errors.New("nil jsonl blackboard persistence")
	}
	if swarmID != "" && entry.SwarmID != "" && entry.SwarmID != swarmID {
		return fmt.Errorf("blackboard entry swarm_id %q does not match target %q", entry.SwarmID, swarmID)
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("marshal blackboard entry: %w", err)
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if dir := filepath.Dir(p.path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("mkdir blackboard dir: %w", err)
		}
	}
	f, err := os.OpenFile(p.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("open blackboard jsonl for append: %w", err)
	}
	_, wErr := f.Write(append(raw, '\n'))
	cErr := f.Close()
	if wErr != nil {
		return fmt.Errorf("write blackboard jsonl: %w", wErr)
	}
	if cErr != nil {
		return fmt.Errorf("close blackboard jsonl: %w", cErr)
	}
	return nil
}

// QueryBlackboard loads entries from the JSONL file and applies q.
func (p *JSONLBlackboardPersistence) QueryBlackboard(swarmID string, q BlackboardQuery) ([]BlackboardEntry, error) {
	if p == nil {
		return nil, errors.New("nil jsonl blackboard persistence")
	}
	p.mu.Lock()
	entries, err := p.loadLocked()
	p.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if swarmID != "" {
		filtered := make([]BlackboardEntry, 0, len(entries))
		for _, e := range entries {
			if e.SwarmID == swarmID {
				filtered = append(filtered, e)
			}
		}
		entries = filtered
	}
	return FilterBlackboardEntries(entries, q), nil
}

// BlackboardPutHook receives committed BlackboardEntry records strictly after
// BlackboardStore.mu is released (zero bb.mu -> ls.mu lock inversion).
type BlackboardPutHook func(entry BlackboardEntry)

var (
	bbPutHooksMu sync.RWMutex
	bbPutHooks   = make(map[string]BlackboardPutHook)
)

// RegisterBlackboardPutHook registers a post-commit callback for swarmID.
func RegisterBlackboardPutHook(swarmID string, fn BlackboardPutHook) {
	sid := strings.TrimSpace(swarmID)
	if sid == "" || fn == nil {
		return
	}
	bbPutHooksMu.Lock()
	bbPutHooks[sid] = fn
	bbPutHooksMu.Unlock()
}

// UnregisterBlackboardPutHook removes any post-commit callback for swarmID.
func UnregisterBlackboardPutHook(swarmID string) {
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return
	}
	bbPutHooksMu.Lock()
	delete(bbPutHooks, sid)
	bbPutHooksMu.Unlock()
}

// BlackboardStore manages a thread-safe, append-only SHA-256 hash-chained blackboard for one swarm.
type BlackboardStore struct {
	mu          sync.RWMutex
	swarmID     string
	persistence BlackboardPersistence
	entries     []BlackboardEntry
	byID        map[string]int
}

// NewBlackboardStore initializes a BlackboardStore for swarmID, hydrating existing records from persistence if non-nil.
func NewBlackboardStore(swarmID string, persistence BlackboardPersistence) (*BlackboardStore, error) {
	s := &BlackboardStore{
		swarmID:     strings.TrimSpace(swarmID),
		persistence: persistence,
		byID:        make(map[string]int),
	}
	if persistence != nil {
		loaded, err := persistence.LoadBlackboard(s.swarmID)
		if err != nil {
			return nil, fmt.Errorf("load blackboard for %q: %w", s.swarmID, err)
		}
		s.entries = make([]BlackboardEntry, len(loaded))
		for i, e := range loaded {
			cp := cloneBlackboardEntry(e)
			s.entries[i] = cp
			if cp.ID != "" {
				s.byID[cp.ID] = i
			}
		}
	}
	return s, nil
}

// OpenJSONLBlackboardStore opens a BlackboardStore backed by a 0600 JSONL file at path.
func OpenJSONLBlackboardStore(swarmID, path string) (*BlackboardStore, error) {
	return NewBlackboardStore(swarmID, NewJSONLBlackboardPersistence(path))
}

// SwarmID returns the swarm identifier bound to this store.
func (s *BlackboardStore) SwarmID() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.swarmID
}

// Len returns the number of entries currently in the store.
func (s *BlackboardStore) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.entries)
}

// Head returns the latest sequence number and entry SHA-256 digest (0, "" when empty).
func (s *BlackboardStore) Head() (uint64, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.entries) == 0 {
		return 0, ""
	}
	last := s.entries[len(s.entries)-1]
	return last.Seq, last.EntrySHA256
}

// GetByID returns a deep-cloned entry by unique ID if present.
func (s *BlackboardStore) GetByID(id string) (BlackboardEntry, bool) {
	id = strings.TrimSpace(id)
	s.mu.RLock()
	defer s.mu.RUnlock()
	idx, ok := s.byID[id]
	if !ok || idx < 0 || idx >= len(s.entries) {
		return BlackboardEntry{}, false
	}
	return cloneBlackboardEntry(s.entries[idx]), true
}

// Entries returns a deep-cloned slice of all entries in append order.
func (s *BlackboardStore) Entries() []BlackboardEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]BlackboardEntry, len(s.entries))
	for i, e := range s.entries {
		out[i] = cloneBlackboardEntry(e)
	}
	return out
}

// Put validates, deduplicates, hash-chains, persists, and appends entry to the store.
func (s *BlackboardStore) Put(entry BlackboardEntry) (BlackboardEntry, error) {
	stored, sid, err := func() (BlackboardEntry, string, error) {
		s.mu.Lock()
		defer s.mu.Unlock()

		entry.SwarmID = strings.TrimSpace(entry.SwarmID)
		if entry.SwarmID == "" {
			entry.SwarmID = s.swarmID
		}
		if entry.SwarmID == "" {
			return BlackboardEntry{}, "", errors.New("blackboard entry requires swarm_id")
		}
		if s.swarmID != "" && entry.SwarmID != s.swarmID {
			return BlackboardEntry{}, "", fmt.Errorf("blackboard entry swarm_id %q does not match store %q", entry.SwarmID, s.swarmID)
		}

		entry.Kind = strings.ToLower(strings.TrimSpace(entry.Kind))
		if err := ValidateBlackboardKind(entry.Kind); err != nil {
			return BlackboardEntry{}, "", err
		}

		entry.Status = strings.ToLower(strings.TrimSpace(entry.Status))
		if entry.Status == "" {
			entry.Status = BlackboardStatusOpen
		}
		if err := ValidateBlackboardStatus(entry.Status); err != nil {
			return BlackboardEntry{}, "", err
		}

		entry.Domain = strings.TrimSpace(entry.Domain)
		entry.Title = strings.TrimSpace(entry.Title)
		entry.SupersedesID = strings.TrimSpace(entry.SupersedesID)
		entry.EvidenceRef = strings.TrimSpace(entry.EvidenceRef)
		entry.Author = strings.TrimSpace(entry.Author)
		entry.Files = normalizeBlackboardFiles(entry.Files)

		nextSeq := uint64(len(s.entries) + 1)
		if len(s.entries) > 0 && s.entries[len(s.entries)-1].Seq >= nextSeq {
			nextSeq = s.entries[len(s.entries)-1].Seq + 1
		}

		entry.ID = strings.TrimSpace(entry.ID)
		if entry.ID == "" {
			for {
				candidate := newAutoBlackboardID(nextSeq)
				if _, exists := s.byID[candidate]; !exists {
					entry.ID = candidate
					break
				}
			}
		} else if _, exists := s.byID[entry.ID]; exists {
			return BlackboardEntry{}, "", fmt.Errorf("%w: %s", ErrDuplicateBlackboardID, entry.ID)
		}

		if entry.SupersedesID != "" && entry.SupersedesID == entry.ID {
			return BlackboardEntry{}, "", fmt.Errorf("blackboard entry %q cannot supersede itself", entry.ID)
		}

		if entry.CreatedAt.IsZero() {
			entry.CreatedAt = time.Now().UTC()
		} else {
			entry.CreatedAt = entry.CreatedAt.UTC().Round(0)
		}

		var prevSHA string
		if len(s.entries) > 0 {
			prevSHA = s.entries[len(s.entries)-1].EntrySHA256
		}
		entry.Seq = nextSeq
		entry.PrevSHA256 = prevSHA
		entry.EntrySHA256 = ComputeBlackboardEntrySHA256(entry)

		persisted := cloneBlackboardEntry(entry)
		if s.persistence != nil {
			if err := s.persistence.AppendBlackboard(s.swarmID, persisted); err != nil {
				return BlackboardEntry{}, "", err
			}
		}

		s.byID[entry.ID] = len(s.entries)
		s.entries = append(s.entries, persisted)
		return cloneBlackboardEntry(persisted), entry.SwarmID, nil
	}()
	if err != nil {
		return BlackboardEntry{}, err
	}

	bbPutHooksMu.RLock()
	hook := bbPutHooks[sid]
	bbPutHooksMu.RUnlock()
	if hook != nil {
		hook(cloneBlackboardEntry(stored))
	}
	return stored, nil
}

// Query filters entries matching q in ascending sequence order.
// When backed by SQLite (sqlStateStore), delegates to indexed SQL WHERE queries.
func (s *BlackboardStore) Query(q BlackboardQuery) ([]BlackboardEntry, error) {
	if err := validateBlackboardQueryFilters(q); err != nil {
		return nil, err
	}
	if sqlP, ok := s.persistence.(*sqlStateStore); ok && sqlP != nil {
		return sqlP.QueryBlackboard(s.swarmID, q)
	}
	s.mu.RLock()
	entries := s.entries
	s.mu.RUnlock()
	return FilterBlackboardEntries(entries, q), nil
}

// SnapshotForKinds returns cloned entries matching any of kinds in ascending sequence order.
// When kinds is empty, all entries are returned. Used to seed remote child swarms with
// contract/hazard snapshots.
func (s *BlackboardStore) SnapshotForKinds(kinds ...string) []BlackboardEntry {
	var allowed map[string]struct{}
	if len(kinds) > 0 {
		allowed = make(map[string]struct{}, len(kinds))
		for _, k := range kinds {
			if norm := strings.ToLower(strings.TrimSpace(k)); norm != "" {
				allowed[norm] = struct{}{}
			}
		}
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]BlackboardEntry, 0, len(s.entries))
	for _, e := range s.entries {
		if allowed != nil {
			if _, ok := allowed[e.Kind]; !ok {
				continue
			}
		}
		out = append(out, cloneBlackboardEntry(e))
	}
	return out
}

// VerifyChain validates sequential Seq numbering (1..N), PrevSHA256 linkage,
// SwarmID consistency, ID uniqueness, and recomputed EntrySHA256 digests.
func (s *BlackboardStore) VerifyChain() error {
	s.mu.RLock()
	snapshot := make([]BlackboardEntry, len(s.entries))
	for i, e := range s.entries {
		snapshot[i] = cloneBlackboardEntry(e)
	}
	swarmID := s.swarmID
	s.mu.RUnlock()

	return VerifyBlackboardChain(snapshot, swarmID)
}

// VerifyBlackboardChain verifies sequential Seq (1..N), PrevSHA256 linkage,
// unique non-empty IDs, valid Kind/Status, and recomputed EntrySHA256 over entries.
func VerifyBlackboardChain(entries []BlackboardEntry, expectedSwarmID string) error {
	expectedSwarmID = strings.TrimSpace(expectedSwarmID)
	seenIDs := make(map[string]struct{}, len(entries))
	prevSHA := ""

	for i, e := range entries {
		wantSeq := uint64(i + 1)
		if e.Seq != wantSeq {
			return fmt.Errorf("%w: entry index %d has seq %d, want %d", ErrBlackboardChainCorrupted, i, e.Seq, wantSeq)
		}
		if expectedSwarmID != "" && e.SwarmID != expectedSwarmID {
			return fmt.Errorf("%w: seq %d has swarm_id %q, want %q", ErrBlackboardChainCorrupted, e.Seq, e.SwarmID, expectedSwarmID)
		}
		if strings.TrimSpace(e.ID) == "" {
			return fmt.Errorf("%w: seq %d has empty id", ErrBlackboardChainCorrupted, e.Seq)
		}
		if _, dup := seenIDs[e.ID]; dup {
			return fmt.Errorf("%w: seq %d duplicates id %q", ErrBlackboardChainCorrupted, e.Seq, e.ID)
		}
		seenIDs[e.ID] = struct{}{}

		if !IsValidBlackboardKind(e.Kind) {
			return fmt.Errorf("%w: seq %d invalid kind %q", ErrBlackboardChainCorrupted, e.Seq, e.Kind)
		}
		if !IsValidBlackboardStatus(e.Status) {
			return fmt.Errorf("%w: seq %d invalid status %q", ErrBlackboardChainCorrupted, e.Seq, e.Status)
		}
		if e.PrevSHA256 != prevSHA {
			return fmt.Errorf("%w: seq %d prev_sha256 %q, want %q", ErrBlackboardChainCorrupted, e.Seq, e.PrevSHA256, prevSHA)
		}
		wantSHA := ComputeBlackboardEntrySHA256(e)
		if e.EntrySHA256 != wantSHA {
			return fmt.Errorf("%w: seq %d (%s) entry_sha256 %q, want %q", ErrBlackboardChainCorrupted, e.Seq, e.ID, e.EntrySHA256, wantSHA)
		}
		prevSHA = e.EntrySHA256
	}
	return nil
}

type canonicalBlackboardEntry struct {
	HashDomain   string   `json:"hash_domain"`
	SwarmID      string   `json:"swarm_id"`
	Seq          uint64   `json:"seq"`
	ID           string   `json:"id"`
	Kind         string   `json:"kind"`
	Domain       string   `json:"domain"`
	Files        []string `json:"files,omitempty"`
	Title        string   `json:"title"`
	Body         string   `json:"body"`
	Status       string   `json:"status"`
	SupersedesID string   `json:"supersedes_id,omitempty"`
	EvidenceRef  string   `json:"evidence_ref,omitempty"`
	Author       string   `json:"author"`
	CreatedAtUTC string   `json:"created_at_utc"`
	PrevSHA256   string   `json:"prev_sha256"`
}

// ComputeBlackboardEntrySHA256 computes the deterministic canonical SHA-256 hex digest
// covering PrevSHA256 and all content fields of e.
func ComputeBlackboardEntrySHA256(e BlackboardEntry) string {
	files := e.Files
	if len(files) == 0 {
		files = nil
	}
	payload := canonicalBlackboardEntry{
		HashDomain:   blackboardEntryHashDomain,
		SwarmID:      e.SwarmID,
		Seq:          e.Seq,
		ID:           e.ID,
		Kind:         e.Kind,
		Domain:       e.Domain,
		Files:        files,
		Title:        e.Title,
		Body:         e.Body,
		Status:       e.Status,
		SupersedesID: e.SupersedesID,
		EvidenceRef:  e.EvidenceRef,
		Author:       e.Author,
		CreatedAtUTC: e.CreatedAt.UTC().Format(time.RFC3339Nano),
		PrevSHA256:   e.PrevSHA256,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		// All fields are strings, uint64, and []string; json.Marshal cannot fail.
		panic(fmt.Sprintf("blackboard: cannot marshal canonical entry: %v", err))
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// FilterBlackboardEntries applies q to entries without mutating the input slice.
func FilterBlackboardEntries(entries []BlackboardEntry, q BlackboardQuery) []BlackboardEntry {
	kindFilter := strings.ToLower(strings.TrimSpace(q.Kind))
	domainFilter := strings.TrimSpace(q.Domain)
	statusFilter := strings.ToLower(strings.TrimSpace(q.Status))
	filePrefix := normalizeBlackboardFilePath(q.FilePrefix)

	var out []BlackboardEntry
	for _, e := range entries {
		if q.SinceSeq > 0 && e.Seq <= q.SinceSeq {
			continue
		}
		if kindFilter != "" && e.Kind != kindFilter {
			continue
		}
		if domainFilter != "" && e.Domain != domainFilter {
			continue
		}
		if statusFilter != "" && e.Status != statusFilter {
			continue
		}
		if filePrefix != "" && !matchesBlackboardFilePrefix(e.Files, filePrefix) {
			continue
		}
		out = append(out, cloneBlackboardEntry(e))
		if q.Limit > 0 && len(out) >= q.Limit {
			break
		}
	}
	return out
}

// MergeAncestorEntries combines multiple blackboard entry slices (for example ancestor
// contract/hazard layers plus a child swarm's entries), deduplicates by (SwarmID, ID),
// and applies q (with Limit enforced across the merged result).
func MergeAncestorEntries(q BlackboardQuery, layers ...[]BlackboardEntry) []BlackboardEntry {
	type dedupKey struct {
		swarmID string
		id      string
	}
	seen := make(map[dedupKey]struct{})
	merged := make([]BlackboardEntry, 0)

	// Apply non-limit filters first so Limit caps the combined deduplicated output.
	filterNoLimit := q
	filterNoLimit.Limit = 0

	for _, layer := range layers {
		for _, e := range FilterBlackboardEntries(layer, filterNoLimit) {
			key := dedupKey{swarmID: e.SwarmID, id: e.ID}
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			merged = append(merged, e)
			if q.Limit > 0 && len(merged) >= q.Limit {
				return merged
			}
		}
	}
	return merged
}

func validateBlackboardQueryFilters(q BlackboardQuery) error {
	if kind := strings.ToLower(strings.TrimSpace(q.Kind)); kind != "" {
		if err := ValidateBlackboardKind(kind); err != nil {
			return err
		}
	}
	if status := strings.ToLower(strings.TrimSpace(q.Status)); status != "" {
		if err := ValidateBlackboardStatus(status); err != nil {
			return err
		}
	}
	return nil
}

func matchesBlackboardFilePrefix(files []string, prefix string) bool {
	for _, f := range files {
		if strings.HasPrefix(normalizeBlackboardFilePath(f), prefix) {
			return true
		}
	}
	return false
}

func normalizeBlackboardFiles(files []string) []string {
	if len(files) == 0 {
		return nil
	}
	out := make([]string, 0, len(files))
	for _, f := range files {
		norm := normalizeBlackboardFilePath(f)
		if norm != "" {
			out = append(out, norm)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func normalizeBlackboardFilePath(p string) string {
	p = strings.TrimSpace(p)
	p = filepath.ToSlash(p)
	for strings.HasPrefix(p, "./") {
		p = strings.TrimPrefix(p, "./")
	}
	return p
}

func cloneBlackboardEntry(e BlackboardEntry) BlackboardEntry {
	cp := e
	if len(e.Files) > 0 {
		cp.Files = append([]string(nil), e.Files...)
	} else {
		cp.Files = nil
	}
	return cp
}

func newAutoBlackboardID(seq uint64) string {
	var buf [4]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return fmt.Sprintf("bb-%d-%d", seq, time.Now().UTC().UnixNano())
	}
	return fmt.Sprintf("bb-%d-%s", seq, hex.EncodeToString(buf[:]))
}
