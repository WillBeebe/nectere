package swarm

import (
	"bufio"
	"cmp"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

type (
	BlackboardKind    = string
	BlackboardStatus  = string
	BlackboardPutHook func(entry BlackboardEntry)
)

const (
	BlackboardKindFinding              BlackboardKind = "finding"
	BlackboardKindContract             BlackboardKind = "contract"
	BlackboardKindHazard               BlackboardKind = "hazard"
	BlackboardKindInterfaceReservation BlackboardKind = "interface_reservation"

	BlackboardStatusOpen       BlackboardStatus = "open"
	BlackboardStatusConfirmed  BlackboardStatus = "confirmed"
	BlackboardStatusSuperseded BlackboardStatus = "superseded"
	BlackboardStatusResolved   BlackboardStatus = "resolved"

	blackboardEntryHashDomain = "nectere/blackboard-entry/v1"
)

var (
	ErrDuplicateBlackboardID    = errors.New("duplicate blackboard entry id")
	ErrRemoteParentUnsupported  = errors.New("blackboard promote_to_parent unsupported on v1 remote parent")
	ErrInvalidBlackboardKind    = errors.New("invalid blackboard kind")
	ErrInvalidBlackboardStatus  = errors.New("invalid blackboard status")
	ErrBlackboardChainCorrupted = errors.New("blackboard hash chain corrupted")

	validBlackboardKinds    = []string{BlackboardKindFinding, BlackboardKindContract, BlackboardKindHazard, BlackboardKindInterfaceReservation}
	validBlackboardStatuses = []string{BlackboardStatusOpen, BlackboardStatusConfirmed, BlackboardStatusSuperseded, BlackboardStatusResolved}

	bbPutHooksMu sync.RWMutex
	bbPutHooks   = make(map[string]BlackboardPutHook)
)

func IsValidBlackboardKind(kind string) bool { return slices.Contains(validBlackboardKinds, kind) }
func IsValidBlackboardStatus(status string) bool {
	return slices.Contains(validBlackboardStatuses, status)
}
func ValidateBlackboardKind(kind string) error {
	return validateBBValue(validBlackboardKinds, ErrInvalidBlackboardKind, kind)
}
func ValidateBlackboardStatus(status string) error {
	return validateBBValue(validBlackboardStatuses, ErrInvalidBlackboardStatus, status)
}
func validateBBValue(allowed []string, sentinel error, val string) error {
	if !slices.Contains(allowed, val) {
		return fmt.Errorf("%w: %q", sentinel, val)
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
type BlackboardPersistence interface {
	LoadBlackboard(swarmID string) ([]BlackboardEntry, error)
	AppendBlackboard(swarmID string, entry BlackboardEntry) error
	QueryBlackboard(swarmID string, q BlackboardQuery) ([]BlackboardEntry, error)
}

func readJSONLLines[T any](path string, maxTokenBytes int, skipInvalid bool, cloneFn func(T) T) ([]T, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []T
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), maxTokenBytes)
	for lineNum := 1; sc.Scan(); lineNum++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var item T
		if err := json.Unmarshal([]byte(line), &item); err != nil {
			if skipInvalid {
				continue
			}
			return nil, fmt.Errorf("line %d: %w", lineNum, err)
		}
		if cloneFn != nil {
			item = cloneFn(item)
		}
		out = append(out, item)
	}
	return out, sc.Err()
}

func appendJSONLLineLocked(mu *sync.Mutex, path string, raw []byte) error {
	mu.Lock()
	defer mu.Unlock()
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	_, wErr := f.Write(append(raw, '\n'))
	return errors.Join(wErr, f.Close())
}

// JSONLBlackboardPersistence persists blackboard entries in an append-only 0600 JSONL file.
type JSONLBlackboardPersistence struct {
	mu   sync.Mutex
	path string
}

func NewJSONLBlackboardPersistence(path string) *JSONLBlackboardPersistence {
	return &JSONLBlackboardPersistence{path: path}
}
func (p *JSONLBlackboardPersistence) Path() string {
	if p == nil {
		return ""
	}
	return p.path
}
func (p *JSONLBlackboardPersistence) LoadBlackboard(_ string) ([]BlackboardEntry, error) {
	if p == nil {
		return nil, errors.New("nil jsonl blackboard persistence")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	out, err := readJSONLLines(p.path, 16*1024*1024, false, cloneBlackboardEntry)
	if err != nil {
		return nil, fmt.Errorf("load blackboard jsonl: %w", err)
	}
	return out, nil
}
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
	if err := appendJSONLLineLocked(&p.mu, p.path, raw); err != nil {
		return fmt.Errorf("append blackboard jsonl: %w", err)
	}
	return nil
}
func (p *JSONLBlackboardPersistence) QueryBlackboard(swarmID string, q BlackboardQuery) ([]BlackboardEntry, error) {
	entries, err := p.LoadBlackboard(swarmID)
	if err != nil {
		return nil, err
	}
	if swarmID != "" {
		entries = slices.DeleteFunc(entries, func(e BlackboardEntry) bool { return e.SwarmID != swarmID })
	}
	return FilterBlackboardEntries(entries, q), nil
}

func RegisterBlackboardPutHook(swarmID string, fn BlackboardPutHook) {
	if sid := strings.TrimSpace(swarmID); sid != "" && fn != nil {
		bbPutHooksMu.Lock()
		bbPutHooks[sid] = fn
		bbPutHooksMu.Unlock()
	}
}
func UnregisterBlackboardPutHook(swarmID string) {
	if sid := strings.TrimSpace(swarmID); sid != "" {
		bbPutHooksMu.Lock()
		delete(bbPutHooks, sid)
		bbPutHooksMu.Unlock()
	}
}

// BlackboardStore manages a thread-safe, append-only SHA-256 hash-chained blackboard for one swarm.
type BlackboardStore struct {
	mu          sync.RWMutex
	swarmID     string
	persistence BlackboardPersistence
	entries     []BlackboardEntry
	byID        map[string]int
}

func NewBlackboardStore(swarmID string, persistence BlackboardPersistence) (*BlackboardStore, error) {
	s := &BlackboardStore{swarmID: strings.TrimSpace(swarmID), persistence: persistence, byID: make(map[string]int)}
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
func OpenJSONLBlackboardStore(swarmID, path string) (*BlackboardStore, error) {
	return NewBlackboardStore(swarmID, NewJSONLBlackboardPersistence(path))
}
func (s *BlackboardStore) withRLock(fn func()) {
	s.mu.RLock()
	fn()
	s.mu.RUnlock()
}
func (s *BlackboardStore) SwarmID() string {
	var id string
	s.withRLock(func() { id = s.swarmID })
	return id
}
func (s *BlackboardStore) Len() int {
	var n int
	s.withRLock(func() { n = len(s.entries) })
	return n
}
func (s *BlackboardStore) Head() (uint64, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.entries) == 0 {
		return 0, ""
	}
	last := s.entries[len(s.entries)-1]
	return last.Seq, last.EntrySHA256
}
func (s *BlackboardStore) GetByID(id string) (BlackboardEntry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if idx, ok := s.byID[strings.TrimSpace(id)]; ok && idx >= 0 && idx < len(s.entries) {
		return cloneBlackboardEntry(s.entries[idx]), true
	}
	return BlackboardEntry{}, false
}
func (s *BlackboardStore) HasID(id string) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	idx, ok := s.byID[strings.TrimSpace(id)]
	s.mu.RUnlock()
	return ok && idx >= 0 && idx < len(s.entries)
}
func (s *BlackboardStore) Entries() []BlackboardEntry { return s.SnapshotForKinds() }

func (s *BlackboardStore) Put(entry BlackboardEntry) (BlackboardEntry, error) {
	stored, sid, err := s.putLocked(entry)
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

func (s *BlackboardStore) putLocked(entry BlackboardEntry) (BlackboardEntry, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry.SwarmID = nonEmpty(strings.TrimSpace(entry.SwarmID), s.swarmID)
	entry.Kind = strings.ToLower(strings.TrimSpace(entry.Kind))
	entry.Status = nonEmpty(strings.ToLower(strings.TrimSpace(entry.Status)), BlackboardStatusOpen)
	if entry.SwarmID == "" {
		return BlackboardEntry{}, "", errors.New("blackboard entry requires swarm_id")
	}
	if s.swarmID != "" && entry.SwarmID != s.swarmID {
		return BlackboardEntry{}, "", fmt.Errorf("blackboard entry swarm_id %q does not match store %q", entry.SwarmID, s.swarmID)
	}
	if err := cmp.Or(ValidateBlackboardKind(entry.Kind), ValidateBlackboardStatus(entry.Status)); err != nil {
		return BlackboardEntry{}, "", err
	}
	for _, p := range []*string{&entry.Domain, &entry.Title, &entry.SupersedesID, &entry.EvidenceRef, &entry.Author, &entry.ID} {
		*p = strings.TrimSpace(*p)
	}
	var normFiles []string
	for _, f := range entry.Files {
		if norm := normalizeBlackboardFilePath(f); norm != "" {
			normFiles = append(normFiles, norm)
		}
	}
	entry.Files = normFiles

	nextSeq := uint64(len(s.entries) + 1)
	if n := len(s.entries); n > 0 && s.entries[n-1].Seq >= nextSeq {
		nextSeq = s.entries[n-1].Seq + 1
	}
	if entry.ID == "" {
		for {
			var buf [4]byte
			cand := fmt.Sprintf("bb-%d-%d", nextSeq, time.Now().UTC().UnixNano())
			if _, err := rand.Read(buf[:]); err == nil {
				cand = fmt.Sprintf("bb-%d-%s", nextSeq, hex.EncodeToString(buf[:]))
			}
			if _, dup := s.byID[cand]; !dup {
				entry.ID = cand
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
	entry.PrevSHA256, entry.Seq = "", nextSeq
	if n := len(s.entries); n > 0 {
		entry.PrevSHA256 = s.entries[n-1].EntrySHA256
	}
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
}

func (s *BlackboardStore) Query(q BlackboardQuery) ([]BlackboardEntry, error) {
	if err := validateBlackboardQueryFilters(q); err != nil {
		return nil, err
	}
	if sqlP, ok := s.persistence.(*sqlStateStore); ok && sqlP != nil {
		return sqlP.QueryBlackboard(s.swarmID, q)
	}
	s.mu.RLock()
	entries := s.entries
	if q.SinceSeq > 0 && len(entries) > 0 {
		entries = entries[sort.Search(len(entries), func(i int) bool { return entries[i].Seq > q.SinceSeq }):]
	}
	out := FilterBlackboardEntries(entries, q)
	s.mu.RUnlock()
	return out, nil
}

func (s *BlackboardStore) SnapshotForKinds(kinds ...string) []BlackboardEntry {
	allowed := make(map[string]struct{}, len(kinds))
	for _, k := range kinds {
		if norm := strings.ToLower(strings.TrimSpace(k)); norm != "" {
			allowed[norm] = struct{}{}
		}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]BlackboardEntry, 0, len(s.entries))
	for _, e := range s.entries {
		if _, ok := allowed[e.Kind]; len(kinds) == 0 || ok {
			out = append(out, cloneBlackboardEntry(e))
		}
	}
	return out
}

func (s *BlackboardStore) VerifyChain() error { return VerifyBlackboardChain(s.Entries(), s.SwarmID()) }

func VerifyBlackboardChain(entries []BlackboardEntry, expectedSwarmID string) error {
	expectedSwarmID = strings.TrimSpace(expectedSwarmID)
	seenIDs, prevSHA := make(map[string]struct{}, len(entries)), ""
	corrupt := func(format string, args ...any) error {
		return fmt.Errorf("%w: "+format, append([]any{ErrBlackboardChainCorrupted}, args...)...)
	}
	for i, e := range entries {
		wantSeq := uint64(i + 1)
		switch {
		case e.Seq != wantSeq:
			return corrupt("entry index %d has seq %d, want %d", i, e.Seq, wantSeq)
		case expectedSwarmID != "" && e.SwarmID != expectedSwarmID:
			return corrupt("seq %d has swarm_id %q, want %q", e.Seq, e.SwarmID, expectedSwarmID)
		case strings.TrimSpace(e.ID) == "":
			return corrupt("seq %d has empty id", e.Seq)
		}
		if _, dup := seenIDs[e.ID]; dup {
			return corrupt("seq %d duplicates id %q", e.Seq, e.ID)
		}
		seenIDs[e.ID] = struct{}{}
		switch {
		case !IsValidBlackboardKind(e.Kind):
			return corrupt("seq %d invalid kind %q", e.Seq, e.Kind)
		case !IsValidBlackboardStatus(e.Status):
			return corrupt("seq %d invalid status %q", e.Seq, e.Status)
		case e.PrevSHA256 != prevSHA:
			return corrupt("seq %d prev_sha256 %q, want %q", e.Seq, e.PrevSHA256, prevSHA)
		}
		if wantSHA := ComputeBlackboardEntrySHA256(e); e.EntrySHA256 != wantSHA {
			return corrupt("seq %d (%s) entry_sha256 %q, want %q", e.Seq, e.ID, e.EntrySHA256, wantSHA)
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

func ComputeBlackboardEntrySHA256(e BlackboardEntry) string {
	var files []string
	if len(e.Files) > 0 {
		files = e.Files
	}
	raw, err := json.Marshal(canonicalBlackboardEntry{
		HashDomain: blackboardEntryHashDomain, SwarmID: e.SwarmID, Seq: e.Seq, ID: e.ID,
		Kind: e.Kind, Domain: e.Domain, Files: files, Title: e.Title, Body: e.Body, Status: e.Status,
		SupersedesID: e.SupersedesID, EvidenceRef: e.EvidenceRef, Author: e.Author,
		CreatedAtUTC: e.CreatedAt.UTC().Format(time.RFC3339Nano), PrevSHA256: e.PrevSHA256,
	})
	if err != nil {
		panic(fmt.Sprintf("blackboard: cannot marshal canonical entry: %v", err))
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func FilterBlackboardEntries(entries []BlackboardEntry, q BlackboardQuery) []BlackboardEntry {
	kindF, domainF := strings.ToLower(strings.TrimSpace(q.Kind)), strings.TrimSpace(q.Domain)
	statusF, filePrefix := strings.ToLower(strings.TrimSpace(q.Status)), normalizeBlackboardFilePath(q.FilePrefix)
	var out []BlackboardEntry
	for _, e := range entries {
		if (q.SinceSeq > 0 && e.Seq <= q.SinceSeq) || (kindF != "" && e.Kind != kindF) || (domainF != "" && e.Domain != domainF) || (statusF != "" && e.Status != statusF) ||
			(filePrefix != "" && !slices.ContainsFunc(e.Files, func(f string) bool { return strings.HasPrefix(normalizeBlackboardFilePath(f), filePrefix) })) {
			continue
		}
		out = append(out, cloneBlackboardEntry(e))
		if q.Limit > 0 && len(out) >= q.Limit {
			break
		}
	}
	return out
}

func MergeAncestorEntries(q BlackboardQuery, layers ...[]BlackboardEntry) []BlackboardEntry {
	type dedupKey struct{ swarmID, id string }
	seen, merged, filterNoLimit := make(map[dedupKey]struct{}), make([]BlackboardEntry, 0), q
	filterNoLimit.Limit = 0
	for _, layer := range layers {
		for _, e := range FilterBlackboardEntries(layer, filterNoLimit) {
			k := dedupKey{e.SwarmID, e.ID}
			if _, ok := seen[k]; ok {
				continue
			}
			seen[k] = struct{}{}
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
		return ValidateBlackboardStatus(status)
	}
	return nil
}

func normalizeBlackboardFilePath(p string) string {
	p = filepath.ToSlash(strings.TrimSpace(p))
	for strings.HasPrefix(p, "./") {
		p = strings.TrimPrefix(p, "./")
	}
	return p
}

func cloneBlackboardEntry(e BlackboardEntry) BlackboardEntry {
	e.Files = slices.Clone(e.Files)
	return e
}
