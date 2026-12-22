package collaboration

import (
	"bufio"
	"bytes"
	"cmp"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/flatfile"
	"github.com/WillBeebe/nexum/v3/nex"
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
	BlackboardSignatureDomain = "nectere/blackboard-entry/sig/v1"
)

var (
	ErrDuplicateBlackboardID    = state.ErrDuplicateBlackboardID
	ErrRemoteParentUnsupported  = errors.New("blackboard promote_to_parent unsupported on v1 remote parent")
	ErrInvalidBlackboardKind    = errors.New("invalid blackboard kind")
	ErrInvalidBlackboardStatus  = errors.New("invalid blackboard status")
	ErrBlackboardChainCorrupted = errors.New("blackboard hash chain corrupted")

	validBlackboardKinds    = []string{BlackboardKindFinding, BlackboardKindContract, BlackboardKindHazard, BlackboardKindInterfaceReservation}
	validBlackboardStatuses = []string{BlackboardStatusOpen, BlackboardStatusConfirmed, BlackboardStatusSuperseded, BlackboardStatusResolved}

	bbPutHooksMu sync.RWMutex
	bbPutHooks   = make(map[string]BlackboardPutHook)
)

func IsValidBlackboardKind(kind string) bool {
	res, err := DecideBlackboardKind(DecideBlackboardKindInput{Kind: safeFariExactText(kind)})
	return err == nil && res.Valid
}

func IsValidBlackboardStatus(status string) bool {
	res, err := DecideBlackboardStatus(DecideBlackboardStatusInput{Status: safeFariExactText(status)})
	return err == nil && res.Valid
}

func safeFariExactText(s string) string {
	if len(s) > 2048 {
		return "__invalid__"
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7E {
			return "__invalid__"
		}
	}
	return s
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

type BlackboardEntry = model.BlackboardEntry

type BlackboardQuery = model.BlackboardQuery

type BlackboardPersistence = state.BlackboardPersistence

// BlackboardCounter is an optional fast-path interface for persistence backends
// that can count blackboard entries without decoding entry_json payloads.
type BlackboardCounter interface {
	CountBlackboard(swarmID string) (int, error)
}

// CountJSONLBlackboardLines counts non-empty JSONL lines in path without
// unmarshaling any entry payloads. Missing files return (0, nil).
func CountJSONLBlackboardLines(path string) (int, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return 0, nil
	}
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	br := bufio.NewReaderSize(f, 32*1024)
	count := 0
	for {
		line, rErr := br.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			count++
		}
		if rErr != nil {
			if errors.Is(rErr, io.EOF) {
				return count, nil
			}
			return count, rErr
		}
	}
}

type JSONLBlackboardPersistence = flatfile.JSONLBlackboardPersistence

func NewJSONLBlackboardPersistence(path string) *JSONLBlackboardPersistence {
	return flatfile.NewJSONLBlackboardPersistence(path)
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

type BlackboardStore struct {
	mu          sync.RWMutex
	swarmID     string
	persistence BlackboardPersistence
	entries     []BlackboardEntry
	byID        map[string]int
}

func NewBlackboardStore(swarmID string, persistence BlackboardPersistence) (*BlackboardStore, error) {
	s := &BlackboardStore{swarmID: strings.TrimSpace(swarmID), persistence: persistence}
	if persistence != nil {
		loaded, err := persistence.LoadBlackboard(s.swarmID)
		if err != nil {
			return nil, fmt.Errorf("load blackboard for %q: %w", s.swarmID, err)
		}
		s.entries = loaded
		if len(loaded) > 0 {
			s.byID = make(map[string]int, len(loaded))
			for i := range loaded {
				if loaded[i].ID != "" {
					s.byID[loaded[i].ID] = i
				}
			}
		}
	}
	if s.byID == nil {
		s.byID = make(map[string]int)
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
		return CloneBlackboardEntry(s.entries[idx]), true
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
		hook(CloneBlackboardEntry(stored))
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
	for _, p := range []*string{&entry.Domain, &entry.Title, &entry.SupersedesID, &entry.EvidenceRef, &entry.Author, &entry.ID, &entry.SignerPublicID} {
		*p = strings.TrimSpace(*p)
	}
	var normFiles []string
	for _, f := range entry.Files {
		if norm := NormalizeBlackboardFilePath(f); norm != "" {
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
	persisted := CloneBlackboardEntry(entry)
	if s.persistence != nil {
		if err := s.persistence.AppendBlackboard(s.swarmID, persisted); err != nil {
			return BlackboardEntry{}, "", err
		}
	}
	s.byID[entry.ID] = len(s.entries)
	s.entries = append(s.entries, persisted)
	return CloneBlackboardEntry(persisted), entry.SwarmID, nil
}

func (s *BlackboardStore) Query(q BlackboardQuery) ([]BlackboardEntry, error) {
	if err := ValidateBlackboardQueryFilters(q); err != nil {
		return nil, err
	}
	if sqlP, ok := s.persistence.(state.IndexedBlackboardReader); ok && sqlP != nil && sqlP.SupportsIndexedBlackboard() {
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
			out = append(out, CloneBlackboardEntry(e))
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
	HashDomain     string   `json:"hash_domain"`
	SwarmID        string   `json:"swarm_id"`
	Seq            uint64   `json:"seq"`
	ID             string   `json:"id"`
	Kind           string   `json:"kind"`
	Domain         string   `json:"domain"`
	Files          []string `json:"files,omitempty"`
	Title          string   `json:"title"`
	Body           string   `json:"body"`
	Status         string   `json:"status"`
	SupersedesID   string   `json:"supersedes_id,omitempty"`
	EvidenceRef    string   `json:"evidence_ref,omitempty"`
	Author         string   `json:"author"`
	CreatedAtUTC   string   `json:"created_at_utc"`
	PrevSHA256     string   `json:"prev_sha256"`
	SignerPublicID string   `json:"signer_public_id,omitempty"`
	Signature      []byte   `json:"signature,omitempty"`
}

type canonicalBlackboardSignature struct {
	SwarmID        string   `json:"swarm_id"`
	ID             string   `json:"id"`
	Kind           string   `json:"kind"`
	Domain         string   `json:"domain"`
	Files          []string `json:"files,omitempty"`
	Title          string   `json:"title"`
	Body           string   `json:"body"`
	Status         string   `json:"status"`
	SupersedesID   string   `json:"supersedes_id,omitempty"`
	EvidenceRef    string   `json:"evidence_ref,omitempty"`
	Author         string   `json:"author"`
	CreatedAtUTC   string   `json:"created_at_utc"`
	SignerPublicID string   `json:"signer_public_id"`
}

func blackboardSignatureStatement(e BlackboardEntry) canonicalBlackboardSignature {
	var files []string
	if len(e.Files) > 0 {
		files = e.Files
	}
	return canonicalBlackboardSignature{
		SwarmID:        strings.TrimSpace(e.SwarmID),
		ID:             strings.TrimSpace(e.ID),
		Kind:           strings.ToLower(strings.TrimSpace(e.Kind)),
		Domain:         strings.TrimSpace(e.Domain),
		Files:          files,
		Title:          strings.TrimSpace(e.Title),
		Body:           e.Body,
		Status:         nonEmpty(strings.ToLower(strings.TrimSpace(e.Status)), BlackboardStatusOpen),
		SupersedesID:   strings.TrimSpace(e.SupersedesID),
		EvidenceRef:    strings.TrimSpace(e.EvidenceRef),
		Author:         strings.TrimSpace(e.Author),
		CreatedAtUTC:   e.CreatedAt.UTC().Round(0).Format(time.RFC3339Nano),
		SignerPublicID: strings.TrimSpace(e.SignerPublicID),
	}
}

// SignBlackboardEntry attaches an Ed25519 signature over the canonical entry fields.
func SignBlackboardEntry(e *BlackboardEntry, key nex.Identity, pub nex.Public) error {
	if e == nil || strings.TrimSpace(e.ID) == "" {
		return errors.New("blackboard: entry ID required before signing")
	}
	e.SignerPublicID = pub.ID()
	e.Signature = nex.Sign(key, BlackboardSignatureDomain, blackboardSignatureStatement(*e))
	return nil
}

// VerifyBlackboardEntrySignature verifies an entry's Ed25519 signature against pub.
func VerifyBlackboardEntrySignature(e BlackboardEntry, pub nex.Public) error {
	if strings.TrimSpace(e.SignerPublicID) == "" || len(e.Signature) == 0 {
		return errors.New("blackboard: entry is not signed")
	}
	if pub.ID() != e.SignerPublicID {
		return fmt.Errorf("blackboard: signer public ID mismatch (entry=%s, pub=%s)", e.SignerPublicID, pub.ID())
	}
	return nex.Verify(pub, BlackboardSignatureDomain, blackboardSignatureStatement(e), e.Signature)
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
		SignerPublicID: e.SignerPublicID, Signature: e.Signature,
	})
	if err != nil {
		panic(fmt.Sprintf("blackboard: cannot marshal canonical entry: %v", err))
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func FilterBlackboardEntries(entries []BlackboardEntry, q BlackboardQuery) []BlackboardEntry {
	return model.FilterBlackboardEntries(entries, q)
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

func ValidateBlackboardQueryFilters(q BlackboardQuery) error {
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

func NormalizeBlackboardFilePath(p string) string { return model.NormalizeBlackboardFilePath(p) }

func CloneBlackboardEntry(e BlackboardEntry) BlackboardEntry { return model.CloneBlackboardEntry(e) }
func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}
