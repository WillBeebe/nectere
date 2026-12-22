package mcp

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

// CursorTicketDefaultTTL is the lifetime of a single-use Cursor pre-tool fallback ticket.
const (
	CursorTicketDefaultTTL = 30 * time.Second
	CursorTicketMaxEntries = 2048
)

type sidecarTokenAuthCtxKey struct{}

// WithSidecarTokenAuth marks ctx as originating from a loopback HTTP request
// authenticated directly with the X-Sidecar-Token header (and not a member-scoped
// exec bearer token). Only calls carrying this marker may consume single-use
// Cursor pre-tool hook tickets.
func WithSidecarTokenAuth(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, sidecarTokenAuthCtxKey{}, true)
}

func isSidecarTokenAuth(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	ok, _ := ctx.Value(sidecarTokenAuthCtxKey{}).(bool)
	return ok
}

// CursorPreToolTicket describes a single-use Cursor preToolUse/beforeMCPExecution
// fallback identity ticket registered over X-Sidecar-Token-authenticated
// POST /api/hooks/cursor-pre-tool.
type CursorPreToolTicket struct {
	ConversationID     string
	RootConversationID string
	ToolName           string
	ArgsSHA256         string
	AltArgsSHA256      string
	GenerationID       string
	ToolUseID          string
	WorkspacePaths     []string
}

// CursorTicketIdentity is the verified caller identity returned on atomic
// single-use consumption of a CursorPreToolTicket.
type CursorTicketIdentity struct {
	ConversationID     string
	RootConversationID string
	WorkspacePaths     []string
}

type cursorTicketKey struct {
	tool string
	hash string
}

type cursorTicketEntry struct {
	primaryKey cursorTicketKey
	altKey     cursorTicketKey
	identity   CursorTicketIdentity
	expiresAt  time.Time
}

// CursorTicketStore stores bounded-LRU, TTL-bounded, single-use
// (normalizedTool, canonicalArgsSHA256) -> {convID, rootConvID} tickets for
// interactive Cursor sessions when Cursor strips undeclared _caller_* keys from
// preToolUse.updated_input.
type CursorTicketStore struct {
	mu         sync.Mutex
	ttl        time.Duration
	maxEntries int
	nowFn      func() time.Time
	byKey      map[cursorTicketKey]*list.Element
	order      *list.List
}

// NewCursorTicketStore constructs a bounded LRU single-use ticket store.
// Non-positive ttl/maxEntries fall back to CursorTicketDefaultTTL/CursorTicketMaxEntries;
// nil nowFn defaults to time.Now.
func NewCursorTicketStore(ttl time.Duration, maxEntries int, nowFn func() time.Time) *CursorTicketStore {
	if ttl <= 0 {
		ttl = CursorTicketDefaultTTL
	}
	if maxEntries <= 0 {
		maxEntries = CursorTicketMaxEntries
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	return &CursorTicketStore{
		ttl:        ttl,
		maxEntries: maxEntries,
		nowFn:      nowFn,
		byKey:      make(map[cursorTicketKey]*list.Element),
		order:      list.New(),
	}
}

// NormalizeCursorTicketToolName canonicalizes Cursor/Antigravity/Codex MCP tool names
// (e.g. "MCP:nex_workspace", "mcp__nectere__nex_board_post", "nectere:nex_wait",
// "mcp_nectere_nectere_nex_work_report") to the bare Nectere tool name.
func NormalizeCursorTicketToolName(name string) string {
	n := strings.TrimSpace(name)
	if n == "" {
		return ""
	}
	if len(n) >= 4 && strings.EqualFold(n[:4], "mcp:") {
		n = strings.TrimSpace(n[4:])
	}
	if strings.HasPrefix(strings.ToLower(n), "mcp__") {
		if idx := strings.LastIndex(n, "__"); idx >= 0 && idx+2 < len(n) {
			n = n[idx+2:]
		}
	}
	if idx := strings.LastIndexAny(n, ":/"); idx >= 0 && idx+1 < len(n) {
		n = n[idx+1:]
	}
	return NormalizeToolName(n)
}

func normalizeSHA256Hex(raw string) (string, bool) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if len(s) != 64 {
		return "", false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return "", false
		}
	}
	return s, true
}

func stripCallerFieldsForHash(src map[string]any) map[string]any {
	if len(src) == 0 {
		return map[string]any{}
	}
	out := make(map[string]any, len(src))
	for k, v := range src {
		if strings.HasPrefix(k, "_caller_") {
			continue
		}
		if sub, ok := v.(map[string]any); ok && k == "Arguments" {
			out[k] = stripCallerFieldsForHash(sub)
			continue
		}
		out[k] = v
	}
	return out
}

// CanonicalArgsSHA256 returns the lowercase SHA-256 hex digest of Go-canonical
// json.Marshal(args minus _caller_*), matching cmd/nectere-hook/cursor.go.
func CanonicalArgsSHA256(args map[string]any) string {
	cleaned := stripCallerFieldsForHash(args)
	if cleaned == nil {
		cleaned = map[string]any{}
	}
	b, err := json.Marshal(cleaned)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func (s *CursorTicketStore) ensureInitLocked() {
	if s.ttl <= 0 {
		s.ttl = CursorTicketDefaultTTL
	}
	if s.maxEntries <= 0 {
		s.maxEntries = CursorTicketMaxEntries
	}
	if s.nowFn == nil {
		s.nowFn = time.Now
	}
	if s.byKey == nil {
		s.byKey = make(map[cursorTicketKey]*list.Element)
	}
	if s.order == nil {
		s.order = list.New()
	}
}

func (s *CursorTicketStore) removeElemLocked(elem *list.Element) {
	if elem == nil {
		return
	}
	s.order.Remove(elem)
	if ent, ok := elem.Value.(*cursorTicketEntry); ok && ent != nil {
		if s.byKey[ent.primaryKey] == elem {
			delete(s.byKey, ent.primaryKey)
		}
		if ent.altKey.hash != "" && s.byKey[ent.altKey] == elem {
			delete(s.byKey, ent.altKey)
		}
	}
}

func (s *CursorTicketStore) pruneExpiredLocked(now time.Time) {
	for elem := s.order.Back(); elem != nil; {
		prev := elem.Prev()
		ent, _ := elem.Value.(*cursorTicketEntry)
		if ent == nil || !now.Before(ent.expiresAt) {
			s.removeElemLocked(elem)
			elem = prev
			continue
		}
		break
	}
}

// Store validates and inserts a single-use Cursor ticket into the bounded LRU.
// If AltArgsSHA256 is provided, both digests alias the same single-use entry so
// consuming either digest atomically invalidates both.
func (s *CursorTicketStore) Store(t CursorPreToolTicket) error {
	if s == nil {
		return errors.New("cursor ticket store unavailable")
	}
	convID := strings.TrimSpace(t.ConversationID)
	if convID == "" || activeconv.IsSyntheticConvID(convID) {
		return errors.New("conversation_id must be a non-empty non-synthetic conversation ID")
	}
	tool := NormalizeCursorTicketToolName(t.ToolName)
	if tool == "" {
		return errors.New("tool_name is required")
	}
	primaryHash, ok := normalizeSHA256Hex(t.ArgsSHA256)
	if !ok {
		return errors.New("args_sha256 must be a valid 64-char hex SHA-256 digest")
	}
	altHash := ""
	if rawAlt := strings.TrimSpace(t.AltArgsSHA256); rawAlt != "" {
		h, ok := normalizeSHA256Hex(rawAlt)
		if !ok {
			return errors.New("alt_args_sha256 must be a valid 64-char hex SHA-256 digest")
		}
		if h != primaryHash {
			altHash = h
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.ensureInitLocked()

	now := s.nowFn()
	s.pruneExpiredLocked(now)

	pk := cursorTicketKey{tool: tool, hash: primaryHash}
	var ak cursorTicketKey
	if altHash != "" {
		ak = cursorTicketKey{tool: tool, hash: altHash}
	}
	if old := s.byKey[pk]; old != nil {
		s.removeElemLocked(old)
	}
	if ak.hash != "" {
		if old := s.byKey[ak]; old != nil {
			s.removeElemLocked(old)
		}
	}
	for s.order.Len() >= s.maxEntries {
		oldest := s.order.Back()
		if oldest == nil {
			break
		}
		s.removeElemLocked(oldest)
	}

	ent := &cursorTicketEntry{
		primaryKey: pk,
		altKey:     ak,
		identity: CursorTicketIdentity{
			ConversationID:     convID,
			RootConversationID: strings.TrimSpace(t.RootConversationID),
			WorkspacePaths:     slices.Clone(t.WorkspacePaths),
		},
		expiresAt: now.Add(s.ttl),
	}
	elem := s.order.PushFront(ent)
	s.byKey[pk] = elem
	if ak.hash != "" {
		s.byKey[ak] = elem
	}
	return nil
}

// Consume atomically pops and deletes a live single-use ticket matching
// (normalizedTool, argsSHA256), returning false on missing, mismatched,
// already-consumed, or expired tickets.
func (s *CursorTicketStore) Consume(toolName, argsSHA256 string) (CursorTicketIdentity, bool) {
	if s == nil {
		return CursorTicketIdentity{}, false
	}
	tool := NormalizeCursorTicketToolName(toolName)
	hash, ok := normalizeSHA256Hex(argsSHA256)
	if tool == "" || !ok {
		return CursorTicketIdentity{}, false
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.order == nil || len(s.byKey) == 0 {
		return CursorTicketIdentity{}, false
	}
	if s.nowFn == nil {
		s.nowFn = time.Now
	}
	now := s.nowFn()
	s.pruneExpiredLocked(now)

	elem := s.byKey[cursorTicketKey{tool: tool, hash: hash}]
	if elem == nil {
		return CursorTicketIdentity{}, false
	}
	ent, _ := elem.Value.(*cursorTicketEntry)
	s.removeElemLocked(elem)
	if ent == nil || !now.Before(ent.expiresAt) {
		return CursorTicketIdentity{}, false
	}
	id := ent.identity
	if len(id.WorkspacePaths) > 0 {
		id.WorkspacePaths = slices.Clone(id.WorkspacePaths)
	}
	return id, true
}

// Len returns the number of currently stored (possibly unpruned) ticket entries.
func (s *CursorTicketStore) Len() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.order == nil {
		return 0
	}
	return s.order.Len()
}
