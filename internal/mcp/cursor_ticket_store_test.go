package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func TestCursorTicketStore_MintConsumeReplayAltHashTTLEvictionAndRace(t *testing.T) {
	now := time.Date(2026, 12, 12, 16, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	// Nil receiver fails closed cleanly.
	var nilStore *CursorTicketStore
	validHash := CanonicalArgsSHA256(map[string]any{"text": "hello"})
	if err := nilStore.Store(CursorPreToolTicket{
		ConversationID: "conv-1",
		ToolName:       "nex_board_post",
		ArgsSHA256:     validHash,
	}); err == nil {
		t.Fatal("nilStore.Store unexpectedly succeeded")
	}
	if _, ok := nilStore.Consume("nex_board_post", validHash); ok {
		t.Fatal("nilStore.Consume unexpectedly succeeded")
	}
	if nilStore.Len() != 0 {
		t.Fatalf("nilStore.Len() = %d, want 0", nilStore.Len())
	}

	store := NewCursorTicketStore(30*time.Second, 3, clock)

	// 1. Validation rejects invalid tickets fail-closed.
	for _, bad := range []CursorPreToolTicket{
		{ConversationID: "", ToolName: "nex_board_post", ArgsSHA256: validHash},
		{ConversationID: "exec:swm-1:w1", ToolName: "nex_board_post", ArgsSHA256: validHash},
		{ConversationID: "comlink:peer-1", ToolName: "nex_board_post", ArgsSHA256: validHash},
		{ConversationID: "conv-1", ToolName: "", ArgsSHA256: validHash},
		{ConversationID: "conv-1", ToolName: "nex_board_post", ArgsSHA256: "not-a-sha256"},
		{ConversationID: "conv-1", ToolName: "nex_board_post", ArgsSHA256: strings.Repeat("g", 64)},
		{ConversationID: "conv-1", ToolName: "nex_board_post", ArgsSHA256: validHash, AltArgsSHA256: "zzzz"},
	} {
		if err := store.Store(bad); err == nil {
			t.Fatalf("expected validation error for ticket %+v", bad)
		}
	}

	// 2. Tool name normalization + single-use consumption + replay rejection.
	if err := store.Store(CursorPreToolTicket{
		ConversationID:     "conv-cur-1",
		RootConversationID: "conv-root-1",
		ToolName:           "mcp__nectere__nex_board_post",
		ArgsSHA256:         strings.ToUpper(validHash),
	}); err != nil {
		t.Fatalf("Store: %v", err)
	}
	// Wrong tool name must miss without consuming the valid ticket.
	if _, ok := store.Consume("nex_work_report", validHash); ok {
		t.Fatal("wrong tool name unexpectedly matched ticket")
	}
	// Wrong args hash must miss without consuming the valid ticket.
	wrongHash := CanonicalArgsSHA256(map[string]any{"text": "tampered"})
	if _, ok := store.Consume("nex_board_post", wrongHash); ok {
		t.Fatal("wrong args hash unexpectedly matched ticket")
	}
	// Exact normalized tool + digest consumes once.
	id, ok := store.Consume("MCP:nex_board_post", validHash)
	if !ok || id.ConversationID != "conv-cur-1" || id.RootConversationID != "conv-root-1" {
		t.Fatalf("Consume valid ticket failed: ok=%t id=%+v", ok, id)
	}
	// Replay must fail closed.
	if _, ok := store.Consume("nex_board_post", validHash); ok {
		t.Fatal("replayed ticket unexpectedly succeeded")
	}

	// 3. AltArgsSHA256 aliases the same single-use entry in both directions.
	hPrimary := CanonicalArgsSHA256(map[string]any{"action": "claim", "paths": []string{"a.go"}})
	hAlt := CanonicalArgsSHA256(map[string]any{"action": "claim", "paths": []string{"a.go"}, "workspace_uris": []string{"file:///ws"}})
	wsIn := []string{"/ws"}
	if err := store.Store(CursorPreToolTicket{
		ConversationID: "conv-cur-alt",
		ToolName:       "nectere:nex_workspace",
		ArgsSHA256:     hPrimary,
		AltArgsSHA256:  hAlt,
		WorkspacePaths: wsIn,
	}); err != nil {
		t.Fatalf("Store alt: %v", err)
	}
	// Mutating caller slice after Store must not mutate stored identity.
	wsIn[0] = "/mutated"
	idAlt, ok := store.Consume("nex_workspace", hAlt)
	if !ok || idAlt.ConversationID != "conv-cur-alt" || len(idAlt.WorkspacePaths) != 1 || idAlt.WorkspacePaths[0] != "/ws" {
		t.Fatalf("Consume alt failed: ok=%t id=%+v", ok, idAlt)
	}
	if _, ok := store.Consume("nex_workspace", hPrimary); ok {
		t.Fatal("primary hash survived after alt hash consumption")
	}

	// Reverse direction: consuming primary invalidates alt.
	if err := store.Store(CursorPreToolTicket{
		ConversationID: "conv-cur-prim",
		ToolName:       "nex_workspace",
		ArgsSHA256:     hPrimary,
		AltArgsSHA256:  hAlt,
	}); err != nil {
		t.Fatalf("Store primary/alt: %v", err)
	}
	if idPrim, ok := store.Consume("mcp_nectere_nectere_nex_workspace", hPrimary); !ok || idPrim.ConversationID != "conv-cur-prim" {
		t.Fatalf("Consume primary failed: ok=%t id=%+v", ok, idPrim)
	}
	if _, ok := store.Consume("nex_workspace", hAlt); ok {
		t.Fatal("alt hash survived after primary hash consumption")
	}

	// 4. Exact 30s TTL expiry fails closed.
	hTTL := CanonicalArgsSHA256(map[string]any{"text": "ttl-test"})
	if err := store.Store(CursorPreToolTicket{
		ConversationID: "conv-ttl",
		ToolName:       "nex_board_post",
		ArgsSHA256:     hTTL,
	}); err != nil {
		t.Fatalf("Store ttl: %v", err)
	}
	advance(29 * time.Second)
	// Still alive at 29s; insert another and advance 1s to hit exact 30s on hTTL.
	hFresh := CanonicalArgsSHA256(map[string]any{"text": "fresh-test"})
	if err := store.Store(CursorPreToolTicket{
		ConversationID: "conv-fresh",
		ToolName:       "nex_board_post",
		ArgsSHA256:     hFresh,
	}); err != nil {
		t.Fatalf("Store fresh: %v", err)
	}
	advance(1 * time.Second)
	if _, ok := store.Consume("nex_board_post", hTTL); ok {
		t.Fatal("expired ticket at exact 30s boundary unexpectedly succeeded")
	}
	if idFresh, ok := store.Consume("nex_board_post", hFresh); !ok || idFresh.ConversationID != "conv-fresh" {
		t.Fatalf("non-expired ticket failed: ok=%t id=%+v", ok, idFresh)
	}

	// 5. Bounded LRU eviction (maxEntries=3): inserting 4th evicts oldest + its alt hash.
	var hashes [4]string
	for i := 0; i < 4; i++ {
		hashes[i] = CanonicalArgsSHA256(map[string]any{"i": i})
		alt := ""
		if i == 0 {
			alt = CanonicalArgsSHA256(map[string]any{"i": i, "alt": true})
		}
		if err := store.Store(CursorPreToolTicket{
			ConversationID: fmt.Sprintf("conv-lru-%d", i),
			ToolName:       "nex_board_post",
			ArgsSHA256:     hashes[i],
			AltArgsSHA256:  alt,
		}); err != nil {
			t.Fatalf("Store lru %d: %v", i, err)
		}
	}
	if store.Len() != 3 {
		t.Fatalf("store.Len() = %d, want 3", store.Len())
	}
	if _, ok := store.Consume("nex_board_post", hashes[0]); ok {
		t.Fatal("oldest LRU entry was not evicted")
	}
	if _, ok := store.Consume("nex_board_post", CanonicalArgsSHA256(map[string]any{"i": 0, "alt": true})); ok {
		t.Fatal("oldest LRU entry alt hash was not evicted")
	}
	for i := 1; i < 4; i++ {
		if _, ok := store.Consume("nex_board_post", hashes[i]); !ok {
			t.Fatalf("expected entry %d to remain in LRU", i)
		}
	}

	// 6. Concurrent single-use race: 32 goroutines racing on 1 ticket -> exactly 1 winner.
	hRace := CanonicalArgsSHA256(map[string]any{"race": true})
	if err := store.Store(CursorPreToolTicket{
		ConversationID: "conv-race",
		ToolName:       "nex_board_post",
		ArgsSHA256:     hRace,
	}); err != nil {
		t.Fatalf("Store race: %v", err)
	}
	const racers = 32
	var wins atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if id, ok := store.Consume("nex_board_post", hRace); ok && id.ConversationID == "conv-race" {
				wins.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("concurrent Consume wins = %d, want 1", wins.Load())
	}

	// 7. Zero-value CursorTicketStore initializes lazily with defaults.
	var lazyStore CursorTicketStore
	if err := lazyStore.Store(CursorPreToolTicket{
		ConversationID: "conv-lazy",
		ToolName:       "nex_wait",
		ArgsSHA256:     validHash,
	}); err != nil {
		t.Fatalf("lazyStore.Store: %v", err)
	}
	if lazyStore.Len() != 1 {
		t.Fatalf("lazyStore.Len() = %d, want 1", lazyStore.Len())
	}
	if id, ok := lazyStore.Consume("nectere/nex_wait", validHash); !ok || id.ConversationID != "conv-lazy" {
		t.Fatalf("lazyStore.Consume failed: ok=%t id=%+v", ok, id)
	}
}

func TestCursorTicket_NormalizeToolName(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"   ", ""},
		{"nex_board_post", "nex_board_post"},
		{"MCP:nex_workspace", "nex_workspace"},
		{"mcp: nectere:nex_wait", "nex_wait"},
		{"mcp__nectere__nex_board_post", "nex_board_post"},
		{"nectere/nex_task_claim", "nex_task_claim"},
		{"mcp_nectere_nex_work_report", "nex_work_report"},
		{"mcp_nectere_nectere_nex_work_report", "nex_work_report"},
	}
	for _, tc := range cases {
		if got := NormalizeCursorTicketToolName(tc.in); got != tc.want {
			t.Errorf("NormalizeCursorTicketToolName(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestCanonicalArgsSHA256_StripsCallerFieldsAndNestedArguments(t *testing.T) {
	// Empty and nil maps hash identically to "{}".
	emptySum := sha256.Sum256([]byte("{}"))
	wantEmpty := hex.EncodeToString(emptySum[:])
	if got := CanonicalArgsSHA256(nil); got != wantEmpty {
		t.Fatalf("CanonicalArgsSHA256(nil) = %q, want %q", got, wantEmpty)
	}
	if got := CanonicalArgsSHA256(map[string]any{}); got != wantEmpty {
		t.Fatalf("CanonicalArgsSHA256({}) = %q, want %q", got, wantEmpty)
	}

	// Stripping all _caller_* keys (and nested Arguments._caller_*) produces identical digest.
	cleanArgs := map[string]any{
		"action": "claim",
		"paths":  []string{"internal/server/server.go"},
		"Arguments": map[string]any{
			"task_name": "t5",
		},
	}
	rawJSON, _ := json.Marshal(cleanArgs)
	sum := sha256.Sum256(rawJSON)
	want := hex.EncodeToString(sum[:])

	dirtyArgs := map[string]any{
		"paths":                         []any{"internal/server/server.go"},
		"action":                        "claim",
		activeconv.CallerConvField:      "spoof-conv",
		activeconv.CallerStepField:      99,
		activeconv.CallerSigField:       "forged-sig",
		activeconv.CallerRootConvField:  "spoof-root",
		activeconv.CallerExecTokenField: "nexexec1.spoof",
		"_caller_custom":                "strip-me",
		"Arguments": map[string]any{
			"task_name":                "t5",
			activeconv.CallerConvField: "nested-spoof",
			"_caller_nested_extra":     true,
		},
	}
	if got := CanonicalArgsSHA256(dirtyArgs); got != want {
		t.Fatalf("CanonicalArgsSHA256(dirtyArgs) = %q, want %q", got, want)
	}
	// Ensure CanonicalArgsSHA256 does not mutate caller's map.
	if _, exists := dirtyArgs[activeconv.CallerConvField]; !exists {
		t.Fatal("CanonicalArgsSHA256 unexpectedly mutated top-level input map")
	}
	if nested, _ := dirtyArgs["Arguments"].(map[string]any); nested[activeconv.CallerConvField] != "nested-spoof" {
		t.Fatal("CanonicalArgsSHA256 unexpectedly mutated nested Arguments map")
	}
}

func TestSidecarTokenAuth_ContextPropagation(t *testing.T) {
	if isSidecarTokenAuth(nil) {
		t.Fatal("isSidecarTokenAuth(nil) = true, want false")
	}
	if isSidecarTokenAuth(context.Background()) {
		t.Fatal("isSidecarTokenAuth(Background) = true, want false")
	}
	fromNil := WithSidecarTokenAuth(nil)
	if !isSidecarTokenAuth(fromNil) {
		t.Fatal("isSidecarTokenAuth(WithSidecarTokenAuth(nil)) = false, want true")
	}
	ctx := WithSidecarTokenAuth(context.Background())
	if !isSidecarTokenAuth(ctx) {
		t.Fatal("isSidecarTokenAuth(WithSidecarTokenAuth(Background)) = false, want true")
	}
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	if !isSidecarTokenAuth(child) {
		t.Fatal("derived context lost sidecar token auth marker")
	}
}
