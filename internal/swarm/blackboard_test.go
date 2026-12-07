package swarm

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestBlackboardHashChainAndAncestorQuery(t *testing.T) {
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "root", "blackboard.jsonl")

	store, err := OpenJSONLBlackboardStore("swm-root", jsonlPath)
	if err != nil {
		t.Fatalf("OpenJSONLBlackboardStore: %v", err)
	}

	t0 := time.Date(2026, 12, 7, 5, 0, 0, 0, time.UTC)

	e1, err := store.Put(BlackboardEntry{
		ID:        "c-auth-1",
		Kind:      BlackboardKindContract,
		Domain:    "auth",
		Files:     []string{"./internal/auth/token.go", "internal/auth/verify.go"},
		Title:     "Token signer must preserve key ID",
		Body:      "v1 contract body",
		Status:    BlackboardStatusOpen,
		Author:    "w-auth",
		CreatedAt: t0,
	})
	if err != nil {
		t.Fatalf("Put e1: %v", err)
	}
	if e1.Seq != 1 || e1.PrevSHA256 != "" || len(e1.EntrySHA256) != 64 {
		t.Fatalf("unexpected e1 chain metadata: %+v", e1)
	}

	// Duplicate ID must be rejected with ErrDuplicateBlackboardID without modifying store.
	if _, err := store.Put(BlackboardEntry{
		ID:     "c-auth-1",
		Kind:   BlackboardKindContract,
		Domain: "auth",
		Title:  "Duplicate",
		Body:   "should fail",
		Author: "w-auth",
	}); !errors.Is(err, ErrDuplicateBlackboardID) {
		t.Fatalf("expected ErrDuplicateBlackboardID, got %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("expected Len=1 after rejected duplicate, got %d", store.Len())
	}

	// Self-superseding must fail.
	if _, err := store.Put(BlackboardEntry{
		ID:           "c-self",
		Kind:         BlackboardKindContract,
		Domain:       "auth",
		Title:        "Self",
		SupersedesID: "c-self",
		Author:       "w-auth",
	}); err == nil {
		t.Fatal("expected error when entry supersedes itself")
	}

	// Revision uses a new ID pointing to the prior entry via SupersedesID.
	e2, err := store.Put(BlackboardEntry{
		ID:           "c-auth-2",
		Kind:         BlackboardKindContract,
		Domain:       "auth",
		Files:        []string{"internal/auth/token.go"},
		Title:        "Token signer must preserve key ID + audience",
		Body:         "v2 revised contract body",
		Status:       BlackboardStatusConfirmed,
		SupersedesID: "c-auth-1",
		EvidenceRef:  "sha256:abc123",
		Author:       "w-auth",
		CreatedAt:    t0.Add(time.Second),
	})
	if err != nil {
		t.Fatalf("Put e2: %v", err)
	}
	if e2.Seq != 2 || e2.PrevSHA256 != e1.EntrySHA256 || e2.SupersedesID != "c-auth-1" {
		t.Fatalf("unexpected e2 linkage: %+v (e1=%+v)", e2, e1)
	}

	e3, err := store.Put(BlackboardEntry{
		ID:        "h-sqlite-1",
		Kind:      BlackboardKindHazard,
		Domain:    "storage",
		Files:     []string{"internal/swarm/store.go"},
		Title:     "Avoid nested write transactions",
		Body:      "Single writer connection",
		Status:    BlackboardStatusOpen,
		Author:    "w-db",
		CreatedAt: t0.Add(2 * time.Second),
	})
	if err != nil {
		t.Fatalf("Put e3: %v", err)
	}

	e4, err := store.Put(BlackboardEntry{
		ID:        "f-ui-1",
		Kind:      BlackboardKindFinding,
		Domain:    "ui",
		Files:     []string{"internal/server/assets/js/05_swarm.js"},
		Title:     "Tree badge layout finding",
		Body:      "Fits cleanly",
		Status:    BlackboardStatusResolved,
		Author:    "w-ui",
		CreatedAt: t0.Add(3 * time.Second),
	})
	if err != nil {
		t.Fatalf("Put e4: %v", err)
	}

	e5, err := store.Put(BlackboardEntry{
		ID:        "r-mcp-1",
		Kind:      BlackboardKindInterfaceReservation,
		Domain:    "mcp",
		Files:     []string{"internal/mcp/tools.go"},
		Title:     "Reserve nex_blackboard_put schema",
		Body:      "Reserving tool registration",
		Status:    BlackboardStatusConfirmed,
		Author:    "w-mcp",
		CreatedAt: t0.Add(4 * time.Second),
	})
	if err != nil {
		t.Fatalf("Put e5: %v", err)
	}
	_ = e5

	if err := store.VerifyChain(); err != nil {
		t.Fatalf("VerifyChain before reload: %v", err)
	}

	// Verify 0600 file permissions on blackboard.jsonl.
	info, err := os.Stat(jsonlPath)
	if err != nil {
		t.Fatalf("stat blackboard.jsonl: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("blackboard.jsonl permissions = %04o, want 0600", perm)
	}

	// Reload into a fresh BlackboardStore and re-verify chain & duplicate rejection.
	reloaded, err := OpenJSONLBlackboardStore("swm-root", jsonlPath)
	if err != nil {
		t.Fatalf("reload OpenJSONLBlackboardStore: %v", err)
	}
	if reloaded.Len() != 5 {
		t.Fatalf("reloaded Len = %d, want 5", reloaded.Len())
	}
	if err := reloaded.VerifyChain(); err != nil {
		t.Fatalf("VerifyChain after reload: %v", err)
	}
	if _, err := reloaded.Put(BlackboardEntry{
		ID:     "c-auth-2",
		Kind:   BlackboardKindContract,
		Domain: "auth",
		Title:  "Dup after reload",
		Author: "w-auth",
	}); !errors.Is(err, ErrDuplicateBlackboardID) {
		t.Fatalf("expected ErrDuplicateBlackboardID after reload, got %v", err)
	}

	// Multi-filter queries: Kind, Domain, Status, FilePrefix, SinceSeq, Limit.
	got, err := reloaded.Query(BlackboardQuery{
		Kind:       BlackboardKindContract,
		Domain:     "auth",
		Status:     BlackboardStatusConfirmed,
		FilePrefix: "./internal/auth/",
		SinceSeq:   1,
		Limit:      5,
	})
	if err != nil {
		t.Fatalf("Query multi-filter: %v", err)
	}
	if len(got) != 1 || got[0].ID != "c-auth-2" {
		t.Fatalf("Query multi-filter got %+v, want [c-auth-2]", got)
	}

	gotLimited, err := reloaded.Query(BlackboardQuery{SinceSeq: 1, Limit: 2})
	if err != nil {
		t.Fatalf("Query SinceSeq+Limit: %v", err)
	}
	if len(gotLimited) != 2 || gotLimited[0].Seq != 2 || gotLimited[1].Seq != 3 {
		t.Fatalf("Query SinceSeq+Limit got seqs %+v, want [2, 3]", gotLimited)
	}

	// Verify JSONL persistence QueryBlackboard directly.
	p := NewJSONLBlackboardPersistence(jsonlPath)
	pq, err := p.QueryBlackboard("swm-root", BlackboardQuery{Kind: BlackboardKindHazard, FilePrefix: "internal/swarm"})
	if err != nil {
		t.Fatalf("JSONL QueryBlackboard: %v", err)
	}
	if len(pq) != 1 || pq[0].ID != e3.ID {
		t.Fatalf("JSONL QueryBlackboard got %+v, want [%s]", pq, e3.ID)
	}

	// SnapshotForKinds for seeding remote child swarms (contract + hazard only).
	snap := reloaded.SnapshotForKinds(BlackboardKindContract, BlackboardKindHazard)
	if len(snap) != 3 {
		t.Fatalf("SnapshotForKinds count = %d, want 3 (2 contracts + 1 hazard)", len(snap))
	}
	for _, item := range snap {
		if item.Kind != BlackboardKindContract && item.Kind != BlackboardKindHazard {
			t.Fatalf("SnapshotForKinds returned unexpected kind %q", item.Kind)
		}
	}

	// Ancestor merging across root -> child (with duplicate seeded entry deduplication).
	childStore, err := NewBlackboardStore("swm-child", nil)
	if err != nil {
		t.Fatalf("NewBlackboardStore child: %v", err)
	}
	childContract, err := childStore.Put(BlackboardEntry{
		ID:           "c-child-1",
		Kind:         BlackboardKindContract,
		Domain:       "auth",
		Files:        []string{"internal/auth/session.go"},
		Title:        "Child session TTL contract",
		Body:         "15m max idle",
		Status:       BlackboardStatusOpen,
		SupersedesID: "c-auth-2",
		Author:       "w-child",
		CreatedAt:    t0.Add(5 * time.Second),
	})
	if err != nil {
		t.Fatalf("child Put: %v", err)
	}

	// Pass seeded snapshot twice (simulating remote snapshot + parent walk overlap) plus child entries.
	merged := MergeAncestorEntries(
		BlackboardQuery{Kind: BlackboardKindContract, Domain: "auth"},
		snap,
		reloaded.Entries(),
		childStore.Entries(),
	)
	if len(merged) != 3 {
		t.Fatalf("MergeAncestorEntries len = %d, want 3 deduplicated contracts (got %+v)", len(merged), merged)
	}
	if merged[0].ID != "c-auth-1" || merged[1].ID != "c-auth-2" || merged[2].ID != childContract.ID {
		t.Fatalf("unexpected merged order: [%s, %s, %s]", merged[0].ID, merged[1].ID, merged[2].ID)
	}
	// Limit applies across merged deduplicated result.
	mergedLimited := MergeAncestorEntries(
		BlackboardQuery{Kind: BlackboardKindContract, Limit: 2},
		snap,
		childStore.Entries(),
	)
	if len(mergedLimited) != 2 || mergedLimited[0].ID != "c-auth-1" || mergedLimited[1].ID != "c-auth-2" {
		t.Fatalf("MergeAncestorEntries Limit=2 got %+v", mergedLimited)
	}

	// Verify tamper detection on JSONL reload.
	rawBytes, err := os.ReadFile(jsonlPath)
	if err != nil {
		t.Fatalf("ReadFile blackboard.jsonl: %v", err)
	}
	tampered := strings.Replace(string(rawBytes), "v1 contract body", "v1 TAMPERED body", 1)
	if tampered == string(rawBytes) {
		t.Fatal("failed to construct tampered JSONL")
	}
	tamperedPath := filepath.Join(dir, "tampered.jsonl")
	if err := os.WriteFile(tamperedPath, []byte(tampered), 0o600); err != nil {
		t.Fatalf("WriteFile tampered: %v", err)
	}
	tamperedStore, err := OpenJSONLBlackboardStore("swm-root", tamperedPath)
	if err != nil {
		t.Fatalf("OpenJSONLBlackboardStore tampered: %v", err)
	}
	if err := tamperedStore.VerifyChain(); !errors.Is(err, ErrBlackboardChainCorrupted) {
		t.Fatalf("expected ErrBlackboardChainCorrupted on content tamper, got %v", err)
	}

	// Verify tamper detection on direct chain slice mutations (Seq gap, PrevSHA256 break, EntrySHA256 break, dup ID).
	base := reloaded.Entries()
	cases := []struct {
		name   string
		mutate func([]BlackboardEntry)
	}{
		{
			name:   "broken_prev_sha256",
			mutate: func(es []BlackboardEntry) { es[1].PrevSHA256 = strings.Repeat("0", 64) },
		},
		{
			name:   "seq_gap",
			mutate: func(es []BlackboardEntry) { es[2].Seq = 99 },
		},
		{
			name:   "bad_entry_sha256",
			mutate: func(es []BlackboardEntry) { es[0].EntrySHA256 = strings.Repeat("a", 64) },
		},
		{
			name:   "wrong_swarm_id",
			mutate: func(es []BlackboardEntry) { es[0].SwarmID = "swm-other" },
		},
		{
			name:   "duplicate_id_in_chain",
			mutate: func(es []BlackboardEntry) { es[1].ID = es[0].ID },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cp := make([]BlackboardEntry, len(base))
			for i, e := range base {
				cp[i] = cloneBlackboardEntry(e)
			}
			tc.mutate(cp)
			if err := VerifyBlackboardChain(cp, "swm-root"); !errors.Is(err, ErrBlackboardChainCorrupted) {
				t.Fatalf("%s: expected ErrBlackboardChainCorrupted, got %v", tc.name, err)
			}
		})
	}
	_ = e4
}

func TestBlackboardValidationAndDefaults(t *testing.T) {
	if !errors.Is(ErrRemoteParentUnsupported, ErrRemoteParentUnsupported) {
		t.Fatal("ErrRemoteParentUnsupported sentinel broken")
	}

	for _, k := range []string{
		BlackboardKindFinding,
		BlackboardKindContract,
		BlackboardKindHazard,
		BlackboardKindInterfaceReservation,
	} {
		if !IsValidBlackboardKind(k) || ValidateBlackboardKind(k) != nil {
			t.Fatalf("expected valid kind %q", k)
		}
	}
	for _, bad := range []string{"", "unknown", "CONTRACT"} {
		if IsValidBlackboardKind(bad) || !errors.Is(ValidateBlackboardKind(bad), ErrInvalidBlackboardKind) {
			t.Fatalf("expected invalid kind error for %q", bad)
		}
	}

	for _, st := range []string{
		BlackboardStatusOpen,
		BlackboardStatusConfirmed,
		BlackboardStatusSuperseded,
		BlackboardStatusResolved,
	} {
		if !IsValidBlackboardStatus(st) || ValidateBlackboardStatus(st) != nil {
			t.Fatalf("expected valid status %q", st)
		}
	}
	for _, bad := range []string{"", "closed", "OPEN"} {
		if IsValidBlackboardStatus(bad) || !errors.Is(ValidateBlackboardStatus(bad), ErrInvalidBlackboardStatus) {
			t.Fatalf("expected invalid status error for %q", bad)
		}
	}

	store, err := NewBlackboardStore("swm-val", nil)
	if err != nil {
		t.Fatalf("NewBlackboardStore: %v", err)
	}

	if _, err := store.Put(BlackboardEntry{Kind: "bogus", Title: "x"}); !errors.Is(err, ErrInvalidBlackboardKind) {
		t.Fatalf("expected ErrInvalidBlackboardKind, got %v", err)
	}
	if _, err := store.Put(BlackboardEntry{Kind: BlackboardKindFinding, Status: "bogus", Title: "x"}); !errors.Is(err, ErrInvalidBlackboardStatus) {
		t.Fatalf("expected ErrInvalidBlackboardStatus, got %v", err)
	}
	if _, err := store.Put(BlackboardEntry{SwarmID: "swm-wrong", Kind: BlackboardKindFinding, Title: "x"}); err == nil {
		t.Fatal("expected swarm_id mismatch error")
	}

	// Default Status ("open") and auto-generated ID + slice copy isolation.
	files := []string{"internal/swarm/blackboard.go"}
	e, err := store.Put(BlackboardEntry{
		Kind:   BlackboardKindFinding,
		Domain: "core",
		Files:  files,
		Title:  "Auto ID and default status",
		Body:   "ok",
		Author: "w1",
	})
	if err != nil {
		t.Fatalf("Put default status & auto id: %v", err)
	}
	files[0] = "mutated/by/caller.go"
	if e.ID == "" || e.Status != BlackboardStatusOpen {
		t.Fatalf("unexpected defaults: %+v", e)
	}
	got, ok := store.GetByID(e.ID)
	if !ok || len(got.Files) != 1 || got.Files[0] != "internal/swarm/blackboard.go" {
		t.Fatalf("GetByID affected by caller mutation: %+v (ok=%v)", got, ok)
	}
	got.Files[0] = "mutated/after/get.go"
	if err := store.VerifyChain(); err != nil {
		t.Fatalf("VerifyChain affected by getter mutation: %v", err)
	}

	if _, err := store.Query(BlackboardQuery{Kind: "invalid"}); !errors.Is(err, ErrInvalidBlackboardKind) {
		t.Fatalf("expected ErrInvalidBlackboardKind on invalid query, got %v", err)
	}
	if _, err := store.Query(BlackboardQuery{Status: "invalid"}); !errors.Is(err, ErrInvalidBlackboardStatus) {
		t.Fatalf("expected ErrInvalidBlackboardStatus on invalid query, got %v", err)
	}
}

type mockBlackboardPersistence struct {
	mu      sync.Mutex
	entries []BlackboardEntry
	failErr error
}

func (m *mockBlackboardPersistence) LoadBlackboard(swarmID string) ([]BlackboardEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]BlackboardEntry, 0, len(m.entries))
	for _, e := range m.entries {
		if e.SwarmID == swarmID {
			out = append(out, cloneBlackboardEntry(e))
		}
	}
	return out, nil
}

func (m *mockBlackboardPersistence) AppendBlackboard(swarmID string, entry BlackboardEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failErr != nil {
		return m.failErr
	}
	m.entries = append(m.entries, cloneBlackboardEntry(entry))
	return nil
}

func (m *mockBlackboardPersistence) QueryBlackboard(swarmID string, q BlackboardQuery) ([]BlackboardEntry, error) {
	loaded, err := m.LoadBlackboard(swarmID)
	if err != nil {
		return nil, err
	}
	return FilterBlackboardEntries(loaded, q), nil
}

func TestBlackboardPersistenceHookAndFailureSafety(t *testing.T) {
	mock := &mockBlackboardPersistence{failErr: errors.New("sqlite busy")}
	store, err := NewBlackboardStore("swm-sql", mock)
	if err != nil {
		t.Fatalf("NewBlackboardStore: %v", err)
	}

	// Failed persistence append must not poison in-memory ID index or seq.
	if _, err := store.Put(BlackboardEntry{
		ID:     "e-retry",
		Kind:   BlackboardKindContract,
		Domain: "db",
		Title:  "Retryable entry",
		Author: "w-db",
	}); err == nil {
		t.Fatal("expected persistence error")
	}
	if store.Len() != 0 {
		t.Fatalf("expected Len=0 after failed append, got %d", store.Len())
	}

	mock.mu.Lock()
	mock.failErr = nil
	mock.mu.Unlock()

	e, err := store.Put(BlackboardEntry{
		ID:     "e-retry",
		Kind:   BlackboardKindContract,
		Domain: "db",
		Title:  "Retryable entry",
		Author: "w-db",
	})
	if err != nil {
		t.Fatalf("retry Put after persistence recovery: %v", err)
	}
	if e.Seq != 1 {
		t.Fatalf("expected Seq=1 after clean retry, got %d", e.Seq)
	}

	reopened, err := NewBlackboardStore("swm-sql", mock)
	if err != nil {
		t.Fatalf("reopen from mock persistence: %v", err)
	}
	if reopened.Len() != 1 {
		t.Fatalf("reopened Len = %d, want 1", reopened.Len())
	}
	if err := reopened.VerifyChain(); err != nil {
		t.Fatalf("reopened VerifyChain: %v", err)
	}
}

func TestBlackboardConcurrentPutQueryVerify(t *testing.T) {
	dir := t.TempDir()
	store, err := OpenJSONLBlackboardStore("swm-race", filepath.Join(dir, "blackboard.jsonl"))
	if err != nil {
		t.Fatalf("OpenJSONLBlackboardStore: %v", err)
	}

	const workers = 8
	const perWorker = 15

	var wg sync.WaitGroup
	errs := make(chan error, workers*perWorker)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				_, err := store.Put(BlackboardEntry{
					ID:     fmt.Sprintf("w%d-%d", wid, i),
					Kind:   BlackboardKindFinding,
					Domain: fmt.Sprintf("dom-%d", wid%3),
					Files:  []string{fmt.Sprintf("pkg/w%d/file_%d.go", wid, i)},
					Title:  "Concurrent finding",
					Body:   "payload",
					Author: fmt.Sprintf("worker-%d", wid),
				})
				if err != nil {
					errs <- err
					return
				}
				if _, err := store.Query(BlackboardQuery{Domain: "dom-0", Limit: 5}); err != nil {
					errs <- err
					return
				}
				_ = store.SnapshotForKinds(BlackboardKindFinding, BlackboardKindContract)
				_, _ = store.Head()
			}
		}(w)
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent error: %v", err)
	}

	wantTotal := workers * perWorker
	if store.Len() != wantTotal {
		t.Fatalf("Len = %d, want %d", store.Len(), wantTotal)
	}
	if err := store.VerifyChain(); err != nil {
		t.Fatalf("VerifyChain after concurrent puts: %v", err)
	}

	reloaded, err := OpenJSONLBlackboardStore("swm-race", filepath.Join(dir, "blackboard.jsonl"))
	if err != nil {
		t.Fatalf("reload concurrent jsonl: %v", err)
	}
	if reloaded.Len() != wantTotal {
		t.Fatalf("reloaded Len = %d, want %d", reloaded.Len(), wantTotal)
	}
	if err := reloaded.VerifyChain(); err != nil {
		t.Fatalf("reloaded VerifyChain: %v", err)
	}
}
