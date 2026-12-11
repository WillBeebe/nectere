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
	noErr(t, err, "OpenJSONLBlackboardStore")
	t0 := time.Date(2026, 12, 7, 5, 0, 0, 0, time.UTC)

	e1, err := store.Put(BlackboardEntry{
		ID: "c-auth-1", Kind: BlackboardKindContract, Domain: "auth",
		Files: []string{"./internal/auth/token.go", "internal/auth/verify.go"},
		Title: "Token signer must preserve key ID", Body: "v1 contract body",
		Status: BlackboardStatusOpen, Author: "w-auth", CreatedAt: t0,
	})
	noErr(t, err, "Put e1")
	wantTrue(t, e1.Seq == 1 && e1.PrevSHA256 == "" && len(e1.EntrySHA256) == 64, "unexpected e1: %+v", e1)

	_, dupErr := store.Put(BlackboardEntry{ID: "c-auth-1", Kind: BlackboardKindContract, Domain: "auth", Title: "Duplicate", Body: "should fail", Author: "w-auth"})
	wantTrue(t, errors.Is(dupErr, ErrDuplicateBlackboardID) && store.Len() == 1, "dupErr=%v len=%d", dupErr, store.Len())
	_, selfErr := store.Put(BlackboardEntry{ID: "c-self", Kind: BlackboardKindContract, Domain: "auth", Title: "Self", SupersedesID: "c-self", Author: "w-auth"})
	wantErr(t, selfErr)

	e2, err := store.Put(BlackboardEntry{
		ID: "c-auth-2", Kind: BlackboardKindContract, Domain: "auth", Files: []string{"internal/auth/token.go"},
		Title: "Token signer must preserve key ID + audience", Body: "v2 revised contract body",
		Status: BlackboardStatusConfirmed, SupersedesID: "c-auth-1", EvidenceRef: "sha256:abc123",
		Author: "w-auth", CreatedAt: t0.Add(time.Second),
	})
	noErr(t, err, "Put e2")
	wantTrue(t, e2.Seq == 2 && e2.PrevSHA256 == e1.EntrySHA256 && e2.SupersedesID == "c-auth-1", "e2 linkage: %+v", e2)

	e3, err := store.Put(BlackboardEntry{
		ID: "h-sqlite-1", Kind: BlackboardKindHazard, Domain: "storage", Files: []string{"internal/swarm/store.go"},
		Title: "Avoid nested write transactions", Body: "Single writer connection", Status: BlackboardStatusOpen, Author: "w-db", CreatedAt: t0.Add(2 * time.Second),
	})
	noErr(t, err, "Put e3")
	noErr(t, drop(store.Put(BlackboardEntry{
		ID: "f-ui-1", Kind: BlackboardKindFinding, Domain: "ui", Files: []string{"internal/server/assets/js/05_swarm.js"},
		Title: "Tree badge layout finding", Body: "Fits cleanly", Status: BlackboardStatusResolved, Author: "w-ui", CreatedAt: t0.Add(3 * time.Second),
	})), "Put e4")
	noErr(t, drop(store.Put(BlackboardEntry{
		ID: "r-mcp-1", Kind: BlackboardKindInterfaceReservation, Domain: "mcp", Files: []string{"internal/mcp/tools.go"},
		Title: "Reserve nex_blackboard_put schema", Body: "Reserving tool registration", Status: BlackboardStatusConfirmed, Author: "w-mcp", CreatedAt: t0.Add(4 * time.Second),
	})), "Put e5")
	noErr(t, store.VerifyChain(), "VerifyChain")

	info, err := os.Stat(jsonlPath)
	noErr(t, err, "stat blackboard.jsonl")
	wantEq(t, info.Mode().Perm(), os.FileMode(0o600), "file perm")

	reloaded, err := OpenJSONLBlackboardStore("swm-root", jsonlPath)
	noErr(t, err, "reload")
	wantEq(t, reloaded.Len(), 5, "reloaded Len")
	noErr(t, reloaded.VerifyChain(), "reloaded VerifyChain")
	_, dup2 := reloaded.Put(BlackboardEntry{ID: "c-auth-2", Kind: BlackboardKindContract, Domain: "auth", Title: "Dup", Author: "w-auth"})
	wantTrue(t, errors.Is(dup2, ErrDuplicateBlackboardID), "dup after reload: %v", dup2)

	got, err := reloaded.Query(BlackboardQuery{
		Kind: BlackboardKindContract, Domain: "auth", Status: BlackboardStatusConfirmed,
		FilePrefix: "./internal/auth/", SinceSeq: 1, Limit: 5,
	})
	noErr(t, err, "Query multi-filter")
	wantTrue(t, len(got) == 1 && got[0].ID == "c-auth-2", "multi-filter got %+v", got)

	gotLim, err := reloaded.Query(BlackboardQuery{SinceSeq: 1, Limit: 2})
	noErr(t, err, "Query limit")
	wantTrue(t, len(gotLim) == 2 && gotLim[0].Seq == 2 && gotLim[1].Seq == 3, "limit seqs: %+v", gotLim)

	pq, err := NewJSONLBlackboardPersistence(jsonlPath).QueryBlackboard("swm-root", BlackboardQuery{Kind: BlackboardKindHazard, FilePrefix: "internal/swarm"})
	noErr(t, err, "JSONL Query")
	wantTrue(t, len(pq) == 1 && pq[0].ID == e3.ID, "JSONL Query got %+v", pq)

	snap := reloaded.SnapshotForKinds(BlackboardKindContract, BlackboardKindHazard)
	wantEq(t, len(snap), 3, "SnapshotForKinds")
	for _, item := range snap {
		wantTrue(t, item.Kind == BlackboardKindContract || item.Kind == BlackboardKindHazard, "unexpected kind %q", item.Kind)
	}

	childStore, err := NewBlackboardStore("swm-child", nil)
	noErr(t, err, "NewBlackboardStore child")
	childContract, err := childStore.Put(BlackboardEntry{
		ID: "c-child-1", Kind: BlackboardKindContract, Domain: "auth", Files: []string{"internal/auth/session.go"},
		Title: "Child session TTL contract", Body: "15m max idle", Status: BlackboardStatusOpen, SupersedesID: "c-auth-2",
		Author: "w-child", CreatedAt: t0.Add(5 * time.Second),
	})
	noErr(t, err, "child Put")

	merged := MergeAncestorEntries(BlackboardQuery{Kind: BlackboardKindContract, Domain: "auth"}, snap, reloaded.Entries(), childStore.Entries())
	wantTrue(t, len(merged) == 3 && merged[0].ID == "c-auth-1" && merged[1].ID == "c-auth-2" && merged[2].ID == childContract.ID, "merged=%+v", merged)
	mergedLim := MergeAncestorEntries(BlackboardQuery{Kind: BlackboardKindContract, Limit: 2}, snap, childStore.Entries())
	wantTrue(t, len(mergedLim) == 2 && mergedLim[0].ID == "c-auth-1" && mergedLim[1].ID == "c-auth-2", "mergedLim=%+v", mergedLim)

	rawBytes, err := os.ReadFile(jsonlPath)
	noErr(t, err, "read jsonl")
	tampered := strings.Replace(string(rawBytes), "v1 contract body", "v1 TAMPERED body", 1)
	wantTrue(t, tampered != string(rawBytes), "failed to construct tampered JSONL")
	tamperedPath := filepath.Join(dir, "tampered.jsonl")
	writeTestFile(t, tamperedPath, tampered)
	tamperedStore, err := OpenJSONLBlackboardStore("swm-root", tamperedPath)
	noErr(t, err, "open tampered")
	wantTrue(t, errors.Is(tamperedStore.VerifyChain(), ErrBlackboardChainCorrupted), "expected ErrBlackboardChainCorrupted")

	base := reloaded.Entries()
	for _, tc := range []struct {
		name   string
		mutate func([]BlackboardEntry)
	}{
		{"broken_prev_sha256", func(es []BlackboardEntry) { es[1].PrevSHA256 = strings.Repeat("0", 64) }},
		{"seq_gap", func(es []BlackboardEntry) { es[2].Seq = 99 }},
		{"bad_entry_sha256", func(es []BlackboardEntry) { es[0].EntrySHA256 = strings.Repeat("a", 64) }},
		{"wrong_swarm_id", func(es []BlackboardEntry) { es[0].SwarmID = "swm-other" }},
		{"duplicate_id_in_chain", func(es []BlackboardEntry) { es[1].ID = es[0].ID }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cp := make([]BlackboardEntry, len(base))
			for i, e := range base {
				cp[i] = cloneBlackboardEntry(e)
			}
			tc.mutate(cp)
			wantTrue(t, errors.Is(VerifyBlackboardChain(cp, "swm-root"), ErrBlackboardChainCorrupted), "%s failed", tc.name)
		})
	}
}

func TestBlackboardValidationAndDefaults(t *testing.T) {
	wantTrue(t, errors.Is(ErrRemoteParentUnsupported, ErrRemoteParentUnsupported), "sentinel broken")
	for _, k := range []string{BlackboardKindFinding, BlackboardKindContract, BlackboardKindHazard, BlackboardKindInterfaceReservation} {
		wantTrue(t, IsValidBlackboardKind(k) && ValidateBlackboardKind(k) == nil, "valid kind %q", k)
	}
	for _, bad := range []string{"", "unknown", "CONTRACT"} {
		wantTrue(t, !IsValidBlackboardKind(bad) && errors.Is(ValidateBlackboardKind(bad), ErrInvalidBlackboardKind), "invalid kind %q", bad)
	}
	for _, st := range []string{BlackboardStatusOpen, BlackboardStatusConfirmed, BlackboardStatusSuperseded, BlackboardStatusResolved} {
		wantTrue(t, IsValidBlackboardStatus(st) && ValidateBlackboardStatus(st) == nil, "valid status %q", st)
	}
	for _, bad := range []string{"", "closed", "OPEN"} {
		wantTrue(t, !IsValidBlackboardStatus(bad) && errors.Is(ValidateBlackboardStatus(bad), ErrInvalidBlackboardStatus), "invalid status %q", bad)
	}

	store, err := NewBlackboardStore("swm-val", nil)
	noErr(t, err, "NewBlackboardStore")
	_, kErr := store.Put(BlackboardEntry{Kind: "bogus", Title: "x"})
	wantTrue(t, errors.Is(kErr, ErrInvalidBlackboardKind), "got %v", kErr)
	_, sErr := store.Put(BlackboardEntry{Kind: BlackboardKindFinding, Status: "bogus", Title: "x"})
	wantTrue(t, errors.Is(sErr, ErrInvalidBlackboardStatus), "got %v", sErr)
	_, swErr := store.Put(BlackboardEntry{SwarmID: "swm-wrong", Kind: BlackboardKindFinding, Title: "x"})
	wantErr(t, swErr)

	files := []string{"internal/swarm/blackboard.go"}
	e, err := store.Put(BlackboardEntry{Kind: BlackboardKindFinding, Domain: "core", Files: files, Title: "Auto ID", Body: "ok", Author: "w1"})
	noErr(t, err, "Put")
	files[0] = "mutated/by/caller.go"
	wantTrue(t, e.ID != "" && e.Status == BlackboardStatusOpen, "unexpected defaults: %+v", e)
	got, ok := store.GetByID(e.ID)
	wantTrue(t, ok && len(got.Files) == 1 && got.Files[0] == "internal/swarm/blackboard.go", "GetByID mutated: %+v", got)
	got.Files[0] = "mutated/after/get.go"
	noErr(t, store.VerifyChain(), "VerifyChain after getter mutation")

	_, qkErr := store.Query(BlackboardQuery{Kind: "invalid"})
	wantTrue(t, errors.Is(qkErr, ErrInvalidBlackboardKind), "query kind err=%v", qkErr)
	_, qsErr := store.Query(BlackboardQuery{Status: "invalid"})
	wantTrue(t, errors.Is(qsErr, ErrInvalidBlackboardStatus), "query status err=%v", qsErr)
}

type mockBlackboardPersistence struct {
	mu      sync.Mutex
	entries []BlackboardEntry
	failErr error
}

func (m *mockBlackboardPersistence) LoadBlackboard(swarmID string) ([]BlackboardEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []BlackboardEntry
	for _, e := range m.entries {
		if e.SwarmID == swarmID {
			out = append(out, cloneBlackboardEntry(e))
		}
	}
	return out, nil
}

func (m *mockBlackboardPersistence) AppendBlackboard(_ string, entry BlackboardEntry) error {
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
	noErr(t, err, "NewBlackboardStore")
	_, err = store.Put(BlackboardEntry{ID: "e-retry", Kind: BlackboardKindContract, Domain: "db", Title: "Retry", Author: "w-db"})
	wantErr(t, err)
	wantEq(t, store.Len(), 0, "Len after failed append")

	mock.mu.Lock()
	mock.failErr = nil
	mock.mu.Unlock()
	e, err := store.Put(BlackboardEntry{ID: "e-retry", Kind: BlackboardKindContract, Domain: "db", Title: "Retry", Author: "w-db"})
	noErr(t, err, "retry Put")
	wantEq(t, e.Seq, uint64(1), "Seq after clean retry")

	reopened, err := NewBlackboardStore("swm-sql", mock)
	noErr(t, err, "reopen")
	wantEq(t, reopened.Len(), 1, "reopened Len")
	noErr(t, reopened.VerifyChain(), "reopened VerifyChain")
}

func TestBlackboardConcurrentPutQueryVerify(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "blackboard.jsonl")
	store, err := OpenJSONLBlackboardStore("swm-race", path)
	noErr(t, err, "OpenJSONLBlackboardStore")

	const workers, perWorker = 8, 15
	var wg sync.WaitGroup
	errs := make(chan error, workers*perWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				if _, err := store.Put(BlackboardEntry{
					ID: fmt.Sprintf("w%d-%d", wid, i), Kind: BlackboardKindFinding, Domain: fmt.Sprintf("dom-%d", wid%3),
					Files: []string{fmt.Sprintf("pkg/w%d/file_%d.go", wid, i)}, Title: "Concurrent finding", Body: "payload", Author: fmt.Sprintf("worker-%d", wid),
				}); err != nil {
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
		noErr(t, err, "concurrent")
	}

	wantTotal := workers * perWorker
	wantEq(t, store.Len(), wantTotal, "store Len")
	noErr(t, store.VerifyChain(), "store VerifyChain")
	reloaded, err := OpenJSONLBlackboardStore("swm-race", path)
	noErr(t, err, "reload concurrent")
	wantEq(t, reloaded.Len(), wantTotal, "reloaded Len")
	noErr(t, reloaded.VerifyChain(), "reloaded VerifyChain")
}
