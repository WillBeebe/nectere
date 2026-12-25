package memoria_test

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

func TestHandoffRoomPublishOpenAndChain(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "memoria")
	baseTime := time.Date(2026, 12, 25, 1, 0, 0, 0, time.UTC)

	rec1 := memoria.SwarmHandoffRecord{
		SwarmID:     "swm-alpha-1",
		RootSwarmID: "swm-alpha-1",
		Title:       "Alpha Build",
		GoalPurpose: "Ship modular pipeline",
		FinalStatus: "completed",
		CreatedAt:   baseTime.Add(-10 * time.Minute),
		RepoReceipts: []memoria.RepoReceipt{
			{
				Repo:               "repo-beta",
				Branch:             "main",
				CommitSHA:          "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
				HeadSHA:            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
				Merged:             true,
				TestStatus:         "passed",
				TestCommand:        "go test -race ./...",
				TestEvidenceDigest: strings.Repeat("b", 64),
				ReleaseTag:         "v1.2.0",
				ReleaseStatus:      "staged",
				OwnedPaths:         []string{"pkg/beta"},
				VerifiedAt:         baseTime,
			},
			{
				Repo:       "repo-alpha",
				Branch:     "feat/handoff",
				CommitSHA:  "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				HeadSHA:    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				TestStatus: "passed",
				OwnedPaths: []string{"pkg/alpha"},
			},
		},
		UnresolvedQuestions: []memoria.HandoffQuestion{
			{
				QuestionID: "q-deploy-env",
				TaskName:   "t-release",
				Summary:    "Promote to staging or prod?",
				Prompt:     "Promote to staging or prod?",
				Prompts: []memoria.HandoffQuestionPrompt{{
					Question: "Promote to staging or prod?",
					Options: []memoria.HandoffQuestionOption{
						{ID: "staging", Text: "Staging"},
						{ID: "prod", Text: "Production"},
					},
				}},
			},
		},
		FollowUps: []memoria.HandoffFollowUp{
			{
				FollowUpID:         "fu-independent",
				Title:              "Run docs check",
				GoalPurpose:        "Verify API docs match generated schema",
				TargetRepos:        []string{"repo-alpha"},
				OwnedPaths:         []string{"docs/api.md"},
				AutoChain:          true,
				RequiresCleanRepos: true,
			},
			{
				FollowUpID:         "fu-blocked",
				Title:              "Cut release",
				GoalPurpose:        "Publish signed release artifact",
				DependsOnQuestions: []string{"q-deploy-env"},
				TargetRepos:        []string{"repo-beta"},
				OwnedPaths:         []string{"releases/manifest.json"},
				AutoChain:          true,
			},
		},
	}

	saved, err := memoria.PublishHandoff(dir, memoria.DefaultHandoffRoom, memoria.PublishHandoffOptions{
		ExpectedNew: true,
		RequestID:   "pub-1",
		Now:         baseTime,
	}, rec1)
	if err != nil {
		t.Fatalf("PublishHandoff: %v", err)
	}
	if saved.Revision != 1 || saved.PreviousSHA256 != nil || len(saved.RecordSHA256) != 64 {
		t.Fatalf("unexpected saved metadata: rev=%d prev=%v sha=%q", saved.Revision, saved.PreviousSHA256, saved.RecordSHA256)
	}
	// RepoReceipts sorted deterministically by repo name.
	if len(saved.RepoReceipts) != 2 || saved.RepoReceipts[0].Repo != "repo-alpha" || saved.RepoReceipts[1].Repo != "repo-beta" {
		t.Fatalf("unexpected repo receipts order: %+v", saved.RepoReceipts)
	}
	// Independent follow-up must NOT be blocked by unrelated q-deploy-env.
	if saved.FollowUps[0].Classification != memoria.HandoffFollowUpClassImmediateChain ||
		saved.FollowUps[0].Status != memoria.HandoffFollowUpStatusReadyToChain {
		t.Fatalf("expected fu-independent to be immediate_chain/ready_to_chain, got %+v", saved.FollowUps[0])
	}
	if saved.FollowUps[1].Classification != memoria.HandoffFollowUpClassParkWeaving ||
		saved.FollowUps[1].Status != memoria.HandoffFollowUpStatusParked {
		t.Fatalf("expected fu-blocked to be park_weaving/parked, got %+v", saved.FollowUps[1])
	}

	// Verify content-addressed file on disk matches SHA-256 and opens cleanly.
	pinned, err := memoria.OpenHandoffRecord(os.DirFS(dir), memoria.DefaultHandoffRoom, saved.RecordSHA256)
	if err != nil {
		t.Fatalf("OpenHandoffRecord: %v", err)
	}
	if pinned.RecordSHA256 != saved.RecordSHA256 || len(pinned.UnresolvedQuestions) != 1 {
		t.Fatalf("pinned record mismatch: %+v", pinned)
	}
	loaded, err := memoria.LoadSwarmHandoff(dir, memoria.DefaultHandoffRoom, "swm-alpha-1")
	if err != nil || loaded.RecordSHA256 != saved.RecordSHA256 {
		t.Fatalf("LoadSwarmHandoff = (%v, %v)", loaded, err)
	}
	idxVer, idx, err := memoria.CurrentHandoffIndex(dir, memoria.DefaultHandoffRoom)
	if err != nil || idxVer == "" || idx == nil || idx.Swarms["swm-alpha-1"].ParkedCount != 1 || idx.Swarms["swm-alpha-1"].ImmediateCount != 1 {
		t.Fatalf("CurrentHandoffIndex = (%q, %+v, %v)", idxVer, idx, err)
	}

	// ExpectedNew must reject duplicate publish; IdempotentIfExists returns existing record ONLY when payload matches.
	if _, err := memoria.PublishHandoff(dir, memoria.DefaultHandoffRoom, memoria.PublishHandoffOptions{ExpectedNew: true}, rec1); !errors.Is(err, memoria.ErrHandoffRevisionConflict) {
		t.Fatalf("expected ErrHandoffRevisionConflict on ExpectedNew duplicate, got %v", err)
	}
	idem, err := memoria.PublishHandoff(dir, memoria.DefaultHandoffRoom, memoria.PublishHandoffOptions{IdempotentIfExists: true}, rec1)
	if err != nil || idem.RecordSHA256 != saved.RecordSHA256 {
		t.Fatalf("IdempotentIfExists = (%v, %v)", idem, err)
	}
	diffRec := rec1
	diffRec.FollowUps = append(slices.Clone(rec1.FollowUps), memoria.HandoffFollowUp{
		FollowUpID: "fu-extra", Title: "Extra", GoalPurpose: "Do extra", AutoChain: true,
	})
	if _, err := memoria.PublishHandoff(dir, memoria.DefaultHandoffRoom, memoria.PublishHandoffOptions{IdempotentIfExists: true}, diffRec); !errors.Is(err, memoria.ErrHandoffRevisionConflict) {
		t.Fatalf("expected ErrHandoffRevisionConflict for IdempotentIfExists with differing payload, got %v", err)
	}
	if _, err := memoria.PublishHandoff(dir, memoria.DefaultHandoffRoom, memoria.PublishHandoffOptions{IdempotentIfExists: true, RequestID: "pub-1"}, diffRec); !errors.Is(err, memoria.ErrHandoffRevisionConflict) {
		t.Fatalf("expected ErrHandoffRevisionConflict for reused RequestID with differing payload, got %v", err)
	}
}

func TestHandoffRoomQuestionDedupAndRevisionGuards(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "memoria")
	baseTime := time.Date(2026, 12, 25, 2, 0, 0, 0, time.UTC)

	sharedDedup := memoria.ComputeQuestionDedupKey("shared", "ev-1", "t1", "Select target cluster?", []string{"a", "b"})
	recA := memoria.SwarmHandoffRecord{
		SwarmID:     "swm-a",
		Title:       "Swarm A",
		FinalStatus: "completed",
		UnresolvedQuestions: []memoria.HandoffQuestion{
			{
				QuestionID: "q-a1",
				DedupKey:   sharedDedup,
				Summary:    "Select target cluster?",
			},
			{
				// Duplicate DedupKey inside same record should coalesce cleanly.
				QuestionID: "q-a1-dup",
				DedupKey:   sharedDedup,
				Summary:    "Select target cluster?",
			},
			{
				QuestionID: "q-a2",
				Summary:    "Keep audit logs?",
			},
		},
		FollowUps: []memoria.HandoffFollowUp{
			{
				FollowUpID:         "fu-one-dep",
				Title:              "Deploy cluster",
				GoalPurpose:        "Deploy to chosen cluster",
				DependsOnQuestions: []string{"q-a1"},
				AutoChain:          true,
			},
			{
				FollowUpID:         "fu-two-deps",
				Title:              "Archive audit",
				GoalPurpose:        "Finalize deploy and audit",
				DependsOnQuestions: []string{"q-a1", "q-a2"},
				AutoChain:          true,
			},
		},
	}
	savedA, err := memoria.PublishHandoff(dir, memoria.DefaultHandoffRoom, memoria.PublishHandoffOptions{Now: baseTime}, recA)
	if err != nil {
		t.Fatalf("PublishHandoff A: %v", err)
	}
	if len(savedA.UnresolvedQuestions) != 2 {
		t.Fatalf("expected 2 deduplicated questions, got %d", len(savedA.UnresolvedQuestions))
	}

	// Publish a second swarm sharing the same DedupKey and identical initial revision token.
	qRev := savedA.UnresolvedQuestions[0].Revision
	recB := memoria.SwarmHandoffRecord{
		SwarmID:     "swm-b",
		Title:       "Swarm B",
		FinalStatus: "completed",
		UnresolvedQuestions: []memoria.HandoffQuestion{
			{
				QuestionID: "q-b1",
				DedupKey:   sharedDedup,
				Revision:   qRev,
				Summary:    "Select target cluster?",
			},
		},
		FollowUps: []memoria.HandoffFollowUp{
			{
				FollowUpID:         "fu-b-dep",
				Title:              "Sync B",
				GoalPurpose:        "Sync B to cluster",
				DependsOnQuestions: []string{sharedDedup},
				AutoChain:          true,
			},
		},
	}
	if _, err := memoria.PublishHandoff(dir, memoria.DefaultHandoffRoom, memoria.PublishHandoffOptions{Now: baseTime}, recB); err != nil {
		t.Fatalf("PublishHandoff B: %v", err)
	}

	// Dedup list must return 2 unique unresolved questions (sharedDedup + q-a2).
	uniq, err := memoria.ListUnresolvedQuestions(dir, memoria.DefaultHandoffRoom)
	if err != nil || len(uniq) != 2 {
		t.Fatalf("ListUnresolvedQuestions = (len=%d, %v), want 2", len(uniq), err)
	}

	// Stale revision or missing RequestID must fail closed.
	if _, err := memoria.AnswerHandoffQuestion(dir, memoria.DefaultHandoffRoom, memoria.AnswerHandoffQuestionRequest{
		DedupKey:            sharedDedup,
		MatchAllByDedupKey:  true,
		ExpectedQuestionRev: "stale-rev",
		RequestID:           "req-bad-rev",
		Answer:              "cluster-1",
	}); !errors.Is(err, memoria.ErrHandoffRevisionConflict) {
		t.Fatalf("expected revision conflict for stale rev, got %v", err)
	}
	if _, err := memoria.AnswerHandoffQuestion(dir, memoria.DefaultHandoffRoom, memoria.AnswerHandoffQuestionRequest{
		DedupKey:            sharedDedup,
		MatchAllByDedupKey:  true,
		ExpectedQuestionRev: qRev,
		Answer:              "cluster-1",
	}); !errors.Is(err, memoria.ErrHandoffRevisionConflict) {
		t.Fatalf("expected revision conflict when RequestID is missing, got %v", err)
	}

	// Valid answer by DedupKey updates both Swarm A & Swarm B atomically and unblocks single-dep follow-ups.
	res, err := memoria.AnswerHandoffQuestion(dir, memoria.DefaultHandoffRoom, memoria.AnswerHandoffQuestionRequest{
		DedupKey:            sharedDedup,
		MatchAllByDedupKey:  true,
		ExpectedQuestionRev: qRev,
		RequestID:           "req-answer-shared",
		Answer:              "cluster-1",
		AnsweredBy:          "operator",
		Now:                 baseTime.Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("AnswerHandoffQuestion: %v", err)
	}
	if len(res.UpdatedRecords) != 2 || len(res.UnblockedFollowUp) != 2 {
		t.Fatalf("expected 2 updated records & 2 unblocked follow-ups, got records=%d unblocked=%d", len(res.UpdatedRecords), len(res.UnblockedFollowUp))
	}

	// Idempotent replay with same RequestID + same payload succeeds; different payload conflicts.
	replay, err := memoria.AnswerHandoffQuestion(dir, memoria.DefaultHandoffRoom, memoria.AnswerHandoffQuestionRequest{
		DedupKey:            sharedDedup,
		MatchAllByDedupKey:  true,
		ExpectedQuestionRev: qRev,
		RequestID:           "req-answer-shared",
		Answer:              "cluster-1",
	})
	if err != nil || !replay.IdempotentReplay {
		t.Fatalf("expected idempotent replay, got (%+v, %v)", replay, err)
	}
	if _, err := memoria.AnswerHandoffQuestion(dir, memoria.DefaultHandoffRoom, memoria.AnswerHandoffQuestionRequest{
		DedupKey:            sharedDedup,
		MatchAllByDedupKey:  true,
		ExpectedQuestionRev: qRev,
		RequestID:           "req-answer-shared",
		Answer:              "cluster-2",
	}); !errors.Is(err, memoria.ErrHandoffRevisionConflict) {
		t.Fatalf("expected conflict on reused RequestID with different answer, got %v", err)
	}

	// Swarm A's fu-two-deps must STILL be parked because q-a2 is unresolved!
	loadedA, err := memoria.LoadSwarmHandoff(dir, memoria.DefaultHandoffRoom, "swm-a")
	if err != nil {
		t.Fatalf("LoadSwarmHandoff(swm-a): %v", err)
	}
	if loadedA.Revision != 2 || loadedA.PreviousSHA256 == nil || *loadedA.PreviousSHA256 != savedA.RecordSHA256 {
		t.Fatalf("expected rev=2 chained to %s, got rev=%d prev=%v", savedA.RecordSHA256, loadedA.Revision, loadedA.PreviousSHA256)
	}
	if loadedA.FollowUps[0].Classification != memoria.HandoffFollowUpClassImmediateChain ||
		loadedA.FollowUps[1].Classification != memoria.HandoffFollowUpClassParkWeaving {
		t.Fatalf("unexpected follow-up classifications after partial answer: %+v", loadedA.FollowUps)
	}
}

func TestHandoffRoomFollowUpChainingCAS(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "memoria")
	rec := memoria.SwarmHandoffRecord{
		SwarmID:     "swm-cas",
		Title:       "CAS Swarm",
		FinalStatus: "completed",
		UnresolvedQuestions: []memoria.HandoffQuestion{
			{QuestionID: "q1", Summary: "Wait?"},
		},
		FollowUps: []memoria.HandoffFollowUp{
			{FollowUpID: "fu-ready", Title: "Ready", GoalPurpose: "Chain now", AutoChain: true},
			{FollowUpID: "fu-parked", Title: "Parked", GoalPurpose: "Wait for q1", DependsOnQuestions: []string{"q1"}, AutoChain: true},
		},
	}
	saved, err := memoria.PublishHandoff(dir, memoria.DefaultHandoffRoom, memoria.PublishHandoffOptions{}, rec)
	if err != nil {
		t.Fatalf("PublishHandoff: %v", err)
	}
	if _, err := memoria.MarkFollowUpChained(dir, memoria.DefaultHandoffRoom, memoria.MarkFollowUpChainedRequest{
		SwarmID:        "swm-cas",
		FollowUpID:     "fu-parked",
		ChainedSwarmID: "swm-bad",
	}); !errors.Is(err, memoria.ErrHandoffRevisionConflict) {
		t.Fatalf("expected conflict chaining parked follow-up, got %v", err)
	}
	chained, err := memoria.MarkFollowUpChained(dir, memoria.DefaultHandoffRoom, memoria.MarkFollowUpChainedRequest{
		SwarmID:                "swm-cas",
		FollowUpID:             "fu-ready",
		ExpectedRecordRevision: saved.Revision,
		ExpectedFollowUpStatus: memoria.HandoffFollowUpStatusReadyToChain,
		ChainedSwarmID:         "swm-successor-1",
		RequestID:              "chain-1",
	})
	if err != nil {
		t.Fatalf("MarkFollowUpChained: %v", err)
	}
	if chained.FollowUps[0].Status != memoria.HandoffFollowUpStatusChained || chained.FollowUps[0].ChainedSwarmID != "swm-successor-1" {
		t.Fatalf("unexpected chained follow-up state: %+v", chained.FollowUps[0])
	}
	// Attempting to chain the same follow-up to a different swarm must conflict.
	if _, err := memoria.MarkFollowUpChained(dir, memoria.DefaultHandoffRoom, memoria.MarkFollowUpChainedRequest{
		SwarmID:        "swm-cas",
		FollowUpID:     "fu-ready",
		ChainedSwarmID: "swm-successor-2",
	}); !errors.Is(err, memoria.ErrHandoffRevisionConflict) {
		t.Fatalf("expected conflict on double-chain, got %v", err)
	}
	// Idempotent replay with the original RequestID and ExpectedRecordRevision must succeed.
	replayed, err := memoria.MarkFollowUpChained(dir, memoria.DefaultHandoffRoom, memoria.MarkFollowUpChainedRequest{
		SwarmID:                "swm-cas",
		FollowUpID:             "fu-ready",
		ExpectedRecordRevision: saved.Revision,
		ExpectedFollowUpStatus: memoria.HandoffFollowUpStatusReadyToChain,
		ChainedSwarmID:         "swm-successor-1",
		RequestID:              "chain-1",
	})
	if err != nil || replayed.FollowUps[0].ChainedSwarmID != "swm-successor-1" {
		t.Fatalf("expected idempotent replay on MarkFollowUpChained, got (%+v, %v)", replayed, err)
	}
	// Chaining a blocked_invalid follow-up must fail closed.
	_, err = memoria.PublishHandoff(dir, memoria.DefaultHandoffRoom, memoria.PublishHandoffOptions{}, memoria.SwarmHandoffRecord{
		SwarmID:     "swm-invalid-fu",
		Title:       "Invalid FU",
		FinalStatus: "completed",
		FollowUps: []memoria.HandoffFollowUp{
			{FollowUpID: "fu-badpath", Title: "Bad", GoalPurpose: "Test", OwnedPaths: []string{`\etc\passwd`}, AutoChain: true},
		},
	})
	if err != nil {
		t.Fatalf("PublishHandoff invalid-fu: %v", err)
	}
	if _, err := memoria.MarkFollowUpChained(dir, memoria.DefaultHandoffRoom, memoria.MarkFollowUpChainedRequest{
		SwarmID:        "swm-invalid-fu",
		FollowUpID:     "fu-badpath",
		ChainedSwarmID: "swm-nope",
	}); !errors.Is(err, memoria.ErrHandoffRevisionConflict) {
		t.Fatalf("expected conflict chaining blocked_invalid follow-up, got %v", err)
	}
}

func TestHandoffRoomCorruptionAndLock(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "memoria")
	saved, err := memoria.PublishHandoff(dir, memoria.DefaultHandoffRoom, memoria.PublishHandoffOptions{}, memoria.SwarmHandoffRecord{
		SwarmID:     "swm-corrupt",
		Title:       "Corrupt Check",
		FinalStatus: "completed",
	})
	if err != nil {
		t.Fatalf("PublishHandoff: %v", err)
	}

	// Tampering with record JSON under its pinned SHA must fail closed.
	recPath := filepath.Join(dir, memoria.DefaultHandoffRoom, saved.RecordSHA256+".json")
	raw, err := os.ReadFile(recPath)
	if err != nil {
		t.Fatal(err)
	}
	tampered := strings.Replace(string(raw), "Corrupt Check", "Tampered Check", 1)
	if err := os.WriteFile(recPath, []byte(tampered), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := memoria.OpenHandoffRecord(os.DirFS(dir), memoria.DefaultHandoffRoom, saved.RecordSHA256); !errors.Is(err, memoria.ErrHandoffCorrupt) {
		t.Fatalf("expected ErrHandoffCorrupt on tampered record, got %v", err)
	}

	// Re-pinning an unknown field under a fresh SHA must also be rejected as noncanonical.
	extra := strings.Replace(string(raw), "{", `{"rogue":1,`, 1)
	extraPin := fmt.Sprintf("%x", sha256.Sum256([]byte(extra)))
	if err := os.WriteFile(filepath.Join(dir, memoria.DefaultHandoffRoom, extraPin+".json"), []byte(extra), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := memoria.OpenHandoffRecord(os.DirFS(dir), memoria.DefaultHandoffRoom, extraPin); !errors.Is(err, memoria.ErrHandoffCorrupt) {
		t.Fatalf("expected ErrHandoffCorrupt on unknown field, got %v", err)
	}

	// Restore valid record and verify .publishing lock blocks concurrent writes.
	if err := os.WriteFile(recPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	lockDir := filepath.Join(dir, memoria.DefaultHandoffRoom, ".publishing")
	if err := os.MkdirAll(lockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := memoria.PublishHandoff(dir, memoria.DefaultHandoffRoom, memoria.PublishHandoffOptions{}, memoria.SwarmHandoffRecord{
		SwarmID:     "swm-blocked-by-lock",
		Title:       "Lock Test",
		FinalStatus: "completed",
	}); err == nil {
		t.Fatal("expected publish to fail while .publishing lock is held")
	}
}

func TestHandoffRoomConcurrentStore(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "memoria")
	store := memoria.NewHandoffStore(dir, memoria.DefaultHandoffRoom)
	const n = 12
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := store.Publish(memoria.PublishHandoffOptions{}, memoria.SwarmHandoffRecord{
				SwarmID:     fmt.Sprintf("swm-conc-%02d", idx),
				Title:       fmt.Sprintf("Concurrent %02d", idx),
				FinalStatus: "completed",
				FollowUps: []memoria.HandoffFollowUp{
					{FollowUpID: "fu-1", Title: "Next", GoalPurpose: "Follow up", AutoChain: true},
				},
			})
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent store Publish error: %v", err)
		}
	}
	list, err := store.List()
	if err != nil || len(list) != n {
		t.Fatalf("List = (len=%d, %v), want %d", len(list), err, n)
	}
}

func TestHandoffRoomFollowUpTransitionsAndListing(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "memoria")
	store := memoria.NewHandoffStore(dir, memoria.DefaultHandoffRoom)

	// Unknown follow-up status on publish must fail closed.
	if _, err := store.Publish(memoria.PublishHandoffOptions{}, memoria.SwarmHandoffRecord{
		SwarmID:     "swm-bad-status",
		Title:       "Bad",
		FinalStatus: "completed",
		FollowUps:   []memoria.HandoffFollowUp{{FollowUpID: "fu-x", GoalPurpose: "x", Status: "bogus", AutoChain: true}},
	}); !errors.Is(err, memoria.ErrHandoffInvalid) {
		t.Fatalf("expected ErrHandoffInvalid for unknown publish status, got %v", err)
	}

	_, err := store.Publish(memoria.PublishHandoffOptions{}, memoria.SwarmHandoffRecord{
		SwarmID:             "swm-trans",
		Title:               "Transitions",
		FinalStatus:         "completed",
		UnresolvedQuestions: []memoria.HandoffQuestion{{QuestionID: "q1", Summary: "Wait?"}},
		FollowUps: []memoria.HandoffFollowUp{
			{FollowUpID: "fu-complete", Title: "C", GoalPurpose: "Complete me", AutoChain: true},
			{FollowUpID: "fu-cancel", Title: "X", GoalPurpose: "Cancel me", AutoChain: true},
			{FollowUpID: "fu-chain", Title: "N", GoalPurpose: "Chain me", AutoChain: true},
			{FollowUpID: "fu-parked", Title: "P", GoalPurpose: "Wait", DependsOnQuestions: []string{"q1"}, AutoChain: true},
			{FollowUpID: "fu-invalid", Title: "I", GoalPurpose: "Bad", OwnedPaths: []string{"../escape"}, AutoChain: true},
		},
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Unknown / disallowed target statuses fail with ErrHandoffInvalid.
	for _, bad := range []string{"bogus", memoria.HandoffFollowUpStatusPending, memoria.HandoffFollowUpStatusReadyToChain, memoria.HandoffFollowUpStatusParked} {
		if _, err := store.MarkFollowUpChained(memoria.MarkFollowUpChainedRequest{
			SwarmID: "swm-trans", FollowUpID: "fu-complete", Status: bad,
		}); !errors.Is(err, memoria.ErrHandoffInvalid) {
			t.Fatalf("status %q: expected ErrHandoffInvalid, got %v", bad, err)
		}
	}

	// Mark fu-complete completed; classification/reason/counts must sync and rechain must fail.
	rec, err := store.MarkFollowUpChained(memoria.MarkFollowUpChainedRequest{
		SwarmID: "swm-trans", FollowUpID: "fu-complete", Status: memoria.HandoffFollowUpStatusCompleted, RequestID: "req-comp",
	})
	if err != nil {
		t.Fatalf("complete fu-complete: %v", err)
	}
	if rec.FollowUps[0].Classification != memoria.HandoffFollowUpClassCompleted || rec.FollowUps[0].Status != memoria.HandoffFollowUpStatusCompleted {
		t.Fatalf("unsynchronized completed follow-up: %+v", rec.FollowUps[0])
	}
	if _, err := store.MarkFollowUpChained(memoria.MarkFollowUpChainedRequest{
		SwarmID: "swm-trans", FollowUpID: "fu-complete", ChainedSwarmID: "swm-rechain", RequestID: "req-rechain-1",
	}); !errors.Is(err, memoria.ErrHandoffRevisionConflict) {
		t.Fatalf("expected conflict chaining completed follow-up, got %v", err)
	}

	// Mark fu-cancel cancelled; rechain must fail.
	rec, err = store.MarkFollowUpChained(memoria.MarkFollowUpChainedRequest{
		SwarmID: "swm-trans", FollowUpID: "fu-cancel", Status: memoria.HandoffFollowUpStatusCancelled, RequestID: "req-canc",
	})
	if err != nil {
		t.Fatalf("cancel fu-cancel: %v", err)
	}
	if rec.FollowUps[1].Classification != memoria.HandoffFollowUpClassCompleted || rec.FollowUps[1].Status != memoria.HandoffFollowUpStatusCancelled {
		t.Fatalf("unsynchronized cancelled follow-up: %+v", rec.FollowUps[1])
	}
	if _, err := store.MarkFollowUpChained(memoria.MarkFollowUpChainedRequest{
		SwarmID: "swm-trans", FollowUpID: "fu-cancel", ChainedSwarmID: "swm-rechain", RequestID: "req-rechain-2",
	}); !errors.Is(err, memoria.ErrHandoffRevisionConflict) {
		t.Fatalf("expected conflict chaining cancelled follow-up, got %v", err)
	}

	// Only fu-chain remains in immediate ready list.
	imm, err := store.ListImmediateFollowUps()
	if err != nil || len(imm) != 1 || imm[0].FollowUp.FollowUpID != "fu-chain" {
		t.Fatalf("ListImmediateFollowUps = (%+v, %v), want [fu-chain]", imm, err)
	}
	// Chain fu-chain; it must disappear from immediate ready list and update index counts.
	if _, err := store.MarkFollowUpChained(memoria.MarkFollowUpChainedRequest{
		SwarmID: "swm-trans", FollowUpID: "fu-chain", ChainedSwarmID: "swm-next", RequestID: "req-chain",
	}); err != nil {
		t.Fatalf("chain fu-chain: %v", err)
	}
	if imm, err := store.ListImmediateFollowUps(); err != nil || len(imm) != 0 {
		t.Fatalf("expected empty immediate list after chaining, got (%+v, %v)", imm, err)
	}
	if _, err := store.MarkFollowUpChained(memoria.MarkFollowUpChainedRequest{
		SwarmID: "swm-trans", FollowUpID: "fu-chain", ChainedSwarmID: "swm-next", RequestID: "req-chain-fresh",
	}); !errors.Is(err, memoria.ErrHandoffRevisionConflict) {
		t.Fatalf("expected conflict re-chaining with fresh request, got %v", err)
	}
	_, idx, err := memoria.CurrentHandoffIndex(dir, memoria.DefaultHandoffRoom)
	if err != nil {
		t.Fatal(err)
	}
	ref := idx.Swarms["swm-trans"]
	if ref.ImmediateCount != 0 || ref.ChainedCount != 1 || ref.ParkedCount != 1 {
		t.Fatalf("unexpected counts after chaining: %+v", ref)
	}

	// Complete chained follow-up preserves ChainedSwarmID and decrements ChainedCount.
	rec, err = store.MarkFollowUpChained(memoria.MarkFollowUpChainedRequest{
		SwarmID: "swm-trans", FollowUpID: "fu-chain", Status: memoria.HandoffFollowUpStatusCompleted, RequestID: "req-chain-done",
	})
	if err != nil {
		t.Fatalf("complete chained: %v", err)
	}
	if rec.FollowUps[2].ChainedSwarmID != "swm-next" || rec.FollowUps[2].Classification != memoria.HandoffFollowUpClassCompleted {
		t.Fatalf("unexpected completed chained follow-up: %+v", rec.FollowUps[2])
	}
	// blocked_invalid cannot be marked completed, but can be cancelled.
	if _, err := store.MarkFollowUpChained(memoria.MarkFollowUpChainedRequest{
		SwarmID: "swm-trans", FollowUpID: "fu-invalid", Status: memoria.HandoffFollowUpStatusCompleted,
	}); !errors.Is(err, memoria.ErrHandoffRevisionConflict) {
		t.Fatalf("expected conflict completing blocked_invalid, got %v", err)
	}
	if _, err := store.MarkFollowUpChained(memoria.MarkFollowUpChainedRequest{
		SwarmID: "swm-trans", FollowUpID: "fu-parked", Status: memoria.HandoffFollowUpStatusCancelled,
	}); err != nil {
		t.Fatalf("cancel parked: %v", err)
	}
	_, idx, err = memoria.CurrentHandoffIndex(dir, memoria.DefaultHandoffRoom)
	if err != nil {
		t.Fatal(err)
	}
	ref = idx.Swarms["swm-trans"]
	if ref.ImmediateCount != 0 || ref.ChainedCount != 0 || ref.ParkedCount != 0 {
		t.Fatalf("expected all active counts 0, got %+v", ref)
	}
	if weaving, err := store.ListWeavingFollowUps(); err != nil || len(weaving) != 0 {
		t.Fatalf("expected empty weaving list, got (%+v, %v)", weaving, err)
	}
}

func TestHandoffRoomAnswerSelectorAndScopedReplay(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "memoria")
	baseTime := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)

	pub := func(sid, qid, dk, rev string) *memoria.SwarmHandoffRecord {
		t.Helper()
		rec, err := memoria.PublishHandoff(dir, memoria.DefaultHandoffRoom, memoria.PublishHandoffOptions{Now: baseTime}, memoria.SwarmHandoffRecord{
			SwarmID:             sid,
			Title:               sid,
			FinalStatus:         "completed",
			UnresolvedQuestions: []memoria.HandoffQuestion{{QuestionID: qid, DedupKey: dk, Revision: rev, Summary: "Pick?"}},
		})
		if err != nil {
			t.Fatalf("Publish %s: %v", sid, err)
		}
		return rec
	}
	recA := pub("swm-a", "q-local", "dk-A", "r1.shared")
	_ = recA
	pub("swm-b", "q-local", "dk-B", "r1.shared")
	pub("swm-c", "q-other", "dk-A", "r1.shared")

	// Invalid selector combinations.
	invalidReqs := []memoria.AnswerHandoffQuestionRequest{
		{QuestionID: "q-local", MatchAllByDedupKey: true, ExpectedQuestionRev: "r1.shared", RequestID: "inv-1", Answer: "yes"},
		{QuestionID: "q-local", DedupKey: "dk-A", MatchAllByDedupKey: true, ExpectedQuestionRev: "r1.shared", RequestID: "inv-2", Answer: "yes"},
		{DedupKey: "dk-A", MatchAllByDedupKey: false, ExpectedQuestionRev: "r1.shared", RequestID: "inv-3", Answer: "yes"},
	}
	for i, req := range invalidReqs {
		if _, err := memoria.AnswerHandoffQuestion(dir, memoria.DefaultHandoffRoom, req); !errors.Is(err, memoria.ErrHandoffInvalid) {
			t.Fatalf("case %d: expected ErrHandoffInvalid, got %v", i, err)
		}
	}

	// Mismatched dedup key on named primary target must not update swm-b.
	if _, err := memoria.AnswerHandoffQuestion(dir, memoria.DefaultHandoffRoom, memoria.AnswerHandoffQuestionRequest{
		SwarmID: "swm-a", QuestionID: "q-local", DedupKey: "dk-B", MatchAllByDedupKey: true,
		ExpectedQuestionRev: "r1.shared", RequestID: "inv-primary", Answer: "yes",
	}); !errors.Is(err, memoria.ErrHandoffNotFound) {
		t.Fatalf("expected ErrHandoffNotFound for mismatched primary, got %v", err)
	}

	// Answer swm-a/q-local with dk-A and MatchAllByDedupKey=true -> updates swm-a and swm-c only.
	answerReq := memoria.AnswerHandoffQuestionRequest{
		SwarmID: "swm-a", QuestionID: "q-local", DedupKey: "dk-A", MatchAllByDedupKey: true,
		ExpectedQuestionRev: "r1.shared", RequestID: "req-a-only-key", Answer: "yes",
	}
	res, err := memoria.AnswerHandoffQuestion(dir, memoria.DefaultHandoffRoom, answerReq)
	if err != nil {
		t.Fatalf("AnswerHandoffQuestion: %v", err)
	}
	if len(res.UpdatedRecords) != 2 || res.UpdatedRecords[0].SwarmID != "swm-a" || res.UpdatedRecords[1].SwarmID != "swm-c" {
		t.Fatalf("expected [swm-a swm-c], got %+v", res.UpdatedRecords)
	}
	recB, err := memoria.LoadSwarmHandoff(dir, memoria.DefaultHandoffRoom, "swm-b")
	if err != nil || recB.UnresolvedQuestions[0].Status != memoria.HandoffQuestionUnresolved || recB.Revision != 1 {
		t.Fatalf("swm-b should remain untouched, got (%+v, %v)", recB, err)
	}

	// Publish swm-d later with dk-A; replay must still return ONLY [swm-a swm-c].
	pub("swm-d", "q-local", "dk-A", "r1.shared")
	replay, err := memoria.AnswerHandoffQuestion(dir, memoria.DefaultHandoffRoom, answerReq)
	if err != nil || !replay.IdempotentReplay {
		t.Fatalf("expected idempotent replay, got (%+v, %v)", replay, err)
	}
	if len(replay.UpdatedRecords) != 2 || replay.UpdatedRecords[0].SwarmID != "swm-a" || replay.UpdatedRecords[1].SwarmID != "swm-c" {
		t.Fatalf("replay leaked unrelated swarms: got %+v", replay.UpdatedRecords)
	}

	// Flipping MatchAllByDedupKey with the same RequestID must conflict.
	conflictReq := answerReq
	conflictReq.MatchAllByDedupKey = false
	if _, err := memoria.AnswerHandoffQuestion(dir, memoria.DefaultHandoffRoom, conflictReq); !errors.Is(err, memoria.ErrHandoffRevisionConflict) {
		t.Fatalf("expected conflict when MatchAllByDedupKey changed, got %v", err)
	}
}

func TestHandoffRoomStructuredAnswerValidation(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "memoria")
	saved, err := memoria.PublishHandoff(dir, memoria.DefaultHandoffRoom, memoria.PublishHandoffOptions{}, memoria.SwarmHandoffRecord{
		SwarmID:     "swm-struct",
		Title:       "Structured",
		FinalStatus: "completed",
		UnresolvedQuestions: []memoria.HandoffQuestion{
			{
				QuestionID: "q-two",
				Summary:    "Two prompts",
				Prompts: []memoria.HandoffQuestionPrompt{
					{Question: "Env?", Options: []memoria.HandoffQuestionOption{{ID: "dev", Text: "Dev"}, {ID: "prod", Text: "Prod"}}},
					{Question: "Tags?", IsMultiSelect: true, Options: []memoria.HandoffQuestionOption{{ID: "a", Text: "A"}, {ID: "b", Text: "B"}}},
				},
			},
			{QuestionID: "q-plain", Summary: "No prompts"},
			{QuestionID: "q-noopts", Summary: "Write-in", Prompts: []memoria.HandoffQuestionPrompt{{Question: "Reason?"}}},
		},
		FollowUps: []memoria.HandoffFollowUp{
			{FollowUpID: "fu-dep", Title: "Dep", GoalPurpose: "After q-two", DependsOnQuestions: []string{"q-two"}, AutoChain: true},
		},
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	revTwo := saved.UnresolvedQuestions[0].Revision
	revPlain := saved.UnresolvedQuestions[1].Revision
	revNoOpts := saved.UnresolvedQuestions[2].Revision

	badCases := []struct {
		name string
		req  memoria.AnswerHandoffQuestionRequest
	}{
		{"incomplete_two_prompt", memoria.AnswerHandoffQuestionRequest{
			SwarmID: "swm-struct", QuestionID: "q-two", ExpectedQuestionRev: revTwo, RequestID: "b1",
			Answers: []memoria.HandoffQuestionAnswer{{QuestionIndex: 0, SelectedOptionIDs: []string{"dev"}}},
		}},
		{"duplicate_index", memoria.AnswerHandoffQuestionRequest{
			SwarmID: "swm-struct", QuestionID: "q-two", ExpectedQuestionRev: revTwo, RequestID: "b2",
			Answers: []memoria.HandoffQuestionAnswer{
				{QuestionIndex: 0, SelectedOptionIDs: []string{"dev"}},
				{QuestionIndex: 0, Skipped: true},
			},
		}},
		{"plain_text_for_two_prompt", memoria.AnswerHandoffQuestionRequest{
			SwarmID: "swm-struct", QuestionID: "q-two", ExpectedQuestionRev: revTwo, RequestID: "b3",
			Answer: "dev and a",
		}},
		{"empty_structured_entry", memoria.AnswerHandoffQuestionRequest{
			SwarmID: "swm-struct", QuestionID: "q-two", ExpectedQuestionRev: revTwo, RequestID: "b4",
			Answers: []memoria.HandoffQuestionAnswer{
				{QuestionIndex: 0, SelectedOptionIDs: []string{" "}},
				{QuestionIndex: 1, Skipped: true},
			},
		}},
		{"structured_for_no_prompt", memoria.AnswerHandoffQuestionRequest{
			SwarmID: "swm-struct", QuestionID: "q-plain", ExpectedQuestionRev: revPlain, RequestID: "b5",
			Answers: []memoria.HandoffQuestionAnswer{{QuestionIndex: 0, WriteInResponse: "hi"}},
		}},
		{"unknown_option_when_no_options", memoria.AnswerHandoffQuestionRequest{
			SwarmID: "swm-struct", QuestionID: "q-noopts", ExpectedQuestionRev: revNoOpts, RequestID: "b6",
			Answers: []memoria.HandoffQuestionAnswer{{QuestionIndex: 0, SelectedOptionIDs: []string{"nope"}}},
		}},
		{"structured_when_dismissed", memoria.AnswerHandoffQuestionRequest{
			SwarmID: "swm-struct", QuestionID: "q-two", ExpectedQuestionRev: revTwo, RequestID: "b7",
			Status:  memoria.HandoffQuestionDismissed,
			Answers: []memoria.HandoffQuestionAnswer{{QuestionIndex: 0, Skipped: true}},
		}},
	}
	for _, tc := range badCases {
		if _, err := memoria.AnswerHandoffQuestion(dir, memoria.DefaultHandoffRoom, tc.req); !errors.Is(err, memoria.ErrHandoffInvalid) {
			t.Fatalf("%s: expected ErrHandoffInvalid, got %v", tc.name, err)
		}
	}
	loaded, err := memoria.LoadSwarmHandoff(dir, memoria.DefaultHandoffRoom, "swm-struct")
	if err != nil || loaded.UnresolvedQuestions[0].Status != memoria.HandoffQuestionUnresolved || loaded.FollowUps[0].Status != memoria.HandoffFollowUpStatusParked {
		t.Fatalf("invalid answers must leave q-two unresolved and fu-dep parked: (%+v, %v)", loaded, err)
	}

	// Complete answer (one selected, one skipped) resolves and unblocks fu-dep.
	res, err := memoria.AnswerHandoffQuestion(dir, memoria.DefaultHandoffRoom, memoria.AnswerHandoffQuestionRequest{
		SwarmID: "swm-struct", QuestionID: "q-two", ExpectedQuestionRev: revTwo, RequestID: "ok-1",
		Answers: []memoria.HandoffQuestionAnswer{
			{QuestionIndex: 1, Skipped: true},
			{QuestionIndex: 0, SelectedOptionIDs: []string{"prod"}},
		},
	})
	if err != nil {
		t.Fatalf("complete structured answer: %v", err)
	}
	if len(res.UnblockedFollowUp) != 1 || res.UnblockedFollowUp[0].FollowUp.FollowUpID != "fu-dep" {
		t.Fatalf("expected fu-dep unblocked, got %+v", res.UnblockedFollowUp)
	}
}

func TestHandoffRoomRequiresCleanReposFailsClosed(t *testing.T) {
	repos := []memoria.RepoReceipt{
		{Repo: "repo-clean", Dirty: false},
		{Repo: "repo-unchecked", Dirty: false, DirtyUnchecked: true},
	}
	for _, tc := range []struct {
		name    string
		targets []string
		recs    []memoria.RepoReceipt
		wantCls string
	}{
		{"missing_target", []string{"repo-absent"}, repos, memoria.HandoffFollowUpClassParkWeaving},
		{"unchecked_target", []string{"repo-unchecked"}, repos, memoria.HandoffFollowUpClassParkWeaving},
		{"empty_targets_and_repos", nil, nil, memoria.HandoffFollowUpClassParkWeaving},
		{"checked_clean_target", []string{"repo-clean"}, repos, memoria.HandoffFollowUpClassImmediateChain},
	} {
		got := memoria.DefaultClassifyFollowUp(memoria.HandoffFollowUp{
			FollowUpID: "fu", GoalPurpose: "goal", TargetRepos: tc.targets, AutoChain: true, RequiresCleanRepos: true,
		}, nil, tc.recs)
		if got.Classification != tc.wantCls {
			t.Fatalf("%s: got %+v, want classification %s", tc.name, got, tc.wantCls)
		}
	}
}
