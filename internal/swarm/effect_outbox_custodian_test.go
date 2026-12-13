package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nexum/v3/adapter"
)

type stubExternalCustodian struct {
	mu    sync.Mutex
	calls []ExternalCustodianApplyRequest
	fn    func(context.Context, ExternalCustodianApplyRequest) (ExternalCustodianApplyResult, error)
}

func (s *stubExternalCustodian) ApplyEffect(ctx context.Context, req ExternalCustodianApplyRequest) (ExternalCustodianApplyResult, error) {
	s.mu.Lock()
	s.calls = append(s.calls, req)
	fn := s.fn
	s.mu.Unlock()
	if fn == nil {
		return ExternalCustodianApplyResult{}, nil
	}
	return fn(ctx, req)
}

func (s *stubExternalCustodian) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func (s *stubExternalCustodian) lastCall() ExternalCustodianApplyRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.calls) == 0 {
		return ExternalCustodianApplyRequest{}
	}
	return s.calls[len(s.calls)-1]
}

func newCustodianTestSwarm(t *testing.T, mgr *Manager, coordConv, title string) *SwarmSnapshot {
	t.Helper()
	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:             title,
		GoalPurpose:       "Verify fail-closed ExternalCustodian delegation seam",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm(%s): %v", title, err)
	}
	return snap
}

func TestEffectOutboxCustodian_P25ZeroComlinkbridgeImportBoundary(t *testing.T) {
	t.Parallel()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile(%s): %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.Contains(p, "comlinkbridge") {
				t.Fatalf("P25 violation: %s must not import %s", name, p)
			}
		}
	}
}

func TestEffectOutboxCustodian_NamespacesDefaultsAndPeerValidation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	if EffectNamespaceRelease != "release" || EffectNamespaceGitPush != "git_push" {
		t.Fatalf("unexpected namespace constants: release=%q git_push=%q", EffectNamespaceRelease, EffectNamespaceGitPush)
	}
	for _, ns := range []string{
		EffectNamespaceBlackboard,
		EffectNamespaceAccordActuation,
		EffectNamespaceComlinkDispatch,
		EffectNamespaceWebhook,
		EffectNamespaceCI,
		EffectNamespaceRelease,
		EffectNamespaceGitPush,
		" RELEASE ",
		"Git_Push",
	} {
		if !IsValidEffectNamespace(ns) {
			t.Fatalf("expected IsValidEffectNamespace(%q) == true", ns)
		}
	}
	for _, bad := range []string{"", "   ", "arbitrary_unregistered", "ssh_exec", "../release"} {
		if IsValidEffectNamespace(bad) {
			t.Fatalf("expected IsValidEffectNamespace(%q) == false", bad)
		}
	}

	// Neither release nor git_push registers an ambient local executor by default.
	reg := mgr.RegisteredEffectNamespaces()
	if slices.Contains(reg, EffectNamespaceRelease) || slices.Contains(reg, EffectNamespaceGitPush) {
		t.Fatalf("release/git_push must not have ambient local executors by default, got %v", reg)
	}
	coordConv := "conv-cust-ns-coord"
	snap := newCustodianTestSwarm(t, mgr, coordConv, "Custodian Namespace Validation")
	for _, ns := range []string{EffectNamespaceRelease, EffectNamespaceGitPush} {
		if _, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Namespace:    ns,
			Payload:      json.RawMessage(`{"tag":"v1.0.0"}`),
		}); !errors.Is(err, ErrUnregisteredEffectNamespace) {
			t.Fatalf("namespace %q without peer/dest: expected ErrUnregisteredEffectNamespace, got %v", ns, err)
		}
	}

	policyHash := strings.Repeat("a", 64)
	if p := DefaultExternalCustodianPeer(EffectNamespaceRelease, " peer-rel ", policyHash); !p.RequireActionCard || p.PeerID != "peer-rel" || p.ExpectedPolicyHash != policyHash {
		t.Fatalf("expected release default RequireActionCard=true, got %+v", p)
	}
	if p := DefaultExternalCustodianPeer(" RELEASE ", "peer-rel", policyHash); !p.RequireActionCard {
		t.Fatalf("expected normalized release default RequireActionCard=true, got %+v", p)
	}
	for _, ns := range []string{EffectNamespaceGitPush, EffectNamespaceCI, EffectNamespaceWebhook, EffectNamespaceBlackboard} {
		if p := DefaultExternalCustodianPeer(ns, "peer-auto", policyHash); p.RequireActionCard {
			t.Fatalf("namespace %q must default RequireActionCard=false, got %+v", ns, p)
		}
	}

	invalidCases := []struct {
		name string
		ns   string
		peer ExternalCustodianPeer
	}{
		{"empty_ns", "", DefaultExternalCustodianPeer(EffectNamespaceRelease, "peer-1", policyHash)},
		{"unknown_ns", "bogus_ns", DefaultExternalCustodianPeer(EffectNamespaceRelease, "peer-1", policyHash)},
		{"empty_peer", EffectNamespaceRelease, ExternalCustodianPeer{PeerID: "", ExpectedPolicyHash: policyHash, RequireActionCard: true}},
		{"whitespace_peer", EffectNamespaceRelease, ExternalCustodianPeer{PeerID: "   \t ", ExpectedPolicyHash: policyHash, RequireActionCard: true}},
		{"too_long_peer", EffectNamespaceRelease, ExternalCustodianPeer{PeerID: strings.Repeat("p", 257), ExpectedPolicyHash: policyHash, RequireActionCard: true}},
		{"newline_peer", EffectNamespaceRelease, ExternalCustodianPeer{PeerID: "peer\n1", ExpectedPolicyHash: policyHash, RequireActionCard: true}},
		{"empty_policy_hash", EffectNamespaceRelease, ExternalCustodianPeer{PeerID: "peer-1", ExpectedPolicyHash: "", RequireActionCard: true}},
		{"short_policy_hash", EffectNamespaceRelease, ExternalCustodianPeer{PeerID: "peer-1", ExpectedPolicyHash: "abcd", RequireActionCard: true}},
		{"uppercase_policy_hash", EffectNamespaceRelease, ExternalCustodianPeer{PeerID: "peer-1", ExpectedPolicyHash: strings.Repeat("A", 64), RequireActionCard: true}},
		{"non_hex_policy_hash", EffectNamespaceRelease, ExternalCustodianPeer{PeerID: "peer-1", ExpectedPolicyHash: strings.Repeat("g", 64), RequireActionCard: true}},
	}
	for _, tc := range invalidCases {
		if err := mgr.SetExternalCustodianPeer(tc.ns, tc.peer); !errors.Is(err, ErrExternalCustodianPolicy) {
			t.Fatalf("%s: expected ErrExternalCustodianPolicy, got %v", tc.name, err)
		}
	}

	if err := mgr.SetExternalCustodianPeer(" GIT_PUSH ", DefaultExternalCustodianPeer(EffectNamespaceGitPush, " peer-git ", policyHash)); err != nil {
		t.Fatalf("SetExternalCustodianPeer(git_push): %v", err)
	}
	got, ok := mgr.GetExternalCustodianPeer(EffectNamespaceGitPush)
	if !ok || got.PeerID != "peer-git" || got.ExpectedPolicyHash != policyHash || got.RequireActionCard {
		t.Fatalf("unexpected GetExternalCustodianPeer: ok=%v peer=%+v", ok, got)
	}
	mgr.ClearExternalCustodianPeer(EffectNamespaceGitPush)
	if _, ok := mgr.GetExternalCustodianPeer(EffectNamespaceGitPush); ok {
		t.Fatal("expected ClearExternalCustodianPeer to remove git_push peer")
	}
}

func TestEffectOutboxCustodian_FailClosedNoAmbientLocalFallback(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	coordConv := "conv-cust-failclosed-coord"
	snap := newCustodianTestSwarm(t, mgr, coordConv, "Custodian Fail-Closed")

	var localCalls atomic.Int32
	if err := mgr.RegisterEffectDestination(&FuncEffectDestination{
		Space:      EffectNamespaceGitPush,
		Idempotent: true,
		ExecFn: func(_ adapter.EffectIntent, _ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			localCalls.Add(1)
			return adapter.OutcomeConfirmed, nil
		},
		QueryFn: func(_ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			localCalls.Add(1)
			return adapter.OutcomeNotDispatched, nil
		},
	}); err != nil {
		t.Fatalf("RegisterEffectDestination(git_push): %v", err)
	}

	policyHash := strings.Repeat("b", 64)
	if err := mgr.SetExternalCustodianPeer(EffectNamespaceGitPush, DefaultExternalCustodianPeer(EffectNamespaceGitPush, "custodian-peer-1", policyHash)); err != nil {
		t.Fatalf("SetExternalCustodianPeer: %v", err)
	}

	if _, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:        snap.SwarmID,
		CallerConvID:   coordConv,
		EffectID:       "eff-git-nil-custodian",
		Namespace:      EffectNamespaceGitPush,
		IdempotencyKey: "idem-git-nil-1",
		Target:         "origin/main",
		Payload:        json.RawMessage(`{"branch":"main","commit":"abc123"}`),
	}); err != nil {
		t.Fatalf("EnqueueExternalEffect: %v", err)
	}

	// Custodian is nil -> MUST fail closed with ErrExternalCustodianUnavailable and NEVER invoke local dest.
	if _, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-git-nil-custodian",
	}); !errors.Is(err, ErrExternalCustodianUnavailable) {
		t.Fatalf("expected ErrExternalCustodianUnavailable when custodian is nil, got %v", err)
	}
	if localCalls.Load() != 0 {
		t.Fatalf("local destination MUST NOT be called when custodian peer is configured and custodian is nil, got %d", localCalls.Load())
	}
	recBefore, err := mgr.GetExternalEffect(snap.SwarmID, coordConv, "eff-git-nil-custodian")
	if err != nil || recBefore.Confirmed || recBefore.Phase == adapter.EffectPhaseConfirmed {
		t.Fatalf("expected unconfirmed record when custodian nil, got rec=%+v err=%v", recBefore, err)
	}

	// Wire custodian while local destination remains registered -> custodian executes, local stub still == 0!
	custodian := &stubExternalCustodian{
		fn: func(_ context.Context, req ExternalCustodianApplyRequest) (ExternalCustodianApplyResult, error) {
			return ExternalCustodianApplyResult{
				Confirmed:          true,
				CustodianPeerID:    req.PeerID,
				PolicyHash:         policyHash,
				ExternalReceiptID:  "rcpt-git-001",
				ReceiptSignature:   "sig-ed25519-001",
				ActionCardVerified: false,
			}, nil
		},
	}
	mgr.SetExternalCustodian(custodian)

	applied, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-git-nil-custodian",
	})
	if err != nil {
		t.Fatalf("ApplyExternalEffect with wired custodian: %v", err)
	}
	if localCalls.Load() != 0 {
		t.Fatalf("local destination MUST NOT be called when custodian succeeds, got %d", localCalls.Load())
	}
	if custodian.callCount() != 1 {
		t.Fatalf("expected 1 custodian call, got %d", custodian.callCount())
	}
	if !applied.Confirmed || applied.Phase != adapter.EffectPhaseConfirmed ||
		applied.CustodianPeerID != "custodian-peer-1" ||
		applied.CustodianPolicyHash != policyHash ||
		applied.ExternalReceiptID != "rcpt-git-001" ||
		applied.CustodianReceiptSig != "sig-ed25519-001" ||
		applied.ReceiptHash == "" || applied.CheckpointHead == "" {
		t.Fatalf("unexpected confirmed custodian record: %+v", applied)
	}

	// ReconcilePendingEffects on an uncertain custodian effect MUST NOT fall back to local dest either.
	custodian.mu.Lock()
	custodian.fn = func(_ context.Context, _ ExternalCustodianApplyRequest) (ExternalCustodianApplyResult, error) {
		return ExternalCustodianApplyResult{}, errors.New("remote custodian offline")
	}
	custodian.mu.Unlock()
	if _, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-git-reconcile-no-local",
		Namespace:    EffectNamespaceGitPush,
		Payload:      json.RawMessage(`{"branch":"feat"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-git-reconcile-no-local",
	}); err == nil {
		t.Fatal("expected custodian error")
	}
	rep, err := mgr.ReconcilePendingEffects(ctx, snap.SwarmID)
	if err != nil {
		t.Fatalf("ReconcilePendingEffects: %v", err)
	}
	if localCalls.Load() != 0 || rep.Quarantined != 1 {
		t.Fatalf("reconcile must fail closed without calling local dest: localCalls=%d rep=%+v", localCalls.Load(), rep)
	}
}

func TestEffectOutboxCustodian_ReleaseActionCardAndGitPushAutonomous(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	coordConv := "conv-cust-release-coord"
	snap := newCustodianTestSwarm(t, mgr, coordConv, "Custodian Release vs GitPush")
	policyHash := strings.Repeat("c", 64)

	// Configure peers WITHOUT registering any local destinations.
	if err := mgr.SetExternalCustodianPeer(EffectNamespaceGitPush, DefaultExternalCustodianPeer(EffectNamespaceGitPush, "peer-git", policyHash)); err != nil {
		t.Fatal(err)
	}
	if err := mgr.SetExternalCustodianPeer(EffectNamespaceRelease, DefaultExternalCustodianPeer(EffectNamespaceRelease, "peer-rel", policyHash)); err != nil {
		t.Fatal(err)
	}

	var allowActionCard atomic.Bool
	custodian := &stubExternalCustodian{
		fn: func(_ context.Context, req ExternalCustodianApplyRequest) (ExternalCustodianApplyResult, error) {
			return ExternalCustodianApplyResult{
				Confirmed:          true,
				CustodianPeerID:    req.PeerID,
				PolicyHash:         policyHash,
				ExternalReceiptID:  "rcpt-" + req.EffectID,
				ReceiptSignature:   "sig-" + req.EffectID,
				ActionCardVerified: allowActionCard.Load(),
			}, nil
		},
	}
	mgr.SetExternalCustodian(custodian)

	// 1. git_push runs autonomously with RequireActionCard=false even when ActionCardVerified=false.
	if _, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:        snap.SwarmID,
		CallerConvID:   coordConv,
		EffectID:       "eff-push-auto",
		Namespace:      EffectNamespaceGitPush,
		IdempotencyKey: "idem-push-1",
		EffectType:     "git_push_tag",
		Target:         "refs/tags/v1.4.0",
		Payload:        json.RawMessage(`{"remote":"origin","ref":"v1.4.0"}`),
	}); err != nil {
		t.Fatalf("EnqueueExternalEffect(git_push): %v", err)
	}
	pushRec, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-push-auto",
	})
	if err != nil {
		t.Fatalf("ApplyExternalEffect(git_push): %v", err)
	}
	pushReq := custodian.lastCall()
	if pushReq.RequireActionCard || pushReq.Namespace != EffectNamespaceGitPush || pushReq.EffectType != "git_push_tag" || pushReq.Target != "refs/tags/v1.4.0" || pushReq.Payload["ref"] != "v1.4.0" || pushReq.Digest == "" || pushReq.FenceGeneration == 0 {
		t.Fatalf("unexpected git_push custodian request: %+v", pushReq)
	}
	if !pushRec.Confirmed || pushRec.Phase != adapter.EffectPhaseConfirmed || pushRec.ActionCardVerified {
		t.Fatalf("expected autonomous git_push confirmation, got %+v", pushRec)
	}

	// 2. release strictly sets RequireActionCard=true and rejects ActionCardVerified=false.
	if _, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:        snap.SwarmID,
		CallerConvID:   coordConv,
		EffectID:       "eff-rel-strict",
		Namespace:      EffectNamespaceRelease,
		IdempotencyKey: "idem-rel-1",
		Target:         "github-release/v1.4.0",
		Payload:        json.RawMessage(`{"tag":"v1.4.0","draft":false}`),
	}); err != nil {
		t.Fatalf("EnqueueExternalEffect(release): %v", err)
	}
	unverifiedRec, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-rel-strict",
	})
	if !errors.Is(err, ErrExternalCustodianActionCard) || !errors.Is(err, ErrActionCardRequired) {
		t.Fatalf("expected ErrExternalCustodianActionCard / ErrActionCardRequired, got %v", err)
	}
	relReq := custodian.lastCall()
	if !relReq.RequireActionCard {
		t.Fatal("expected RequireActionCard=true in release custodian request")
	}
	if unverifiedRec == nil || unverifiedRec.Confirmed || unverifiedRec.Phase == adapter.EffectPhaseConfirmed || !unverifiedRec.Reconcile || unverifiedRec.ReceiptHash != "" {
		t.Fatalf("unverified release must stay unconfirmed/reconcile, got %+v", unverifiedRec)
	}

	// 3. Once ActionCardVerified=true, release confirms cleanly and persists across restart!
	allowActionCard.Store(true)
	verifiedRec, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-rel-strict",
	})
	if err != nil {
		t.Fatalf("ApplyExternalEffect(release verified): %v", err)
	}
	if !verifiedRec.Confirmed || verifiedRec.Phase != adapter.EffectPhaseConfirmed || !verifiedRec.ActionCardVerified || verifiedRec.ReceiptHash == "" || verifiedRec.CheckpointHead == "" {
		t.Fatalf("expected verified release confirmed with receipt & checkpoint, got %+v", verifiedRec)
	}
	callsBeforeRestart := custodian.callCount()

	// Verify persisted record across Manager restart and replay idempotency.
	mgr.Close()
	mgr2, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(mgr2): %v", err)
	}
	defer mgr2.Close()
	if err := mgr2.SetExternalCustodianPeer(EffectNamespaceRelease, DefaultExternalCustodianPeer(EffectNamespaceRelease, "peer-rel", policyHash)); err != nil {
		t.Fatal(err)
	}
	mgr2.SetExternalCustodian(custodian)

	reloaded, err := mgr2.GetExternalEffect(snap.SwarmID, coordConv, "eff-rel-strict")
	if err != nil {
		t.Fatalf("GetExternalEffect after restart: %v", err)
	}
	if !reloaded.Confirmed || !reloaded.ActionCardVerified || reloaded.ReceiptHash != verifiedRec.ReceiptHash || reloaded.ExternalReceiptID != "rcpt-eff-rel-strict" {
		t.Fatalf("persisted custodian fields lost on reload: got=%+v want=%+v", reloaded, verifiedRec)
	}
	replayed, err := mgr2.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-rel-strict",
	})
	if err != nil || !replayed.Confirmed || custodian.callCount() != callsBeforeRestart {
		t.Fatalf("expected post-restart replay to skip custodian: count=%d want=%d err=%v rec=%+v", custodian.callCount(), callsBeforeRestart, err, replayed)
	}
}

func TestEffectOutboxCustodian_PolicyMismatchErrorAndIdempotentReplay(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	coordConv := "conv-cust-policy-coord"
	snap := newCustodianTestSwarm(t, mgr, coordConv, "Custodian Policy Error Replay")
	expectedHash := strings.Repeat("d", 64)
	wrongHash := strings.Repeat("e", 64)

	var localCalls atomic.Int32
	if err := mgr.RegisterEffectDestination(&FuncEffectDestination{
		Space:      EffectNamespaceRelease,
		Idempotent: true,
		ExecFn: func(_ adapter.EffectIntent, _ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			localCalls.Add(1)
			return adapter.OutcomeConfirmed, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := mgr.SetExternalCustodianPeer(EffectNamespaceRelease, DefaultExternalCustodianPeer(EffectNamespaceRelease, "peer-policy", expectedHash)); err != nil {
		t.Fatal(err)
	}
	if err := mgr.SetExternalCustodianPeer(EffectNamespaceCI, DefaultExternalCustodianPeer(EffectNamespaceCI, "peer-ci", expectedHash)); err != nil {
		t.Fatal(err)
	}

	// 1. Policy hash mismatch rejected with ErrExternalCustodianPolicy and NOT confirmed.
	custodian := &stubExternalCustodian{
		fn: func(_ context.Context, req ExternalCustodianApplyRequest) (ExternalCustodianApplyResult, error) {
			switch req.EffectID {
			case "eff-policy-mismatch":
				return ExternalCustodianApplyResult{
					Confirmed:          true,
					CustodianPeerID:    req.PeerID,
					PolicyHash:         wrongHash,
					ActionCardVerified: true,
				}, nil
			case "eff-custodian-error":
				return ExternalCustodianApplyResult{CustodianPeerID: req.PeerID}, errors.New("custodian circuit unreachable")
			case "eff-unconfirmed":
				return ExternalCustodianApplyResult{
					Confirmed:          false,
					CustodianPeerID:    req.PeerID,
					PolicyHash:         expectedHash,
					ActionCardVerified: true,
				}, nil
			default:
				return ExternalCustodianApplyResult{
					Confirmed:          true,
					CustodianPeerID:    req.PeerID,
					PolicyHash:         expectedHash,
					ExternalReceiptID:  "rcpt-" + req.EffectID,
					ReceiptSignature:   "sig-" + req.EffectID,
					ActionCardVerified: true,
				}, nil
			}
		},
	}
	mgr.SetExternalCustodian(custodian)

	for _, tc := range []struct {
		id string
		ns string
	}{
		{"eff-policy-mismatch", EffectNamespaceRelease},
		{"eff-custodian-error", EffectNamespaceRelease},
		{"eff-unconfirmed", EffectNamespaceRelease},
		{"eff-replay-once", EffectNamespaceCI},
		{"eff-stale-fence", EffectNamespaceCI},
	} {
		if _, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			EffectID:     tc.id,
			Namespace:    tc.ns,
			Payload:      json.RawMessage(fmt.Sprintf(`{"id":%q}`, tc.id)),
		}); err != nil {
			t.Fatalf("EnqueueExternalEffect(%s): %v", tc.id, err)
		}
	}

	mismatchRec, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, EffectID: "eff-policy-mismatch",
	})
	if !errors.Is(err, ErrExternalCustodianPolicy) {
		t.Fatalf("expected ErrExternalCustodianPolicy, got %v", err)
	}
	if mismatchRec == nil || mismatchRec.Confirmed || mismatchRec.Phase != adapter.EffectPhaseUnknown || mismatchRec.CustodianPolicyHash != wrongHash || mismatchRec.ReceiptHash != "" {
		t.Fatalf("expected unconfirmed mismatch record, got %+v", mismatchRec)
	}

	// 2. Custodian error marks record safely without invoking local dest.
	errRec, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, EffectID: "eff-custodian-error",
	})
	if err == nil || !strings.Contains(err.Error(), "custodian circuit unreachable") {
		t.Fatalf("expected custodian error, got %v", err)
	}
	if errRec == nil || errRec.Confirmed || errRec.Phase != adapter.EffectPhaseUnknown || !errRec.Reconcile || errRec.ReceiptHash != "" {
		t.Fatalf("expected safe unconfirmed record after custodian error, got %+v", errRec)
	}

	// 3. Unconfirmed result leaves record unconfirmed.
	unconfRec, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, EffectID: "eff-unconfirmed",
	})
	if err == nil || unconfRec == nil || unconfRec.Confirmed || unconfRec.Phase != adapter.EffectPhaseUnknown || !unconfRec.Reconcile {
		t.Fatalf("expected unconfirmed error record, got rec=%+v err=%v", unconfRec, err)
	}

	// 4. Stale fence fails closed before invoking custodian.
	staleFence, err := mgr.ActiveSwarmFence(snap.SwarmID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.RotateSwarmFenceEpoch(ctx, snap.SwarmID, "owner-gen2"); err != nil {
		t.Fatal(err)
	}
	callsBeforeStale := custodian.callCount()
	if _, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, EffectID: "eff-stale-fence", Fence: &staleFence,
	}); !errors.Is(err, adapter.ErrFenced) {
		t.Fatalf("expected adapter.ErrFenced on stale fence, got %v", err)
	}
	if custodian.callCount() != callsBeforeStale {
		t.Fatalf("stale fence must not invoke custodian: before=%d after=%d", callsBeforeStale, custodian.callCount())
	}

	// 5. Concurrent -race replay on confirmed effect invokes custodian strictly once!
	var replayCalls atomic.Int32
	custodian.mu.Lock()
	origFn := custodian.fn
	custodian.fn = func(c context.Context, req ExternalCustodianApplyRequest) (ExternalCustodianApplyResult, error) {
		if req.EffectID == "eff-replay-once" {
			replayCalls.Add(1)
		}
		return origFn(c, req)
	}
	custodian.mu.Unlock()

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	results := make(chan *ExternalEffectRecord, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec, applyErr := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
				SwarmID: snap.SwarmID, CallerConvID: coordConv, EffectID: "eff-replay-once",
			})
			if applyErr != nil {
				errs <- applyErr
				return
			}
			results <- rec
		}()
	}
	wg.Wait()
	close(errs)
	close(results)
	for e := range errs {
		t.Fatalf("concurrent replay error: %v", e)
	}
	if replayCalls.Load() != 1 {
		t.Fatalf("expected custodian called strictly once for eff-replay-once, got %d", replayCalls.Load())
	}
	var receiptHash string
	for r := range results {
		if !r.Confirmed || r.Phase != adapter.EffectPhaseConfirmed || r.ReceiptHash == "" {
			t.Fatalf("expected confirmed replay record, got %+v", r)
		}
		if receiptHash == "" {
			receiptHash = r.ReceiptHash
		} else if r.ReceiptHash != receiptHash {
			t.Fatalf("inconsistent receipt hash across replay: %q vs %q", r.ReceiptHash, receiptHash)
		}
	}
	if localCalls.Load() != 0 {
		t.Fatalf("local destination call count must be 0, got %d", localCalls.Load())
	}
}
