package recheck

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	eventumcontract "github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	internalposta "github.com/WillBeebe/nectere/v2/internal/posta"
	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
	"github.com/WillBeebe/nexum/v3/nex"
	libposta "github.com/WillBeebe/posta"
	"github.com/WillBeebe/posta/keyring"
	"github.com/WillBeebe/vestigium"
	_ "modernc.org/sqlite"
)

type bridgeTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func newBridgeClock(start time.Time) *bridgeTestClock {
	return &bridgeTestClock{now: start.UTC()}
}

func (c *bridgeTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *bridgeTestClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

type captureEventumSink struct {
	mu     sync.Mutex
	events []ScheduledEventumEvent
}

func (s *captureEventumSink) SchedulePostaEvent(_ context.Context, ev eventumcontract.Event, fireAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, ScheduledEventumEvent{Event: ev, FireAt: fireAt})
	return nil
}

func (s *captureEventumSink) Snapshot() []ScheduledEventumEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events)
}

type bridgePostaEnv struct {
	t        *testing.T
	clk      *bridgeTestClock
	coordID  *libposta.PrivateIdentity
	peerID   *libposta.PrivateIdentity
	carolID  *libposta.PrivateIdentity
	coordSvc *internalposta.Service
}

func newBridgePostaEnv(t *testing.T, start time.Time) *bridgePostaEnv {
	t.Helper()
	clk := newBridgeClock(start)
	coordID, err := libposta.GenerateIdentity("coord")
	if err != nil {
		t.Fatalf("GenerateIdentity(coord): %v", err)
	}
	peerID, err := libposta.GenerateIdentity("peer-lab")
	if err != nil {
		t.Fatalf("GenerateIdentity(peer-lab): %v", err)
	}
	carolID, err := libposta.GenerateIdentity("carol")
	if err != nil {
		t.Fatalf("GenerateIdentity(carol): %v", err)
	}
	root := t.TempDir()
	svc, err := internalposta.OpenService(internalposta.Config{
		Enabled:               true,
		SpoolDir:              filepath.Join(root, "spool"),
		CheckpointPath:        filepath.Join(root, "cp", "keyring.cp.json"),
		ServiceCheckpointPath: filepath.Join(root, "cp", "service.cp.json"),
		LocalIdentityID:       coordID.ID,
		LocalIdentityPub:      coordID.Public,
		Keys:                  internalposta.NewStaticKeyProvider(coordID),
		Clock:                 clk.Now,
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })

	pinContact := func(id *libposta.PrivateIdentity) {
		if _, err := svc.PinContactOutOfBand(context.Background(), internalposta.ContactRecord{
			ContactID:         id.ID,
			DisplayName:       "Peer " + id.ID,
			AllowedRoutes:     []string{internalposta.RouteDirectSSH, internalposta.RouteOfflineFile},
			SSHHostAlias:      id.ID + "-ssh",
			ReplyMailboxAlias: id.ID + "-reply",
			Approved:          true,
			Status:            internalposta.ContactStatusApproved,
		}, id.Public, keyring.OperatorConfirmation{
			Confirmed: true, OperatorID: "op-coord", ConfirmedAt: clk.Now(),
			ExpectedContactID: id.ID, ExpectedNewFP: id.Public.Fingerprint, ExpectedGeneration: 0,
		}, "qr-verified"); err != nil {
			t.Fatalf("PinContactOutOfBand(%s): %v", id.ID, err)
		}
	}
	pinContact(peerID)
	pinContact(carolID)

	return &bridgePostaEnv{t: t, clk: clk, coordID: coordID, peerID: peerID, carolID: carolID, coordSvc: svc}
}

func signedNodeForOutput(t *testing.T, runID, nodeID, output string) *engine.NodeRunState {
	t.Helper()
	dir := t.TempDir()
	key, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dir, "vault.key"))
	if err != nil {
		t.Fatal(err)
	}
	l, err := nexumledger.OpenRunLedger(dir, runID, "Posta recheck return", "Bound only", "Verify", key)
	if err != nil {
		t.Fatal(err)
	}
	a, err := l.RegisterAndClaimTask(nodeID, "verify claim", "verified", nil, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	f, err := l.CompleteAttempt(a, nex.TaskAccepted, output, "Verified", nil)
	if err != nil {
		t.Fatal(err)
	}
	return &engine.NodeRunState{
		ID: nodeID, Status: engine.NodeStatusCompleted, Outcome: string(nex.TaskAccepted),
		NexumTaskID: f.TaskID, NexumProtocolID: f.ProtocolID, NexumHead: f.Head,
		Finalized: f, Output: output, HandoffDigest: f.Digest,
	}
}

func sealRecheckReply(t *testing.T, signer *libposta.PrivateIdentity, recipient libposta.PublicIdentity, rec PostaDispatchRecord, decision, evidenceDigest string, now, expiresAt time.Time) (*libposta.Envelope, libposta.Invitation) {
	t.Helper()
	inv, err := (libposta.ResponseProfile{
		OriginalEnvelopeDigest: rec.EnvelopeDigest,
		OriginalInvitationID:   rec.InvitationID,
		Revision:               1,
		Decision:               decision,
		OriginalProfile:        libposta.ProfileRecheck,
		EvidenceDigest:         evidenceDigest,
		Expiry:                 expiresAt,
	}).ToInvitation(libposta.InvitationMeta{
		WorkRef: "reply-" + rec.ClaimID,
		Summary: "Recheck reply: " + decision,
	})
	if err != nil {
		t.Fatalf("ResponseProfile.ToInvitation: %v", err)
	}
	env, err := libposta.Seal(signer, recipient, inv, libposta.SealOptions{
		Now: now, ExpiresAt: expiresAt,
	})
	if err != nil {
		t.Fatalf("posta.Seal(reply): %v", err)
	}
	return env, inv
}

func TestPostaRecheckBridgeDisabledByDefaultAndOperatorBindings(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)

	// 1. Disabled by default: refuses all operations cleanly.
	disabledBridge, err := NewPostaRecheckBridge(PostaBridgeConfig{})
	if err != nil {
		t.Fatalf("NewPostaRecheckBridge(disabled): %v", err)
	}
	if disabledBridge.Enabled() {
		t.Fatalf("expected bridge disabled by default")
	}
	if _, err := disabledBridge.ObserveAndEmit(ctx); !errors.Is(err, ErrPostaBridgeDisabled) {
		t.Fatalf("ObserveAndEmit disabled err = %v, want ErrPostaBridgeDisabled", err)
	}
	if _, err := disabledBridge.ApplyReturn(ctx, PostaRecheckReturn{}); !errors.Is(err, ErrPostaBridgeDisabled) {
		t.Fatalf("ApplyReturn disabled err = %v, want ErrPostaBridgeDisabled", err)
	}
	if _, err := disabledBridge.HandleEventumEvent(ctx, eventumcontract.Event{}); !errors.Is(err, ErrPostaBridgeDisabled) {
		t.Fatalf("HandleEventumEvent disabled err = %v, want ErrPostaBridgeDisabled", err)
	}

	// 2. Invalid operator bindings fail closed at construction.
	env := newBridgePostaEnv(t, base)
	g := vestigium.New()
	addClaim(t, g, base, "c1", nil, base.Add(-time.Minute))
	graphPath := saveTestGraph(t, g)
	statePath := filepath.Join(t.TempDir(), "bridge.json")

	for name, badBind := range map[string]PostaRecheckBinding{
		"missing_recipient": {Binding: Binding{PipelineID: "p1", Node: "verify", TTL: "1h"}, ExpectedMethod: "speculum/byte/v1"},
		"missing_method":    {Binding: Binding{PipelineID: "p1", Node: "verify", TTL: "1h"}, RecipientContactID: env.peerID.ID},
		"bad_reminder_lead": {Binding: Binding{PipelineID: "p1", Node: "verify", TTL: "1h"}, RecipientContactID: env.peerID.ID, ExpectedMethod: "m1", InvitationTTL: time.Hour, ReminderLeadTime: time.Hour},
		"invalid_pipeline":  {Binding: Binding{Node: "verify", TTL: "1h"}, RecipientContactID: env.peerID.ID, ExpectedMethod: "m1"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := NewPostaRecheckBridge(PostaBridgeConfig{
				Enabled: true, GraphPath: graphPath, StatePath: statePath,
				PostaService: env.coordSvc, Bindings: map[string]PostaRecheckBinding{"c1": badBind},
				Clock: env.clk.Now,
			}); !errors.Is(err, ErrPostaBridgeInvalidConfig) {
				t.Fatalf("expected ErrPostaBridgeInvalidConfig, got %v", err)
			}
		})
	}

	// 3. Unbound stale claim never emits an invitation.
	bridge, err := NewPostaRecheckBridge(PostaBridgeConfig{
		Enabled: true, GraphPath: graphPath, StatePath: statePath,
		PostaService: env.coordSvc, Bindings: map[string]PostaRecheckBinding{},
		Clock: env.clk.Now,
	})
	if err != nil {
		t.Fatalf("NewPostaRecheckBridge(empty bindings): %v", err)
	}
	rep, err := bridge.ObserveAndEmit(ctx)
	if err != nil {
		t.Fatalf("ObserveAndEmit(unbound): %v", err)
	}
	if len(rep.Items) != 1 || rep.Items[0].ClaimID != "c1" || rep.Items[0].Status != StatusUnbound {
		t.Fatalf("expected unbound item, got %+v", rep.Items)
	}
	outbox, _ := env.coordSvc.ListOutbox(ctx, internalposta.ListOutboxFilter{IncludeTerminal: true})
	if len(outbox) != 0 {
		t.Fatalf("expected 0 outbox items for unbound claim, got %d", len(outbox))
	}
}

func TestPostaRecheckBridgeMidReviewChangeSelectiveFanoutAndDedupe(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 25, 11, 0, 0, 0, time.UTC)
	env := newBridgePostaEnv(t, base)
	sink := &captureEventumSink{}

	// Multi-lab DAG:
	//   lab-a -> conclusion-a \
	//                           -> aggregate
	//   lab-b -> conclusion-b /
	g := vestigium.New()
	farExp := base.Add(48 * time.Hour)
	addClaim(t, g, base, "lab-a", nil, farExp)
	addClaim(t, g, base, "lab-b", nil, farExp)
	addClaim(t, g, base, "conclusion-a", []string{"lab-a"}, farExp)
	addClaim(t, g, base, "conclusion-b", []string{"lab-b"}, farExp)
	addClaim(t, g, base, "aggregate", []string{"conclusion-a", "conclusion-b"}, farExp)
	graphPath := saveTestGraph(t, g)
	statePath := filepath.Join(t.TempDir(), "bridge-state.json")

	bindings := map[string]PostaRecheckBinding{
		"conclusion-a": {
			Binding: Binding{PipelineID: "p-concl-a", Node: "verify", TTL: "12h"}, BindingID: "bind-ca",
			RecipientContactID: env.peerID.ID, RouteID: internalposta.RouteDirectSSH,
			ExpectedMethod: "concordia/summary/v1", InvitationTTL: 4 * time.Hour, ReminderLeadTime: 30 * time.Minute,
		},
		"conclusion-b": {
			Binding: Binding{PipelineID: "p-concl-b", Node: "verify", TTL: "12h"}, BindingID: "bind-cb",
			RecipientContactID: env.peerID.ID, RouteID: internalposta.RouteDirectSSH,
			ExpectedMethod: "concordia/summary/v1", InvitationTTL: 4 * time.Hour, ReminderLeadTime: 30 * time.Minute,
		},
		"aggregate": {
			Binding: Binding{PipelineID: "p-agg", Node: "verify", TTL: "12h"}, BindingID: "bind-agg",
			RecipientContactID: env.peerID.ID, RouteID: internalposta.RouteDirectSSH,
			ExpectedMethod: "concordia/weighted-mean/v1", InvitationTTL: 4 * time.Hour, ReminderLeadTime: 30 * time.Minute,
		},
	}

	bridge, err := NewPostaRecheckBridge(PostaBridgeConfig{
		Enabled: true, GraphPath: graphPath, StatePath: statePath,
		PostaService: env.coordSvc, Bindings: bindings, Clock: env.clk.Now, EventumSink: sink,
	})
	if err != nil {
		t.Fatalf("NewPostaRecheckBridge: %v", err)
	}

	// 1. Fresh graph emits zero invitations.
	freshRep, err := bridge.ObserveAndEmit(ctx)
	if err != nil || len(freshRep.Items) != 0 {
		t.Fatalf("expected no-op on fresh graph, got %+v err=%v", freshRep, err)
	}

	// 2. Correct lab-a (v2): ONLY conclusion-a (ready) and aggregate (blocked) are stale.
	//    lab-b and conclusion-b stay fresh and untouched.
	env.clk.Advance(5 * time.Minute)
	v2 := testDigest("lab-a:v2")
	if err := vestigium.Update(graphPath, func(cur *vestigium.Graph) error {
		_, err := cur.Revise(vestigium.ClaimRevision{ID: "lab-a", EvidenceSHA256: &v2}, env.clk.Now())
		return err
	}); err != nil {
		t.Fatalf("revise lab-a v2: %v", err)
	}

	pass1, err := bridge.ObserveAndEmit(ctx)
	if err != nil {
		t.Fatalf("ObserveAndEmit pass1: %v", err)
	}
	if len(pass1.Items) != 2 {
		t.Fatalf("expected 2 affected claims (conclusion-a, aggregate), got %+v", pass1.Items)
	}
	if pass1.Items[0].ClaimID != "conclusion-a" || pass1.Items[0].Status != BridgeStateDispatched {
		t.Fatalf("expected conclusion-a dispatched first, got %+v", pass1.Items[0])
	}
	if pass1.Items[1].ClaimID != "aggregate" || pass1.Items[1].Status != StatusBlocked || !slices.Equal(pass1.Items[1].BlockedBy, []string{"conclusion-a"}) {
		t.Fatalf("expected aggregate blocked by conclusion-a, got %+v", pass1.Items[1])
	}
	firstKey := pass1.Items[0].DedupeKey
	rec1, ok := bridge.DispatchRecord(firstKey)
	if !ok {
		t.Fatalf("missing dispatch record for %s", firstKey)
	}

	// 3. Re-running ObserveAndEmit for the unchanged tuple deduplicates cleanly (zero duplicate outbox envelopes).
	passDup, err := bridge.ObserveAndEmit(ctx)
	if err != nil {
		t.Fatalf("ObserveAndEmit dedupe pass: %v", err)
	}
	if passDup.Items[0].Status != "deduplicated" || passDup.Items[0].OutboxID != rec1.OutboxID {
		t.Fatalf("expected deduplicated conclusion-a with same OutboxID, got %+v", passDup.Items[0])
	}
	outbox, _ := env.coordSvc.ListOutbox(ctx, internalposta.ListOutboxFilter{IncludeTerminal: true})
	if len(outbox) != 1 {
		t.Fatalf("expected exactly 1 outbox item after dedupe, got %d", len(outbox))
	}

	// 4. Mid-review input change: lab-a is revised AGAIN to v3 BEFORE peer returns the v2 result!
	env.clk.Advance(10 * time.Minute)
	v3 := testDigest("lab-a:v3")
	if err := vestigium.Update(graphPath, func(cur *vestigium.Graph) error {
		_, err := cur.Revise(vestigium.ClaimRevision{ID: "lab-a", EvidenceSHA256: &v3}, env.clk.Now())
		return err
	}); err != nil {
		t.Fatalf("revise lab-a v3: %v", err)
	}

	// Peer returns a cryptographically valid finalized Nexum handoff for the OLD v2 snapshot -> MUST be discarded as superseded!
	staleNode := signedNodeForOutput(t, "run-ca-v2", "verify", "conclusion-a-from-v2")
	staleRepEnv, staleRepInv := sealRecheckReply(t, env.peerID, env.coordID.Public, rec1, "verified", "sha256:"+staleNode.HandoffDigest, env.clk.Now(), rec1.ExpiresAt)
	supRes, err := bridge.ApplyReturn(ctx, PostaRecheckReturn{
		DedupeKey: firstKey, ReplyEnvelope: staleRepEnv, ReplyInvitation: staleRepInv, Node: staleNode,
	})
	if err != nil {
		t.Fatalf("ApplyReturn(superseded): %v", err)
	}
	if supRes.Status != StatusSuperseded || supRes.Reason != reasonUpstreamChanged {
		t.Fatalf("expected StatusSuperseded (%s), got %+v", reasonUpstreamChanged, supRes)
	}
	if env.coordSvc.Metrics().SupersededResultsTotal != 1 {
		t.Fatalf("expected SupersededResultsTotal=1, got %d", env.coordSvc.Metrics().SupersededResultsTotal)
	}
	// Verify conclusion-a was NOT updated by the superseded v2 result.
	gAfterSup, _ := vestigium.Load(graphPath)
	caSup, _ := gAfterSup.Get("conclusion-a")
	if caSup.Revision != 1 {
		t.Fatalf("superseded result mutated conclusion-a revision to %d", caSup.Revision)
	}

	// 5. Next pass emits ONE new invitation for conclusion-a with the NEW v3 dependency snapshot.
	pass2, err := bridge.ObserveAndEmit(ctx)
	if err != nil {
		t.Fatalf("ObserveAndEmit pass2: %v", err)
	}
	if pass2.Items[0].ClaimID != "conclusion-a" || pass2.Items[0].Status != BridgeStateDispatched || pass2.Items[0].DedupeKey == firstKey {
		t.Fatalf("expected fresh dispatch for v3 snapshot, got %+v", pass2.Items[0])
	}
	rec2, _ := bridge.DispatchRecord(pass2.Items[0].DedupeKey)

	// Peer verifies v3 snapshot and returns finalized Nexum handoff -> conclusion-a refreshes cleanly.
	v3Node := signedNodeForOutput(t, "run-ca-v3", "verify", "conclusion-a-from-v3")
	v3RepEnv, v3RepInv := sealRecheckReply(t, env.peerID, env.coordID.Public, rec2, "verified", "sha256:"+v3Node.HandoffDigest, env.clk.Now(), rec2.ExpiresAt)
	refA, err := bridge.ApplyReturn(ctx, PostaRecheckReturn{
		DedupeKey: rec2.DedupeKey, ReplyEnvelope: v3RepEnv, ReplyInvitation: v3RepInv, Node: v3Node,
	})
	if err != nil || refA.Status != StatusRefreshed || refA.Digest != v3Node.HandoffDigest {
		t.Fatalf("ApplyReturn(conclusion-a v3): res=%+v err=%v", refA, err)
	}

	// 6. Now aggregate is unblocked (upstream-first!) and emits ONE invitation; conclusion-b is STILL untouched.
	pass3, err := bridge.ObserveAndEmit(ctx)
	if err != nil {
		t.Fatalf("ObserveAndEmit pass3: %v", err)
	}
	if len(pass3.Items) != 1 || pass3.Items[0].ClaimID != "aggregate" || pass3.Items[0].Status != BridgeStateDispatched {
		t.Fatalf("expected only aggregate dispatched now, got %+v", pass3.Items)
	}
	recAgg, _ := bridge.DispatchRecord(pass3.Items[0].DedupeKey)
	aggNode := signedNodeForOutput(t, "run-agg-v3", "verify", "aggregate-with-v3")
	aggRepEnv, aggRepInv := sealRecheckReply(t, env.peerID, env.coordID.Public, recAgg, "verified", "sha256:"+aggNode.HandoffDigest, env.clk.Now(), recAgg.ExpiresAt)
	refAgg, err := bridge.ApplyReturn(ctx, PostaRecheckReturn{
		DedupeKey: recAgg.DedupeKey, ReplyEnvelope: aggRepEnv, ReplyInvitation: aggRepInv, Node: aggNode,
	})
	if err != nil || refAgg.Status != StatusRefreshed {
		t.Fatalf("ApplyReturn(aggregate): res=%+v err=%v", refAgg, err)
	}

	// 7. Final invariant check: ONLY conclusion-a and aggregate refreshed; lab-b and conclusion-b stayed untouched at rev 1.
	gFinal, err := vestigium.Load(graphPath)
	if err != nil {
		t.Fatal(err)
	}
	qFinal, err := gFinal.RevalidationQueue(env.clk.Now())
	if err != nil || len(qFinal) != 0 {
		t.Fatalf("expected empty revalidation queue after refresh, got %+v err=%v", qFinal, err)
	}
	for _, untouched := range []string{"lab-b", "conclusion-b"} {
		c, _ := gFinal.Get(untouched)
		if c.Revision != 1 || c.EvidenceSHA256 != testDigest("initial:"+untouched) {
			t.Fatalf("unrelated claim %q was unexpectedly modified: %+v", untouched, c)
		}
	}
	caFinal, _ := gFinal.Get("conclusion-a")
	aggFinal, _ := gFinal.Get("aggregate")
	if caFinal.Revision != 2 || aggFinal.Revision != 2 {
		t.Fatalf("expected conclusion-a and aggregate at rev 2, got %d and %d", caFinal.Revision, aggFinal.Revision)
	}
}

func TestPostaRecheckBridgeDeclinedFailedTamperedAndEventumNonAuthority(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	env := newBridgePostaEnv(t, base)
	sink := &captureEventumSink{}

	g := vestigium.New()
	addClaim(t, g, base, "c-decline", nil, base.Add(-time.Minute))
	addClaim(t, g, base, "c-fail", nil, base.Add(-time.Minute))
	addClaim(t, g, base, "c-expire", nil, base.Add(-time.Minute))
	graphPath := saveTestGraph(t, g)
	statePath := filepath.Join(t.TempDir(), "bridge.json")

	makeBind := func(id string) PostaRecheckBinding {
		return PostaRecheckBinding{
			Binding: Binding{PipelineID: "p-" + id, Node: "verify", TTL: "6h"},
			RecipientContactID: env.peerID.ID, RouteID: internalposta.RouteDirectSSH,
			ExpectedMethod: "speculum/byte/v1", InvitationTTL: 2 * time.Hour, ReminderLeadTime: 30 * time.Minute,
		}
	}
	bridge, err := NewPostaRecheckBridge(PostaBridgeConfig{
		Enabled: true, GraphPath: graphPath, StatePath: statePath,
		PostaService: env.coordSvc,
		Bindings: map[string]PostaRecheckBinding{
			"c-decline": makeBind("c-decline"),
			"c-fail":    makeBind("c-fail"),
			"c-expire":  makeBind("c-expire"),
		},
		Clock: env.clk.Now, EventumSink: sink,
	})
	if err != nil {
		t.Fatalf("NewPostaRecheckBridge: %v", err)
	}

	pass, err := bridge.ObserveAndEmit(ctx)
	if err != nil || len(pass.Items) != 3 {
		t.Fatalf("ObserveAndEmit: %+v err=%v", pass, err)
	}
	keyByClaim := make(map[string]string, 3)
	for _, it := range pass.Items {
		keyByClaim[it.ClaimID] = it.DedupeKey
	}

	// 1. Declined reply leaves claim stale at rev 1, and cannot later be overwritten by a verified return.
	recDecl, _ := bridge.DispatchRecord(keyByClaim["c-decline"])
	declEnv, declInv := sealRecheckReply(t, env.peerID, env.coordID.Public, recDecl, "decline", "", env.clk.Now(), recDecl.ExpiresAt)
	declRes, err := bridge.ApplyReturn(ctx, PostaRecheckReturn{DedupeKey: recDecl.DedupeKey, ReplyEnvelope: declEnv, ReplyInvitation: declInv})
	if err != nil || declRes.Status != BridgeStateDeclined {
		t.Fatalf("ApplyReturn(decline): res=%+v err=%v", declRes, err)
	}
	lateDeclNode := signedNodeForOutput(t, "run-decl-override", "verify", "should-not-override")
	lateDeclEnv, lateDeclInv := sealRecheckReply(t, env.peerID, env.coordID.Public, recDecl, "verified", "sha256:"+lateDeclNode.HandoffDigest, env.clk.Now(), recDecl.ExpiresAt)
	if _, err := bridge.ApplyReturn(ctx, PostaRecheckReturn{DedupeKey: recDecl.DedupeKey, ReplyEnvelope: lateDeclEnv, ReplyInvitation: lateDeclInv, Node: lateDeclNode}); !errors.Is(err, ErrPostaReturnInvalid) {
		t.Fatalf("expected ErrPostaReturnInvalid when overwriting declined dispatch, got %v", err)
	}

	// 2. Failed reply leaves claim stale at rev 1.
	recFail, _ := bridge.DispatchRecord(keyByClaim["c-fail"])
	failEnv, failInv := sealRecheckReply(t, env.peerID, env.coordID.Public, recFail, "failed", "", env.clk.Now(), recFail.ExpiresAt)
	failRes, err := bridge.ApplyReturn(ctx, PostaRecheckReturn{DedupeKey: recFail.DedupeKey, ReplyEnvelope: failEnv, ReplyInvitation: failInv})
	if err != nil || failRes.Status != StatusFailed {
		t.Fatalf("ApplyReturn(failed): res=%+v err=%v", failRes, err)
	}

	// 3. Tampered Nexum handoff, wrong sender, and extended expiry all fail closed on c-expire.
	recExp, _ := bridge.DispatchRecord(keyByClaim["c-expire"])
	goodNode := signedNodeForOutput(t, "run-exp", "verify", "verified-output")
	tamperedNode := *goodNode
	tamperedNode.Output = "tampered-output"
	okEnv, okInv := sealRecheckReply(t, env.peerID, env.coordID.Public, recExp, "verified", "sha256:"+goodNode.HandoffDigest, env.clk.Now(), recExp.ExpiresAt)
	if _, err := bridge.ApplyReturn(ctx, PostaRecheckReturn{DedupeKey: recExp.DedupeKey, ReplyEnvelope: okEnv, ReplyInvitation: okInv, Node: &tamperedNode}); !errors.Is(err, ErrPostaReturnInvalid) {
		t.Fatalf("expected ErrPostaReturnInvalid for tampered node output, got %v", err)
	}
	// Wrong sender (Carol).
	forgedEnv, forgedInv := sealRecheckReply(t, env.carolID, env.coordID.Public, recExp, "verified", "sha256:"+goodNode.HandoffDigest, env.clk.Now(), recExp.ExpiresAt)
	if _, err := bridge.ApplyReturn(ctx, PostaRecheckReturn{DedupeKey: recExp.DedupeKey, ReplyEnvelope: forgedEnv, ReplyInvitation: forgedInv, Node: goodNode}); !errors.Is(err, ErrPostaReturnInvalid) {
		t.Fatalf("expected ErrPostaReturnInvalid for wrong sender, got %v", err)
	}
	// Extended expiry.
	extEnv, extInv := sealRecheckReply(t, env.peerID, env.coordID.Public, recExp, "verified", "sha256:"+goodNode.HandoffDigest, env.clk.Now(), recExp.ExpiresAt.Add(time.Hour))
	if _, err := bridge.ApplyReturn(ctx, PostaRecheckReturn{DedupeKey: recExp.DedupeKey, ReplyEnvelope: extEnv, ReplyInvitation: extInv, Node: goodNode}); !errors.Is(err, ErrPostaReturnInvalid) {
		t.Fatalf("expected ErrPostaReturnInvalid for extended expiry, got %v", err)
	}

	// 4. Eventum schedules reminders and expiry ONLY — never approves work!
	events := sink.Snapshot()
	if len(events) != 6 { // 3 claims x (1 reminder + 1 expiry)
		t.Fatalf("expected 6 Eventum scheduled events, got %d", len(events))
	}
	var remEv, expEv eventumcontract.Event
	for _, se := range events {
		if se.Event.Correlation == recExp.DedupeKey {
			if se.Event.Type == EventumTopicReminder {
				remEv = se.Event
			} else if se.Event.Type == EventumTopicExpiry {
				expEv = se.Event
			}
		}
	}
	// Reminder fires advisory notification without approving work.
	remRes, err := bridge.HandleEventumEvent(ctx, remEv)
	if err != nil || remRes.Action != "remind_operator" || remRes.ApprovedWork {
		t.Fatalf("HandleEventumEvent(reminder): %+v err=%v", remRes, err)
	}
	// Eventum trying to approve work fails closed with ErrEventumCannotApproveWork!
	approveAttempt := remEv
	approveAttempt.ID = "ev-approve-attempt"
	approveAttempt.Type = "posta.recheck.approve"
	if _, err := bridge.HandleEventumEvent(ctx, approveAttempt); !errors.Is(err, ErrEventumCannotApproveWork) {
		t.Fatalf("expected ErrEventumCannotApproveWork for approval topic, got %v", err)
	}
	authorityFieldAttempt := remEv
	authorityFieldAttempt.ID = "ev-auth-field"
	authorityFieldAttempt.Data = map[string]any{"approve_work": true}
	if _, err := bridge.HandleEventumEvent(ctx, authorityFieldAttempt); !errors.Is(err, ErrEventumCannotApproveWork) {
		t.Fatalf("expected ErrEventumCannotApproveWork for authority field, got %v", err)
	}

	// Advance clock past expiry and fire Eventum expiry event -> marks expired, claim remains stale, late reply rejected.
	env.clk.Advance(3 * time.Hour)
	expRes, err := bridge.HandleEventumEvent(ctx, expEv)
	if err != nil || expRes.Action != "expire_dispatch" || expRes.State != BridgeStateExpired || expRes.ApprovedWork {
		t.Fatalf("HandleEventumEvent(expiry): %+v err=%v", expRes, err)
	}
	if _, err := bridge.ApplyReturn(ctx, PostaRecheckReturn{DedupeKey: recExp.DedupeKey, ReplyEnvelope: okEnv, ReplyInvitation: okInv, Node: goodNode}); !errors.Is(err, libposta.ErrExpired) {
		t.Fatalf("expected libposta.ErrExpired for late reply, got %v", err)
	}

	// Confirm all three claims remain stale in Vestigium at revision 1.
	gAfter, _ := vestigium.Load(graphPath)
	qAfter, _ := gAfter.RevalidationQueue(env.clk.Now())
	if len(qAfter) != 3 {
		t.Fatalf("expected all 3 declined/failed/expired claims to remain stale, got %+v", qAfter)
	}
}

func TestPostaRecheckBridgeCrashRecoveryBothSidesOfVisibilityPoints(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 25, 14, 0, 0, 0, time.UTC)
	env := newBridgePostaEnv(t, base)

	g := vestigium.New()
	addClaim(t, g, base, "src", nil, base.Add(24*time.Hour))
	addClaim(t, g, base, "build", []string{"src"}, base.Add(-time.Minute)) // stale
	graphPath := saveTestGraph(t, g)
	statePath := filepath.Join(t.TempDir(), "bridge-crash.json")

	bindings := map[string]PostaRecheckBinding{
		"build": {
			Binding: Binding{PipelineID: "p-build", Node: "verify", TTL: "12h"},
			RecipientContactID: env.peerID.ID, RouteID: internalposta.RouteDirectSSH,
			ExpectedMethod: "speculum/byte/v1", InvitationTTL: 4 * time.Hour,
		},
	}
	injected := errors.New("simulated crash")

	openBridge := func(crashAt string) *PostaRecheckBridge {
		b, err := NewPostaRecheckBridge(PostaBridgeConfig{
			Enabled: true, GraphPath: graphPath, StatePath: statePath,
			PostaService: env.coordSvc, Bindings: bindings, Clock: env.clk.Now,
			CrashHook: func(pt string) error {
				if pt == crashAt {
					return injected
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("NewPostaRecheckBridge(%s): %v", crashAt, err)
		}
		return b
	}

	// Visibility Point 1A: Crash BEFORE EnqueueOutbox -> zero outbox items, zero state records.
	if _, err := openBridge("emit_before_enqueue").ObserveAndEmit(ctx); !errors.Is(err, injected) {
		t.Fatalf("expected crash before enqueue, got %v", err)
	}
	outbox0, _ := env.coordSvc.ListOutbox(ctx, internalposta.ListOutboxFilter{IncludeTerminal: true})
	if len(outbox0) != 0 {
		t.Fatalf("expected 0 outbox items after pre-enqueue crash, got %d", len(outbox0))
	}

	// Visibility Point 1B: Crash AFTER EnqueueOutbox commits, BEFORE bridge state persists!
	if _, err := openBridge("emit_after_enqueue_before_state_save").ObserveAndEmit(ctx); !errors.Is(err, injected) {
		t.Fatalf("expected crash after enqueue, got %v", err)
	}
	outbox1, _ := env.coordSvc.ListOutbox(ctx, internalposta.ListOutboxFilter{IncludeTerminal: true})
	if len(outbox1) != 1 {
		t.Fatalf("expected 1 outbox item after post-enqueue crash, got %d", len(outbox1))
	}

	// Recover on fresh bridge instance -> idempotent RequestID + deterministic InvitationID yields
	// the EXACT same OutboxItem and zero duplicate envelopes!
	cleanBridge := openBridge("")
	repEmit, err := cleanBridge.ObserveAndEmit(ctx)
	if err != nil || len(repEmit.Items) != 1 || repEmit.Items[0].OutboxID != outbox1[0].OutboxID {
		t.Fatalf("emit crash recovery failed: rep=%+v wantOutbox=%s err=%v", repEmit, outbox1[0].OutboxID, err)
	}
	outboxAfterRec, _ := env.coordSvc.ListOutbox(ctx, internalposta.ListOutboxFilter{IncludeTerminal: true})
	if len(outboxAfterRec) != 1 {
		t.Fatalf("expected still exactly 1 outbox item after emit recovery, got %d", len(outboxAfterRec))
	}
	rec, ok := cleanBridge.DispatchRecord(repEmit.Items[0].DedupeKey)
	if !ok {
		t.Fatalf("missing recovered dispatch record")
	}

	// Prepare valid return proof for build.
	node := signedNodeForOutput(t, "run-build-1", "verify", "reproduced-build-output")
	repEnv, repInv := sealRecheckReply(t, env.peerID, env.coordID.Public, rec, "verified", "sha256:"+node.HandoffDigest, env.clk.Now(), rec.ExpiresAt)
	retReq := PostaRecheckReturn{DedupeKey: rec.DedupeKey, ReplyEnvelope: repEnv, ReplyInvitation: repInv, Node: node}

	// Visibility Point 2A: Crash BEFORE vestigium.Update (PendingApply saved on disk, graph still rev 1).
	if _, err := openBridge("apply_before_vestigium_update").ApplyReturn(ctx, retReq); !errors.Is(err, injected) {
		t.Fatalf("expected crash before vestigium.Update, got %v", err)
	}
	gPre, _ := vestigium.Load(graphPath)
	if c, _ := gPre.Get("build"); c.Revision != 1 {
		t.Fatalf("expected build still at rev 1 before vestigium.Update, got %d", c.Revision)
	}

	// Visibility Point 2B: Crash AFTER vestigium.Update commits (graph now rev 2), BEFORE bridge state marks refreshed!
	if _, err := openBridge("apply_after_vestigium_update_before_state_save").ApplyReturn(ctx, retReq); !errors.Is(err, injected) {
		t.Fatalf("expected crash after vestigium.Update, got %v", err)
	}
	gMid, _ := vestigium.Load(graphPath)
	if c, _ := gMid.Get("build"); c.Revision != 2 || c.EvidenceSHA256 != node.HandoffDigest {
		t.Fatalf("expected build already at rev 2 after vestigium.Update, got %+v", c)
	}

	// Recover on fresh bridge instance -> detects our committed revision via PendingApply,
	// reconciles state to refreshed WITHOUT double-revising or false supersession!
	recBridge := openBridge("")
	res1, err := recBridge.ApplyReturn(ctx, retReq)
	if err != nil || res1.Status != StatusRefreshed || res1.Digest != node.HandoffDigest {
		t.Fatalf("post-commit recovery ApplyReturn failed: res=%+v err=%v", res1, err)
	}
	gPost, _ := vestigium.Load(graphPath)
	if c, _ := gPost.Get("build"); c.Revision != 2 || c.EvidenceSHA256 != node.HandoffDigest {
		t.Fatalf("expected build still cleanly at rev 2 (no double revise), got %+v", c)
	}
	// Replay a second time after full recovery -> idempotent StatusRefreshed.
	res2, err := recBridge.ApplyReturn(ctx, retReq)
	if err != nil || res2.Status != StatusRefreshed || res2.Digest != node.HandoffDigest {
		t.Fatalf("idempotent replay ApplyReturn failed: res=%+v err=%v", res2, err)
	}
	// Also verify sealed original envelope bytes match deterministic InvitationID.
	origRaw, _, err := env.coordSvc.ReadOutboxSealedBytes(ctx, rec.OutboxID)
	if err != nil {
		t.Fatal(err)
	}
	origEnv, err := libposta.UnmarshalEnvelopeBounded(origRaw, int(policy.MaxEnvelopeBytes))
	if err != nil {
		t.Fatal(err)
	}
	openedOrig, err := libposta.Open(origEnv, env.peerID, env.coordID.Public, libposta.OpenOptions{Now: env.clk.Now()})
	if err != nil {
		t.Fatalf("peer open recovered outbox envelope: %v", err)
	}
	if openedOrig.Invitation.InvitationID != rec.InvitationID {
		t.Fatalf("recovered invitation_id mismatch: envelope has %q, record has %q", openedOrig.Invitation.InvitationID, rec.InvitationID)
	}
}
