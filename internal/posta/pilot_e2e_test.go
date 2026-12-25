package posta

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
	libposta "github.com/WillBeebe/posta"
	"github.com/WillBeebe/posta/keyring"
)

// Every message in the rehearsal carries these. None may be stored in the clear.
const (
	pilotWork    = "PILOTMARKER-WORK"
	pilotSummary = "PILOTMARKER-SUMMARY"
	pilotScope   = "PILOTMARKER-SCOPE"
	pilotReply   = "PILOTMARKER-REPLY"
)

// pilotReport is the redacted record of one rehearsal. One person runs both
// sides here, so it can never stand in for a pilot with two independent owners.
type pilotReport struct {
	Schema            string      `json:"schema"`
	Mode              string      `json:"mode"`
	IndependentOwners bool        `json:"independent_owners"`
	Drills            []pilotStep `json:"drills"`
}

type pilotStep struct {
	Drill   string `json:"drill"`
	Outcome string `json:"outcome"`
}

// pilot is two operators with separate keys, spools, pins and logs. They are
// joined only by a stand-in for the restricted SSH command.
type pilot struct {
	*pair
	t          *testing.T
	bobRemote  *fakeRemote
	bobCourier *Courier
	report     pilotReport
}

func newPilot(t *testing.T) *pilot {
	t.Helper()
	p := &pilot{pair: newPair(t, nil), t: t, bobRemote: &fakeRemote{}}
	p.bobRemote.handlers = map[string]func(remoteCommand, io.Reader, io.Writer) error{
		"alice-ssh": func(_ remoteCommand, in io.Reader, out io.Writer) error {
			return p.alice.svc.ServeReceive(context.Background(), in, out)
		},
	}
	p.restartBob()
	p.report = pilotReport{Schema: "nectere/posta-rehearsal/v1", Mode: "local_disposable_rehearsal"}
	return p
}

// restartBob models a stopped and started daemon: only disk state survives.
func (p *pilot) restartBob() {
	p.t.Helper()
	p.bob.reopen(true)
	c, err := newCourier(p.bob.svc, p.bobRemote, nil)
	if err != nil {
		p.t.Fatal(err)
	}
	c.jitter = func() int64 { return 0 }
	p.bobCourier = c
}

func (p *pilot) restartAlice() {
	p.t.Helper()
	p.alice.reopen(true)
	c, err := newCourier(p.alice.svc, p.remote, nil)
	if err != nil {
		p.t.Fatal(err)
	}
	c.jitter = func() int64 { return 0 }
	p.courier = c
}

func (p *pilot) drill(name, outcome string, run func(t *testing.T)) {
	p.t.Helper()
	if !p.t.Run(name, run) {
		p.t.Fatalf("drill %s failed; later drills depend on it", name)
	}
	p.report.Drills = append(p.report.Drills, pilotStep{name, outcome})
}

func (p *pilot) invite(t *testing.T, from *testHarness, to, ref string) OutboxItem {
	t.Helper()
	item, err := from.svc.EnqueueOutbox(context.Background(), EnqueueRequest{
		ContactID: to, RouteID: RouteDirectSSH, TTL: 12 * time.Hour,
		Invitation: libposta.Invitation{WorkRef: pilotWork + "-" + ref, Action: "review", Summary: pilotSummary + " " + ref, Scope: []string{pilotScope}},
	})
	if err != nil {
		t.Fatalf("invite %s: %v", ref, err)
	}
	return item
}

func deliverTo(t *testing.T, c *Courier, id, want string) OutboxItem {
	t.Helper()
	got, err := c.Deliver(context.Background(), id)
	if err != nil || got.State != want {
		t.Fatalf("deliver = %s, %v; want %s", got.State, err, want)
	}
	return got
}

func openAt(t *testing.T, h *testHarness, id string) OpenResult {
	t.Helper()
	res, err := h.svc.OpenInvitation(context.Background(), OpenRequest{EnvelopeID: id, ActorIsHuman: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return res
}

// decline refuses an open invitation and returns the reply that was delivered.
func decline(t *testing.T, h *testHarness, c *Courier, id string) string {
	t.Helper()
	open := openAt(t, h, id)
	res, err := h.decide(id, policy.DecisionDeclined, open.Item.Revision, &ReplyIntentInput{
		RouteID: RouteDirectSSH, Summary: pilotReply, WorkRef: pilotWork + "-reply", ReplyPolicyEnabled: true, EnqueueImmediately: true,
	})
	if err != nil || res.Item.State != policy.DecisionDeclined || res.OutboxItem == nil || res.Operation != nil {
		t.Fatalf("decline = %+v, %v", res, err)
	}
	return deliverTo(t, c, res.OutboxItem.OutboxID, policy.OutboxDeposited).EnvelopeID
}

func wantDecision(t *testing.T, h *testHarness, replyID, decision string) {
	t.Helper()
	res := openAt(t, h, replyID)
	if res.DecodedProfile == nil || res.DecodedProfile.Response == nil || res.DecodedProfile.Response.Decision != decision {
		t.Fatalf("reply = %+v", res.DecodedProfile)
	}
}

func rotatePeer(t *testing.T, h *testHarness, stmt *keyring.RotationStatement) {
	t.Helper()
	if _, err := h.svc.RotateContactKey(context.Background(), stmt, keyring.OperatorConfirmation{
		Confirmed: true, OperatorID: "op-" + h.bob.ID, ConfirmedAt: h.clock.Now(), ExpectedContactID: stmt.ContactID,
		ExpectedOldFP: stmt.OldFingerprint, ExpectedNewFP: stmt.NewFingerprint, ExpectedGeneration: stmt.NewGeneration,
	}); err != nil {
		t.Fatalf("rotate at %s: %v", h.bob.ID, err)
	}
}

func outboxCount(t *testing.T, h *testHarness) int {
	t.Helper()
	items, err := h.svc.ListOutbox(context.Background(), ListOutboxFilter{IncludeTerminal: true})
	if err != nil {
		t.Fatal(err)
	}
	return len(items)
}

// TestPilotTwoOwnerRehearsal runs the drills from Catena's Posta pilot with
// disposable keys and directories. It opens no network connection.
func TestPilotTwoOwnerRehearsal(t *testing.T) {
	ctx := context.Background()
	p := newPilot(t)
	clock := p.bob.clock

	p.drill("offline_period", "delivered once after the recipient returned", func(t *testing.T) {
		if err := p.bob.svc.Close(); err != nil {
			t.Fatal(err)
		}
		online := p.remote.handlers
		p.remote.handlers = nil
		item := p.invite(t, p.alice, "bob", "offline")
		deliverTo(t, p.courier, item.OutboxID, policy.OutboxDeliveryUncertain)
		p.restartAlice() // The queue must survive the sender stopping too.
		clock.Advance(3 * time.Hour)
		deliverTo(t, p.courier, item.OutboxID, policy.OutboxDeliveryUncertain)
		clock.Advance(2 * time.Hour)
		p.remote.handlers = online
		p.restartBob()
		got := deliverTo(t, p.courier, item.OutboxID, policy.OutboxDeposited)
		if in := p.inbox(t); len(in) != 1 || in[0].EnvelopeID != got.EnvelopeID || in[0].FileSHA256 != item.FileSHA256 {
			t.Fatalf("inbox = %+v", in)
		}
	})

	p.drill("both_owners_refuse", "each refusal reached the other owner and started nothing", func(t *testing.T) {
		wantDecision(t, p.alice, decline(t, p.bob, p.bobCourier, p.inbox(t)[0].EnvelopeID), "decline")
		item := p.invite(t, p.bob, "alice", "to-alice")
		deliverTo(t, p.bobCourier, item.OutboxID, policy.OutboxDeposited)
		wantDecision(t, p.bob, decline(t, p.alice, p.courier, item.EnvelopeID), "decline")
	})

	var oldAlice *libposta.PrivateIdentity
	p.drill("rotated_key", "new key accepted after confirmation; late mail from the old key refused", func(t *testing.T) {
		oldAlice = p.alice.bob
		next, err := libposta.GenerateIdentity("alice")
		if err != nil {
			t.Fatal(err)
		}
		stmt, err := keyring.CreateRotationStatement(oldAlice, next, keyring.RotationOptions{
			OldGeneration: 0, NewGeneration: 1, IssuedAt: clock.Now(), ActivatedAt: clock.Now(), RetiresAt: clock.Now().Add(time.Minute),
		})
		if err != nil {
			t.Fatal(err)
		}
		// Bob has not confirmed the new key yet, so it proves nothing to him.
		_, early := sealInvitation(t, next, p.bob.bob.Public, sampleReproduceInvitation(t, pilotWork+"-early", pilotSummary), clock.Now(), time.Hour)
		if res, err := p.bob.svc.AdmitEnvelopeBytes(ctx, early, AdmitOptions{}); err == nil || res.Admitted {
			t.Fatalf("unconfirmed key was accepted: %+v", res)
		}
		rotatePeer(t, p.alice, stmt)
		rotatePeer(t, p.bob, stmt)
		p.alice.bobKeys.RotateActive(next)
		p.alice.bob = next
		p.restartAlice()
		clock.Advance(2 * time.Minute)

		item := p.invite(t, p.alice, "bob", "rotated")
		got := deliverTo(t, p.courier, item.OutboxID, policy.OutboxDeposited)
		if it, err := p.bob.svc.GetInboxItem(ctx, got.EnvelopeID); err != nil || it.SenderKeyGen != 1 || it.SenderFingerprint != next.Public.Fingerprint {
			t.Fatalf("rotated sender = %+v, %v", it, err)
		}
		_, late := sealInvitation(t, oldAlice, p.bob.bob.Public, sampleReproduceInvitation(t, pilotWork+"-late", pilotSummary), clock.Now(), time.Hour)
		if _, err := p.bob.svc.AdmitEnvelopeBytes(ctx, late, AdmitOptions{}); !errors.Is(err, ErrTrustBlocked) {
			t.Fatalf("late mail from the retired key: %v", err)
		}
		openAt(t, p.bob, got.EnvelopeID)
	})

	p.drill("failed_verification", "mismatched build sent no result; matching build verified on both sides", func(t *testing.T) {
		fx := newSpeculumFixture(t, clock.Now(), "speculum-build-v1", false)
		item, err := p.alice.svc.EnqueueReproduceInvitation(ctx, EnqueueReproduceRequest{
			ContactID: "bob", RouteID: RouteDirectSSH, WorkRef: pilotWork + "-build", Summary: pilotSummary, Scope: []string{pilotScope},
			ReplyMailbox: "alice-reply", Pin: fx.pin, TTL: 4 * time.Hour,
		})
		if err != nil {
			t.Fatal(err)
		}
		raw, _, err := p.alice.svc.ReadOutboxSealedBytes(ctx, item.OutboxID)
		if err != nil {
			t.Fatal(err)
		}
		sent, err := libposta.UnmarshalEnvelopeBounded(raw, int(policy.MaxEnvelopeBytes))
		if err != nil {
			t.Fatal(err)
		}
		deliverTo(t, p.courier, item.OutboxID, policy.OutboxDeposited)
		open := openAt(t, p.bob, item.EnvelopeID)
		dec, _, err := p.bob.svc.ApproveReproduceContinuation(ctx, ApproveReproduceRequest{
			OpenResult: open, Pin: fx.pin, ExpectedRevision: open.Item.Revision, RequestID: "approve-build", ActorIsHuman: true, RequireLocalInputsPresent: true,
			LocalInputs: LocalReproduceInputs{SourcePath: fx.source, RecipePath: fx.recipe, OwnerArtifactPath: fx.ownerOut},
		})
		if err != nil {
			t.Fatal(err)
		}

		submit := SubmitReproduceRequest{
			OperationID: dec.Operation.OperationID, OpenResult: open, Pin: fx.pin, StageDir: filepath.Join(t.TempDir(), "bad"),
			Evidence: fx.evidence, OwnerArtifactPath: fx.ownerOut, WitnessArtifactPath: fx.witnessOut,
			Reply: ReproduceReplyOptions{EnqueueReply: true, ReplyPolicyEnabled: true, OperatorApproved: true, ActorIsHuman: true, RouteID: RouteDirectSSH, Summary: pilotReply},
		}
		good, err := os.ReadFile(fx.witnessOut)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(fx.witnessOut, []byte("a different build"), 0o600); err != nil {
			t.Fatal(err)
		}
		before := outboxCount(t, p.bob)
		if _, err := p.bob.svc.SubmitReproduceEvidence(ctx, submit); err == nil {
			t.Fatal("a build that does not match was accepted")
		}
		op, err := p.bob.svc.GetContinuation(ctx, submit.OperationID)
		if err != nil || op.State == "completed" || outboxCount(t, p.bob) != before {
			t.Fatalf("failed check left %+v and %d queued, had %d: %v", op, outboxCount(t, p.bob), before, err)
		}

		// The approval survives a restart, and correct evidence still completes it.
		if err := os.WriteFile(fx.witnessOut, good, 0o600); err != nil {
			t.Fatal(err)
		}
		p.restartBob()
		submit.StageDir = filepath.Join(t.TempDir(), "good")
		sub, err := p.bob.svc.SubmitReproduceEvidence(ctx, submit)
		if err != nil || sub.Operation.State != "completed" || sub.ReplyOutbox == nil {
			t.Fatalf("matching build = %+v, %v", sub, err)
		}
		rawReply, _, err := p.bob.svc.ReadOutboxSealedBytes(ctx, sub.ReplyOutbox.OutboxID)
		if err != nil {
			t.Fatal(err)
		}
		replyEnv, err := libposta.UnmarshalEnvelopeBounded(rawReply, int(policy.MaxEnvelopeBytes))
		if err != nil {
			t.Fatal(err)
		}
		reply := openAt(t, p.alice, deliverTo(t, p.bobCourier, sub.ReplyOutbox.OutboxID, policy.OutboxDeposited).EnvelopeID)
		accept := AcceptReproduceReplyRequest{
			OriginalEnvelope: sent, OriginalInvitation: open.Opened.Invitation, ReplyEnvelope: replyEnv, ReplyInvitation: reply.Opened.Invitation,
			Pin: fx.pin, StageDir: filepath.Join(t.TempDir(), "alice-bad"), Evidence: fx.evidence, OwnerArtifactPath: fx.ownerOut, WitnessArtifactPath: fx.source, Now: clock.Now(),
		}
		// Alice checks the bytes herself; Bob's signed reply is not enough.
		if _, err := AcceptReproduceReply(ctx, accept); err == nil {
			t.Fatal("alice accepted the wrong bytes because the reply was signed")
		}
		accept.StageDir, accept.WitnessArtifactPath = filepath.Join(t.TempDir(), "alice"), fx.witnessOut
		if _, err := AcceptReproduceReply(ctx, accept); err != nil {
			t.Fatalf("alice's own check: %v", err)
		}
	})

	p.drill("independent_rollback", "sending, scanning and the whole service were each turned off without losing mail", func(t *testing.T) {
		// Sending off: there is no client, but mail still arrives and can be read.
		off, err := NewCourier(p.bob.svc, nil, nil)
		if err == nil {
			t.Fatalf("a courier without an SSH client was built: %v", off)
		}
		held := p.invite(t, p.bob, "alice", "held")
		item := p.invite(t, p.alice, "bob", "while-sending-is-off")
		deliverTo(t, p.courier, item.OutboxID, policy.OutboxDeposited)
		openAt(t, p.bob, item.EnvelopeID)

		// Scanning off: a file in the spool waits until someone runs a sync.
		_, raw := sealInvitation(t, p.alice.bob, p.bob.bob.Public, sampleReproduceInvitation(t, pilotWork+"-spooled", pilotSummary), clock.Now(), 4*time.Hour)
		env, err := libposta.UnmarshalEnvelopeBounded(raw, int(policy.MaxEnvelopeBytes))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(p.bob.spoolDir, incomingDirName, env.EnvelopeID+envelopeFileSuffix), raw, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := p.bob.svc.GetInboxItem(ctx, env.EnvelopeID); !errors.Is(err, ErrNotFound) {
			t.Fatalf("mail was read without a scan: %v", err)
		}
		if rep, err := p.bob.svc.ReconcileOnce(ctx); err != nil || rep.AdmittedCount != 1 {
			t.Fatalf("manual scan = %+v, %v", rep, err)
		}

		// Everything off: nothing changes, and the other owner is not affected.
		before := len(p.inbox(t))
		p.bob.reopen(false)
		if _, err := p.bob.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{}); !errors.Is(err, ErrServiceDisabled) {
			t.Fatalf("admit while off: %v", err)
		}
		if _, err := p.bob.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true}); !errors.Is(err, ErrServiceDisabled) {
			t.Fatalf("open while off: %v", err)
		}
		waiting := p.invite(t, p.alice, "bob", "while-bob-is-off")
		if got, err := p.courier.Deliver(ctx, waiting.OutboxID); err == nil && got.State == policy.OutboxDeposited {
			t.Fatal("a turned-off service signed a receipt")
		}
		p.restartBob()
		if n := len(p.inbox(t)); n != before {
			t.Fatalf("inbox = %d after turning back on, want %d", n, before)
		}
		clock.Advance(90 * time.Minute)
		deliverTo(t, p.courier, waiting.OutboxID, policy.OutboxDeposited)
		deliverTo(t, p.bobCourier, held.OutboxID, policy.OutboxDeposited)
	})

	p.drill("revoked_key", "waiting mail and queued replies stopped at once; new mail refused", func(t *testing.T) {
		queued := p.invite(t, p.bob, "alice", "never-sent")
		var pending []string
		for _, it := range p.inbox(t) {
			if it.State == policy.DecisionReceived || it.State == policy.DecisionOpenedReview {
				pending = append(pending, it.EnvelopeID)
			}
		}
		if len(pending) == 0 {
			t.Fatal("nothing is waiting, so this drill proves nothing")
		}
		if _, err := p.bob.svc.RevokeContact(ctx, "alice", "pilot drill", keyring.OperatorConfirmation{
			Confirmed: true, OperatorID: "op-bob", ConfirmedAt: clock.Now(), ExpectedContactID: "alice", ExpectedGeneration: 1,
		}); err != nil {
			t.Fatal(err)
		}
		for _, id := range pending {
			it, err := p.bob.svc.GetInboxItem(ctx, id)
			if err != nil || it.State != policy.DecisionInvalidated || it.HasActiveReviewCopy {
				t.Fatalf("waiting mail after revocation = %+v, %v", it, err)
			}
		}
		calls := p.bobRemote.calls
		if _, err := p.bobCourier.Deliver(ctx, queued.OutboxID); err == nil || p.bobRemote.calls != calls {
			t.Fatalf("queued mail was sent to a revoked key (err %v)", err)
		}
		if got, err := p.bob.svc.GetOutboxItem(ctx, queued.OutboxID); err != nil || got.State != policy.OutboxFailedKeyBlocked {
			t.Fatalf("queued mail = %+v, %v", got, err)
		}
		item := p.invite(t, p.alice, "bob", "after-revocation")
		if _, err := p.courier.Deliver(ctx, item.OutboxID); !errors.Is(err, ErrRefused) {
			t.Fatalf("mail from a revoked key: %v", err)
		}
	})

	p.scanForMarkers(t)
}

// scanForMarkers looks for message text everywhere either owner keeps or shows
// state: every file (database, write-ahead log, spool, keyring, checkpoints),
// file names, logs, status, metrics and the rehearsal report.
func (p *pilot) scanForMarkers(t *testing.T) {
	t.Helper()
	report, err := json.MarshalIndent(p.report, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if p.report.IndependentOwners || len(p.report.Drills) != 6 {
		t.Fatalf("report = %s", report)
	}
	files, wal := 0, 0
	check := func(where string, data []byte) {
		t.Helper()
		if bytes.Contains(data, []byte("PILOTMARKER")) {
			t.Errorf("%s contains message text", where)
		}
	}
	check("report", report)
	for name, h := range map[string]*testHarness{"alice": p.alice, "bob": p.bob} {
		st, err := h.svc.Status(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		status, err := json.Marshal(st)
		if err != nil {
			t.Fatal(err)
		}
		metrics := st.Metrics.RenderPrometheus()
		check(name+" status", status)
		check(name+" metrics", []byte(metrics))
		check(name+" logs", []byte(h.logger.Dump()))
		for _, id := range []string{"alice", "bob"} {
			if strings.Contains(metrics, id) || strings.Contains(h.logger.Dump(), id) || strings.Contains(string(report), id) {
				t.Errorf("%s's metrics, logs or report name %s", name, id)
			}
		}
		err = filepath.WalkDir(h.root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			check("file name in "+name+"'s data", []byte(d.Name()))
			if !d.Type().IsRegular() {
				return nil
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			files++
			if strings.HasSuffix(path, "-wal") && len(data) > 0 {
				wal++
			}
			check(name+": "+d.Name(), data)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	// Without these the scan could pass by looking at nothing.
	if files < 10 || wal == 0 {
		t.Fatalf("scan read %d files and %d write-ahead logs", files, wal)
	}
}

// TestPilotComputeProviderRestart stops the provider while a granted job runs.
// The provider's own ledger decides what happened; nothing is granted twice.
func TestPilotComputeProviderRestart(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	h := newWorkflowComputeHarness(t, true, func(ctx context.Context, _ compute.Decision) ([]byte, error) {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil, errors.New("provider stopped")
	})
	ctx := t.Context()
	opID, _, prop := h.openAndAgreeProposal(t, h.alice, h.aliceComp, "env-pilot", "neg-pilot")
	if active, err := h.provider.Active(ctx); err != nil || len(active) != 0 {
		t.Fatalf("agreeing by mail reserved capacity: %d, %v", len(active), err)
	}
	ownerPub, _ := h.aliceComp.daemon.Public()
	providerPub, _ := h.bobComp.daemon.Public()
	in := ComputeLiveContinuationInput{
		OperationID: opID, PolicyRevision: "pol-v1", ReviewedProposal: prop, CallID: "call-pilot",
		OfferFetcher: func(_ context.Context, callID, nonce string) (exchange.LiveOffer, error) {
			return h.provider.IssueFreshOffer(callID, nonce, h.aliceComp.party.PartyID, prop.Profile)
		},
		OwnerPartyKey: h.aliceComp.party, OwnerDaemonPub: ownerPub, ProviderDaemonPub: providerPub, ProviderPins: h.bobComp.pins,
		Provider: h.provider, RequesterConsent: true, ProviderConsent: true,
	}
	got, err := h.svc.ContinueComputeLiveOffer(ctx, in)
	if err != nil || got.Decision.State != compute.Granted {
		t.Fatalf("grant = %+v, %v", got, err)
	}
	if _, err := h.provider.StartGranted(ctx, got.Decision.Request.Job.Request.RequestID, got.Decision.Fence); err != nil {
		t.Fatal(err)
	}
	<-started
	_ = h.ledger.Close()
	close(release)
	h.openProvider(t, nil)

	rec, err := h.svc.ReconcileComputeContinuation(ctx, opID, h.provider, h.bobComp.pins.Builder)
	if err != nil || rec.Outcome != "released_interrupted" || rec.Operation.State != "failed" {
		t.Fatalf("reconcile = %+v, %v", rec, err)
	}
	if active, err := h.provider.Active(ctx); err != nil || len(active) != 0 {
		t.Fatalf("capacity is still held: %d, %v", len(active), err)
	}
	in.Provider, in.CallID = h.provider, "call-pilot-again"
	if again, err := h.svc.ContinueComputeLiveOffer(ctx, in); err == nil && again.Decision.Fence != got.Decision.Fence {
		t.Fatalf("a finished operation got a second grant: %+v", again)
	}
	if active, err := h.provider.Active(ctx); err != nil || len(active) != 0 {
		t.Fatalf("a repeat request reserved capacity: %d, %v", len(active), err)
	}
}
