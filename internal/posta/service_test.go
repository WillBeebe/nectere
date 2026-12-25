package posta

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	libposta "github.com/WillBeebe/posta"
	"github.com/WillBeebe/posta/keyring"
	_ "modernc.org/sqlite"

	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start.UTC()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

func (c *fakeClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t.UTC()
}

type capturedLogEntry struct {
	Event  string
	Reason string
	Fields map[string]string
}

type captureLogger struct {
	mu      sync.Mutex
	entries []capturedLogEntry
}

func (l *captureLogger) LogPostaEvent(event, reason string, fields map[string]string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	cp := make(map[string]string, len(fields))
	for k, v := range fields {
		cp[k] = v
	}
	l.entries = append(l.entries, capturedLogEntry{Event: event, Reason: reason, Fields: cp})
}

func (l *captureLogger) Dump() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	b, _ := json.Marshal(l.entries)
	return string(b)
}

type testHarness struct {
	t           *testing.T
	root        string
	spoolDir    string
	cpPath      string
	svcCPPath   string
	clock       *fakeClock
	logger      *captureLogger
	alice       *libposta.PrivateIdentity
	bob         *libposta.PrivateIdentity
	carol       *libposta.PrivateIdentity
	bobKeys     *StaticKeyProvider
	svc         *Service
	pilot       policy.PilotConfig
	graceWindow time.Duration
	reviewTTL   time.Duration
	tombstoneW  time.Duration
}

func newTestHarness(t *testing.T, enabled bool, pilotOverride ...policy.PilotConfig) *testHarness {
	t.Helper()
	root := t.TempDir()
	spoolDir := filepath.Join(root, "spool")
	cpDir := filepath.Join(root, "checkpoints")
	cpPath := filepath.Join(cpDir, "keyring.checkpoint.json")
	svcCPPath := filepath.Join(cpDir, "service.checkpoint.json")

	clk := newFakeClock(time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC))
	alice, err := libposta.GenerateIdentity("alice")
	if err != nil {
		t.Fatalf("generate alice: %v", err)
	}
	bob, err := libposta.GenerateIdentity("bob")
	if err != nil {
		t.Fatalf("generate bob: %v", err)
	}
	carol, err := libposta.GenerateIdentity("carol")
	if err != nil {
		t.Fatalf("generate carol: %v", err)
	}

	h := &testHarness{
		t:         t,
		root:      root,
		spoolDir:  spoolDir,
		cpPath:    cpPath,
		svcCPPath: svcCPPath,
		clock:     clk,
		logger:    &captureLogger{},
		alice:     alice,
		bob:       bob,
		carol:     carol,
		bobKeys:   NewStaticKeyProvider(bob),
	}
	if len(pilotOverride) > 0 {
		h.pilot = pilotOverride[0]
	}

	h.reopen(enabled)
	if enabled {
		h.pinPeer(alice, true, []string{RouteDirectSSH, RouteDropHost, RoutePortus, RouteOfflineFile})
		h.pinPeer(bob, true, []string{RouteDirectSSH, RouteOfflineFile})
	}
	return h
}

func (h *testHarness) reopen(enabled bool) {
	h.t.Helper()
	if h.svc != nil {
		_ = h.svc.Close()
		h.svc = nil
	}
	svc, err := OpenService(Config{
		Enabled:                  enabled,
		SpoolDir:                 h.spoolDir,
		CheckpointPath:           h.cpPath,
		ServiceCheckpointPath:    h.svcCPPath,
		LocalIdentityID:          h.bob.ID,
		LocalIdentityPub:         h.bob.Public,
		Keys:                     h.bobKeys,
		Clock:                    h.clock.Now,
		Pilot:                    h.pilot,
		RecipientGraceWindow:     h.graceWindow,
		ReviewCopyTTL:            h.reviewTTL,
		TombstoneRetentionWindow: h.tombstoneW,
		Logger:                   h.logger,
	})
	if err != nil {
		h.t.Fatalf("OpenService: %v", err)
	}
	h.svc = svc
	h.t.Cleanup(func() {
		if h.svc != nil {
			_ = h.svc.Close()
		}
	})
}

func (h *testHarness) pinPeer(priv *libposta.PrivateIdentity, approved bool, routes []string) ContactRecord {
	h.t.Helper()
	conf := keyring.OperatorConfirmation{
		Confirmed:          true,
		OperatorID:         "op-bob",
		ConfirmedAt:        h.clock.Now(),
		ExpectedContactID:  priv.ID,
		ExpectedNewFP:      priv.Public.Fingerprint,
		ExpectedGeneration: 0,
	}
	rec, err := h.svc.PinContactOutOfBand(context.Background(), ContactRecord{
		ContactID:         priv.ID,
		DisplayName:       "Peer " + priv.ID,
		AllowedRoutes:     routes,
		SSHHostAlias:      priv.ID + "-ssh",
		DropHostAlias:     priv.ID + "-drop",
		ReplyMailboxAlias: priv.ID + "-reply",
		ComlinkIdentity:   "comlink:" + priv.ID,
		NexumPrincipal:    "nexum:" + priv.ID,
		Approved:          approved,
		Status:            ContactStatusApproved,
	}, priv.Public, conf, "in-person-qr")
	if err != nil {
		h.t.Fatalf("PinContactOutOfBand(%s): %v", priv.ID, err)
	}
	return rec
}

func sampleReproduceInvitation(t *testing.T, workRef, summary string) libposta.Invitation {
	t.Helper()
	p := libposta.ReproduceProfile{
		PolicyRef:    "speculum-default-v1",
		SourceDigest: sha256Domain("test-source", workRef),
		RecipeDigest: sha256Domain("test-recipe", workRef),
	}
	inv, err := p.ToInvitation(libposta.InvitationMeta{
		WorkRef:      workRef,
		Summary:      summary,
		ReplyMailbox: "alice-reply",
	})
	if err != nil {
		t.Fatalf("ReproduceProfile.ToInvitation: %v", err)
	}
	return inv
}

func sealInvitation(t *testing.T, sender *libposta.PrivateIdentity, recipient libposta.PublicIdentity, inv libposta.Invitation, now time.Time, ttl time.Duration) (*libposta.Envelope, []byte) {
	t.Helper()
	env, err := libposta.Seal(sender, recipient, inv, libposta.SealOptions{
		Now: now,
		TTL: ttl,
	})
	if err != nil {
		t.Fatalf("posta.Seal: %v", err)
	}
	raw, err := libposta.MarshalEnvelope(env)
	if err != nil {
		t.Fatalf("posta.MarshalEnvelope: %v", err)
	}
	return env, raw
}

func TestDisabledByDefaultAndLegacyMailboxRefusal(t *testing.T) {
	ctx := context.Background()

	// 1. Default Config{Enabled: false} refuses all active operations cleanly.
	h := newTestHarness(t, false)
	st, err := h.svc.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.Enabled {
		t.Fatalf("expected service disabled by default")
	}

	inv := sampleReproduceInvitation(t, "work-disabled", "check disabled gate")
	_, raw := sealInvitation(t, h.alice, h.bob.Public, inv, h.clock.Now(), 2*time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{}); !errors.Is(err, ErrServiceDisabled) {
		t.Fatalf("AdmitEnvelopeBytes disabled err = %v, want ErrServiceDisabled", err)
	}
	if _, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: "env-1", ActorIsHuman: true}); !errors.Is(err, ErrServiceDisabled) {
		t.Fatalf("OpenInvitation disabled err = %v, want ErrServiceDisabled", err)
	}
	if _, err := h.svc.DecideInvitation(ctx, DecisionRequest{EnvelopeID: "env-1", TargetState: policy.DecisionDeclined, ActorIsHuman: true}); !errors.Is(err, ErrServiceDisabled) {
		t.Fatalf("DecideInvitation disabled err = %v, want ErrServiceDisabled", err)
	}
	if _, err := h.svc.EnqueueOutbox(ctx, EnqueueRequest{ContactID: "alice", Invitation: inv}); !errors.Is(err, ErrServiceDisabled) {
		t.Fatalf("EnqueueOutbox disabled err = %v, want ErrServiceDisabled", err)
	}
	if _, err := h.svc.ReconcileOnce(ctx); !errors.Is(err, ErrServiceDisabled) {
		t.Fatalf("ReconcileOnce disabled err = %v, want ErrServiceDisabled", err)
	}
	if err := NewWatcher(h.svc).Start(ctx); !errors.Is(err, ErrServiceDisabled) {
		t.Fatalf("Watcher.Start disabled err = %v, want ErrServiceDisabled", err)
	}

	// 2. Verify 0700 private permissions on spool and subdirectories.
	for _, p := range []string{
		h.spoolDir,
		filepath.Join(h.spoolDir, incomingDirName),
		filepath.Join(h.spoolDir, quarantineDirName),
		filepath.Join(h.spoolDir, outboxDirName),
	} {
		info, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat %s: %v", p, err)
		}
		if perm := info.Mode().Perm(); perm != 0o700 {
			t.Fatalf("dir %s perm = %#o, want 0700", p, perm)
		}
	}

	// 3. Refuse sharing a legacy posta.Mailbox directory.
	legacyDir := filepath.Join(t.TempDir(), "legacy-mailbox")
	if _, err := libposta.OpenMailbox(legacyDir); err != nil {
		t.Fatalf("OpenMailbox: %v", err)
	}
	cpPath := filepath.Join(t.TempDir(), "cp.json")
	if _, err := OpenService(Config{
		Enabled:        true,
		SpoolDir:       legacyDir,
		CheckpointPath: cpPath,
	}); !errors.Is(err, ErrLegacyMailboxDir) {
		t.Fatalf("OpenService on legacy mailbox err = %v, want ErrLegacyMailboxDir", err)
	}

	// 4. Refuse checkpoint inside SpoolDir (even when SpoolDir does not exist yet or nested).
	freshSpool := filepath.Join(t.TempDir(), "fresh-spool")
	if _, err := OpenService(Config{
		Enabled:        true,
		SpoolDir:       freshSpool,
		CheckpointPath: filepath.Join(freshSpool, "cp.json"),
	}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("OpenService with checkpoint inside spool err = %v, want ErrInvalidConfig", err)
	}
	if _, err := OpenService(Config{
		Enabled:        true,
		SpoolDir:       freshSpool,
		CheckpointPath: filepath.Join(freshSpool, "nested", "sub", "cp.json"),
	}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("OpenService with nested checkpoint inside spool err = %v, want ErrInvalidConfig", err)
	}
}

func TestPilotDefaultsAndReservedQuotaHeadroom(t *testing.T) {
	ctx := context.Background()

	// Check pilot defaults match plan exactly.
	hDef := newTestHarness(t, true)
	p := hDef.svc.PilotConfig()
	if p.MaxEnvelopeBytes != 65536 || p.MaxInvitationBytes != 16384 ||
		p.DefaultTtlSec != 86400 || p.MaxTtlSec != 604800 ||
		p.ContactCap != 100 || p.ContactReserved != 10 ||
		p.GlobalCap != 1000 || p.GlobalReserved != 100 ||
		p.ScanBatchLimit != 50 || p.ReconcileIntervalSec != 30 ||
		p.MinRetryBackoffSec != 60 || p.MaxRetryBackoffSec != 3600 {
		t.Fatalf("unexpected pilot defaults: %+v", p)
	}

	// Tight quotas to exercise normal caps, reserved receipt/refusal headroom, and per-contact fairness.
	h := newTestHarness(t, true, policy.PilotConfig{
		ContactCap:      4,
		ContactReserved: 1,
		GlobalCap:       6,
		GlobalReserved:  1,
	})
	h.pinPeer(h.carol, true, []string{RouteDirectSSH, RouteOfflineFile})

	// Oversized envelope (>64 KiB) rejected before JSON parse and consumes zero replay slots.
	oversized := bytes.Repeat([]byte("A"), 65537)
	if res, err := h.svc.AdmitEnvelopeBytes(ctx, oversized, AdmitOptions{}); err == nil || res.Reason != "envelope_too_large" {
		t.Fatalf("oversized admit = (%+v, %v), want envelope_too_large", res, err)
	}

	// Admit 3 normal invitations from Alice (fills normal per-contact slots 0..2).
	for i := 0; i < 3; i++ {
		inv := sampleReproduceInvitation(t, fmt.Sprintf("work-a-%d", i), "normal invite")
		_, raw := sealInvitation(t, h.alice, h.bob.Public, inv, h.clock.Now(), 2*time.Hour)
		res, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{})
		if err != nil || !res.Admitted {
			t.Fatalf("admit %d failed: res=%+v err=%v", i, res, err)
		}
	}

	// 4th normal invitation from Alice is blocked by reserved headroom.
	inv4 := sampleReproduceInvitation(t, "work-a-3", "blocked by reserved headroom")
	_, raw4 := sealInvitation(t, h.alice, h.bob.Public, inv4, h.clock.Now(), 2*time.Hour)
	if res, err := h.svc.AdmitEnvelopeBytes(ctx, raw4, AdmitOptions{}); !errors.Is(err, ErrQuotaExceeded) || res.Reason != "contact_quota_reserved" {
		t.Fatalf("4th normal admit = (%+v, %v), want contact_quota_reserved", res, err)
	}

	// Carol is NOT starved by Alice's full per-contact queue.
	invCarol := sampleReproduceInvitation(t, "work-carol-0", "fairness check")
	_, rawCarol := sealInvitation(t, h.carol, h.bob.Public, invCarol, h.clock.Now(), 2*time.Hour)
	if res, err := h.svc.AdmitEnvelopeBytes(ctx, rawCarol, AdmitOptions{}); err != nil || !res.Admitted {
		t.Fatalf("carol should not be starved by alice: res=%+v err=%v", res, err)
	}

	// Outbox reserved headroom: enqueue 3 normal items to Alice, 4th normal fails, refusal succeeds!
	for i := 0; i < 3; i++ {
		inv := sampleReproduceInvitation(t, fmt.Sprintf("ob-a-%d", i), "outbound normal")
		if _, err := h.svc.EnqueueOutbox(ctx, EnqueueRequest{ContactID: "alice", Invitation: inv}); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}
	if _, err := h.svc.EnqueueOutbox(ctx, EnqueueRequest{
		ContactID:  "alice",
		Invitation: sampleReproduceInvitation(t, "ob-a-3", "should exceed normal cap"),
	}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("4th normal outbox err = %v, want ErrQuotaExceeded", err)
	}
	// Refusal uses reserved headroom cleanly.
	if _, err := h.svc.EnqueueOutbox(ctx, EnqueueRequest{
		ContactID:          "alice",
		Invitation:         sampleReproduceInvitation(t, "ob-a-refusal", "refusal uses reserved slot"),
		IsReceiptOrRefusal: true,
	}); err != nil {
		t.Fatalf("refusal in reserved headroom failed: %v", err)
	}

	// Because Bob has active outbox items to Alice, AllowReservedHeadroom allows Alice's 4th envelope (reply/refusal).
	res4, err := h.svc.AdmitEnvelopeBytes(ctx, raw4, AdmitOptions{AllowReservedHeadroom: true})
	if err != nil || !res4.Admitted || !res4.UsedReservedHeadroom {
		t.Fatalf("reserved headroom admission = (%+v, %v), want admitted with reserved headroom", res4, err)
	}
}

func TestAdmissionVerificationIdempotencyConflictAndInvalidReplaySafety(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, true)

	// 1. Valid admission produces a verifiable DepositReceipt.
	inv := sampleReproduceInvitation(t, "work-valid-1", "valid reproduction request")
	env, raw := sealInvitation(t, h.alice, h.bob.Public, inv, h.clock.Now(), 4*time.Hour)
	res, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{Source: "direct_ssh"})
	if err != nil || !res.Admitted || res.IdempotentDuplicate || res.TransportOnly || res.Receipt == nil {
		t.Fatalf("admit valid = (%+v, %v)", res, err)
	}
	if err := libposta.VerifyDepositReceipt(res.Receipt, h.bob.Public, h.alice.Public, h.bob.Public, libposta.OpenOptions{Now: h.clock.Now()}); err != nil {
		t.Fatalf("VerifyDepositReceipt: %v", err)
	}
	if err := res.Receipt.MatchesEnvelope(env); err != nil {
		t.Fatalf("Receipt.MatchesEnvelope: %v", err)
	}

	// 2. Idempotent duplicate (same ID + same digest) returns the exact persisted receipt.
	dupRes, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{Source: "direct_ssh"})
	if err != nil || !dupRes.Admitted || !dupRes.IdempotentDuplicate || dupRes.Outcome != "existing_receipt" {
		t.Fatalf("duplicate admit = (%+v, %v)", dupRes, err)
	}
	if dupRes.Receipt == nil || dupRes.Receipt.Signature != res.Receipt.Signature {
		t.Fatalf("duplicate receipt mismatch: got %+v, want %+v", dupRes.Receipt, res.Receipt)
	}

	// 3. Conflicting content with SAME envelope_id MUST fail with ErrConflict and never overwrite.
	invConflict := sampleReproduceInvitation(t, "work-conflict", "different payload same id")
	conflictEnv, err := libposta.Seal(h.alice, h.bob.Public, invConflict, libposta.SealOptions{
		EnvelopeID: env.EnvelopeID,
		Now:        h.clock.Now(),
		TTL:        2 * time.Hour,
	})
	if err != nil {
		t.Fatalf("seal conflict: %v", err)
	}
	conflictRaw, _ := libposta.MarshalEnvelope(conflictEnv)
	if cRes, cErr := h.svc.AdmitEnvelopeBytes(ctx, conflictRaw, AdmitOptions{}); !errors.Is(cErr, ErrConflict) || cRes.Reason != "id_digest_conflict" {
		t.Fatalf("conflict admit = (%+v, %v), want id_digest_conflict", cRes, cErr)
	}
	stored, err := h.svc.GetInboxItem(ctx, env.EnvelopeID)
	if err != nil || stored.EnvelopeDigest != res.EnvelopeDigest {
		t.Fatalf("conflict mutated stored item: %+v err=%v", stored, err)
	}

	// 4. Invalid mail consumes ZERO replay slots: bad sig, unpinned sender, wrong recipient, expired, malformed JSON.
	badSigEnv := *env
	badSigEnv.EnvelopeID = "env-badsig-1"
	badSigRaw, _ := libposta.MarshalEnvelope(&badSigEnv)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, badSigRaw, AdmitOptions{}); !errors.Is(err, libposta.ErrInvalidSignature) {
		t.Fatalf("bad sig err = %v, want ErrInvalidSignature", err)
	}

	_, unpinnedRaw := sealInvitation(t, h.carol, h.bob.Public, inv, h.clock.Now(), 2*time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, unpinnedRaw, AdmitOptions{}); !errors.Is(err, libposta.ErrPinNotFound) {
		t.Fatalf("unpinned sender err = %v, want ErrPinNotFound", err)
	}

	_, wrongRecipRaw := sealInvitation(t, h.alice, h.carol.Public, inv, h.clock.Now(), 2*time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, wrongRecipRaw, AdmitOptions{}); !errors.Is(err, libposta.ErrWrongRecipient) {
		t.Fatalf("wrong recipient err = %v, want ErrWrongRecipient", err)
	}

	_, expiredRaw := sealInvitation(t, h.alice, h.bob.Public, inv, h.clock.Now().Add(-3*time.Hour), time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, expiredRaw, AdmitOptions{}); !errors.Is(err, libposta.ErrExpired) {
		t.Fatalf("expired err = %v, want ErrExpired", err)
	}

	if _, err := h.svc.AdmitEnvelopeBytes(ctx, []byte("{not-json"), AdmitOptions{}); err == nil {
		t.Fatalf("expected malformed JSON error")
	}

	// Unknown profile version admitted (outer envelope valid), rejected on Open WITHOUT consuming replay slot.
	unknownProfInv := libposta.Invitation{
		Schema:       libposta.InvitationSchema,
		InvitationID: "inv-badprof-1",
		WorkRef:      "work-badprof",
		Action:       "review",
		Summary:      "unknown profile version",
		Constraints:  map[string]string{"profile": "mystery.v99"},
	}
	unknownProfEnv, unknownProfRaw := sealInvitation(t, h.alice, h.bob.Public, unknownProfInv, h.clock.Now(), 2*time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, unknownProfRaw, AdmitOptions{}); err != nil {
		t.Fatalf("admit outer-valid unknown profile: %v", err)
	}
	if _, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: unknownProfEnv.EnvelopeID, ActorIsHuman: true}); !errors.Is(err, libposta.ErrUnknownProfile) {
		t.Fatalf("open unknown profile err = %v, want ErrUnknownProfile", err)
	}

	var replayCount int
	if err := h.svc.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM replay_claims`).Scan(&replayCount); err != nil {
		t.Fatalf("count replay_claims: %v", err)
	}
	if replayCount != 0 {
		t.Fatalf("invalid mail consumed %d replay slot(s), want 0", replayCount)
	}

	// 5. Locked key allows transport-only admission (no signed receipt) and blocks Open until unlocked.
	h.bobKeys.SetLocked(true)
	invLocked := sampleReproduceInvitation(t, "work-locked-1", "admit while locked")
	envLocked, rawLocked := sealInvitation(t, h.alice, h.bob.Public, invLocked, h.clock.Now(), 2*time.Hour)
	lockedRes, err := h.svc.AdmitEnvelopeBytes(ctx, rawLocked, AdmitOptions{})
	if err != nil || !lockedRes.Admitted || !lockedRes.TransportOnly || lockedRes.Receipt != nil {
		t.Fatalf("locked admit = (%+v, %v), want TransportOnly=true, Receipt=nil", lockedRes, err)
	}
	if _, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: envLocked.EnvelopeID, ActorIsHuman: true}); !errors.Is(err, ErrKeyLocked) {
		t.Fatalf("open while locked err = %v, want ErrKeyLocked", err)
	}
	h.bobKeys.SetLocked(false)
	if openRes, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: envLocked.EnvelopeID, ActorIsHuman: true}); err != nil || !openRes.ConsumedOriginal {
		t.Fatalf("open after unlock = (%+v, %v)", openRes, err)
	}
}

func TestConcurrentConsumingOpenYieldsOneLogicalOpen(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, true)
	h.reviewTTL = 10 * time.Minute
	h.reopen(true)

	inv := sampleReproduceInvitation(t, "work-race-1", "concurrent open race test")
	env, raw := sealInvitation(t, h.alice, h.bob.Public, inv, h.clock.Now(), 4*time.Hour)
	admitRes, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{})
	if err != nil {
		t.Fatalf("admit: %v", err)
	}

	const workers = 8
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]OpenResult, workers)
	errs := make([]error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			res, err := h.svc.OpenInvitation(ctx, OpenRequest{
				EnvelopeID:   env.EnvelopeID,
				ActorIsHuman: true,
			})
			results[idx] = res
			errs[idx] = err
		}(i)
	}
	close(startCh)
	wg.Wait()

	consumedOriginal := 0
	fromReviewCopy := 0
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d OpenInvitation error: %v", i, errs[i])
		}
		if results[i].Opened == nil || results[i].Opened.Invitation.WorkRef != "work-race-1" {
			t.Fatalf("worker %d got unexpected invitation: %+v", i, results[i].Opened)
		}
		if results[i].ConsumedOriginal {
			consumedOriginal++
		}
		if results[i].FromReviewCopy {
			fromReviewCopy++
		}
	}
	if consumedOriginal != 1 || fromReviewCopy != workers-1 {
		t.Fatalf("consumedOriginal=%d fromReviewCopy=%d, want 1 and %d", consumedOriginal, fromReviewCopy, workers-1)
	}

	item, err := h.svc.GetInboxItem(ctx, env.EnvelopeID)
	if err != nil {
		t.Fatalf("GetInboxItem: %v", err)
	}
	if item.LogicalOpenCount != 1 || item.Revision != 1 || item.State != policy.DecisionOpenedReview {
		t.Fatalf("item after concurrent open = %+v, want logical_open_count=1 rev=1 state=opened_review", item)
	}

	var replayCnt, reviewCnt int
	_ = h.svc.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM replay_claims`).Scan(&replayCnt)
	_ = h.svc.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM local_review_copies`).Scan(&reviewCnt)
	if replayCnt != 1 || reviewCnt != 1 {
		t.Fatalf("replay_claims=%d local_review_copies=%d, want 1 and 1", replayCnt, reviewCnt)
	}

	// Prove subsequent viewing reads ONLY the sealed local review copy, NEVER re-importing original.
	if err := os.Remove(admitRes.SpoolPath); err != nil {
		t.Fatalf("remove original spool file: %v", err)
	}
	viewAgain, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true})
	if err != nil || !viewAgain.FromReviewCopy || viewAgain.ConsumedOriginal || viewAgain.Opened.Invitation.Summary != "concurrent open race test" {
		t.Fatalf("re-view from review copy = (%+v, %v)", viewAgain, err)
	}

	// Advance past short-lived review copy TTL -> copy expires and original is NEVER re-imported.
	h.clock.Advance(11 * time.Minute)
	if _, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true}); !errors.Is(err, ErrReviewCopyExpired) {
		t.Fatalf("open after review copy timeout err = %v, want ErrReviewCopyExpired", err)
	}
	_ = h.svc.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM local_review_copies`).Scan(&reviewCnt)
	if reviewCnt != 0 {
		t.Fatalf("expired review copy still present: count=%d", reviewCnt)
	}
}

func TestCASDecisionsDeferReopenPolicyAndDuplicateLogicalRequest(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, true)

	inv := sampleReproduceInvitation(t, "work-cas-1", "cas workflow verification")
	env, raw := sealInvitation(t, h.alice, h.bob.Public, inv, h.clock.Now(), 6*time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{}); err != nil {
		t.Fatalf("admit: %v", err)
	}

	// Non-human actor rejected on Open and Decide.
	if _, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: false}); !errors.Is(err, ErrHumanActorRequired) {
		t.Fatalf("non-human open err = %v, want ErrHumanActorRequired", err)
	}
	if _, err := h.svc.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID: env.EnvelopeID, TargetState: policy.DecisionDeclined, ExpectedRevision: 0, ActorIsHuman: false,
	}); !errors.Is(err, ErrHumanActorRequired) {
		t.Fatalf("non-human decide err = %v, want ErrHumanActorRequired", err)
	}

	// Open (0 -> 1).
	openRes, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true, RequestID: "open-1"})
	if err != nil || openRes.Item.Revision != 1 {
		t.Fatalf("open: res=%+v err=%v", openRes, err)
	}

	// Defer (1 -> 2).
	defRes, err := h.svc.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID:       env.EnvelopeID,
		TargetState:      policy.DecisionDeferred,
		ExpectedRevision: 1,
		RequestID:        "defer-1",
		ActorIsHuman:     true,
	})
	if err != nil || defRes.Item.State != policy.DecisionDeferred || defRes.Item.Revision != 2 {
		t.Fatalf("defer: res=%+v err=%v", defRes, err)
	}

	// Policy gen 2 (bb-4-f70cab06): CANNOT accept directly from deferred; must reopen first!
	opBind := &OperationBinding{
		WorkflowKind:     "speculum_verify",
		InputDigestsHash: sha256Domain("inputs", "work-cas-1"),
		PolicyRevision:   "pol-rev-1",
	}
	if _, err := h.svc.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID:       env.EnvelopeID,
		TargetState:      policy.DecisionAcceptedOffline,
		ExpectedRevision: 2,
		RequestID:        "accept-illegal",
		ActorIsHuman:     true,
		OperationBinding: opBind,
	}); !errors.Is(err, ErrIllegalTransition) {
		t.Fatalf("accept from deferred err = %v, want ErrIllegalTransition", err)
	}

	// Reopening from deferred MUST re-run key-lock check.
	h.bobKeys.SetLocked(true)
	if _, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true}); !errors.Is(err, ErrKeyLocked) {
		t.Fatalf("reopen while locked err = %v, want ErrKeyLocked", err)
	}
	h.bobKeys.SetLocked(false)

	// Reopen (2 -> 3) succeeds from review copy.
	reopenRes, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true, RequestID: "reopen-1"})
	if err != nil || !reopenRes.FromReviewCopy || reopenRes.Item.Revision != 3 || reopenRes.Item.State != policy.DecisionOpenedReview {
		t.Fatalf("reopen: res=%+v err=%v", reopenRes, err)
	}

	// Stale CAS revision fails.
	if _, err := h.svc.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID:       env.EnvelopeID,
		TargetState:      policy.DecisionAcceptedOffline,
		ExpectedRevision: 2,
		RequestID:        "accept-stale",
		ActorIsHuman:     true,
		OperationBinding: opBind,
	}); !errors.Is(err, ErrCASMismatch) {
		t.Fatalf("stale CAS err = %v, want ErrCASMismatch", err)
	}

	// Commit accepted_offline + ReplyIntent + sealed response.v1 outbox in ONE transaction (3 -> 4).
	accRes, err := h.svc.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID:       env.EnvelopeID,
		TargetState:      policy.DecisionAcceptedOffline,
		ExpectedRevision: 3,
		RequestID:        "accept-1",
		ActorIsHuman:     true,
		OperationBinding: opBind,
		ReplyIntent: &ReplyIntentInput{
			RouteID:            RouteDirectSSH,
			Decision:           "accept",
			ReplyPolicyEnabled: true,
			EnqueueImmediately: true,
		},
	})
	if err != nil {
		t.Fatalf("accept_offline: %v", err)
	}
	if accRes.Item.State != policy.DecisionAcceptedOffline || accRes.Item.Revision != 4 || accRes.Operation == nil || accRes.ReplyIntent == nil || accRes.OutboxItem == nil {
		t.Fatalf("unexpected accept result: %+v", accRes)
	}
	if accRes.Item.HasActiveReviewCopy {
		t.Fatalf("review copy should expire immediately on terminal decision")
	}

	// Idempotent replay with same request_id returns exact same operation & outbox IDs.
	replayRes, err := h.svc.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID:       env.EnvelopeID,
		TargetState:      policy.DecisionAcceptedOffline,
		ExpectedRevision: 3,
		RequestID:        "accept-1",
		ActorIsHuman:     true,
		OperationBinding: opBind,
	})
	if err != nil || !replayRes.IdempotentReplay || replayRes.Operation.OperationID != accRes.Operation.OperationID || replayRes.OutboxItem.OutboxID != accRes.OutboxItem.OutboxID {
		t.Fatalf("idempotent replay = (%+v, %v)", replayRes, err)
	}

	// Conflicting target with same request_id fails.
	if _, err := h.svc.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID:       env.EnvelopeID,
		TargetState:      policy.DecisionDeclined,
		ExpectedRevision: 3,
		RequestID:        "accept-1",
		ActorIsHuman:     true,
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("request_id conflict err = %v, want ErrConflict", err)
	}

	// Newly sealed envelope repeating the SAME logical request CANNOT create a second job.
	invDupLogical := sampleReproduceInvitation(t, "work-cas-1", "re-sealed duplicate logical request")
	envDup, rawDup := sealInvitation(t, h.alice, h.bob.Public, invDupLogical, h.clock.Now().Add(time.Second), 6*time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, rawDup, AdmitOptions{}); err != nil {
		t.Fatalf("admit duplicate logical: %v", err)
	}
	if _, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: envDup.EnvelopeID, ActorIsHuman: true}); err != nil {
		t.Fatalf("open duplicate logical: %v", err)
	}
	if _, err := h.svc.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID:       envDup.EnvelopeID,
		TargetState:      policy.DecisionAcceptedOffline,
		ExpectedRevision: 1,
		RequestID:        "accept-dup-logical",
		ActorIsHuman:     true,
		OperationBinding: opBind,
	}); !errors.Is(err, ErrDuplicateLogicalReq) {
		t.Fatalf("duplicate logical request err = %v, want ErrDuplicateLogicalReq", err)
	}

	// RevalidateContinuation checks binding and tracks uncertain -> completed reconciliation.
	if _, err := h.svc.RevalidateContinuation(ctx, accRes.Operation.OperationID, "pol-rev-1", opBind.InputDigestsHash); err != nil {
		t.Fatalf("RevalidateContinuation valid: %v", err)
	}
	if _, err := h.svc.RevalidateContinuation(ctx, accRes.Operation.OperationID, "pol-rev-WRONG", opBind.InputDigestsHash); !errors.Is(err, ErrConflict) {
		t.Fatalf("RevalidateContinuation wrong policy rev err = %v, want ErrConflict", err)
	}
	if _, err := h.svc.UpdateContinuationState(ctx, accRes.Operation.OperationID, "pending", "uncertain", "ledger-ref-42"); err != nil {
		t.Fatalf("UpdateContinuationState uncertain: %v", err)
	}
	opFinal, err := h.svc.UpdateContinuationState(ctx, accRes.Operation.OperationID, "uncertain", "completed", "ledger-ref-42")
	if err != nil || opFinal.State != "completed" || opFinal.ExternalLedgerRef != "ledger-ref-42" {
		t.Fatalf("UpdateContinuationState completed = (%+v, %v)", opFinal, err)
	}
}

func TestContactBookKeyRotationRevocationAndFreshness(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, true)
	h.graceWindow = 2 * time.Hour
	h.reopen(true)

	// Forum revision watermark rejects regression.
	d1 := sha256Domain("forum", "v1")
	if err := h.svc.UpdateForumWatermark(ctx, "alice", "forum-alice-1", 5, d1, h.clock.Now().Add(24*time.Hour)); err != nil {
		t.Fatalf("UpdateForumWatermark(5): %v", err)
	}
	if err := h.svc.UpdateForumWatermark(ctx, "alice", "forum-alice-1", 4, d1, h.clock.Now().Add(24*time.Hour)); !errors.Is(err, ErrConflict) {
		t.Fatalf("regressed forum watermark err = %v, want ErrConflict", err)
	}

	// Reply route alias must match locally mapped alias.
	if _, err := h.svc.ResolveReplyRoute(ctx, "alice", "alice-reply"); err != nil {
		t.Fatalf("ResolveReplyRoute valid: %v", err)
	}
	if _, err := h.svc.ResolveReplyRoute(ctx, "alice", "ssh://attacker.example/evil"); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("ResolveReplyRoute arbitrary destination err = %v, want ErrPolicyDenied", err)
	}

	// Legacy PinStore migration: dry-run leaves legacy untouched, real run imports gen 0.
	legacyDir := filepath.Join(t.TempDir(), "legacy-pins")
	legacyPins, err := libposta.OpenPinStore(legacyDir)
	if err != nil {
		t.Fatalf("OpenPinStore: %v", err)
	}
	if err := legacyPins.Pin(h.carol.Public); err != nil {
		t.Fatalf("legacy pin carol: %v", err)
	}
	dryRep, err := h.svc.MigrateLegacyPins(ctx, legacyPins, keyring.MigrateOptions{DryRun: true, OperatorID: "op-bob"})
	if err != nil || !dryRep.DryRun || dryRep.ImportedCount != 1 {
		t.Fatalf("dry-run migrate = (%+v, %v)", dryRep, err)
	}
	migRep, err := h.svc.MigrateLegacyPins(ctx, legacyPins, keyring.MigrateOptions{DryRun: false, OperatorID: "op-bob"})
	if err != nil || migRep.ImportedCount != 1 {
		t.Fatalf("real migrate = (%+v, %v)", migRep, err)
	}
	if _, err := h.svc.GetContact(ctx, "carol"); err != nil {
		t.Fatalf("carol not imported to contact book: %v", err)
	}

	// Admit pre-cutoff envelope from Alice gen 0 BEFORE rotating Alice's key.
	invPre := sampleReproduceInvitation(t, "work-pre-rot", "verified before cutoff")
	envPre, rawPre := sealInvitation(t, h.alice, h.bob.Public, invPre, h.clock.Now(), 8*time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, rawPre, AdmitOptions{}); err != nil {
		t.Fatalf("admit pre-cutoff: %v", err)
	}

	// Queue an outbox item to Alice gen 0 before rotation.
	obGen0, err := h.svc.EnqueueOutbox(ctx, EnqueueRequest{
		ContactID:  "alice",
		Invitation: sampleReproduceInvitation(t, "work-ob-gen0", "sealed for gen0"),
	})
	if err != nil || obGen0.RecipientKeyGen != 0 {
		t.Fatalf("enqueue gen0 = (%+v, %v)", obGen0, err)
	}

	// Rotate Alice gen 0 -> gen 1.
	h.clock.Advance(10 * time.Minute)
	aliceGen1, err := libposta.GenerateIdentity("alice")
	if err != nil {
		t.Fatalf("gen alice1: %v", err)
	}
	rotStmt, err := keyring.CreateRotationStatement(h.alice, aliceGen1, keyring.RotationOptions{
		OldGeneration: 0,
		NewGeneration: 1,
		IssuedAt:      h.clock.Now(),
		ActivatedAt:   h.clock.Now(),
		RetiresAt:     h.clock.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("CreateRotationStatement: %v", err)
	}
	rotConf := keyring.OperatorConfirmation{
		Confirmed:          true,
		OperatorID:         "op-bob",
		ConfirmedAt:        h.clock.Now(),
		ExpectedContactID:  "alice",
		ExpectedOldFP:      h.alice.Public.Fingerprint,
		ExpectedNewFP:      aliceGen1.Public.Fingerprint,
		ExpectedGeneration: 1,
	}
	if _, err := h.svc.RotateContactKey(ctx, rotStmt, rotConf); err != nil {
		t.Fatalf("RotateContactKey: %v", err)
	}

	// Advance past Alice gen-0 retirement cutoff.
	h.clock.Advance(2 * time.Minute)

	// Pre-cutoff verified envelope STILL opens cleanly!
	if openPre, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: envPre.EnvelopeID, ActorIsHuman: true}); err != nil || !openPre.ConsumedOriginal {
		t.Fatalf("pre-cutoff envelope should still open after rotation: res=%+v err=%v", openPre, err)
	}

	// Late arrival signed by retired Alice gen-0 key MUST be rejected!
	invLate := sampleReproduceInvitation(t, "work-late-gen0", "late arrival after cutoff")
	_, rawLate := sealInvitation(t, h.alice, h.bob.Public, invLate, h.clock.Now(), 4*time.Hour)
	if resLate, err := h.svc.AdmitEnvelopeBytes(ctx, rawLate, AdmitOptions{}); !errors.Is(err, ErrTrustBlocked) || resLate.Reason != "sender_key_retired_late_arrival" {
		t.Fatalf("late retired sender arrival = (%+v, %v), want sender_key_retired_late_arrival", resLate, err)
	}

	// New sends use active gen-1 key; previously queued gen-0 outbox item is NOT silently redirected.
	obGen1, err := h.svc.EnqueueOutbox(ctx, EnqueueRequest{
		ContactID:  "alice",
		Invitation: sampleReproduceInvitation(t, "work-ob-gen1", "sealed for gen1"),
	})
	if err != nil || obGen1.RecipientKeyGen != 1 {
		t.Fatalf("new outbox send should use gen1: (%+v, %v)", obGen1, err)
	}
	obGen0Check, err := h.svc.GetOutboxItem(ctx, obGen0.OutboxID)
	if err != nil || obGen0Check.RecipientKeyGen != 0 || obGen0Check.RecipientFingerprint != h.alice.Public.Fingerprint {
		t.Fatalf("queued gen0 outbox item was unexpectedly altered: %+v", obGen0Check)
	}

	// Stale trust (>24h): surfaces "Needs trust refresh" and blocks Open & Send until refreshed.
	h.clock.Advance(25 * time.Hour)
	trustSummary, err := h.svc.InspectContactTrust(ctx, "alice")
	if err != nil || !trustSummary.NeedsTrustRefresh || trustSummary.StatusLabel != "Needs trust refresh" {
		t.Fatalf("InspectContactTrust stale = (%+v, %v)", trustSummary, err)
	}
	invStale := sampleReproduceInvitation(t, "work-stale", "arrives while offline/stale")
	envStale, rawStale := sealInvitation(t, aliceGen1, h.bob.Public, invStale, h.clock.Now(), 4*time.Hour)
	admStale, err := h.svc.AdmitEnvelopeBytes(ctx, rawStale, AdmitOptions{})
	if err != nil || !admStale.Admitted || !admStale.NeedsTrustRefresh {
		t.Fatalf("stale admission = (%+v, %v), want admitted with NeedsTrustRefresh=true", admStale, err)
	}
	if _, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: envStale.EnvelopeID, ActorIsHuman: true}); !errors.Is(err, ErrNeedsTrustRefresh) {
		t.Fatalf("open with stale trust err = %v, want ErrNeedsTrustRefresh", err)
	}
	if _, err := h.svc.EnqueueOutbox(ctx, EnqueueRequest{ContactID: "alice", Invitation: invStale}); !errors.Is(err, ErrNeedsTrustRefresh) {
		t.Fatalf("send with stale trust err = %v, want ErrNeedsTrustRefresh", err)
	}

	// Refresh trust -> open now succeeds!
	if _, err := h.svc.RefreshContactTrust(ctx, "alice", keyring.TrustRefresh{Source: "manual-check", OperatorID: "op-bob"}); err != nil {
		t.Fatalf("RefreshContactTrust: %v", err)
	}
	if _, err := h.svc.RefreshContactTrust(ctx, "bob", keyring.TrustRefresh{Source: "manual-check", OperatorID: "op-bob"}); err != nil {
		t.Fatalf("RefreshContactTrust(bob): %v", err)
	}
	if _, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: envStale.EnvelopeID, ActorIsHuman: true}); err != nil {
		t.Fatalf("open after trust refresh: %v", err)
	}

	// Revoke Alice: immediately invalidates pending inbox items, expires review copies, blocks outbox sends!
	revEffect, err := h.svc.RevokeContact(ctx, "alice", "device-compromised", keyring.OperatorConfirmation{
		Confirmed:          true,
		OperatorID:         "op-bob",
		ConfirmedAt:        h.clock.Now(),
		ExpectedContactID:  "alice",
		ExpectedGeneration: 1,
	})
	if err != nil {
		t.Fatalf("RevokeContact: %v", err)
	}
	if revEffect.InvalidatedInbox < 1 || revEffect.ExpiredReviewCopies < 1 || revEffect.BlockedOutbox < 1 {
		t.Fatalf("unexpected revocation effect: %+v", revEffect)
	}
	stAfterRev, err := h.svc.GetInboxItem(ctx, envStale.EnvelopeID)
	if err != nil || stAfterRev.State != policy.DecisionInvalidated || stAfterRev.HasActiveReviewCopy {
		t.Fatalf("pending item not invalidated on revocation: %+v", stAfterRev)
	}
	obAfterRev, err := h.svc.GetOutboxItem(ctx, obGen1.OutboxID)
	if err != nil || obAfterRev.State != policy.OutboxFailedKeyBlocked {
		t.Fatalf("outbox item not key-blocked on revocation: %+v", obAfterRev)
	}

	// Out-of-band re-pin with fresh key restores trust cleanly.
	aliceGen2, _ := libposta.GenerateIdentity("alice")
	if _, err := h.svc.RepinContactOutOfBand(ctx, keyring.RepinRequest{
		NewPublic:       aliceGen2.Public,
		OutOfBandMethod: "video-verify",
		Confirmation: keyring.OperatorConfirmation{
			Confirmed:          true,
			OperatorID:         "op-bob",
			ConfirmedAt:        h.clock.Now(),
			ExpectedContactID:  "alice",
			ExpectedNewFP:      aliceGen2.Public.Fingerprint,
			ExpectedGeneration: 2,
		},
	}); err != nil {
		t.Fatalf("RepinContactOutOfBand: %v", err)
	}
	if _, err := h.svc.EnqueueOutbox(ctx, EnqueueRequest{ContactID: "alice", Invitation: sampleReproduceInvitation(t, "work-after-repin", "post repin")}); err != nil {
		t.Fatalf("enqueue after repin failed: %v", err)
	}
}

func TestOutboxLifecycleBackoffReceiptsAndTransferDescriptor(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, true)

	inv := sampleReproduceInvitation(t, "work-outbox-1", "outbox retry and receipt test")
	item, err := h.svc.EnqueueOutbox(ctx, EnqueueRequest{
		ContactID:  "alice",
		RouteID:    RouteDropHost,
		Invitation: inv,
		TTL:        3 * time.Hour,
		RequestID:  "req-ob-1",
	})
	if err != nil {
		t.Fatalf("EnqueueOutbox: %v", err)
	}

	// TransferDescriptor matches exact sealed bytes and canonical envelope digest.
	desc, err := h.svc.CreateTransferDescriptor(ctx, item.OutboxID, time.Time{})
	if err != nil {
		t.Fatalf("CreateTransferDescriptor: %v", err)
	}
	raw1, _, err := h.svc.ReadOutboxSealedBytes(ctx, item.OutboxID)
	if err != nil {
		t.Fatalf("ReadOutboxSealedBytes: %v", err)
	}
	if err := libposta.VerifyTransferDescriptor(desc, h.alice.Public, h.bob.Public, libposta.TransferVerifyOptions{Now: h.clock.Now(), MaxBytes: 65536}); err != nil {
		t.Fatalf("VerifyTransferDescriptor: %v", err)
	}
	if err := libposta.VerifyTransferDescriptorBytes(desc, raw1, 65536); err != nil {
		t.Fatalf("VerifyTransferDescriptorBytes: %v", err)
	}

	// Attempt 1 fails -> backoff in [60s, 3600s], exact same bytes reused on retry!
	tr1, bytes1, err := h.svc.BeginOutboxTransfer(ctx, item.OutboxID, 0)
	if err != nil || tr1.State != policy.OutboxTransferring || !bytes.Equal(bytes1, raw1) {
		t.Fatalf("BeginOutboxTransfer 1: item=%+v err=%v", tr1, err)
	}
	failed1, bo1, err := h.svc.RecordOutboxAttemptFailed(ctx, item.OutboxID, tr1.Revision, 500, "other")
	if err != nil || failed1.State != policy.OutboxQueued || !bo1.ShouldRetry || bo1.DelaySec < 60 || bo1.DelaySec > 3600 {
		t.Fatalf("RecordOutboxAttemptFailed: item=%+v bo=%+v err=%v", failed1, bo1, err)
	}

	h.clock.Advance(time.Duration(bo1.DelaySec+1) * time.Second)
	tr2, bytes2, err := h.svc.BeginOutboxTransfer(ctx, item.OutboxID, failed1.Revision)
	if err != nil || !bytes.Equal(bytes2, raw1) {
		t.Fatalf("BeginOutboxTransfer 2 did not reuse exact serialized bytes: err=%v", err)
	}

	// Stage at drop host with signed drop-host receipt -> distinct from recipient deposit!
	dropHost, _ := libposta.GenerateIdentity("drop-host-1")
	env, _ := libposta.UnmarshalEnvelopeBounded(bytes2, 65536)
	dropReceipt, err := libposta.NewDepositReceipt(dropHost, env, libposta.DepositStageStagedDropHost, h.clock.Now())
	if err != nil {
		t.Fatalf("NewDepositReceipt(drop): %v", err)
	}
	staged, err := h.svc.RecordOutboxStaged(ctx, item.OutboxID, tr2.Revision, dropReceipt, &dropHost.Public)
	if err != nil || staged.State != policy.OutboxStagedDrop || staged.ReceiptStage != libposta.DepositStageStagedDropHost {
		t.Fatalf("RecordOutboxStaged: (%+v, %v)", staged, err)
	}

	// Mark delivery_uncertain, then reconcile with Alice's recipient-signed DepositReceipt!
	uncertain, err := h.svc.RecordOutboxUncertain(ctx, item.OutboxID, staged.Revision, "other")
	if err != nil || uncertain.State != policy.OutboxDeliveryUncertain {
		t.Fatalf("RecordOutboxUncertain: (%+v, %v)", uncertain, err)
	}
	recipReceipt, err := libposta.NewDepositReceipt(h.alice, env, libposta.DepositStageDepositedRecipient, h.clock.Now())
	if err != nil {
		t.Fatalf("NewDepositReceipt(alice): %v", err)
	}
	deposited, err := h.svc.ReconcileUncertainOutbox(ctx, item.OutboxID, uncertain.Revision, recipReceipt, nil, false)
	if err != nil || deposited.State != policy.OutboxDeposited || deposited.ReceiptStage != libposta.DepositStageDepositedRecipient {
		t.Fatalf("ReconcileUncertainOutbox: (%+v, %v)", deposited, err)
	}
}

func TestPrivacyZeroPlaintextInDBWALLogsMetricsAndFilenames(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, true)

	markers := []string{
		"SYNTH-INV-ID-9101",
		"SYNTH-WORKREF-9202",
		"SYNTH-SUMMARY-SECRET-9303",
		"SYNTH-SCOPE-PATH-9404",
		"SYNTH-POLICY-REF-9505",
		"SYNTH-REPLY-SUMMARY-9606",
	}

	p := libposta.ReproduceProfile{
		PolicyRef:    markers[4],
		SourceDigest: sha256Domain("src", "privacy"),
		RecipeDigest: sha256Domain("rcp", "privacy"),
	}
	inv, err := p.ToInvitation(libposta.InvitationMeta{
		InvitationID: "inv-" + markers[0],
		WorkRef:      markers[1],
		Summary:      markers[2],
		Scope:        []string{markers[3]},
		ReplyMailbox: "alice-reply",
	})
	if err != nil {
		t.Fatalf("ToInvitation: %v", err)
	}

	env, raw := sealInvitation(t, h.alice, h.bob.Public, inv, h.clock.Now(), 4*time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{}); err != nil {
		t.Fatalf("admit: %v", err)
	}
	openRes, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if openRes.Opened.Invitation.Summary != markers[2] {
		t.Fatalf("decrypted summary mismatch")
	}

	// Keep one open review copy AND commit a second item with a reply intent + outbox.
	inv2, err := p.ToInvitation(libposta.InvitationMeta{
		InvitationID: "inv-2-" + markers[0],
		WorkRef:      markers[1] + "-2",
		Summary:      markers[2] + " two",
		Scope:        []string{markers[3]},
		ReplyMailbox: "alice-reply",
	})
	if err != nil {
		t.Fatalf("ToInvitation 2: %v", err)
	}
	env2, raw2 := sealInvitation(t, h.alice, h.bob.Public, inv2, h.clock.Now(), 4*time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, raw2, AdmitOptions{}); err != nil {
		t.Fatalf("admit 2: %v", err)
	}
	if _, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env2.EnvelopeID, ActorIsHuman: true}); err != nil {
		t.Fatalf("open 2: %v", err)
	}
	if _, err := h.svc.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID:       env2.EnvelopeID,
		TargetState:      policy.DecisionDeclined,
		ExpectedRevision: 1,
		RequestID:        "dec-privacy-1",
		ActorIsHuman:     true,
		ReplyIntent: &ReplyIntentInput{
			RouteID:            RouteDirectSSH,
			Decision:           "decline",
			Summary:            markers[5],
			WorkRef:            markers[1] + "-reply",
			ReplyPolicyEnabled: true,
			EnqueueImmediately: true,
		},
	}); err != nil {
		t.Fatalf("decide 2: %v", err)
	}

	if _, err := h.svc.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}
	status, err := h.svc.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	statusJSON, _ := json.Marshal(status)
	prom := status.Metrics.RenderPrometheus()
	logsDump := h.logger.Dump()

	// Check logs, metrics, Prometheus text, and Status JSON.
	for _, m := range markers {
		if strings.Contains(prom, m) {
			t.Fatalf("privacy leak: marker %q found in Prometheus metrics", m)
		}
		if strings.Contains(string(statusJSON), m) {
			t.Fatalf("privacy leak: marker %q found in ServiceStatus JSON", m)
		}
		if strings.Contains(logsDump, m) {
			t.Fatalf("privacy leak: marker %q found in redacted logs", m)
		}
	}
	// Also verify peer IDs do not appear as labels in Prometheus metrics.
	if strings.Contains(prom, "alice") || strings.Contains(prom, "bob") {
		t.Fatalf("privacy leak: peer ID found in Prometheus metrics:\n%s", prom)
	}

	// Scan EVERY file and filename under SpoolDir (SQLite DB, WAL, SHM, spool files, keyring) and checkpoints!
	for _, dir := range []string{h.spoolDir, filepath.Dir(h.cpPath)} {
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			for _, m := range markers {
				if strings.Contains(path, m) {
					t.Errorf("privacy leak: marker %q found in filename %s", m, path)
				}
			}
			if d.IsDir() {
				return nil
			}
			data, rErr := os.ReadFile(path)
			if rErr != nil {
				return rErr
			}
			for _, m := range markers {
				if bytes.Contains(data, []byte(m)) {
					t.Errorf("privacy leak: marker %q found in file %s", m, path)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", dir, err)
		}
	}
}

func TestRecipientKeyGraceWindowAndLegacyUnprofiledInvitation(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, true)
	h.graceWindow = time.Hour
	h.reopen(true)

	// 1. Legacy unprofiled invitation remains manually readable (RouteTarget = manual_legacy).
	legacyInv := libposta.Invitation{
		Schema:       libposta.InvitationSchema,
		InvitationID: "inv-legacy-manual-1",
		WorkRef:      "legacy-work-1",
		Action:       "review",
		Summary:      "legacy unprofiled invitation",
	}
	legacyEnv, legacyRaw := sealInvitation(t, h.alice, h.bob.Public, legacyInv, h.clock.Now(), 4*time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, legacyRaw, AdmitOptions{}); err != nil {
		t.Fatalf("admit legacy unprofiled: %v", err)
	}
	openLegacy, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: legacyEnv.EnvelopeID, ActorIsHuman: true})
	if err != nil {
		t.Fatalf("open legacy unprofiled: %v", err)
	}
	if !openLegacy.Route.ManualReadableOnly || openLegacy.Route.Routable || openLegacy.Route.RouteTarget != "manual_legacy" {
		t.Fatalf("legacy route = %+v, want ManualReadableOnly=true RouteTarget=manual_legacy", openLegacy.Route)
	}

	// 2. Rotate local recipient Bob gen 0 -> gen 1 with explicit 1h grace window.
	bobGen1, err := libposta.GenerateIdentity("bob")
	if err != nil {
		t.Fatalf("generate bobGen1: %v", err)
	}
	h.clock.Advance(5 * time.Minute)
	rotStmt, err := keyring.CreateRotationStatement(h.bob, bobGen1, keyring.RotationOptions{
		OldGeneration: 0,
		NewGeneration: 1,
		IssuedAt:      h.clock.Now(),
		ActivatedAt:   h.clock.Now(),
		RetiresAt:     h.clock.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("CreateRotationStatement(bob): %v", err)
	}
	if _, err := h.svc.RotateContactKey(ctx, rotStmt, keyring.OperatorConfirmation{
		Confirmed:          true,
		OperatorID:         "op-bob",
		ConfirmedAt:        h.clock.Now(),
		ExpectedContactID:  "bob",
		ExpectedOldFP:      h.bob.Public.Fingerprint,
		ExpectedNewFP:      bobGen1.Public.Fingerprint,
		ExpectedGeneration: 1,
	}); err != nil {
		t.Fatalf("RotateContactKey(bob): %v", err)
	}
	h.bobKeys.RotateActive(bobGen1)

	// Within grace window (30m after rotation): mail sealed to old Bob gen-0 key IS admitted & opened!
	h.clock.Advance(30 * time.Minute)
	invInGrace := sampleReproduceInvitation(t, "work-grace-ok", "arrived during grace")
	envInGrace, rawInGrace := sealInvitation(t, h.alice, h.bob.Public, invInGrace, h.clock.Now(), 4*time.Hour)
	if res, err := h.svc.AdmitEnvelopeBytes(ctx, rawInGrace, AdmitOptions{}); err != nil || !res.Admitted {
		t.Fatalf("admit during recipient grace = (%+v, %v)", res, err)
	}
	if openRes, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: envInGrace.EnvelopeID, ActorIsHuman: true}); err != nil || !openRes.ConsumedOriginal {
		t.Fatalf("open during recipient grace = (%+v, %v)", openRes, err)
	}

	// Past grace window (65m after rotation): mail sealed to old Bob gen-0 key MUST be rejected!
	h.clock.Advance(35 * time.Minute)
	invPastGrace := sampleReproduceInvitation(t, "work-grace-expired", "arrived after grace")
	_, rawPastGrace := sealInvitation(t, h.alice, h.bob.Public, invPastGrace, h.clock.Now(), 4*time.Hour)
	if res, err := h.svc.AdmitEnvelopeBytes(ctx, rawPastGrace, AdmitOptions{}); !errors.Is(err, ErrTrustBlocked) || res.Reason != "recipient_grace_expired" {
		t.Fatalf("admit past recipient grace = (%+v, %v), want recipient_grace_expired", res, err)
	}

	// Mail sealed to new active Bob gen-1 key succeeds cleanly!
	invNewKey := sampleReproduceInvitation(t, "work-bob-gen1", "sealed to active gen1")
	envNewKey, rawNewKey := sealInvitation(t, h.alice, bobGen1.Public, invNewKey, h.clock.Now(), 4*time.Hour)
	if res, err := h.svc.AdmitEnvelopeBytes(ctx, rawNewKey, AdmitOptions{}); err != nil || !res.Admitted {
		t.Fatalf("admit to bob gen1 = (%+v, %v)", res, err)
	}
	if openRes, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: envNewKey.EnvelopeID, ActorIsHuman: true}); err != nil || !openRes.ConsumedOriginal {
		t.Fatalf("open bob gen1 = (%+v, %v)", openRes, err)
	}
}

func (h *testHarness) admitAndOpen(inv libposta.Invitation, ttl time.Duration) (*libposta.Envelope, OpenResult) {
	h.t.Helper()
	env, raw := sealInvitation(h.t, h.alice, h.bob.Public, inv, h.clock.Now(), ttl)
	if _, err := h.svc.AdmitEnvelopeBytes(context.Background(), raw, AdmitOptions{}); err != nil {
		h.t.Fatalf("admit: %v", err)
	}
	res, err := h.svc.OpenInvitation(context.Background(), OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true})
	if err != nil {
		h.t.Fatalf("open: %v", err)
	}
	return env, res
}

func (h *testHarness) decide(envID, target string, rev int64, reply *ReplyIntentInput) (DecisionResult, error) {
	req := DecisionRequest{
		EnvelopeID:       envID,
		TargetState:      target,
		ExpectedRevision: rev,
		RequestID:        fmt.Sprintf("req-%s-%d", target, rev),
		ActorIsHuman:     true,
		ReplyIntent:      reply,
	}
	if isCommitDecisionTarget(target) {
		req.OperationBinding = &OperationBinding{
			WorkflowKind:     "speculum_verify",
			InputDigestsHash: sha256Domain("in", envID),
			PolicyRevision:   "pol-1",
		}
	}
	return h.svc.DecideInvitation(context.Background(), req)
}

func TestDeferredReviewCopyRetainedUntilEffectiveExpiry(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, true)
	const marker = "SYNTH-DEFERRED-SUMMARY-7707"

	// The profile deadline (3h) is earlier than the envelope expiry (6h), so it is
	// the effective expiry and must bound the retained copy.
	deadline := h.clock.Now().Add(3 * time.Hour)
	inv, err := libposta.ReproduceProfile{
		PolicyRef:    "speculum-default-v1",
		SourceDigest: sha256Domain("src", "deferred"),
		RecipeDigest: sha256Domain("rcp", "deferred"),
		Deadline:     deadline,
	}.ToInvitation(libposta.InvitationMeta{WorkRef: "work-deferred", Summary: marker})
	if err != nil {
		t.Fatalf("ToInvitation: %v", err)
	}
	env, opened := h.admitAndOpen(inv, 6*time.Hour)
	if want := h.clock.Now().Add(defaultReviewCopyTTL); !opened.ReviewCopyExpiresAt.Equal(want) {
		t.Fatalf("copy before defer expires %s, want short-lived %s", opened.ReviewCopyExpiresAt, want)
	}

	// Crash right after commit: retention must be durable together with the decision.
	h.clock.Advance(5 * time.Minute)
	h.armCrashAt("decide_after_db_before_checkpoint")
	if _, err := h.decide(env.EnvelopeID, policy.DecisionDeferred, 1, nil); !errors.Is(err, errSimulatedCrash) {
		t.Fatalf("defer err = %v, want simulated crash", err)
	}
	h.reopen(true)

	// Well past the 15m default, with a reconcile sweep in between.
	h.clock.Advance(90 * time.Minute)
	if _, err := h.svc.ReconcileOnce(ctx); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	item, err := h.svc.GetInboxItem(ctx, env.EnvelopeID)
	if err != nil || item.State != policy.DecisionDeferred || !item.HasActiveReviewCopy || !item.ReviewCopyExpiresAt.Equal(deadline) {
		t.Fatalf("deferred item = %+v err=%v, want copy retained until %s", item, err, deadline)
	}
	entries, err := os.ReadDir(h.spoolDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(h.spoolDir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(data, []byte(marker)) {
			t.Fatalf("retained copy leaked plaintext into %s", e.Name())
		}
	}

	// Reopening reads the retained copy and returns it to the short lifetime.
	re, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true})
	if err != nil || !re.FromReviewCopy || re.ConsumedOriginal || re.Opened.Invitation.Summary != marker {
		t.Fatalf("reopen after 95m = (%+v, %v)", re, err)
	}
	stored, err := h.svc.GetInboxItem(ctx, env.EnvelopeID)
	want := h.clock.Now().Add(defaultReviewCopyTTL)
	if err != nil || !stored.ReviewCopyExpiresAt.Equal(want) || !re.ReviewCopyExpiresAt.Equal(want) || !re.Item.ReviewCopyExpiresAt.Equal(want) {
		t.Fatalf("reopened copy expiry: stored=%s result=%s want=%s err=%v", stored.ReviewCopyExpiresAt, re.ReviewCopyExpiresAt, want, err)
	}
	if res, err := h.decide(env.EnvelopeID, policy.DecisionAcceptedOffline, 3, nil); err != nil || res.Item.State != policy.DecisionAcceptedOffline {
		t.Fatalf("accept after reopen = (%+v, %v)", res, err)
	}

	// A deferred item left alone loses its copy at effective expiry, not later.
	env2, _ := h.admitAndOpen(sampleReproduceInvitation(t, "work-deferred-2", "left alone"), time.Hour)
	if _, err := h.decide(env2.EnvelopeID, policy.DecisionDeferred, 1, nil); err != nil {
		t.Fatalf("defer 2: %v", err)
	}
	h.clock.Advance(time.Hour)
	if _, err := h.svc.ReconcileOnce(ctx); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var copies int
	if err := h.svc.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM local_review_copies`).Scan(&copies); err != nil {
		t.Fatal(err)
	}
	item2, err := h.svc.GetInboxItem(ctx, env2.EnvelopeID)
	if err != nil || item2.State != policy.DecisionExpired || copies != 0 {
		t.Fatalf("after effective expiry: state=%s copies=%d err=%v", item2.State, copies, err)
	}
}

func TestDeferRefusedOnceReviewCopyExpired(t *testing.T) {
	ctx := context.Background()
	// The outcome must not depend on whether the reconciler has swept the row yet.
	for _, sweep := range []bool{false, true} {
		t.Run(fmt.Sprintf("sweep=%v", sweep), func(t *testing.T) {
			h := newTestHarness(t, true)
			env, _ := h.admitAndOpen(sampleReproduceInvitation(t, "work-late-defer", "late defer"), 4*time.Hour)
			h.clock.Advance(20 * time.Minute)
			if sweep {
				if _, err := h.svc.ReconcileOnce(ctx); err != nil {
					t.Fatalf("reconcile: %v", err)
				}
			}
			if _, err := h.decide(env.EnvelopeID, policy.DecisionDeferred, 1, nil); !errors.Is(err, ErrReviewCopyExpired) {
				t.Fatalf("late defer err = %v, want ErrReviewCopyExpired", err)
			}
			if item, err := h.svc.GetInboxItem(ctx, env.EnvelopeID); err != nil || item.State != policy.DecisionOpenedReview || item.Revision != 1 {
				t.Fatalf("refused defer changed item: %+v err=%v", item, err)
			}
			if _, err := h.decide(env.EnvelopeID, policy.DecisionAcceptedOffline, 1, nil); err != nil {
				t.Fatalf("accept must stay available: %v", err)
			}
		})
	}

	// Deferring before the first open has no copy to retain and must still work.
	h := newTestHarness(t, true)
	env, raw := sealInvitation(t, h.alice, h.bob.Public, sampleReproduceInvitation(t, "work-unopened", "unopened"), h.clock.Now(), 4*time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{}); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if _, err := h.decide(env.EnvelopeID, policy.DecisionDeferred, 0, nil); err != nil {
		t.Fatalf("defer unopened: %v", err)
	}
	h.clock.Advance(time.Hour)
	if res, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true}); err != nil || !res.ConsumedOriginal {
		t.Fatalf("first open after defer = (%+v, %v)", res, err)
	}
}

func TestImmediateReplyBindsOriginalInvitationOrFailsClosed(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, true)
	reply := &ReplyIntentInput{RouteID: RouteDirectSSH, ReplyPolicyEnabled: true, EnqueueImmediately: true}
	countOutbox := func() (n int) {
		t.Helper()
		if err := h.svc.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox_items`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// With a live copy, the queued reply satisfies Posta's own reply validation.
	inv := sampleReproduceInvitation(t, "work-reply-ok", "reply ok")
	env, opened := h.admitAndOpen(inv, 4*time.Hour)
	res, err := h.decide(env.EnvelopeID, policy.DecisionAcceptedOffline, 1, reply)
	if err != nil {
		t.Fatalf("accept with reply: %v", err)
	}
	raw, _, err := h.svc.ReadOutboxSealedBytes(ctx, res.OutboxItem.OutboxID)
	if err != nil {
		t.Fatal(err)
	}
	replyEnv, err := libposta.UnmarshalEnvelope(raw)
	if err != nil {
		t.Fatal(err)
	}
	got, err := libposta.Open(replyEnv, h.alice, h.bob.Public, libposta.OpenOptions{Now: h.clock.Now()})
	if err != nil {
		t.Fatalf("alice opens reply: %v", err)
	}
	if err := libposta.ValidateReplyForEnvelope(env, opened.Opened.Invitation, replyEnv, got.Invitation); err != nil {
		t.Fatalf("queued reply is invalid: %v", err)
	}

	// Once the copy has expired the invitation ID is unknown: refuse, change nothing.
	before := countOutbox()
	late, _ := h.admitAndOpen(sampleReproduceInvitation(t, "work-reply-late", "reply late"), 4*time.Hour)
	h.clock.Advance(20 * time.Minute)
	if _, err := h.decide(late.EnvelopeID, policy.DecisionAcceptedOffline, 1, reply); !errors.Is(err, ErrReviewCopyExpired) {
		t.Fatalf("late reply err = %v, want ErrReviewCopyExpired", err)
	}
	if item, err := h.svc.GetInboxItem(ctx, late.EnvelopeID); err != nil || item.State != policy.DecisionOpenedReview || countOutbox() != before {
		t.Fatalf("refused reply left side effects: %+v err=%v", item, err)
	}
	if _, err := h.decide(late.EnvelopeID, policy.DecisionAcceptedOffline, 1, nil); err != nil {
		t.Fatalf("accept without immediate reply: %v", err)
	}

	// Alternate caller: declining an invitation that was never opened.
	unopened, rawU := sealInvitation(t, h.alice, h.bob.Public, sampleReproduceInvitation(t, "work-reply-unopened", "unopened"), h.clock.Now(), 4*time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, rawU, AdmitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.decide(unopened.EnvelopeID, policy.DecisionDeclined, 0, reply); !errors.Is(err, ErrReplyNeedsOpen) {
		t.Fatalf("unopened decline with reply err = %v, want ErrReplyNeedsOpen", err)
	}
	if _, err := h.decide(unopened.EnvelopeID, policy.DecisionDeclined, 0, nil); err != nil {
		t.Fatalf("unopened decline without reply: %v", err)
	}
}

// A contact edit that leaves the Forum fields out must not reset the listing
// watermark, or an old listing could be replayed afterwards.
func TestContactEditsKeepForumWatermark(t *testing.T) {
	h := newTestHarness(t, true)
	ctx := context.Background()
	exp := h.clock.Now().Add(24 * time.Hour)
	digest := "sha256:" + strings.Repeat("ab", 32)
	if err := h.svc.UpdateForumWatermark(ctx, "alice", "forum-alice", 5, digest, exp); err != nil {
		t.Fatal(err)
	}
	check := func(step string) {
		t.Helper()
		got, err := h.svc.GetContact(ctx, "alice")
		if err != nil {
			t.Fatal(err)
		}
		if got.ForumListingID != "forum-alice" || got.ForumRevision != 5 || got.ForumListingDigest != digest || !got.ForumExpiresAt.Equal(exp) {
			t.Fatalf("%s: watermark = %q rev %d digest %q exp %v", step, got.ForumListingID, got.ForumRevision, got.ForumListingDigest, got.ForumExpiresAt)
		}
	}

	edit := ContactRecord{ContactID: "alice", DisplayName: "Alice", AllowedRoutes: []string{RouteOfflineFile}, Approved: true, Status: ContactStatusApproved}
	if _, err := h.svc.UpsertContact(ctx, edit); err != nil {
		t.Fatal(err)
	}
	check("edit without forum fields")

	// The same listing at an older revision, or with a different digest at the
	// same revision, must not win either.
	edit.ForumListingID, edit.ForumRevision, edit.ForumListingDigest = "forum-alice", 3, "sha256:"+strings.Repeat("cd", 32)
	if _, err := h.svc.UpsertContact(ctx, edit); err != nil {
		t.Fatal(err)
	}
	check("older revision")
	edit.ForumRevision = 5
	if _, err := h.svc.UpsertContact(ctx, edit); err != nil {
		t.Fatal(err)
	}
	check("same revision, new digest")

	// PinContactOutOfBand reaches UpsertContact with only the fields it knows.
	conf := keyring.OperatorConfirmation{Confirmed: true, OperatorID: "op", ConfirmedAt: h.clock.Now(), ExpectedContactID: "alice", ExpectedNewFP: h.alice.Public.Fingerprint}
	if _, err := h.svc.PinContactOutOfBand(ctx, ContactRecord{ContactID: "alice", Approved: true}, h.alice.Public, conf, "in person"); err != nil {
		t.Logf("repeat pin refused: %v", err)
	}
	check("repeat pin")

	// A newer revision, or an explicit change to another listing, is recorded.
	edit.ForumRevision = 6
	if got, err := h.svc.UpsertContact(ctx, edit); err != nil || got.ForumRevision != 6 {
		t.Fatalf("newer revision = %d, %v", got.ForumRevision, err)
	}
	edit.ForumListingID, edit.ForumRevision = "forum-alice-2", 1
	if got, err := h.svc.UpsertContact(ctx, edit); err != nil || got.ForumListingID != "forum-alice-2" || got.ForumRevision != 1 {
		t.Fatalf("new listing = %q rev %d, %v", got.ForumListingID, got.ForumRevision, err)
	}
}
