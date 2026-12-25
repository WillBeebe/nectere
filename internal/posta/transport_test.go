package posta

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/comlink/forum"
	"github.com/WillBeebe/nexum/v3/portus"
	libposta "github.com/WillBeebe/posta"
	"github.com/WillBeebe/posta/keyring"

	"github.com/WillBeebe/nectere/v2/internal/discovery"
	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

// fakeRemote connects a Courier to handlers in this process.
type fakeRemote struct {
	ready    error
	handlers map[string]func(cmd remoteCommand, in io.Reader, out io.Writer) error // By alias.
	after    func(cmd remoteCommand, stdin []byte)                                 // After the far side finished.
	dropAck  bool                                                                  // Lose the response.
	calls    int
}

func (f *fakeRemote) Ready(context.Context, string) error { return f.ready }

func (f *fakeRemote) Run(_ context.Context, alias string, cmd remoteCommand, stdin []byte, maxOut int) ([]byte, error) {
	f.calls++
	h, ok := f.handlers[alias]
	if !ok {
		return nil, errors.New("unreachable")
	}
	var out bytes.Buffer
	if err := h(cmd, bytes.NewReader(stdin), &out); err != nil {
		return nil, err
	}
	if f.after != nil {
		f.after(cmd, stdin)
	}
	if f.dropAck {
		return nil, errors.New("connection lost")
	}
	if out.Len() > maxOut {
		return nil, errors.New("too large")
	}
	return out.Bytes(), nil
}

// pair is two disposable operators: bob (h) and alice (a), with separate spools.
type pair struct {
	bob, alice *testHarness
	remote     *fakeRemote
	courier    *Courier // Alice's.
}

func newPair(t *testing.T, drop map[string]libposta.PublicIdentity) *pair {
	t.Helper()
	bob := newTestHarness(t, true)
	root := t.TempDir()
	alice := &testHarness{
		t: t, root: root, spoolDir: filepath.Join(root, "spool"),
		cpPath: filepath.Join(root, "cp", "k.json"), svcCPPath: filepath.Join(root, "cp", "s.json"),
		clock: bob.clock, logger: &captureLogger{},
		alice: bob.bob, bob: bob.alice, carol: bob.carol, bobKeys: NewStaticKeyProvider(bob.alice),
	}
	alice.reopen(true)
	alice.pinPeer(bob.bob, true, []string{RouteDirectSSH, RouteDropHost, RoutePortus, RouteOfflineFile})
	alice.pinPeer(bob.alice, true, nil)
	p := &pair{bob: bob, alice: alice, remote: &fakeRemote{}}
	p.remote.handlers = map[string]func(remoteCommand, io.Reader, io.Writer) error{
		"bob-ssh": func(cmd remoteCommand, in io.Reader, out io.Writer) error {
			if cmd != remoteReceive {
				return errors.New("wrong command")
			}
			return bob.svc.ServeReceive(context.Background(), in, out)
		},
	}
	var err error
	if p.courier, err = newCourier(alice.svc, p.remote, drop); err != nil {
		t.Fatal(err)
	}
	p.courier.jitter = func() int64 { return 0 }
	return p
}

func (p *pair) enqueue(t *testing.T, route, ref string) OutboxItem {
	t.Helper()
	item, err := p.alice.svc.EnqueueOutbox(context.Background(), EnqueueRequest{
		ContactID: "bob", RouteID: route, Invitation: sampleReproduceInvitation(t, ref, "transport test"), TTL: 6 * time.Hour,
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	return item
}

func (p *pair) inbox(t *testing.T) []InboxItem {
	t.Helper()
	items, err := p.bob.svc.ListInbox(context.Background(), ListInboxFilter{IncludeTerminal: true})
	if err != nil {
		t.Fatal(err)
	}
	return items
}

func TestDirectPushDepositsOnceAcrossLostAckAndConcurrentReconcile(t *testing.T) {
	ctx := context.Background()
	p := newPair(t, nil)

	// No approved connection: the item stays queued and nothing is sent.
	first := p.enqueue(t, RouteDirectSSH, "push-1")
	p.remote.ready = ErrOperatorAction
	rep, err := p.courier.DeliverDue(ctx, 0)
	if err != nil || rep.NeedsOperator != 1 || p.remote.calls != 0 {
		t.Fatalf("without connection: %+v err=%v calls=%d", rep, err, p.remote.calls)
	}
	if got, _ := p.alice.svc.GetOutboxItem(ctx, first.OutboxID); got.State != policy.OutboxQueued || got.AttemptCount != 0 {
		t.Fatalf("item changed: %+v", got)
	}
	p.remote.ready = nil

	// The receiver stores the envelope but the acknowledgment is lost.
	p.remote.dropAck = true
	got, err := p.courier.Deliver(ctx, first.OutboxID)
	if err != nil || got.State != policy.OutboxDeliveryUncertain {
		t.Fatalf("lost ack: %+v err=%v", got, err)
	}
	p.remote.dropAck = false
	if rep, _ := p.courier.DeliverDue(ctx, 0); rep != (DeliveryReport{}) {
		t.Fatalf("uncertain item was retried before its backoff: %+v", rep)
	}
	p.alice.clock.Advance(2 * time.Minute)
	if rep, err := p.courier.DeliverDue(ctx, 0); err != nil || rep.Deposited != 1 {
		t.Fatalf("reconcile by resend: %+v err=%v", rep, err)
	}
	if items := p.inbox(t); len(items) != 1 {
		t.Fatalf("inbox has %d items, want 1", len(items))
	}

	// The sender's own reconcile pass runs mid-send and marks it uncertain.
	second := p.enqueue(t, RouteDirectSSH, "push-2")
	p.remote.after = func(remoteCommand, []byte) {
		if r, err := p.alice.svc.ReconcileOnce(ctx); err != nil || r.RecoveredTransferringCount != 1 {
			t.Errorf("mid-send reconcile: %+v err=%v", r, err)
		}
	}
	if got, err := p.courier.Deliver(ctx, second.OutboxID); err != nil || got.State != policy.OutboxDeposited {
		t.Fatalf("deliver during reconcile: %+v err=%v", got, err)
	}
	p.remote.after = nil

	// Refusal is a definite non-delivery: back to the queue with backoff.
	if _, err := p.bob.svc.UpsertContact(ctx, ContactRecord{ContactID: "alice", Status: ContactStatusDisabled}); err != nil {
		t.Fatal(err)
	}
	third := p.enqueue(t, RouteDirectSSH, "push-3")
	got, err = p.courier.Deliver(ctx, third.OutboxID)
	if !errors.Is(err, ErrRefused) || got.State != policy.OutboxQueued || got.AttemptCount != 1 || !got.NextRetryAt.After(p.alice.clock.Now()) {
		t.Fatalf("refused: %+v err=%v", got, err)
	}

	// Removing the route stops mail that is already queued.
	rec, _ := p.alice.svc.GetContact(ctx, "bob")
	rec.AllowedRoutes = []string{RouteOfflineFile}
	if _, err := p.alice.svc.UpsertContact(ctx, rec); err != nil {
		t.Fatal(err)
	}
	calls := p.remote.calls
	if _, err := p.courier.Deliver(ctx, third.OutboxID); !errors.Is(err, ErrPolicyDenied) || p.remote.calls != calls {
		t.Fatalf("removed route: err=%v", err)
	}
}

func TestReceiptMustComeFromMappedRecipient(t *testing.T) {
	ctx := context.Background()
	p := newPair(t, nil)
	item := p.enqueue(t, RouteDirectSSH, "wrong-host")
	// The alias reaches a different machine, which signs its own receipt.
	p.remote.handlers["bob-ssh"] = func(_ remoteCommand, in io.Reader, out io.Writer) error {
		raw, _ := io.ReadAll(in)
		env, err := libposta.UnmarshalEnvelope(raw)
		if err != nil {
			return err
		}
		r, err := libposta.NewDepositReceipt(p.bob.carol, env, libposta.DepositStageStagedDropHost, p.bob.clock.Now())
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(receiveResponse{Schema: receiveSchema, Outcome: receiveStored, Receipt: r})
	}
	got, err := p.courier.Deliver(ctx, item.OutboxID)
	if err != nil || got.State != policy.OutboxDeliveryUncertain {
		t.Fatalf("foreign receipt: %+v err=%v, want delivery_uncertain", got, err)
	}
}

func TestLockedReceiverSignsReceiptOnRedelivery(t *testing.T) {
	ctx := context.Background()
	p := newPair(t, nil)
	item := p.enqueue(t, RouteDirectSSH, "locked")
	p.bob.bobKeys.SetLocked(true)
	got, err := p.courier.Deliver(ctx, item.OutboxID)
	if err != nil || got.State != policy.OutboxDeliveryUncertain || len(p.inbox(t)) != 1 {
		t.Fatalf("locked receiver: %+v err=%v", got, err)
	}
	p.bob.bobKeys.SetLocked(false)
	p.alice.clock.Advance(2 * time.Minute)
	if got, err = p.courier.Deliver(ctx, item.OutboxID); err != nil || got.State != policy.OutboxDeposited || len(p.inbox(t)) != 1 {
		t.Fatalf("after unlock: %+v err=%v", got, err)
	}
}

func TestServeReceiveIsBoundedAndCoarse(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, true)
	_, stranger := sealInvitation(t, h.carol, h.bob.Public, sampleReproduceInvitation(t, "x", "x"), h.clock.Now(), time.Hour)
	_, misrouted := sealInvitation(t, h.alice, h.carol.Public, sampleReproduceInvitation(t, "x", "x"), h.clock.Now(), time.Hour)
	for name, in := range map[string][]byte{
		"empty": nil, "junk": []byte("; rm -rf /\n"), "oversized": bytes.Repeat([]byte("A"), 1<<20),
		"unpinned sender": stranger, "wrong recipient": misrouted,
	} {
		var out bytes.Buffer
		r := bytes.NewReader(in)
		if err := h.svc.ServeReceive(ctx, r, &out); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if want := `{"schema":"nectere/posta-receive/v1","outcome":"denied"}` + "\n"; out.String() != want {
			t.Errorf("%s: response %q reveals more than %q", name, out.String(), want)
		}
		if read := len(in) - r.Len(); read > policyMaxRead {
			t.Errorf("%s: read %d bytes", name, read)
		}
	}
	if n, _ := h.svc.ListInbox(ctx, ListInboxFilter{IncludeTerminal: true}); len(n) != 0 {
		t.Fatalf("invalid input reached the inbox: %d", len(n))
	}
}

const policyMaxRead = int(policy.MaxEnvelopeBytes) + 1

func rangeFetch(raw []byte, reads *int) func(context.Context, int64, int) ([]byte, bool, int64, error) {
	return func(_ context.Context, off int64, n int) ([]byte, bool, int64, error) {
		*reads++
		end := min(off+int64(n), int64(len(raw)))
		return raw[off:end], end == int64(len(raw)), int64(len(raw)), nil
	}
}

func TestPortusPullResumesAndRejectsMismatches(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, true)
	describe := func(ref string) (*libposta.TransferDescriptor, []byte) {
		env, raw := sealInvitation(t, h.alice, h.bob.Public, sampleReproduceInvitation(t, ref, "portus"), h.clock.Now(), 4*time.Hour)
		d, err := libposta.NewTransferDescriptor(h.alice, env, raw, libposta.TransferDescriptorOptions{Now: h.clock.Now()})
		if err != nil {
			t.Fatal(err)
		}
		return d, raw
	}
	inboxLen := func() int {
		items, err := h.svc.ListInbox(ctx, ListInboxFilter{IncludeTerminal: true})
		if err != nil {
			t.Fatal(err)
		}
		return len(items)
	}

	// Interrupt, restart the service, then resume with the same descriptor.
	d, raw := describe("resume")
	reads := 0
	if _, err := h.svc.PullEnvelope(ctx, d, rangeFetch(raw, &reads), 400); !errors.Is(err, portus.ErrInterrupted) || inboxLen() != 0 {
		t.Fatalf("interrupted pull err = %v", err)
	}
	h.reopen(true)
	var offsets []int64
	res, err := h.svc.PullEnvelope(ctx, d, func(c context.Context, off int64, n int) ([]byte, bool, int64, error) {
		offsets = append(offsets, off)
		return rangeFetch(raw, &reads)(c, off, n)
	}, 0)
	if err != nil || !res.Admitted || res.Receipt == nil || !slices.Equal(offsets, []int64{400}) {
		t.Fatalf("resume: %+v err=%v offsets=%v, want one read from 400", res, err, offsets)
	}
	if left, _ := os.ReadDir(filepath.Join(h.spoolDir, pullsDirName)); len(left) != 0 {
		t.Fatalf("staging files left behind: %v", left)
	}

	// Wrong size or hash: never admitted, and a clean retry succeeds.
	d, raw = describe("corrupt")
	bad := bytes.Clone(raw)
	bad[len(bad)/2] ^= 1
	if _, err := h.svc.PullEnvelope(ctx, d, rangeFetch(bad, &reads), 0); !errors.Is(err, portus.ErrIntegrity) {
		t.Fatalf("wrong hash err = %v", err)
	}
	if _, err := h.svc.PullEnvelope(ctx, d, rangeFetch(raw[:len(raw)-1], &reads), 0); err == nil {
		t.Fatal("wrong size accepted")
	}
	if inboxLen() != 1 {
		t.Fatal("mismatched bytes were published")
	}
	if res, err := h.svc.PullEnvelope(ctx, d, rangeFetch(raw, &reads), 0); err != nil || !res.Admitted {
		t.Fatalf("retry after corruption: %+v err=%v", res, err)
	}

	// Descriptors that must be rejected before a single byte is read.
	reads = 0
	tampered, raw := describe("tampered")
	tampered.FileSize++
	envC, rawC := sealInvitation(t, h.alice, h.carol.Public, sampleReproduceInvitation(t, "dest", "x"), h.clock.Now(), time.Hour)
	wrongDest, err := libposta.NewTransferDescriptor(h.alice, envC, rawC, libposta.TransferDescriptorOptions{Now: h.clock.Now()})
	if err != nil {
		t.Fatal(err)
	}
	envS, rawS := sealInvitation(t, h.carol, h.bob.Public, sampleReproduceInvitation(t, "stranger", "x"), h.clock.Now(), time.Hour)
	stranger, err := libposta.NewTransferDescriptor(h.carol, envS, rawS, libposta.TransferDescriptorOptions{Now: h.clock.Now()})
	if err != nil {
		t.Fatal(err)
	}
	for name, d := range map[string]*libposta.TransferDescriptor{"nil": nil, "tampered": tampered, "wrong destination": wrongDest, "stranger": stranger} {
		if _, err := h.svc.PullEnvelope(ctx, d, rangeFetch(raw, &reads), 0); err == nil {
			t.Errorf("%s descriptor accepted", name)
		}
	}
	// A descriptor that expires during the transfer is refused before admission.
	d, raw = describe("slow")
	if _, err := h.svc.PullEnvelope(ctx, d, func(c context.Context, off int64, n int) ([]byte, bool, int64, error) {
		h.clock.Advance(5 * time.Hour)
		return rangeFetch(raw, new(int))(c, off, n)
	}, 0); !errors.Is(err, libposta.ErrExpired) {
		t.Fatalf("expired mid-transfer err = %v", err)
	}
	if reads != 0 || inboxLen() != 2 {
		t.Fatalf("reads=%d inbox=%d, want 0 and 2", reads, inboxLen())
	}
}

func TestPortusPullFromContactOutbox(t *testing.T) {
	ctx := context.Background()
	p := newPair(t, nil)
	item := p.enqueue(t, RoutePortus, "pull-me")
	private := p.enqueue(t, RouteOfflineFile, "not-for-pull")
	cancelled := p.enqueue(t, RoutePortus, "cancelled")
	if _, err := p.alice.svc.CancelOutbox(ctx, cancelled.OutboxID, cancelled.Revision); err != nil {
		t.Fatal(err)
	}

	remote := &fakeRemote{handlers: map[string]func(remoteCommand, io.Reader, io.Writer) error{
		"alice-ssh": func(_ remoteCommand, in io.Reader, out io.Writer) error {
			return p.alice.svc.ServeOutboxExchange(ctx, "bob", in, out)
		},
	}}
	c, err := newCourier(p.bob.svc, remote, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{private.EnvelopeID, cancelled.EnvelopeID} {
		if _, err := c.exchange(ctx, "alice-ssh", exchangeRequest{Op: opRead, EnvelopeID: id, Length: 10}); !errors.Is(err, ErrRefused) {
			t.Fatalf("read of unavailable item err = %v", err)
		}
	}
	// Another authenticated peer cannot see Bob's mail.
	var out bytes.Buffer
	req, _ := json.Marshal(exchangeRequest{Schema: exchangeSchema, Op: opRead, EnvelopeID: item.EnvelopeID, Length: 10})
	if err := p.alice.svc.ServeOutboxExchange(ctx, "carol", bytes.NewReader(req), &out); err != nil || !strings.Contains(out.String(), `"ok":false`) {
		t.Fatalf("other peer read: %s err=%v", out.String(), err)
	}

	rep, err := c.PullFromContact(ctx, "alice")
	if err != nil || rep != (PullReport{Admitted: 1, Acked: 1}) {
		t.Fatalf("pull: %+v err=%v", rep, err)
	}
	if got, _ := p.alice.svc.GetOutboxItem(ctx, item.OutboxID); got.State != policy.OutboxDeposited {
		t.Fatalf("sender state = %s", got.State)
	}
	if rep, err := c.PullFromContact(ctx, "alice"); err != nil || rep != (PullReport{}) {
		t.Fatalf("second pull: %+v err=%v", rep, err)
	}
}

func TestDropHostWithNonOverlappingEndpoints(t *testing.T) {
	ctx := context.Background()
	host, err := libposta.GenerateIdentity("drop-host")
	if err != nil {
		t.Fatal(err)
	}
	p := newPair(t, map[string]libposta.PublicIdentity{"bob-drop": host.Public})
	cfg := DropSpoolConfig{
		Dir: filepath.Join(t.TempDir(), "drop"), Signer: host, Clock: p.bob.clock.Now,
		Recipients: []libposta.PublicIdentity{p.bob.bob.Public, p.bob.carol.Public},
		Senders:    []libposta.PublicIdentity{p.bob.alice.Public}, PairCap: 2,
	}
	serve := func(peer string) func(remoteCommand, io.Reader, io.Writer) error {
		return func(cmd remoteCommand, in io.Reader, out io.Writer) error {
			if cmd != remoteExchange {
				return errors.New("wrong command")
			}
			d, err := OpenDropSpool(cfg) // One process per connection.
			if err != nil {
				return err
			}
			return d.ServeExchange(ctx, peer, in, out)
		}
	}
	p.remote.handlers["bob-drop"] = serve("alice")

	// Alice stages while Bob is stopped, and loses the first acknowledgment.
	if err := p.bob.svc.Close(); err != nil {
		t.Fatal(err)
	}
	item := p.enqueue(t, RouteDropHost, "drop-1")
	p.remote.dropAck = true
	if got, err := p.courier.Deliver(ctx, item.OutboxID); err != nil || got.State != policy.OutboxDeliveryUncertain {
		t.Fatalf("lost stage ack: %+v err=%v", got, err)
	}
	p.remote.dropAck = false
	p.alice.clock.Advance(2 * time.Minute)
	got, err := p.courier.Deliver(ctx, item.OutboxID)
	if err != nil || got.State != policy.OutboxStagedDrop || got.ReceiptStage != libposta.DepositStageStagedDropHost {
		t.Fatalf("staged: %+v err=%v", got, err)
	}
	// Staged is not deposited: polling before collection changes nothing.
	p.alice.clock.Advance(5 * time.Minute)
	if got, err := p.courier.Deliver(ctx, item.OutboxID); err != nil || got.State != policy.OutboxStagedDrop {
		t.Fatalf("poll before collection: %+v err=%v", got, err)
	}

	// The spool is bounded per sender and recipient.
	p.enqueueAndDeliver(t, "drop-2", nil)
	p.enqueueAndDeliver(t, "drop-3", ErrRefused)

	// Bob starts later. Carol, another valid recipient, sees none of his mail.
	p.bob.reopen(true)
	bobRemote := &fakeRemote{handlers: map[string]func(remoteCommand, io.Reader, io.Writer) error{"bob-drop": serve("carol")}}
	c, err := newCourier(p.bob.svc, bobRemote, map[string]libposta.PublicIdentity{"bob-drop": host.Public})
	if err != nil {
		t.Fatal(err)
	}
	if rep, err := c.PullFromDropHost(ctx, "bob-drop"); err != nil || rep != (PullReport{}) {
		t.Fatalf("carol's connection listed bob's mail: %+v err=%v", rep, err)
	}
	bobRemote.handlers["bob-drop"] = serve("bob")

	// With the key locked Bob stores mail but cannot acknowledge, so it stays staged.
	p.bob.bobKeys.SetLocked(true)
	if rep, err := c.PullFromDropHost(ctx, "bob-drop"); err != nil || rep != (PullReport{Admitted: 2}) {
		t.Fatalf("locked pull: %+v err=%v", rep, err)
	}
	p.bob.bobKeys.SetLocked(false)
	if rep, err := c.PullFromDropHost(ctx, "bob-drop"); err != nil || rep != (PullReport{Duplicates: 2, Acked: 2}) {
		t.Fatalf("pull after unlock: %+v err=%v", rep, err)
	}
	if n := len(p.inbox(t)); n != 2 {
		t.Fatalf("inbox = %d, want 2", n)
	}

	// Alice collects Bob's own receipt.
	p.alice.clock.Advance(15 * time.Minute)
	got, err = p.courier.Deliver(ctx, item.OutboxID)
	if err != nil || got.State != policy.OutboxDeposited || got.ReceiptStage != libposta.DepositStageDepositedRecipient {
		t.Fatalf("after collection: %+v err=%v", got, err)
	}

	// A drop spool must not share the managed inbox directory.
	bad := cfg
	bad.Dir = p.bob.spoolDir
	if _, err := OpenDropSpool(bad); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("shared spool err = %v", err)
	}
}

func (p *pair) enqueueAndDeliver(t *testing.T, ref string, want error) {
	t.Helper()
	item := p.enqueue(t, RouteDropHost, ref)
	if _, err := p.courier.Deliver(context.Background(), item.OutboxID); !errors.Is(err, want) {
		t.Fatalf("%s: err = %v, want %v", ref, err, want)
	}
}

func TestOfflineFileRoundTrip(t *testing.T) {
	ctx := context.Background()
	p := newPair(t, nil)
	dir := t.TempDir()
	item := p.enqueue(t, RouteOfflineFile, "offline")
	envPath, rcptPath := filepath.Join(dir, "e.json"), filepath.Join(dir, "r.json")

	// A failed export leaves the item queued for another try.
	if _, err := p.alice.svc.ExportOutboxFile(ctx, item.OutboxID, filepath.Join(dir, "missing", "e.json")); err == nil {
		t.Fatal("export to a missing directory succeeded")
	}
	if got, _ := p.alice.svc.GetOutboxItem(ctx, item.OutboxID); got.State != policy.OutboxQueued {
		t.Fatalf("after failed export: %s", got.State)
	}
	got, err := p.alice.svc.ExportOutboxFile(ctx, item.OutboxID, envPath)
	if err != nil || got.State != policy.OutboxDeliveryUncertain {
		t.Fatalf("export: %+v err=%v", got, err)
	}
	if _, err := p.alice.svc.ExportOutboxFile(ctx, item.OutboxID, envPath); !errors.Is(err, libposta.ErrAlreadyExists) {
		t.Fatalf("export over an existing file err = %v", err)
	}
	if raw, _ := os.ReadFile(envPath); libposta.BytesSHA256(raw) != item.FileSHA256 {
		t.Fatal("exported bytes differ from the sealed bytes")
	}

	// Import runs the same admission checks as every other transport.
	link := filepath.Join(dir, "link.json")
	if err := os.Symlink(envPath, link); err != nil {
		t.Fatal(err)
	}
	if _, err := p.bob.svc.ImportEnvelopeFile(ctx, link); !errors.Is(err, ErrInsecurePath) {
		t.Fatalf("symlink import err = %v", err)
	}
	if _, err := p.alice.svc.ImportEnvelopeFile(ctx, envPath); !errors.Is(err, libposta.ErrWrongRecipient) {
		t.Fatalf("import by the wrong recipient err = %v", err)
	}
	if res, err := p.bob.svc.ImportEnvelopeFile(ctx, envPath); err != nil || !res.Admitted {
		t.Fatalf("import: %+v err=%v", res, err)
	}
	if err := p.bob.svc.ExportReceiptFile(ctx, item.EnvelopeID, rcptPath); err != nil {
		t.Fatal(err)
	}
	if got, err := p.alice.svc.ImportReceiptFile(ctx, rcptPath); err != nil || got.State != policy.OutboxDeposited {
		t.Fatalf("receipt import: %+v err=%v", got, err)
	}
}

type forumFixture struct {
	priv  ed25519.PrivateKey
	trust forum.TrustConfig
	now   time.Time
}

func newForumFixture(now time.Time) forumFixture {
	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{7}, 32))
	return forumFixture{priv: priv, now: now, trust: forum.TrustConfig{Schema: forum.TrustSchemaV1, Issuers: []forum.TrustedIssuer{
		{IssuerID: "issuer", PublicKey: forum.EncodePublicKey(priv.Public().(ed25519.PublicKey))},
	}}}
}

func (f forumFixture) dir(t *testing.T, rev, cost uint64, av forum.Availability) forum.DirectoryDocument {
	t.Helper()
	l := forum.ServiceListing{
		Schema: forum.ListingSchemaV1, PeerID: "alice-peer", IssuerID: "issuer", Revision: rev,
		IssuedAt: f.now.Add(-time.Hour), ExpiresAt: f.now.Add(48 * time.Hour), Capabilities: []string{"build"},
		CostUnits: cost, CostUnit: "credit", Availability: av,
	}
	if av != forum.AvailabilityOffline {
		l.AvailableSlots = 1
	}
	s, err := forum.SignListing(l, f.priv)
	if err != nil {
		t.Fatal(err)
	}
	return forum.DirectoryDocument{Schema: forum.DirectorySchemaV1, Listings: []forum.SignedListing{s}}
}

func TestOfflineInviteesToExplicitLiveCall(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, true)
	number := strings.Repeat("7", 128)
	rec, err := h.svc.GetContact(ctx, "alice")
	if err != nil {
		t.Fatal(err)
	}
	rec.ForumListingID, rec.ComlinkPeerID = "alice-peer", number
	if _, err := h.svc.UpsertContact(ctx, rec); err != nil {
		t.Fatal(err)
	}
	f := newForumFixture(h.clock.Now())
	query := forum.Query{Capabilities: []string{"build"}}

	// The offline peer is selectable, and still is after a restart with the
	// watermark persisted. An older revision is not.
	for run := range 2 {
		got, _, err := h.svc.SelectOfflineInvitees(ctx, f.trust, f.dir(t, 5, 1, forum.AvailabilityOffline), query)
		if err != nil || len(got) != 1 || got[0].ContactID != "alice" || got[0].Label != discovery.LabelEligibleForInvitation {
			t.Fatalf("run %d: %+v err=%v", run, got, err)
		}
		h.reopen(true)
	}
	if got, _, err := h.svc.SelectOfflineInvitees(ctx, f.trust, f.dir(t, 4, 1, forum.AvailabilityOffline), query); err != nil || len(got) != 0 {
		t.Fatalf("rollback: %+v err=%v", got, err)
	}
	if rec, _ = h.svc.GetContact(ctx, "alice"); rec.ForumRevision != 5 {
		t.Fatalf("watermark = %d", rec.ForumRevision)
	}

	env, _ := h.admitAndOpen(sampleReproduceInvitation(t, "live", "SECRET-SUMMARY"), 6*time.Hour)
	dec, err := h.decide(env.EnvelopeID, policy.DecisionAcceptedLive, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	input := func(d forum.DirectoryDocument, num string) []byte {
		raw, err := json.Marshal(discovery.Input{
			Trust: f.trust, Directory: d, Query: query, AllowedPeers: []string{"alice-peer"},
			Availability: map[string]bool{"alice-peer": true}, PeerNumbers: map[string]string{"alice-peer": num},
		})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	online := f.dir(t, 6, 1, forum.AvailabilityAvailable)
	consentAsked := 0
	base := LiveCallRequest{
		OperationID: dec.Operation.OperationID, PolicyRevision: "pol-1", InputDigestsHash: dec.Operation.InputDigestsHash,
		ActorIsHuman: true, ForumInput: input(online, number),
		Live:    func(context.Context) (map[string]bool, error) { return map[string]bool{number: true}, nil },
		Consent: func(_ context.Context, n, _ string) (bool, error) { consentAsked++; return n == number, nil },
	}
	for name, tc := range map[string]struct {
		edit func(*LiveCallRequest)
		want error
	}{
		"not human":        {func(r *LiveCallRequest) { r.ActorIsHuman = false }, ErrHumanActorRequired},
		"no policy":        {func(r *LiveCallRequest) { r.PolicyRevision = "" }, ErrInvalidConfig},
		"changed inputs":   {func(r *LiveCallRequest) { r.InputDigestsHash = "other" }, ErrConflict},
		"not live":         {func(r *LiveCallRequest) { r.Live = func(context.Context) (map[string]bool, error) { return nil, nil } }, ErrPeerUnavailable},
		"listing offline":  {func(r *LiveCallRequest) { r.ForumInput = input(f.dir(t, 6, 1, forum.AvailabilityOffline), number) }, ErrPeerUnavailable},
		"listing rollback": {func(r *LiveCallRequest) { r.ForumInput = input(f.dir(t, 4, 1, forum.AvailabilityAvailable), number) }, ErrPeerUnavailable},
		"listing changed":  {func(r *LiveCallRequest) { r.ForumInput = input(f.dir(t, 5, 9, forum.AvailabilityAvailable), number) }, ErrConflict},
		"other number":     {func(r *LiveCallRequest) { r.ForumInput = input(online, strings.Repeat("8", 128)) }, ErrConflict},
		"no forum input":   {func(r *LiveCallRequest) { r.ForumInput = nil }, ErrOperatorAction},
		"no consent": {func(r *LiveCallRequest) {
			r.Consent = func(context.Context, string, string) (bool, error) { return false, nil }
		}, ErrConsentRequired},
		"revoked during consent": {func(r *LiveCallRequest) {
			r.Consent = func(context.Context, string, string) (bool, error) {
				rec.Approved, rec.Status = false, ContactStatusDisabled
				_, err := h.svc.UpsertContact(ctx, rec)
				return true, err
			}
		}, ErrTrustBlocked},
	} {
		req := base
		tc.edit(&req)
		if _, err := h.svc.BeginLiveCall(ctx, req); !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", name, err, tc.want)
		}
		rec.Approved, rec.Status = true, ContactStatusApproved
		if _, err := h.svc.UpsertContact(ctx, rec); err != nil {
			t.Fatal(err)
		}
		if op, _ := h.svc.GetContinuation(ctx, base.OperationID); op.State != "pending" {
			t.Fatalf("%s: failed check changed state to %s", name, op.State)
		}
	}
	if consentAsked != 0 {
		t.Fatalf("consent was requested %d times before local checks passed", consentAsked)
	}

	ticket, err := h.svc.BeginLiveCall(ctx, base)
	if err != nil || ticket.ComlinkNumber != number || ticket.ExpiresAt.Sub(h.clock.Now()) > liveCallWindow {
		t.Fatalf("ticket: %+v err=%v", ticket, err)
	}
	if raw, _ := json.Marshal(ticket); bytes.Contains(raw, []byte("SECRET")) || bytes.Contains(raw, []byte("live\"")) {
		t.Fatalf("ticket carries invitation text: %s", raw)
	}
	h.reopen(true)
	if _, err := h.svc.BeginLiveCall(ctx, base); !errors.Is(err, ErrConflict) {
		t.Fatalf("second ticket err = %v, want ErrConflict", err)
	}
}

func TestSSHClientArgumentsAreFixed(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "args")
	fake := filepath.Join(dir, "ssh")
	if err := os.WriteFile(fake, []byte("#!/bin/sh\nprintf '%s\\n' \"$@\" > '"+log+"'\ncat\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	c := &SSHClient{Binary: fake}
	out, err := c.Run(context.Background(), "bob-ssh", remoteReceive, []byte("$(touch pwned)"), 100)
	if err != nil || string(out) != "$(touch pwned)" {
		t.Fatalf("run: %q err=%v", out, err)
	}
	raw, _ := os.ReadFile(log)
	args := strings.Split(strings.TrimSpace(string(raw)), "\n")
	for _, want := range []string{"-oBatchMode=yes", "-oControlMaster=no", "-oStrictHostKeyChecking=yes", "-oForwardAgent=no", "-oClearAllForwardings=yes", "-oNumberOfPasswordPrompts=0", "-oPubkeyAuthentication=no"} {
		if !slices.Contains(args, want) {
			t.Errorf("missing %s", want)
		}
	}
	if tail := args[len(args)-3:]; !slices.Equal(tail, []string{"--", "bob-ssh", string(remoteReceive)}) {
		t.Errorf("argument tail = %q", tail)
	}
	for _, alias := range []string{"", "-oProxyCommand=x", "a b", "a;b", "user@host", "$(x)", "a/b"} {
		if _, err := c.Run(context.Background(), alias, remoteReceive, nil, 10); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("alias %q err = %v", alias, err)
		}
	}
	if _, err := c.Run(context.Background(), "bob-ssh", remoteReceive, bytes.Repeat([]byte("x"), 200), 100); err == nil {
		t.Error("oversized response accepted")
	}
	if _, err := (&SSHClient{Binary: "ssh"}).Run(context.Background(), "bob-ssh", remoteReceive, nil, 10); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("relative binary err = %v", err)
	}
}

// TestHelperReceive is the far side of the sshd test, run by a forced command.
func TestHelperReceive(t *testing.T) {
	root := os.Getenv("POSTA_TEST_RECEIVE_ROOT")
	if root == "" {
		t.Skip("helper process only")
	}
	bob, err := libposta.LoadPrivateIdentity(filepath.Join(root, "bob.key"))
	if err != nil {
		os.Exit(3)
	}
	svc, err := OpenService(Config{
		Enabled: true, SpoolDir: filepath.Join(root, "spool"),
		CheckpointPath:        filepath.Join(root, "checkpoints", "keyring.checkpoint.json"),
		ServiceCheckpointPath: filepath.Join(root, "checkpoints", "service.checkpoint.json"),
		LocalIdentityPub:      bob.Public, Keys: NewStaticKeyProvider(bob),
	})
	if err != nil {
		os.Exit(4)
	}
	err = svc.ServeReceive(context.Background(), os.Stdin, os.Stdout)
	_ = svc.Close()
	if err != nil {
		os.Exit(5)
	}
	os.Exit(0)
}

// TestDirectPushThroughRealSSHD uses OpenSSH on a loopback port with generated
// keys and its own configuration. It never reads or writes ~/.ssh.
func TestDirectPushThroughRealSSHD(t *testing.T) {
	const sshd, sshBin, keygen = "/usr/sbin/sshd", "/usr/bin/ssh", "/usr/bin/ssh-keygen"
	for _, bin := range []string{sshd, sshBin, keygen} {
		if _, err := os.Stat(bin); err != nil {
			t.Skipf("OpenSSH fixture unavailable: %v", err)
		}
	}
	me, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	p := newPair(t, nil)
	now := time.Now().UTC().Truncate(time.Second)
	p.bob.clock.Set(now) // The helper process uses the real clock.
	for _, h := range []*testHarness{p.bob, p.alice} {
		for _, id := range []string{"alice", "bob"} {
			if _, err := h.svc.RefreshContactTrust(ctx, id, keyring.TrustRefresh{Source: "test", OperatorID: "op"}); err != nil {
				t.Skipf("system clock is behind the fixture clock: %v", err)
			}
		}
	}
	if err := libposta.SavePrivateIdentity(filepath.Join(p.bob.root, "bob.key"), p.bob.bob, false); err != nil {
		t.Fatal(err)
	}
	if err := p.bob.svc.Close(); err != nil { // Bob's daemon is stopped.
		t.Fatal(err)
	}

	dir, err := os.MkdirTemp("/tmp", "posta-ssh-") // Short path for the control socket.
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := func(n string) string { return filepath.Join(dir, n) }
	write := func(n, body string) {
		t.Helper()
		if err := os.WriteFile(path(n), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range []string{"host", "other", "client"} {
		if out, err := exec.Command(keygen, "-q", "-t", "ed25519", "-N", "", "-f", path(k)).CombinedOutput(); err != nil {
			t.Fatalf("ssh-keygen: %v %s", err, out)
		}
	}
	pub := func(n string) string {
		raw, err := os.ReadFile(path(n + ".pub"))
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(string(raw))
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	write("authorized_keys", fmt.Sprintf("restrict,command=\"POSTA_TEST_RECEIVE_ROOT='%s' exec '%s' -test.run='^TestHelperReceive$'\" %s\n", p.bob.root, os.Args[0], pub("client")))
	write("sshd_config", fmt.Sprintf("ListenAddress 127.0.0.1\nPort %d\nHostKey %s\nAuthorizedKeysFile %s\nPidFile none\nUsePAM no\nPasswordAuthentication no\nKbdInteractiveAuthentication no\nStrictModes no\n", port, path("host"), path("authorized_keys")))
	write("known_hosts", fmt.Sprintf("bob-ssh %s\n", pub("host")))
	config := func(extra string) string {
		return fmt.Sprintf("Host bob-ssh\n  HostName 127.0.0.1\n  Port %d\n  User %s\n  HostKeyAlias bob-ssh\n  IdentityFile %s\n  IdentitiesOnly yes\n  IdentityAgent none\n  UserKnownHostsFile %s\n  GlobalKnownHostsFile /dev/null\n%s", port, me.Username, path("client"), path("known_hosts"), extra)
	}
	write("config", config("  ControlPath "+path("ctl")+"\n"))

	server := exec.Command(sshd, "-D", "-e", "-f", path("sshd_config"))
	var serverLog bytes.Buffer
	server.Stderr = &serverLog
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Process.Kill(); _ = server.Wait() })
	for i := 0; ; i++ {
		if conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), time.Second); err == nil {
			_ = conn.Close()
			break
		}
		if i == 50 {
			t.Fatal("loopback sshd did not start")
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Default: without an open shared connection nothing is attempted.
	client := &SSHClient{Binary: sshBin, ConfigFile: path("config")}
	if p.courier, err = NewCourier(p.alice.svc, client, nil); err != nil {
		t.Fatal(err)
	}
	item := p.enqueue(t, RouteDirectSSH, "real-ssh")
	if got, err := p.courier.Deliver(ctx, item.OutboxID); !errors.Is(err, ErrOperatorAction) || got.State != policy.OutboxQueued {
		t.Fatalf("no shared connection: %+v err=%v", got, err)
	}

	// The operator opens one; the push then reuses it.
	if out, err := exec.Command(sshBin, "-F", path("config"), "-oBatchMode=yes", "-oControlMaster=yes", "-fN", "bob-ssh").CombinedOutput(); err != nil {
		t.Fatalf("open shared connection: %v %s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command(sshBin, "-F", path("config"), "-O", "exit", "bob-ssh").Run() })
	got, err := p.courier.Deliver(ctx, item.OutboxID)
	if err != nil || got.State != policy.OutboxDeposited {
		t.Fatalf("push over sshd: %+v err=%v", got, err)
	}

	// A host that presents an unexpected key receives nothing.
	write("known_hosts", fmt.Sprintf("bob-ssh %s\n", pub("other")))
	write("config2", config("  ControlPath none\n"))
	p.courier.remote = &SSHClient{Binary: sshBin, ConfigFile: path("config2"), AllowNewConnection: true}
	spoofed := p.enqueue(t, RouteDirectSSH, "wrong-host-key")
	if got, err := p.courier.Deliver(ctx, spoofed.OutboxID); err != nil || got.State != policy.OutboxDeliveryUncertain {
		t.Fatalf("wrong host key: %+v err=%v", got, err)
	}
	p.bob.reopen(true)
	if items := p.inbox(t); len(items) != 1 || items[0].EnvelopeID != item.EnvelopeID {
		t.Fatalf("bob's inbox after restart = %d items", len(items))
	}
}

// The receive helper runs in its own process while the daemon may be running, so
// the two share only the database and the spool, not the service mutex.
func TestReceiveHelperBesideRunningDaemon(t *testing.T) {
	ctx := context.Background()
	daemon := newTestHarness(t, true)
	helper := *daemon
	helper.svc = nil
	helper.reopen(true)

	const envelopes = 8
	type result struct {
		id  string
		dup bool
		err error
	}
	results := make(chan result, 2*envelopes)
	for i := range envelopes {
		env, raw := sealInvitation(t, daemon.alice, daemon.bob.Public, sampleReproduceInvitation(t, fmt.Sprintf("both-%d", i), "x"), daemon.clock.Now(), time.Hour)
		for _, svc := range []*Service{daemon.svc, helper.svc} {
			go func() {
				res, err := svc.ReceiveSealed(ctx, raw, RouteDirectSSH)
				if err == nil && res.Receipt == nil {
					err = errors.New("no receipt")
				}
				results <- result{env.EnvelopeID, res.IdempotentDuplicate, err}
			}()
		}
	}
	fresh := map[string]int{}
	for range 2 * envelopes {
		r := <-results
		if r.err != nil {
			t.Fatalf("receive: %v", r.err)
		}
		if !r.dup {
			fresh[r.id]++
		}
	}
	for id, n := range fresh {
		if n != 1 {
			t.Errorf("%s was newly admitted %d times", id, n)
		}
	}
	if len(fresh) != envelopes {
		t.Errorf("admitted %d envelopes, want %d", len(fresh), envelopes)
	}
	daemon.reopen(true)
	if st, err := daemon.svc.Status(ctx); err != nil || st.ReviewOnlyMode {
		t.Fatalf("concurrent writers looked like a restored backup: %+v err=%v", st, err)
	}
}
