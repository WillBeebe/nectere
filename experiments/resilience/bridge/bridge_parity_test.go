package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/modeldir"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	testScope      = "org/resilience/memoria"
	testModelID    = "deterministic-memoria-v1"
	testCardDigest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

func testBaseTime() time.Time {
	return time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
}

func testGrant() memread.Grant {
	return memread.Grant{
		Scope:   testScope,
		Version: 1,
		Rooms: []memread.Room{
			{Name: "alpha", IDs: []string{"note-a1", "note-a2"}},
			{Name: "beta", IDs: []string{"note-b1", "note-b2"}},
		},
	}
}

func testCorpus() map[string]string {
	return map[string]string{
		"note-a1": "alpha quorum checkpoint protocol",
		"note-a2": "alpha backup lease fencing",
		"note-b1": "beta replay archive verification",
		"note-b2": "beta model card digest pinning",
	}
}

func testSearch(_ context.Context, req memread.Request) ([]memread.Hit, error) {
	corpus := testCorpus()
	qLower := strings.ToLower(req.Question)
	var hits []memread.Hit
	for _, id := range req.IDs {
		txt, ok := corpus[id]
		if !ok {
			continue
		}
		if strings.Contains(strings.ToLower(txt), qLower) || strings.Contains(qLower, "all") {
			hits = append(hits, memread.Hit{ID: id, Text: txt})
		}
	}
	if len(hits) == 0 && len(req.IDs) > 0 {
		// Deterministic fallback: return first ID in sorted order.
		id := req.IDs[0]
		hits = append(hits, memread.Hit{ID: id, Text: corpus[id]})
	}
	if len(hits) > req.Limit {
		hits = hits[:req.Limit]
	}
	return hits, nil
}

func testDeterministicModel(t *testing.T, clock func() time.Time) *modeldir.DeterministicAdapter {
	t.Helper()
	usage := &modeldir.TokenUsage{InputTokens: 12, OutputTokens: 8, TotalTokens: 20}
	adapter, err := modeldir.NewDeterministicAdapter(modeldir.DeterministicConfig{
		ModelID:    testModelID,
		Provider:   "local-test",
		CardDigest: testCardDigest,
		Clock:      clock,
		FallbackRule: &modeldir.ScriptedRule{
			Name:         "default-assist",
			ModelID:      testModelID,
			ReplyText:    "synthesized-memoria-answer",
			FinishReason: "stop",
			Usage:        usage,
		},
	})
	if err != nil {
		t.Fatalf("NewDeterministicAdapter: %v", err)
	}
	return adapter
}

func mirrorBinding(b fari.ControlBinding) fari.ControlBinding {
	cp := b.Clone()
	cp.Principal, cp.PeerPrincipal = cp.PeerPrincipal, cp.Principal
	return cp
}

func testBinding(now time.Time, sessionID string, gen uint64) fari.ControlBinding {
	return fari.ControlBinding{
		Protocol:      fari.Protocol,
		Principal:     "nectere-host",
		PeerPrincipal: "memoria-peer",
		SessionID:     sessionID,
		Generation:    gen,
		Parent: fari.ParentRef{
			ParentSwarmID:   "swm-test",
			ParentTaskName:  "n06-bridge",
			ParentSessionID: "sess-parent",
		},
		Expiry: now.Add(10 * time.Minute),
		Limits: fari.Limits{
			MaxCalls:      16,
			MaxFrames:     256,
			MaxBytes:      1 << 20,
			MaxTokens:     10000,
			AllowedScopes: []string{testScope},
		},
	}
}

type parityOutcome struct {
	Resp1    RecallResponse
	Resp2    RecallResponse
	DenyErr  error
	FlatErr  error
	AuditCnt int
	Finished bool
}

func runParityWorkload(t *testing.T, run *MemoriaRun, host *Host) parityOutcome {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	rAlpha, err := run.Reader("agent-alpha")
	if err != nil {
		t.Fatalf("Reader(agent-alpha): %v", err)
	}
	rBeta, err := run.Reader("agent-beta")
	if err != nil {
		t.Fatalf("Reader(agent-beta): %v", err)
	}

	resp1, err := rAlpha.Recall(ctx, memread.Query{
		Question: "quorum",
		Rooms:    []string{"alpha"},
		Limit:    4,
	})
	if err != nil {
		t.Fatalf("rAlpha.Recall: %v", err)
	}

	resp2, err := rBeta.Recall(ctx, memread.Query{
		Question: "digest",
		Rooms:    []string{"beta"},
		Limit:    4,
	})
	if err != nil {
		t.Fatalf("rBeta.Recall: %v", err)
	}

	// Out-of-scope room rejection for agent-alpha (only granted "alpha").
	_, denyErr := rAlpha.Recall(ctx, memread.Query{
		Question: "digest",
		Rooms:    []string{"beta"},
		Limit:    2,
	})
	if !errors.Is(denyErr, ErrScopeMismatch) {
		t.Fatalf("expected ErrScopeMismatch for out-of-scope room, got %v", denyErr)
	}

	// Flat:true rejection.
	_, flatErr := rAlpha.Recall(ctx, memread.Query{
		Question: "all",
		Flat:     true,
		Limit:    2,
	})
	if !errors.Is(flatErr, ErrDenied) {
		t.Fatalf("expected ErrDenied for Flat:true, got %v", flatErr)
	}

	if err := run.Finish(ctx); err != nil {
		t.Fatalf("run.Finish: %v", err)
	}

	return parityOutcome{
		Resp1:    resp1,
		Resp2:    resp2,
		DenyErr:  denyErr,
		FlatErr:  flatErr,
		AuditCnt: len(host.AuditEvents()),
		Finished: run.FinishedAcked(),
	}
}

// TestThreeWayParity verifies exact result parity (hits, counts, errors/rejections,
// and receipts/digests) across:
//   - Mode 1: In-process (fari.NewVirtualPair + Host & MemoriaPeer)
//   - Mode 2: 2-local-processes (os.Executable() subprocess + stdin/stdout -> fari.Dial/Answer)
//   - Mode 3: Disconnected-replay (modeldir.ReplayAdapter + signed Archive, zero live peer)
func TestThreeWayParity(t *testing.T) {
	now := testBaseTime()
	clock := func() time.Time { return now }
	pin := ModelPin{ModelID: testModelID, CardDigest: testCardDigest}
	grants := []MemoriaGrant{
		{Agent: "agent-alpha", Rooms: []string{"alpha"}},
		{Agent: "agent-beta", Rooms: []string{"beta"}},
	}

	// --- Mode 1: In-process ---
	epA, epB, err := fari.NewVirtualPair("call-mode1")
	if err != nil {
		t.Fatalf("NewVirtualPair: %v", err)
	}
	defer epA.Close()
	defer epB.Close()

	b1 := testBinding(now, "sess-mode1", 1)
	sessHost1, err := fari.NewSession(epA, fari.RoleInitiator, fari.Config{Binding: b1, Clock: clock})
	if err != nil {
		t.Fatalf("NewSession host: %v", err)
	}
	sessPeer1, err := fari.NewSession(epB, fari.RoleResponder, fari.Config{Binding: mirrorBinding(b1), Clock: clock})
	if err != nil {
		t.Fatalf("NewSession peer: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	bindErrCh := make(chan error, 1)
	go func() {
		bindErrCh <- sessPeer1.AcceptBind(ctx)
	}()
	if err := sessHost1.Bind(ctx); err != nil {
		t.Fatalf("Mode 1 Bind: %v", err)
	}
	if err := <-bindErrCh; err != nil {
		t.Fatalf("Mode 1 AcceptBind: %v", err)
	}

	peer1, err := NewMemoriaPeer(PeerConfig{
		Scope:    testScope,
		Grant:    testGrant(),
		Search:   testSearch,
		Model:    testDeterministicModel(t, clock),
		ModelPin: pin,
	})
	if err != nil {
		t.Fatalf("NewMemoriaPeer: %v", err)
	}
	peerDone1 := make(chan error, 1)
	go func() {
		peerDone1 <- peer1.Serve(ctx, sessPeer1)
	}()

	host1, err := NewHost("host-mode1", clock, nil)
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	run1, err := host1.OpenMemoriaLive(sessHost1, grants, RunConfig{
		Scope:      testScope,
		Binding:    b1,
		ModelPin:   pin,
		GrantRooms: peer1.Rooms(),
	})
	if err != nil {
		t.Fatalf("OpenMemoriaLive Mode 1: %v", err)
	}
	defer run1.Close()

	out1 := runParityWorkload(t, run1, host1)
	if err := <-peerDone1; err != nil {
		t.Fatalf("Mode 1 peer Serve: %v", err)
	}

	// --- Mode 2: 2-local-processes (os.Executable subprocess + fari.Dial / fari.Answer) ---
	b2 := testBinding(now, "sess-mode2", 1)
	b2JSON, err := json.Marshal(mirrorBinding(b2))
	if err != nil {
		t.Fatalf("marshal binding: %v", err)
	}

	exePath, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	cmd := exec.CommandContext(ctx, exePath, "-test.run=^TestBridgeHelperPeerProcess$")
	cmd.Env = append(os.Environ(),
		"BRIDGE_HELPER_PEER=1",
		"BRIDGE_HELPER_NOW="+now.Format(time.RFC3339Nano),
		"BRIDGE_HELPER_BINDING="+string(b2JSON),
	)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("StdinPipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("cmd.Start: %v", err)
	}

	sessHost2, err := fari.Dial(ctx, stdout, stdin, fari.Config{
		Binding:          b2,
		Clock:            clock,
		BootstrapTimeout: 10 * time.Second,
	})
	if err != nil {
		_ = cmd.Process.Kill()
		t.Fatalf("Mode 2 fari.Dial: %v", err)
	}
	defer sessHost2.Close()

	host2, err := NewHost("host-mode2", clock, nil)
	if err != nil {
		t.Fatalf("NewHost Mode 2: %v", err)
	}
	run2, err := host2.OpenMemoriaLive(sessHost2, grants, RunConfig{
		Scope:      testScope,
		Binding:    b2,
		ModelPin:   pin,
		GrantRooms: []string{"alpha", "beta"},
	})
	if err != nil {
		t.Fatalf("OpenMemoriaLive Mode 2: %v", err)
	}
	defer run2.Close()

	out2 := runParityWorkload(t, run2, host2)
	if err := cmd.Wait(); err != nil {
		t.Fatalf("Mode 2 child process exited with error: %v", err)
	}

	// --- Mode 3: Disconnected-replay (modeldir.ReplayAdapter + signed Archive, zero live peer) ---
	archSigner, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("nex.NewIdentity: %v", err)
	}
	archPub, err := archSigner.Public()
	if err != nil {
		t.Fatalf("archSigner.Public: %v", err)
	}
	arch, err := NewArchive(testScope, []string{"alpha", "beta"})
	if err != nil {
		t.Fatalf("NewArchive: %v", err)
	}
	q1 := memread.Query{Question: "quorum", Rooms: []string{"alpha"}, Limit: 4}
	q2 := memread.Query{Question: "digest", Rooms: []string{"beta"}, Limit: 4}
	if err := arch.Record("agent-alpha", q1, out1.Resp1); err != nil {
		t.Fatalf("arch.Record 1: %v", err)
	}
	if err := arch.Record("agent-beta", q2, out1.Resp2); err != nil {
		t.Fatalf("arch.Record 2: %v", err)
	}
	if err := arch.Seal(archSigner); err != nil {
		t.Fatalf("arch.Seal: %v", err)
	}

	// Build modeldir.ReplayAdapter from the recorded attested replies.
	inv1 := BuildModelInvocation(testScope, q1, out1.Resp1.Result.Hits, testModelID)
	rec1, err := modeldir.NewReplayRecord(inv1, *out1.Resp1.ModelReply, testCardDigest)
	if err != nil {
		t.Fatalf("NewReplayRecord 1: %v", err)
	}
	inv2 := BuildModelInvocation(testScope, q2, out1.Resp2.Result.Hits, testModelID)
	rec2, err := modeldir.NewReplayRecord(inv2, *out1.Resp2.ModelReply, testCardDigest)
	if err != nil {
		t.Fatalf("NewReplayRecord 2: %v", err)
	}
	replayAdapter, err := modeldir.NewReplayAdapterWithCardDigest(testCardDigest, rec1, rec2)
	if err != nil {
		t.Fatalf("NewReplayAdapterWithCardDigest: %v", err)
	}

	host3, err := NewHost("host-mode3", clock, nil)
	if err != nil {
		t.Fatalf("NewHost Mode 3: %v", err)
	}
	b3 := testBinding(now, "sess-mode3", 1)
	run3, err := host3.OpenMemoriaReplay(arch, archPub, replayAdapter, grants, RunConfig{
		Scope:    testScope,
		Binding:  b3,
		ModelPin: pin,
	})
	if err != nil {
		t.Fatalf("OpenMemoriaReplay Mode 3: %v", err)
	}
	defer run3.Close()

	out3 := runParityWorkload(t, run3, host3)

	// --- Assert exact 3-way parity ---
	assertParity := func(label string, a, b parityOutcome) {
		t.Helper()
		if !slices.Equal(a.Resp1.Result.Hits, b.Resp1.Result.Hits) {
			t.Fatalf("%s: Resp1 hits mismatch: %+v vs %+v", label, a.Resp1.Result.Hits, b.Resp1.Result.Hits)
		}
		if a.Resp1.Result.Candidates != b.Resp1.Result.Candidates {
			t.Fatalf("%s: Resp1 candidates mismatch: %d vs %d", label, a.Resp1.Result.Candidates, b.Resp1.Result.Candidates)
		}
		if a.Resp1.ReceiptDigest != b.Resp1.ReceiptDigest {
			t.Fatalf("%s: Resp1 receipt mismatch: %s vs %s", label, a.Resp1.ReceiptDigest, b.Resp1.ReceiptDigest)
		}
		if a.Resp1.ModelReply.ReceiptDigest != b.Resp1.ModelReply.ReceiptDigest {
			t.Fatalf("%s: Resp1 model receipt mismatch: %s vs %s", label, a.Resp1.ModelReply.ReceiptDigest, b.Resp1.ModelReply.ReceiptDigest)
		}
		if !slices.Equal(a.Resp2.Result.Hits, b.Resp2.Result.Hits) {
			t.Fatalf("%s: Resp2 hits mismatch: %+v vs %+v", label, a.Resp2.Result.Hits, b.Resp2.Result.Hits)
		}
		if a.Resp2.Result.Candidates != b.Resp2.Result.Candidates {
			t.Fatalf("%s: Resp2 candidates mismatch: %d vs %d", label, a.Resp2.Result.Candidates, b.Resp2.Result.Candidates)
		}
		if a.Resp2.ReceiptDigest != b.Resp2.ReceiptDigest {
			t.Fatalf("%s: Resp2 receipt mismatch: %s vs %s", label, a.Resp2.ReceiptDigest, b.Resp2.ReceiptDigest)
		}
		if a.Resp2.ModelReply.ReceiptDigest != b.Resp2.ModelReply.ReceiptDigest {
			t.Fatalf("%s: Resp2 model receipt mismatch: %s vs %s", label, a.Resp2.ModelReply.ReceiptDigest, b.Resp2.ModelReply.ReceiptDigest)
		}
		if a.AuditCnt != b.AuditCnt {
			t.Fatalf("%s: AuditCnt mismatch: %d vs %d", label, a.AuditCnt, b.AuditCnt)
		}
		if !a.Finished || !b.Finished {
			t.Fatalf("%s: FinishedAcked must be true (%v, %v)", label, a.Finished, b.Finished)
		}
	}

	assertParity("Mode1 vs Mode2", out1, out2)
	assertParity("Mode1 vs Mode3", out1, out3)
}

// TestBridgeHelperPeerProcess is the isolated child-process entrypoint for Mode 2.
func TestBridgeHelperPeerProcess(t *testing.T) {
	if os.Getenv("BRIDGE_HELPER_PEER") != "1" {
		return
	}
	now, err := time.Parse(time.RFC3339Nano, os.Getenv("BRIDGE_HELPER_NOW"))
	if err != nil {
		t.Fatalf("parse BRIDGE_HELPER_NOW: %v", err)
	}
	clock := func() time.Time { return now }

	var binding fari.ControlBinding
	if err := json.Unmarshal([]byte(os.Getenv("BRIDGE_HELPER_BINDING")), &binding); err != nil {
		t.Fatalf("unmarshal binding: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sess, err := fari.Answer(ctx, os.Stdin, os.Stdout, fari.Config{
		Binding:          binding,
		Clock:            clock,
		BootstrapTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("fari.Answer: %v", err)
	}
	defer sess.Close()

	pin := ModelPin{ModelID: testModelID, CardDigest: testCardDigest}
	peer, err := NewMemoriaPeer(PeerConfig{
		Scope:    testScope,
		Grant:    testGrant(),
		Search:   testSearch,
		Model:    testDeterministicModel(t, clock),
		ModelPin: pin,
	})
	if err != nil {
		t.Fatalf("NewMemoriaPeer: %v", err)
	}
	if err := peer.Serve(ctx, sess); err != nil {
		t.Fatalf("peer.Serve: %v", err)
	}
}
