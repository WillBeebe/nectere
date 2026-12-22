package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/portus"
)

type recordedPortusReport struct {
	swarmID string
	member  string
	task    string
	slot    string
	content string
}

type portusRecordingSwarms struct {
	mu      sync.Mutex
	reports []recordedPortusReport
}

func (s *portusRecordingSwarms) SubmitRemoteWorkReport(swarmID, memberName, taskName, content, _, slot string, _ nex.WorkOutcome, _ *nex.ExecutionAttestation) (*swarm.TaskRecord, error) {
	s.mu.Lock()
	s.reports = append(s.reports, recordedPortusReport{
		swarmID: swarmID,
		member:  memberName,
		task:    taskName,
		slot:    slot,
		content: content,
	})
	s.mu.Unlock()
	return &swarm.TaskRecord{Name: taskName}, nil
}

func (s *portusRecordingSwarms) SubmitRemoteWitnessReview(_, _, taskName string, _ bool, _ string, _ *nex.ExecutionAttestation) (*swarm.TaskRecord, error) {
	return &swarm.TaskRecord{Name: taskName}, nil
}

func (s *portusRecordingSwarms) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.reports)
}

func (s *portusRecordingSwarms) snapshot() []recordedPortusReport {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.reports)
}

func portusEvalTempDir(t *testing.T) string {
	t.Helper()
	real, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks(TempDir): %v", err)
	}
	return real
}

func portusASCIIPayload(n int, seed byte) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = 'a' + byte((i+int(seed))%26)
	}
	return string(b)
}

func portusCountOp(r *twoDaemonRouter, op string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, s := range r.aSays {
		if s.Op == op {
			n++
		}
	}
	for _, s := range r.bSays {
		if s.Op == op {
			n++
		}
	}
	return n
}

func setupPortusPair(t *testing.T, ctx context.Context, swarmID string) (*Bridge, *Bridge, *twoDaemonRouter, *portusRecordingSwarms, string, string) {
	t.Helper()
	numA, numB := testPeerNum("7777aaaa", "a"), testPeerNum("8888bbbb", "b")
	brA, _, brB, _, router := setupTwoDaemonPair(t, ctx, numA, numB,
		FederationOptions{},
		FederationOptions{AllowedParentsRaw: numA},
	)
	rec := &portusRecordingSwarms{}
	brA.Federation.operations.swarms = rec
	root := portusEvalTempDir(t)
	must(t, brA.Federation.SetPortusDirs(filepath.Join(root, "a-stage"), filepath.Join(root, "a-recv")))
	must(t, brB.Federation.SetPortusDirs(filepath.Join(root, "b-stage"), filepath.Join(root, "b-recv")))
	mustRegMember(t, brA.Federation, swarmID, "w1", swarm.RoleWorker, "peer-b")
	waitCondition(t, 5*time.Second, "portus pair online verified v2", func() bool {
		ia, okA := brA.Federation.CircuitInfo(numB)
		ib, okB := brB.Federation.CircuitInfo(numA)
		return okA && okB &&
			ia.State == CircuitOnline && ia.HelloVerified && ia.ProtoVersion == ComlinkProtoV2 &&
			ib.State == CircuitOnline && ib.HelloVerified && ib.ProtoVersion == ComlinkProtoV2
	})
	return brA, brB, router, rec, numA, numB
}

func buildSignedTestReport(t *testing.T, id nex.Identity, swarmID, member, task string, gen uint64, slot string, data []byte) (*SignedWorkReportManifest, string) {
	t.Helper()
	sum := sha256.Sum256(data)
	shaHex := hex.EncodeToString(sum[:])
	wr := StageWorkReport{
		Outcome:    nex.WorkCompleted,
		Stage:      "report",
		ReasonHash: nex.Hash("test-summary"),
		Evidence:   []string{shaHex},
		Manifest: &nex.EvidenceManifest{
			MethodHash: nex.Hash(workReportManifestSignDomain),
			Outputs: []nex.NamedArtifact{{
				Name: slot,
				Ref: nex.ArtifactRef{
					Digest:    shaHex,
					Size:      uint64(len(data)),
					MediaType: "application/octet-stream",
				},
			}},
		},
	}
	signed, err := BuildSignedWorkReportManifest(id, swarmID, member, task, gen, slot, wr)
	must(t, err)
	raw, err := json.Marshal(signed)
	must(t, err)
	var rt SignedWorkReportManifest
	must(t, json.Unmarshal(raw, &rt))
	return &rt, shaHex
}

func TestPortusArtifacts_OpsAndThresholdEnv(t *testing.T) {
	isolateComlinkEnv(t)
	for _, op := range []string{OpArtifactRangeReq, OpArtifactRangeResp} {
		check(t, normalizeNectereOp(op) == op, "normalizeNectereOp(%q) = %q", op, normalizeNectereOp(op))
		check(t, IsKnownFederationOp(op), "IsKnownFederationOp(%q) = false", op)
		check(t, isDataLaneOp(op), "isDataLaneOp(%q) = false", op)
		check(t, !isComputeScopedAllowedOp(op), "isComputeScopedAllowedOp(%q) = true", op)
	}
	check(t, slices.Contains(DefaultFederationCapabilities(), ComlinkCapArtifactRange), "DefaultFederationCapabilities missing %s", ComlinkCapArtifactRange)
	check(t, DefaultPortusThresholdBytes == 262144, "DefaultPortusThresholdBytes = %d", DefaultPortusThresholdBytes)
	check(t, PortusThresholdBytesFromEnv() == 262144, "unset threshold = %d", PortusThresholdBytesFromEnv())
	for _, raw := range []string{"0", "-1", "not-a-number", ""} {
		t.Setenv(EnvComlinkPortusThresholdBytes, raw)
		check(t, PortusThresholdBytesFromEnv() == 262144, "threshold(%q) = %d, want 262144", raw, PortusThresholdBytesFromEnv())
	}
	t.Setenv(EnvComlinkPortusThresholdBytes, "4096")
	check(t, PortusThresholdBytesFromEnv() == 4096, "threshold(4096) = %d", PortusThresholdBytesFromEnv())
}

func TestPortusArtifacts_ThresholdRoutingAndEndToEnd(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	brA, brB, router, rec, numA, _ := setupPortusPair(t, ctx, "swm-p7")

	// 1. Payload <= default threshold (256 KiB) keeps existing push path (OpArtifactChunk).
	small100K := portusASCIIPayload(100<<10, 1)
	chunksBefore := portusCountOp(router, OpArtifactChunk)
	reqsBefore := portusCountOp(router, OpArtifactRangeReq)
	must(t, brB.Federation.SendWorkReport(ctx, numA, WorkReportRequest{
		SwarmID: "swm-p7", MemberName: "w1", TaskName: "t_small", Generation: 1,
		Slot: "output", Content: small100K, Summary: "small", Outcome: nex.WorkCompleted,
	}))
	waitCondition(t, 5*time.Second, "small push report received", func() bool { return rec.count() == 1 })
	check(t, rec.snapshot()[0].content == small100K, "small payload mismatch")
	check(t, portusCountOp(router, OpArtifactChunk) > chunksBefore, "expected OpArtifactChunk for 100 KiB push")
	check(t, portusCountOp(router, OpArtifactRangeReq) == reqsBefore, "unexpected OpArtifactRangeReq for 100 KiB payload")

	// 2. Payload == threshold stays on push path.
	brB.Federation.SetPortusThresholdBytes(70 << 10)
	exact70K := portusASCIIPayload(70<<10, 2)
	chunksBefore = portusCountOp(router, OpArtifactChunk)
	reqsBefore = portusCountOp(router, OpArtifactRangeReq)
	must(t, brB.Federation.SendWorkReport(ctx, numA, WorkReportRequest{
		SwarmID: "swm-p7", MemberName: "w1", TaskName: "t_exact", Generation: 1,
		Content: exact70K, Summary: "exact", Outcome: nex.WorkCompleted,
	}))
	waitCondition(t, 5*time.Second, "exact threshold report received", func() bool { return rec.count() == 2 })
	check(t, rec.snapshot()[1].content == exact70K, "exact payload mismatch")
	check(t, portusCountOp(router, OpArtifactChunk) > chunksBefore, "expected push path at exact threshold")
	check(t, portusCountOp(router, OpArtifactRangeReq) == reqsBefore, "unexpected range req at exact threshold")

	// 3. Payload > default threshold (256 KiB + 17) uses Portus range pull.
	brB.Federation.SetPortusThresholdBytes(0) // clear override -> env default 256 KiB
	big := portusASCIIPayload(256<<10+17, 3)
	chunksBefore = portusCountOp(router, OpArtifactChunk)
	reqsBefore = portusCountOp(router, OpArtifactRangeReq)
	must(t, brB.Federation.SendWorkReport(ctx, numA, WorkReportRequest{
		SwarmID: "swm-p7", MemberName: "w1", TaskName: "t_big", Generation: 2,
		Slot: "output", Content: big, Summary: "big", Outcome: nex.WorkCompleted,
	}))
	waitCondition(t, 10*time.Second, "big portus report received", func() bool { return rec.count() == 3 })
	check(t, rec.snapshot()[2].content == big, "big payload mismatch")
	check(t, portusCountOp(router, OpArtifactChunk) == chunksBefore, "unexpected OpArtifactChunk for Portus pull")
	check(t, portusCountOp(router, OpArtifactRangeReq) > reqsBefore, "expected OpArtifactRangeReq for >256 KiB payload")
	check(t, portusCountOp(router, OpArtifactRangeResp) > 0, "expected OpArtifactRangeResp for >256 KiB payload")

	// 4. Custom small threshold via env (below FrameChunkTriggerBytes) still pulls via Portus.
	t.Setenv(EnvComlinkPortusThresholdBytes, "4096")
	med := portusASCIIPayload(8192, 4)
	chunksBefore = portusCountOp(router, OpArtifactChunk)
	reqsBefore = portusCountOp(router, OpArtifactRangeReq)
	must(t, brB.Federation.SendWorkReport(ctx, numA, WorkReportRequest{
		SwarmID: "swm-p7", MemberName: "w1", TaskName: "t_env", Generation: 1,
		Content: med, Summary: "env", Outcome: nex.WorkCompleted,
	}))
	waitCondition(t, 5*time.Second, "env-threshold portus report received", func() bool { return rec.count() == 4 })
	check(t, rec.snapshot()[3].content == med, "env payload mismatch")
	check(t, portusCountOp(router, OpArtifactChunk) == chunksBefore, "unexpected push on env threshold")
	check(t, portusCountOp(router, OpArtifactRangeReq) > reqsBefore, "expected Portus pull on env threshold")

	// 5. Legacy peer lacking ComlinkCapArtifactRange stays on push path.
	brB.Federation.mu.Lock()
	if c := brB.Federation.circuits[numA]; c != nil {
		c.peerCapabilities = slices.DeleteFunc(slices.Clone(c.peerCapabilities), func(s string) bool { return s == ComlinkCapArtifactRange })
		c.capacity.Capabilities = slices.DeleteFunc(slices.Clone(c.capacity.Capabilities), func(s string) bool { return s == ComlinkCapArtifactRange })
	}
	brB.Federation.mu.Unlock()
	t.Setenv(EnvComlinkPortusThresholdBytes, "1024")
	legacy := portusASCIIPayload(70<<10, 5)
	chunksBefore = portusCountOp(router, OpArtifactChunk)
	reqsBefore = portusCountOp(router, OpArtifactRangeReq)
	must(t, brB.Federation.SendWorkReport(ctx, numA, WorkReportRequest{
		SwarmID: "swm-p7", MemberName: "w1", TaskName: "t_legacy", Generation: 1,
		Content: legacy, Summary: "legacy", Outcome: nex.WorkCompleted,
	}))
	waitCondition(t, 5*time.Second, "legacy fallback report received", func() bool { return rec.count() == 5 })
	check(t, rec.snapshot()[4].content == legacy, "legacy payload mismatch")
	check(t, portusCountOp(router, OpArtifactChunk) > chunksBefore, "expected push fallback for legacy peer")
	check(t, portusCountOp(router, OpArtifactRangeReq) == reqsBefore, "unexpected range req for legacy peer")
	_ = brA
}

func TestPortusArtifacts_ResumeAfterInterruptionWithoutRefetch(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	brA, brB, _, _, numA, numB := setupPortusPair(t, ctx, "swm-res")
	payload := make([]byte, 320<<10)
	_, err := rand.Read(payload)
	must(t, err)

	shaHex, size, err := brB.Federation.StageAuthorizedArtifact(numA, "swm-res", "t_res", "output", payload)
	must(t, err)
	check(t, size == int64(len(payload)), "size = %d", size)
	signed, wantSHA := buildSignedTestReport(t, brB.Federation.daemonID, "swm-res", "w1", "t_res", 3, "output", payload)
	check(t, shaHex == wantSHA, "sha mismatch")

	var offMu sync.Mutex
	var offsets []int64
	var failSecondBlock atomic.Bool
	stB := brB.Federation.getOrCreatePortusState()
	stB.mu.Lock()
	stB.onRangeResp = func(req ArtifactRangeRequest, resp *ArtifactRangeResponse) {
		offMu.Lock()
		offsets = append(offsets, req.Offset)
		offMu.Unlock()
		if req.Offset >= 256<<10 && failSecondBlock.CompareAndSwap(true, false) {
			resp.Data = nil
			resp.EOF = false
			resp.Error = "simulated mid-transfer drop"
		}
	}
	stB.mu.Unlock()
	resetOffsets := func() {
		offMu.Lock()
		offsets = nil
		offMu.Unlock()
	}
	getOffsets := func() []int64 {
		offMu.Lock()
		defer offMu.Unlock()
		return slices.Clone(offsets)
	}

	root := portusEvalTempDir(t)

	// 1. Interruption via portus.Options{MaxBytes} resumes without re-fetching earlier bytes.
	dest1 := filepath.Join(root, "out-maxbytes.bin")
	const splitAt = 64 << 10
	_, err = brA.Federation.PullVerifiedArtifact(ctx, numB, "swm-res", "w1", "t_res", 3, "output", signed, dest1, portus.Options{MaxBytes: splitAt})
	check(t, errors.Is(err, portus.ErrInterrupted), "first pull err = %v, want ErrInterrupted", err)
	resetOffsets()
	res1, err := brA.Federation.PullVerifiedArtifact(ctx, numB, "swm-res", "w1", "t_res", 3, "output", signed, dest1, portus.Options{})
	must(t, err)
	check(t, res1.ResumedBytes == splitAt, "ResumedBytes = %d, want %d", res1.ResumedBytes, splitAt)
	for _, off := range getOffsets() {
		check(t, off >= splitAt, "re-fetched offset %d < %d", off, splitAt)
	}
	got1, err := os.ReadFile(dest1)
	must(t, err)
	check(t, bytes.Equal(got1, payload), "resumed payload mismatch")

	// 2. Interruption via mid-stream RPC error in 2nd 256 KiB block resumes without re-fetching first block.
	dest2 := filepath.Join(root, "out-drop.bin")
	failSecondBlock.Store(true)
	_, err = brA.Federation.PullVerifiedArtifact(ctx, numB, "swm-res", "w1", "t_res", 3, "output", signed, dest2, portus.Options{})
	check(t, err != nil && strings.Contains(err.Error(), "simulated mid-transfer drop"), "drop pull err = %v", err)
	resetOffsets()
	res2, err := brA.Federation.PullVerifiedArtifact(ctx, numB, "swm-res", "w1", "t_res", 3, "output", signed, dest2, portus.Options{})
	must(t, err)
	check(t, res2.ResumedBytes == 256<<10, "ResumedBytes after drop = %d, want %d", res2.ResumedBytes, 256<<10)
	for _, off := range getOffsets() {
		check(t, off >= 256<<10, "re-fetched offset %d < 256 KiB after drop", off)
	}
	got2, err := os.ReadFile(dest2)
	must(t, err)
	check(t, bytes.Equal(got2, payload), "drop-resumed payload mismatch")
}

func TestPortusArtifacts_CorruptionUnauthorizedUnsignedAndPreexisting(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	brA, brB, router, rec, numA, numB := setupPortusPair(t, ctx, "swm-sec")
	payload := make([]byte, 64<<10)
	_, err := rand.Read(payload)
	must(t, err)

	shaHex, _, err := brB.Federation.StageAuthorizedArtifact(numA, "swm-sec", "t_ok", "output", payload)
	must(t, err)
	signed, _ := buildSignedTestReport(t, brB.Federation.daemonID, "swm-sec", "w1", "t_ok", 1, "output", payload)
	root := portusEvalTempDir(t)

	// 1. Corrupted byte in transit rejected with portus.ErrIntegrity.
	var corruptOnce atomic.Bool
	corruptOnce.Store(true)
	stB := brB.Federation.getOrCreatePortusState()
	stB.mu.Lock()
	stageDirB := stB.stageDir
	stB.onRangeResp = func(req ArtifactRangeRequest, resp *ArtifactRangeResponse) {
		if req.Offset == 0 && len(resp.Data) > 0 && corruptOnce.CompareAndSwap(true, false) {
			resp.Data = slices.Clone(resp.Data)
			resp.Data[0] ^= 0x55
		}
	}
	stB.mu.Unlock()
	corruptDest := filepath.Join(root, "corrupt.bin")
	_, err = brA.Federation.PullVerifiedArtifact(ctx, numB, "swm-sec", "w1", "t_ok", 1, "output", signed, corruptDest, portus.Options{})
	check(t, errors.Is(err, portus.ErrIntegrity), "corrupt err = %v, want ErrIntegrity", err)
	_, statErr := os.Lstat(corruptDest)
	check(t, errors.Is(statErr, os.ErrNotExist), "corrupt dest unexpectedly created: %v", statErr)

	// 2. Pre-existing destination untouched and returns os.ErrExist without issuing range requests.
	existing := filepath.Join(root, "existing.bin")
	sentinel := []byte("do-not-overwrite-me")
	must(t, os.WriteFile(existing, sentinel, 0o600))
	reqsBefore := portusCountOp(router, OpArtifactRangeReq)
	_, err = brA.Federation.PullVerifiedArtifact(ctx, numB, "swm-sec", "w1", "t_ok", 1, "output", signed, existing, portus.Options{})
	check(t, errors.Is(err, os.ErrExist), "pre-existing err = %v, want os.ErrExist", err)
	check(t, portusCountOp(router, OpArtifactRangeReq) == reqsBefore, "unexpected range req for pre-existing dest")
	after, err := os.ReadFile(existing)
	must(t, err)
	check(t, bytes.Equal(after, sentinel), "pre-existing file modified")

	// 3. Unauthorized digest, wrong scope, traversal paths, and oversized length rejected.
	secret := []byte("top-secret-unstaged")
	secretSum := sha256.Sum256(secret)
	secretSHA := hex.EncodeToString(secretSum[:])
	must(t, os.WriteFile(filepath.Join(stageDirB, secretSHA), secret, 0o600))

	if _, _, _, err := brA.Federation.FetchArtifactRange(ctx, numB, "swm-sec", "t_ok", "output", secretSHA, 0, 64); !errors.Is(err, ErrArtifactUnauthorized) {
		t.Fatalf("unstaged digest err = %v, want ErrArtifactUnauthorized", err)
	}
	if _, _, _, err := brA.Federation.FetchArtifactRange(ctx, numB, "swm-other", "t_ok", "output", shaHex, 0, 64); !errors.Is(err, ErrArtifactUnauthorized) {
		t.Fatalf("wrong swarm err = %v, want ErrArtifactUnauthorized", err)
	}
	if _, _, _, err := brA.Federation.FetchArtifactRange(ctx, numB, "swm-sec", "t_other", "output", shaHex, 0, 64); !errors.Is(err, ErrArtifactUnauthorized) {
		t.Fatalf("wrong task err = %v, want ErrArtifactUnauthorized", err)
	}
	if _, _, _, err := brA.Federation.FetchArtifactRange(ctx, numB, "swm-sec", "t_ok", "alt", shaHex, 0, 64); !errors.Is(err, ErrArtifactUnauthorized) {
		t.Fatalf("wrong slot err = %v, want ErrArtifactUnauthorized", err)
	}

	infoB, _ := brB.Federation.CircuitInfo(numA)
	badReqs := []ArtifactRangeRequest{
		{RequestID: "r1", SwarmID: "../etc", TaskName: "t_ok", Slot: "output", SHA256: shaHex, Offset: 0, Length: 16},
		{RequestID: "r2", SwarmID: "swm-sec", TaskName: "a/b", Slot: "output", SHA256: shaHex, Offset: 0, Length: 16},
		{RequestID: "r3", SwarmID: "swm-sec", TaskName: "t_ok", Slot: "..", SHA256: shaHex, Offset: 0, Length: 16},
		{RequestID: "r4", SwarmID: "swm-sec", TaskName: "t_ok", Slot: "output", SHA256: strings.ToUpper(shaHex), Offset: 0, Length: 16},
		{RequestID: "r5", SwarmID: "swm-sec", TaskName: "t_ok", Slot: "output", SHA256: "../../etc/passwd", Offset: 0, Length: 16},
		{RequestID: "r6", SwarmID: "swm-sec", TaskName: "t_ok", Slot: "output", SHA256: shaHex, Offset: 0, Length: MaxArtifactRangeChunkBytes + 1},
	}
	for _, bad := range badReqs {
		if err := brB.Federation.HandleArtifactRangeReq(ctx, numA, infoB.CallID, remoteOpMessage{
			NectereOp: OpArtifactRangeReq, ArtifactRangeReq: &bad,
		}); err == nil {
			t.Fatalf("HandleArtifactRangeReq accepted invalid req %+v", bad)
		}
	}

	// Wrong peer and compute-scoped peer rejected even for an otherwise valid digest.
	otherPeer := testPeerNum("9999cccc", "c")
	seedCircuit(brB.Federation, otherPeer, "call-other", ComlinkProtoV2, true, HostCapacity{Capabilities: DefaultFederationCapabilities()})
	if err := brB.Federation.HandleArtifactRangeReq(ctx, otherPeer, "call-other", remoteOpMessage{
		NectereOp: OpArtifactRangeReq,
		ArtifactRangeReq: &ArtifactRangeRequest{
			RequestID: "r-other-peer", SwarmID: "swm-sec", TaskName: "t_ok", Slot: "output", SHA256: shaHex, Offset: 0, Length: 16,
		},
	}); !errors.Is(err, ErrArtifactUnauthorized) {
		t.Fatalf("wrong peer err = %v, want ErrArtifactUnauthorized", err)
	}
	brB.Federation.getOrCreateComputeState().mu.Lock()
	brB.Federation.getOrCreateComputeState().peers[otherPeer] = computePeerBinding{}
	brB.Federation.getOrCreateComputeState().mu.Unlock()
	if err := brB.Federation.HandleArtifactRangeReq(ctx, otherPeer, "call-other", remoteOpMessage{
		NectereOp: OpArtifactRangeReq,
		ArtifactRangeReq: &ArtifactRangeRequest{
			RequestID: "r-compute-peer", SwarmID: "swm-sec", TaskName: "t_ok", Slot: "output", SHA256: shaHex, Offset: 0, Length: 16,
		},
	}); !errors.Is(err, ErrArtifactUnauthorized) {
		t.Fatalf("compute-scoped peer err = %v, want ErrArtifactUnauthorized", err)
	}

	// Symlink replacement inside stageDir is rejected via O_NOFOLLOW.
	symTarget := filepath.Join(root, "outside-secret.txt")
	must(t, os.WriteFile(symTarget, []byte("outside-secret-data"), 0o600))
	stagedPath := filepath.Join(stageDirB, shaHex)
	must(t, os.Remove(stagedPath))
	must(t, os.Symlink(symTarget, stagedPath))
	if _, _, _, err := brA.Federation.FetchArtifactRange(ctx, numB, "swm-sec", "t_ok", "output", shaHex, 0, 16); err == nil {
		t.Fatal("FetchArtifactRange unexpectedly followed symlink in stageDir")
	}
	must(t, os.Remove(stagedPath))

	// 4. Unsigned / tampered / wrong-key / mismatched-scope OpWorkReport rejected fail-closed.
	reqsBefore = portusCountOp(router, OpArtifactRangeReq)
	infoA, _ := brA.Federation.CircuitInfo(numB)
	badSig := *signed
	badSig.Signature = slices.Clone(signed.Signature)
	badSig.Signature[0] ^= 0xff

	rogueID, err := nex.NewIdentity()
	must(t, err)
	rogueSigned, _ := buildSignedTestReport(t, rogueID, "swm-sec", "w1", "t_ok", 1, "output", payload)

	badOps := []remoteOpMessage{
		{NectereOp: OpWorkReport, ProtoVersion: ComlinkProtoV2, MsgID: "m1", SwarmID: "swm-sec", MemberName: "w1", TaskName: "t_ok", Generation: 1, ArtifactPull: true, ArtifactSHA256: shaHex},
		{NectereOp: OpWorkReport, ProtoVersion: ComlinkProtoV2, MsgID: "m2", SwarmID: "swm-sec", MemberName: "w1", TaskName: "t_ok", Generation: 1, ArtifactPull: true, SignedWorkReport: &badSig, ArtifactSHA256: shaHex},
		{NectereOp: OpWorkReport, ProtoVersion: ComlinkProtoV2, MsgID: "m3", SwarmID: "swm-sec", MemberName: "w1", TaskName: "t_ok", Generation: 1, ArtifactPull: true, SignedWorkReport: rogueSigned, ArtifactSHA256: shaHex},
		{NectereOp: OpWorkReport, ProtoVersion: ComlinkProtoV2, MsgID: "m4", SwarmID: "swm-sec", MemberName: "w1", TaskName: "t_wrong", Generation: 1, ArtifactPull: true, SignedWorkReport: signed, ArtifactSHA256: shaHex},
		{NectereOp: OpWorkReport, ProtoVersion: ComlinkProtoV2, MsgID: "m5", SwarmID: "swm-sec", MemberName: "w1", TaskName: "t_ok", Generation: 1, ArtifactPull: true, SignedWorkReport: signed, ArtifactSHA256: strings.Repeat("0", 64)},
	}
	for _, op := range badOps {
		brA.Federation.handleWorkReport(ctx, numB, infoA.CallID, op)
	}
	if _, err := brA.Federation.PullVerifiedArtifact(ctx, numB, "swm-sec", "w1", "t_ok", 1, "output", nil, filepath.Join(root, "u1"), portus.Options{}); err == nil {
		t.Fatal("PullVerifiedArtifact accepted nil signed manifest")
	}
	if _, err := brA.Federation.PullVerifiedArtifact(ctx, numB, "swm-sec", "w1", "t_ok", 1, "output", &badSig, filepath.Join(root, "u2"), portus.Options{}); err == nil {
		t.Fatal("PullVerifiedArtifact accepted tampered signature")
	}
	check(t, rec.count() == 0, "expected 0 submitted reports for rejected ops, got %d", rec.count())
	check(t, portusCountOp(router, OpArtifactRangeReq) == reqsBefore, "unexpected range reqs issued for rejected signed manifests")
}
