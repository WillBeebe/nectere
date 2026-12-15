package comlinkbridge

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestSelectHostForProfile_SpreadBatchScalesByCPUCores(t *testing.T) {
	now := time.Date(2026, 12, 15, 16, 0, 0, 0, time.UTC)
	fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(280)})
	specs := []struct {
		idx   int
		label string
		cores int
	}{
		{281, "big-a", 64},
		{282, "big-b", 64},
		{283, "small-a", 24},
		{284, "small-b", 24},
	}
	peers := make(map[string]string, len(specs))
	for _, sp := range specs {
		p := syntheticPeerNumber(sp.idx)
		peers[p] = sp.label
		seedAutoRoutingCircuit(fed, p, "call-het-"+sp.label, HostCapacity{
			HostLabel:            sp.label,
			RoleHint:             "worker",
			HostKinds:            []string{"claude"},
			MaxLocalWorkers:      64,
			FreeSlots:            64,
			CPUCores:             sp.cores,
			CPUIdlePct:           98,
			MemTotalBytes:        118 << 30,
			MemAvailBytes:        96 << 30,
			DiskFreeBytes:        300 << 30,
			SupportsGitRefRemote: true,
			DualLaneReady:        true,
			FamilyQuotaPct:       map[string]int{"google": 95},
			BucketQuotaPct:       map[string]int{"gemini-flash-next": 95},
			RTTMs:                40,
			AcceptsSelf:          true,
			UpdatedAt:            now,
		})
	}

	const total = 801
	counts := make(map[string]int, len(specs))
	for i := 0; i < total; i++ {
		res := fed.SelectHostForProfile(TaskProfile{
			SwarmID:          "swm-het-801",
			TaskKind:         TaskKindLLMWorker,
			PlacementPolicy:  PlacementPolicyMeshOnly,
			RequiredHostKind: "claude",
			ModelFamily:      "google",
			ModelBucket:      "gemini-flash-next",
			SpreadBatch:      true,
			ReserveSlotKey:   fmt.Sprintf("swm-het-801:w-%d", i),
			Now:              now,
		})
		if res.Winner == nil || res.Winner.IsLocal {
			t.Fatalf("iter %d: expected remote winner, got %+v", i, res)
		}
		counts[peers[res.Winner.PeerID]]++
	}
	// Expected proportional share: 64/(64+64+24+24) ≈ 291 each, 24/176 ≈ 109 each.
	for _, lbl := range []string{"big-a", "big-b"} {
		if got := counts[lbl]; got < 270 || got > 310 {
			t.Fatalf("64-core %s got %d/%d, want 270..310 (counts=%v)", lbl, got, total, counts)
		}
	}
	for _, lbl := range []string{"small-a", "small-b"} {
		if got := counts[lbl]; got < 95 || got > 125 {
			t.Fatalf("24-core %s got %d/%d, want 95..125 (counts=%v)", lbl, got, total, counts)
		}
	}
}

func TestWritableGen2WithoutPriorOutRefUsesSingleFlight(t *testing.T) {
	repo := t.TempDir()
	ctx := context.Background()
	run := func(args ...string) string {
		t.Helper()
		out, err := runHardenedGit(ctx, repo, args...)
		if err != nil {
			t.Fatalf("git %v: %v", args, err)
		}
		return strings.TrimSpace(out)
	}
	run("init")
	run("config", "user.email", "t@example.com")
	run("config", "user.name", "t")
	if err := os.WriteFile(filepath.Join(repo, "a.txt"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", "a.txt")
	run("commit", "-m", "init")
	baseSHA := run("rev-parse", "HEAD")

	del := &genSeedDelivery{tips: func() []string { return []string{baseSHA} }}
	ops := &RemoteOperations{delivery: del}
	task := &swarm.TaskRecord{Name: "s203", Generation: 2, ReadOnly: false}
	_, _, _, _, rel, err := ops.prepareTaskForwardCodeSyncWithRelease(ctx, syntheticPeerNumber(9), "swm-g2", "w-1", task, []string{"file://" + repo}, false, true)
	if rel != nil {
		rel(err)
	}
	if err != nil {
		t.Fatalf("prepareTaskForwardCodeSyncWithRelease: %v", err)
	}
	if del.syncCalls != 1 {
		t.Fatalf("syncCalls = %d, want 1 when gen=2 has no prior g1/out ref", del.syncCalls)
	}

	// With a prior clean g1/out ref, gen=2 must bypass single-flight and seed from g1/out.
	run("update-ref", "refs/nectere/swm-g2/s203/g1/out", "HEAD")
	if err := os.WriteFile(filepath.Join(repo, "b.txt"), []byte("seed\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", "b.txt")
	run("commit", "-m", "seed")
	seedSHA := run("rev-parse", "HEAD")
	run("update-ref", "refs/nectere/swm-g2/s203/g1/out", seedSHA)
	run("reset", "--hard", "HEAD~1")

	spec, _, _, _, rel2, err := ops.prepareTaskForwardCodeSyncWithRelease(ctx, syntheticPeerNumber(9), "swm-g2", "w-1", task, []string{"file://" + repo}, false, true)
	if rel2 != nil {
		rel2(err)
	}
	if err != nil {
		t.Fatalf("prepareTaskForwardCodeSyncWithRelease (seeded): %v", err)
	}
	if del.syncCalls != 1 {
		t.Fatalf("syncCalls = %d, want 1 (seeded gen=2 must bypass single-flight)", del.syncCalls)
	}
	if spec == nil || spec.SeedGeneration != 1 || spec.CommitSHA != seedSHA {
		t.Fatalf("expected seed from g1/out (%s), got spec=%+v", seedSHA, spec)
	}
}

type genReceiptSwarms struct {
	*mockFedSwarms
	receiptGen    uint64
	receiptStatus string
}

func (g *genReceiptSwarms) SubmitRemoteWitnessReview(swarmID, memberName, taskName string, dissent bool, assessment string, att *nex.ExecutionAttestation) (*swarm.TaskRecord, error) {
	_, _ = g.mockFedSwarms.SubmitRemoteWitnessReview(swarmID, memberName, taskName, dissent, assessment, att)
	return &swarm.TaskRecord{Name: taskName, Generation: g.receiptGen, Status: g.receiptStatus}, nil
}

type returnRouteSeedDelivery struct {
	*genSeedDelivery
	route operationRoute
}

func (d *returnRouteSeedDelivery) returnRoute(context.Context, string, bool) (operationRoute, *HostCapacity, *bool, error) {
	return d.route, nil, nil, nil
}

func TestSendWitnessReviewCarriesGenerationAndOverflowLogFallsBackToReceipt(t *testing.T) {
	baseDel := &genSeedDelivery{}
	del := &returnRouteSeedDelivery{
		genSeedDelivery: baseDel,
		route:           operationRoute{peerNumber: syntheticPeerNumber(11), protoVersion: ComlinkProtoV2, callID: "call-wr"},
	}
	ops := &RemoteOperations{delivery: del}
	if err := ops.SendWitnessReview(context.Background(), syntheticPeerNumber(11), WitnessReviewRequest{
		SwarmID:    "swm-gen",
		MemberName: "ver-1",
		TaskName:   "s001",
		Generation: 3,
		Assessment: "ok",
	}); err != nil {
		t.Fatalf("SendWitnessReview: %v", err)
	}
	if len(del.delivered) != 1 || del.delivered[0].Generation != 3 {
		t.Fatalf("delivered = %+v, want Generation=3", del.delivered)
	}

	var buf bytes.Buffer
	prevOut := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(prevOut)

	longText := strings.Repeat("verified line ", 400)
	recv := &RemoteOperations{
		swarms: &genReceiptSwarms{mockFedSwarms: &mockFedSwarms{}, receiptGen: 2, receiptStatus: swarm.TaskStatusActive},
	}
	recv.submitWitnessReview("swm-gen", "ver-1", remoteOpMessage{
		MsgID:      "msg-overflow-1",
		TaskName:   "s001",
		Generation: 0, // legacy peer omits generation
		Dissent:    true,
		Assessment: longText,
	})
	if !strings.Contains(buf.String(), "gen=1 ") {
		t.Fatalf("expected fallback gen=1 (auto-reclaimed dissent receipt gen=2) in log, got %q", buf.String())
	}
}
