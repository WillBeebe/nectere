package comlinkbridge

import (
	"fmt"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestMultiTreeFederationControlOverBulkPriority(t *testing.T) {
	items := make([]queuedOutbound, 0, 20)
	// Queue 8 bulk artifact chunks first (simulating proof-archive transfer burst),
	// followed by 10 urgent control/workspace frames.
	for i := 0; i < 8; i++ {
		items = append(items, queuedOutbound{MsgID: fmt.Sprintf("chunk-%d", i), Op: OpArtifactChunk, Ephemeral: true})
	}
	for i := 0; i < 10; i++ {
		op := OpWorkspaceLeaseDelta
		if i%2 == 0 {
			op = OpTaskDispatch
		}
		items = append(items, queuedOutbound{MsgID: fmt.Sprintf("ctrl-%d", i), Op: op})
	}
	got := prioritizeOutboundQueue(items)
	if len(got) != len(items) {
		t.Fatalf("expected %d items, got %d", len(items), len(got))
	}
	// First 8 must be control frames, 9th must interleave 1 bulk chunk (anti-starvation deficit).
	for i := 0; i < outboundControlBurstLimit; i++ {
		if got[i].Op == OpArtifactChunk {
			t.Fatalf("index %d: expected control frame to preempt bulk chunk, got %s", i, got[i].MsgID)
		}
	}
	if got[outboundControlBurstLimit].Op != OpArtifactChunk {
		t.Fatalf("index %d: expected anti-starvation bulk chunk, got %s (%s)", outboundControlBurstLimit, got[outboundControlBurstLimit].MsgID, got[outboundControlBurstLimit].Op)
	}
}

func TestMultiTreeFederationAnnounceCap200Swarms(t *testing.T) {
	sessions := make([]swarm.RemoteWorkspaceSession, 0, 200)
	for i := 0; i < 200; i++ {
		paths := make([]string, 0, 8)
		for j := 0; j < 8; j++ {
			paths = append(paths, fmt.Sprintf("internal/pkg_%02d/sub_%02d/file_%d.go", i%20, i/20, j))
		}
		sessions = append(sessions, swarm.RemoteWorkspaceSession{
			SessionID:  fmt.Sprintf("swm-20261208-000000-%08x", i),
			Kind:       "swarm",
			Title:      fmt.Sprintf("Swarm Tree Node %03d", i),
			Branch:     "main",
			WritePaths: paths,
		})
	}
	raw, err := fitWorkspaceAnnounceFrame(swarm.RemoteWorkspaceAnnounce{
		HostLabel:       "workstation-1",
		RepoFingerprint: "79c9b2bdbeab425ae217db91",
		Branch:          "main",
		Sessions:        sessions,
		Timestamp:       time.Now().UTC(),
		TTLSeconds:      90,
	}, FrameChunkTriggerBytes)
	if err != nil {
		t.Fatalf("fitWorkspaceAnnounceFrame: %v", err)
	}
	if len(raw) > FrameChunkTriggerBytes {
		t.Fatalf("announce frame %d bytes exceeds FrameChunkTriggerBytes %d", len(raw), FrameChunkTriggerBytes)
	}
}
