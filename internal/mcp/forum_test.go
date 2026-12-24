package mcp_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/comlink/forum"
	"github.com/WillBeebe/nectere/v2/internal/discovery"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestFederationForumFilter(t *testing.T) {
	sample, err := forum.BuildSampleDataset(time.Now(), true)
	if err != nil {
		t.Fatal(err)
	}
	alpha, beta, delta := strings.Repeat("a", 128), strings.Repeat("b", 128), strings.Repeat("d", 128)
	in := discovery.Input{Trust: sample.Trust, Directory: sample.Directory, Query: forum.Query{Capabilities: []string{"code.review"}}, AllowedPeers: []string{"peer-alpha", "peer-charlie", "peer-delta"}, Availability: map[string]bool{"peer-alpha": true, "peer-charlie": true, "peer-delta": true}, PeerNumbers: map[string]string{"peer-alpha": alpha, "peer-charlie": beta, "peer-delta": delta}}
	path := filepath.Join(t.TempDir(), "forum.json")
	write := func() {
		t.Helper()
		data, err := json.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write()
	h := newMCPExtHarness(t, true, nil)
	stub := &stubPeerDirectoryDispatcher{status: swarm.FederationStatusSnapshot{Configured: true}, peers: []swarm.FederationPeerInfo{
		{PeerNumber: alpha, Online: true, Eligible: true, FreeSlots: 2},
		{PeerNumber: beta, Online: true, Eligible: true, FreeSlots: 1},
		{PeerNumber: delta, Online: true, Eligible: true, FreeSlots: 0},
	}}
	h.Mgr.SetFederationDispatcher(stub)
	t.Setenv("NECTERE_FORUM_INPUT", path)
	res := h.Exec.Execute(context.Background(), "nex_federation_peers", map[string]any{"forum": true, "limit": 1})
	snap, ok := res.StructuredContent.(swarm.FederationPeersSnapshot)
	if res.IsError || !ok || snap.Count != 1 || snap.EligibleCount != 1 || len(snap.Peers) != 1 || snap.Peers[0].PeerNumber != beta {
		t.Fatalf("filtered snapshot: %+v", res)
	}
	if stub.lastQ.RefreshProfiles || !stub.lastQ.RequireOnline || stub.lastQ.MinFreeSlots < 1 || stub.lastQ.Limit != 256 {
		t.Fatalf("unsafe query: %+v", stub.lastQ)
	}
	if res := h.Exec.Execute(context.Background(), "nex_federation_peers", map[string]any{"forum": true, "refresh_profiles": true}); !res.IsError {
		t.Fatal("refresh accepted")
	}
	in.PeerNumbers["peer-charlie"] = beta[:16]
	write()
	if res := h.Exec.Execute(context.Background(), "nex_federation_peers", map[string]any{"forum": true}); !res.IsError {
		t.Fatal("short mapping accepted")
	}
	t.Setenv("NECTERE_FORUM_INPUT", "")
	if res := h.Exec.Execute(context.Background(), "nex_federation_peers", map[string]any{"forum": true}); !res.IsError {
		t.Fatal("missing config accepted")
	}
	if res := h.Exec.Execute(context.Background(), "nex_federation_peers", map[string]any{}); res.IsError || res.StructuredContent.(swarm.FederationPeersSnapshot).Count != 3 {
		t.Fatal("default behavior changed")
	}
}
