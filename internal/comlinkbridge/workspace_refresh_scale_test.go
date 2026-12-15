package comlinkbridge

import (
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"
)

// Compare the single-repository compatibility path to the periodic broadcast
// on the same warm circuits. Count only serialized payloads at the handset.
func TestWorkspaceRefreshTraffic(t *testing.T) {
	if testing.Short() {
		t.Skip("explicit 64-peer traffic measurement")
	}
	isolateComlinkEnv(t)
	const peersN, reposN = 64, 32
	self := syntheticPeerNumber(555)
	peers := make([]string, peersN)
	for i := range peers {
		peers[i] = syntheticPeerNumber(201 + i)
	}
	client, srv := startFakeHandsetWithOpts(t, self, nil, ClientOptions{})
	fed := newTestFedBridge(t, client, nil, FederationOptions{SelfNumber: self, WorkspacePeersRaw: strings.Join(peers, ","), HostLabel: "local"})
	for i, peer := range peers {
		seedCircuit(fed, peer, fmt.Sprint("call-", i), ComlinkProtoV2, true, HostCapacity{})
	}
	announces := makeSyntheticRepoAnnounces(self, reposN, time.Now().UTC())
	for i := range announces {
		fp := fmt.Sprintf("%024x", i+1234)
		announces[i].RepoFingerprint = fp
		announces[i].Sessions[0].RepoFingerprint = fp
	}
	must(t, fed.BroadcastWorkspaceDigestsIfChanged(t.Context(), announces))
	if len(takeCapturedWorkspaceFrames(t, srv)) != peersN*reposN {
		t.Fatal("incomplete first announcements")
	}

	for _, ann := range announces {
		must(t, fed.BroadcastWorkspaceDigestIfChanged(t.Context(), ann))
	}
	single := takeCapturedWorkspaceFrames(t, srv)
	want := map[string]map[string]string{}
	baselineBytes := 0
	for _, frame := range single {
		if frame.Op.NectereOp != OpWorkspaceDigest || len(frame.Op.WorkspaceDigests) != 1 {
			t.Fatal("expected a single digest")
		}
		if want[frame.Call] == nil {
			want[frame.Call] = map[string]string{}
		}
		maps.Copy(want[frame.Call], frame.Op.WorkspaceDigests)
		baselineBytes += len(frame.Raw)
	}
	must(t, fed.BroadcastWorkspaceDigestsIfChanged(t.Context(), announces))
	grouped := takeCapturedWorkspaceFrames(t, srv)
	groupedBytes := 0
	for _, frame := range grouped {
		if frame.Op.NectereOp != OpWorkspaceDigest || len(frame.Raw) > FrameChunkTriggerBytes ||
			len(frame.Op.WorkspaceDigests) != reposN || !maps.Equal(frame.Op.WorkspaceDigests, want[frame.Call]) {
			t.Fatalf("changed the recipient or digest set on %s", frame.Call)
		}
		delete(want, frame.Call)
		groupedBytes += len(frame.Raw)
	}
	t.Logf("single %d frames %d bytes, grouped %d frames %d bytes", len(single), baselineBytes, len(grouped), groupedBytes)
	if len(single) != peersN*reposN || len(grouped) != peersN || len(want) != 0 || groupedBytes >= baselineBytes {
		t.Fatal("expected smaller payloads and one complete frame per peer")
	}
}
