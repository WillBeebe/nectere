package comlinkbridge

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/circuit"
)

// TestWatchSecurityChaos_N06FariCtrl_TransientEnrollmentRetryAndDropRecovery replays
// n06_fari_ctrl at the bridge layer:
//  1. Active Bridge hits MCP wire-level HandsetErrInvalidRequest ("enrollment connection failed")
//     on disconnect, retries automatically with bounded backoff without latching unavailable,
//     and redials federation peers upon recovery.
//  2. RemoteOperations.DispatchRemoteReview retries transient delivery drops for a pinned
//     CodeSync deliverable without dropping bytes or falling back to code-less review.
func TestWatchSecurityChaos_N06FariCtrl_TransientEnrollmentRetryAndDropRecovery(t *testing.T) {
	var logs lockedLogBuffer
	origWriter := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(origWriter) })

	selfNum := testPeerNum("n06chaos", "a")
	peerNum := testPeerNum("n06peer1", "b")

	cl1, srv1 := startRegisteredHandset(t, selfNum, peerContacts("ver-n06", peerNum), ClientOptions{}, 16)
	b := StartWithClientOptions(context.Background(), cl1, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		WorkspacePeersRaw: peerNum,
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})
	defer b.Close()

	var attempts atomic.Int32
	attemptCh := make(chan int32, 8)
	recoveredSrvCh := make(chan *fakeHandsetServer, 1)

	b.SetRestartFunc(func(ctx context.Context) (Carrier, string, int, error) {
		n := attempts.Add(1)
		attemptCh <- n
		if n <= 2 {
			mockCli, _ := startEnrollmentRetryMockClient(t, selfNum, func(_ int32) (bool, map[string]any) {
				return true, map[string]any{
					"code":        HandsetErrInvalidRequest,
					"message":     "enrollment connection failed",
					"retryable":   false,
					"http_status": 422,
					"phase":       "enroll",
				}
			})
			defer mockCli.Close()
			num, mc, err := mockCli.Register(ctx, 16)
			if err != nil {
				return nil, "", 0, fmt.Errorf("comlink handset register: %w", err)
			}
			return mockCli, num, mc, nil
		}
		cl2, srv2 := startRegisteredHandset(t, selfNum, peerContacts("ver-n06", peerNum), ClientOptions{}, 16)
		trySend(recoveredSrvCh, srv2)
		return cl2, selfNum, 16, nil
	}, 10*time.Millisecond, 30*time.Millisecond)

	// Disconnect initial handset pipe.
	srv1.mu.Lock()
	if closer, ok := srv1.w.(io.Closer); ok {
		_ = closer.Close()
	}
	srv1.mu.Unlock()

	for want := int32(1); want <= 3; want++ {
		if got := mustRecv(t, attemptCh, 2*time.Second, fmt.Sprintf("n06 attempt %d", want)); got != want {
			t.Fatalf("attempt = %d, want %d", got, want)
		}
	}
	srv2 := mustRecv(t, recoveredSrvCh, 2*time.Second, "recovered handset server")
	d := mustRecv(t, srv2.dialCh, 2*time.Second, "federation redial after n06 reconnect")
	check(t, d.To == peerNum, "redial target = %s, want %s", d.To, peerNum)

	waitCondition(t, 2*time.Second, "connected status after n06 recovery", func() bool {
		st := b.ReconnectStatus()
		return st.Configured && st.State == "connected" && st.Attempt == 0 && st.LastError == ""
	})
	if strings.Contains(logs.String(), "handset reconnect permanently unavailable") {
		t.Fatalf("transient n06 enrollment invalid_request wrongly latched unavailable: %s", logs.String())
	}

	// Verify dropped remote review delivery recovers cleanly without code-less review leak.
	_, parentRepo, _ := setupRemoteCodingGitRepos(t)
	headSHA := runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD")
	_, gen1SHA := genSeedLandOut(t, parentRepo, "swm-n06-replay", "n06_fari_ctrl", 1, headSHA, map[string]string{"pkg/ctrl.go": "package pkg\n\nconst Ctrl = true\n"})
	mem := &swarm.MemberRecord{Name: "ver-n06", Role: swarm.RoleVerifier, Transport: swarm.TransportComlink, ComlinkPeer: peerNum}
	task := &swarm.TaskRecord{Name: "n06_fari_ctrl", TaskID: "n06_fari_ctrl", Generation: 1, Assignee: "w1", OwnedPaths: []string{"pkg/ctrl.go"}}
	del := &genSeedDelivery{
		peerNum: peerNum,
		syncFn: func(call int, sha string) (CodeSyncSpec, string, func(error), error) {
			if call == 1 {
				return CodeSyncSpec{}, "", nil, errors.New("transient bridge reset during sync")
			}
			return CodeSyncSpec{Mode: CodeSyncModeGitBundle, BaseSHA: headSHA, CommitSHA: sha, TransferID: "xfer-n06"}, "sha256-n06", nil, nil
		},
	}
	ops := &RemoteOperations{delivery: del, maxTransferBytes: 32 << 20, swarms: &genSeedSwarms{wsURIs: []string{"file://" + parentRepo}}}
	must(t, ops.DispatchRemoteReview(context.Background(), "swm-n06-replay", mem, task, "dig-n06", []byte("n06 report payload")))
	delivered := del.deliveredOps()
	check(t, len(delivered) == 1 && delivered[0].NectereOp == OpReviewRequest && delivered[0].CodeSync != nil && delivered[0].CodeSync.CommitSHA == gen1SHA,
		"expected recovered n06 OpReviewRequest with exact CodeSync commit %s, got %+v", gen1SHA, delivered)
}

// TestWatchSecurityChaos_R02CtrlViewpoint_PinnedReviewDeliveryIntegrity verifies
// r02_ctrl_viewpoint review delivery preserves exact pinned deliverable CodeSync and fails
// closed on permanent bundle/transfer refusal instead of dispatching a code-less or swapped review.
func TestWatchSecurityChaos_R02CtrlViewpoint_PinnedReviewDeliveryIntegrity(t *testing.T) {
	_, parentRepo, _ := setupRemoteCodingGitRepos(t)
	peerNum := testPeerNum("r02ver00", "c")
	headSHA := runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD")
	_, gen1SHA := genSeedLandOut(t, parentRepo, "swm-r02-replay", "r02_ctrl_viewpoint", 1, headSHA, map[string]string{"viewpoint.go": "package pkg\n\nconst R02 = \"v1\"\n"})

	mem := &swarm.MemberRecord{Name: "ver-r02", Role: swarm.RoleVerifier, Transport: swarm.TransportComlink, ComlinkPeer: peerNum}
	task := &swarm.TaskRecord{Name: "r02_ctrl_viewpoint", TaskID: "r02_ctrl_viewpoint", Generation: 1, Assignee: "w1", OwnedPaths: []string{"viewpoint.go"}}

	// Permanent transfer overflow must fail closed with 0 delivered ops (initial drop).
	failDel := &genSeedDelivery{
		peerNum: peerNum,
		syncFn: func(int, string) (CodeSyncSpec, string, func(error), error) {
			return CodeSyncSpec{}, "", nil, fmt.Errorf("%w: 128 > 32", ErrBundleTooLarge)
		},
	}
	failOps := &RemoteOperations{delivery: failDel, maxTransferBytes: 32 << 20, swarms: &genSeedSwarms{wsURIs: []string{"file://" + parentRepo}}}
	if err := failOps.DispatchRemoteReview(context.Background(), "swm-r02-replay", mem, task, "dig-r02", []byte("r02 payload")); !errors.Is(err, ErrBundleTooLarge) {
		t.Fatalf("expected ErrBundleTooLarge, got %v", err)
	}
	check(t, len(failDel.deliveredOps()) == 0, "failed CodeSync must not deliver code-less review")

	// Re-delivery after capacity/link fix sends exact CodeSync commit.
	okDel := &genSeedDelivery{
		peerNum: peerNum,
		syncFn: func(_ int, sha string) (CodeSyncSpec, string, func(error), error) {
			return CodeSyncSpec{Mode: CodeSyncModeGitBundle, BaseSHA: headSHA, CommitSHA: sha, TransferID: "xfer-r02-retry"}, "sha256-r02", nil, nil
		},
	}
	okOps := &RemoteOperations{delivery: okDel, maxTransferBytes: 32 << 20, swarms: &genSeedSwarms{wsURIs: []string{"file://" + parentRepo}}}
	must(t, okOps.DispatchRemoteReview(context.Background(), "swm-r02-replay", mem, task, "dig-r02", []byte("r02 payload")))
	delivered := okDel.deliveredOps()
	check(t, len(delivered) == 1 && delivered[0].MemberName == "ver-r02" && delivered[0].TaskName == "r02_ctrl_viewpoint" &&
		delivered[0].CodeSync != nil && delivered[0].CodeSync.CommitSHA == gen1SHA,
		"re-delivered r02 review mismatch: %+v", delivered)
}

// TestWatchSecurityChaos_R00FariGoldenV2_PeerTagMismatchAndSignedProfiles validates
// ParseProfileTags, signed introduction verification, and FederationPeerQuery filtering so
// tag mismatches (e.g. peer has go/cpu while task/query requires fari_v5/golden_v2)
// remain explicitly visible and unsigned/forged profiles are rejected.
func TestWatchSecurityChaos_R00FariGoldenV2_PeerTagMismatchAndSignedProfiles(t *testing.T) {
	mother, _ := circuit.NewIdentity()
	peerID, _ := circuit.NewIdentity()
	attackerID, _ := circuit.NewIdentity()
	peerPub, _ := peerID.Public()

	selfNum := testPeerNum("r00self0", "0")
	peerNum := testPeerNum("r00peer0", "a")
	cred, _ := circuit.Mint(mother, peerNum, peerPub)

	prof := IntroductionProfile{Name: "WorkerPool-Go", Bio: "role=worker;tags=go,unit;region=us-central"}
	signed, err := SignIntroduction(peerID, peerNum, "sess-r00", prof)
	must(t, err)
	forged, err := SignIntroduction(attackerID, peerNum, "sess-r00", IntroductionProfile{Name: "Spoofed", Bio: "role=worker;tags=fari_v5,golden_v2"})
	must(t, err)

	cl, _ := startCL2FakeHandset(t, selfNum, true, nil)
	fed := newTestFedBridge(t, cl, nil, FederationOptions{
		SelfNumber: selfNum, AllowedWorkersRaw: peerNum, MaxCalls: 32,
	})
	seedAutoRoutingCircuit(fed, peerNum, fmt.Sprintf("%064x", 0xC1), HostCapacity{
		MaxLocalWorkers: 8, ActiveWorkers: 2, FreeSlots: 6, RoleHint: "worker", Models: []string{"gemini-pro"}, UpdatedAt: time.Now().UTC(),
	})

	// Forged profile signature claiming matching tags MUST be rejected.
	if err := fed.UpsertVerifiedPeerProfile(peerNum, cred, *forged); err == nil {
		t.Fatal("accepted forged signed profile claiming matching tags")
	}
	must(t, fed.UpsertVerifiedPeerProfile(peerNum, cred, *signed))

	peers, err := fed.ListFederationPeers(context.Background(), swarm.FederationPeerQuery{RequireOnline: true, RequireVerifiedProfile: true})
	check(t, err == nil && len(peers) == 1 && peers[0].ProfileVerified, "expected verified peer profile: %+v err=%v", peers, err)
	check(t, !strings.Contains(strings.Join(peers[0].ProfileTags, ","), "fari_v5"),
		"peer tags should expose mismatch against fari_v5: %+v", peers[0].ProfileTags)
}

// TestWatchSecurityChaos_BridgeReconnectPinnedConfigStorm exercises concurrent
// WakeReconnect + ReconnectStatus calls under disconnect/recovery, proving pinned peer redial,
// sanitized error reporting, and race-free state recovery.
func TestWatchSecurityChaos_BridgeReconnectPinnedConfigStorm(t *testing.T) {
	selfNum := testPeerNum("brstorm0", "d")
	peerNum := testPeerNum("brstorm1", "e")
	cl1, srv1 := startRegisteredHandset(t, selfNum, peerContacts("pinned-peer", peerNum), ClientOptions{}, 16)
	b := StartWithClientOptions(context.Background(), cl1, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		WorkspacePeersRaw: peerNum,
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})
	defer b.Close()

	var attempts atomic.Int32
	recoveredSrvCh := make(chan *fakeHandsetServer, 1)
	b.SetRestartFunc(func(ctx context.Context) (Carrier, string, int, error) {
		n := attempts.Add(1)
		if n == 1 {
			return nil, "", 0, &HandsetError{
				Code:      HandsetErrUnavailable,
				Message:   "transient\ndisconnect\x07\x1b[31m",
				Retryable: true,
			}
		}
		cl2, srv2 := startRegisteredHandset(t, selfNum, peerContacts("pinned-peer", peerNum), ClientOptions{}, 16)
		trySend(recoveredSrvCh, srv2)
		return cl2, selfNum, 16, nil
	}, 10*time.Millisecond, 30*time.Millisecond)

	srv1.mu.Lock()
	if closer, ok := srv1.w.(io.Closer); ok {
		_ = closer.Close()
	}
	srv1.mu.Unlock()

	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			for range 15 {
				_ = b.WakeReconnect()
				st := b.ReconnectStatus()
				if strings.ContainsAny(st.LastError, "\n\r\x07\x1b") {
					t.Errorf("unsanitized control chars in ReconnectStatus.LastError: %q", st.LastError)
				}
			}
		})
	}
	wg.Wait()

	srv2 := mustRecv(t, recoveredSrvCh, 2*time.Second, "recovered pinned handset")
	d := mustRecv(t, srv2.dialCh, 2*time.Second, "pinned peer federation redial")
	check(t, d.To == peerNum, "redial target mutated from pinned peer: got %s want %s", d.To, peerNum)

	waitCondition(t, 2*time.Second, "connected state", func() bool {
		st := b.ReconnectStatus()
		return st.Configured && st.State == "connected" && st.Attempt == 0 && st.LastError == ""
	})
}
