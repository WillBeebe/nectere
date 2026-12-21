package comlinkbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestPeerPolicyOutboundHelloCapacityAndAcceptsSelf(t *testing.T) {
	isolatePolicyTestEnv(t)
	t.Setenv("NECTERE_MAX_LOCAL_ACTIVE", "64")

	peerCross := testPeerNum("outhellocross", "a")
	peerSame := testPeerNum("outhellosame0", "b")
	selfNum := testPeerNum("outhelloself0", "s")

	ps := &PeerPolicySet{
		Schema:                PeerPolicySchema,
		LocalReservedFraction: 0.5,
		Peers: map[string]PeerInboundPolicy{
			peerCross: {Label: "cross-a", CrossOwner: true, MaxSlotFraction: 0.5},
			peerSame:  {Label: "same-b", CrossOwner: false, MaxSlots: 48},
		},
	}

	// Unit check on buildSignedHelloWithCapLocked for both allowCrossOwner=false and true.
	for _, allowCross := range []bool{false, true} {
		t.Run(fmt.Sprintf("locked_hello_allowCross=%v", allowCross), func(t *testing.T) {
			if allowCross {
				t.Setenv(EnvAllowCrossOwnerDispatch, "1")
			} else {
				t.Setenv(EnvAllowCrossOwnerDispatch, "")
			}

			ep := startDuplexEndpoint(t, selfNum, peerContacts("cross-a", peerCross, "same-b", peerSame))
			dataDir, mgr := newDaemonMgr(t, fmt.Sprintf("hello-%v", allowCross))
			selfID, _ := mustID(t)
			_, crossPub := mustID(t)
			_, samePub := mustID(t)

			br := startTestBridge(t, ep.client, nil, "", mgr, FederationOptions{
				DataDir:        dataDir,
				SelfNumber:     selfNum,
				DaemonIdentity: &selfID,
				AllowedParentsRaw: fmt.Sprintf("%s=%s,%s=%s",
					peerCross, crossPub.ID(), peerSame, samePub.ID()),
			})
			dh, err := AttachInboundDaemonHandler(br, mgr, InboundDaemonOptions{
				DataDir:                 dataDir,
				LS:                      newInboundRunnerMockLS("hello"),
				PeerPolicies:            ps,
				AllowCrossOwnerDispatch: boolPtr(allowCross),
				CompletionPollInterval:  -1,
			})
			must(t, err)
			defer dh.Close()

			baseCap := HostCapacity{
				MaxLocalWorkers: 64,
				InboundMax:      64,
				FreeSlots:       64,
				ComputeQuote:    &compute.Quote{Provider: "should-clear"},
			}

			br.Federation.mu.Lock()
			rawCross := br.Federation.buildSignedHelloWithCapLocked(peerCross, "n1", "e1", baseCap)
			rawSame := br.Federation.buildSignedHelloWithCapLocked(peerSame, "n2", "e2", baseCap)
			br.Federation.mu.Unlock()

			var msgCross, msgSame remoteOpMessage
			must(t, json.Unmarshal(rawCross, &msgCross))
			must(t, json.Unmarshal(rawSame, &msgSame))

			check(t, msgCross.NectereOp == OpHostHello && msgCross.Capacity != nil && msgCross.AcceptsSelf != nil,
				"expected OpHostHello with Capacity and AcceptsSelf for cross peer: %+v", msgCross)
			check(t, msgCross.Capacity.ComputeQuote == nil, "hello must omit ComputeQuote")
			check(t, msgCross.Capacity.MaxLocalWorkers == 32 && msgCross.Capacity.InboundMax == 32,
				"expected 32/32 cap for cross peer, got %+v", msgCross.Capacity)
			if allowCross {
				check(t, msgCross.Capacity.FreeSlots == 32 && msgCross.Capacity.AcceptsSelf && *msgCross.AcceptsSelf,
					"expected cross peer FreeSlots=32 AcceptsSelf=true when enabled, got cap=%+v accepts=%v",
					msgCross.Capacity, *msgCross.AcceptsSelf)
			} else {
				check(t, msgCross.Capacity.FreeSlots == 0 && !msgCross.Capacity.AcceptsSelf && !*msgCross.AcceptsSelf,
					"expected cross peer FreeSlots=0 AcceptsSelf=false when disabled, got cap=%+v accepts=%v",
					msgCross.Capacity, *msgCross.AcceptsSelf)
			}

			check(t, msgSame.NectereOp == OpHostHello && msgSame.Capacity != nil && msgSame.AcceptsSelf != nil,
				"expected OpHostHello with Capacity and AcceptsSelf for same peer: %+v", msgSame)
			check(t, msgSame.Capacity.MaxLocalWorkers == 48 && msgSame.Capacity.InboundMax == 48 &&
				msgSame.Capacity.FreeSlots == 48 && msgSame.Capacity.AcceptsSelf && *msgSame.AcceptsSelf,
				"same-owner peer capacity mismatch: %+v", msgSame.Capacity)
		})
	}

	// Live wire check verifying OpHostHello transmitted during handshake applies per-peer capping.
	t.Run("wire_hello_cross_owner_disabled", func(t *testing.T) {
		t.Setenv(EnvAllowCrossOwnerDispatch, "")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		var sentMu sync.Mutex
		var hellos []remoteOpMessage
		ep := startDuplexEndpoint(t, selfNum, peerContacts("cross-a", peerCross))
		pEP := startDuplexEndpoint(t, peerCross, peerContacts("self", selfNum))
		wireDuplexMesh(func(from, to, text string) {
			if from == selfNum && to == peerCross {
				var op remoteOpMessage
				if json.Unmarshal([]byte(text), &op) == nil && op.NectereOp == OpHostHello {
					sentMu.Lock()
					hellos = append(hellos, op)
					sentMu.Unlock()
				}
			}
		}, ep, pEP)

		selfID, selfPub := mustID(t)
		peerID, peerPub := mustID(t)
		dataDir, mgr := newDaemonMgr(t, "wire-hello-a")
		pDataDir, pMgr := newDaemonMgr(t, "wire-hello-b")

		br := startTestBridge(t, ep.client, nil, "", mgr, FederationOptions{
			DataDir:           dataDir,
			SelfNumber:        selfNum,
			DaemonIdentity:    &selfID,
			AllowedParentsRaw: fmt.Sprintf("%s=%s", peerCross, peerPub.ID()),
		})
		pBr := startTestBridge(t, pEP.client, nil, "", pMgr, FederationOptions{
			DataDir:           pDataDir,
			SelfNumber:        peerCross,
			DaemonIdentity:    &peerID,
			AllowedParentsRaw: fmt.Sprintf("%s=%s", selfNum, selfPub.ID()),
		})
		dh, err := AttachInboundDaemonHandler(br, mgr, InboundDaemonOptions{
			DataDir:                 dataDir,
			LS:                      newInboundRunnerMockLS("wire-hello"),
			PeerPolicies:            ps,
			AllowCrossOwnerDispatch: boolPtr(false),
			CompletionPollInterval:  -1,
		})
		must(t, err)
		defer dh.Close()

		mustRegMember(t, pBr.Federation, "sw-hello", "m-hello", swarm.RoleWorker, "self")
		waitCircuitOnline(t, br.Federation, peerCross, ComlinkProtoV2, true)
		_ = ctx

		var got *remoteOpMessage
		waitUntil(t, 2*time.Second, "outbound OpHostHello captured on wire", func() bool {
			sentMu.Lock()
			defer sentMu.Unlock()
			for i := range hellos {
				if hellos[i].Capacity != nil && hellos[i].AcceptsSelf != nil {
					got = &hellos[i]
					return true
				}
			}
			return false
		})
		check(t, got.Capacity.MaxLocalWorkers == 32 && got.Capacity.InboundMax == 32 &&
			got.Capacity.FreeSlots == 0 && !got.Capacity.AcceptsSelf && !*got.AcceptsSelf,
			"expected wire OpHostHello fail-closed projection, got cap=%+v accepts=%v",
			got.Capacity, *got.AcceptsSelf)
	})
}

func TestPeerPolicyOutboundSendHeartbeatsPerPeerCappingAndQuotePreserved(t *testing.T) {
	for _, allowCross := range []bool{true, false} {
		t.Run(fmt.Sprintf("allowCross=%v", allowCross), func(t *testing.T) {
			isolatePolicyTestEnv(t)
			t.Setenv("NECTERE_MAX_LOCAL_ACTIVE", "64")
			if allowCross {
				t.Setenv(EnvAllowCrossOwnerDispatch, "1")
			} else {
				t.Setenv(EnvAllowCrossOwnerDispatch, "")
			}

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			selfNum := testPeerNum("outhbself0000", "s")
			peerCross := testPeerNum("outhbcross000", "a")
			peerSame := testPeerNum("outhbsame0000", "b")

			var sentMu sync.Mutex
			sentByPeer := make(map[string][]remoteOpMessage)
			var capInitCount int

			ep := startDuplexEndpoint(t, selfNum, peerContacts("cross-a", peerCross, "same-b", peerSame))
			epCross := startDuplexEndpoint(t, peerCross, peerContacts("self", selfNum))
			epSame := startDuplexEndpoint(t, peerSame, peerContacts("self", selfNum))
			wireDuplexMesh(func(from, to, text string) {
				if from == selfNum && (to == peerCross || to == peerSame) {
					var op remoteOpMessage
					if json.Unmarshal([]byte(text), &op) == nil {
						if op.NectereOp == OpHostHeartbeat {
							sentMu.Lock()
							sentByPeer[to] = append(sentByPeer[to], op)
							sentMu.Unlock()
						} else if op.NectereOp == OpHostCapacity && to == peerCross {
							sentMu.Lock()
							capInitCount++
							sentMu.Unlock()
						}
					}
				}
			}, ep, epCross, epSame)

			selfID, selfPub := mustID(t)
			crossID, crossPub := mustID(t)
			sameID, samePub := mustID(t)

			dataDir, mgr := newDaemonMgr(t, fmt.Sprintf("hb-self-%v", allowCross))
			crossDir, crossMgr := newDaemonMgr(t, fmt.Sprintf("hb-cross-%v", allowCross))
			sameDir, sameMgr := newDaemonMgr(t, fmt.Sprintf("hb-same-%v", allowCross))

			br := startTestBridge(t, ep.client, nil, "", mgr, FederationOptions{
				DataDir:        dataDir,
				SelfNumber:     selfNum,
				DaemonIdentity: &selfID,
				AllowedParentsRaw: fmt.Sprintf("%s=%s,%s=%s",
					peerCross, crossPub.ID(), peerSame, samePub.ID()),
			})
			brCross := startTestBridge(t, epCross.client, nil, "", crossMgr, FederationOptions{
				DataDir:           crossDir,
				SelfNumber:        peerCross,
				DaemonIdentity:    &crossID,
				AllowedParentsRaw: fmt.Sprintf("%s=%s", selfNum, selfPub.ID()),
			})
			brSame := startTestBridge(t, epSame.client, nil, "", sameMgr, FederationOptions{
				DataDir:           sameDir,
				SelfNumber:        peerSame,
				DaemonIdentity:    &sameID,
				AllowedParentsRaw: fmt.Sprintf("%s=%s", selfNum, selfPub.ID()),
			})

			ps := &PeerPolicySet{
				Schema:                PeerPolicySchema,
				LocalReservedFraction: 0.5,
				Peers: map[string]PeerInboundPolicy{
					peerCross: {Label: "cross-a", CrossOwner: true, MaxSlotFraction: 0.5},
					peerSame:  {Label: "same-b", CrossOwner: false, MaxSlots: 48},
				},
			}
			dh, err := AttachInboundDaemonHandler(br, mgr, InboundDaemonOptions{
				DataDir:                 dataDir,
				LS:                      newInboundRunnerMockLS("hb"),
				PeerPolicies:            ps,
				AllowCrossOwnerDispatch: boolPtr(allowCross),
				CompletionPollInterval:  -1,
			})
			must(t, err)
			defer dh.Close()

			// Bring both circuits online via registration on each remote peer.
			mustRegMember(t, brCross.Federation, "sw-hb-cross", "m-c", swarm.RoleWorker, "self")
			mustRegMember(t, brSame.Federation, "sw-hb-same", "m-s", swarm.RoleWorker, "self")
			waitCircuitOnline(t, br.Federation, peerCross, ComlinkProtoV2, true)
			waitCircuitOnline(t, br.Federation, peerSame, ComlinkProtoV2, true)

			// Bind an authorized ComputeQuote on peerCross to confirm SendHeartbeats preserves it untouched.
			must(t, br.Federation.SetCompute(peerCross, func() compute.Quote {
				now := time.Now().UTC()
				return compute.Quote{
					Provider:   "prov-hb",
					FreeCPU:    4000,
					FreeMemory: 8192,
					FreeSlots:  4,
					TotalSlots: 8,
					Expires:    now.Add(5 * time.Minute),
					Isolation:  compute.Cooperative,
				}
			}, nil))

			// Wait for SetCompute's async publishComputeCapacityAsync to finish so it cannot supersede SendHeartbeats.
			waitUntil(t, 2*time.Second, "SetCompute async OpHostCapacity completion", func() bool {
				sentMu.Lock()
				defer sentMu.Unlock()
				return capInitCount > 0
			})

			// Clear prior heartbeats and explicitly invoke SendHeartbeats.
			sentMu.Lock()
			sentByPeer = make(map[string][]remoteOpMessage)
			sentMu.Unlock()

			br.Federation.SendHeartbeats(ctx)

			var gotCross, gotSame *remoteOpMessage
			waitUntil(t, 2*time.Second, "per-peer capped OpHostHeartbeat frames", func() bool {
				sentMu.Lock()
				defer sentMu.Unlock()
				for i := range sentByPeer[peerCross] {
					op := &sentByPeer[peerCross][i]
					if op.Capacity != nil && op.AcceptsSelf != nil && !op.HeartbeatAck {
						gotCross = op
					}
				}
				for i := range sentByPeer[peerSame] {
					op := &sentByPeer[peerSame][i]
					if op.Capacity != nil && op.AcceptsSelf != nil && !op.HeartbeatAck {
						gotSame = op
					}
				}
				return gotCross != nil && gotSame != nil
			})

			check(t, gotCross.Capacity.MaxLocalWorkers == 32 && gotCross.Capacity.InboundMax == 32,
				"cross peer heartbeat MaxLocalWorkers/InboundMax mismatch: %+v", gotCross.Capacity)
			if allowCross {
				check(t, gotCross.Capacity.FreeSlots == 32 && gotCross.Capacity.AcceptsSelf && *gotCross.AcceptsSelf,
					"cross peer heartbeat enabled mismatch: cap=%+v accepts=%v", gotCross.Capacity, *gotCross.AcceptsSelf)
			} else {
				check(t, gotCross.Capacity.FreeSlots == 0 && !gotCross.Capacity.AcceptsSelf && !*gotCross.AcceptsSelf,
					"cross peer heartbeat disabled mismatch: cap=%+v accepts=%v", gotCross.Capacity, *gotCross.AcceptsSelf)
			}
			check(t, gotCross.Capacity.ComputeQuote != nil &&
				gotCross.Capacity.ComputeQuote.Provider == "prov-hb" &&
				gotCross.Capacity.ComputeQuote.FreeCPU == 4000 &&
				gotCross.Capacity.ComputeQuote.FreeMemory == 8192 &&
				gotCross.Capacity.ComputeQuote.FreeSlots == 4 &&
				gotCross.Capacity.ComputeQuote.TotalSlots == 8,
				"SendHeartbeats altered ComputeQuote: %+v", gotCross.Capacity.ComputeQuote)

			check(t, gotSame.Capacity.MaxLocalWorkers == 48 && gotSame.Capacity.InboundMax == 48 &&
				gotSame.Capacity.FreeSlots == 48 && gotSame.Capacity.AcceptsSelf && *gotSame.AcceptsSelf &&
				gotSame.Capacity.ComputeQuote == nil,
				"same-owner peer heartbeat mismatch: %+v", gotSame.Capacity)
		})
	}
}

func TestPeerPolicyOutboundComputeCapacityAsyncCappingAndQuotePreserved(t *testing.T) {
	for _, allowCross := range []bool{true, false} {
		t.Run(fmt.Sprintf("allowCross=%v", allowCross), func(t *testing.T) {
			isolatePolicyTestEnv(t)
			t.Setenv("NECTERE_MAX_LOCAL_ACTIVE", "64")
			if allowCross {
				t.Setenv(EnvAllowCrossOwnerDispatch, "1")
			} else {
				t.Setenv(EnvAllowCrossOwnerDispatch, "")
			}

			var sentMu sync.Mutex
			var capFrames []remoteOpMessage

			selfNum := testPeerNum("outcapself000", "s")
			peerCross := testPeerNum("outcapcross00", "a")

			ep := startDuplexEndpoint(t, selfNum, peerContacts("cross-a", peerCross))
			epCross := startDuplexEndpoint(t, peerCross, peerContacts("self", selfNum))
			wireDuplexMesh(func(from, to, text string) {
				if from == selfNum && to == peerCross {
					var op remoteOpMessage
					if json.Unmarshal([]byte(text), &op) == nil && op.NectereOp == OpHostCapacity {
						sentMu.Lock()
						capFrames = append(capFrames, op)
						sentMu.Unlock()
					}
				}
			}, ep, epCross)

			selfID, selfPub := mustID(t)
			crossID, crossPub := mustID(t)
			dataDir, mgr := newDaemonMgr(t, fmt.Sprintf("cap-self-%v", allowCross))
			crossDir, crossMgr := newDaemonMgr(t, fmt.Sprintf("cap-cross-%v", allowCross))

			br := startTestBridge(t, ep.client, nil, "", mgr, FederationOptions{
				DataDir:           dataDir,
				SelfNumber:        selfNum,
				DaemonIdentity:    &selfID,
				AllowedParentsRaw: fmt.Sprintf("%s=%s", peerCross, crossPub.ID()),
			})
			brCross := startTestBridge(t, epCross.client, nil, "", crossMgr, FederationOptions{
				DataDir:           crossDir,
				SelfNumber:        peerCross,
				DaemonIdentity:    &crossID,
				AllowedParentsRaw: fmt.Sprintf("%s=%s", selfNum, selfPub.ID()),
			})

			ps := &PeerPolicySet{
				Schema:                PeerPolicySchema,
				LocalReservedFraction: 0.5,
				Peers: map[string]PeerInboundPolicy{
					peerCross: {Label: "cross-a", CrossOwner: true, MaxSlotFraction: 0.5},
				},
			}
			dh, err := AttachInboundDaemonHandler(br, mgr, InboundDaemonOptions{
				DataDir:                 dataDir,
				LS:                      newInboundRunnerMockLS("capasync"),
				PeerPolicies:            ps,
				AllowCrossOwnerDispatch: boolPtr(allowCross),
				CompletionPollInterval:  -1,
			})
			must(t, err)
			defer dh.Close()

			mustRegMember(t, brCross.Federation, "sw-cap", "m-cap", swarm.RoleWorker, "self")
			waitCircuitOnline(t, br.Federation, peerCross, ComlinkProtoV2, true)

			// SetCompute invokes publishComputeCapacityAsync(peerCross, gen).
			must(t, br.Federation.SetCompute(peerCross, func() compute.Quote {
				now := time.Now().UTC()
				return compute.Quote{
					Provider:   "prov-cap",
					FreeCPU:    2000,
					FreeMemory: 4096,
					FreeSlots:  2,
					TotalSlots: 4,
					Expires:    now.Add(5 * time.Minute),
					Isolation:  compute.Cooperative,
				}
			}, nil))

			var got *remoteOpMessage
			waitUntil(t, 2*time.Second, "outbound OpHostCapacity frame captured", func() bool {
				sentMu.Lock()
				defer sentMu.Unlock()
				for i := len(capFrames) - 1; i >= 0; i-- {
					op := &capFrames[i]
					if op.Capacity != nil && op.AcceptsSelf != nil && op.Capacity.ComputeQuote != nil {
						got = op
						return true
					}
				}
				return false
			})

			check(t, got.Capacity.MaxLocalWorkers == 32 && got.Capacity.InboundMax == 32,
				"OpHostCapacity MaxLocalWorkers/InboundMax mismatch: %+v", got.Capacity)
			if allowCross {
				check(t, got.Capacity.FreeSlots == 32 && got.Capacity.AcceptsSelf && *got.AcceptsSelf,
					"OpHostCapacity enabled mismatch: cap=%+v accepts=%v", got.Capacity, *got.AcceptsSelf)
			} else {
				check(t, got.Capacity.FreeSlots == 0 && !got.Capacity.AcceptsSelf && !*got.AcceptsSelf,
					"OpHostCapacity disabled mismatch: cap=%+v accepts=%v", got.Capacity, *got.AcceptsSelf)
			}
			check(t, got.Capacity.ComputeQuote.Provider == "prov-cap" &&
				got.Capacity.ComputeQuote.FreeCPU == 2000 &&
				got.Capacity.ComputeQuote.FreeMemory == 4096 &&
				got.Capacity.ComputeQuote.FreeSlots == 2 &&
				got.Capacity.ComputeQuote.TotalSlots == 4,
				"publishComputeCapacityAsync altered ComputeQuote: %+v", got.Capacity.ComputeQuote)
			check(t, !strings.Contains(got.Capacity.ComputeQuote.Provider, "internal"), "unexpected provider")
		})
	}
}
