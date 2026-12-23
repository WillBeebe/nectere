package partitions

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/bridge"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
)

func TestDrill01_CongestedBridgeBoundedQueuesAndBudgets(t *testing.T) {
	t.Run("BoundedCallBudget", func(t *testing.T) {
		cluster, err := NewDrillCluster("scope/drill01/calls")
		if err != nil {
			t.Fatalf("NewDrillCluster: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		lp, err := cluster.OpenLivePair(ctx, "sess-call-budget", 1, fari.Limits{}, nil, 8, 2, 10000)
		if err != nil {
			t.Fatalf("OpenLivePair: %v", err)
		}
		defer lp.Close()

		reader, err := lp.Run.Reader("worker-1")
		if err != nil {
			t.Fatalf("Reader: %v", err)
		}
		q := memread.Query{Question: "quorum", Rooms: []string{"ops"}, Limit: 2}
		for i := 0; i < 2; i++ {
			resp, err := reader.Recall(ctx, q)
			if err != nil {
				t.Fatalf("Recall[%d]: %v", i, err)
			}
			if len(resp.Result.Hits) == 0 {
				t.Fatalf("Recall[%d]: expected hits", i)
			}
		}
		if _, err := reader.Recall(ctx, q); !errors.Is(err, bridge.ErrCallBudget) {
			t.Fatalf("3rd Recall error = %v, want %v", err, bridge.ErrCallBudget)
		}
		if err := lp.Run.Finish(ctx); err != nil {
			t.Fatalf("Finish: %v", err)
		}
		if !lp.Run.FinishedAcked() {
			t.Fatalf("expected FinishedAcked=true")
		}
	})

	t.Run("BoundedTokenBudget", func(t *testing.T) {
		cluster, err := NewDrillCluster("scope/drill01/tokens")
		if err != nil {
			t.Fatalf("NewDrillCluster: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Tight token budget: enough for initial estimate check to fail on a long question.
		lp, err := cluster.OpenLivePair(ctx, "sess-tok-budget", 1, fari.Limits{}, nil, 8, 10, 2)
		if err != nil {
			t.Fatalf("OpenLivePair: %v", err)
		}
		defer lp.Close()

		reader, err := lp.Run.Reader("worker-1")
		if err != nil {
			t.Fatalf("Reader: %v", err)
		}
		q := memread.Query{Question: "this question exceeds two tokens", Rooms: []string{"ops"}, Limit: 2}
		if _, err := reader.Recall(ctx, q); !errors.Is(err, bridge.ErrTokenBudget) {
			t.Fatalf("Recall error = %v, want %v", err, bridge.ErrTokenBudget)
		}
	})

	t.Run("CongestedVirtualQueue", func(t *testing.T) {
		cluster, err := NewDrillCluster("scope/drill01/queue")
		if err != nil {
			t.Fatalf("NewDrillCluster: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Allow Bind (2 frames: OpBind + OpAck) + 1 more frame, then congest.
		fc := NewFaultController(FaultPolicy{MaxFramesInWindow: 2})
		lp, err := cluster.OpenLivePair(ctx, "sess-congested", 1, fari.Limits{}, fc, 2, 10, 10000)
		if err != nil {
			t.Fatalf("OpenLivePair: %v", err)
		}
		defer lp.Close()

		reader, err := lp.Run.Reader("worker-1")
		if err != nil {
			t.Fatalf("Reader: %v", err)
		}
		q := memread.Query{Question: "quorum", Rooms: []string{"ops"}, Limit: 2}
		if _, err := reader.Recall(ctx, q); !errors.Is(err, ErrQueueCongested) {
			t.Fatalf("Recall under congestion error = %v, want %v", err, ErrQueueCongested)
		}
	})
}

func TestDrill02_OneWayNetworkPartition(t *testing.T) {
	t.Run("DroppedForwardFrames", func(t *testing.T) {
		cluster, err := NewDrillCluster("scope/drill02/fwd")
		if err != nil {
			t.Fatalf("NewDrillCluster: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		fc := NewFaultController(FaultPolicy{})
		lp, err := cluster.OpenLivePair(ctx, "sess-drop-fwd", 1, fari.Limits{}, fc, 8, 10, 10000)
		if err != nil {
			t.Fatalf("OpenLivePair: %v", err)
		}
		defer lp.Close()

		// Partition initiator -> responder traffic.
		fc.SetPolicy(FaultPolicy{DropForward: true})

		reader, err := lp.Run.Reader("worker-1")
		if err != nil {
			t.Fatalf("Reader: %v", err)
		}
		callCtx, callCancel := context.WithTimeout(ctx, 120*time.Millisecond)
		defer callCancel()

		_, err = reader.Recall(callCtx, memread.Query{Question: "quorum", Rooms: []string{"ops"}, Limit: 2})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Recall during forward partition = %v, want %v", err, context.DeadlineExceeded)
		}
		_, _, dropFwd, _ := fc.Stats()
		if dropFwd == 0 {
			t.Fatalf("expected at least 1 dropped forward frame")
		}
	})

	t.Run("DroppedReverseAcks", func(t *testing.T) {
		cluster, err := NewDrillCluster("scope/drill02/rev")
		if err != nil {
			t.Fatalf("NewDrillCluster: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		fc := NewFaultController(FaultPolicy{})
		lp, err := cluster.OpenLivePair(ctx, "sess-drop-rev", 1, fari.Limits{}, fc, 8, 10, 10000)
		if err != nil {
			t.Fatalf("OpenLivePair: %v", err)
		}
		defer lp.Close()

		reader, err := lp.Run.Reader("worker-1")
		if err != nil {
			t.Fatalf("Reader: %v", err)
		}
		if _, err := reader.Recall(ctx, memread.Query{Question: "quorum", Rooms: []string{"ops"}, Limit: 2}); err != nil {
			t.Fatalf("initial Recall: %v", err)
		}

		// Drop responder -> initiator frames (including OpFinished).
		fc.SetPolicy(FaultPolicy{DropReverse: true})

		finCtx, finCancel := context.WithTimeout(ctx, 120*time.Millisecond)
		defer finCancel()
		err = lp.Run.Finish(finCtx)
		if err == nil {
			t.Fatalf("expected Finish to fail closed when OpFinished is dropped")
		}
		if lp.Run.FinishedAcked() {
			t.Fatalf("FinishedAcked must remain false when OpFinished is dropped")
		}
		_, _, _, dropRev := fc.Stats()
		if dropRev == 0 {
			t.Fatalf("expected at least 1 dropped reverse frame")
		}
	})
}

func TestDrill03_DuplicateAndOutOfOrderFrameDelivery(t *testing.T) {
	t.Run("DuplicateFrameRejected", func(t *testing.T) {
		cluster, err := NewDrillCluster("scope/drill03/dup")
		if err != nil {
			t.Fatalf("NewDrillCluster: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		fc := NewFaultController(FaultPolicy{CaptureRaw: true})
		epHost, epPeer, err := fari.NewVirtualPair("sess-dup",
			fari.WithVirtualIdentities(cluster.HostKey, cluster.PeerKey),
			fari.WithVirtualHook(fc.Hook()),
		)
		if err != nil {
			t.Fatalf("NewVirtualPair: %v", err)
		}
		defer epHost.Close()

		binding := cluster.NewBinding("sess-dup", 1, fari.Limits{})
		sessHost, err := fari.NewSession(epHost, fari.RoleInitiator, fari.Config{Binding: binding, Clock: cluster.Clock.Now})
		if err != nil {
			t.Fatalf("NewSession host: %v", err)
		}
		sessPeer, err := fari.NewSession(epPeer, fari.RoleResponder, fari.Config{Binding: binding.PeerBinding(), Clock: cluster.Clock.Now})
		if err != nil {
			t.Fatalf("NewSession peer: %v", err)
		}

		accErr := make(chan error, 1)
		go func() { accErr <- sessPeer.AcceptBind(ctx) }()
		if err := sessHost.Bind(ctx); err != nil {
			t.Fatalf("Bind: %v", err)
		}
		if err := <-accErr; err != nil {
			t.Fatalf("AcceptBind: %v", err)
		}

		captured := fc.CapturedForward()
		if len(captured) == 0 {
			t.Fatalf("expected captured forward frame")
		}
		// Re-inject the already-delivered OpBind raw envelope into peer's inbox.
		if err := epPeer.InjectRaw(ctx, captured[0]); err != nil {
			t.Fatalf("InjectRaw: %v", err)
		}
		if _, err := sessPeer.Receive(ctx); err == nil {
			t.Fatalf("expected duplicate raw frame to fail closed")
		}
	})

	t.Run("OutOfOrderFrameRejected", func(t *testing.T) {
		cluster, err := NewDrillCluster("scope/drill03/ooo")
		if err != nil {
			t.Fatalf("NewDrillCluster: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		fc := NewFaultController(FaultPolicy{CaptureRaw: true})
		epHost, epPeer, err := fari.NewVirtualPair("sess-ooo",
			fari.WithVirtualIdentities(cluster.HostKey, cluster.PeerKey),
			fari.WithVirtualHook(fc.Hook()),
		)
		if err != nil {
			t.Fatalf("NewVirtualPair: %v", err)
		}
		defer epHost.Close()

		binding := cluster.NewBinding("sess-ooo", 1, fari.Limits{})
		sessHost, err := fari.NewSession(epHost, fari.RoleInitiator, fari.Config{Binding: binding, Clock: cluster.Clock.Now})
		if err != nil {
			t.Fatalf("NewSession host: %v", err)
		}
		sessPeer, err := fari.NewSession(epPeer, fari.RoleResponder, fari.Config{Binding: binding.PeerBinding(), Clock: cluster.Clock.Now})
		if err != nil {
			t.Fatalf("NewSession peer: %v", err)
		}

		accErr := make(chan error, 1)
		go func() { accErr <- sessPeer.AcceptBind(ctx) }()
		if err := sessHost.Bind(ctx); err != nil {
			t.Fatalf("Bind: %v", err)
		}
		if err := <-accErr; err != nil {
			t.Fatalf("AcceptBind: %v", err)
		}

		// Drop forward delivery while capturing two consecutive heartbeats.
		fc.SetPolicy(FaultPolicy{DropForward: true, CaptureRaw: true})
		if _, err := sessHost.SendHeartbeat(ctx, []byte("hb-1")); err != nil {
			t.Fatalf("SendHeartbeat 1: %v", err)
		}
		if _, err := sessHost.SendHeartbeat(ctx, []byte("hb-2")); err != nil {
			t.Fatalf("SendHeartbeat 2: %v", err)
		}

		captured := fc.CapturedForward()
		if len(captured) < 3 {
			t.Fatalf("expected >= 3 captured forward frames, got %d", len(captured))
		}
		hb2Raw := captured[len(captured)-1]
		hb1Raw := captured[len(captured)-2]

		// Deliver hb-2 BEFORE hb-1.
		if err := epPeer.InjectRaw(ctx, hb2Raw); err != nil {
			t.Fatalf("InjectRaw hb2: %v", err)
		}
		if err := epPeer.InjectRaw(ctx, hb1Raw); err != nil {
			t.Fatalf("InjectRaw hb1: %v", err)
		}
		if _, err := sessPeer.Receive(ctx); err == nil {
			t.Fatalf("expected out-of-order frame delivery to fail closed")
		}
	})
}

func TestDrill04_CoordinatorOutagesAndArchiveReplay(t *testing.T) {
	t.Run("NectereOnlyOutage", func(t *testing.T) {
		cluster, err := NewDrillCluster("scope/drill04/nectere")
		if err != nil {
			t.Fatalf("NewDrillCluster: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		lp1, err := cluster.OpenLivePair(ctx, "sess-nectere-outage-g1", 1, fari.Limits{}, nil, 8, 10, 10000)
		if err != nil {
			t.Fatalf("OpenLivePair g1: %v", err)
		}
		// Simulate Nectere coordinator crash/disconnect.
		_ = lp1.EpHost.Close()
		select {
		case serveErr := <-lp1.ServeErr:
			if serveErr == nil {
				t.Fatalf("expected MemoriaPeer.Serve to exit with disconnect error")
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for MemoriaPeer.Serve to exit")
		}
		lp1.Close()

		// Replacement Nectere coordinator recovers on generation 2.
		lp2, err := cluster.OpenLivePair(ctx, "sess-nectere-outage-g2", 2, fari.Limits{}, nil, 8, 10, 10000)
		if err != nil {
			t.Fatalf("OpenLivePair g2: %v", err)
		}
		defer lp2.Close()

		reader, err := lp2.Run.Reader("worker-1")
		if err != nil {
			t.Fatalf("Reader g2: %v", err)
		}
		resp, err := reader.Recall(ctx, memread.Query{Question: "failover", Rooms: []string{"ops"}, Limit: 2})
		if err != nil {
			t.Fatalf("Recall g2: %v", err)
		}
		if len(resp.Result.Hits) == 0 {
			t.Fatalf("expected hits after Nectere recovery")
		}
		if err := lp2.Run.Finish(ctx); err != nil {
			t.Fatalf("Finish g2: %v", err)
		}
	})

	t.Run("MemoriaOnlyOutage", func(t *testing.T) {
		cluster, err := NewDrillCluster("scope/drill04/memoria")
		if err != nil {
			t.Fatalf("NewDrillCluster: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		lp1, err := cluster.OpenLivePair(ctx, "sess-memoria-outage-g1", 1, fari.Limits{}, nil, 8, 10, 10000)
		if err != nil {
			t.Fatalf("OpenLivePair g1: %v", err)
		}
		// Simulate Memoria peer crash.
		_ = lp1.EpPeer.Close()

		err = lp1.Run.Finish(ctx)
		if !errors.Is(err, bridge.ErrNotFinished) {
			t.Fatalf("Finish after Memoria outage = %v, want %v", err, bridge.ErrNotFinished)
		}
		if lp1.Run.FinishedAcked() {
			t.Fatalf("FinishedAcked must be false after Memoria outage")
		}
		lp1.Close()

		// Memoria peer returns on generation 2.
		lp2, err := cluster.OpenLivePair(ctx, "sess-memoria-outage-g2", 2, fari.Limits{}, nil, 8, 10, 10000)
		if err != nil {
			t.Fatalf("OpenLivePair g2: %v", err)
		}
		defer lp2.Close()

		reader, err := lp2.Run.Reader("worker-1")
		if err != nil {
			t.Fatalf("Reader g2: %v", err)
		}
		if _, err := reader.Recall(ctx, memread.Query{Question: "quorum", Rooms: []string{"ops"}, Limit: 2}); err != nil {
			t.Fatalf("Recall g2: %v", err)
		}
		if err := lp2.Run.Finish(ctx); err != nil {
			t.Fatalf("Finish g2: %v", err)
		}
	})

	t.Run("DualOutageWithArchiveReplayAndRecovery", func(t *testing.T) {
		cluster, err := NewDrillCluster("scope/drill04/dual")
		if err != nil {
			t.Fatalf("NewDrillCluster: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Phase 1: Live recall and signed archive capture.
		lp1, err := cluster.OpenLivePair(ctx, "sess-dual-g1", 1, fari.Limits{}, nil, 8, 10, 10000)
		if err != nil {
			t.Fatalf("OpenLivePair g1: %v", err)
		}
		reader1, err := lp1.Run.Reader("worker-1")
		if err != nil {
			t.Fatalf("Reader g1: %v", err)
		}
		q := memread.Query{Question: "quorum", Rooms: []string{"ops"}, Limit: 2}
		liveResp, err := reader1.Recall(ctx, q)
		if err != nil {
			t.Fatalf("live Recall: %v", err)
		}

		arch, err := bridge.NewArchive(cluster.Scope, cluster.Rooms)
		if err != nil {
			t.Fatalf("NewArchive: %v", err)
		}
		if err := arch.Record("worker-1", q, liveResp); err != nil {
			t.Fatalf("Archive.Record: %v", err)
		}
		if err := arch.Seal(cluster.Issuer); err != nil {
			t.Fatalf("Archive.Seal: %v", err)
		}

		// Phase 2: Dual outage — close both live endpoints.
		lp1.Close()

		// Phase 3: Disconnected Mode 3 replay with zero live peer.
		issuerPub, err := cluster.Issuer.Public()
		if err != nil {
			t.Fatalf("Issuer.Public: %v", err)
		}
		replayHost, err := bridge.NewHost("host-offline-replay", cluster.Clock.Now, nil)
		if err != nil {
			t.Fatalf("NewHost replay: %v", err)
		}
		replayRun, err := replayHost.OpenMemoriaReplay(arch, issuerPub, nil, []bridge.MemoriaGrant{
			{Agent: "worker-1", Rooms: cluster.Rooms},
		}, bridge.RunConfig{
			Scope:      cluster.Scope,
			Binding:    cluster.NewBinding("sess-dual-replay", 2, fari.Limits{}),
			ModelPin:   cluster.Pin,
			MaxCalls:   4,
			MaxTokens:  10000,
			GrantRooms: cluster.Rooms,
		})
		if err != nil {
			t.Fatalf("OpenMemoriaReplay: %v", err)
		}
		replayReader, err := replayRun.Reader("worker-1")
		if err != nil {
			t.Fatalf("replay Reader: %v", err)
		}
		replayResp, err := replayReader.Recall(ctx, q)
		if err != nil {
			t.Fatalf("replay Recall: %v", err)
		}
		if replayResp.ReceiptDigest != liveResp.ReceiptDigest {
			t.Fatalf("replay ReceiptDigest %q != live %q", replayResp.ReceiptDigest, liveResp.ReceiptDigest)
		}
		if err := replayRun.Finish(ctx); err != nil {
			t.Fatalf("replay Finish: %v", err)
		}

		// Phase 4: Recovery back to live Mode 1 on bumped generation 3.
		lp3, err := cluster.OpenLivePair(ctx, "sess-dual-g3", 3, fari.Limits{}, nil, 8, 10, 10000)
		if err != nil {
			t.Fatalf("OpenLivePair g3: %v", err)
		}
		defer lp3.Close()
		reader3, err := lp3.Run.Reader("worker-1")
		if err != nil {
			t.Fatalf("Reader g3: %v", err)
		}
		recoveredResp, err := reader3.Recall(ctx, q)
		if err != nil {
			t.Fatalf("recovered Recall: %v", err)
		}
		if recoveredResp.ReceiptDigest != liveResp.ReceiptDigest {
			t.Fatalf("recovered ReceiptDigest %q != live %q", recoveredResp.ReceiptDigest, liveResp.ReceiptDigest)
		}
		if err := lp3.Run.Finish(ctx); err != nil {
			t.Fatalf("Finish g3: %v", err)
		}
	})
}

func TestDrill05_StaleOwnerReturnFencing(t *testing.T) {
	cluster, err := NewDrillCluster("scope/drill05/fence")
	if err != nil {
		t.Fatalf("NewDrillCluster: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Owner A runs at generation 1.
	lp1, err := cluster.OpenLivePair(ctx, "sess-owner-g1", 1, fari.Limits{}, nil, 8, 10, 10000)
	if err != nil {
		t.Fatalf("OpenLivePair g1: %v", err)
	}
	gen1Binding := lp1.SessHost.Binding()
	lp1.Close()

	// Epoch/generation bump: retire generation 1 in the shared GenerationFence.
	cluster.Fence.Retire(gen1Binding)
	cluster.Fence.Retire(gen1Binding.PeerBinding())

	// Owner B takes over at generation 2 and completes work.
	lp2, err := cluster.OpenLivePair(ctx, "sess-owner-g2", 2, fari.Limits{}, nil, 8, 10, 10000)
	if err != nil {
		t.Fatalf("OpenLivePair g2: %v", err)
	}
	defer lp2.Close()

	reader2, err := lp2.Run.Reader("worker-1")
	if err != nil {
		t.Fatalf("Reader g2: %v", err)
	}
	if _, err := reader2.Recall(ctx, memread.Query{Question: "failover", Rooms: []string{"ops"}, Limit: 2}); err != nil {
		t.Fatalf("Recall g2: %v", err)
	}

	// Stale Owner A returns and tries to re-open a session at generation 1.
	if _, err := cluster.OpenLivePair(ctx, "sess-stale-owner-g1", 1, fari.Limits{}, nil, 8, 10, 10000); !errors.Is(err, fari.ErrGenerationFenced) {
		t.Fatalf("stale owner g1 OpenLivePair error = %v, want %v", err, fari.ErrGenerationFenced)
	}
}

func TestDrill06_LateRetractionPropagation(t *testing.T) {
	cluster, err := NewDrillCluster("scope/drill06/retract")
	if err != nil {
		t.Fatalf("NewDrillCluster: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	epHost, epPeer, err := fari.NewVirtualPair("sess-retract",
		fari.WithVirtualIdentities(cluster.HostKey, cluster.PeerKey),
	)
	if err != nil {
		t.Fatalf("NewVirtualPair: %v", err)
	}
	defer epHost.Close()

	binding := cluster.NewBinding("sess-retract", 1, fari.Limits{})
	sessHost, err := fari.NewSession(epHost, fari.RoleInitiator, fari.Config{Binding: binding, Clock: cluster.Clock.Now})
	if err != nil {
		t.Fatalf("NewSession host: %v", err)
	}
	sessPeer, err := fari.NewSession(epPeer, fari.RoleResponder, fari.Config{Binding: binding.PeerBinding(), Clock: cluster.Clock.Now})
	if err != nil {
		t.Fatalf("NewSession peer: %v", err)
	}

	peer, err := cluster.NewPeer()
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	ledger := NewRetractionLedger()

	// Run responder loop supporting OpQuery, OpRetract, and OpFinish.
	peerDone := make(chan error, 1)
	go func() {
		if err := sessPeer.AcceptBind(ctx); err != nil {
			peerDone <- err
			return
		}
		for {
			msg, err := sessPeer.Receive(ctx)
			if err != nil {
				peerDone <- err
				return
			}
			switch msg.Op {
			case fari.OpQuery:
				var req bridge.RecallRequest
				if err := json.Unmarshal(msg.Payload, &req); err != nil {
					peerDone <- err
					return
				}
				resp, err := peer.HandleQuery(ctx, req)
				if err != nil {
					peerDone <- err
					return
				}
				raw, err := json.Marshal(resp)
				if err != nil {
					peerDone <- err
					return
				}
				if err := sessPeer.ReplyAndWaitAck(ctx, msg, raw); err != nil {
					peerDone <- err
					return
				}
			case fari.OpRetract:
				if err := ledger.ApplyRetract(msg); err != nil {
					peerDone <- err
					return
				}
				if _, err := sessPeer.Ack(ctx, msg); err != nil {
					peerDone <- err
					return
				}
			case fari.OpFinish:
				peerDone <- sessPeer.RespondFinished(ctx, msg)
				return
			default:
				peerDone <- fari.ErrInvalidOpcode
				return
			}
		}
	}()

	if err := sessHost.Bind(ctx); err != nil {
		t.Fatalf("Bind: %v", err)
	}

	queries := []struct {
		callID   string
		question string
		rooms    []string
	}{
		{callID: "call-1", question: "quorum", rooms: []string{"ops"}},
		{callID: "call-2", question: "retracted", rooms: []string{"security"}},
		{callID: "call-3", question: "failover", rooms: []string{"ops"}},
	}

	var call2Seq uint64
	receipts := make(map[string]string, len(queries))
	for _, tc := range queries {
		req := bridge.RecallRequest{
			Schema: bridge.WireSchemaV1,
			Scope:  cluster.Scope,
			Agent:  "worker-1",
			Query:  memread.Query{Question: tc.question, Rooms: tc.rooms, Limit: 2},
		}
		raw, err := json.Marshal(req)
		if err != nil {
			t.Fatalf("marshal %s: %v", tc.callID, err)
		}
		replyMsg, err := sessHost.Query(ctx, cluster.Scope, tc.callID, raw)
		if err != nil {
			t.Fatalf("Query %s: %v", tc.callID, err)
		}
		var resp bridge.RecallResponse
		if err := json.Unmarshal(replyMsg.Payload, &resp); err != nil {
			t.Fatalf("unmarshal %s: %v", tc.callID, err)
		}
		if err := ledger.Record(replyMsg.RefSeq, tc.callID, cluster.Scope, resp); err != nil {
			t.Fatalf("ledger.Record %s: %v", tc.callID, err)
		}
		receipts[tc.callID] = resp.ReceiptDigest
		if tc.callID == "call-2" {
			call2Seq = replyMsg.RefSeq
		}
	}

	// Advance deterministic clock and propagate late retraction for call-2.
	cluster.Clock.Advance(30 * time.Second)
	if _, err := sessHost.Retract(ctx, call2Seq, cluster.Scope, "call-2", []byte("fact superseded")); err != nil {
		t.Fatalf("Retract call-2: %v", err)
	}

	// Verify call-2 is fenced with ErrRetracted.
	if _, err := ledger.Lookup("call-2"); !errors.Is(err, fari.ErrRetracted) {
		t.Fatalf("Lookup(call-2) error = %v, want %v", err, fari.ErrRetracted)
	}

	// Verify unaffected verified answers (call-1 and call-3) remain intact.
	for _, id := range []string{"call-1", "call-3"} {
		ans, err := ledger.Lookup(id)
		if err != nil {
			t.Fatalf("Lookup(%s): %v", id, err)
		}
		if ans.ReceiptDigest != receipts[id] {
			t.Fatalf("Lookup(%s) receipt %q != %q", id, ans.ReceiptDigest, receipts[id])
		}
	}
	if got := ledger.ActiveCallIDs(); !slices.Equal(got, []string{"call-1", "call-3"}) {
		t.Fatalf("ActiveCallIDs = %v, want [call-1 call-3]", got)
	}

	if err := sessHost.Finish(ctx); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if err := <-peerDone; err != nil {
		t.Fatalf("peerDone: %v", err)
	}
}
