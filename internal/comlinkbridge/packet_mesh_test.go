package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func mustMeshNode(
	t *testing.T,
	mesh *InMemoryPacketMesh,
	nodeID string,
	swarmID string,
	authorPub ed25519.PublicKey,
	signingPriv ed25519.PrivateKey,
	cfgModifier func(*PacketSwarmConfig),
) *PacketSwarm {
	t.Helper()
	ep := mesh.AddNode(nodeID)
	cache, err := NewPacketCache(PacketCacheConfig{
		DisableDiskSpill: true,
		EnforceSwarmACL:  true,
		RequireSwarmID:   swarmID != "",
	})
	if err != nil {
		t.Fatalf("NewPacketCache(%s): %v", nodeID, err)
	}
	if swarmID != "" {
		if len(authorPub) > 0 {
			if err := cache.AllowSwarm(swarmID, authorPub); err != nil {
				t.Fatalf("AllowSwarm(%s): %v", nodeID, err)
			}
		} else {
			if err := cache.AllowSwarm(swarmID); err != nil {
				t.Fatalf("AllowSwarm(%s): %v", nodeID, err)
			}
		}
	}

	cfg := PacketSwarmConfig{
		NodeID:     nodeID,
		Transport:  ep,
		Cache:      cache,
		SigningKey: signingPriv,
		RouterConfig: PacketRouterConfig{
			RequirePinnedAuthor: len(authorPub) > 0,
		},
		SchedulerConfig: PacketSchedulerConfig{
			LanesPerPeer: 4,
			InitialRTT:   20 * time.Millisecond,
			MinRTO:       60 * time.Millisecond,
			InitialCwnd:  2.0,
			MaxCwnd:      16.0,
			BaseBackoff:  15 * time.Millisecond,
		},
		SeedHoldoff:        300 * time.Millisecond,
		HaveDiscoveryGrace: 20 * time.Millisecond,
	}
	if cfgModifier != nil {
		cfgModifier(&cfg)
	}
	sw, err := NewPacketSwarm(cfg)
	if err != nil {
		_ = cache.Close()
		t.Fatalf("NewPacketSwarm(%s): %v", nodeID, err)
	}
	if len(authorPub) > 0 {
		if err := sw.TrustAuthor(swarmID, "", authorPub); err != nil {
			_ = sw.Close()
			_ = cache.Close()
			t.Fatalf("TrustAuthor(%s): %v", nodeID, err)
		}
	}
	t.Cleanup(func() {
		_ = sw.Close()
		_ = cache.Close()
	})
	return sw
}

func makeDeterministicPayload(size int) ([]byte, string) {
	buf := make([]byte, size)
	for i := range buf {
		buf[i] = byte((i*131 + i/17 + 7) & 0xff)
	}
	sum := sha256.Sum256(buf)
	return buf, hex.EncodeToString(sum[:])
}

func TestPacketSwarm_OneXSeed_FourNodeFanOut(t *testing.T) {
	const (
		swarmID     = "swm-1x-fanout"
		streamID    = "bundle-1x-seed"
		payloadSize = 64 * DefaultPacketMTU // 256 KiB -> 64 packets
	)
	seedPub, seedPriv := genTestEd25519(t)
	payload, wantSHA := makeDeterministicPayload(payloadSize)

	mesh := NewInMemoryPacketMesh(4)
	t.Cleanup(func() { _ = mesh.Close() })

	seed := mustMeshNode(t, mesh, "seed", swarmID, seedPub, seedPriv, nil)
	peers := []string{"n0", "n1", "n2", "n3"}
	nodes := make([]*PacketSwarm, len(peers))
	for i, id := range peers {
		nodes[i] = mustMeshNode(t, mesh, id, swarmID, seedPub, nil, nil)
	}

	// Connect seed -> all 4 nodes AND full P2P mesh among the 4 peers.
	linkOpts := &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond}
	for _, p := range peers {
		mesh.ConnectBidirectional("seed", p, linkOpts)
	}
	for i := 0; i < len(peers); i++ {
		for j := i + 1; j < len(peers); j++ {
			mesh.ConnectBidirectional(peers[i], peers[j], linkOpts)
		}
	}

	// Ensure PacketSwarm satisfies PacketMeshFetcher interface cleanly.
	var fetcher PacketMeshFetcher = seed

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pubRes, err := fetcher.PublishStream(ctx, PublishStreamRequest{
		StreamID:   streamID,
		SwarmID:    swarmID,
		Kind:       PacketKindBundle,
		MTU:        DefaultPacketMTU,
		AuthorPriv: seedPriv,
		Payload:    payload,
		Peers:      peers,
	})
	if err != nil {
		t.Fatalf("PublishStream: %v", err)
	}
	if pubRes.TotalPackets != 64 || pubRes.SeedDataSent != 64 {
		t.Fatalf("expected 64 total packets and 64 (1x) SeedDataSent, got total=%d sent=%d", pubRes.TotalPackets, pubRes.SeedDataSent)
	}

	// Each of the 4 nodes pulls its remaining 48 packets P2P in parallel.
	var wg sync.WaitGroup
	errs := make(chan error, len(nodes))
	results := make([]FetchStreamResult, len(nodes))
	for i, node := range nodes {
		wg.Add(1)
		go func(idx int, sw *PacketSwarm) {
			defer wg.Done()
			var f PacketMeshFetcher = sw
			res, fErr := f.FetchStream(ctx, FetchStreamRequest{
				SwarmID:           swarmID,
				StreamID:          streamID,
				ExpectedAuthorPub: seedPub,
				WaitForSeal:       true,
			})
			if fErr != nil {
				errs <- fmt.Errorf("%s FetchStream: %w", peers[idx], fErr)
				return
			}
			results[idx] = res
		}(i, node)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	for i, res := range results {
		if !res.Verified || res.TotalSHA256 != wantSHA || !bytes.Equal(res.Payload, payload) {
			t.Fatalf("node %s payload verification failed: verified=%v sha=%s want=%s len=%d",
				peers[i], res.Verified, res.TotalSHA256, wantSHA, len(res.Payload))
		}
		if res.Seal == nil || res.Seal.MerkleRoot != pubRes.Seal.MerkleRoot {
			t.Fatalf("node %s seal mismatch: got %+v want %+v", peers[i], res.Seal, pubRes.Seal)
		}
		prog, pErr := nodes[i].StreamProgress(swarmID, streamID)
		if pErr != nil || !prog.VerifiedComplete || !prog.Sealed || prog.ReceivedPackets != 64 || len(prog.MissingRanges) != 0 {
			t.Fatalf("node %s unexpected StreamProgress: %+v err=%v", peers[i], prog, pErr)
		}
		if prog.HaveBitset == nil || prog.HaveBitset.BitCount != 64 {
			t.Fatalf("node %s missing HaveBitset in StreamProgress: %+v", peers[i], prog.HaveBitset)
		}
		if nodes[i].Router().Stats().HavesReceived == 0 {
			t.Fatalf("expected node %s to receive OpPacketHave advertisements from peers", peers[i])
		}
	}

	seedTraffic := mesh.TrafficStats("seed")
	t.Logf("1x-seed 4-node fanout: seed DataFramesSent=%d (1x=%d, 4x=%d)",
		seedTraffic.DataFramesSent, pubRes.TotalPackets, pubRes.TotalPackets*4)
	if seedTraffic.DataFramesSent != pubRes.TotalPackets {
		t.Fatalf("expected seed to upload ~1x (%d OpPacketData frames), got %d (4x would be %d)",
			pubRes.TotalPackets, seedTraffic.DataFramesSent, pubRes.TotalPackets*4)
	}
}

func TestPacketRouter_MultiHopRelay_PartitionedABC_AndLoopSuppression(t *testing.T) {
	t.Run("partitioned_A_B_C_relay", func(t *testing.T) {
		const (
			swarmID     = "swm-relay-abc"
			streamID    = "release-abc"
			payloadSize = 32 * DefaultPacketMTU // 128 KiB -> 32 packets
		)
		pubA, privA := genTestEd25519(t)
		payload, wantSHA := makeDeterministicPayload(payloadSize)

		mesh := NewInMemoryPacketMesh(4)
		t.Cleanup(func() { _ = mesh.Close() })

		nodeA := mustMeshNode(t, mesh, "A", swarmID, pubA, privA, nil)
		nodeB := mustMeshNode(t, mesh, "B", swarmID, pubA, nil, nil)
		nodeC := mustMeshNode(t, mesh, "C", swarmID, pubA, nil, nil)

		// Strict partition: A <-> B <-> C (A has zero direct link to C).
		mesh.ConnectBidirectional("A", "B", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})
		mesh.ConnectBidirectional("B", "C", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})

		if peersA := mesh.AddNode("A").Peers(); slices.Contains(peersA, "C") {
			t.Fatalf("expected A not to reach C directly, peersA=%v", peersA)
		}
		if peersC := mesh.AddNode("C").Peers(); slices.Contains(peersC, "A") {
			t.Fatalf("expected C not to reach A directly, peersC=%v", peersC)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		// A publishes locally and relays ONLY manifest + seal through B; B starts with 0 packets cached
		// and must relay OpPacketWant / OpPacketData across the partitioned A<->B<->C topology.
		mf, pkts, seal, err := PacketizePayload(privA, PacketStreamConfig{
			StreamID: streamID,
			SwarmID:  swarmID,
			Kind:     PacketKindRelease,
			MTU:      DefaultPacketMTU,
		}, payload)
		if err != nil {
			t.Fatalf("PacketizePayload: %v", err)
		}
		if _, err := nodeA.PublishStream(ctx, PublishStreamRequest{
			StreamID:  streamID,
			SwarmID:   swarmID,
			Manifest:  &mf,
			Packets:   pkts,
			Seal:      &seal,
			LocalOnly: true,
		}); err != nil {
			t.Fatalf("A PublishStream: %v", err)
		}
		if err := nodeA.Router().BroadcastManifest(ctx, mf, []string{"B"}, 8); err != nil {
			t.Fatalf("A BroadcastManifest: %v", err)
		}
		if err := nodeA.Router().BroadcastSeal(ctx, seal, []string{"B"}, 8); err != nil {
			t.Fatalf("A BroadcastSeal: %v", err)
		}

		resC, err := nodeC.FetchStream(ctx, FetchStreamRequest{
			SwarmID:           swarmID,
			StreamID:          streamID,
			ExpectedAuthorPub: pubA,
			WaitForSeal:       true,
		})
		if err != nil {
			t.Fatalf("C FetchStream across partitioned A<->B<->C: %v", err)
		}
		if !resC.Verified || resC.TotalSHA256 != wantSHA || !bytes.Equal(resC.Payload, payload) {
			t.Fatalf("C payload mismatch: verified=%v sha=%s want=%s", resC.Verified, resC.TotalSHA256, wantSHA)
		}
		if !slices.Equal(resC.PeersUsed, []string{"B"}) {
			t.Fatalf("expected C to fetch exclusively through relay B, got PeersUsed=%v", resC.PeersUsed)
		}

		bStats := nodeB.Router().Stats()
		t.Logf("B relay stats: verified=%d forwarded=%d wantsFwd=%d",
			bStats.PacketsVerified, bStats.PacketsForwarded, bStats.WantsForwarded)
		if bStats.PacketsVerified < 32 || bStats.PacketsForwarded < 32 || bStats.WantsForwarded == 0 {
			t.Fatalf("expected relay B to forward wants and verify+forward all 32 packets, got %+v", bStats)
		}
	})

	t.Run("cycle_loop_suppression_and_hop_ttl", func(t *testing.T) {
		const (
			swarmID  = "swm-loop-ttl"
			streamID = "stream-loop"
		)
		pubA, privA := genTestEd25519(t)
		payload, wantSHA := makeDeterministicPayload(12 * DefaultPacketMTU)

		mesh := NewInMemoryPacketMesh(4)
		t.Cleanup(func() { _ = mesh.Close() })

		nodeA := mustMeshNode(t, mesh, "A", swarmID, pubA, privA, nil)
		nodeB := mustMeshNode(t, mesh, "B", swarmID, pubA, nil, nil)
		nodeD := mustMeshNode(t, mesh, "D", swarmID, pubA, nil, nil)
		nodeC := mustMeshNode(t, mesh, "C", swarmID, pubA, nil, nil)

		// Triangle cycle A <-> B <-> D <-> A, with C attached only to D.
		mesh.ConnectBidirectional("A", "B", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})
		mesh.ConnectBidirectional("B", "D", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})
		mesh.ConnectBidirectional("D", "A", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})
		mesh.ConnectBidirectional("D", "C", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// 1. Verify HopTTL=1 stops at immediate neighbor and does NOT leak to 2-hop C.
		mfTTL1, _, _, err := PacketizePayload(privA, PacketStreamConfig{
			StreamID: "ttl-1-blocked",
			SwarmID:  swarmID,
			Kind:     PacketKindArtifact,
		}, []byte("ttl1-test"))
		if err != nil {
			t.Fatalf("PacketizePayload(ttl1): %v", err)
		}
		if err := nodeA.Router().BroadcastManifest(ctx, mfTTL1, []string{"B"}, 1); err != nil {
			t.Fatalf("BroadcastManifest(ttl1): %v", err)
		}
		deadline := time.Now().Add(200 * time.Millisecond)
		for time.Now().Before(deadline) {
			if _, ok := nodeB.Router().Manifest(swarmID, "ttl-1-blocked"); ok {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
		if _, ok := nodeB.Router().Manifest(swarmID, "ttl-1-blocked"); !ok {
			t.Fatal("expected 1-hop neighbor B to receive HopTTL=1 manifest")
		}
		time.Sleep(40 * time.Millisecond)
		if _, ok := nodeC.Router().Manifest(swarmID, "ttl-1-blocked"); ok {
			t.Fatal("HopTTL=1 manifest must NOT forward across cycle to C")
		}

		// 2. Verify full fetch across cyclic A<->B<->D<->A -> C suppresses loops cleanly.
		if _, err := nodeA.PublishStream(ctx, PublishStreamRequest{
			StreamID:   streamID,
			SwarmID:    swarmID,
			Kind:       PacketKindArtifact,
			AuthorPriv: privA,
			Payload:    payload,
			Peers:      []string{"B", "D"},
		}); err != nil {
			t.Fatalf("A PublishStream: %v", err)
		}
		resC, err := nodeC.FetchStream(ctx, FetchStreamRequest{
			SwarmID:           swarmID,
			StreamID:          streamID,
			ExpectedAuthorPub: pubA,
			WaitForSeal:       true,
		})
		if err != nil {
			t.Fatalf("C FetchStream across cyclic mesh: %v", err)
		}
		if !resC.Verified || resC.TotalSHA256 != wantSHA || !bytes.Equal(resC.Payload, payload) {
			t.Fatalf("C cyclic payload mismatch")
		}
		totalLoopsSuppressed := nodeA.Router().Stats().LoopsSuppressed +
			nodeB.Router().Stats().LoopsSuppressed +
			nodeD.Router().Stats().LoopsSuppressed
		if totalLoopsSuppressed == 0 {
			t.Fatalf("expected cycle loop suppression count > 0 across A/B/D")
		}
	})
}

func TestPacketMesh_LiveTrickleStreaming_AndSealVerification(t *testing.T) {
	const (
		swarmID  = "swm-live-trickle"
		streamID = "ha-p29-repl-log"
	)
	pubA, privA := genTestEd25519(t)

	mesh := NewInMemoryPacketMesh(4)
	t.Cleanup(func() { _ = mesh.Close() })

	nodeA := mustMeshNode(t, mesh, "A", swarmID, pubA, privA, nil)
	nodeB := mustMeshNode(t, mesh, "B", swarmID, pubA, nil, nil)
	nodeC := mustMeshNode(t, mesh, "C", swarmID, pubA, nil, nil)

	mesh.ConnectBidirectional("A", "B", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})
	mesh.ConnectBidirectional("B", "C", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	subCh, err := nodeC.SubscribePackets(ctx, PacketSubscriptionFilter{
		SwarmID:        swarmID,
		StreamID:       streamID,
		Kinds:          []PacketKind{PacketKindReplLog},
		IncludePayload: true,
	})
	if err != nil {
		t.Fatalf("SubscribePackets: %v", err)
	}

	// Start FetchStream concurrently before packets finish trickling in.
	fetchDone := make(chan FetchStreamResult, 1)
	fetchErr := make(chan error, 1)
	go func() {
		res, fErr := nodeC.FetchStream(ctx, FetchStreamRequest{
			SwarmID:           swarmID,
			StreamID:          streamID,
			ExpectedAuthorPub: pubA,
			WaitForSeal:       true,
		})
		if fErr != nil {
			fetchErr <- fErr
			return
		}
		fetchDone <- res
	}()

	live, err := nodeA.OpenLiveStream(ctx, LiveStreamRequest{
		StreamID:   streamID,
		SwarmID:    swarmID,
		Kind:       PacketKindReplLog,
		MTU:        512,
		AuthorPriv: privA,
	})
	if err != nil {
		t.Fatalf("OpenLiveStream: %v", err)
	}

	var expectedPayload bytes.Buffer
	const numEntries = 8
	receivedSeqs := make(map[uint64][]byte)
	for i := 0; i < numEntries; i++ {
		entry := []byte(fmt.Sprintf("wal-entry-%03d: tx=committed lsn=%d\n", i, i+100))
		expectedPayload.Write(entry)
		if _, err := live.PushPacket(ctx, entry); err != nil {
			t.Fatalf("PushPacket(%d): %v", i, err)
		}
		// Assert C receives the packet live BEFORE Seal() is called.
		waitDeadline := time.NewTimer(2 * time.Second)
		gotEntry := false
		for !gotEntry {
			select {
			case ev := <-subCh:
				if ev.Packet != nil {
					receivedSeqs[ev.Packet.Seq] = slices.Clone(ev.Packet.Payload)
					if len(receivedSeqs) == i+1 {
						gotEntry = true
					}
				}
				if ev.Complete {
					t.Fatalf("unexpected Complete event before Seal() at step %d", i)
				}
			case <-waitDeadline.C:
				t.Fatalf("timed out waiting for live trickle packet %d at C before Seal()", i)
			}
		}
		waitDeadline.Stop()
	}

	// Now seal the live stream and wait for sealed FetchStream + subscriber Complete event.
	wantSeal, err := live.Seal(ctx, "wal catchup sealed")
	if err != nil {
		t.Fatalf("live.Seal: %v", err)
	}

	var gotCompleteEv PacketEvent
	sealDeadline := time.NewTimer(2 * time.Second)
	defer sealDeadline.Stop()
	for !gotCompleteEv.Complete {
		select {
		case ev := <-subCh:
			if ev.Complete {
				gotCompleteEv = ev
			}
		case <-sealDeadline.C:
			t.Fatal("timed out waiting for sealed Complete event on SubscribePackets")
		}
	}
	if gotCompleteEv.Seal == nil || gotCompleteEv.Seal.SealedRootDigest != wantSeal.SealedRootDigest {
		t.Fatalf("subscriber seal mismatch: got %+v want %+v", gotCompleteEv.Seal, wantSeal)
	}

	select {
	case err := <-fetchErr:
		t.Fatalf("FetchStream live trickle failed: %v", err)
	case res := <-fetchDone:
		if !res.Verified || !bytes.Equal(res.Payload, expectedPayload.Bytes()) {
			t.Fatalf("FetchStream live payload mismatch: verified=%v len=%d want=%d",
				res.Verified, len(res.Payload), expectedPayload.Len())
		}
		if res.Seal == nil || res.Seal.ChainTipHash != wantSeal.ChainTipHash || res.Seal.MerkleRoot != wantSeal.MerkleRoot {
			t.Fatalf("FetchStream seal mismatch: got %+v want %+v", res.Seal, wantSeal)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for FetchStream completion after Seal()")
	}
	if bStats := nodeB.Router().Stats(); bStats.PacketsVerified != numEntries {
		t.Fatalf("expected relay B to verify all %d live trickle packets, got %+v", numEntries, bStats)
	}

	// Negative test: tampered PacketStreamSeal must be rejected fail-closed by PacketRouter.
	badSeal := wantSeal.Clone()
	badSeal.StreamID = "tampered-seal-stream"
	badSeal.SealedRootDigest = string(bytes.Repeat([]byte("f"), 64))
	badFrame := MeshPacketFrame{
		Envelope:   NewPacketSealEnvelope("bad-seal-1", time.Now().UnixMilli(), badSeal),
		MsgID:      "bad-seal-1",
		OriginPeer: "A",
		FromPeer:   "A",
		HopTTL:     4,
		RoutePath:  []string{"A"},
	}
	nodeC.Router().HandleDelivery(ctx, MeshPacketDelivery{
		FromPeer: "B",
		Lane:     0,
		Frame:    badFrame,
	})
	if _, ok := nodeC.Router().Seal(swarmID, "tampered-seal-stream"); ok {
		t.Fatal("tampered seal must never be accepted")
	}
	if nodeC.Router().Stats().RejectedPackets == 0 {
		t.Fatal("expected RejectedPackets > 0 after tampered seal")
	}
}

func TestPacketMesh_ByzantineRelayRejection_AndHonestFallback(t *testing.T) {
	t.Run("byzantine_relay_to_receiver_penalized_and_fallback_to_honest", func(t *testing.T) {
		const (
			swarmID  = "swm-byz-direct"
			streamID = "byz-fallback-stream"
		)
		pubA, privA := genTestEd25519(t)
		_, evilPriv := genTestEd25519(t)
		payload, wantSHA := makeDeterministicPayload(24 * DefaultPacketMTU)

		mesh := NewInMemoryPacketMesh(4)
		t.Cleanup(func() { _ = mesh.Close() })

		nodeA := mustMeshNode(t, mesh, "A", swarmID, pubA, privA, nil)
		nodeEvil := mustMeshNode(t, mesh, "B_evil", swarmID, pubA, nil, nil)
		nodeHonest := mustMeshNode(t, mesh, "B_honest", swarmID, pubA, nil, nil)
		nodeC := mustMeshNode(t, mesh, "C", swarmID, pubA, nil, func(cfg *PacketSwarmConfig) {
			cfg.SchedulerConfig.ByzantineQuarantineThreshold = 3
			cfg.SchedulerConfig.BaseBackoff = 15 * time.Millisecond
		})

		// A connects to B_evil and B_honest; C connects to B_evil (1ms faster!) and B_honest (4ms).
		mesh.ConnectBidirectional("A", "B_evil", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})
		mesh.ConnectBidirectional("A", "B_honest", &InMemoryMeshLinkOptions{Latency: 2 * time.Millisecond})
		mesh.ConnectBidirectional("C", "B_evil", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})
		mesh.ConnectBidirectional("C", "B_honest", &InMemoryMeshLinkOptions{Latency: 4 * time.Millisecond})

		var tamperedCount atomic.Uint64
		// Inject Byzantine corruption on B_evil -> C: corrupt payload, spoof Ed25519 signature, or corrupt Merkle proof.
		mesh.SetInterceptor("B_evil", "C", func(_, _ string, _ int, frame MeshPacketFrame) (MeshPacketFrame, bool) {
			if frame.Envelope.NectereOp != OpPacketData || frame.Envelope.Packet == nil {
				return frame, true
			}
			n := tamperedCount.Add(1)
			bad := frame.Clone()
			switch n % 3 {
			case 0:
				// Corrupt payload bytes (digest mismatch)
				if len(bad.Envelope.Packet.Payload) > 0 {
					bad.Envelope.Packet.Payload[0] ^= 0xff
				}
			case 1:
				// Forge signature with rogue Ed25519 key
				forged, err := SignPacket(evilPriv, SignedPacket{
					Version:        PacketWireVersion,
					StreamID:       bad.Envelope.Packet.StreamID,
					SwarmID:        bad.Envelope.Packet.SwarmID,
					Kind:           bad.Envelope.Packet.Kind,
					Seq:            bad.Envelope.Packet.Seq,
					Total:          bad.Envelope.Packet.Total,
					PrevPacketHash: bad.Envelope.Packet.PrevPacketHash,
					Payload:        bad.Envelope.Packet.Payload,
				})
				if err == nil {
					forged.MerkleProof = bad.Envelope.Packet.MerkleProof.Clone()
					bad.Envelope.Packet = &forged
				}
			case 2:
				// Tamper Merkle inclusion proof sibling
				if bad.Envelope.Packet.MerkleProof != nil && len(bad.Envelope.Packet.MerkleProof.Siblings) > 0 {
					bad.Envelope.Packet.MerkleProof.Siblings[0] = hex.EncodeToString(bytes.Repeat([]byte{0xab}, 32))
				} else {
					bad.Envelope.Packet.Signature[0] ^= 0x55
				}
			}
			return bad, true
		})

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		if _, err := nodeA.PublishStream(ctx, PublishStreamRequest{
			StreamID:   streamID,
			SwarmID:    swarmID,
			Kind:       PacketKindWork,
			AuthorPriv: privA,
			Payload:    payload,
			Peers:      []string{"B_evil", "B_honest"},
		}); err != nil {
			t.Fatalf("A PublishStream: %v", err)
		}

		res, err := nodeC.FetchStream(ctx, FetchStreamRequest{
			SwarmID:           swarmID,
			StreamID:          streamID,
			ExpectedAuthorPub: pubA,
			WaitForSeal:       true,
		})
		if err != nil {
			t.Fatalf("C FetchStream with Byzantine B_evil: %v", err)
		}
		if !res.Verified || res.TotalSHA256 != wantSHA || !bytes.Equal(res.Payload, payload) {
			t.Fatalf("C verification failed after Byzantine rejection: verified=%v", res.Verified)
		}
		if tamperedCount.Load() == 0 || res.RejectedPackets == 0 {
			t.Fatalf("expected Byzantine rejections > 0, tampered=%d rejected=%d", tamperedCount.Load(), res.RejectedPackets)
		}
		if !slices.Contains(res.PeersUsed, "B_honest") {
			t.Fatalf("expected honest fallback onto B_honest, got PeersUsed=%v", res.PeersUsed)
		}
		if nodeC.Router().Stats().RejectedPackets == 0 {
			t.Fatalf("expected router RejectedPackets > 0 on C")
		}
		_ = nodeEvil
		_ = nodeHonest
	})

	t.Run("byzantine_upstream_behind_honest_relay_failover", func(t *testing.T) {
		const (
			swarmID  = "swm-byz-upstream"
			streamID = "byz-upstream-stream"
		)
		pubA, privA := genTestEd25519(t)
		payload, wantSHA := makeDeterministicPayload(16 * DefaultPacketMTU)

		mesh := NewInMemoryPacketMesh(4)
		t.Cleanup(func() { _ = mesh.Close() })

		// Topology: C <-> B_honest <-> {A_evil, A_honest}
		nodeAEvil := mustMeshNode(t, mesh, "A_evil", swarmID, pubA, privA, nil)
		nodeAHonest := mustMeshNode(t, mesh, "A_honest", swarmID, pubA, privA, nil)
		nodeB := mustMeshNode(t, mesh, "B_honest", swarmID, pubA, nil, func(cfg *PacketSwarmConfig) {
			cfg.RouterConfig.ByzantineQuarantineThreshold = 2
		})
		nodeC := mustMeshNode(t, mesh, "C", swarmID, pubA, nil, nil)

		mesh.ConnectBidirectional("A_evil", "B_honest", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})
		mesh.ConnectBidirectional("A_honest", "B_honest", &InMemoryMeshLinkOptions{Latency: 3 * time.Millisecond})
		mesh.ConnectBidirectional("B_honest", "C", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		// Pre-populate A_honest and A_evil locally with the exact same signed stream.
		mf, pkts, seal, err := PacketizePayload(privA, PacketStreamConfig{
			StreamID: streamID,
			SwarmID:  swarmID,
			Kind:     PacketKindArtifact,
		}, payload)
		if err != nil {
			t.Fatalf("PacketizePayload: %v", err)
		}
		if _, err := nodeAHonest.PublishStream(ctx, PublishStreamRequest{
			StreamID: streamID, SwarmID: swarmID, Manifest: &mf, Packets: pkts, Seal: &seal, LocalOnly: true,
		}); err != nil {
			t.Fatalf("A_honest PublishStream: %v", err)
		}
		// Seed A_evil locally and broadcast manifest + Have from A_evil first so B_honest tries A_evil first.
		if _, err := nodeAEvil.PublishStream(ctx, PublishStreamRequest{
			StreamID: streamID, SwarmID: swarmID, Manifest: &mf, Packets: pkts, Seal: &seal, LocalOnly: true,
		}); err != nil {
			t.Fatalf("A_evil PublishStream: %v", err)
		}

		// Corrupt every OpPacketData leaving A_evil -> B_honest.
		var evilInjected atomic.Uint64
		mesh.SetInterceptor("A_evil", "B_honest", func(_, _ string, _ int, frame MeshPacketFrame) (MeshPacketFrame, bool) {
			if frame.Envelope.NectereOp == OpPacketData && frame.Envelope.Packet != nil {
				evilInjected.Add(1)
				bad := frame.Clone()
				bad.Envelope.Packet.Payload[0] ^= 0xff
				return bad, true
			}
			return frame, true
		})

		// Broadcast manifest + Have from A_evil and A_honest to B_honest.
		if err := nodeAEvil.Router().BroadcastManifest(ctx, mf, []string{"B_honest"}, 8); err != nil {
			t.Fatalf("BroadcastManifest: %v", err)
		}
		if err := nodeAEvil.Router().BroadcastSeal(ctx, seal, []string{"B_honest"}, 8); err != nil {
			t.Fatalf("BroadcastSeal: %v", err)
		}
		if err := nodeAEvil.Router().BroadcastHave(ctx, swarmID, streamID, 16, BitsetEncodingAuto, []string{"B_honest"}); err != nil {
			t.Fatalf("A_evil BroadcastHave: %v", err)
		}
		if err := nodeAHonest.Router().BroadcastHave(ctx, swarmID, streamID, 16, BitsetEncodingAuto, []string{"B_honest"}); err != nil {
			t.Fatalf("A_honest BroadcastHave: %v", err)
		}

		// Give Have frames a moment to reach B_honest so A_evil (alphabetically first) is tried and rejected.
		time.Sleep(15 * time.Millisecond)

		resC, err := nodeC.FetchStream(ctx, FetchStreamRequest{
			SwarmID:           swarmID,
			StreamID:          streamID,
			ExpectedAuthorPub: pubA,
			WaitForSeal:       true,
		})
		if err != nil {
			t.Fatalf("C FetchStream across B_honest failover: %v", err)
		}
		if !resC.Verified || resC.TotalSHA256 != wantSHA || !bytes.Equal(resC.Payload, payload) {
			t.Fatalf("C payload verification failed")
		}
		// B_honest must reject A_evil's corrupt packets BEFORE caching or forwarding to C!
		if nodeC.Router().Stats().RejectedPackets != 0 {
			t.Fatalf("expected C to see 0 corrupt packets because B_honest rejected upstream fail-closed, got %d",
				nodeC.Router().Stats().RejectedPackets)
		}
		bStats := nodeB.Router().Stats()
		t.Logf("B_honest upstream failover stats: rejected=%d failovers=%d evilInjected=%d",
			bStats.RejectedPackets, bStats.UpstreamFailovers, evilInjected.Load())
		if bStats.RejectedPackets == 0 || bStats.UpstreamFailovers == 0 {
			t.Fatalf("expected B_honest to reject A_evil and failover upstream, got %+v", bStats)
		}
		if !nodeB.Router().IsPeerQuarantined("A_evil") {
			t.Fatalf("expected B_honest to quarantine A_evil after repeated Byzantine rejections")
		}
	})
}

func TestPacketMesh_K4Striping_AndHedgedTailStealing(t *testing.T) {
	const (
		swarmID  = "swm-hedged-k4"
		streamID = "hedged-stream"
	)
	pubSeed, privSeed := genTestEd25519(t)
	payload, wantSHA := makeDeterministicPayload(40 * DefaultPacketMTU)

	mesh := NewInMemoryPacketMesh(4)
	t.Cleanup(func() { _ = mesh.Close() })

	fast := mustMeshNode(t, mesh, "fast", swarmID, pubSeed, privSeed, nil)
	slow := mustMeshNode(t, mesh, "slow", swarmID, pubSeed, privSeed, nil)
	rx := mustMeshNode(t, mesh, "rx", swarmID, pubSeed, nil, func(cfg *PacketSwarmConfig) {
		cfg.SchedulerConfig = PacketSchedulerConfig{
			LanesPerPeer:       4,
			InitialRTT:         4 * time.Millisecond,
			MinRTO:             40 * time.Millisecond,
			InitialCwnd:        2.0,
			MaxCwnd:            16.0,
			HedgeRTTMultiplier: 2.0,
			MaxHedgesPerChunk:  2,
			BaseBackoff:        20 * time.Millisecond,
		}
	})

	mesh.ConnectBidirectional("rx", "fast", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})
	mesh.ConnectBidirectional("rx", "slow", &InMemoryMeshLinkOptions{Latency: 35 * time.Millisecond})

	// Drop half of slow's replies and observe K=4 lane striping on fast.
	var slowReplyCount atomic.Uint64
	mesh.SetInterceptor("slow", "rx", func(_, _ string, _ int, frame MeshPacketFrame) (MeshPacketFrame, bool) {
		if frame.Envelope.NectereOp == OpPacketData {
			if slowReplyCount.Add(1)%2 == 1 {
				return frame, false
			}
		}
		return frame, true
	})

	var laneCounts [4]atomic.Uint64
	mesh.SetInterceptor("rx", "fast", func(_, _ string, lane int, frame MeshPacketFrame) (MeshPacketFrame, bool) {
		if frame.Envelope.NectereOp == OpPacketWant && lane >= 0 && lane < 4 {
			laneCounts[lane].Add(1)
		}
		return frame, true
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	mf, pkts, seal, err := PacketizePayload(privSeed, PacketStreamConfig{
		StreamID: streamID,
		SwarmID:  swarmID,
		Kind:     PacketKindBundle,
	}, payload)
	if err != nil {
		t.Fatalf("PacketizePayload: %v", err)
	}
	if _, err := fast.PublishStream(ctx, PublishStreamRequest{
		StreamID: streamID, SwarmID: swarmID, Manifest: &mf, Packets: pkts, Seal: &seal, LocalOnly: true,
	}); err != nil {
		t.Fatalf("fast PublishStream: %v", err)
	}
	if _, err := slow.PublishStream(ctx, PublishStreamRequest{
		StreamID: streamID, SwarmID: swarmID, Manifest: &mf, Packets: pkts, Seal: &seal, LocalOnly: true,
	}); err != nil {
		t.Fatalf("slow PublishStream: %v", err)
	}

	_ = fast.Router().BroadcastManifest(ctx, mf, []string{"rx"}, 4)
	_ = fast.Router().BroadcastSeal(ctx, seal, []string{"rx"}, 4)
	_ = fast.Router().BroadcastHave(ctx, swarmID, streamID, 40, BitsetEncodingRLE, []string{"rx"})
	_ = slow.Router().BroadcastHave(ctx, swarmID, streamID, 40, BitsetEncodingBitset, []string{"rx"})

	res, err := rx.FetchStream(ctx, FetchStreamRequest{
		SwarmID:           swarmID,
		StreamID:          streamID,
		ExpectedAuthorPub: pubSeed,
		WaitForSeal:       true,
	})
	if err != nil {
		t.Fatalf("rx FetchStream: %v", err)
	}
	if !res.Verified || res.TotalSHA256 != wantSHA || !bytes.Equal(res.Payload, payload) {
		t.Fatalf("rx payload mismatch")
	}

	// Verify K=4 lane striping on rx -> fast Want traffic and majority fast delivery.
	fastStats := mesh.TrafficStats("fast")
	if fastStats.DataFramesSent < 20 {
		t.Fatalf("expected fast peer to deliver majority of chunks, got %d", fastStats.DataFramesSent)
	}
	for lane := range 4 {
		if laneCounts[lane].Load() == 0 {
			t.Fatalf("expected K=4 lane %d to carry Want traffic to fast peer, counts=[%d,%d,%d,%d]",
				lane, laneCounts[0].Load(), laneCounts[1].Load(), laneCounts[2].Load(), laneCounts[3].Load())
		}
	}
	t.Logf("K4 + hedge stats: fastData=%d slowData=%d hedges=%d lanes=[%d,%d,%d,%d]",
		fastStats.DataFramesSent, mesh.TrafficStats("slow").DataFramesSent, res.HedgesIssued,
		laneCounts[0].Load(), laneCounts[1].Load(), laneCounts[2].Load(), laneCounts[3].Load())
}

func TestPacketMesh_SubscribePackets_FilterReplayAndCancel(t *testing.T) {
	const swarmID = "swm-sub-test"
	pub, priv := genTestEd25519(t)
	mesh := NewInMemoryPacketMesh(4)
	t.Cleanup(func() { _ = mesh.Close() })

	node := mustMeshNode(t, mesh, "solo", swarmID, pub, priv, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Publish one bundle stream before subscribing with ReplayExisting=true.
	payload, _ := makeDeterministicPayload(4 * DefaultPacketMTU)
	if _, err := node.PublishStream(ctx, PublishStreamRequest{
		StreamID:   "replay-bundle",
		SwarmID:    swarmID,
		Kind:       PacketKindBundle,
		AuthorPriv: priv,
		Payload:    payload,
	}); err != nil {
		t.Fatalf("PublishStream: %v", err)
	}

	subCtx, subCancel := context.WithCancel(ctx)
	ch, err := node.SubscribePackets(subCtx, PacketSubscriptionFilter{
		SwarmID:        swarmID,
		StreamID:       "replay-bundle",
		Kinds:          []PacketKind{PacketKindBundle},
		IncludePayload: false,
		ReplayExisting: true,
	})
	if err != nil {
		t.Fatalf("SubscribePackets: %v", err)
	}

	var gotManifest, gotComplete bool
	var packetCount int
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	for !gotComplete {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatal("subscription channel closed unexpectedly before replay finished")
			}
			if ev.Manifest != nil {
				gotManifest = true
			}
			if ev.Packet != nil {
				packetCount++
				if len(ev.Packet.Payload) != 0 {
					t.Fatalf("expected IncludePayload=false to omit payload bytes, got %d", len(ev.Packet.Payload))
				}
			}
			if ev.Complete && ev.Seal != nil {
				gotComplete = true
			}
		case <-deadline.C:
			t.Fatalf("timed out waiting for replay events (manifest=%v pkts=%d complete=%v)",
				gotManifest, packetCount, gotComplete)
		}
	}
	if !gotManifest || packetCount != 4 {
		t.Fatalf("unexpected replay summary: manifest=%v packetCount=%d", gotManifest, packetCount)
	}

	subCancel()
	select {
	case _, ok := <-ch:
		for ok {
			_, ok = <-ch
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected subscription channel to close cleanly on ctx cancellation")
	}
}

func TestPacketMesh_ConcurrentChaosRace(t *testing.T) {
	const (
		swarmID  = "swm-chaos-race"
		numPeers = 4
		numTrees = 4
	)
	pub, priv := genTestEd25519(t)
	mesh := NewInMemoryPacketMesh(4)
	t.Cleanup(func() { _ = mesh.Close() })

	seed := mustMeshNode(t, mesh, "seed", swarmID, pub, priv, nil)
	peers := make([]*PacketSwarm, numPeers)
	peerIDs := make([]string, numPeers)
	for i := range numPeers {
		peerIDs[i] = fmt.Sprintf("peer-%d", i)
		peers[i] = mustMeshNode(t, mesh, peerIDs[i], swarmID, pub, nil, nil)
	}

	// Connect mesh with 10% packet drop rate to exercise concurrent timeout/retransmit & K=4 striping under -race.
	noisy := &InMemoryMeshLinkOptions{
		Latency:  1 * time.Millisecond,
		Jitter:   2 * time.Millisecond,
		DropRate: 0.10,
	}
	reliable := &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond}
	for _, p := range peerIDs {
		mesh.ConnectBidirectional("seed", p, reliable)
	}
	for i := 0; i < numPeers; i++ {
		for j := i + 1; j < numPeers; j++ {
			mesh.ConnectBidirectional(peerIDs[i], peerIDs[j], noisy)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	errCh := make(chan error, numTrees*(numPeers+1))

	for sIdx := range numTrees {
		streamID := fmt.Sprintf("chaos-stream-%d", sIdx)
		payload, wantSHA := makeDeterministicPayload(16 * DefaultPacketMTU)

		wg.Add(1 + numPeers)
		go func(id string, body []byte, shaWant string) {
			defer wg.Done()
			if _, err := seed.PublishStream(ctx, PublishStreamRequest{
				StreamID:   id,
				SwarmID:    swarmID,
				Kind:       PacketKindArtifact,
				AuthorPriv: priv,
				Payload:    body,
				Peers:      peerIDs,
			}); err != nil {
				for range numPeers {
					wg.Done()
				}
				errCh <- fmt.Errorf("publish %s: %w", id, err)
				return
			}
			for _, peer := range peers {
				go func(sw *PacketSwarm) {
					defer wg.Done()
					res, err := sw.FetchStream(ctx, FetchStreamRequest{
						SwarmID:           swarmID,
						StreamID:          id,
						ExpectedAuthorPub: pub,
						WaitForSeal:       true,
					})
					if err != nil {
						errCh <- fmt.Errorf("fetch %s on %s: %w", id, sw.nodeID, err)
						return
					}
					if !res.Verified || res.TotalSHA256 != shaWant || !bytes.Equal(res.Payload, body) {
						errCh <- fmt.Errorf("verify %s on %s failed", id, sw.nodeID)
					}
					_, _ = sw.StreamProgress(swarmID, id)
				}(peer)
			}
		}(streamID, payload, wantSHA)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

type recordedWantSend struct {
	peer      string
	lane      int
	attemptID uint64
	seqs      []uint64
}

type failingWantTransport struct {
	MeshPacketTransport
	mu        sync.Mutex
	failPeer  string
	failErr   error
	sentWants []recordedWantSend
}

func (w *failingWantTransport) Send(ctx context.Context, peerID string, lane int, frame MeshPacketFrame) error {
	if frame.Envelope.NectereOp == OpPacketWant && frame.Envelope.Want != nil {
		var seqs []uint64
		for _, r := range frame.Envelope.Want.Ranges {
			for seq := r.Start; seq < r.End; seq++ {
				seqs = append(seqs, seq)
			}
		}
		w.mu.Lock()
		w.sentWants = append(w.sentWants, recordedWantSend{
			peer:      peerID,
			lane:      lane,
			attemptID: frame.AttemptID,
			seqs:      seqs,
		})
		shouldFail := w.failPeer != "" && peerID == w.failPeer
		failErr := w.failErr
		w.mu.Unlock()
		if shouldFail {
			return failErr
		}
	}
	return w.MeshPacketTransport.Send(ctx, peerID, lane, frame)
}

func TestPacketSwarm_DropRecoveryAndAttemptTracking(t *testing.T) {
	t.Run("stale_scheduler_migration_drops_excess_and_orphans_cleanly", func(t *testing.T) {
		const (
			swarmID  = "swm-migrate"
			streamID = "stream-migrate"
		)
		pub, _ := genTestEd25519(t)
		mesh := NewInMemoryPacketMesh(4)
		t.Cleanup(func() { _ = mesh.Close() })

		rx := mustMeshNode(t, mesh, "rx", swarmID, pub, nil, func(cfg *PacketSwarmConfig) {
			cfg.SchedulerConfig = PacketSchedulerConfig{
				LanesPerPeer: 4,
				InitialRTT:   10 * time.Millisecond,
				MinRTO:       50 * time.Millisecond,
				InitialCwnd:  1.0,
				MaxCwnd:      8.0,
				BaseBackoff:  15 * time.Millisecond,
			}
		})
		_ = mustMeshNode(t, mesh, "peerA", swarmID, pub, nil, nil)
		mesh.ConnectBidirectional("rx", "peerA", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})

		fc := newFetchCoordinator(rx, FetchStreamRequest{SwarmID: swarmID, StreamID: streamID}, newFetchObserver())
		base := time.Now().UTC()
		sched := fc.ensurePeerScheduler("peerA", base)

		// Ramp cwnd above fresh InitialCwnd (4 total across 4 lanes) by completing 8 warm-up chunks.
		for seq := uint64(100); seq < 108; seq++ {
			if !sched.EnqueueChunk(seq, DefaultPacketMTU) {
				t.Fatalf("warmup enqueue %d failed", seq)
			}
			got := sched.NextAssignments(base, 1)
			if len(got) != 1 {
				t.Fatalf("warmup assign %d got %d", seq, len(got))
			}
			if res := sched.MarkAck(got[0].AttemptID, base.Add(2*time.Millisecond)); !res.Accepted {
				t.Fatalf("warmup ack %d rejected: %+v", seq, res)
			}
		}

		// Dispatch 6 live attempts onto ramped peerA (exceeds fresh InitialCwnd capacity of 4).
		for seq := uint64(0); seq < 6; seq++ {
			t0 := base.Add(3*time.Millisecond + time.Duration(seq+1)*100*time.Microsecond)
			if !sched.EnqueueChunk(seq, DefaultPacketMTU) {
				t.Fatalf("live enqueue %d failed", seq)
			}
			got := sched.NextAssignments(t0, 1)
			if len(got) != 1 || got[0].ChunkSeq != seq {
				t.Fatalf("live assign %d unexpected: %+v", seq, got)
			}
			a := got[0]
			att := &activeFetchAttempt{
				attemptID:    a.AttemptID,
				seq:          seq,
				peerID:       "peerA",
				lane:         a.Lane,
				dispatchedAt: t0,
				pathSRTT:     a.PathSRTT,
			}
			fc.peerAttemptMeta[peerAttemptKey{peerID: "peerA", attemptID: a.AttemptID}] = att
			fc.activeBySeq[seq] = append(fc.activeBySeq[seq], att)
		}

		// Inject verified (seq 6) and rejected (seq 7) orphans plus stale pending seq 6.
		orphanVerified := &activeFetchAttempt{attemptID: 9001, seq: 6, peerID: "peerA", lane: 0, dispatchedAt: base}
		fc.peerAttemptMeta[peerAttemptKey{peerID: "peerA", attemptID: 9001}] = orphanVerified
		fc.activeBySeq[6] = []*activeFetchAttempt{orphanVerified}
		fc.verifiedSeqs[6] = true

		orphanRejected := &activeFetchAttempt{attemptID: 9002, seq: 7, peerID: "peerA", lane: 1, dispatchedAt: base}
		fc.peerAttemptMeta[peerAttemptKey{peerID: "peerA", attemptID: 9002}] = orphanRejected
		fc.activeBySeq[7] = []*activeFetchAttempt{orphanRejected}
		fc.rejectedByPeer["peerA"] = map[uint64]bool{7: true}

		sched.EnqueueChunk(6, DefaultPacketMTU)
		fc.recordRequeued("peerA", []uint64{6})

		fresh := fc.cleanPeerSchedulerForSeq("peerA", 10, true, base.Add(10*time.Millisecond))
		if fresh.PendingCount() != 0 {
			t.Fatalf("expected fresh PendingCount=0 after rebuild, got %d", fresh.PendingCount())
		}
		if len(fc.activeBySeq[6]) != 0 || len(fc.activeBySeq[7]) != 0 {
			t.Fatalf("expected verified/rejected orphans cleared from activeBySeq, got seq6=%d seq7=%d",
				len(fc.activeBySeq[6]), len(fc.activeBySeq[7]))
		}
		// Only 4 newest attempts (seq 2..5) fit fresh InitialCwnd=1.0*4=4; seq 0..1 must be cleanly removed.
		for seq := uint64(0); seq < 2; seq++ {
			if len(fc.activeBySeq[seq]) != 0 {
				t.Fatalf("expected unmigrated attempt seq %d removed from activeBySeq, got %+v", seq, fc.activeBySeq[seq])
			}
		}
		if len(fc.peerAttemptMeta) != 4 {
			t.Fatalf("expected 4 surviving peerAttemptMeta entries, got %d", len(fc.peerAttemptMeta))
		}
		for seq := uint64(2); seq < 6; seq++ {
			atts := fc.activeBySeq[seq]
			if len(atts) != 1 {
				t.Fatalf("expected 1 surviving attempt for seq %d, got %d", seq, len(atts))
			}
			att := atts[0]
			if fc.peerAttemptMeta[peerAttemptKey{peerID: "peerA", attemptID: att.attemptID}] != att {
				t.Fatalf("peerAttemptMeta mismatch for seq %d attempt %d", seq, att.attemptID)
			}
			ack := fresh.MarkAck(att.attemptID, base.Add(12*time.Millisecond))
			if !ack.Accepted || ack.ChunkSeq != seq {
				t.Fatalf("expected fresh MarkAck(seq=%d, id=%d) accepted with matching seq, got %+v",
					seq, att.attemptID, ack)
			}
		}
	})

	t.Run("cross_peer_attempt_id_isolation", func(t *testing.T) {
		const (
			swarmID  = "swm-cross-id"
			streamID = "stream-cross-id"
		)
		pub, _ := genTestEd25519(t)
		mesh := NewInMemoryPacketMesh(4)
		t.Cleanup(func() { _ = mesh.Close() })

		rx := mustMeshNode(t, mesh, "rx", swarmID, pub, nil, func(cfg *PacketSwarmConfig) {
			cfg.SchedulerConfig = PacketSchedulerConfig{
				LanesPerPeer: 4,
				InitialRTT:   10 * time.Millisecond,
				MinRTO:       40 * time.Millisecond,
				InitialCwnd:  2.0,
			}
		})
		_ = mustMeshNode(t, mesh, "peerA", swarmID, pub, nil, nil)
		_ = mustMeshNode(t, mesh, "peerB", swarmID, pub, nil, nil)
		mesh.ConnectBidirectional("rx", "peerA", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})
		mesh.ConnectBidirectional("rx", "peerB", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})

		fc := newFetchCoordinator(rx, FetchStreamRequest{SwarmID: swarmID, StreamID: streamID}, newFetchObserver())
		base := time.Now().UTC()

		enq := func(peer string, a PacketAssignment) {
			att := &activeFetchAttempt{
				attemptID:    a.AttemptID,
				seq:          a.ChunkSeq,
				peerID:       peer,
				lane:         a.Lane,
				dispatchedAt: a.DispatchedAt,
				pathSRTT:     a.PathSRTT,
			}
			fc.peerAttemptMeta[peerAttemptKey{peerID: peer, attemptID: a.AttemptID}] = att
			fc.activeBySeq[a.ChunkSeq] = append(fc.activeBySeq[a.ChunkSeq], att)
		}
		if !fc.assignPeerChunk("peerA", 0, DefaultPacketMTU, base, enq) {
			t.Fatal("assign peerA seq 0 failed")
		}
		if !fc.assignPeerChunk("peerB", 1, DefaultPacketMTU, base.Add(30*time.Millisecond), enq) {
			t.Fatal("assign peerB seq 1 failed")
		}
		if len(fc.peerAttemptMeta) != 2 {
			t.Fatalf("expected 2 distinct peerAttemptMeta entries despite AttemptID=1 on both peers, got %d", len(fc.peerAttemptMeta))
		}

		fc.sweepSchedulerTimeouts(base.Add(50 * time.Millisecond))
		if len(fc.activeBySeq[0]) != 0 {
			t.Fatalf("expected timed-out peerA seq 0 cleared, got %+v", fc.activeBySeq[0])
		}
		if len(fc.activeBySeq[1]) != 1 || fc.activeBySeq[1][0].peerID != "peerB" {
			t.Fatalf("expected peerB seq 1 unaffected by peerA timeout, got %+v", fc.activeBySeq[1])
		}
	})

	t.Run("mid_pass_rebuild_renumbering_and_sendwant_failure", func(t *testing.T) {
		const (
			swarmID  = "swm-midpass"
			streamID = "stream-midpass"
		)
		pub, priv := genTestEd25519(t)

		runScenario := func(failSend bool) {
			mesh := NewInMemoryPacketMesh(4)
			t.Cleanup(func() { _ = mesh.Close() })

			epRx := mesh.AddNode("rx")
			wantWrap := &failingWantTransport{
				MeshPacketTransport: epRx,
				failErr:             ErrMeshPeerUnreachable,
			}
			if failSend {
				wantWrap.failPeer = "peerA"
			}

			cache, err := NewPacketCache(PacketCacheConfig{
				DisableDiskSpill: true,
				EnforceSwarmACL:  true,
				RequireSwarmID:   true,
			})
			if err != nil {
				t.Fatalf("NewPacketCache: %v", err)
			}
			t.Cleanup(func() { _ = cache.Close() })
			if err := cache.AllowSwarm(swarmID, pub); err != nil {
				t.Fatalf("AllowSwarm: %v", err)
			}
			rx, err := NewPacketSwarm(PacketSwarmConfig{
				NodeID:    "rx",
				Transport: wantWrap,
				Cache:     cache,
				SchedulerConfig: PacketSchedulerConfig{
					LanesPerPeer: 4,
					InitialRTT:   20 * time.Millisecond,
					MinRTO:       60 * time.Millisecond,
					InitialCwnd:  1.0, // fresh rebuild capacity = 4 across 4 lanes
					MaxCwnd:      8.0,
				},
				SeedHoldoff:        300 * time.Millisecond,
				HaveDiscoveryGrace: 20 * time.Millisecond,
			})
			if err != nil {
				t.Fatalf("NewPacketSwarm: %v", err)
			}
			t.Cleanup(func() { _ = rx.Close() })
			if err := rx.TrustAuthor(swarmID, "", pub); err != nil {
				t.Fatalf("TrustAuthor: %v", err)
			}

			peerA := mustMeshNode(t, mesh, "peerA", swarmID, pub, priv, nil)
			peerB := mustMeshNode(t, mesh, "peerB", swarmID, pub, priv, nil)
			mesh.ConnectBidirectional("rx", "peerA", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})
			mesh.ConnectBidirectional("rx", "peerB", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})

			payload, _ := makeDeterministicPayload(16 * DefaultPacketMTU)
			mf, _, _, err := PacketizePayload(priv, PacketStreamConfig{
				StreamID: streamID,
				SwarmID:  swarmID,
				Kind:     PacketKindArtifact,
			}, payload)
			if err != nil {
				t.Fatalf("PacketizePayload: %v", err)
			}
			if err := rx.Router().RegisterLocalManifest(swarmID, mf, pub); err != nil {
				t.Fatalf("RegisterLocalManifest: %v", err)
			}

			// Advertise seqs 1..5 and 7 on peerA, and seq 6 only on peerB.
			haveA, err := NewPacketHaveBitset(streamID, swarmID, 0, 16, []uint64{1, 2, 3, 4, 5, 7})
			if err != nil {
				t.Fatalf("NewPacketHaveBitset(A): %v", err)
			}
			haveB, err := NewPacketHaveBitset(streamID, swarmID, 0, 16, []uint64{6})
			if err != nil {
				t.Fatalf("NewPacketHaveBitset(B): %v", err)
			}
			rx.Router().HandleDelivery(context.Background(), MeshPacketDelivery{
				FromPeer: "peerA",
				Frame: MeshPacketFrame{
					Envelope:  NewPacketHaveEnvelope("h-a", time.Now().UnixMilli(), haveA),
					MsgID:     "h-a",
					HopTTL:    1,
					RoutePath: []string{"peerA"},
				},
			})
			rx.Router().HandleDelivery(context.Background(), MeshPacketDelivery{
				FromPeer: "peerB",
				Frame: MeshPacketFrame{
					Envelope:  NewPacketHaveEnvelope("h-b", time.Now().UnixMilli(), haveB),
					MsgID:     "h-b",
					HopTTL:    1,
					RoutePath: []string{"peerB"},
				},
			})
			_ = peerA
			_ = peerB

			fc := newFetchCoordinator(rx, FetchStreamRequest{SwarmID: swarmID, StreamID: streamID}, newFetchObserver())
			base := time.Now().UTC()
			schedA := fc.ensurePeerScheduler("peerA", base)

			// Ramp peerA cwnd >= 2 per lane (8 slots) so Phase 1 can dispatch 5 items (1..5),
			// then inject stale pending seq 6 on peerA so peerB claiming 6 triggers mid-pass rebuild on 7.
			for seq := uint64(100); seq < 108; seq++ {
				schedA.EnqueueChunk(seq, DefaultPacketMTU)
				got := schedA.NextAssignments(base, 1)
				if len(got) != 1 {
					t.Fatalf("warmup assign %d failed", seq)
				}
				_ = schedA.MarkAck(got[0].AttemptID, base.Add(2*time.Millisecond))
			}
			schedA.EnqueueChunk(6, DefaultPacketMTU)
			fc.recordRequeued("peerA", []uint64{6})

			passNow := base.Add(10 * time.Millisecond)
			fc.dispatchPendingAndHedges(context.Background(), []uint64{1, 2, 3, 4, 5, 6, 7}, &mf, passNow)

			if failSend {
				// On SendWant failure to peerA, all surviving peerA attempts must be removed and MarkedLost.
				for seq := uint64(1); seq <= 5; seq++ {
					if len(fc.activeBySeq[seq]) != 0 {
						t.Fatalf("expected seq %d cleared on SendWant failure, got %+v", seq, fc.activeBySeq[seq])
					}
				}
				if fc.peerScheds["peerA"].InFlightCount() != 0 {
					t.Fatalf("expected peerA InFlightCount=0 after SendWant failure, got %d",
						fc.peerScheds["peerA"].InFlightCount())
				}
				for seq := uint64(1); seq <= 4; seq++ {
					if !fc.peerRequeued["peerA"][seq] {
						t.Fatalf("expected failed seq %d recorded in peerRequeued[peerA]", seq)
					}
				}
				if len(fc.activeBySeq[6]) != 1 || fc.activeBySeq[6][0].peerID != "peerB" {
					t.Fatalf("expected peerB seq 6 unaffected, got %+v", fc.activeBySeq[6])
				}
				return
			}

			// Mid-pass rebuild drops seq 5 (5th item > fresh InitialCwnd 4) and renumbers 1..4 to AttemptIDs 1..4.
			if len(fc.activeBySeq[5]) != 0 {
				t.Fatalf("expected dropped seq 5 removed from activeBySeq, got %+v", fc.activeBySeq[5])
			}
			wantWrap.mu.Lock()
			sent := slices.Clone(wantWrap.sentWants)
			wantWrap.mu.Unlock()

			var peerAWantSeqs []uint64
			for _, w := range sent {
				if w.peer != "peerA" {
					continue
				}
				peerAWantSeqs = append(peerAWantSeqs, w.seqs...)
				if len(w.seqs) != 1 {
					t.Fatalf("expected 1 seq per lane on fresh 4-lane cwnd=1, got %v", w.seqs)
				}
				att := fc.activeBySeq[w.seqs[0]][0]
				if w.attemptID != att.attemptID || w.lane != att.lane {
					t.Fatalf("stale Want metadata for seq %d: sent (lane=%d, attempt=%d), current (lane=%d, attempt=%d)",
						w.seqs[0], w.lane, w.attemptID, att.lane, att.attemptID)
				}
			}
			slices.Sort(peerAWantSeqs)
			if !slices.Equal(peerAWantSeqs, []uint64{1, 2, 3, 4}) {
				t.Fatalf("expected OpPacketWant only for surviving seqs [1 2 3 4] (never dropped seq 5), got %v", peerAWantSeqs)
			}
		}

		runScenario(false)
		runScenario(true)
	})

	t.Run("skipped_assignment_and_batched_reject_isolation", func(t *testing.T) {
		const (
			swarmID  = "swm-skip-reject"
			streamID = "stream-skip-reject"
		)
		pub, priv := genTestEd25519(t)
		mesh := NewInMemoryPacketMesh(4)
		t.Cleanup(func() { _ = mesh.Close() })

		rx := mustMeshNode(t, mesh, "rx", swarmID, pub, nil, nil)
		_ = mustMeshNode(t, mesh, "peerA", swarmID, pub, priv, nil)
		mesh.ConnectBidirectional("rx", "peerA", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})

		_, pkts, _, err := PacketizePayload(priv, PacketStreamConfig{
			StreamID: streamID,
			SwarmID:  swarmID,
			Kind:     PacketKindArtifact,
		}, bytes.Repeat([]byte("a"), 3*DefaultPacketMTU))
		if err != nil {
			t.Fatalf("PacketizePayload: %v", err)
		}
		if _, err := rx.Cache().InsertForSwarm(swarmID, pkts[2], pub); err != nil {
			t.Fatalf("InsertForSwarm: %v", err)
		}

		fc := newFetchCoordinator(rx, FetchStreamRequest{SwarmID: swarmID, StreamID: streamID}, newFetchObserver())
		base := time.Now().UTC()
		sched := fc.ensurePeerScheduler("peerA", base)

		// Put cached seq 2 in pendingHeap and assign seq 2 -> must skip without leaking cwnd or penalizing peerA.
		sched.EnqueueChunk(2, DefaultPacketMTU)
		fc.recordRequeued("peerA", []uint64{2})
		if fc.assignPeerChunk("peerA", 2, DefaultPacketMTU, base, func(string, PacketAssignment) {
			t.Fatal("unexpected dispatch for already-cached seq 2")
		}) {
			t.Fatal("expected assignPeerChunk to return false for cached seq 2")
		}
		ps, ok := fc.ensurePeerScheduler("peerA", base).PeerStats("peerA")
		if !ok || ps.InFlight != 0 || ps.TotalLosses != 0 || ps.HealthScore < 0.99 {
			t.Fatalf("expected zero leaked inFlight and zero false loss penalty, got %+v", ps)
		}

		// Dispatch seq 0 (AttemptID=1) and seq 1 (AttemptID=2), then inject reject for seq 1 carrying AttemptID=1.
		var att0, att1 *activeFetchAttempt
		enq := func(peer string, a PacketAssignment) {
			att := &activeFetchAttempt{
				attemptID:    a.AttemptID,
				seq:          a.ChunkSeq,
				peerID:       peer,
				lane:         a.Lane,
				dispatchedAt: base,
				pathSRTT:     a.PathSRTT,
			}
			fc.peerAttemptMeta[peerAttemptKey{peerID: peer, attemptID: a.AttemptID}] = att
			fc.activeBySeq[a.ChunkSeq] = append(fc.activeBySeq[a.ChunkSeq], att)
			if a.ChunkSeq == 0 {
				att0 = att
			} else {
				att1 = att
			}
		}
		if !fc.assignPeerChunk("peerA", 0, DefaultPacketMTU, base, enq) {
			t.Fatal("assign seq 0 failed")
		}
		if !fc.assignPeerChunk("peerA", 1, DefaultPacketMTU, base, enq) {
			t.Fatal("assign seq 1 failed")
		}
		fc.obs.push(fetchStreamEvent{
			kind: "reject",
			reject: &RouterPacketRejectEvent{
				SwarmID:   swarmID,
				StreamID:  streamID,
				Seq:       1,
				FromPeer:  "peerA",
				Lane:      att1.lane,
				AttemptID: att0.attemptID, // batched firstAttempt ID belongs to seq 0, not seq 1
				Reason:    "bad signature",
				At:        base.Add(5 * time.Millisecond),
			},
		})
		fc.drainObserverEvents(base.Add(5 * time.Millisecond))

		if len(fc.activeBySeq[0]) != 1 || fc.activeBySeq[0][0] != att0 {
			t.Fatalf("expected seq 0 attempt preserved when batched AttemptID belonged to seq 0, got %+v", fc.activeBySeq[0])
		}
		if len(fc.activeBySeq[1]) != 0 || fc.peerAttemptMeta[peerAttemptKey{peerID: "peerA", attemptID: att1.attemptID}] != nil {
			t.Fatalf("expected rejected seq 1 attempt removed cleanly, got active=%+v", fc.activeBySeq[1])
		}
	})
}
