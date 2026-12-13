package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func signLegacyDomainSeal(t *testing.T, priv ed25519.PrivateKey, s PacketStreamSeal) PacketStreamSeal {
	t.Helper()
	pub := priv.Public().(ed25519.PublicKey)
	out := s.Clone()
	if out.Version == 0 {
		out.Version = PacketWireVersion
	}
	out.AuthorPubKey = slices.Clone(pub)
	if out.AuthorID == "" {
		out.AuthorID = PacketAuthorID(pub)
	}
	if out.TimestampUTC == "" {
		out.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	}
	root, err := ComputePacketSealRoot(out)
	if err != nil {
		t.Fatalf("ComputePacketSealRoot: %v", err)
	}
	out.SealedRootDigest = root

	body, err := json.Marshal(packetSealSignPayload{
		Version:          out.Version,
		StreamID:         out.StreamID,
		SwarmID:          out.SwarmID,
		TaskID:           out.TaskID,
		Generation:       out.Generation,
		Kind:             out.Kind,
		TotalPackets:     out.TotalPackets,
		TotalBytes:       out.TotalBytes,
		TotalSHA256:      out.TotalSHA256,
		MerkleRoot:       out.MerkleRoot,
		ChainTipHash:     out.ChainTipHash,
		SealedRootDigest: out.SealedRootDigest,
		FinalSummary:     out.FinalSummary,
		TimestampUTC:     out.TimestampUTC,
		AuthorID:         out.AuthorID,
		AuthorPubKey:     out.AuthorPubKey,
	})
	if err != nil {
		t.Fatalf("marshal legacy seal payload: %v", err)
	}
	const legacySealDomain = "nexum/packet-seal/v1\x00"
	msg := make([]byte, 0, len(legacySealDomain)+len(body))
	msg = append(msg, legacySealDomain...)
	msg = append(msg, body...)
	out.Signature = ed25519.Sign(priv, msg)
	return out
}

func TestPacketCustody_SealSignDomainHardCut(t *testing.T) {
	if PacketSealSignDomain != "nexum/packet-seal-sig/v1\x00" {
		t.Fatalf("PacketSealSignDomain = %q, want %q", PacketSealSignDomain, "nexum/packet-seal-sig/v1\\x00")
	}

	pub, priv := genTestEd25519(t)
	payload, _ := makeDeterministicPayload(3 * DefaultPacketMTU)
	mf, pkts, seal, err := PacketizePayload(priv, PacketStreamConfig{
		StreamID:     "seal-domain-stream",
		SwarmID:      "swm-seal-domain",
		Kind:         PacketKindBundle,
		FinalSummary: "v1.4.0 seal domain check",
	}, payload)
	if err != nil {
		t.Fatalf("PacketizePayload: %v", err)
	}

	// Current domain signingBytes must carry "nexum/packet-seal-sig/v1\x00" prefix.
	sigBytes, err := seal.signingBytes()
	if err != nil {
		t.Fatalf("seal.signingBytes: %v", err)
	}
	if !bytes.HasPrefix(sigBytes, []byte("nexum/packet-seal-sig/v1\x00")) {
		t.Fatalf("seal signingBytes missing hard-cut nexum/packet-seal-sig/v1\\x00 domain prefix")
	}
	if err := VerifyPacketStreamSeal(seal, pub); err != nil {
		t.Fatalf("VerifyPacketStreamSeal(current): %v", err)
	}
	if err := VerifyPacketStreamComplete(&mf, pkts, seal, pub); err != nil {
		t.Fatalf("VerifyPacketStreamComplete(current): %v", err)
	}

	// Legacy "nexum/packet-seal/v1\x00" seals MUST fail verification (no dual-accept).
	legacySeal := signLegacyDomainSeal(t, priv, PacketStreamSeal{
		Version:      PacketWireVersion,
		StreamID:     seal.StreamID,
		SwarmID:      seal.SwarmID,
		Kind:         seal.Kind,
		TotalPackets: seal.TotalPackets,
		TotalBytes:   seal.TotalBytes,
		TotalSHA256:  seal.TotalSHA256,
		MerkleRoot:   seal.MerkleRoot,
		ChainTipHash: seal.ChainTipHash,
		FinalSummary: seal.FinalSummary,
		TimestampUTC: seal.TimestampUTC,
	})
	if err := VerifyPacketStreamSeal(legacySeal, pub); !errors.Is(err, ErrPacketSeal) {
		t.Fatalf("VerifyPacketStreamSeal(legacy domain) = %v, want ErrPacketSeal", err)
	}
	if err := VerifyPacketStreamComplete(&mf, pkts, legacySeal, pub); !errors.Is(err, ErrPacketSeal) {
		t.Fatalf("VerifyPacketStreamComplete(legacy domain) = %v, want ErrPacketSeal", err)
	}
}

func TestPacketCustody_KindPolicyAndHelpers(t *testing.T) {
	for _, k := range AllPacketKinds() {
		wantDark := k == PacketKindTranscript || k == PacketKindReplLog
		if got := IsDarkPacketKind(k); got != wantDark {
			t.Fatalf("IsDarkPacketKind(%q) = %v, want %v", k, got, wantDark)
		}
	}
	if IsDarkPacketKind("") || IsDarkPacketKind("bogus") {
		t.Fatal("IsDarkPacketKind must return false for invalid kinds")
	}

	wantAllowed := []PacketKind{
		PacketKindBundle,
		PacketKindRelease,
		PacketKindArtifact,
		PacketKindReview,
		PacketKindAudit,
	}
	gotAllowed := DefaultCustodyAllowedKinds()
	if !slices.Equal(gotAllowed, wantAllowed) {
		t.Fatalf("DefaultCustodyAllowedKinds = %v, want %v", gotAllowed, wantAllowed)
	}

	custodyPol := DefaultCustodyKindPolicy()
	if custodyPol.IsEmpty() {
		t.Fatal("DefaultCustodyKindPolicy should not be empty")
	}
	if err := custodyPol.Validate(); err != nil {
		t.Fatalf("DefaultCustodyKindPolicy.Validate: %v", err)
	}
	for _, k := range wantAllowed {
		if err := custodyPol.Allows(k); err != nil {
			t.Fatalf("DefaultCustodyKindPolicy.Allows(%q) unexpected err: %v", k, err)
		}
	}
	for _, denied := range []PacketKind{PacketKindTranscript, PacketKindReplLog, PacketKindWork} {
		if err := custodyPol.Allows(denied); !errors.Is(err, ErrPacketKindDenied) {
			t.Fatalf("DefaultCustodyKindPolicy.Allows(%q) = %v, want ErrPacketKindDenied", denied, err)
		}
	}
	for _, invalid := range []PacketKind{"", "unknown"} {
		if err := custodyPol.Allows(invalid); !errors.Is(err, ErrInvalidPacket) {
			t.Fatalf("DefaultCustodyKindPolicy.Allows(%q) = %v, want ErrInvalidPacket", invalid, err)
		}
	}

	// DeniedKinds takes precedence over AllowedKinds.
	precedence := PacketKindPolicy{
		AllowedKinds: []PacketKind{PacketKindBundle, PacketKindTranscript},
		DeniedKinds:  []PacketKind{PacketKindTranscript},
	}
	if err := precedence.Validate(); err != nil {
		t.Fatalf("precedence.Validate: %v", err)
	}
	if err := precedence.Allows(PacketKindTranscript); !errors.Is(err, ErrPacketKindDenied) {
		t.Fatalf("DeniedKinds precedence failed: got %v, want ErrPacketKindDenied", err)
	}
	if err := precedence.Allows(PacketKindBundle); err != nil {
		t.Fatalf("AllowedKinds permit failed: %v", err)
	}

	// Clone detaches slices cleanly.
	cloned := custodyPol.Clone()
	cloned.AllowedKinds[0] = PacketKindWork
	cloned.DeniedKinds[0] = PacketKindAudit
	if custodyPol.AllowedKinds[0] != PacketKindBundle || custodyPol.DeniedKinds[0] != PacketKindTranscript {
		t.Fatal("PacketKindPolicy.Clone aliased underlying slices")
	}

	// Validate rejects invalid kinds in either list.
	if err := (PacketKindPolicy{AllowedKinds: []PacketKind{"bad"}}).Validate(); !errors.Is(err, ErrInvalidPacket) {
		t.Fatalf("expected ErrInvalidPacket for bad AllowedKinds, got %v", err)
	}
	if err := (PacketKindPolicy{DeniedKinds: []PacketKind{"bad"}}).Validate(); !errors.Is(err, ErrInvalidPacket) {
		t.Fatalf("expected ErrInvalidPacket for bad DeniedKinds, got %v", err)
	}

	// Empty policy permits all valid kinds.
	var empty PacketKindPolicy
	if !empty.IsEmpty() {
		t.Fatal("zero PacketKindPolicy should report IsEmpty()=true")
	}
	for _, k := range AllPacketKinds() {
		if err := empty.Allows(k); err != nil {
			t.Fatalf("empty.Allows(%q) = %v, want nil", k, err)
		}
	}

	// Disjoint allowlists intersection must fail closed for all valid kinds.
	disjoint := intersectKindPolicies(
		PacketKindPolicy{AllowedKinds: []PacketKind{PacketKindBundle}},
		PacketKindPolicy{AllowedKinds: []PacketKind{PacketKindRelease}},
	)
	for _, k := range AllPacketKinds() {
		if err := disjoint.Allows(k); !errors.Is(err, ErrPacketKindDenied) {
			t.Fatalf("disjoint.Allows(%q) = %v, want ErrPacketKindDenied", k, err)
		}
	}
}

type wantCountingTransport struct {
	MeshPacketTransport
	wantsSent atomic.Uint64
	dataSent  atomic.Uint64
}

func (w *wantCountingTransport) Send(ctx context.Context, peerID string, lane int, frame MeshPacketFrame) error {
	switch frame.Envelope.NectereOp {
	case OpPacketWant:
		w.wantsSent.Add(1)
	case OpPacketData:
		w.dataSent.Add(1)
	}
	return w.MeshPacketTransport.Send(ctx, peerID, lane, frame)
}

func mustCustodyNodeWithTransport(
	t *testing.T,
	tr MeshPacketTransport,
	nodeID, swarmID string,
	authorPub ed25519.PublicKey,
	signingPriv ed25519.PrivateKey,
) *PacketSwarm {
	t.Helper()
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
	sw, err := NewPacketSwarm(PacketSwarmConfig{
		NodeID:     nodeID,
		Transport:  tr,
		Cache:      cache,
		SigningKey: signingPriv,
		RouterConfig: PacketRouterConfig{
			RequirePinnedAuthor: len(authorPub) > 0,
		},
		SchedulerConfig: PacketSchedulerConfig{
			LanesPerPeer: 4,
			InitialRTT:   10 * time.Millisecond,
			MinRTO:       40 * time.Millisecond,
			InitialCwnd:  2.0,
			MaxCwnd:      16.0,
			BaseBackoff:  10 * time.Millisecond,
		},
		SeedHoldoff:        100 * time.Millisecond,
		HaveDiscoveryGrace: 10 * time.Millisecond,
	})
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

func TestPacketCustody_FetchStreamRejectsDarkKinds(t *testing.T) {
	const swarmID = "swm-fetch-custody"
	pub, priv := genTestEd25519(t)

	mesh := NewInMemoryPacketMesh(4)
	t.Cleanup(func() { _ = mesh.Close() })

	seed := mustMeshNode(t, mesh, "seed", swarmID, pub, priv, nil)
	custodyEp := mesh.AddNode("custody")
	custodyTr := &wantCountingTransport{MeshPacketTransport: custodyEp}
	custody := mustCustodyNodeWithTransport(t, custodyTr, "custody", swarmID, pub, nil)

	mesh.ConnectBidirectional("seed", "custody", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	custodyPol := DefaultCustodyKindPolicy()

	// 1. Pre-cached manifest path: cached dark manifest violates KindPolicy before issuing OpPacketWant.
	for _, kind := range []PacketKind{PacketKindTranscript, PacketKindReplLog} {
		streamID := "cached-dark-" + string(kind)
		payload, _ := makeDeterministicPayload(4 * DefaultPacketMTU)
		mf, pkts, seal, err := PacketizePayload(priv, PacketStreamConfig{
			StreamID: streamID,
			SwarmID:  swarmID,
			Kind:     kind,
		}, payload)
		if err != nil {
			t.Fatalf("PacketizePayload(%s): %v", kind, err)
		}
		if _, err := seed.PublishStream(ctx, PublishStreamRequest{
			StreamID: streamID, SwarmID: swarmID, Manifest: &mf, Packets: pkts, Seal: &seal, LocalOnly: true,
		}); err != nil {
			t.Fatalf("seed.PublishStream(%s): %v", kind, err)
		}
		// Pre-seed ONLY the manifest on custody (simulating earlier manifest receipt).
		if err := custody.Router().RegisterLocalManifest(swarmID, mf, pub); err != nil {
			t.Fatalf("custody.RegisterLocalManifest(%s): %v", kind, err)
		}

		wantsBefore := custodyTr.wantsSent.Load()
		_, err = custody.FetchStream(ctx, FetchStreamRequest{
			SwarmID:           swarmID,
			StreamID:          streamID,
			ExpectedAuthorPub: pub,
			ExpectedTotal:     mf.TotalPackets,
			KindPolicy:        &custodyPol,
			WaitForSeal:       true,
		})
		if !errors.Is(err, ErrPacketKindDenied) {
			t.Fatalf("FetchStream(cached %s) = %v, want ErrPacketKindDenied", kind, err)
		}
		if custodyTr.wantsSent.Load() != wantsBefore {
			t.Fatalf("FetchStream(cached %s) issued %d OpPacketWant frames, want 0", kind, custodyTr.wantsSent.Load()-wantsBefore)
		}
	}

	// 2. Waiting-for-manifest path: abort immediately with 0 OpPacketWant when dark manifest arrives
	// (including when ExpectedTotal > 0 is provided upfront).
	for _, kind := range []PacketKind{PacketKindTranscript, PacketKindReplLog} {
		for _, expectedTotal := range []uint64{0, 4} {
			streamID := fmt.Sprintf("wait-dark-%s-%d", kind, expectedTotal)
			payload, _ := makeDeterministicPayload(4 * DefaultPacketMTU)
			mf, pkts, seal, err := PacketizePayload(priv, PacketStreamConfig{
				StreamID: streamID,
				SwarmID:  swarmID,
				Kind:     kind,
			}, payload)
			if err != nil {
				t.Fatalf("PacketizePayload(%s): %v", kind, err)
			}
			if _, err := seed.PublishStream(ctx, PublishStreamRequest{
				StreamID: streamID, SwarmID: swarmID, Manifest: &mf, Packets: pkts, Seal: &seal, LocalOnly: true,
			}); err != nil {
				t.Fatalf("seed.PublishStream(%s): %v", kind, err)
			}

			wantsBefore := custodyTr.wantsSent.Load()
			errCh := make(chan error, 1)
			go func() {
				_, fErr := custody.FetchStream(ctx, FetchStreamRequest{
					SwarmID:           swarmID,
					StreamID:          streamID,
					ExpectedAuthorPub: pub,
					ExpectedTotal:     expectedTotal,
					KindPolicy:        &custodyPol,
					WaitForSeal:       true,
				})
				errCh <- fErr
			}()

			// Let FetchStream enter wait loop, then broadcast dark manifest.
			time.Sleep(15 * time.Millisecond)
			if err := seed.Router().BroadcastManifest(ctx, mf, []string{"custody"}, 4); err != nil {
				t.Fatalf("BroadcastManifest(%s): %v", kind, err)
			}
			select {
			case err := <-errCh:
				if !errors.Is(err, ErrPacketKindDenied) {
					t.Fatalf("FetchStream(wait %s, expectedTotal=%d) = %v, want ErrPacketKindDenied", kind, expectedTotal, err)
				}
			case <-time.After(3 * time.Second):
				t.Fatalf("FetchStream(wait %s, expectedTotal=%d) hung after dark manifest arrived", kind, expectedTotal)
			}
			if custodyTr.wantsSent.Load() != wantsBefore {
				t.Fatalf("FetchStream(wait %s, expectedTotal=%d) issued %d OpPacketWant frames, want 0",
					kind, expectedTotal, custodyTr.wantsSent.Load()-wantsBefore)
			}
			if custody.Cache().Has(swarmID, streamID, 0) {
				t.Fatalf("dark stream %s cached packet bytes on custody node", streamID)
			}
		}
	}

	// 3. ExpectedKind checked upfront against KindPolicy before registering fetch.
	if _, err := custody.FetchStream(ctx, FetchStreamRequest{
		SwarmID:      swarmID,
		StreamID:     "upfront-expected-dark",
		ExpectedKind: PacketKindTranscript,
		KindPolicy:   &custodyPol,
	}); !errors.Is(err, ErrPacketKindDenied) {
		t.Fatalf("FetchStream(ExpectedKind=transcript) = %v, want ErrPacketKindDenied", err)
	}

	// 4. Allowed custody kinds succeed cleanly under DefaultCustodyKindPolicy.
	for _, kind := range DefaultCustodyAllowedKinds() {
		streamID := "allowed-" + string(kind)
		payload, wantSHA := makeDeterministicPayload(4 * DefaultPacketMTU)
		if _, err := seed.PublishStream(ctx, PublishStreamRequest{
			StreamID:   streamID,
			SwarmID:    swarmID,
			Kind:       kind,
			AuthorPriv: priv,
			Payload:    payload,
			Peers:      []string{"custody"},
		}); err != nil {
			t.Fatalf("PublishStream(%s): %v", kind, err)
		}
		res, err := custody.FetchStream(ctx, FetchStreamRequest{
			SwarmID:           swarmID,
			StreamID:          streamID,
			ExpectedAuthorPub: pub,
			ExpectedKind:      kind,
			KindPolicy:        &custodyPol,
			WaitForSeal:       true,
		})
		if err != nil {
			t.Fatalf("FetchStream(%s) failed: %v", kind, err)
		}
		if !res.Verified || res.TotalSHA256 != wantSHA || !bytes.Equal(res.Payload, payload) {
			t.Fatalf("FetchStream(%s) payload mismatch", kind)
		}
	}

	// 5. Backward compatibility: KindPolicy == nil permits fetching dark kinds when router policy is unset.
	compatPayload, compatSHA := makeDeterministicPayload(2 * DefaultPacketMTU)
	if _, err := seed.PublishStream(ctx, PublishStreamRequest{
		StreamID:   "compat-repl-log",
		SwarmID:    swarmID,
		Kind:       PacketKindReplLog,
		AuthorPriv: priv,
		Payload:    compatPayload,
		Peers:      []string{"custody"},
	}); err != nil {
		t.Fatalf("PublishStream(compat repl_log): %v", err)
	}
	resCompat, err := custody.FetchStream(ctx, FetchStreamRequest{
		SwarmID:           swarmID,
		StreamID:          "compat-repl-log",
		ExpectedAuthorPub: pub,
		WaitForSeal:       true,
	})
	if err != nil {
		t.Fatalf("FetchStream(KindPolicy=nil repl_log) failed: %v", err)
	}
	if !resCompat.Verified || resCompat.TotalSHA256 != compatSHA || !bytes.Equal(resCompat.Payload, compatPayload) {
		t.Fatalf("FetchStream(KindPolicy=nil repl_log) verification mismatch")
	}
}

func TestPacketCustody_PacketRouterBlocksDarkManifestWantAndData(t *testing.T) {
	const swarmID = "swm-router-custody"
	pub, priv := genTestEd25519(t)

	mesh := NewInMemoryPacketMesh(4)
	t.Cleanup(func() { _ = mesh.Close() })

	// Topology: seed <-> relay <-> custody, plus seed <-> peer.
	seed := mustMeshNode(t, mesh, "seed", swarmID, pub, priv, nil)
	relay := mustMeshNode(t, mesh, "relay", swarmID, pub, nil, nil)
	custody := mustMeshNode(t, mesh, "custody", swarmID, pub, nil, nil)
	normalPeer := mustMeshNode(t, mesh, "normal", swarmID, pub, nil, nil)

	mesh.ConnectBidirectional("seed", "relay", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})
	mesh.ConnectBidirectional("relay", "custody", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})
	mesh.ConnectBidirectional("seed", "normal", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})

	// Record every frame crossing relay -> custody on the mock mesh wire.
	var (
		wireMu               sync.Mutex
		darkFramesToCustody  []MeshPacketFrame
		allowFramesToCustody []MeshPacketFrame
	)
	mesh.SetInterceptor("relay", "custody", func(_, _ string, _ int, frame MeshPacketFrame) (MeshPacketFrame, bool) {
		wireMu.Lock()
		defer wireMu.Unlock()
		var kind PacketKind
		if frame.Envelope.Manifest != nil {
			kind = frame.Envelope.Manifest.Kind
		} else if frame.Envelope.Packet != nil {
			kind = frame.Envelope.Packet.Kind
		} else if frame.Envelope.Seal != nil {
			kind = frame.Envelope.Seal.Kind
		}
		if IsDarkPacketKind(kind) {
			darkFramesToCustody = append(darkFramesToCustody, frame.Clone())
		} else {
			allowFramesToCustody = append(allowFramesToCustody, frame.Clone())
		}
		return frame, true
	})

	// Enforce peer-scoped custody policy on both seed and relay for "custody".
	custodyPol := DefaultCustodyKindPolicy()
	if err := seed.Router().SetPeerKindPolicy("custody", &custodyPol); err != nil {
		t.Fatalf("seed.SetPeerKindPolicy: %v", err)
	}
	if err := relay.Router().SetPeerKindPolicy("custody", &custodyPol); err != nil {
		t.Fatalf("relay.SetPeerKindPolicy: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Seed publishes transcript & repl_log across all transport peers:
	//    normalPeer receives them while ZERO dark frames cross relay -> custody.
	darkPayloads := make(map[PacketKind][]byte)
	darkManifests := make(map[PacketKind]PacketManifest)
	darkPackets := make(map[PacketKind][]SignedPacket)
	darkSeals := make(map[PacketKind]PacketStreamSeal)
	for _, kind := range []PacketKind{PacketKindTranscript, PacketKindReplLog} {
		streamID := "dark-stream-" + string(kind)
		payload, wantSHA := makeDeterministicPayload(4 * DefaultPacketMTU)
		darkPayloads[kind] = payload

		mf, pkts, seal, err := PacketizePayload(priv, PacketStreamConfig{
			StreamID: streamID,
			SwarmID:  swarmID,
			Kind:     kind,
		}, payload)
		if err != nil {
			t.Fatalf("PacketizePayload(%s): %v", kind, err)
		}
		darkManifests[kind] = mf
		darkPackets[kind] = pkts
		darkSeals[kind] = seal

		if _, err := seed.PublishStream(ctx, PublishStreamRequest{
			StreamID:  streamID,
			SwarmID:   swarmID,
			Manifest:  &mf,
			Packets:   pkts,
			Seal:      &seal,
			LocalOnly: true,
		}); err != nil {
			t.Fatalf("seed.PublishStream(%s): %v", kind, err)
		}
		// Pre-populate relay with manifest + packets + seal so relay holds dark bytes locally.
		if _, err := relay.PublishStream(ctx, PublishStreamRequest{
			StreamID:  streamID,
			SwarmID:   swarmID,
			Manifest:  &mf,
			Packets:   pkts,
			Seal:      &seal,
			LocalOnly: true,
		}); err != nil {
			t.Fatalf("relay.PublishStream(%s): %v", kind, err)
		}
		// Broadcast from seed across default Peers() (["normal", "relay"]):
		// normalPeer fetches dark stream while relay must NOT forward dark frames to custody!
		if err := seed.Router().BroadcastManifest(ctx, mf, nil, 8); err != nil {
			t.Fatalf("BroadcastManifest(%s): %v", kind, err)
		}
		if err := seed.Router().BroadcastSeal(ctx, seal, nil, 8); err != nil {
			t.Fatalf("BroadcastSeal(%s): %v", kind, err)
		}
		resNorm, err := normalPeer.FetchStream(ctx, FetchStreamRequest{
			SwarmID:           swarmID,
			StreamID:          streamID,
			ExpectedAuthorPub: pub,
			WaitForSeal:       true,
		})
		if err != nil || !resNorm.Verified || resNorm.TotalSHA256 != wantSHA {
			t.Fatalf("normalPeer failed to fetch %s: err=%v verified=%v", kind, err, resNorm.Verified)
		}

		// Direct SendPacket from relay -> custody for dark kind must return ErrPacketKindDenied.
		if err := relay.Router().SendPacket(ctx, "custody", 0, pkts[0], 1, false); !errors.Is(err, ErrPacketKindDenied) {
			t.Fatalf("relay.SendPacket(custody, %s) = %v, want ErrPacketKindDenied", kind, err)
		}
	}

	// 2. Adversarial custodyPeer sends OpPacketWant for transcript and repl_log to relay:
	//    relay must reject, increment RejectedPackets, and transmit ZERO OpPacketData frames!
	custodyPub, custodyPriv := genTestEd25519(t)
	if err := relay.TrustAuthor(swarmID, "", custodyPub); err != nil {
		t.Fatalf("relay.TrustAuthor(custody): %v", err)
	}
	for _, kind := range []PacketKind{PacketKindTranscript, PacketKindReplLog} {
		streamID := "dark-stream-" + string(kind)
		rejectedBefore := relay.Router().Stats().RejectedPackets
		want, err := NewPacketWant(streamID, swarmID, []PacketRange{{Start: 0, End: 4}}, 4, time.Now().UnixMilli())
		if err != nil {
			t.Fatalf("NewPacketWant(%s): %v", kind, err)
		}
		if err := custody.Router().SendWant(ctx, "relay", 0, 1, want, 4); err != nil {
			t.Fatalf("custody.SendWant(%s): %v", kind, err)
		}

		// Also send a dark OpPacketManifest from custody to relay (must be rejected & not stored).
		forgedMF, forgedPkts, forgedSeal, err := PacketizePayload(custodyPriv, PacketStreamConfig{
			StreamID: "custody-injected-" + string(kind),
			SwarmID:  swarmID,
			Kind:     kind,
		}, []byte("custody dark injection"))
		if err != nil {
			t.Fatalf("PacketizePayload(custody forged %s): %v", kind, err)
		}
		if err := custody.Router().BroadcastManifest(ctx, forgedMF, []string{"relay"}, 4); err != nil {
			t.Fatalf("custody.BroadcastManifest(%s): %v", kind, err)
		}
		if err := custody.Router().SendPacket(ctx, "relay", 0, forgedPkts[0], 4, true); err != nil {
			t.Fatalf("custody.SendPacket(%s): %v", kind, err)
		}
		if err := custody.Router().BroadcastSeal(ctx, forgedSeal, []string{"relay"}, 4); err != nil {
			t.Fatalf("custody.BroadcastSeal(%s): %v", kind, err)
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if relay.Router().Stats().RejectedPackets >= rejectedBefore+4 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if got := relay.Router().Stats().RejectedPackets; got < rejectedBefore+4 {
			t.Fatalf("relay RejectedPackets for %s = %d, want >= %d", kind, got, rejectedBefore+4)
		}
		if _, ok := relay.Router().Manifest(swarmID, "custody-injected-"+string(kind)); ok {
			t.Fatalf("relay unexpectedly stored dark manifest from custody peer for %s", kind)
		}
		if relay.Cache().Has(swarmID, "custody-injected-"+string(kind), 0) {
			t.Fatalf("relay unexpectedly cached dark packet from custody peer for %s", kind)
		}
		if _, ok := relay.Router().Seal(swarmID, "custody-injected-"+string(kind)); ok {
			t.Fatalf("relay unexpectedly stored dark seal from custody peer for %s", kind)
		}
		if custody.Cache().Has(swarmID, streamID, 0) {
			t.Fatalf("custody unexpectedly received dark %s packet bytes", kind)
		}

		// Known-stream OpPacketHave from custody peer must also be rejected and ignored.
		haveDark, hErr := NewPacketHaveBitset(streamID, swarmID, 0, 4, []uint64{0, 1})
		if hErr != nil {
			t.Fatalf("NewPacketHaveBitset(%s): %v", kind, hErr)
		}
		rejBeforeHave := relay.Router().Stats().RejectedPackets
		relay.Router().HandleDelivery(ctx, MeshPacketDelivery{
			FromPeer: "custody",
			Lane:     0,
			Frame: MeshPacketFrame{
				Envelope:  NewPacketHaveEnvelope("dark-have-"+string(kind), time.Now().UnixMilli(), haveDark),
				MsgID:     "dark-have-" + string(kind),
				HopTTL:    1,
				RoutePath: []string{"custody"},
			},
		})
		if relay.Router().Stats().RejectedPackets <= rejBeforeHave {
			t.Fatalf("expected relay to reject dark OpPacketHave from custody for %s", kind)
		}
		if relay.Router().PeerHasSeq("custody", swarmID, streamID, 0) {
			t.Fatalf("relay unexpectedly recorded PeerHasSeq for custody dark stream %s", kind)
		}
	}

	// 2b. Live trickle stream (OpenLiveStream for repl_log) pushed through relay reaches normal
	//     and relay, while relay transmits ZERO dark frames to custody.
	mesh.ConnectBidirectional("relay", "normal", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})
	live, err := seed.OpenLiveStream(ctx, LiveStreamRequest{
		StreamID:   "live-dark-repl",
		SwarmID:    swarmID,
		Kind:       PacketKindReplLog,
		MTU:        512,
		AuthorPriv: priv,
		Peers:      []string{"relay"},
	})
	if err != nil {
		t.Fatalf("OpenLiveStream(repl_log): %v", err)
	}
	if _, err := live.PushPacket(ctx, []byte("secret-wal-entry-0\n")); err != nil {
		t.Fatalf("live.PushPacket: %v", err)
	}
	if _, err := live.Seal(ctx, "live dark sealed"); err != nil {
		t.Fatalf("live.Seal: %v", err)
	}
	resLiveNorm, err := normalPeer.FetchStream(ctx, FetchStreamRequest{
		SwarmID:           swarmID,
		StreamID:          "live-dark-repl",
		ExpectedAuthorPub: pub,
		WaitForSeal:       true,
	})
	if err != nil || !resLiveNorm.Verified || string(resLiveNorm.Payload) != "secret-wal-entry-0\n" {
		t.Fatalf("normalPeer failed to receive live dark repl_log via relay: err=%v verified=%v", err, resLiveNorm.Verified)
	}

	// 3. Unknown stream OpPacketWant from custody peer under non-empty AllowedKinds must fail closed.
	wantsFwdBefore := relay.Router().Stats().WantsForwarded
	rejBeforeUnknown := relay.Router().Stats().RejectedPackets
	unknownWant, err := NewPacketWant("unknown-stream-id", swarmID, []PacketRange{{Start: 0, End: 2}}, 2, time.Now().UnixMilli())
	if err != nil {
		t.Fatalf("NewPacketWant(unknown): %v", err)
	}
	if err := custody.Router().SendWant(ctx, "relay", 0, 99, unknownWant, 4); err != nil {
		t.Fatalf("custody.SendWant(unknown): %v", err)
	}
	deadlineUnknown := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadlineUnknown) {
		if relay.Router().Stats().RejectedPackets > rejBeforeUnknown {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if relay.Router().Stats().RejectedPackets <= rejBeforeUnknown {
		t.Fatal("expected relay to reject unknown-stream OpPacketWant from custody peer with non-empty AllowedKinds")
	}
	if relay.Router().Stats().WantsForwarded != wantsFwdBefore {
		t.Fatalf("relay forwarded unknown-stream OpPacketWant from custody peer (before=%d after=%d)",
			wantsFwdBefore, relay.Router().Stats().WantsForwarded)
	}

	// Verify ZERO dark OpPacketData/OpPacketManifest/OpPacketSeal frames crossed relay -> custody!
	time.Sleep(25 * time.Millisecond)
	wireMu.Lock()
	darkCount := len(darkFramesToCustody)
	wireMu.Unlock()
	if darkCount != 0 {
		t.Fatalf("expected 0 dark frames transmitted to custody peer, got %d", darkCount)
	}
	if relay.Router().IsPeerQuarantined("custody") {
		t.Fatal("custody peer should not be Byzantine-quarantined for policy denials")
	}

	// 4. Allowed kinds (bundle, release, audit, review, artifact) succeed cleanly across seed -> relay -> custody.
	for _, kind := range DefaultCustodyAllowedKinds() {
		streamID := "relay-allowed-" + string(kind)
		payload, wantSHA := makeDeterministicPayload(4 * DefaultPacketMTU)
		mf, pkts, seal, err := PacketizePayload(priv, PacketStreamConfig{
			StreamID: streamID,
			SwarmID:  swarmID,
			Kind:     kind,
		}, payload)
		if err != nil {
			t.Fatalf("PacketizePayload(%s): %v", kind, err)
		}
		if _, err := seed.PublishStream(ctx, PublishStreamRequest{
			StreamID:  streamID,
			SwarmID:   swarmID,
			Manifest:  &mf,
			Packets:   pkts,
			Seal:      &seal,
			LocalOnly: true,
		}); err != nil {
			t.Fatalf("seed.PublishStream(%s): %v", kind, err)
		}
		if err := seed.Router().BroadcastManifest(ctx, mf, []string{"relay"}, 8); err != nil {
			t.Fatalf("BroadcastManifest(%s): %v", kind, err)
		}
		if err := seed.Router().BroadcastSeal(ctx, seal, []string{"relay"}, 8); err != nil {
			t.Fatalf("BroadcastSeal(%s): %v", kind, err)
		}

		res, err := custody.FetchStream(ctx, FetchStreamRequest{
			SwarmID:           swarmID,
			StreamID:          streamID,
			ExpectedAuthorPub: pub,
			KindPolicy:        &custodyPol,
			WaitForSeal:       true,
		})
		if err != nil {
			t.Fatalf("custody.FetchStream(%s) failed: %v", kind, err)
		}
		if !res.Verified || res.TotalSHA256 != wantSHA || !bytes.Equal(res.Payload, payload) {
			t.Fatalf("custody.FetchStream(%s) verification failed", kind)
		}
	}

	// Re-verify zero dark frames crossed to custody throughout the entire test.
	wireMu.Lock()
	finalDarkCount := len(darkFramesToCustody)
	finalAllowCount := len(allowFramesToCustody)
	wireMu.Unlock()
	if finalDarkCount != 0 {
		t.Fatalf("expected 0 dark frames to custody at end of test, got %d", finalDarkCount)
	}
	if finalAllowCount == 0 {
		t.Fatal("expected allowed frames to cross relay -> custody")
	}
}

func TestPacketCustody_NodeDefaultPolicyAndIntersectionRace(t *testing.T) {
	const swarmID = "swm-node-default-policy"
	pub, priv := genTestEd25519(t)

	mesh := NewInMemoryPacketMesh(4)
	t.Cleanup(func() { _ = mesh.Close() })

	seed := mustMeshNode(t, mesh, "seed", swarmID, pub, priv, nil)
	custody := mustMeshNode(t, mesh, "custody", swarmID, pub, nil, nil)
	mesh.ConnectBidirectional("seed", "custody", &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})

	defaultPol := DefaultCustodyKindPolicy()
	if err := custody.Router().SetDefaultKindPolicy(&defaultPol); err != nil {
		t.Fatalf("SetDefaultKindPolicy: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Seed sends dark manifest + packet + seal directly to custody; custody must reject all fail-closed.
	payload, _ := makeDeterministicPayload(2 * DefaultPacketMTU)
	mfDark, pktsDark, sealDark, err := PacketizePayload(priv, PacketStreamConfig{
		StreamID: "dark-to-default-custody",
		SwarmID:  swarmID,
		Kind:     PacketKindTranscript,
	}, payload)
	if err != nil {
		t.Fatalf("PacketizePayload(dark): %v", err)
	}

	rejBefore := custody.Router().Stats().RejectedPackets
	if err := seed.Router().BroadcastManifest(ctx, mfDark, []string{"custody"}, 4); err != nil {
		t.Fatalf("BroadcastManifest: %v", err)
	}
	if err := seed.Router().SendPacket(ctx, "custody", 0, pktsDark[0], 4, false); err != nil {
		t.Fatalf("SendPacket: %v", err)
	}
	if err := seed.Router().BroadcastSeal(ctx, sealDark, []string{"custody"}, 4); err != nil {
		t.Fatalf("BroadcastSeal: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if custody.Router().Stats().RejectedPackets >= rejBefore+3 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if custody.Router().Stats().RejectedPackets < rejBefore+3 {
		t.Fatalf("expected >= 3 rejections on default custody node, got %d", custody.Router().Stats().RejectedPackets-rejBefore)
	}
	if _, ok := custody.Router().Manifest(swarmID, mfDark.StreamID); ok {
		t.Fatal("default custody node stored denied manifest")
	}
	if custody.Cache().Has(swarmID, mfDark.StreamID, 0) {
		t.Fatal("default custody node cached denied packet")
	}
	if _, ok := custody.Router().Seal(swarmID, mfDark.StreamID); ok {
		t.Fatal("default custody node stored denied seal")
	}

	// Intersection: SetDefaultKindPolicy(defaultCustody) + SetPeerKindPolicy("seed", {AllowedKinds: [bundle, transcript]})
	// must allow ONLY bundle (transcript denied by default, release denied by peer policy).
	peerPol := PacketKindPolicy{
		AllowedKinds: []PacketKind{PacketKindBundle, PacketKindTranscript},
	}
	if err := custody.Router().SetPeerKindPolicy("seed", &peerPol); err != nil {
		t.Fatalf("SetPeerKindPolicy(seed): %v", err)
	}
	eff := custody.Router().PeerKindPolicy("seed")
	if eff == nil {
		t.Fatal("expected non-nil effective policy for seed")
	}
	if err := eff.Allows(PacketKindBundle); err != nil {
		t.Fatalf("expected bundle allowed by intersection, got %v", err)
	}
	if err := eff.Allows(PacketKindTranscript); !errors.Is(err, ErrPacketKindDenied) {
		t.Fatalf("expected transcript denied by default policy in intersection, got %v", err)
	}
	if err := eff.Allows(PacketKindRelease); !errors.Is(err, ErrPacketKindDenied) {
		t.Fatalf("expected release denied by peer policy in intersection, got %v", err)
	}

	// Clearing peer policy restores default policy; bundle still fetches cleanly.
	if err := custody.Router().SetPeerKindPolicy("seed", nil); err != nil {
		t.Fatalf("SetPeerKindPolicy(nil): %v", err)
	}
	releasePayload, releaseSHA := makeDeterministicPayload(3 * DefaultPacketMTU)
	if _, err := seed.PublishStream(ctx, PublishStreamRequest{
		StreamID:   "release-after-clear",
		SwarmID:    swarmID,
		Kind:       PacketKindRelease,
		AuthorPriv: priv,
		Payload:    releasePayload,
		Peers:      []string{"custody"},
	}); err != nil {
		t.Fatalf("PublishStream(release): %v", err)
	}
	res, err := custody.FetchStream(ctx, FetchStreamRequest{
		SwarmID:           swarmID,
		StreamID:          "release-after-clear",
		ExpectedAuthorPub: pub,
		WaitForSeal:       true,
	})
	if err != nil || !res.Verified || res.TotalSHA256 != releaseSHA || !bytes.Equal(res.Payload, releasePayload) {
		t.Fatalf("FetchStream(release) after clearing peer policy failed: err=%v verified=%v", err, res.Verified)
	}

	// Concurrent policy reads/updates alongside HandleDelivery under -race.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iter := 0; iter < 20; iter++ {
				if idx%2 == 0 {
					p := DefaultCustodyKindPolicy()
					_ = custody.Router().SetDefaultKindPolicy(&p)
					_ = custody.Router().SetPeerKindPolicy("seed", &p)
				} else {
					_ = custody.Router().PeerKindPolicy("seed")
					_ = custody.Router().DefaultKindPolicy()
					_ = custody.Router().FilterAllowedPeers(PacketKindTranscript, []string{"seed"})
					_ = custody.Router().FilterAllowedPeers(PacketKindBundle, []string{"seed"})
				}
			}
		}()
	}
	wg.Wait()
}
