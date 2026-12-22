package comlinkbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

type capturedWitnessReview struct {
	swarmID    string
	member     string
	taskName   string
	dissent    bool
	assessment string
}

type reviewCapturingSwarms struct {
	*mockFedSwarms
	capMu    sync.Mutex
	captured []capturedWitnessReview
}

func newReviewCapturingSwarms(base *mockFedSwarms) *reviewCapturingSwarms {
	return &reviewCapturingSwarms{mockFedSwarms: base}
}

func (r *reviewCapturingSwarms) SubmitRemoteWitnessReview(swarmID, memberName, taskName string, dissent bool, assessment string, att *nex.ExecutionAttestation) (*swarm.TaskRecord, error) {
	r.capMu.Lock()
	r.captured = append(r.captured, capturedWitnessReview{
		swarmID:    swarmID,
		member:     memberName,
		taskName:   taskName,
		dissent:    dissent,
		assessment: assessment,
	})
	r.capMu.Unlock()
	return r.mockFedSwarms.SubmitRemoteWitnessReview(swarmID, memberName, taskName, dissent, assessment, att)
}

func (r *reviewCapturingSwarms) snapshot() []capturedWitnessReview {
	r.capMu.Lock()
	defer r.capMu.Unlock()
	out := make([]capturedWitnessReview, len(r.captured))
	copy(out, r.captured)
	return out
}

func makeExactUTF8Text(t *testing.T, targetBytes int) string {
	t.Helper()
	// Mix multi-byte UTF-8 runes and ASCII so truncation and reassembly exercise rune boundaries.
	chunk := "witness audit — section § alpha α beta βFinding: verified trace checksum OK. "
	var b strings.Builder
	for b.Len()+len(chunk) <= targetBytes {
		b.WriteString(chunk)
	}
	for b.Len() < targetBytes {
		b.WriteByte('x')
	}
	out := b.String()
	check(t, len(out) == targetBytes && utf8.ValidString(out), "expected %d valid UTF-8 bytes, got %d (valid=%v)", targetBytes, len(out), utf8.ValidString(out))
	return out
}

func extractStreamIDFromReviewFooter(t *testing.T, summary string) (streamID, root string) {
	t.Helper()
	const marker = "[full review streamed:"
	idx := strings.LastIndex(summary, marker)
	check(t, idx >= 0, "expected review stream footer in %q", summary)
	footer := summary[idx:]
	for _, field := range strings.Fields(strings.TrimSuffix(strings.TrimPrefix(footer, "["), "]")) {
		if v, ok := strings.CutPrefix(field, "stream="); ok {
			streamID = v
		}
		if v, ok := strings.CutPrefix(field, "root="); ok {
			root = v
		}
	}
	check(t, streamID != "" && root != "", "missing stream or root in footer %q", footer)
	return streamID, root
}

func TestPacketCodeSync_WitnessReviewOverflowAndPassthrough(t *testing.T) {
	t.Run("Oversized5623ByteUTF8ReviewOverHandleWitnessReview", func(t *testing.T) {
		selfNum := testPeerNum("revovf00", "a")
		peerNum := testPeerNum("revovf00", "b")
		const swarmID = "swm-review-overflow"

		client, _, srv := startFakeHandset(t, selfNum, peerContacts("ver-peer", peerNum))
		mockBase := &mockFedSwarms{reviewCh: make(chan struct{}, 8)}
		swarms := newReviewCapturingSwarms(mockBase)
		hostID, _ := mustID(t)
		fed := newTestFedBridge(t, client, swarms, FederationOptions{
			SelfNumber:     selfNum,
			DataDir:        t.TempDir(),
			DaemonIdentity: &hostID,
		})

		cID := mustRegMember(t, fed, swarmID, "ver-1", swarm.RoleVerifier, "ver-peer")
		peerID, _ := mustID(t)
		completeV2Hello(t, srv, fed, "answer", cID, peerID, peerNum, selfNum, nil)
		waitCircuitOnline(t, fed, peerNum, ComlinkProtoV2, true)

		review5623 := makeExactUTF8Text(t, 5623)
		handleSayJSON(fed, cID, peerNum, remoteOpMessage{
			NectereOp:    OpWitnessReview,
			ProtoVersion: ComlinkProtoV2,
			MsgID:        "msg-rev-5623",
			SwarmID:      swarmID,
			MemberName:   "ver-1",
			TaskName:     "task-overflow",
			Generation:   2,
			Dissent:      true,
			Assessment:   review5623,
		})
		mustRecv(t, mockBase.reviewCh, 2*time.Second, "oversized witness review delivered")

		_, nReviews := mockBase.counts()
		check(t, nReviews == 1, "expected 1 review on mockFedSwarms, got %d", nReviews)

		caps := swarms.snapshot()
		check(t, len(caps) == 1, "expected 1 captured review, got %d", len(caps))
		summary := caps[0].assessment
		check(t, len(summary) <= DefaultReviewInlineMaxBytes, "expected summary <= %d B, got %d B", DefaultReviewInlineMaxBytes, len(summary))
		check(t, utf8.ValidString(summary), "expected valid UTF-8 summary")
		check(t, caps[0].dissent && caps[0].swarmID == swarmID && caps[0].member == "ver-1" && caps[0].taskName == "task-overflow",
			"unexpected captured review metadata: %+v", caps[0])

		streamID, _ := extractStreamIDFromReviewFooter(t, summary)

		gotFull, found, err := fed.ReassembleCachedReview(swarmID, streamID)
		check(t, err == nil && found && len(gotFull) == 5623 && gotFull == review5623,
			"ReassembleCachedReview mismatch: found=%v err=%v len=%d", found, err, len(gotFull))

		// Swarm-scoped lookup must not leak streams across swarms.
		_, foundWrongSwarm, errWrongSwarm := fed.ReassembleCachedReview("other-swarm", streamID)
		check(t, errWrongSwarm == nil && !foundWrongSwarm, "unexpected cross-swarm hit: found=%v err=%v", foundWrongSwarm, errWrongSwarm)

		// Verify store uses the bridge daemon identity public key when attached.
		store := fed.operations.getReviewOverflowStore()
		hostPub, pubErr := hostID.Public()
		must(t, pubErr)
		check(t, store != nil && store.authorID == PacketAuthorID(hostPub.Signing),
			"expected bridge daemon identity key on overflow store")
	})

	t.Run("Inline4096ByteReviewPassesVerbatim", func(t *testing.T) {
		selfNum := testPeerNum("revinl00", "a")
		peerNum := testPeerNum("revinl00", "b")
		const swarmID = "swm-review-inline"

		client, _, srv := startFakeHandset(t, selfNum, peerContacts("ver-peer", peerNum))
		mockBase := &mockFedSwarms{reviewCh: make(chan struct{}, 8)}
		swarms := newReviewCapturingSwarms(mockBase)
		fed := newTestFedBridge(t, client, swarms, FederationOptions{
			SelfNumber: selfNum,
			DataDir:    t.TempDir(),
		})

		cID := mustRegMember(t, fed, swarmID, "ver-inline", swarm.RoleVerifier, "ver-peer")
		peerID, _ := mustID(t)
		completeV2Hello(t, srv, fed, "answer", cID, peerID, peerNum, selfNum, nil)
		waitCircuitOnline(t, fed, peerNum, ComlinkProtoV2, true)

		exact4096 := makeExactUTF8Text(t, DefaultReviewInlineMaxBytes)
		handleSayJSON(fed, cID, peerNum, remoteOpMessage{
			NectereOp:    OpWitnessReview,
			ProtoVersion: ComlinkProtoV2,
			MsgID:        "msg-rev-4096",
			SwarmID:      swarmID,
			MemberName:   "ver-inline",
			TaskName:     "task-inline",
			Generation:   1,
			Dissent:      false,
			Assessment:   exact4096,
		})
		mustRecv(t, mockBase.reviewCh, 2*time.Second, "inline 4096 B review delivered")

		caps := swarms.snapshot()
		check(t, len(caps) == 1 && caps[0].assessment == exact4096 && len(caps[0].assessment) == 4096,
			"expected exact 4096 B verbatim passthrough, got len=%d", len(caps[0].assessment))
		check(t, !strings.Contains(caps[0].assessment, "[full review streamed:"), "unexpected stream footer on 4096 B review")
		check(t, fed.operations.getReviewOverflowStore() == nil, "did not expect overflow store creation for <=4096 B review")
	})

	t.Run("ConcurrentGCAndClosedCacheSafety", func(t *testing.T) {
		mockBase := &mockFedSwarms{reviewCh: make(chan struct{}, 64)}
		swarms := newReviewCapturingSwarms(mockBase)
		ops := newRemoteOperations(swarms, nil)

		const (
			swarmID = "swm-gc-race"
			iters   = 12
		)
		full := makeExactUTF8Text(t, 5623)

		var (
			wg        sync.WaitGroup
			streamMu  sync.Mutex
			streamIDs []string
			stopGC    atomic.Bool
		)

		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stopGC.Load() {
				runtime.GC()
				runtime.Gosched()
			}
		}()

		for i := range iters {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				ops.submitWitnessReview(swarmID, "ver-gc", remoteOpMessage{
					NectereOp:  OpWitnessReview,
					MsgID:      fmt.Sprintf("msg-gc-%d", idx),
					TaskName:   "task-gc",
					Generation: uint64(idx + 1),
					Assessment: full,
				})
				caps := swarms.snapshot()
				for _, c := range caps {
					sid, _ := extractStreamIDFromReviewFooter(t, c.assessment)
					streamMu.Lock()
					streamIDs = append(streamIDs, sid)
					streamMu.Unlock()
					got, found, err := ops.ReassembleCachedReview(swarmID, sid)
					if err != nil {
						t.Errorf("concurrent ReassembleCachedReview(%s): %v", sid, err)
						return
					}
					if !found || got != full {
						t.Errorf("concurrent ReassembleCachedReview(%s) mismatch found=%v len=%d", sid, found, len(got))
						return
					}
				}
			}(i)
		}

		// Wait for workers (stop GC loop once workers complete).
		stopWait := make(chan struct{})
		go func() {
			defer close(stopWait)
			for range iters {
				<-mockBase.reviewCh
			}
		}()
		mustRecv(t, stopWait, 5*time.Second, "all GC stress reviews")
		stopGC.Store(true)
		wg.Wait()

		streamMu.Lock()
		check(t, len(streamIDs) > 0, "expected recorded stream IDs")
		firstSID := streamIDs[0]
		streamMu.Unlock()

		// Explicit close must surface ErrPacketCacheClosed safely without data races.
		store := ops.getReviewOverflowStore()
		check(t, store != nil, "expected active overflow store")
		store.close()
		_, _, errClosed := ops.ReassembleCachedReview(swarmID, firstSID)
		check(t, errors.Is(errClosed, ErrPacketCacheClosed), "expected ErrPacketCacheClosed after close, got %v", errClosed)

		runtime.KeepAlive(ops)
	})
}

func TestPacketCodeSync_InboundOpPacketRouterDispatch(t *testing.T) {
	// Nil-safe behavior on nil receiver and unattached router.
	var nilSessions *PeerSessions
	nilSessions.SetPacketRouter(nil)
	check(t, nilSessions.PacketRouter() == nil, "expected nil PacketRouter on nil receiver")

	selfNum := testPeerNum("pktdisp0", "a")
	peerNum := testPeerNum("pktdisp0", "b")
	const (
		swarmID  = "swm-pkt-dispatch"
		streamID = "stream-pkt-dispatch-1"
	)

	client, _, srv := startFakeHandset(t, selfNum, peerContacts("pkt-peer", peerNum))
	mockBase := &mockFedSwarms{reviewCh: make(chan struct{}, 4)}
	swarms := newReviewCapturingSwarms(mockBase)
	fed := newTestFedBridge(t, client, swarms, FederationOptions{
		SelfNumber:        selfNum,
		DataDir:           t.TempDir(),
		AllowedParentsRaw: peerNum,
	})
	check(t, fed.PacketRouter() == nil, "expected nil PacketRouter initially")

	callID := strings.Repeat("d", 64)
	peerID, _ := mustID(t)
	completeV2Hello(t, srv, fed, "ring", callID, peerID, peerNum, selfNum, nil)
	waitCircuitOnline(t, fed, peerNum, ComlinkProtoV2, true)

	// Build a valid signed 2-packet stream via a local PacketSwarm node.
	pub, priv := genTestEd25519(t)
	authorID := PacketAuthorID(pub)
	tmpMesh := NewInMemoryPacketMesh(1)
	t.Cleanup(func() { _ = tmpMesh.Close() })
	srcNode := mustMeshNode(t, tmpMesh, "src", swarmID, pub, priv, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	payload := []byte(strings.Repeat("packet-router-dispatch-payload-", 120))
	pubRes, err := srcNode.PublishStream(ctx, PublishStreamRequest{
		StreamID:   streamID,
		SwarmID:    swarmID,
		TaskID:     "task-pkt",
		Generation: 1,
		Kind:       PacketKindBundle,
		MTU:        2048,
		AuthorID:   authorID,
		AuthorPriv: priv,
		Payload:    payload,
		LocalOnly:  true,
	})
	must(t, err)
	pkt0, ok, err := srcNode.Cache().Get(swarmID, streamID, 0)
	check(t, err == nil && ok, "expected packet 0 in source cache (err=%v ok=%v)", err, ok)

	// Unattached router safely ignores OpPacket* frames without breaking existing ops.
	mfEnv := NewPacketManifestEnvelope("msg-unattached-mf", 1000, pubRes.Manifest)
	mfJSON, err := MarshalPacketEnvelope(mfEnv)
	must(t, err)
	fed.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(mfJSON)})

	// Normal ops continue working alongside unattached/attached OpPacket* wiring.
	_ = mustRegMember(t, fed, swarmID, "ver-pkt", swarm.RoleVerifier, "pkt-peer")
	handleSayJSON(fed, callID, peerNum, remoteOpMessage{
		NectereOp:    OpWitnessReview,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "msg-existing-op",
		SwarmID:      swarmID,
		MemberName:   "ver-pkt",
		TaskName:     "t-existing",
		Assessment:   "clean",
	})
	mustRecv(t, mockBase.reviewCh, 2*time.Second, "existing witness_review unaffected")

	// Attach real PacketRouter and verify all 6 OpPacket* frames dispatch cleanly.
	rxCache, err := NewPacketCache(PacketCacheConfig{DisableDiskSpill: true})
	must(t, err)
	t.Cleanup(func() { _ = rxCache.Close() })
	rxTransport := tmpMesh.AddNode("rx-bridge-router")

	var gotManifest, gotPacket, gotHave, gotSeal, gotAck atomic.Int32
	router, err := NewPacketRouter(PacketRouterConfig{
		NodeID:    "rx-bridge-router",
		Cache:     rxCache,
		Transport: rxTransport,
		OnManifest: func(_ RouterManifestEvent) {
			gotManifest.Add(1)
		},
		OnPacket: func(_ RouterPacketVerifyEvent) {
			gotPacket.Add(1)
		},
		OnHave: func(_ RouterHaveEvent) {
			gotHave.Add(1)
		},
		OnSeal: func(_ RouterSealEvent) {
			gotSeal.Add(1)
		},
		OnAck: func(_ RouterAckEvent) {
			gotAck.Add(1)
		},
	})
	must(t, err)
	t.Cleanup(func() { _ = router.Close() })
	must(t, router.TrustAuthor(swarmID, authorID, pub))

	fed.SetPacketRouter(router)
	check(t, fed.PacketRouter() == router, "expected attached PacketRouter")

	haveFrame, err := NewPacketHaveAuto(streamID, swarmID, 0, pubRes.TotalPackets, []uint64{0, 1})
	must(t, err)
	wantFrame, err := NewPacketWant(streamID, swarmID, []PacketRange{{Start: 1, End: 2}}, 4, 1001)
	must(t, err)
	ackFrame, err := NewPacketAckFromSeqs(streamID, swarmID, pubRes.TotalPackets, []uint64{0}, 1000, 1002, BitsetEncodingRLE)
	must(t, err)

	envelopes := []PacketWireEnvelope{
		NewPacketManifestEnvelope("msg-pkt-mf", 1000, pubRes.Manifest),
		NewPacketDataEnvelope("msg-pkt-data", 1001, pkt0),
		NewPacketHaveEnvelope("msg-pkt-have", 1002, haveFrame),
		NewPacketWantEnvelope("msg-pkt-want", 1003, wantFrame),
		NewPacketAckEnvelope("msg-pkt-ack", 1004, ackFrame),
		NewPacketSealEnvelope("msg-pkt-seal", 1005, pubRes.Seal),
	}
	for _, env := range envelopes {
		raw, mErr := MarshalPacketEnvelope(env)
		must(t, mErr)
		fed.HandleEvent(ctx, Event{
			Type: "say",
			Call: callID,
			From: peerNum,
			Text: string(raw),
		})
	}

	_, okMf := router.Manifest(swarmID, streamID)
	_, okSeal := router.Seal(swarmID, streamID)
	stats := router.Stats()
	check(t, okMf && gotManifest.Load() == 1, "expected OpPacketManifest routed, ok=%v count=%d", okMf, gotManifest.Load())
	check(t, gotPacket.Load() == 1 && stats.PacketsVerified >= 1, "expected OpPacketData routed, count=%d verified=%d", gotPacket.Load(), stats.PacketsVerified)
	check(t, gotHave.Load() == 1 && stats.HavesReceived >= 1, "expected OpPacketHave routed, count=%d recv=%d", gotHave.Load(), stats.HavesReceived)
	check(t, stats.WantsReceived >= 1, "expected OpPacketWant routed, wants_received=%d", stats.WantsReceived)
	check(t, gotAck.Load() == 1, "expected OpPacketAck routed, count=%d", gotAck.Load())
	check(t, okSeal && gotSeal.Load() == 1 && stats.SealsVerified >= 1, "expected OpPacketSeal routed, ok=%v count=%d", okSeal, gotSeal.Load())

	// Detaching sets router cleanly back to nil.
	fed.SetPacketRouter(nil)
	check(t, fed.PacketRouter() == nil, "expected nil PacketRouter after detach")
}

func TestPacketCodeSync_PacketMeshBundle3NodeAndRejects(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
	workerTip := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD")

	// Zero-commit fast-path in packet_mesh mode succeeds without stream transfer.
	zeroPrep, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode:       CodeSyncModePacketMesh,
		RepoDir:    parentRepo,
		SwarmID:    "swm-pm-zero",
		TaskName:   "t-zero",
		Generation: 1,
		Direction:  CodeSyncDirectionIn,
		PeerTips:   []string{workerTip},
	})
	must(t, err)
	check(t, zeroPrep.Spec.Mode == CodeSyncModePacketMesh && zeroPrep.Spec.TransferID == "" && len(zeroPrep.BundleBytes) == 0 && zeroPrep.Spec.CommitSHA == workerTip,
		"unexpected zero-commit packet_mesh prepare: %+v", zeroPrep.Spec)
	zeroSpec, err := PublishBundleToPacketMesh(ctx, PublishBundleToPacketMeshRequest{
		Prepared:   zeroPrep,
		SwarmID:    "swm-pm-zero",
		TaskName:   "t-zero",
		Generation: 1,
	})
	must(t, err)
	must(t, ApplyCodeSync(ctx, ApplyCodeSyncRequest{
		RepoDir:      workerRepo,
		SwarmID:      "swm-pm-zero",
		TaskName:     "t-zero",
		Generation:   1,
		Spec:         zeroSpec,
		TargetBranch: "zero-mesh-branch",
	}))
	check(t, runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD") == workerTip, "zero-commit fast-path checkout mismatch")

	// Create a multi-packet incompressible (>12 KiB) commit in parentRepo cleanly separated from workerRepo.
	incompressible := make([]byte, 0, 12*1024)
	block := sha256.Sum256([]byte("mesh-bundle-incompressible-seed"))
	for i := 0; i < 384; i++ {
		block = sha256.Sum256(block[:])
		incompressible = append(incompressible, block[:]...)
	}
	writeFileAndMkdir(t, filepath.Join(parentRepo, "pkg", "mesh_bundle_data.bin"), incompressible, 0o644)
	runRemoteCodingGit(t, parentRepo, "add", "pkg/mesh_bundle_data.bin")
	runRemoteCodingGit(t, parentRepo, "commit", "-m", "add large incompressible mesh bundle payload")
	parentHead := runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD")
	check(t, parentHead != workerTip, "expected new parent commit")

	const swarmID = "swm-codesync-mesh"
	prep, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode:       CodeSyncModePacketMesh,
		RepoDir:    parentRepo,
		SwarmID:    swarmID,
		TaskName:   "t-mesh-sync",
		Generation: 2,
		Direction:  CodeSyncDirectionIn,
		PeerTips:   []string{workerTip},
	})
	must(t, err)
	check(t, prep.Spec.Mode == CodeSyncModePacketMesh && prep.Spec.TransferID == "" && len(prep.BundleBytes) > 0 && prep.Spec.BundleSHA256 != "",
		"unexpected packet_mesh PrepareCodeSync result: mode=%q bytes=%d sha=%q", prep.Spec.Mode, len(prep.BundleBytes), prep.Spec.BundleSHA256)

	// Build 3-node PacketSwarm mesh: seed <-> relay <-> rx (multi-hop relay).
	pub, priv := genTestEd25519(t)
	mesh := NewInMemoryPacketMesh(4)
	t.Cleanup(func() { _ = mesh.Close() })

	seed := mustMeshNode(t, mesh, "seed", swarmID, pub, priv, nil)
	_ = mustMeshNode(t, mesh, "relay", swarmID, pub, nil, nil)
	rx := mustMeshNode(t, mesh, "rx", swarmID, pub, nil, nil)

	linkOpts := &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond}
	mesh.ConnectBidirectional("seed", "relay", linkOpts)
	mesh.ConnectBidirectional("relay", "rx", linkOpts)

	spec, err := PublishBundleToPacketMesh(ctx, PublishBundleToPacketMeshRequest{
		Fetcher:    seed,
		Prepared:   prep,
		SwarmID:    swarmID,
		TaskName:   "t-mesh-sync",
		Generation: 2,
		Direction:  CodeSyncDirectionIn,
		AuthorPriv: priv,
		MTU:        2048,
	})
	must(t, err)
	check(t, spec.Mode == CodeSyncModePacketMesh && spec.PacketStreamID != "" && spec.PacketMerkleRoot != "" &&
		spec.PacketTotalPackets >= 2 && spec.PacketAuthorPubHex == hex.EncodeToString(pub) && spec.BundleSHA256 == prep.Spec.BundleSHA256,
		"unexpected published spec: %+v", spec)

	// Fetch explicitly via FetchBundleFromPacketMesh from rx across 3-node swarm.
	fetched, err := FetchBundleFromPacketMesh(ctx, FetchBundleFromPacketMeshRequest{
		Fetcher:           rx,
		SwarmID:           swarmID,
		Spec:              spec,
		ExpectedAuthorPub: pub,
	})
	must(t, err)
	sumFetched := sha256.Sum256(fetched)
	check(t, hex.EncodeToString(sumFetched[:]) == spec.BundleSHA256 && len(fetched) == len(prep.BundleBytes),
		"fetched bundle bytes mismatch")

	// Rejects mismatched BundleSHA256 / MerkleRoot / author before applying or writing bundle.
	t.Run("RejectsMismatchedHashes", func(t *testing.T) {
		headBeforeReject := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD")

		badSHASpec := spec
		badSHASpec.BundleSHA256 = strings.Repeat("0", 64)
		_, errFetchSHA := FetchBundleFromPacketMesh(ctx, FetchBundleFromPacketMeshRequest{
			Fetcher:           rx,
			SwarmID:           swarmID,
			Spec:              badSHASpec,
			ExpectedAuthorPub: pub,
		})
		check(t, errors.Is(errFetchSHA, ErrTransferChecksumMismatch), "expected ErrTransferChecksumMismatch on FetchBundleFromPacketMesh, got %v", errFetchSHA)

		errApplySHA := ApplyCodeSync(ctx, ApplyCodeSyncRequest{
			RepoDir:         workerRepo,
			SwarmID:         swarmID,
			TaskName:        "t-mesh-reject-sha",
			Generation:      1,
			Spec:            badSHASpec,
			PacketMesh:      rx,
			PacketAuthorPub: pub,
			TargetBranch:    "should-not-exist",
		})
		check(t, errors.Is(errApplySHA, ErrTransferChecksumMismatch), "expected ErrTransferChecksumMismatch on ApplyCodeSync, got %v", errApplySHA)

		badRootSpec := spec
		badRootSpec.PacketMerkleRoot = strings.Repeat("f", 64)
		_, errFetchRoot := FetchBundleFromPacketMesh(ctx, FetchBundleFromPacketMeshRequest{
			Fetcher:           rx,
			SwarmID:           swarmID,
			Spec:              badRootSpec,
			ExpectedAuthorPub: pub,
		})
		check(t, errFetchRoot != nil, "expected error on mismatched MerkleRoot")

		errApplyRoot := ApplyCodeSync(ctx, ApplyCodeSyncRequest{
			RepoDir:         workerRepo,
			SwarmID:         swarmID,
			TaskName:        "t-mesh-reject-root",
			Generation:      1,
			Spec:            badRootSpec,
			PacketMesh:      rx,
			PacketAuthorPub: pub,
			TargetBranch:    "should-not-exist",
		})
		check(t, errApplyRoot != nil, "expected ApplyCodeSync rejection on mismatched MerkleRoot")

		otherPub, _ := genTestEd25519(t)
		_, errBadPub := FetchBundleFromPacketMesh(ctx, FetchBundleFromPacketMeshRequest{
			Fetcher:           rx,
			SwarmID:           swarmID,
			Spec:              spec,
			ExpectedAuthorPub: otherPub,
		})
		check(t, errors.Is(errBadPub, ErrPacketUntrusted), "expected ErrPacketUntrusted on wrong author pubkey, got %v", errBadPub)

		// Pre-fetched BundleBytes with mismatched BundleSHA256 must also fail before touching git/disk.
		errPrefetchSHA := ApplyCodeSync(ctx, ApplyCodeSyncRequest{
			RepoDir:      workerRepo,
			SwarmID:      swarmID,
			TaskName:     "t-mesh-prefetch-bad-sha",
			Generation:   1,
			Spec:         badSHASpec,
			BundleBytes:  fetched,
			TargetBranch: "should-not-exist",
		})
		check(t, errors.Is(errPrefetchSHA, ErrTransferChecksumMismatch), "expected ErrTransferChecksumMismatch on pre-fetched bytes, got %v", errPrefetchSHA)

		// Verify workerRepo HEAD and absence of rejected branch.
		check(t, runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD") == headBeforeReject, "worker HEAD changed after rejected sync")
		_, branchErr := runRemoteCodingGitAllowErr(workerRepo, "rev-parse", "--verify", "refs/heads/should-not-exist")
		check(t, branchErr != nil, "rejected branch must not exist")
	})

	// Apply directly over ApplyCodeSync + PacketMeshFetcher onto workerRepo.
	must(t, ApplyCodeSync(ctx, ApplyCodeSyncRequest{
		RepoDir:         workerRepo,
		SwarmID:         swarmID,
		TaskName:        "t-mesh-sync",
		Generation:      2,
		Spec:            spec,
		PacketMesh:      rx,
		PacketAuthorPub: pub,
		TargetBranch:    "mesh-applied",
	}))
	check(t, runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD") == parentHead, "worker HEAD mismatch after PacketMesh ApplyCodeSync")
	gotFile, err := os.ReadFile(filepath.Join(workerRepo, "pkg", "mesh_bundle_data.bin"))
	must(t, err)
	check(t, string(gotFile) == string(incompressible), "applied mesh bundle file contents mismatch")

	// Ensure existing CodeSyncModeGitBundle remains completely unchanged.
	bundlePrep, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode:       CodeSyncModeGitBundle,
		RepoDir:    parentRepo,
		SwarmID:    swarmID,
		TaskName:   "t-git-bundle-compat",
		Generation: 3,
		Direction:  CodeSyncDirectionIn,
		PeerTips:   []string{workerTip},
	})
	must(t, err)
	check(t, bundlePrep.Spec.Mode == CodeSyncModeGitBundle && bundlePrep.Spec.TransferID != "" && bundlePrep.Spec.PacketStreamID == "" && bundlePrep.Spec.BundleSHA256 == "",
		"unexpected CodeSyncModeGitBundle regression: %+v", bundlePrep.Spec)
}
