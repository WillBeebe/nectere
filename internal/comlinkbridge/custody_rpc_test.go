package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func testSHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func mustNewNexIdentity(t *testing.T) (nex.Identity, nex.Public) {
	t.Helper()
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("nex.NewIdentity: %v", err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatalf("id.Public: %v", err)
	}
	return id, pub
}

type custodyWitnessPair struct {
	w1ID  nex.Identity
	w1Pub nex.Public
	w2ID  nex.Identity
	w2Pub nex.Public
}

func newTestCustodyWitnesses(t *testing.T) custodyWitnessPair {
	t.Helper()
	w1ID, w1Pub := mustNewNexIdentity(t)
	w2ID, w2Pub := mustNewNexIdentity(t)
	return custodyWitnessPair{w1ID: w1ID, w1Pub: w1Pub, w2ID: w2ID, w2Pub: w2Pub}
}

func (wp custodyWitnessPair) policy(namespace string) nex.CustodyPolicy {
	pinned := map[string]nex.PinnedWitness{
		wp.w1Pub.ID(): {Public: wp.w1Pub, OperatorID: "op-alpha"},
		wp.w2Pub.ID(): {Public: wp.w2Pub, OperatorID: "op-beta"},
	}
	return nex.DefaultCustodyPolicy(namespace, pinned, 2)
}

func makeSignedCustodyClaim(
	t *testing.T,
	namespace string,
	swarmID string,
	idemKey string,
	payload []byte,
	wp custodyWitnessPair,
	now time.Time,
) nex.BoundaryProofClaim {
	t.Helper()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	authorID, authorPub := mustNewNexIdentity(t)
	streamID := "stream-" + idemKey
	builder, err := nex.NewPacketStreamBuilder(authorID, streamID, nex.PacketKindBundle, 1, nex.DefaultPacketPayloadBytes)
	if err != nil {
		t.Fatalf("NewPacketStreamBuilder: %v", err)
	}
	pkt, err := builder.AppendPacket(payload, now.Add(-10*time.Second))
	if err != nil {
		t.Fatalf("AppendPacket: %v", err)
	}
	manifest, err := builder.Manifest("custody stream")
	if err != nil {
		t.Fatalf("Manifest: %v", err)
	}
	seal, err := builder.Seal("custody seal")
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	proof, err := builder.ProofAt(0)
	if err != nil {
		t.Fatalf("ProofAt(0): %v", err)
	}

	payloadDigest := testSHA256Hex(payload)
	receiptDigest := nex.Hash("exec-receipt-" + idemKey)
	reviewBind := nex.ComputeCustodyReviewBinding(swarmID, namespace, streamID, payloadDigest, receiptDigest)

	rev1, err := nex.SignGradedReview(wp.w1ID, nex.GradedReview{
		ProtocolID:      swarmID,
		StageID:         namespace,
		TargetDigest:    payloadDigest,
		ReviewerID:      wp.w1Pub.ID(),
		ModelFamily:     "model-alpha",
		Severity:        nex.SeverityAdvisory,
		Approve:         true,
		Score:           0.95,
		Assessment:      "verified boundary disclosure",
		ChallengeDigest: reviewBind,
	})
	if err != nil {
		t.Fatalf("SignGradedReview(w1): %v", err)
	}
	rev2, err := nex.SignGradedReview(wp.w2ID, nex.GradedReview{
		ProtocolID:      swarmID,
		StageID:         namespace,
		TargetDigest:    payloadDigest,
		ReviewerID:      wp.w2Pub.ID(),
		ModelFamily:     "model-beta",
		Severity:        nex.SeverityMinor,
		Approve:         true,
		Score:           0.92,
		Assessment:      "independently verified boundary disclosure",
		ChallengeDigest: reviewBind,
	})
	if err != nil {
		t.Fatalf("SignGradedReview(w2): %v", err)
	}

	sod := nex.CausalSoDProofBundle{
		Actors: []nex.ActorIdentity{
			{ID: authorPub.ID(), PubKey: append([]byte(nil), authorPub.Signing...), ModelFamily: "model-gamma", ConvID: "conv-author"},
			{ID: wp.w1Pub.ID(), PubKey: append([]byte(nil), wp.w1Pub.Signing...), ModelFamily: "model-alpha", ConvID: "conv-w1"},
			{ID: wp.w2Pub.ID(), PubKey: append([]byte(nil), wp.w2Pub.Signing...), ModelFamily: "model-beta", ConvID: "conv-w2"},
		},
		Stages: []nex.StageArtifactEvent{{
			StageID:           "stage-" + namespace,
			Generation:        1,
			WorkerID:          authorPub.ID(),
			Reviewers:         []string{wp.w1Pub.ID(), wp.w2Pub.ID()},
			ArtifactLineageID: payloadDigest,
		}},
	}

	claim := nex.BoundaryProofClaim{
		Version:                nex.BoundaryClaimVersionV1,
		ClaimID:                "claim-" + idemKey,
		SwarmID:                swarmID,
		Namespace:              namespace,
		IdempotencyKey:         idemKey,
		PayloadKind:            nex.PacketKindBundle,
		PayloadSHA256:          payloadDigest,
		BrokerID:               "broker-custody-1",
		AuthorPub:              authorPub,
		Manifest:               manifest,
		Seal:                   seal,
		SelectedPackets:        []nex.SignedPacket{pkt},
		Proofs:                 []nex.PacketMerkleProof{proof},
		ExecutionReceiptDigest: receiptDigest,
		Reviews:                []nex.GradedReview{rev1, rev2},
		SoDBundle:              sod,
		CreatedAtUTC:           now.Add(-5 * time.Second).UTC().Format(time.RFC3339Nano),
		ExpiresAtUTC:           now.Add(15 * time.Minute).UTC().Format(time.RFC3339Nano),
	}
	if err := claim.Validate(); err != nil {
		t.Fatalf("makeSignedCustodyClaim invalid claim: %v", err)
	}
	return claim
}

func signTestCustodyActionCardReply(
	t *testing.T,
	ownerPriv ed25519.PrivateKey,
	claim nex.BoundaryProofClaim,
	actionID string,
	signedAt time.Time,
) (ActionCardReply, []byte) {
	t.Helper()
	digest, err := CustodyClaimApprovalDigest(claim)
	if err != nil {
		t.Fatalf("CustodyClaimApprovalDigest: %v", err)
	}
	reply := ActionCardReply{
		Schema:   ActionCardReplySchema,
		CardID:   claim.ClaimID,
		ActionID: actionID,
		Text:     actionID,
		Nonce:    digest,
		SwarmID:  claim.SwarmID,
		TaskName: "task-" + claim.Namespace,
		GateID:   claim.Namespace,
		SignedAt: signedAt.UTC(),
	}
	signedReply, err := SignActionCardReplyWithKey(ownerPriv, reply)
	if err != nil {
		t.Fatalf("SignActionCardReplyWithKey: %v", err)
	}
	rawJSON, err := signedReply.MarshalJSONBounded()
	if err != nil {
		t.Fatalf("MarshalJSONBounded: %v", err)
	}
	wire := ActionCardReplyWirePrefix + string(rawJSON)
	return signedReply, []byte(wire)
}

func convertNexStreamToBridge(
	t *testing.T,
	m *nex.PacketManifest,
	pkts []nex.SignedPacket,
	seal nex.PacketStreamSeal,
	author nex.Public,
	swarmID, taskID string,
	generation uint64,
	rawPayload []byte,
	attachProofs bool,
) (*PacketManifest, []SignedPacket, PacketStreamSeal) {
	t.Helper()
	totalHex := testSHA256Hex(rawPayload)

	var outManifest *PacketManifest
	if m != nil {
		cm, err := FromNexPacketManifest(*m)
		if err != nil {
			t.Fatalf("FromNexPacketManifest: %v", err)
		}
		cm.SwarmID = swarmID
		cm.TaskID = taskID
		cm.Generation = generation
		cm.TotalSHA256 = totalHex
		cm.AuthorPubKey = append([]byte(nil), author.Signing...)
		outManifest = &cm
	}

	leafHashes := make([]string, len(pkts))
	for i := range pkts {
		h, err := pkts[i].TryPacketHash()
		if err != nil {
			t.Fatalf("TryPacketHash[%d]: %v", i, err)
		}
		leafHashes[i] = h
	}

	outPackets := make([]SignedPacket, len(pkts))
	for i := range pkts {
		cp, err := FromNexSignedPacket(pkts[i])
		if err != nil {
			t.Fatalf("FromNexSignedPacket[%d]: %v", i, err)
		}
		cp.SwarmID = swarmID
		cp.TaskID = taskID
		cp.Generation = generation
		cp.AuthorPubKey = append([]byte(nil), author.Signing...)
		if attachProofs {
			npProof, err := nex.BuildPacketMerkleProof(leafHashes, uint64(i))
			if err != nil {
				t.Fatalf("BuildPacketMerkleProof[%d]: %v", i, err)
			}
			cpProof, err := FromNexPacketMerkleProof(npProof)
			if err != nil {
				t.Fatalf("FromNexPacketMerkleProof[%d]: %v", i, err)
			}
			cp.MerkleProof = &cpProof
		}
		outPackets[i] = cp
	}

	cs, err := FromNexPacketStreamSeal(seal)
	if err != nil {
		t.Fatalf("FromNexPacketStreamSeal: %v", err)
	}
	cs.SwarmID = swarmID
	cs.TaskID = taskID
	cs.Generation = generation
	cs.TotalSHA256 = totalHex
	cs.AuthorPubKey = append([]byte(nil), author.Signing...)

	return outManifest, outPackets, cs
}

func TestPacketNexBridgeAndStreamSeal(t *testing.T) {
	t.Parallel()

	if PacketSealSignDomain != nex.PacketSealSigDomain {
		t.Fatalf("PacketSealSignDomain = %q, want %q", PacketSealSignDomain, nex.PacketSealSigDomain)
	}

	authorID, authorPub := mustNewNexIdentity(t)
	_, otherPub := mustNewNexIdentity(t)
	now := time.Date(2026, 12, 13, 7, 0, 0, 0, time.UTC)

	rawPayload := bytes.Repeat([]byte("nexum-custody-stream-payload-"), 60) // ~1740 bytes across 4 chunks of 512
	builder, err := nex.BuildPacketStream(
		authorID,
		"stream-canonical-1",
		nex.PacketKindArtifact,
		rawPayload,
		512,
		now,
	)
	if err != nil {
		t.Fatalf("nex.BuildPacketStream: %v", err)
	}
	nexManifest, err := builder.Manifest("canonical verified stream")
	if err != nil {
		t.Fatalf("builder.Manifest: %v", err)
	}
	nexPackets := builder.Packets()
	nexSeal, err := builder.Seal("canonical verified seal")
	if err != nil {
		t.Fatalf("builder.Seal: %v", err)
	}

	// Direct canonical conversion checks.
	manifest, packets, seal := convertNexStreamToBridge(
		t, &nexManifest, nexPackets, nexSeal, authorPub,
		"swm-test-1", "task-1", 1, rawPayload, true,
	)

	if _, err := ToNexPacketKind(PacketKind("unknown")); !errors.Is(err, ErrInvalidPacket) {
		t.Fatalf("expected ErrInvalidPacket for unknown PacketKind, got %v", err)
	}
	if _, err := FromNexPacketKind(nex.PacketKind("unknown")); !errors.Is(err, ErrInvalidPacket) {
		t.Fatalf("expected ErrInvalidPacket for unknown nex.PacketKind, got %v", err)
	}

	roundTripManifest, err := ToNexPacketManifestWithSummary(*manifest, nexManifest.Summary)
	if err != nil {
		t.Fatalf("ToNexPacketManifestWithSummary: %v", err)
	}
	if err := nex.VerifyPacketManifest(authorPub, roundTripManifest); err != nil {
		t.Fatalf("nex.VerifyPacketManifest after round-trip: %v", err)
	}

	roundTripSeal, err := ToNexPacketStreamSeal(seal)
	if err != nil {
		t.Fatalf("ToNexPacketStreamSeal: %v", err)
	}
	if err := nex.VerifyPacketStreamSeal(authorPub, roundTripSeal); err != nil {
		t.Fatalf("nex.VerifyPacketStreamSeal after round-trip: %v", err)
	}

	// VerifyCanonicalNexPacketStream & ReassembleCanonicalNexPacketStream succeed with and without manifest.
	if err := VerifyCanonicalNexPacketStream(manifest, packets, seal, authorPub); err != nil {
		t.Fatalf("VerifyCanonicalNexPacketStream (with manifest): %v", err)
	}
	reassembled, err := ReassembleCanonicalNexPacketStream(nil, packets, seal, authorPub)
	if err != nil {
		t.Fatalf("ReassembleCanonicalNexPacketStream (no manifest): %v", err)
	}
	if !bytes.Equal(reassembled, rawPayload) {
		t.Fatalf("reassembled len=%d != expected len=%d", len(reassembled), len(rawPayload))
	}

	// Live stream (TotalPackets == 0 on packets, manifest == nil).
	liveBuilder, err := nex.NewPacketStreamBuilder(authorID, "stream-live-1", nex.PacketKindAudit, 0, 512)
	if err != nil {
		t.Fatalf("NewPacketStreamBuilder: %v", err)
	}
	p0, err := liveBuilder.AppendPacket([]byte("live-chunk-0"), now)
	if err != nil {
		t.Fatalf("AppendPacket 0: %v", err)
	}
	p1, err := liveBuilder.AppendPacket([]byte("live-chunk-1"), now.Add(time.Second))
	if err != nil {
		t.Fatalf("AppendPacket 1: %v", err)
	}
	liveSeal, err := liveBuilder.Seal("live-done")
	if err != nil {
		t.Fatalf("liveBuilder.Seal: %v", err)
	}
	_, livePackets, liveBridgeSeal := convertNexStreamToBridge(
		t, nil, []nex.SignedPacket{p0, p1}, liveSeal, authorPub,
		"swm-test-1", "task-live", 2, []byte("live-chunk-0live-chunk-1"), true,
	)
	liveGot, err := ReassembleCanonicalNexPacketStream(nil, livePackets, liveBridgeSeal, authorPub)
	if err != nil {
		t.Fatalf("ReassembleCanonicalNexPacketStream (live): %v", err)
	}
	if string(liveGot) != "live-chunk-0live-chunk-1" {
		t.Fatalf("unexpected live stream bytes %q", string(liveGot))
	}

	// Fail-closed negative cases delegating to nex.VerifyPacket* & strict conversion bounds.
	t.Run("rejects_wrong_author", func(t *testing.T) {
		if err := VerifyCanonicalNexPacketStream(manifest, packets, seal, otherPub); err == nil {
			t.Fatal("expected error for wrong expectedAuthor")
		}
	})

	t.Run("rejects_tampered_seal_signature", func(t *testing.T) {
		badSeal := seal
		badSeal.Signature = append([]byte(nil), seal.Signature...)
		badSeal.Signature[0] ^= 0xff
		if err := VerifyCanonicalNexPacketStream(manifest, packets, badSeal, authorPub); err == nil {
			t.Fatal("expected error for tampered seal signature")
		}
	})

	t.Run("rejects_truncated_payload", func(t *testing.T) {
		badPkts := append([]SignedPacket(nil), packets...)
		badPkts[0].Payload = append([]byte(nil), packets[0].Payload[:len(packets[0].Payload)-1]...)
		if err := VerifyCanonicalNexPacketStream(manifest, badPkts, seal, authorPub); !errors.Is(err, ErrInvalidPacket) {
			t.Fatalf("expected ErrInvalidPacket for truncated payload, got %v", err)
		}
	})

	t.Run("rejects_bad_merkle_proof", func(t *testing.T) {
		badPkts := append([]SignedPacket(nil), packets...)
		cpProof := *packets[0].MerkleProof
		cpProof.Siblings = append([]string(nil), cpProof.Siblings...)
		cpProof.Siblings = cpProof.Siblings[:len(cpProof.Siblings)-1]
		badPkts[0].MerkleProof = &cpProof
		if err := VerifyCanonicalNexPacketStream(manifest, badPkts, seal, authorPub); !errors.Is(err, ErrPacketMerkleProof) {
			t.Fatalf("expected ErrPacketMerkleProof for bad proof height, got %v", err)
		}

		badPkts2 := append([]SignedPacket(nil), packets...)
		cpProof2 := *packets[0].MerkleProof
		cpProof2.Siblings = append([]string(nil), cpProof2.Siblings...)
		cpProof2.Siblings[0] = testSHA256Hex([]byte("tampered"))
		badPkts2[0].MerkleProof = &cpProof2
		if err := VerifyCanonicalNexPacketStream(manifest, badPkts2, seal, authorPub); err == nil {
			t.Fatal("expected Merkle verification error for tampered sibling")
		}
	})

	t.Run("rejects_manifest_mismatch", func(t *testing.T) {
		badManifest := *manifest
		badManifest.TotalBytes++
		if err := VerifyCanonicalNexPacketStream(&badManifest, packets, seal, authorPub); !errors.Is(err, nex.ErrPacketManifest) {
			t.Fatalf("expected nex.ErrPacketManifest for unsigned total_bytes tamper, got %v", err)
		}

		otherPayload := []byte("different-canonical-stream")
		otherBuilder, bErr := nex.BuildPacketStream(authorID, "stream-other-1", nex.PacketKindArtifact, otherPayload, 512, now)
		if bErr != nil {
			t.Fatalf("BuildPacketStream other: %v", bErr)
		}
		otherManifestNex, mErr := otherBuilder.Manifest("other manifest")
		if mErr != nil {
			t.Fatalf("otherBuilder.Manifest: %v", mErr)
		}
		otherManifest, cErr := FromNexPacketManifest(otherManifestNex)
		if cErr != nil {
			t.Fatalf("FromNexPacketManifest other: %v", cErr)
		}
		otherManifest.SwarmID = seal.SwarmID
		otherManifest.TaskID = seal.TaskID
		otherManifest.Generation = seal.Generation
		otherManifest.AuthorPubKey = append([]byte(nil), authorPub.Signing...)
		if err := VerifyCanonicalNexPacketStream(&otherManifest, packets, seal, authorPub); !errors.Is(err, ErrPacketManifest) {
			t.Fatalf("expected ErrPacketManifest for mismatched signed manifest, got %v", err)
		}
	})

	t.Run("rejects_tampered_sealed_root_digest", func(t *testing.T) {
		badSeal := seal
		badSeal.SealedRootDigest = testSHA256Hex([]byte("wrong-root"))
		if err := VerifyCanonicalNexPacketStream(manifest, packets, badSeal, authorPub); err == nil {
			t.Fatal("expected seal verification failure for tampered SealedRootDigest")
		}
	})
}

func TestCustodyActionCardReplyStrictAndAutonomous(t *testing.T) {
	t.Parallel()

	ownerPub, ownerPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey owner: %v", err)
	}
	_, roguePriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey rogue: %v", err)
	}

	wp := newTestCustodyWitnesses(t)
	now := time.Now().UTC()
	payload := []byte(`{"tag":"v3.3.0","artifact":"dist.tar.gz"}`)
	releaseClaim := makeSignedCustodyClaim(t, nex.CustodyNamespaceRelease, "swm-release-1", "idem-rel-1", payload, wp, now)

	if _, err := BuildCustodyActionCard(releaseClaim, time.Time{}); err != nil {
		t.Fatalf("BuildCustodyActionCard: %v", err)
	}

	_, releaseWire := signTestCustodyActionCardReply(t, ownerPriv, releaseClaim, "approve", now)

	// Valid release via explicit replyRaw.
	verified, err := VerifyCustodyActionCardReply(releaseClaim, releaseWire, ownerPub, now)
	if err != nil || !verified {
		t.Fatalf("VerifyCustodyActionCardReply valid release = (%v, %v), want (true, nil)", verified, err)
	}

	// Valid release via embedded Claim.ActionReply (ensures CustodyClaimApprovalDigest strips ActionReply consistently).
	embeddedClaim := releaseClaim
	embeddedClaim.ActionReply = append([]byte(nil), releaseWire...)
	if verified, err := VerifyCustodyActionCardReply(embeddedClaim, nil, ownerPub, now); err != nil || !verified {
		t.Fatalf("VerifyCustodyActionCardReply embedded = (%v, %v), want (true, nil)", verified, err)
	}

	// Missing reply on release MUST fail closed.
	if verified, err := VerifyCustodyActionCardReply(releaseClaim, nil, ownerPub, now); !errors.Is(err, ErrCustodyActionCard) || verified {
		t.Fatalf("missing reply on release = (%v, %v), want ErrCustodyActionCard", verified, err)
	}

	// Empty owner pubkey on release MUST fail closed.
	if _, err := VerifyCustodyActionCardReply(releaseClaim, releaseWire, nil, now); !errors.Is(err, ErrCustodyActionCard) {
		t.Fatalf("empty ownerPub = %v, want ErrCustodyActionCard", err)
	}

	// Wrong signer key fails closed.
	_, rogueWire := signTestCustodyActionCardReply(t, roguePriv, releaseClaim, "approve", now)
	if _, err := VerifyCustodyActionCardReply(releaseClaim, rogueWire, ownerPub, now); !errors.Is(err, ErrCustodyActionCard) {
		t.Fatalf("rogue signer = %v, want ErrCustodyActionCard", err)
	}

	// Non-approve verb fails closed.
	_, denyWire := signTestCustodyActionCardReply(t, ownerPriv, releaseClaim, "deny", now)
	if _, err := VerifyCustodyActionCardReply(releaseClaim, denyWire, ownerPub, now); !errors.Is(err, ErrCustodyActionCard) {
		t.Fatalf("deny verb = %v, want ErrCustodyActionCard", err)
	}

	// Wrong swarm_id / tampered claim binding fails closed.
	otherSwarmClaim := releaseClaim
	otherSwarmClaim.SwarmID = "swm-other"
	if _, err := VerifyCustodyActionCardReply(otherSwarmClaim, releaseWire, ownerPub, now); !errors.Is(err, ErrCustodyActionCard) {
		t.Fatalf("wrong swarm_id = %v, want ErrCustodyActionCard", err)
	}

	tamperedPayloadClaim := releaseClaim
	tamperedPayloadClaim.PayloadSHA256 = testSHA256Hex([]byte("tampered"))
	if _, err := VerifyCustodyActionCardReply(tamperedPayloadClaim, releaseWire, ownerPub, now); !errors.Is(err, ErrCustodyActionCard) {
		t.Fatalf("tampered payload digest = %v, want ErrCustodyActionCard", err)
	}

	// Conflicting replyRaw vs Claim.ActionReply fails closed.
	_, altApproveWire := signTestCustodyActionCardReply(t, ownerPriv, releaseClaim, "approve", now.Add(time.Second))
	if _, err := VerifyCustodyActionCardReply(embeddedClaim, altApproveWire, ownerPub, now); !errors.Is(err, ErrCustodyActionCard) {
		t.Fatalf("conflicting replies = %v, want ErrCustodyActionCard", err)
	}

	// Oversized reply exceeds MaxActionCardReplyBytes.
	oversized := make([]byte, MaxActionCardReplyBytes+1)
	if _, err := VerifyCustodyActionCardReply(releaseClaim, oversized, ownerPub, now); !errors.Is(err, ErrCustodyActionCard) {
		t.Fatalf("oversized reply = %v, want ErrCustodyActionCard", err)
	}

	// Expired claim window fails closed.
	if _, err := VerifyCustodyActionCardReply(releaseClaim, releaseWire, ownerPub, now.Add(20*time.Minute)); !errors.Is(err, ErrCustodyActionCard) {
		t.Fatalf("expired nowUTC = %v, want ErrCustodyActionCard", err)
	}

	// Tighter cardExpiresAt before SignedAt fails closed.
	if _, err := VerifyCustodyActionCardReplyWithExpiry(releaseClaim, releaseWire, ownerPub, now.Add(-time.Millisecond), now); !errors.Is(err, ErrCustodyActionCard) {
		t.Fatalf("expired cardExpiresAt = %v, want ErrCustodyActionCard", err)
	}

	// Autonomous namespaces allow empty ActionCard reply even with empty ownerPub,
	// while still fail-closed rejecting forged non-empty replies.
	for _, ns := range []string{nex.CustodyNamespaceGitPush, nex.CustodyNamespaceCI, nex.CustodyNamespaceWebhook} {
		autoClaim := makeSignedCustodyClaim(t, ns, "swm-auto-1", "idem-"+ns, payload, wp, now)
		verified, err := VerifyCustodyActionCardReply(autoClaim, nil, nil, now)
		if err != nil || verified {
			t.Fatalf("autonomous empty reply (%s) = (%v, %v), want (false, nil)", ns, verified, err)
		}
		_, badAutoWire := signTestCustodyActionCardReply(t, roguePriv, autoClaim, "approve", now)
		if _, err := VerifyCustodyActionCardReply(autoClaim, badAutoWire, ownerPub, now); !errors.Is(err, ErrCustodyActionCard) {
			t.Fatalf("autonomous forged reply (%s) = %v, want ErrCustodyActionCard", ns, err)
		}
	}
}

func TestCustodyResponseCanonicalSignature(t *testing.T) {
	t.Parallel()

	custID, custPub := mustNewNexIdentity(t)
	otherPub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}

	policyHash := testSHA256Hex([]byte("custody-policy-v1"))
	payloadHash := testSHA256Hex([]byte("effect-payload"))

	applyResp, err := SignCustodyApplyResponseWithIdentity(custID, CustodyApplyResponse{
		RequestID:          "req-1",
		IdempotencyKey:     "idem-1",
		Confirmed:          true,
		CustodianPeerID:    "custodian-peer-1",
		PolicyHash:         policyHash,
		ExternalReceiptID:  "rcpt-1",
		PayloadSHA256:      payloadHash,
		ActionCardVerified: true,
		Output:             map[string]any{"tag": "v3.3.0"},
	})
	if err != nil {
		t.Fatalf("SignCustodyApplyResponseWithIdentity: %v", err)
	}
	if err := VerifyCustodyApplyResponseWithPublic(applyResp, custPub); err != nil {
		t.Fatalf("VerifyCustodyApplyResponseWithPublic: %v", err)
	}
	if err := VerifyCustodyApplyResponse(applyResp, otherPub); !errors.Is(err, ErrCustodyResponseSignature) {
		t.Fatalf("wrong pubkey = %v, want ErrCustodyResponseSignature", err)
	}
	tamperedApply := applyResp.Clone()
	tamperedApply.PolicyHash = testSHA256Hex([]byte("tampered"))
	if err := VerifyCustodyApplyResponseWithPublic(tamperedApply, custPub); !errors.Is(err, ErrCustodyResponseSignature) {
		t.Fatalf("tampered apply response = %v, want ErrCustodyResponseSignature", err)
	}

	statusResp, err := SignCustodyStatusResponse(ed25519.PrivateKey(custID.Signing), CustodyStatusResponse{
		RequestID:         "st-1",
		SwarmID:           "swm-1",
		Namespace:         nex.CustodyNamespaceRelease,
		IdempotencyKey:    "idem-1",
		Found:             true,
		Confirmed:         true,
		Status:            "confirmed",
		CustodianPeerID:   "custodian-peer-1",
		PolicyHash:        policyHash,
		ExternalReceiptID: "rcpt-1",
	})
	if err != nil {
		t.Fatalf("SignCustodyStatusResponse: %v", err)
	}
	if err := VerifyCustodyStatusResponse(statusResp, ed25519.PublicKey(custPub.Signing)); err != nil {
		t.Fatalf("VerifyCustodyStatusResponse: %v", err)
	}
	tamperedStatus := statusResp.Clone()
	tamperedStatus.Confirmed = false
	if err := VerifyCustodyStatusResponse(tamperedStatus, ed25519.PublicKey(custPub.Signing)); !errors.Is(err, ErrCustodyResponseSignature) {
		t.Fatalf("tampered status response = %v, want ErrCustodyResponseSignature", err)
	}
}

type recordingCustodyHandler struct {
	mu       sync.Mutex
	calls    int
	status   int
	onApply  func(ctx context.Context, meta InboundMessageContext, req CustodyApplyRequest) (CustodyApplyResponse, error)
	onStatus func(ctx context.Context, meta InboundMessageContext, req CustodyStatusRequest) (CustodyStatusResponse, error)
}

func (h *recordingCustodyHandler) ApplyCustody(ctx context.Context, meta InboundMessageContext, req CustodyApplyRequest) (CustodyApplyResponse, error) {
	h.mu.Lock()
	h.calls++
	fn := h.onApply
	h.mu.Unlock()
	if fn != nil {
		return fn(ctx, meta, req)
	}
	return CustodyApplyResponse{RequestID: req.RequestID, Confirmed: false, Error: "not implemented"}, nil
}

func (h *recordingCustodyHandler) CustodyStatus(ctx context.Context, meta InboundMessageContext, req CustodyStatusRequest) (CustodyStatusResponse, error) {
	h.mu.Lock()
	h.status++
	fn := h.onStatus
	h.mu.Unlock()
	if fn != nil {
		return fn(ctx, meta, req)
	}
	return CustodyStatusResponse{
		RequestID:      req.RequestID,
		SwarmID:        req.SwarmID,
		Namespace:      req.Namespace,
		IdempotencyKey: req.IdempotencyKey,
		Found:          false,
		Confirmed:      false,
		Status:         "not_found",
	}, nil
}

func (h *recordingCustodyHandler) counts() (applyCalls, statusCalls int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.calls, h.status
}

func setupCustodyBridgePair(t *testing.T, parentSwarms *swarm.Manager) (
	parentBridge *Bridge,
	custodianBridge *Bridge,
	parentNum string,
	custodianNum string,
	parentID nex.Identity,
	custodianID nex.Identity,
) {
	t.Helper()
	parentNum = testPeerNum("para0000", "a")
	custodianNum = testPeerNum("cusb0000", "b")
	parentID, parentPub := mustNewNexIdentity(t)
	custodianID, custodianPub := mustNewNexIdentity(t)

	parentEp, custodianEp := startDuplexPair(t, parentNum, custodianNum, "parent-node", "custodian-node")

	parentBridge = startTestBridge(
		t,
		parentEp.client,
		nil,
		"",
		parentSwarms,
		FederationOptions{
			DataDir:           t.TempDir(),
			SelfNumber:        parentNum,
			DaemonIdentity:    &parentID,
			AllowedWorkersRaw: custodianNum + "=" + custodianPub.ID(),
			HelloTimeout:      3 * time.Second,
		},
	)

	custodianBridge = startTestBridge(
		t,
		custodianEp.client,
		nil,
		"",
		nil,
		FederationOptions{
			DataDir:           t.TempDir(),
			SelfNumber:        custodianNum,
			DaemonIdentity:    &custodianID,
			AllowedParentsRaw: parentNum + "=" + parentPub.ID(),
			HelloTimeout:      3 * time.Second,
		},
	)

	return parentBridge, custodianBridge, parentNum, custodianNum, parentID, custodianID
}

func TestCustodyRPCDispatchAndFailClosed(t *testing.T) {
	isolateComlinkEnv(t)
	parentBridge, custodianBridge, parentNum, custodianNum, parentID, custodianID := setupCustodyBridgePair(t, nil)
	custodianPub, err := custodianID.Public()
	if err != nil {
		t.Fatalf("custodianID.Public: %v", err)
	}
	parentPub, err := parentID.Public()
	if err != nil {
		t.Fatalf("parentID.Public: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	wp := newTestCustodyWitnesses(t)
	now := time.Now().UTC()
	payload := []byte(`{"branch":"main","sha":"abc123"}`)
	gitClaim := makeSignedCustodyClaim(t, nex.CustodyNamespaceGitPush, "swm-cust-1", "idem-git-1", payload, wp, now)
	policyHash := testSHA256Hex([]byte("custody-policy"))

	// 1. Fail-closed when custodian handler is unset (nil).
	custodianBridge.Federation.SetCustodyHandler(nil)
	applyResp, err := parentBridge.Federation.SendCustodyApply(ctx, custodianNum, CustodyApplyRequest{
		RequestID:      "req-unset-1",
		IdempotencyKey: gitClaim.IdempotencyKey,
		Namespace:      nex.CustodyNamespaceGitPush,
		Claim:          gitClaim,
	})
	if err != nil {
		t.Fatalf("SendCustodyApply (unset handler) RPC error = %v", err)
	}
	if applyResp.Confirmed {
		t.Fatal("expected Confirmed=false when custodian handler is nil")
	}
	if !strings.Contains(applyResp.Error, ErrCustodyHandlerUnset.Error()) {
		t.Fatalf("expected ErrCustodyHandlerUnset message, got %q", applyResp.Error)
	}

	// Malformed IdempotencyKey with nil handler MUST still return a validly signed ErrCustodyHandlerUnset reply.
	badIdemRaw, _, _, err := parentBridge.Federation.PeerSessions.invokeCustodyRPC(
		ctx,
		custodianNum,
		OpCustodyApply,
		OpCustodyApplyReply,
		"req-unset-bad-idem",
		CustodyApplyRequest{
			RequestID:      "req-unset-bad-idem",
			IdempotencyKey: "bad idem key",
			SourcePeer:     parentNum,
			Namespace:      nex.CustodyNamespaceGitPush,
			Claim:          gitClaim,
		},
	)
	if err != nil {
		t.Fatalf("invokeCustodyRPC (unset handler, malformed idemKey) error = %v", err)
	}
	var badIdemResp CustodyApplyResponse
	if err := json.Unmarshal(badIdemRaw, &badIdemResp); err != nil {
		t.Fatalf("unmarshal badIdemResp: %v", err)
	}
	if err := VerifyCustodyApplyResponseWithPublic(badIdemResp, custodianPub); err != nil {
		t.Fatalf("expected signed ErrCustodyHandlerUnset response even with malformed idemKey, got verify err: %v", err)
	}
	if badIdemResp.Confirmed || badIdemResp.IdempotencyKey != "" || !strings.Contains(badIdemResp.Error, ErrCustodyHandlerUnset.Error()) {
		t.Fatalf("unexpected badIdemResp = %+v", badIdemResp)
	}

	statusResp, err := parentBridge.Federation.SendCustodyStatus(ctx, custodianNum, CustodyStatusRequest{
		RequestID:      "st-unset-1",
		SwarmID:        "swm-cust-1",
		Namespace:      nex.CustodyNamespaceGitPush,
		IdempotencyKey: gitClaim.IdempotencyKey,
	})
	if err != nil {
		t.Fatalf("SendCustodyStatus (unset handler) RPC error = %v", err)
	}
	if statusResp.Confirmed || statusResp.Found || !strings.Contains(statusResp.Error, ErrCustodyHandlerUnset.Error()) {
		t.Fatalf("unexpected status response when handler nil: %+v", statusResp)
	}

	// 2. Register CustodyHandler and verify authenticated round-trip + signature verification.
	records := make(map[string]CustodyApplyResponse)
	handler := &recordingCustodyHandler{
		onApply: func(_ context.Context, meta InboundMessageContext, req CustodyApplyRequest) (CustodyApplyResponse, error) {
			if meta.PeerNumber != parentNum || meta.PeerPub == nil || meta.PeerPub.ID() != parentPub.ID() {
				return CustodyApplyResponse{}, fmt.Errorf("unexpected peer meta %+v", meta)
			}
			resp := CustodyApplyResponse{
				RequestID:         req.RequestID,
				IdempotencyKey:    req.IdempotencyKey,
				Confirmed:         true,
				CustodianPeerID:   custodianNum,
				PolicyHash:        policyHash,
				ExternalReceiptID: "push-rcpt-1",
				PayloadSHA256:     req.Claim.PayloadSHA256,
				Output:            map[string]any{"pushed": "refs/heads/main"},
			}
			records[req.Claim.IdempotencyKey] = resp
			return resp, nil
		},
		onStatus: func(_ context.Context, meta InboundMessageContext, req CustodyStatusRequest) (CustodyStatusResponse, error) {
			rec, ok := records[req.IdempotencyKey]
			if !ok {
				return CustodyStatusResponse{Found: false, Confirmed: false, Status: "missing"}, nil
			}
			return CustodyStatusResponse{
				Found:             true,
				Confirmed:         rec.Confirmed,
				Status:            "confirmed",
				CustodianPeerID:   custodianNum,
				PolicyHash:        rec.PolicyHash,
				ExternalReceiptID: rec.ExternalReceiptID,
				PayloadSHA256:     rec.PayloadSHA256,
			}, nil
		},
	}
	custodianBridge.Federation.SetCustodyHandler(handler)
	if custodianBridge.Federation.CustodyHandler() == nil {
		t.Fatal("CustodyHandler() returned nil after registration")
	}

	applyOK, err := parentBridge.Federation.SendCustodyApply(ctx, custodianNum, CustodyApplyRequest{
		RequestID:      "req-git-ok",
		IdempotencyKey: gitClaim.IdempotencyKey,
		Namespace:      nex.CustodyNamespaceGitPush,
		Claim:          gitClaim,
	})
	if err != nil {
		t.Fatalf("SendCustodyApply round-trip: %v", err)
	}
	if !applyOK.Confirmed || applyOK.PolicyHash != policyHash || applyOK.ExternalReceiptID != "push-rcpt-1" {
		t.Fatalf("unexpected apply response: %+v", applyOK)
	}
	if err := VerifyCustodyApplyResponseWithPublic(applyOK, custodianPub); err != nil {
		t.Fatalf("VerifyCustodyApplyResponseWithPublic on wire reply: %v", err)
	}

	statusOK, err := parentBridge.Federation.SendCustodyStatus(ctx, custodianNum, CustodyStatusRequest{
		RequestID:      "st-git-ok",
		SwarmID:        "swm-cust-1",
		Namespace:      nex.CustodyNamespaceGitPush,
		IdempotencyKey: gitClaim.IdempotencyKey,
	})
	if err != nil {
		t.Fatalf("SendCustodyStatus round-trip: %v", err)
	}
	if !statusOK.Found || !statusOK.Confirmed || statusOK.ExternalReceiptID != "push-rcpt-1" {
		t.Fatalf("unexpected status response: %+v", statusOK)
	}
	if err := VerifyCustodyStatusResponse(statusOK, ed25519.PublicKey(custodianPub.Signing)); err != nil {
		t.Fatalf("VerifyCustodyStatusResponse on wire reply: %v", err)
	}

	// 3. Direct unauthorized / unverified peer injection on handleInboundCustodyOp MUST fail closed.
	beforeApply, beforeStatus := handler.counts()
	unlistedPeer := testPeerNum("rogu0000", "u")
	workerOnlyPeer := testPeerNum("wrko0000", "w")
	_, roguePub := mustNewNexIdentity(t)

	payloadJSON, err := json.Marshal(CustodyApplyRequest{
		RequestID:      "req-unauth-1",
		IdempotencyKey: gitClaim.IdempotencyKey,
		SourcePeer:     unlistedPeer,
		Namespace:      nex.CustodyNamespaceGitPush,
		Claim:          gitClaim,
		TimestampUTC:   now.Format(time.RFC3339Nano),
	})
	if err != nil {
		t.Fatalf("json.Marshal request: %v", err)
	}
	frameOp := remoteOpMessage{
		NectereOp:        OpCustodyApply,
		ProtoVersion:     ComlinkProtoV2,
		MsgID:            "msg-unauth-1",
		CustodyRequestID: "req-unauth-1",
		CustodyPayload:   payloadJSON,
	}

	ps := custodianBridge.Federation.PeerSessions
	ps.mu.Lock()
	ps.allowedWorkers[workerOnlyPeer] = roguePub.ID()
	ps.circuits[unlistedPeer] = &hostCircuit{
		peerNumber:    unlistedPeer,
		callID:        "call-unlisted",
		state:         CircuitOnline,
		protoVersion:  ComlinkProtoV2,
		helloVerified: true,
		peerPub:       &roguePub,
		peerPubID:     roguePub.ID(),
	}
	ps.circuits[workerOnlyPeer] = &hostCircuit{
		peerNumber:    workerOnlyPeer,
		callID:        "call-worker-only",
		state:         CircuitOnline,
		protoVersion:  ComlinkProtoV2,
		helloVerified: true,
		peerPub:       &roguePub,
		peerPubID:     roguePub.ID(),
	}
	wrongPinPeer := testPeerNum("pino0000", "p")
	ps.allowedParents[wrongPinPeer] = parentPub.ID()
	ps.circuits[wrongPinPeer] = &hostCircuit{
		peerNumber:    wrongPinPeer,
		callID:        "call-wrong-pin",
		state:         CircuitOnline,
		protoVersion:  ComlinkProtoV2,
		helloVerified: true,
		peerPub:       &roguePub,
		peerPubID:     roguePub.ID(), // mismatches allowedParents pin
	}
	unverifiedPeer := testPeerNum("unvo0000", "v")
	ps.allowedParents[unverifiedPeer] = roguePub.ID()
	ps.circuits[unverifiedPeer] = &hostCircuit{
		peerNumber:    unverifiedPeer,
		callID:        "call-unverified",
		state:         CircuitOnline,
		protoVersion:  ComlinkProtoV2,
		helloVerified: false, // not verified!
		peerPub:       &roguePub,
		peerPubID:     roguePub.ID(),
	}
	ps.mu.Unlock()

	ps.handleInboundCustodyOp(ctx, unlistedPeer, "call-unlisted", 1024, frameOp)
	ps.handleInboundCustodyOp(ctx, workerOnlyPeer, "call-worker-only", 1024, frameOp)
	ps.handleInboundCustodyOp(ctx, wrongPinPeer, "call-wrong-pin", 1024, frameOp)
	ps.handleInboundCustodyOp(ctx, unverifiedPeer, "call-unverified", 1024, frameOp)
	ps.handleInboundCustodyOp(ctx, parentNum, "wrong-call-id", 1024, frameOp)
	ps.handleInboundCustodyOp(ctx, parentNum, "any", MaxCustodyFrameBytes+1, frameOp)

	afterApply, afterStatus := handler.counts()
	if afterApply != beforeApply || afterStatus != beforeStatus {
		t.Fatalf("unauthorized frames reached handler: before=(%d,%d) after=(%d,%d)",
			beforeApply, beforeStatus, afterApply, afterStatus)
	}
}

func TestCustodyComlinkExternalCustodianContract(t *testing.T) {
	isolateComlinkEnv(t)
	parentSwarms := newTestSwarmMgr(t, nil)
	parentBridge, custodianBridge, _, custodianNum, _, custodianID := setupCustodyBridgePair(t, parentSwarms)
	custodianPub, err := custodianID.Public()
	if err != nil {
		t.Fatalf("custodianID.Public: %v", err)
	}

	ownerPub, ownerPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey owner: %v", err)
	}
	// manager.go already wired ComlinkExternalCustodian onto parentSwarms during StartWithClientOptions
	// with ownerPubSource=Escalation.OwnerPublicKey; verify steps 1-3 work via auto-wiring first.
	if err := parentBridge.Escalation.SetOwnerPublicKey(ownerPub); err != nil {
		t.Fatalf("Escalation.SetOwnerPublicKey: %v", err)
	}

	wp := newTestCustodyWitnesses(t)
	policyHash := testSHA256Hex([]byte("strict-boundary-policy-v1"))
	var (
		mu                     sync.Mutex
		forcedErrSig           bool
		forcedDropCardVerified bool
		overridePolicy         string
		appliedState           = make(map[string]CustodyApplyResponse)
	)

	custodianBridge.Federation.SetCustodyHandler(&recordingCustodyHandler{
		onApply: func(_ context.Context, _ InboundMessageContext, req CustodyApplyRequest) (CustodyApplyResponse, error) {
			if err := nex.VerifyBoundaryProofClaim(req.Claim, wp.policy(req.Claim.Namespace), time.Now().UTC()); err != nil {
				return CustodyApplyResponse{
					RequestID:       req.RequestID,
					Confirmed:       false,
					CustodianPeerID: custodianNum,
					Error:           err.Error(),
				}, nil
			}
			cardOK, vErr := VerifyCustodyActionCardReply(req.Claim, req.ActionCardReplyRaw, ownerPub, time.Now().UTC())
			if vErr != nil {
				return CustodyApplyResponse{
					RequestID:       req.RequestID,
					Confirmed:       false,
					CustodianPeerID: custodianNum,
					Error:           vErr.Error(),
				}, nil
			}

			mu.Lock()
			useBadSig := forcedErrSig
			dropCardVerified := forcedDropCardVerified
			pol := overridePolicy
			mu.Unlock()
			if pol == "" {
				pol = policyHash
			}
			if dropCardVerified {
				cardOK = false
			}

			resp := CustodyApplyResponse{
				RequestID:          req.RequestID,
				IdempotencyKey:     req.IdempotencyKey,
				Confirmed:          true,
				CustodianPeerID:    custodianNum,
				PolicyHash:         pol,
				ExternalReceiptID:  "ext-rcpt-" + req.Claim.ClaimID,
				PayloadSHA256:      req.Claim.PayloadSHA256,
				ActionCardVerified: cardOK,
				Output:             map[string]any{"custodian": "verified"},
			}
			if useBadSig {
				_, roguePriv, err := ed25519.GenerateKey(rand.Reader)
				if err != nil {
					return CustodyApplyResponse{}, err
				}
				return SignCustodyApplyResponse(roguePriv, resp)
			}
			mu.Lock()
			appliedState[req.IdempotencyKey] = resp
			mu.Unlock()
			return resp, nil
		},
		onStatus: func(_ context.Context, _ InboundMessageContext, req CustodyStatusRequest) (CustodyStatusResponse, error) {
			mu.Lock()
			rec, ok := appliedState[req.IdempotencyKey]
			mu.Unlock()
			if !ok {
				return CustodyStatusResponse{Found: false, Confirmed: false, Status: "missing"}, nil
			}
			return CustodyStatusResponse{
				Found:              true,
				Confirmed:          rec.Confirmed,
				Status:             "confirmed",
				CustodianPeerID:    rec.CustodianPeerID,
				PolicyHash:         rec.PolicyHash,
				ExternalReceiptID:  rec.ExternalReceiptID,
				PayloadSHA256:      rec.PayloadSHA256,
				ActionCardVerified: rec.ActionCardVerified,
			}, nil
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coordConv := "conv-cust-e2e-coord"
	snap, err := parentSwarms.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Custody RPC E2E",
		GoalPurpose:       "Verify end-to-end Comlink custody RPC contract",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	swarmID := snap.SwarmID

	marshalPayload := func(v map[string]any) json.RawMessage {
		b, mErr := json.Marshal(v)
		if mErr != nil {
			t.Fatalf("json.Marshal payload: %v", mErr)
		}
		return json.RawMessage(b)
	}

	// Configure custodian peer seams on BOTH release and git_push (zero local executors registered).
	if err := parentSwarms.SetExternalCustodianPeer(
		swarm.EffectNamespaceRelease,
		swarm.DefaultExternalCustodianPeer(swarm.EffectNamespaceRelease, custodianNum, policyHash),
	); err != nil {
		t.Fatalf("SetExternalCustodianPeer release: %v", err)
	}
	if err := parentSwarms.SetExternalCustodianPeer(
		swarm.EffectNamespaceGitPush,
		swarm.DefaultExternalCustodianPeer(swarm.EffectNamespaceGitPush, custodianNum, policyHash),
	); err != nil {
		t.Fatalf("SetExternalCustodianPeer git_push: %v", err)
	}

	// 1. Missing ActionCard on release MUST reject with ErrExternalCustodianActionCard.
	now := time.Now().UTC()
	relMissingClaim := makeSignedCustodyClaim(t, nex.CustodyNamespaceRelease, swarmID, "idem-rel-missing", []byte(`{"v":"1"}`), wp, now)
	if _, err := parentSwarms.EnqueueExternalEffect(ctx, swarm.EnqueueExternalEffectRequest{
		SwarmID:        swarmID,
		CallerConvID:   coordConv,
		EffectID:       "eff-rel-missing",
		Namespace:      swarm.EffectNamespaceRelease,
		EffectType:     "publish_release",
		Target:         "github:release/v1",
		IdempotencyKey: "idem-rel-missing",
		Payload:        marshalPayload(map[string]any{"claim": relMissingClaim}),
	}); err != nil {
		t.Fatalf("EnqueueExternalEffect release missing card: %v", err)
	}
	if _, err := parentSwarms.ApplyExternalEffect(ctx, swarm.ApplyExternalEffectRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-rel-missing",
	}); !errors.Is(err, swarm.ErrExternalCustodianActionCard) {
		t.Fatalf("expected ErrExternalCustodianActionCard for missing release ActionCard, got %v", err)
	}
	if curMissing, gErr := parentSwarms.GetExternalEffect(swarmID, coordConv, "eff-rel-missing"); gErr != nil || curMissing.Confirmed {
		t.Fatalf("missing ActionCard effect must NOT confirm: rec=%+v err=%v", curMissing, gErr)
	}

	// 2. Signed ActionCard on release confirms end-to-end via Swarm -> ComlinkExternalCustodian -> OpCustodyApply.
	relOKClaim := makeSignedCustodyClaim(t, nex.CustodyNamespaceRelease, swarmID, "idem-rel-ok", []byte(`{"v":"2"}`), wp, now)
	_, relOKWire := signTestCustodyActionCardReply(t, ownerPriv, relOKClaim, "approve", now)
	if _, err := parentSwarms.EnqueueExternalEffect(ctx, swarm.EnqueueExternalEffectRequest{
		SwarmID:        swarmID,
		CallerConvID:   coordConv,
		EffectID:       "eff-rel-ok",
		Namespace:      swarm.EffectNamespaceRelease,
		EffectType:     "publish_release",
		Target:         "github:release/v2",
		IdempotencyKey: "idem-rel-ok",
		Payload: marshalPayload(map[string]any{
			"claim":                 relOKClaim,
			"action_card_reply_raw": string(relOKWire),
		}),
	}); err != nil {
		t.Fatalf("EnqueueExternalEffect release ok: %v", err)
	}
	appliedOK, err := parentSwarms.ApplyExternalEffect(ctx, swarm.ApplyExternalEffectRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-rel-ok",
	})
	if err != nil {
		t.Fatalf("ApplyExternalEffect release ok: %v", err)
	}
	if !appliedOK.Confirmed || !appliedOK.ActionCardVerified || appliedOK.CustodianPolicyHash != policyHash {
		t.Fatalf("unexpected confirmed release record: %+v", appliedOK)
	}
	if len(appliedOK.CustodianReceiptSig) != ed25519.SignatureSize*2 {
		t.Fatalf("expected hex Ed25519 receipt signature, got len=%d", len(appliedOK.CustodianReceiptSig))
	}

	// Re-wire explicitly to obtain a handle for QueryEffectStatus and explicit key pinning.
	custodian := WireExternalCustodian(parentSwarms, parentBridge)
	if custodian == nil {
		t.Fatal("WireExternalCustodian returned nil")
	}
	stResp, err := custodian.QueryEffectStatus(ctx, custodianNum, CustodyStatusRequest{
		SwarmID:        swarmID,
		Namespace:      swarm.EffectNamespaceRelease,
		IdempotencyKey: "idem-rel-ok",
	})
	if err != nil || !stResp.Found || !stResp.Confirmed || !stResp.ActionCardVerified {
		t.Fatalf("QueryEffectStatus release ok = (%+v, %v)", stResp, err)
	}

	// 3. Autonomous git_push succeeds WITHOUT ActionCard.
	gitClaim := makeSignedCustodyClaim(t, nex.CustodyNamespaceGitPush, swarmID, "idem-git-auto", []byte(`{"ref":"refs/heads/main"}`), wp, now)
	if _, err := parentSwarms.EnqueueExternalEffect(ctx, swarm.EnqueueExternalEffectRequest{
		SwarmID:        swarmID,
		CallerConvID:   coordConv,
		EffectID:       "eff-git-auto",
		Namespace:      swarm.EffectNamespaceGitPush,
		EffectType:     "git_push",
		Target:         "origin/main",
		IdempotencyKey: "idem-git-auto",
		Payload:        marshalPayload(map[string]any{"claim": gitClaim}),
	}); err != nil {
		t.Fatalf("EnqueueExternalEffect git_push: %v", err)
	}
	appliedGit, err := parentSwarms.ApplyExternalEffect(ctx, swarm.ApplyExternalEffectRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-git-auto",
	})
	if err != nil {
		t.Fatalf("ApplyExternalEffect git_push: %v", err)
	}
	if !appliedGit.Confirmed || appliedGit.ActionCardVerified {
		t.Fatalf("unexpected git_push record: %+v", appliedGit)
	}

	// 4. Policy hash mismatch rejected with ErrExternalCustodianPolicy.
	mu.Lock()
	overridePolicy = testSHA256Hex([]byte("mismatched-policy"))
	mu.Unlock()
	gitMismatchClaim := makeSignedCustodyClaim(t, nex.CustodyNamespaceGitPush, swarmID, "idem-git-pol", []byte(`{"ref":"refs/heads/other"}`), wp, now)
	if _, err := parentSwarms.EnqueueExternalEffect(ctx, swarm.EnqueueExternalEffectRequest{
		SwarmID:        swarmID,
		CallerConvID:   coordConv,
		EffectID:       "eff-git-pol",
		Namespace:      swarm.EffectNamespaceGitPush,
		EffectType:     "git_push",
		Target:         "origin/other",
		IdempotencyKey: "idem-git-pol",
		Payload:        marshalPayload(map[string]any{"claim": gitMismatchClaim}),
	}); err != nil {
		t.Fatalf("EnqueueExternalEffect policy mismatch: %v", err)
	}
	if _, err := parentSwarms.ApplyExternalEffect(ctx, swarm.ApplyExternalEffectRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-git-pol",
	}); !errors.Is(err, swarm.ErrExternalCustodianPolicy) {
		t.Fatalf("expected ErrExternalCustodianPolicy, got %v", err)
	}
	if curBadPol, gErr := parentSwarms.GetExternalEffect(swarmID, coordConv, "eff-git-pol"); gErr != nil || curBadPol.Confirmed {
		t.Fatalf("policy mismatch effect must NOT confirm: rec=%+v err=%v", curBadPol, gErr)
	}
	mu.Lock()
	overridePolicy = ""
	mu.Unlock()

	// 5. Bad custodian Ed25519 signature rejected fail-closed with ErrCustodyResponseSignature / ErrExternalCustodianPolicy.
	if err := custodian.PinCustodianKey(custodianNum, ed25519.PublicKey(custodianPub.Signing)); err != nil {
		t.Fatalf("PinCustodianKey: %v", err)
	}
	mu.Lock()
	forcedErrSig = true
	mu.Unlock()
	gitSigClaim := makeSignedCustodyClaim(t, nex.CustodyNamespaceGitPush, swarmID, "idem-git-sig", []byte(`{"ref":"refs/heads/sig"}`), wp, now)
	if _, err := parentSwarms.EnqueueExternalEffect(ctx, swarm.EnqueueExternalEffectRequest{
		SwarmID:        swarmID,
		CallerConvID:   coordConv,
		EffectID:       "eff-git-sig",
		Namespace:      swarm.EffectNamespaceGitPush,
		EffectType:     "git_push",
		Target:         "origin/sig",
		IdempotencyKey: "idem-git-sig",
		Payload:        marshalPayload(map[string]any{"claim": gitSigClaim}),
	}); err != nil {
		t.Fatalf("EnqueueExternalEffect bad sig: %v", err)
	}
	if _, err := parentSwarms.ApplyExternalEffect(ctx, swarm.ApplyExternalEffectRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-git-sig",
	}); !errors.Is(err, swarm.ErrExternalCustodianPolicy) || !errors.Is(err, ErrCustodyResponseSignature) {
		t.Fatalf("expected ErrExternalCustodianPolicy wrapping ErrCustodyResponseSignature, got %v", err)
	}
	if curBadSig, gErr := parentSwarms.GetExternalEffect(swarmID, coordConv, "eff-git-sig"); gErr != nil || curBadSig.Confirmed {
		t.Fatalf("bad custodian signature effect must NOT confirm: rec=%+v err=%v", curBadSig, gErr)
	}
	mu.Lock()
	forcedErrSig = false
	mu.Unlock()

	// 6. Remote SoD/policy rejection on release with a valid signed ActionCard
	// MUST map to ErrExternalCustodianPolicy (never misclassified as ErrExternalCustodianActionCard).
	relSoDClaim := makeSignedCustodyClaim(t, nex.CustodyNamespaceRelease, swarmID, "idem-rel-sod", []byte(`{"v":"sod"}`), wp, now)
	relSoDClaim.BrokerID = relSoDClaim.AuthorPub.ID() // triggers nex.ErrCustodySoDViolation remotely
	_, relSoDWire := signTestCustodyActionCardReply(t, ownerPriv, relSoDClaim, "approve", now)
	if _, err := parentSwarms.EnqueueExternalEffect(ctx, swarm.EnqueueExternalEffectRequest{
		SwarmID:        swarmID,
		CallerConvID:   coordConv,
		EffectID:       "eff-rel-sod",
		Namespace:      swarm.EffectNamespaceRelease,
		EffectType:     "publish_release",
		Target:         "github:release/sod",
		IdempotencyKey: "idem-rel-sod",
		Payload: marshalPayload(map[string]any{
			"claim":                 relSoDClaim,
			"action_card_reply_raw": string(relSoDWire),
		}),
	}); err != nil {
		t.Fatalf("EnqueueExternalEffect release SoD reject: %v", err)
	}
	if _, err := parentSwarms.ApplyExternalEffect(ctx, swarm.ApplyExternalEffectRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-rel-sod",
	}); !errors.Is(err, swarm.ErrExternalCustodianPolicy) || errors.Is(err, swarm.ErrExternalCustodianActionCard) {
		t.Fatalf("expected ErrExternalCustodianPolicy (and not ActionCard) for remote release SoD rejection, got %v", err)
	}
	if curRelSoD, gErr := parentSwarms.GetExternalEffect(swarmID, coordConv, "eff-rel-sod"); gErr != nil || curRelSoD.Confirmed {
		t.Fatalf("remote SoD rejection effect must NOT confirm: rec=%+v err=%v", curRelSoD, gErr)
	}

	// 7. Confirmed=true with ActionCardVerified=false on release MUST still fail closed with ErrExternalCustodianActionCard.
	mu.Lock()
	forcedDropCardVerified = true
	mu.Unlock()
	relUnverifiedCardClaim := makeSignedCustodyClaim(t, nex.CustodyNamespaceRelease, swarmID, "idem-rel-unverified-card", []byte(`{"v":"unverified-card"}`), wp, now)
	_, relUnverifiedCardWire := signTestCustodyActionCardReply(t, ownerPriv, relUnverifiedCardClaim, "approve", now)
	if _, err := parentSwarms.EnqueueExternalEffect(ctx, swarm.EnqueueExternalEffectRequest{
		SwarmID:        swarmID,
		CallerConvID:   coordConv,
		EffectID:       "eff-rel-unverified-card",
		Namespace:      swarm.EffectNamespaceRelease,
		EffectType:     "publish_release",
		Target:         "github:release/unverified-card",
		IdempotencyKey: "idem-rel-unverified-card",
		Payload: marshalPayload(map[string]any{
			"claim":                 relUnverifiedCardClaim,
			"action_card_reply_raw": string(relUnverifiedCardWire),
		}),
	}); err != nil {
		t.Fatalf("EnqueueExternalEffect release unverified card: %v", err)
	}
	if _, err := parentSwarms.ApplyExternalEffect(ctx, swarm.ApplyExternalEffectRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-rel-unverified-card",
	}); !errors.Is(err, swarm.ErrExternalCustodianActionCard) {
		t.Fatalf("expected ErrExternalCustodianActionCard when Confirmed=true with ActionCardVerified=false, got %v", err)
	}
	if curUnvCard, gErr := parentSwarms.GetExternalEffect(swarmID, coordConv, "eff-rel-unverified-card"); gErr != nil || curUnvCard.Confirmed {
		t.Fatalf("ActionCardVerified=false release effect must NOT confirm: rec=%+v err=%v", curUnvCard, gErr)
	}
	mu.Lock()
	forcedDropCardVerified = false
	mu.Unlock()

	// 8. Unset custodian handler during live RPC fails closed with ErrExternalCustodianUnavailable
	// on BOTH git_push and release (with valid ActionCard).
	custodianBridge.Federation.SetCustodyHandler(nil)
	gitUnsetClaim := makeSignedCustodyClaim(t, nex.CustodyNamespaceGitPush, swarmID, "idem-git-unset", []byte(`{"ref":"refs/heads/unset"}`), wp, now)
	if _, err := parentSwarms.EnqueueExternalEffect(ctx, swarm.EnqueueExternalEffectRequest{
		SwarmID:        swarmID,
		CallerConvID:   coordConv,
		EffectID:       "eff-git-unset",
		Namespace:      swarm.EffectNamespaceGitPush,
		EffectType:     "git_push",
		Target:         "origin/unset",
		IdempotencyKey: "idem-git-unset",
		Payload:        marshalPayload(map[string]any{"claim": gitUnsetClaim}),
	}); err != nil {
		t.Fatalf("EnqueueExternalEffect unset git_push: %v", err)
	}
	if _, err := parentSwarms.ApplyExternalEffect(ctx, swarm.ApplyExternalEffectRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-git-unset",
	}); !errors.Is(err, swarm.ErrExternalCustodianUnavailable) {
		t.Fatalf("expected ErrExternalCustodianUnavailable when custodian handler unset on git_push, got %v", err)
	}

	relUnsetClaim := makeSignedCustodyClaim(t, nex.CustodyNamespaceRelease, swarmID, "idem-rel-unset", []byte(`{"v":"unset"}`), wp, now)
	_, relUnsetWire := signTestCustodyActionCardReply(t, ownerPriv, relUnsetClaim, "approve", now)
	if _, err := parentSwarms.EnqueueExternalEffect(ctx, swarm.EnqueueExternalEffectRequest{
		SwarmID:        swarmID,
		CallerConvID:   coordConv,
		EffectID:       "eff-rel-unset",
		Namespace:      swarm.EffectNamespaceRelease,
		EffectType:     "publish_release",
		Target:         "github:release/unset",
		IdempotencyKey: "idem-rel-unset",
		Payload: marshalPayload(map[string]any{
			"claim":                 relUnsetClaim,
			"action_card_reply_raw": string(relUnsetWire),
		}),
	}); err != nil {
		t.Fatalf("EnqueueExternalEffect unset release: %v", err)
	}
	if _, err := parentSwarms.ApplyExternalEffect(ctx, swarm.ApplyExternalEffectRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-rel-unset",
	}); !errors.Is(err, swarm.ErrExternalCustodianUnavailable) || errors.Is(err, swarm.ErrExternalCustodianActionCard) {
		t.Fatalf("expected ErrExternalCustodianUnavailable (and not ActionCard) when custodian handler unset on release, got %v", err)
	}
	if curRelUnset, gErr := parentSwarms.GetExternalEffect(swarmID, coordConv, "eff-rel-unset"); gErr != nil || curRelUnset.Confirmed {
		t.Fatalf("unset handler release effect must NOT confirm: rec=%+v err=%v", curRelUnset, gErr)
	}
}
