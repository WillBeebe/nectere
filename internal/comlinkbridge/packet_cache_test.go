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
	"math/bits"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
)

func genTestEd25519(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ed25519.GenerateKey: %v", err)
	}
	return pub, priv
}

func makeSignedTestPacket(t *testing.T, priv ed25519.PrivateKey, swarmID, streamID string, kind PacketKind, seq, total uint64, prevHash string, payload []byte) SignedPacket {
	t.Helper()
	pkt, err := SignPacket(priv, SignedPacket{
		Version:        PacketWireVersion,
		StreamID:       streamID,
		SwarmID:        swarmID,
		Kind:           kind,
		Seq:            seq,
		Total:          total,
		PrevPacketHash: prevHash,
		Payload:        payload,
		TimestampUTC:   time.Date(2026, 12, 13, 1, 0, int(seq%60), 0, time.UTC).Format(time.RFC3339Nano),
	})
	if err != nil {
		t.Fatalf("SignPacket(seq=%d): %v", seq, err)
	}
	return pkt
}

func TestPacket_KindsAndMTUValidation(t *testing.T) {
	wantKinds := []PacketKind{
		PacketKindWork, PacketKindReview, PacketKindAudit, PacketKindArtifact,
		PacketKindBundle, PacketKindReplLog, PacketKindTranscript, PacketKindRelease,
	}
	gotKinds := AllPacketKinds()
	if !slices.Equal(gotKinds, wantKinds) {
		t.Fatalf("AllPacketKinds = %v, want %v", gotKinds, wantKinds)
	}
	for _, k := range wantKinds {
		if !k.Valid() {
			t.Fatalf("expected kind %q to be valid", k)
		}
	}
	for _, bad := range []PacketKind{"", "unknown", "WORK", "chunk"} {
		if bad.Valid() {
			t.Fatalf("expected kind %q to be invalid", bad)
		}
	}

	if DefaultPacketMTU != 4096 {
		t.Fatalf("DefaultPacketMTU = %d, want 4096", DefaultPacketMTU)
	}
	if MaxPacketBulkBytes != 65536 {
		t.Fatalf("MaxPacketBulkBytes = %d, want 65536", MaxPacketBulkBytes)
	}

	pub, priv := genTestEd25519(t)
	bulk := bytes.Repeat([]byte("B"), MaxPacketBulkBytes)
	bulkPkt := makeSignedTestPacket(t, priv, "swm-1", "stream-bulk", PacketKindBundle, 0, 1, "", bulk)
	if err := VerifyPacket(bulkPkt, pub); err != nil {
		t.Fatalf("VerifyPacket(64 KiB bulk): %v", err)
	}

	tooBig := make([]byte, MaxPacketBulkBytes+1)
	if _, err := SignPacket(priv, SignedPacket{
		StreamID: "stream-big",
		Kind:     PacketKindBundle,
		Payload:  tooBig,
	}); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("SignPacket(>64 KiB) err = %v, want ErrPacketTooLarge", err)
	}
}

func TestPacket_Ed25519SignVerifyAndTamperRejection(t *testing.T) {
	pub, priv := genTestEd25519(t)
	wrongPub, wrongPriv := genTestEd25519(t)

	payload := []byte("verified packet body over multipath lanes")
	pkt := makeSignedTestPacket(t, priv, "swm-alpha", "stream-1", PacketKindWork, 0, 2, "", payload)

	// Verify raw domain separation matches "nexum/packet/v1\x00".
	signingBytes, err := pkt.SigningBytes()
	if err != nil {
		t.Fatalf("SigningBytes: %v", err)
	}
	if !bytes.HasPrefix(signingBytes, []byte("nexum/packet/v1\x00")) {
		t.Fatalf("SigningBytes missing nexum/packet/v1\\x00 domain prefix")
	}
	if !ed25519.Verify(pub, signingBytes, pkt.Signature) {
		t.Fatal("raw ed25519.Verify failed under nexum/packet/v1\\x00 domain")
	}
	if err := VerifyPacket(pkt, pub); err != nil {
		t.Fatalf("VerifyPacket valid: %v", err)
	}

	// Wrong author key must fail closed.
	if err := VerifyPacket(pkt, wrongPub); !errors.Is(err, ErrPacketSignature) {
		t.Fatalf("VerifyPacket(wrongPub) = %v, want ErrPacketSignature", err)
	}

	// Swapping AuthorPubKey + re-signing with wrong key must still fail against pinned pub.
	forged := makeSignedTestPacket(t, wrongPriv, "swm-alpha", "stream-1", PacketKindWork, 0, 2, "", payload)
	if err := VerifyPacket(forged, pub); !errors.Is(err, ErrPacketSignature) {
		t.Fatalf("VerifyPacket(forged signer) = %v, want ErrPacketSignature", err)
	}

	// Tampered payload, digest, length, seq, prev hash, swarm, or signature must fail.
	cases := []struct {
		name   string
		mutate func(*SignedPacket)
		want   error
	}{
		{"tamper_payload", func(p *SignedPacket) { p.Payload[0] ^= 0xff }, ErrPacketDigest},
		{"tamper_payload_sha", func(p *SignedPacket) { p.PayloadSHA256 = strings.Repeat("0", 64) }, ErrPacketDigest},
		{"tamper_payload_len", func(p *SignedPacket) { p.PayloadLen++ }, ErrInvalidPacket},
		{"tamper_seq", func(p *SignedPacket) { p.Seq = 1 }, ErrPacketSignature},
		{"tamper_swarm", func(p *SignedPacket) { p.SwarmID = "swm-evil" }, ErrPacketSignature},
		{"tamper_prev_hash", func(p *SignedPacket) { p.PrevPacketHash = strings.Repeat("a", 64) }, ErrPacketSignature},
		{"tamper_sig", func(p *SignedPacket) { p.Signature[0] ^= 0xff }, ErrPacketSignature},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cp := pkt.Clone()
			tc.mutate(&cp)
			if err := VerifyPacket(cp, pub); !errors.Is(err, tc.want) {
				t.Fatalf("VerifyPacket(%s) = %v, want %v", tc.name, err, tc.want)
			}
		})
	}

	// Nexum Identity / Public wrapper round-trip and wrong-identity rejection.
	idA, pubA := mustID(t)
	_, pubB := mustID(t)
	idPkt, err := SignPacketWithIdentity(idA, SignedPacket{
		StreamID: "stream-id",
		SwarmID:  "swm-id",
		Kind:     PacketKindReview,
		Payload:  []byte("review payload"),
	})
	if err != nil {
		t.Fatalf("SignPacketWithIdentity: %v", err)
	}
	if err := VerifyPacketWithIdentity(idPkt, pubA); err != nil {
		t.Fatalf("VerifyPacketWithIdentity(pubA): %v", err)
	}
	if err := VerifyPacketWithIdentity(idPkt, pubB); !errors.Is(err, ErrPacketSignature) {
		t.Fatalf("VerifyPacketWithIdentity(pubB) = %v, want ErrPacketSignature", err)
	}

	// Live PrevPacketHash chain verification and break detection.
	p0 := makeSignedTestPacket(t, priv, "swm-chain", "stream-chain", PacketKindReplLog, 0, 3, "", []byte("line-0"))
	p1 := makeSignedTestPacket(t, priv, "swm-chain", "stream-chain", PacketKindReplLog, 1, 3, p0.PacketHash(), []byte("line-1"))
	p2 := makeSignedTestPacket(t, priv, "swm-chain", "stream-chain", PacketKindReplLog, 2, 3, p1.PacketHash(), []byte("line-2"))
	if err := VerifyPacketChain([]SignedPacket{p0, p1, p2}, pub); err != nil {
		t.Fatalf("VerifyPacketChain(valid): %v", err)
	}
	broken := makeSignedTestPacket(t, priv, "swm-chain", "stream-chain", PacketKindReplLog, 2, 3, p0.PacketHash(), []byte("line-2-skipped"))
	if err := VerifyPacketChain([]SignedPacket{p0, p1, broken}, pub); !errors.Is(err, ErrPacketChain) {
		t.Fatalf("VerifyPacketChain(broken link) = %v, want ErrPacketChain", err)
	}
}

func TestPacket_MerkleRootAndOutOfOrderInclusion(t *testing.T) {
	pub, priv := genTestEd25519(t)

	// Verify leaf/node domain separators directly across power-of-2 and odd leaf counts.
	for _, count := range []int{1, 2, 3, 5, 7, 8, 13, 64} {
		hashes := make([]string, count)
		for i := 0; i < count; i++ {
			sum := sha256.Sum256([]byte(fmt.Sprintf("leaf-%d-%d", count, i)))
			hashes[i] = hex.EncodeToString(sum[:])
		}
		tree, err := BuildPacketMerkleTree(hashes)
		if err != nil {
			t.Fatalf("BuildPacketMerkleTree(%d): %v", count, err)
		}
		root := tree.Root()
		wantDepth := 0
		if count > 1 {
			wantDepth = bits.Len(uint(count - 1))
		}
		for idx := 0; idx < count; idx++ {
			proof, err := tree.Proof(uint64(idx))
			if err != nil {
				t.Fatalf("Proof(%d/%d): %v", idx, count, err)
			}
			if len(proof.Siblings) != wantDepth {
				t.Fatalf("count=%d idx=%d: proof depth=%d, want O(log N)=%d", count, idx, len(proof.Siblings), wantDepth)
			}
			if err := VerifyPacketMerkleProof(hashes[idx], proof, root); err != nil {
				t.Fatalf("VerifyPacketMerkleProof(%d/%d): %v", idx, count, err)
			}
			// Forged leaf hash or flipped sibling must fail.
			if count > 1 {
				badProof := *proof.Clone()
				badProof.Siblings[0] = strings.Repeat("f", 64)
				if err := VerifyPacketMerkleProof(hashes[idx], badProof, root); !errors.Is(err, ErrPacketMerkleProof) {
					t.Fatalf("tampered sibling accepted for count=%d idx=%d", count, idx)
				}
			}
		}
	}

	// Verify explicit leaf vs internal node domain separation ("nexum/packet-merkle-leaf/v1\x00" vs "nexum/packet-merkle-node/v1\x00").
	h0 := sha256.Sum256([]byte("a"))
	h1 := sha256.Sum256([]byte("b"))
	leaf0 := PacketMerkleLeafHash(h0)
	leaf1 := PacketMerkleLeafHash(h1)
	wantRoot := PacketMerkleNodeHash(leaf0, leaf1)
	if !bytes.Equal(leaf0[:], func() []byte {
		h := sha256.New()
		h.Write([]byte("nexum/packet-merkle-leaf/v1\x00"))
		h.Write(h0[:])
		return h.Sum(nil)
	}()) {
		t.Fatal("PacketMerkleLeafHash domain mismatch")
	}
	if !bytes.Equal(wantRoot[:], func() []byte {
		h := sha256.New()
		h.Write([]byte("nexum/packet-merkle-node/v1\x00"))
		h.Write(leaf0[:])
		h.Write(leaf1[:])
		return h.Sum(nil)
	}()) {
		t.Fatal("PacketMerkleNodeHash domain mismatch")
	}
	gotRootHex, err := ComputePacketMerkleRoot([]string{hex.EncodeToString(h0[:]), hex.EncodeToString(h1[:])})
	if err != nil || gotRootHex != hex.EncodeToString(wantRoot[:]) {
		t.Fatalf("ComputePacketMerkleRoot = %q (%v), want %x", gotRootHex, err, wantRoot)
	}

	// Packetize 100 KiB payload at default 4 KiB MTU -> 25 packets, verify out of order!
	fullPayload := make([]byte, 100*1024+123)
	for i := range fullPayload {
		fullPayload[i] = byte((i*31 + 7) & 0xff)
	}
	manifest, packets, seal, err := PacketizePayload(priv, PacketStreamConfig{
		StreamID:     "stream-ooo-25",
		SwarmID:      "swm-ooo",
		TaskID:       "task-1",
		Generation:   2,
		Kind:         PacketKindArtifact,
		FinalSummary: "100 KiB artifact transfer",
	}, fullPayload)
	if err != nil {
		t.Fatalf("PacketizePayload: %v", err)
	}
	if len(packets) != 26 {
		t.Fatalf("expected 26 MTU=4096 packets for 100 KiB+123B, got %d", len(packets))
	}
	if err := VerifyPacketManifest(manifest, pub); err != nil {
		t.Fatalf("VerifyPacketManifest: %v", err)
	}

	// Verify packets strictly in reverse/shuffled order using only Manifest + O(log N) MerkleProof.
	reversed := slices.Clone(packets)
	slices.Reverse(reversed)
	for _, pkt := range reversed {
		if err := VerifyPacket(pkt, pub); err != nil {
			t.Fatalf("out-of-order VerifyPacket(seq=%d): %v", pkt.Seq, err)
		}
		if err := VerifySignedPacketMerkleProof(pkt, manifest.MerkleRoot, manifest.TotalPackets); err != nil {
			t.Fatalf("out-of-order VerifySignedPacketMerkleProof(seq=%d): %v", pkt.Seq, err)
		}
	}

	// Tampered packet index swap in proof must be rejected.
	swapped := packets[3].Clone()
	swapped.MerkleProof = packets[4].MerkleProof.Clone()
	if err := VerifySignedPacketMerkleProof(swapped, manifest.MerkleRoot, manifest.TotalPackets); !errors.Is(err, ErrPacketMerkleProof) {
		t.Fatalf("expected mismatched proof index rejection, got %v", err)
	}

	// End-to-end stream verification passes on original order and fails if truncated/tampered.
	if err := VerifyPacketStreamComplete(&manifest, packets, seal, pub); err != nil {
		t.Fatalf("VerifyPacketStreamComplete: %v", err)
	}
	if err := VerifyPacketStreamComplete(&manifest, packets[:len(packets)-1], seal, pub); !errors.Is(err, ErrPacketSeal) {
		t.Fatalf("expected truncated stream rejection, got %v", err)
	}
}

func TestPacket_WireOpsHaveWantAckRLEBitset(t *testing.T) {
	pub, priv := genTestEd25519(t)

	// Test bitset & RLE round-trip across diverse sparsity and non-byte-aligned counts.
	cases := []struct {
		name     string
		baseSeq  uint64
		bitCount uint64
		present  []uint64
	}{
		{"empty", 0, 0, nil},
		{"single_bit_set", 0, 1, []uint64{0}},
		{"single_bit_unset", 0, 1, nil},
		{"dense_long_run_with_hole", 0, 1000, func() []uint64 {
			out := make([]uint64, 0, 999)
			for i := uint64(0); i < 1000; i++ {
				if i != 500 {
					out = append(out, i)
				}
			}
			return out
		}()},
		{"alternating_65_bits", 10, 65, func() []uint64 {
			var out []uint64
			for i := uint64(10); i < 75; i += 2 {
				out = append(out, i)
			}
			return out
		}()},
		{"all_zeros_9", 0, 9, nil},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hb, err := NewPacketHaveBitset("s1", "swm", tc.baseSeq, tc.bitCount, tc.present)
			if err != nil {
				t.Fatalf("NewPacketHaveBitset: %v", err)
			}
			hr, err := NewPacketHaveRLE("s1", "swm", tc.baseSeq, tc.bitCount, tc.present)
			if err != nil {
				t.Fatalf("NewPacketHaveRLE: %v", err)
			}
			ha, err := NewPacketHaveAuto("s1", "swm", tc.baseSeq, tc.bitCount, tc.present)
			if err != nil {
				t.Fatalf("NewPacketHaveAuto: %v", err)
			}
			for _, h := range []PacketHave{hb, hr, ha} {
				got, err := h.DecodeSeqs()
				if err != nil {
					t.Fatalf("DecodeSeqs(%s): %v", h.Encoding, err)
				}
				if !slices.Equal(got, tc.present) {
					t.Fatalf("encoding=%s got=%v, want=%v", h.Encoding, got, tc.present)
				}
				if tc.bitCount > 0 {
					wantFirst := len(tc.present) > 0 && tc.present[0] == tc.baseSeq
					hasFirst, err := h.HasSeq(tc.baseSeq)
					if err != nil || hasFirst != wantFirst {
						t.Fatalf("HasSeq(%d) = %v (%v), want %v", tc.baseSeq, hasFirst, err, wantFirst)
					}
				}
			}
		})
	}

	// Verify RLE achieves dramatic compression on dense 1000-bit run with single hole.
	densePresent := make([]uint64, 0, 999)
	for i := uint64(0); i < 1000; i++ {
		if i != 500 {
			densePresent = append(densePresent, i)
		}
	}
	denseAuto, err := NewPacketHaveAuto("s1", "swm", 0, 1000, densePresent)
	if err != nil {
		t.Fatalf("NewPacketHaveAuto(dense): %v", err)
	}
	if denseAuto.Encoding != BitsetEncodingRLE || len(denseAuto.Data) >= 16 {
		t.Fatalf("expected compact RLE for dense 1000-bit run, got encoding=%s len=%d", denseAuto.Encoding, len(denseAuto.Data))
	}

	// Malformed RLE and non-zero padding bits must fail closed.
	if _, _, err := DecodeBitsetRLE([]byte{0xff, 0x01, 0x01}, 100); !errors.Is(err, ErrInvalidPacketOp) {
		t.Fatalf("expected bad RLE header rejection, got %v", err)
	}
	if _, _, err := DecodeBitsetRLE([]byte{packetRLEVersion1, 0x05, 0x00}, 100); !errors.Is(err, ErrInvalidPacketOp) {
		t.Fatalf("expected zero-run RLE rejection, got %v", err)
	}
	if _, err := DecodeSeqsFromBitset(0, 3, []byte{0x80}); !errors.Is(err, ErrInvalidPacketOp) {
		t.Fatalf("expected non-zero padding bits rejection, got %v", err)
	}

	// PacketWant range normalization and bounds checks.
	want, err := NewPacketWant("s1", "swm", []PacketRange{
		{Start: 10, End: 12},
		{Start: 2, End: 5},
		{Start: 5, End: 7},
		{Start: 4, End: 6},
	}, 10, 1734000000000)
	if err != nil {
		t.Fatalf("NewPacketWant: %v", err)
	}
	wantRanges := []PacketRange{{Start: 2, End: 7}, {Start: 10, End: 12}}
	if !slices.Equal(want.Ranges, wantRanges) {
		t.Fatalf("normalized ranges = %v, want %v", want.Ranges, wantRanges)
	}
	if totalWanted, err := want.TotalWanted(); err != nil || totalWanted != 7 {
		t.Fatalf("TotalWanted = %d (%v), want 7", totalWanted, err)
	}
	if !want.Contains(6) || want.Contains(7) || !want.Contains(10) {
		t.Fatal("PacketWant.Contains check failed")
	}
	if _, err := NewPacketWant("s1", "swm", []PacketRange{{Start: 5, End: 5}}, 1, 0); !errors.Is(err, ErrInvalidPacketOp) {
		t.Fatalf("expected empty range Start==End rejection, got %v", err)
	}

	// PacketAck cumulative + selective bitset + RLE + EchoTimestampMs.
	echoTs := int64(1734050001234)
	for _, enc := range []PacketBitsetEncoding{BitsetEncodingBitset, BitsetEncodingRLE, BitsetEncodingAuto} {
		ack, err := NewPacketAckFromSeqs("s1", "swm", 12, []uint64{0, 1, 2, 4, 7, 11}, echoTs, echoTs+5, enc)
		if err != nil {
			t.Fatalf("NewPacketAckFromSeqs(%s): %v", enc, err)
		}
		if ack.CumulativeAck != 3 || ack.EchoTimestampMs != echoTs || ack.Complete {
			t.Fatalf("unexpected ack metadata (%s): %+v", enc, ack)
		}
		selSeqs, err := ack.SelectiveSeqs()
		if err != nil || !slices.Equal(selSeqs, []uint64{4, 7, 11}) {
			t.Fatalf("SelectiveSeqs(%s) = %v (%v), want [4 7 11]", enc, selSeqs, err)
		}
		for _, seq := range []uint64{0, 1, 2, 4, 7, 11} {
			ok, err := ack.IsAcked(seq)
			if err != nil || !ok {
				t.Fatalf("IsAcked(%d) = %v (%v), want true", seq, ok, err)
			}
		}
		for _, seq := range []uint64{3, 5, 6, 8, 9, 10, 12} {
			ok, err := ack.IsAcked(seq)
			if err != nil || ok {
				t.Fatalf("IsAcked(%d) = %v (%v), want false", seq, ok, err)
			}
		}
	}

	// All 6 PacketWireEnvelope JSON round-trips.
	manifest, pkts, seal, err := PacketizePayload(priv, PacketStreamConfig{
		StreamID: "s1",
		SwarmID:  "swm",
		Kind:     PacketKindRelease,
	}, []byte("hello multipath packet world"))
	if err != nil {
		t.Fatalf("PacketizePayload: %v", err)
	}
	ackFull, err := NewPacketAckFromSeqs("s1", "swm", 1, []uint64{0}, echoTs, echoTs+2, BitsetEncodingRLE)
	if err != nil {
		t.Fatalf("NewPacketAckFromSeqs(full): %v", err)
	}
	envelopes := []PacketWireEnvelope{
		NewPacketManifestEnvelope("m-1", 100, manifest),
		NewPacketDataEnvelope("m-2", 101, pkts[0]),
		NewPacketHaveEnvelope("m-3", 102, denseAuto),
		NewPacketWantEnvelope("m-4", 103, want),
		NewPacketAckEnvelope("m-5", 104, ackFull),
		NewPacketSealEnvelope("m-6", 105, seal),
	}
	for _, env := range envelopes {
		raw, err := MarshalPacketEnvelope(env)
		if err != nil {
			t.Fatalf("MarshalPacketEnvelope(%s): %v", env.NectereOp, err)
		}
		decoded, err := UnmarshalPacketEnvelope(raw)
		if err != nil {
			t.Fatalf("UnmarshalPacketEnvelope(%s): %v", env.NectereOp, err)
		}
		if decoded.NectereOp != env.NectereOp || decoded.StreamID != env.StreamID {
			t.Fatalf("round-trip mismatch: got (%s, %s), want (%s, %s)", decoded.NectereOp, decoded.StreamID, env.NectereOp, env.StreamID)
		}
	}
	if err := VerifyPacket(*envelopes[1].Packet, pub); err != nil {
		t.Fatalf("VerifyPacket after JSON round-trip: %v", err)
	}

	// Oversized wire frame rejected before JSON decode.
	if _, err := UnmarshalPacketEnvelope(bytes.Repeat([]byte("{"), MaxPacketWireFrameBytes+1)); !errors.Is(err, ErrInvalidPacketOp) {
		t.Fatalf("expected oversized wire frame rejection, got %v", err)
	}
}

func TestPacket_DataLanesRegistrationAndStriping(t *testing.T) {
	// 1. Verify all 6 OpPacket* constants are registered in isDataLaneOp while control ops stay false.
	wantPacketOps := []string{
		OpPacketManifest, OpPacketData, OpPacketHave,
		OpPacketWant, OpPacketAck, OpPacketSeal,
	}
	for _, op := range wantPacketOps {
		if !isDataLaneOp(op) {
			t.Fatalf("isDataLaneOp(%q) = false, want true", op)
		}
	}
	for _, ctrlOp := range []string{OpHostHello, OpHostHeartbeat, OpHostCapacity, OpTaskCancel} {
		if isDataLaneOp(ctrlOp) {
			t.Fatalf("isDataLaneOp(%q) = true, want false", ctrlOp)
		}
	}

	// 2. Verify live K=4 data-lane striping isolates OpPacket* frames off the primary control lane.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	numA := testPeerNum("1111aaaa", "a")
	numB := testPeerNum("2222bbbb", "b")
	brA, _, brB, _, router := setupTwoDaemonPair(t, ctx, numA, numB,
		FederationOptions{DualLane: true, DataLaneCount: DefaultComlinkDataLanes},
		FederationOptions{AllowedParentsRaw: numA, DualLane: true, DataLaneCount: DefaultComlinkDataLanes},
	)
	mustRegMember(t, brA.Federation, "swm-pkt-lanes", "w-init", swarm.RoleWorker, "peer-b")
	waitCondition(t, 5*time.Second, "circuits online v2", func() bool {
		ia, okA := brA.Federation.CircuitInfo(numB)
		ib, okB := brB.Federation.CircuitInfo(numA)
		return okA && okB && ia.State == CircuitOnline && ia.HelloVerified && ib.State == CircuitOnline && ib.HelloVerified
	})
	brA.Federation.ensureDataLanesAsync(numB)
	waitCondition(t, 6*time.Second, "K=4 data lanes active", func() bool {
		return brA.Federation.ActiveDataLaneCount(numB) == 4 && brB.Federation.ActiveDataLaneCount(numA) == 4
	})

	infoA, _ := brA.Federation.CircuitInfo(numB)
	ctrlCall := infoA.CallID
	clientA := brA.Federation.client

	_, priv := genTestEd25519(t)
	manifest, pkts, seal, err := PacketizePayload(priv, PacketStreamConfig{
		StreamID: "lane-stream",
		SwarmID:  "swm-pkt-lanes",
		Kind:     PacketKindWork,
		MTU:      512,
	}, bytes.Repeat([]byte("S"), 10*512))
	if err != nil {
		t.Fatalf("PacketizePayload: %v", err)
	}
	wantFrame, _ := NewPacketWant("lane-stream", "swm-pkt-lanes", []PacketRange{{Start: 0, End: 2}}, 2, 100)
	haveFrame, _ := NewPacketHaveRLE("lane-stream", "swm-pkt-lanes", 0, 10, []uint64{0, 1, 2})
	ackFrame, _ := NewPacketAckFromSeqs("lane-stream", "swm-pkt-lanes", 10, []uint64{0, 1, 2}, 100, 105, BitsetEncodingRLE)

	envs := []PacketWireEnvelope{
		NewPacketManifestEnvelope("pm-1", 100, manifest),
		NewPacketHaveEnvelope("ph-1", 101, haveFrame),
		NewPacketWantEnvelope("pw-1", 102, wantFrame),
		NewPacketAckEnvelope("pa-1", 103, ackFrame),
		NewPacketSealEnvelope("ps-1", 104, seal),
	}
	for i, pkt := range pkts {
		envs = append(envs, NewPacketDataEnvelope(fmt.Sprintf("pd-%d", i), int64(110+i), pkt))
	}

	var wg sync.WaitGroup
	for _, env := range envs {
		env := env
		wg.Add(1)
		go func() {
			defer wg.Done()
			raw, mErr := json.Marshal(env)
			if mErr != nil {
				t.Errorf("marshal %s: %v", env.NectereOp, mErr)
				return
			}
			op := remoteOpMessage{NectereOp: env.NectereOp, ProtoVersion: ComlinkProtoV2, MsgID: env.MsgID}
			if sErr := brA.Federation.sendFrameViaDataLaneOrControl(ctx, clientA, numB, ctrlCall, op, raw); sErr != nil {
				t.Errorf("sendFrameViaDataLaneOrControl(%s): %v", env.NectereOp, sErr)
			}
		}()
	}
	wg.Wait()

	packetCalls := make(map[string]int)
	opsSeen := make(map[string]int)
	waitCondition(t, 4*time.Second, "all packet frames recorded on router", func() bool {
		router.mu.Lock()
		defer router.mu.Unlock()
		clear(packetCalls)
		clear(opsSeen)
		for _, rec := range router.aSays {
			if IsPacketOp(rec.Op) {
				packetCalls[rec.Call]++
				opsSeen[rec.Op]++
			}
		}
		total := 0
		for _, c := range packetCalls {
			total += c
		}
		return total == len(envs)
	})

	if _, onCtrl := packetCalls[ctrlCall]; onCtrl {
		t.Fatalf("packet ops unexpectedly used primary control call %s: %v", ctrlCall, packetCalls)
	}
	if len(packetCalls) < 2 {
		t.Fatalf("expected packet ops striped across >=2 of K=4 data lanes, got %v", packetCalls)
	}
	for _, op := range wantPacketOps {
		if opsSeen[op] == 0 {
			t.Fatalf("missing op %q in observed router says: %v", op, opsSeen)
		}
	}
}

func TestPacket_CacheMemoryCalibrationGoMemLimit(t *testing.T) {
	if DefaultPacketCacheGoMemLimit != 128<<20 {
		t.Fatalf("DefaultPacketCacheGoMemLimit = %d, want 128 MiB", DefaultPacketCacheGoMemLimit)
	}
	if got := CalibratePacketCacheMemoryLimit(0, DefaultPacketCacheGoMemLimit); got != 32<<20 {
		t.Fatalf("default under 128 MiB GOMEMLIMIT = %d, want 32 MiB", got)
	}
	// Requesting 100 MiB under 128 MiB GOMEMLIMIT must clamp strictly <= 64 MiB (50%).
	if got := CalibratePacketCacheMemoryLimit(100<<20, 128<<20); got != 64<<20 {
		t.Fatalf("oversized request under 128 MiB GOMEMLIMIT = %d, want 64 MiB", got)
	}
	// Tighter process GOMEMLIMIT (e.g. 16 MiB) clamps cache ceiling down to 8 MiB.
	if got := CalibratePacketCacheMemoryLimit(64<<20, 16<<20); got != 8<<20 {
		t.Fatalf("oversized request under 16 MiB GOMEMLIMIT = %d, want 8 MiB", got)
	}
	// Explicit small cap (e.g. 64 KiB) is preserved unmodified.
	if got := CalibratePacketCacheMemoryLimit(64<<10, 128<<20); got != 64<<10 {
		t.Fatalf("small explicit cap = %d, want 64 KiB", got)
	}

	c, err := NewPacketCache(PacketCacheConfig{
		MaxMemoryBytes:       100 << 20,
		ProcessMemLimitBytes: 128 << 20,
		DisableDiskSpill:     true,
	})
	if err != nil {
		t.Fatalf("NewPacketCache: %v", err)
	}
	defer c.Close()
	if st := c.Stats(); st.MaxMemoryBytes != 64<<20 {
		t.Fatalf("Stats.MaxMemoryBytes = %d, want 64 MiB", st.MaxMemoryBytes)
	}

	// Verify live runtime debug.SetMemoryLimit(-1) fallback when ProcessMemLimitBytes==0.
	prev := debug.SetMemoryLimit(32 << 20)
	defer debug.SetMemoryLimit(prev)
	if got := CalibratePacketCacheMemoryLimit(0, 0); got != 8<<20 {
		t.Fatalf("runtime SetMemoryLimit(32 MiB) default = %d, want 8 MiB", got)
	}
}

func TestPacket_CacheFailClosedAndContentAddressedDeduplication(t *testing.T) {
	pubA, privA := genTestEd25519(t)
	pubWrong, privWrong := genTestEd25519(t)

	c, err := NewPacketCache(PacketCacheConfig{
		MaxMemoryBytes:   64 << 10,
		DisableDiskSpill: true,
	})
	if err != nil {
		t.Fatalf("NewPacketCache: %v", err)
	}
	defer c.Close()

	payload := bytes.Repeat([]byte("D"), 4096)
	pkt := makeSignedTestPacket(t, privA, "swm-dedup", "stream-1", PacketKindArtifact, 0, 2, "", payload)

	// Unpinned/nil author key without registered trusted key must fail closed.
	if inserted, err := c.Insert(pkt, nil); inserted || !errors.Is(err, ErrPacketUntrusted) {
		t.Fatalf("Insert(nil key) = (%v, %v), want (false, ErrPacketUntrusted)", inserted, err)
	}

	// Wrong author key must fail closed before cache insert.
	if inserted, err := c.Insert(pkt, pubWrong); inserted || !errors.Is(err, ErrPacketSignature) {
		t.Fatalf("Insert(wrongPub) = (%v, %v), want (false, ErrPacketSignature)", inserted, err)
	}

	// Tampered payload must fail closed before cache insert.
	tampered := pkt.Clone()
	tampered.Payload[10] ^= 0xff
	if inserted, err := c.Insert(tampered, pubA); inserted || !errors.Is(err, ErrPacketDigest) {
		t.Fatalf("Insert(tampered) = (%v, %v), want (false, ErrPacketDigest)", inserted, err)
	}

	// Forged key+sig rejected.
	forged := makeSignedTestPacket(t, privWrong, "swm-dedup", "stream-1", PacketKindArtifact, 0, 2, "", payload)
	if inserted, err := c.Insert(forged, pubA); inserted || !errors.Is(err, ErrPacketSignature) {
		t.Fatalf("Insert(forged) = (%v, %v), want (false, ErrPacketSignature)", inserted, err)
	}

	if st := c.Stats(); st.RAMEntries != 0 || st.RejectedInserts != 4 {
		t.Fatalf("unexpected stats after rejected inserts: %+v", st)
	}

	// Valid insert succeeds; duplicate identical insert is idempotent.
	if inserted, err := c.Insert(pkt, pubA); !inserted || err != nil {
		t.Fatalf("Insert(valid) = (%v, %v), want (true, nil)", inserted, err)
	}
	if inserted, err := c.Insert(pkt, pubA); inserted || err != nil {
		t.Fatalf("Insert(duplicate) = (%v, %v), want (false, nil)", inserted, err)
	}

	// Conflicting payload at same (streamID, seq) must fail closed with ErrPacketCacheConflict.
	conflict := makeSignedTestPacket(t, privA, "swm-dedup", "stream-1", PacketKindArtifact, 0, 2, "", []byte("evil replacement"))
	if inserted, err := c.Insert(conflict, pubA); inserted || !errors.Is(err, ErrPacketCacheConflict) {
		t.Fatalf("Insert(conflict) = (%v, %v), want (false, ErrPacketCacheConflict)", inserted, err)
	}

	// Second stream in same swarm with identical payload deduplicates to a single content-addressed blob.
	pktStream2 := makeSignedTestPacket(t, privA, "swm-dedup", "stream-2", PacketKindArtifact, 0, 1, "", payload)
	if inserted, err := c.Insert(pktStream2, pubA); !inserted || err != nil {
		t.Fatalf("Insert(stream-2) = (%v, %v), want (true, nil)", inserted, err)
	}
	st := c.Stats()
	if st.RAMEntries != 2 || st.UniqueBlobs != 1 {
		t.Fatalf("expected 2 entries sharing 1 deduplicated blob, got %+v", st)
	}
	if st.RAMBytes >= 2*4096 {
		t.Fatalf("expected deduplicated RAMBytes < 8192, got %d", st.RAMBytes)
	}

	// Lookup by (streamID, seq) and payloadSHA256 both return detached verified copies.
	gotByKey, ok, err := c.Get("swm-dedup", "stream-1", 0)
	if err != nil || !ok || !bytes.Equal(gotByKey.Payload, payload) {
		t.Fatalf("Get failed: ok=%v err=%v", ok, err)
	}
	gotByKey.Payload[0] ^= 0xff // Mutate returned slice; cache must remain intact.

	gotBySHA, ok, err := c.GetBySHA256("swm-dedup", pkt.PayloadSHA256)
	if err != nil || !ok || !bytes.Equal(gotBySHA.Payload, payload) {
		t.Fatalf("GetBySHA256 failed: ok=%v err=%v", ok, err)
	}
	gotPayload, ok, err := c.GetPayloadBySHA256("swm-dedup", pkt.PayloadSHA256)
	if err != nil || !ok || !bytes.Equal(gotPayload, payload) {
		t.Fatalf("GetPayloadBySHA256 failed: ok=%v err=%v", ok, err)
	}
}

func TestPacket_CacheLRUAndDiskSpillEvictionAndPromotion(t *testing.T) {
	pub, priv := genTestEd25519(t)
	baseDir := t.TempDir()

	// Cap RAM strictly at ~10 KiB so inserting ten 4 KiB packets forces disk spill,
	// and cap Disk at 20 KiB so oldest spilled entries are evicted from disk too.
	const maxMem = 10 * 1024
	const maxDisk = 20 * 1024
	c, err := NewPacketCache(PacketCacheConfig{
		BaseDir:        baseDir,
		MaxMemoryBytes: maxMem,
		MaxDiskBytes:   maxDisk,
		TTL:            10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("NewPacketCache: %v", err)
	}

	// Spill dir must be initialized lazily (empty before any spill).
	if c.SpillDir() != "" {
		t.Fatalf("expected empty SpillDir before first spill, got %q", c.SpillDir())
	}

	pkts := make([]SignedPacket, 10)
	for i := 0; i < 10; i++ {
		payload := bytes.Repeat([]byte{byte('a' + i)}, 4096)
		pkts[i] = makeSignedTestPacket(t, priv, "swm-spill", "stream-spill", PacketKindBundle, uint64(i), 10, "", payload)
		if inserted, err := c.Insert(pkts[i], pub); !inserted || err != nil {
			t.Fatalf("Insert(%d): (%v, %v)", i, inserted, err)
		}
		st := c.Stats()
		if st.RAMBytes > maxMem {
			t.Fatalf("after insert %d: RAMBytes=%d exceeded MaxMemoryBytes=%d", i, st.RAMBytes, maxMem)
		}
		if st.DiskBytes > maxDisk {
			t.Fatalf("after insert %d: DiskBytes=%d exceeded MaxDiskBytes=%d", i, st.DiskBytes, maxDisk)
		}
	}

	st := c.Stats()
	spillDir := c.SpillDir()
	if spillDir == "" {
		t.Fatal("expected lazy SpillDir creation after RAM cap spills")
	}
	if st.Spills == 0 || st.DiskEntries == 0 || st.CapacityEvictions == 0 {
		t.Fatalf("expected spills, disk entries, and capacity evictions, got %+v", st)
	}
	if st.RAMEntries != 2 {
		t.Fatalf("expected 2 hot 4KiB entries in 10KiB RAM cap, got %d (%+v)", st.RAMEntries, st)
	}

	// Hot MRU packets (8, 9) must be cached in RAM; newest spilled packets (3..7) must be on disk
	// and promote back to RAM on Get; oldest packets (0..2) must have been disk-evicted.
	for i := 0; i <= 2; i++ {
		if _, ok, err := c.Get("swm-spill", "stream-spill", uint64(i)); ok || err != nil {
			t.Fatalf("expected disk-evicted packet %d to miss, got ok=%v err=%v", i, ok, err)
		}
	}
	got6, ok, err := c.Get("swm-spill", "stream-spill", 6)
	if err != nil || !ok || !bytes.Equal(got6.Payload, pkts[6].Payload) {
		t.Fatalf("expected disk-spilled packet 6 hit+promote, got ok=%v err=%v", ok, err)
	}
	stAfterHit := c.Stats()
	if stAfterHit.DiskHits != 1 || stAfterHit.RAMBytes > maxMem {
		t.Fatalf("unexpected stats after disk promotion: %+v", stAfterHit)
	}

	// Verify spill file corruption is detected fail-closed via SHA-256 on read.
	var targetSeq uint64 = 5
	spillFile := filepath.Join(spillDir, pkts[targetSeq].PayloadSHA256+".bin")
	if _, statErr := os.Stat(spillFile); statErr != nil {
		t.Fatalf("expected spill file %s to exist: %v", spillFile, statErr)
	}
	if err := os.WriteFile(spillFile, bytes.Repeat([]byte("X"), 4096), 0o600); err != nil {
		t.Fatalf("corrupt spill file: %v", err)
	}
	if _, ok, err := c.Get("swm-spill", "stream-spill", targetSeq); ok || !errors.Is(err, ErrPacketDigest) {
		t.Fatalf("expected ErrPacketDigest on corrupted spill file, got ok=%v err=%v", ok, err)
	}

	// Close must clean up the auto-created temp SpillDir.
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, statErr := os.Stat(spillDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected Close() to remove temp SpillDir %s, statErr=%v", spillDir, statErr)
	}
	if _, ok, err := c.Get("swm-spill", "stream-spill", 9); ok || !errors.Is(err, ErrPacketCacheClosed) {
		t.Fatalf("expected ErrPacketCacheClosed after Close, got ok=%v err=%v", ok, err)
	}
}

func TestPacket_CacheTTLEvictionAndPerSwarmACL(t *testing.T) {
	pubA, privA := genTestEd25519(t)
	pubB, privB := genTestEd25519(t)

	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	c, err := NewPacketCache(PacketCacheConfig{
		BaseDir:         t.TempDir(),
		MaxMemoryBytes:  64 << 10,
		TTL:             30 * time.Second,
		EnforceSwarmACL: true,
		RequireSwarmID:  true,
		NowFn:           clock,
	})
	if err != nil {
		t.Fatalf("NewPacketCache: %v", err)
	}
	defer c.Close()

	// Unallowlisted swarm rejected fail-closed.
	pktUnauth := makeSignedTestPacket(t, privA, "swm-unauth", "stream-u", PacketKindAudit, 0, 1, "", []byte("secret"))
	if _, err := c.Insert(pktUnauth, pubA); !errors.Is(err, ErrPacketCacheACL) {
		t.Fatalf("Insert(unallowlisted swarm) = %v, want ErrPacketCacheACL", err)
	}

	// Allow swarm A (with pinned pubA) and swarm B (with pinned pubB).
	if err := c.AllowSwarm("swm-a", pubA); err != nil {
		t.Fatalf("AllowSwarm(swm-a): %v", err)
	}
	if err := c.AllowSwarm("swm-b", pubB); err != nil {
		t.Fatalf("AllowSwarm(swm-b): %v", err)
	}

	// Insert into swm-a relying on pinned trusted key (expectedAuthorPub == nil).
	pktA := makeSignedTestPacket(t, privA, "swm-a", "shared-stream-id", PacketKindAudit, 0, 2, "", []byte("swarm-a-secret"))
	if inserted, err := c.Insert(pktA, nil); !inserted || err != nil {
		t.Fatalf("Insert(swm-a pinned key): (%v, %v)", inserted, err)
	}

	// Cross-swarm access by streamID OR payloadSHA256 must fail closed!
	if _, ok, err := c.Get("swm-b", "shared-stream-id", 0); ok || !errors.Is(err, ErrPacketCacheACL) {
		t.Fatalf("cross-swarm Get(swm-b) = (ok=%v, err=%v), want (false, ErrPacketCacheACL)", ok, err)
	}
	if _, ok, err := c.GetBySHA256("swm-b", pktA.PayloadSHA256); ok || err != nil {
		t.Fatalf("cross-swarm GetBySHA256(swm-b) must not expose swm-a digest, got ok=%v err=%v", ok, err)
	}
	if _, err := c.MissingRangesScoped("swm-b", "shared-stream-id", 2); !errors.Is(err, ErrPacketCacheACL) {
		t.Fatalf("cross-swarm MissingRangesScoped(swm-b) = %v, want ErrPacketCacheACL", err)
	}
	// Stream hijacking into swm-b fails closed.
	pktHijack := makeSignedTestPacket(t, privB, "swm-b", "shared-stream-id", PacketKindAudit, 1, 2, "", []byte("hijack"))
	if _, err := c.Insert(pktHijack, nil); !errors.Is(err, ErrPacketCacheACL) {
		t.Fatalf("cross-swarm stream hijack = %v, want ErrPacketCacheACL", err)
	}

	// TTL eviction via deterministic clock.
	pktB := makeSignedTestPacket(t, privB, "swm-b", "stream-b", PacketKindAudit, 0, 2, "", []byte("swarm-b-data"))
	if inserted, err := c.Insert(pktB, nil); !inserted || err != nil {
		t.Fatalf("Insert(swm-b): (%v, %v)", inserted, err)
	}
	advance(31 * time.Second)
	if evicted := c.EvictExpired(); evicted != 2 {
		t.Fatalf("EvictExpired() = %d, want 2", evicted)
	}
	if _, ok, err := c.Get("swm-a", "shared-stream-id", 0); ok || err != nil {
		t.Fatalf("expected expired packet miss, got ok=%v err=%v", ok, err)
	}

	// RevokeSwarm purges active entries and blocks subsequent operations fail-closed.
	pktA2 := makeSignedTestPacket(t, privA, "swm-a", "stream-a2", PacketKindWork, 0, 1, "", []byte("active-a2"))
	if inserted, err := c.Insert(pktA2, pubA); !inserted || err != nil {
		t.Fatalf("Insert(pktA2): (%v, %v)", inserted, err)
	}
	if purged := c.RevokeSwarm("swm-a"); purged != 1 {
		t.Fatalf("RevokeSwarm(swm-a) purged %d, want 1", purged)
	}
	if _, ok, err := c.Get("swm-a", "stream-a2", 0); ok || !errors.Is(err, ErrPacketCacheACL) {
		t.Fatalf("Get after RevokeSwarm = (%v, %v), want (false, ErrPacketCacheACL)", ok, err)
	}
	if _, err := c.Insert(pktA2, pubA); !errors.Is(err, ErrPacketCacheACL) {
		t.Fatalf("Insert after RevokeSwarm = %v, want ErrPacketCacheACL", err)
	}
}

func TestPacket_CacheMissingRangesAndOutOfOrderManifest(t *testing.T) {
	pub, priv := genTestEd25519(t)

	c, err := NewPacketCache(PacketCacheConfig{
		BaseDir:        t.TempDir(),
		MaxMemoryBytes: 8 * 1024, // Force spills while retaining all 10 entries across RAM+disk.
		MaxDiskBytes:   1 << 20,
	})
	if err != nil {
		t.Fatalf("NewPacketCache: %v", err)
	}
	defer c.Close()

	// Empty unscoped MissingRanges(streamID, total) reports full [0, total).
	missing0, err := c.MissingRanges("unscoped-s", 10)
	if err != nil || !slices.Equal(missing0, []PacketRange{{Start: 0, End: 10}}) {
		t.Fatalf("MissingRanges(empty) = %v (%v), want [{0 10}]", missing0, err)
	}

	// Build 10-packet stream with 2 KiB chunks; deliver subset {0, 1, 4, 5, 9} out-of-order BEFORE manifest!
	manifest, pkts, _, err := PacketizePayload(priv, PacketStreamConfig{
		StreamID: "ooo-stream",
		SwarmID:  "swm-ranges",
		Kind:     PacketKindTranscript,
		MTU:      2048,
	}, bytes.Repeat([]byte("R"), 9*2048+100))
	if err != nil {
		t.Fatalf("PacketizePayload: %v", err)
	}
	for _, seq := range []int{9, 4, 0, 5, 1} {
		if inserted, err := c.Insert(pkts[seq], pub); !inserted || err != nil {
			t.Fatalf("Insert(seq=%d): (%v, %v)", seq, inserted, err)
		}
	}

	// Register manifest retroactively; all 5 cached out-of-order packets pass O(log N) Merkle check.
	if err := c.RegisterManifest("swm-ranges", manifest, pub); err != nil {
		t.Fatalf("RegisterManifest: %v", err)
	}

	// MissingRangesScoped across RAM + disk-spilled entries must return [{2,4}, {6,9}].
	missing, err := c.MissingRangesScoped("swm-ranges", "ooo-stream", 10)
	if err != nil {
		t.Fatalf("MissingRangesScoped: %v", err)
	}
	wantMissing := []PacketRange{{Start: 2, End: 4}, {Start: 6, End: 9}}
	if !slices.Equal(missing, wantMissing) {
		t.Fatalf("MissingRangesScoped = %v, want %v", missing, wantMissing)
	}

	have, err := c.HavePacketScoped("swm-ranges", "ooo-stream", 10, BitsetEncodingRLE)
	if err != nil {
		t.Fatalf("HavePacketScoped: %v", err)
	}
	haveSeqs, err := have.DecodeSeqs()
	if err != nil || !slices.Equal(haveSeqs, []uint64{0, 1, 4, 5, 9}) {
		t.Fatalf("HavePacketScoped seqs = %v (%v), want [0 1 4 5 9]", haveSeqs, err)
	}

	ack, err := c.BuildAckScoped("swm-ranges", "ooo-stream", 10, 99999, BitsetEncodingRLE)
	if err != nil {
		t.Fatalf("BuildAckScoped: %v", err)
	}
	if ack.CumulativeAck != 2 || ack.EchoTimestampMs != 99999 || ack.Complete {
		t.Fatalf("unexpected BuildAckScoped result: %+v", ack)
	}
	sel, err := ack.SelectiveSeqs()
	if err != nil || !slices.Equal(sel, []uint64{4, 5, 9}) {
		t.Fatalf("SelectiveSeqs = %v (%v), want [4 5 9]", sel, err)
	}

	// Unscoped MissingRanges fails closed on stream belonging to "swm-ranges".
	if _, err := c.MissingRanges("ooo-stream", 10); !errors.Is(err, ErrPacketCacheACL) {
		t.Fatalf("unscoped MissingRanges on scoped stream = %v, want ErrPacketCacheACL", err)
	}

	// Packet with bad Merkle proof rejected after manifest is pinned.
	badPkt := pkts[2].Clone()
	badPkt.MerkleProof.Siblings[0] = strings.Repeat("0", 64)
	if inserted, err := c.Insert(badPkt, pub); inserted || !errors.Is(err, ErrPacketMerkleProof) {
		t.Fatalf("expected ErrPacketMerkleProof rejection against pinned manifest, got (%v, %v)", inserted, err)
	}
}

func TestPacket_CacheConcurrentRace(t *testing.T) {
	pubA, privA := genTestEd25519(t)
	pubB, privB := genTestEd25519(t)

	var nowUnix atomic.Int64
	nowUnix.Store(time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC).UnixNano())

	const maxMem = 16 * 1024
	const maxDisk = 64 * 1024
	c, err := NewPacketCache(PacketCacheConfig{
		BaseDir:         t.TempDir(),
		MaxMemoryBytes:  maxMem,
		MaxDiskBytes:    maxDisk,
		TTL:             2 * time.Minute,
		EnforceSwarmACL: true,
		RequireSwarmID:  true,
		NowFn: func() time.Time {
			return time.Unix(0, nowUnix.Load()).UTC()
		},
	})
	if err != nil {
		t.Fatalf("NewPacketCache: %v", err)
	}
	defer c.Close()

	if err := c.AllowSwarm("swm-r1", pubA); err != nil {
		t.Fatalf("AllowSwarm(r1): %v", err)
	}
	if err := c.AllowSwarm("swm-r2", pubB); err != nil {
		t.Fatalf("AllowSwarm(r2): %v", err)
	}

	const packetsPerStream = 24
	stream1 := make([]SignedPacket, packetsPerStream)
	stream2 := make([]SignedPacket, packetsPerStream)
	for i := 0; i < packetsPerStream; i++ {
		p1 := bytes.Repeat([]byte{byte(i + 1)}, 2048)
		p2 := bytes.Repeat([]byte{byte(i + 100)}, 2048)
		stream1[i] = makeSignedTestPacket(t, privA, "swm-r1", "conc-1", PacketKindWork, uint64(i), packetsPerStream, "", p1)
		stream2[i] = makeSignedTestPacket(t, privB, "swm-r2", "conc-2", PacketKindReview, uint64(i), packetsPerStream, "", p2)
	}

	var wg sync.WaitGroup
	for g := 0; g < 12; g++ {
		workerID := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iter := 0; iter < 40; iter++ {
				idx := (workerID*7 + iter) % packetsPerStream
				switch workerID % 4 {
				case 0:
					_, err := c.Insert(stream1[idx], pubA)
					if err != nil && !errors.Is(err, ErrPacketCacheClosed) {
						t.Errorf("Insert(r1, %d): %v", idx, err)
					}
				case 1:
					_, err := c.Insert(stream2[idx], nil)
					if err != nil && !errors.Is(err, ErrPacketCacheClosed) && !errors.Is(err, ErrPacketCacheACL) {
						t.Errorf("Insert(r2, %d): %v", idx, err)
					}
				case 2:
					if pkt, ok, err := c.Get("swm-r1", "conc-1", uint64(idx)); err == nil && ok {
						if !bytes.Equal(pkt.Payload, stream1[idx].Payload) {
							t.Errorf("payload mismatch on concurrent Get(%d)", idx)
						}
					}
					_, _, _ = c.GetBySHA256("swm-r1", stream1[idx].PayloadSHA256)
				case 3:
					_, _ = c.MissingRangesScoped("swm-r1", "conc-1", packetsPerStream)
					_, _ = c.BuildAckScoped("swm-r2", "conc-2", packetsPerStream, 1234, BitsetEncodingAuto)
					st := c.Stats()
					if st.RAMBytes > maxMem {
						t.Errorf("concurrent RAMBytes=%d > maxMem=%d", st.RAMBytes, maxMem)
					}
					if st.DiskBytes > maxDisk {
						t.Errorf("concurrent DiskBytes=%d > maxDisk=%d", st.DiskBytes, maxDisk)
					}
				}
				if iter == 20 && workerID == 0 {
					c.EvictExpired()
				}
			}
		}()
	}
	wg.Wait()

	finalStats := c.Stats()
	if finalStats.RAMBytes > maxMem || finalStats.DiskBytes > maxDisk {
		t.Fatalf("final bounds exceeded: %+v", finalStats)
	}
}
