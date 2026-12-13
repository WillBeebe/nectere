package comlinkbridge

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"slices"

	"github.com/WillBeebe/nexum/v3/nex"
)

const maxNexAccordIDBytes = 128

func validateNexIDToken(field, val string, allowEmpty bool, sentinel error) error {
	if val == "" {
		if allowEmpty {
			return nil
		}
		return fmt.Errorf("%w: empty %s", sentinel, field)
	}
	if len(val) > maxNexAccordIDBytes || !validPacketToken(val, false) {
		return fmt.Errorf("%w: invalid %s", sentinel, field)
	}
	return nil
}

func validateOptionalAuthorPubMatch(pubBytes []byte, expected nex.Public, sentinel error, label string) error {
	if len(pubBytes) == 0 {
		return nil
	}
	if err := validateEd25519PublicKey(pubBytes); err != nil {
		return fmt.Errorf("%w: %s: %v", sentinel, label, err)
	}
	if subtle.ConstantTimeCompare(pubBytes, expected.Signing) != 1 {
		return fmt.Errorf("%w: %s author_pub_key mismatch", sentinel, label)
	}
	return nil
}

// ToNexPacketKind strictly converts a comlinkbridge PacketKind to nex.PacketKind.
func ToNexPacketKind(k PacketKind) (nex.PacketKind, error) {
	nk := nex.PacketKind(k)
	if !k.Valid() || !nk.Valid() {
		return "", fmt.Errorf("%w: invalid packet kind %q", ErrInvalidPacket, k)
	}
	return nk, nil
}

// FromNexPacketKind strictly converts a nex.PacketKind to comlinkbridge PacketKind.
func FromNexPacketKind(k nex.PacketKind) (PacketKind, error) {
	ck := PacketKind(k)
	if !k.Valid() || !ck.Valid() {
		return "", fmt.Errorf("%w: invalid nex packet kind %q", ErrInvalidPacket, k)
	}
	return ck, nil
}

// ToNexPacketMerkleProof strictly converts a comlinkbridge PacketMerkleProof
// to nex.PacketMerkleProof, rejecting missing digests, bad tree heights, or out-of-bounds indices.
func ToNexPacketMerkleProof(p PacketMerkleProof) (nex.PacketMerkleProof, error) {
	if p.LeafCount == 0 || p.LeafCount > nex.MaxPacketStreamPackets || p.Index >= p.LeafCount {
		return nex.PacketMerkleProof{}, fmt.Errorf("%w: invalid proof index %d / leaf_count %d",
			ErrPacketMerkleProof, p.Index, p.LeafCount)
	}
	if !isValidSHA256Hex(p.Root) {
		return nex.PacketMerkleProof{}, fmt.Errorf("%w: malformed merkle proof root", ErrPacketMerkleProof)
	}
	if !isValidSHA256Hex(p.LeafHash) {
		return nex.PacketMerkleProof{}, fmt.Errorf("%w: malformed merkle proof leaf_hash", ErrPacketMerkleProof)
	}
	wantDepth := merkleTreeDepth(p.LeafCount)
	if len(p.Siblings) != wantDepth {
		return nex.PacketMerkleProof{}, fmt.Errorf("%w: expected %d siblings for %d leaves, got %d",
			ErrPacketMerkleProof, wantDepth, p.LeafCount, len(p.Siblings))
	}
	for i, sib := range p.Siblings {
		if !isValidSHA256Hex(sib) {
			return nex.PacketMerkleProof{}, fmt.Errorf("%w: malformed sibling[%d]", ErrPacketMerkleProof, i)
		}
	}
	return nex.PacketMerkleProof{
		Root:     p.Root,
		LeafHash: p.LeafHash,
		Index:    p.Index,
		Total:    p.LeafCount,
		Siblings: slices.Clone(p.Siblings),
	}, nil
}

// FromNexPacketMerkleProof strictly converts a nex.PacketMerkleProof to comlinkbridge PacketMerkleProof.
func FromNexPacketMerkleProof(p nex.PacketMerkleProof) (PacketMerkleProof, error) {
	if p.Total == 0 || p.Total > nex.MaxPacketStreamPackets || p.Index >= p.Total {
		return PacketMerkleProof{}, fmt.Errorf("%w: invalid nex proof index %d / total %d",
			ErrPacketMerkleProof, p.Index, p.Total)
	}
	if !isValidSHA256Hex(p.Root) {
		return PacketMerkleProof{}, fmt.Errorf("%w: malformed nex merkle proof root", ErrPacketMerkleProof)
	}
	if !isValidSHA256Hex(p.LeafHash) {
		return PacketMerkleProof{}, fmt.Errorf("%w: malformed nex merkle proof leaf_hash", ErrPacketMerkleProof)
	}
	wantDepth := merkleTreeDepth(p.Total)
	if len(p.Siblings) != wantDepth {
		return PacketMerkleProof{}, fmt.Errorf("%w: expected %d siblings for %d leaves, got %d",
			ErrPacketMerkleProof, wantDepth, p.Total, len(p.Siblings))
	}
	for i, sib := range p.Siblings {
		if !isValidSHA256Hex(sib) {
			return PacketMerkleProof{}, fmt.Errorf("%w: malformed nex sibling[%d]", ErrPacketMerkleProof, i)
		}
	}
	return PacketMerkleProof{
		Index:     p.Index,
		LeafCount: p.Total,
		LeafHash:  p.LeafHash,
		Siblings:  slices.Clone(p.Siblings),
		Root:      p.Root,
	}, nil
}

// ToNexSignedPacket strictly converts a comlinkbridge SignedPacket to nex.SignedPacket,
// rejecting truncated payloads, digest mismatches, malformed timestamps, or invalid signatures.
func ToNexSignedPacket(p SignedPacket) (nex.SignedPacket, error) {
	if p.Version != PacketWireVersion {
		return nex.SignedPacket{}, fmt.Errorf("%w: unsupported version %d", ErrInvalidPacket, p.Version)
	}
	if err := validateNexIDToken("stream_id", p.StreamID, false, ErrInvalidPacket); err != nil {
		return nex.SignedPacket{}, err
	}
	if !validPacketToken(p.SwarmID, true) || !validPacketToken(p.TaskID, true) {
		return nex.SignedPacket{}, fmt.Errorf("%w: invalid swarm/task identifier", ErrInvalidPacket)
	}
	if err := validateNexIDToken("author_id", p.AuthorID, false, ErrInvalidPacket); err != nil {
		return nex.SignedPacket{}, err
	}
	kind, err := ToNexPacketKind(p.Kind)
	if err != nil {
		return nex.SignedPacket{}, err
	}
	if p.Total > nex.MaxPacketStreamPackets {
		return nex.SignedPacket{}, fmt.Errorf("%w: total %d exceeds max %d", ErrInvalidPacket, p.Total, nex.MaxPacketStreamPackets)
	}
	if p.Total == 0 {
		if p.Seq >= nex.MaxPacketStreamPackets {
			return nex.SignedPacket{}, fmt.Errorf("%w: live seq %d exceeds max %d", ErrInvalidPacket, p.Seq, nex.MaxPacketStreamPackets)
		}
		if !isValidSHA256Hex(p.PrevPacketHash) {
			return nex.SignedPacket{}, fmt.Errorf("%w: live packet requires 64-char hex prev_packet_hash", ErrPacketChain)
		}
	} else {
		if p.Seq >= p.Total {
			return nex.SignedPacket{}, fmt.Errorf("%w: seq %d out of bounds for total %d", ErrInvalidPacket, p.Seq, p.Total)
		}
		if p.PrevPacketHash != "" && !isValidSHA256Hex(p.PrevPacketHash) {
			return nex.SignedPacket{}, fmt.Errorf("%w: malformed prev_packet_hash", ErrPacketChain)
		}
	}
	if p.MaxPayloadSize < 0 || p.MaxPayloadSize > nex.MaxPacketPayloadBytes {
		return nex.SignedPacket{}, fmt.Errorf("%w: max_payload_size %d exceeds %d", ErrPacketTooLarge, p.MaxPayloadSize, nex.MaxPacketPayloadBytes)
	}
	limit := nex.MaxPacketPayloadBytes
	if p.MaxPayloadSize > 0 {
		limit = p.MaxPayloadSize
	}
	if p.PayloadLen < 0 || p.PayloadLen > limit {
		return nex.SignedPacket{}, fmt.Errorf("%w: payload_len %d exceeds %d", ErrPacketTooLarge, p.PayloadLen, limit)
	}
	if len(p.Payload) != p.PayloadLen {
		return nex.SignedPacket{}, fmt.Errorf("%w: payload length %d != declared payload_len %d", ErrInvalidPacket, len(p.Payload), p.PayloadLen)
	}
	if !isValidSHA256Hex(p.PayloadSHA256) {
		return nex.SignedPacket{}, fmt.Errorf("%w: malformed payload_sha256", ErrPacketDigest)
	}
	sum := sha256.Sum256(p.Payload)
	gotHex := hex.EncodeToString(sum[:])
	if subtle.ConstantTimeCompare([]byte(gotHex), []byte(p.PayloadSHA256)) != 1 {
		return nex.SignedPacket{}, fmt.Errorf("%w: payload sha256 %s != %s", ErrPacketDigest, gotHex, p.PayloadSHA256)
	}
	if _, err := parsePacketTimestampUTC(p.TimestampUTC); err != nil {
		return nex.SignedPacket{}, err
	}
	if len(p.AuthorPubKey) > 0 {
		if err := validateEd25519PublicKey(p.AuthorPubKey); err != nil {
			return nex.SignedPacket{}, err
		}
	}
	if len(p.Signature) != ed25519.SignatureSize {
		return nex.SignedPacket{}, fmt.Errorf("%w: expected %d-byte signature, got %d",
			ErrPacketSignature, ed25519.SignatureSize, len(p.Signature))
	}
	if p.MerkleProof != nil {
		npProof, err := ToNexPacketMerkleProof(*p.MerkleProof)
		if err != nil {
			return nex.SignedPacket{}, err
		}
		if npProof.Index != p.Seq {
			return nex.SignedPacket{}, fmt.Errorf("%w: proof index %d != packet seq %d", ErrPacketMerkleProof, npProof.Index, p.Seq)
		}
		if p.Total > 0 && npProof.Total != p.Total {
			return nex.SignedPacket{}, fmt.Errorf("%w: proof total %d != packet total %d", ErrPacketMerkleProof, npProof.Total, p.Total)
		}
	}
	return nex.SignedPacket{
		Version:        nex.PacketVersionV1,
		StreamID:       p.StreamID,
		Kind:           kind,
		Seq:            p.Seq,
		TotalPackets:   p.Total,
		PrevPacketHash: p.PrevPacketHash,
		PayloadSHA256:  p.PayloadSHA256,
		PayloadBytes:   slices.Clone(p.Payload),
		AuthorID:       p.AuthorID,
		CreatedAtUTC:   p.TimestampUTC,
		Signature:      slices.Clone(p.Signature),
	}, nil
}

// FromNexSignedPacket strictly converts a nex.SignedPacket to comlinkbridge SignedPacket.
func FromNexSignedPacket(p nex.SignedPacket) (SignedPacket, error) {
	if p.Version != nex.PacketVersionV1 {
		return SignedPacket{}, fmt.Errorf("%w: unsupported nex packet version %d", ErrInvalidPacket, p.Version)
	}
	if err := validateNexIDToken("stream_id", p.StreamID, false, ErrInvalidPacket); err != nil {
		return SignedPacket{}, err
	}
	if err := validateNexIDToken("author_id", p.AuthorID, false, ErrInvalidPacket); err != nil {
		return SignedPacket{}, err
	}
	kind, err := FromNexPacketKind(p.Kind)
	if err != nil {
		return SignedPacket{}, err
	}
	if p.TotalPackets > nex.MaxPacketStreamPackets {
		return SignedPacket{}, fmt.Errorf("%w: total_packets %d exceeds max %d", ErrInvalidPacket, p.TotalPackets, nex.MaxPacketStreamPackets)
	}
	if p.TotalPackets == 0 {
		if p.Seq >= nex.MaxPacketStreamPackets {
			return SignedPacket{}, fmt.Errorf("%w: live seq %d exceeds max %d", ErrInvalidPacket, p.Seq, nex.MaxPacketStreamPackets)
		}
		if !isValidSHA256Hex(p.PrevPacketHash) {
			return SignedPacket{}, fmt.Errorf("%w: live nex packet requires 64-char hex prev_packet_hash", ErrPacketChain)
		}
	} else {
		if p.Seq >= p.TotalPackets {
			return SignedPacket{}, fmt.Errorf("%w: seq %d out of bounds for total_packets %d", ErrInvalidPacket, p.Seq, p.TotalPackets)
		}
		if p.PrevPacketHash != "" && !isValidSHA256Hex(p.PrevPacketHash) {
			return SignedPacket{}, fmt.Errorf("%w: malformed prev_packet_hash", ErrPacketChain)
		}
	}
	if len(p.PayloadBytes) > nex.MaxPacketPayloadBytes {
		return SignedPacket{}, fmt.Errorf("%w: payload length %d exceeds %d", ErrPacketTooLarge, len(p.PayloadBytes), nex.MaxPacketPayloadBytes)
	}
	if !isValidSHA256Hex(p.PayloadSHA256) {
		return SignedPacket{}, fmt.Errorf("%w: malformed payload_sha256", ErrPacketDigest)
	}
	sum := sha256.Sum256(p.PayloadBytes)
	gotHex := hex.EncodeToString(sum[:])
	if subtle.ConstantTimeCompare([]byte(gotHex), []byte(p.PayloadSHA256)) != 1 {
		return SignedPacket{}, fmt.Errorf("%w: payload sha256 %s != %s", ErrPacketDigest, gotHex, p.PayloadSHA256)
	}
	if _, err := parsePacketTimestampUTC(p.CreatedAtUTC); err != nil {
		return SignedPacket{}, err
	}
	if len(p.Signature) != ed25519.SignatureSize {
		return SignedPacket{}, fmt.Errorf("%w: expected %d-byte signature, got %d",
			ErrPacketSignature, ed25519.SignatureSize, len(p.Signature))
	}
	return SignedPacket{
		Version:        PacketWireVersion,
		StreamID:       p.StreamID,
		Kind:           kind,
		Seq:            p.Seq,
		Total:          p.TotalPackets,
		PrevPacketHash: p.PrevPacketHash,
		PayloadSHA256:  p.PayloadSHA256,
		PayloadLen:     len(p.PayloadBytes),
		Payload:        slices.Clone(p.PayloadBytes),
		TimestampUTC:   p.CreatedAtUTC,
		AuthorID:       p.AuthorID,
		Signature:      slices.Clone(p.Signature),
	}, nil
}

// ToNexPacketManifest strictly converts a comlinkbridge PacketManifest to nex.PacketManifest.
func ToNexPacketManifest(m PacketManifest) (nex.PacketManifest, error) {
	return ToNexPacketManifestWithSummary(m, m.Summary)
}

// ToNexPacketManifestWithSummary converts m to nex.PacketManifest with an optional summary string.
func ToNexPacketManifestWithSummary(m PacketManifest, summary string) (nex.PacketManifest, error) {
	if m.Version != PacketWireVersion {
		return nex.PacketManifest{}, fmt.Errorf("%w: unsupported version %d", ErrPacketManifest, m.Version)
	}
	if err := validateNexIDToken("stream_id", m.StreamID, false, ErrPacketManifest); err != nil {
		return nex.PacketManifest{}, err
	}
	if !validPacketToken(m.SwarmID, true) || !validPacketToken(m.TaskID, true) {
		return nex.PacketManifest{}, fmt.Errorf("%w: invalid swarm/task identifier", ErrPacketManifest)
	}
	if err := validateNexIDToken("author_id", m.AuthorID, false, ErrPacketManifest); err != nil {
		return nex.PacketManifest{}, err
	}
	kind, err := ToNexPacketKind(m.Kind)
	if err != nil {
		return nex.PacketManifest{}, fmt.Errorf("%w: %v", ErrPacketManifest, err)
	}
	if m.TotalPackets == 0 || m.TotalPackets > nex.MaxPacketStreamPackets {
		return nex.PacketManifest{}, fmt.Errorf("%w: total_packets %d out of range [1,%d]",
			ErrPacketManifest, m.TotalPackets, nex.MaxPacketStreamPackets)
	}
	if m.PayloadMTU <= 0 || m.PayloadMTU > nex.MaxPacketPayloadBytes {
		return nex.PacketManifest{}, fmt.Errorf("%w: payload_mtu %d out of range [1,%d]",
			ErrPacketManifest, m.PayloadMTU, nex.MaxPacketPayloadBytes)
	}
	maxTotalBytes := m.TotalPackets * uint64(m.PayloadMTU)
	if m.TotalBytes > maxTotalBytes {
		return nex.PacketManifest{}, fmt.Errorf("%w: total_bytes %d exceeds total_packets*payload_mtu (%d)",
			ErrPacketManifest, m.TotalBytes, maxTotalBytes)
	}
	if !isValidSHA256Hex(m.MerkleRoot) {
		return nex.PacketManifest{}, fmt.Errorf("%w: malformed merkle_root", ErrPacketManifest)
	}
	if m.TotalSHA256 != "" && !isValidSHA256Hex(m.TotalSHA256) {
		return nex.PacketManifest{}, fmt.Errorf("%w: malformed total_sha256", ErrPacketManifest)
	}
	if m.GenesisHash != "" && !isValidSHA256Hex(m.GenesisHash) {
		return nex.PacketManifest{}, fmt.Errorf("%w: malformed genesis_hash", ErrPacketManifest)
	}
	if m.TimestampUTC != "" {
		if _, err := parsePacketTimestampUTC(m.TimestampUTC); err != nil {
			return nex.PacketManifest{}, fmt.Errorf("%w: %v", ErrPacketManifest, err)
		}
	}
	if len(m.AuthorPubKey) > 0 {
		if err := validateEd25519PublicKey(m.AuthorPubKey); err != nil {
			return nex.PacketManifest{}, fmt.Errorf("%w: %v", ErrPacketManifest, err)
		}
	}
	if len(summary) > nex.MaxPacketSummaryBytes || !validPacketUTF8NoControl(summary) {
		return nex.PacketManifest{}, fmt.Errorf("%w: invalid summary", ErrPacketManifest)
	}
	if len(m.Signature) != ed25519.SignatureSize {
		return nex.PacketManifest{}, fmt.Errorf("%w: expected %d-byte signature, got %d",
			ErrPacketManifest, ed25519.SignatureSize, len(m.Signature))
	}
	return nex.PacketManifest{
		StreamID:     m.StreamID,
		Kind:         kind,
		TotalPackets: m.TotalPackets,
		TotalBytes:   m.TotalBytes,
		ChunkSize:    m.PayloadMTU,
		MerkleRoot:   m.MerkleRoot,
		Summary:      summary,
		AuthorID:     m.AuthorID,
		Signature:    slices.Clone(m.Signature),
	}, nil
}

// FromNexPacketManifest strictly converts a nex.PacketManifest to comlinkbridge PacketManifest.
func FromNexPacketManifest(m nex.PacketManifest) (PacketManifest, error) {
	if err := validateNexIDToken("stream_id", m.StreamID, false, ErrPacketManifest); err != nil {
		return PacketManifest{}, err
	}
	if err := validateNexIDToken("author_id", m.AuthorID, false, ErrPacketManifest); err != nil {
		return PacketManifest{}, err
	}
	kind, err := FromNexPacketKind(m.Kind)
	if err != nil {
		return PacketManifest{}, fmt.Errorf("%w: %v", ErrPacketManifest, err)
	}
	if m.TotalPackets == 0 || m.TotalPackets > nex.MaxPacketStreamPackets {
		return PacketManifest{}, fmt.Errorf("%w: total_packets %d out of range [1,%d]",
			ErrPacketManifest, m.TotalPackets, nex.MaxPacketStreamPackets)
	}
	if m.ChunkSize <= 0 || m.ChunkSize > nex.MaxPacketPayloadBytes {
		return PacketManifest{}, fmt.Errorf("%w: chunk_size %d out of range [1,%d]",
			ErrPacketManifest, m.ChunkSize, nex.MaxPacketPayloadBytes)
	}
	maxTotalBytes := m.TotalPackets * uint64(m.ChunkSize)
	if m.TotalBytes > maxTotalBytes {
		return PacketManifest{}, fmt.Errorf("%w: total_bytes %d exceeds total_packets*chunk_size (%d)",
			ErrPacketManifest, m.TotalBytes, maxTotalBytes)
	}
	if !isValidSHA256Hex(m.MerkleRoot) {
		return PacketManifest{}, fmt.Errorf("%w: malformed merkle_root", ErrPacketManifest)
	}
	if len(m.Summary) > nex.MaxPacketSummaryBytes || !validPacketUTF8NoControl(m.Summary) {
		return PacketManifest{}, fmt.Errorf("%w: invalid summary", ErrPacketManifest)
	}
	if len(m.Signature) != ed25519.SignatureSize {
		return PacketManifest{}, fmt.Errorf("%w: expected %d-byte signature, got %d",
			ErrPacketManifest, ed25519.SignatureSize, len(m.Signature))
	}
	return PacketManifest{
		Version:      PacketWireVersion,
		StreamID:     m.StreamID,
		Kind:         kind,
		TotalPackets: m.TotalPackets,
		TotalBytes:   m.TotalBytes,
		PayloadMTU:   m.ChunkSize,
		MerkleRoot:   m.MerkleRoot,
		Summary:      m.Summary,
		AuthorID:     m.AuthorID,
		Signature:    slices.Clone(m.Signature),
	}, nil
}

// ToNexPacketStreamSeal strictly converts a comlinkbridge PacketStreamSeal to nex.PacketStreamSeal.
func ToNexPacketStreamSeal(s PacketStreamSeal) (nex.PacketStreamSeal, error) {
	if s.Version != PacketWireVersion {
		return nex.PacketStreamSeal{}, fmt.Errorf("%w: unsupported version %d", ErrPacketSeal, s.Version)
	}
	if err := validateNexIDToken("stream_id", s.StreamID, false, ErrPacketSeal); err != nil {
		return nex.PacketStreamSeal{}, err
	}
	if !validPacketToken(s.SwarmID, true) || !validPacketToken(s.TaskID, true) {
		return nex.PacketStreamSeal{}, fmt.Errorf("%w: invalid swarm/task identifier", ErrPacketSeal)
	}
	if err := validateNexIDToken("author_id", s.AuthorID, false, ErrPacketSeal); err != nil {
		return nex.PacketStreamSeal{}, err
	}
	kind, err := ToNexPacketKind(s.Kind)
	if err != nil {
		return nex.PacketStreamSeal{}, fmt.Errorf("%w: %v", ErrPacketSeal, err)
	}
	if s.TotalPackets == 0 || s.TotalPackets > nex.MaxPacketStreamPackets {
		return nex.PacketStreamSeal{}, fmt.Errorf("%w: total_packets %d out of range [1,%d]",
			ErrPacketSeal, s.TotalPackets, nex.MaxPacketStreamPackets)
	}
	maxTotalBytes := s.TotalPackets * uint64(nex.MaxPacketPayloadBytes)
	if s.TotalBytes > maxTotalBytes {
		return nex.PacketStreamSeal{}, fmt.Errorf("%w: total_bytes %d exceeds max stream bytes (%d)",
			ErrPacketSeal, s.TotalBytes, maxTotalBytes)
	}
	if s.TotalSHA256 != "" && !isValidSHA256Hex(s.TotalSHA256) {
		return nex.PacketStreamSeal{}, fmt.Errorf("%w: malformed total_sha256", ErrPacketSeal)
	}
	if !isValidSHA256Hex(s.MerkleRoot) || !isValidSHA256Hex(s.ChainTipHash) || !isValidSHA256Hex(s.SealedRootDigest) {
		return nex.PacketStreamSeal{}, fmt.Errorf("%w: malformed digest field", ErrPacketSeal)
	}
	if len(s.FinalSummary) > nex.MaxPacketSummaryBytes || !validPacketUTF8NoControl(s.FinalSummary) {
		return nex.PacketStreamSeal{}, fmt.Errorf("%w: invalid final_summary", ErrPacketSeal)
	}
	if s.TimestampUTC != "" {
		if _, err := parsePacketTimestampUTC(s.TimestampUTC); err != nil {
			return nex.PacketStreamSeal{}, fmt.Errorf("%w: %v", ErrPacketSeal, err)
		}
	}
	if len(s.AuthorPubKey) > 0 {
		if err := validateEd25519PublicKey(s.AuthorPubKey); err != nil {
			return nex.PacketStreamSeal{}, fmt.Errorf("%w: %v", ErrPacketSeal, err)
		}
	}
	if len(s.Signature) != ed25519.SignatureSize {
		return nex.PacketStreamSeal{}, fmt.Errorf("%w: expected %d-byte signature, got %d",
			ErrPacketSeal, ed25519.SignatureSize, len(s.Signature))
	}
	return nex.PacketStreamSeal{
		StreamID:         s.StreamID,
		Kind:             kind,
		TotalPackets:     s.TotalPackets,
		TotalBytes:       s.TotalBytes,
		FinalPacketHash:  s.ChainTipHash,
		MerkleRoot:       s.MerkleRoot,
		Summary:          s.FinalSummary,
		SealedRootDigest: s.SealedRootDigest,
		AuthorID:         s.AuthorID,
		Signature:        slices.Clone(s.Signature),
	}, nil
}

// FromNexPacketStreamSeal strictly converts a nex.PacketStreamSeal to comlinkbridge PacketStreamSeal.
func FromNexPacketStreamSeal(s nex.PacketStreamSeal) (PacketStreamSeal, error) {
	if err := validateNexIDToken("stream_id", s.StreamID, false, ErrPacketSeal); err != nil {
		return PacketStreamSeal{}, err
	}
	if err := validateNexIDToken("author_id", s.AuthorID, false, ErrPacketSeal); err != nil {
		return PacketStreamSeal{}, err
	}
	kind, err := FromNexPacketKind(s.Kind)
	if err != nil {
		return PacketStreamSeal{}, fmt.Errorf("%w: %v", ErrPacketSeal, err)
	}
	if s.TotalPackets == 0 || s.TotalPackets > nex.MaxPacketStreamPackets {
		return PacketStreamSeal{}, fmt.Errorf("%w: total_packets %d out of range [1,%d]",
			ErrPacketSeal, s.TotalPackets, nex.MaxPacketStreamPackets)
	}
	maxTotalBytes := s.TotalPackets * uint64(nex.MaxPacketPayloadBytes)
	if s.TotalBytes > maxTotalBytes {
		return PacketStreamSeal{}, fmt.Errorf("%w: total_bytes %d exceeds max stream bytes (%d)",
			ErrPacketSeal, s.TotalBytes, maxTotalBytes)
	}
	if !isValidSHA256Hex(s.MerkleRoot) || !isValidSHA256Hex(s.FinalPacketHash) || !isValidSHA256Hex(s.SealedRootDigest) {
		return PacketStreamSeal{}, fmt.Errorf("%w: malformed digest field", ErrPacketSeal)
	}
	if len(s.Summary) > nex.MaxPacketSummaryBytes || !validPacketUTF8NoControl(s.Summary) {
		return PacketStreamSeal{}, fmt.Errorf("%w: invalid summary", ErrPacketSeal)
	}
	if len(s.Signature) != ed25519.SignatureSize {
		return PacketStreamSeal{}, fmt.Errorf("%w: expected %d-byte signature, got %d",
			ErrPacketSeal, ed25519.SignatureSize, len(s.Signature))
	}
	return PacketStreamSeal{
		Version:          PacketWireVersion,
		StreamID:         s.StreamID,
		Kind:             kind,
		TotalPackets:     s.TotalPackets,
		TotalBytes:       s.TotalBytes,
		MerkleRoot:       s.MerkleRoot,
		ChainTipHash:     s.FinalPacketHash,
		SealedRootDigest: s.SealedRootDigest,
		FinalSummary:     s.Summary,
		AuthorID:         s.AuthorID,
		Signature:        slices.Clone(s.Signature),
	}, nil
}

// VerifyNexPacketStream verifies a canonical Nexum v3.3.0 packet stream directly
// via nex.VerifyPacketStreamSeal, nex.VerifyPacketManifest, nex.VerifyPacket, and
// nex.PacketStreamVerifier with zero duplicated cryptographic logic.
func VerifyNexPacketStream(
	expectedAuthor nex.Public,
	manifest *nex.PacketManifest,
	packets []nex.SignedPacket,
	seal nex.PacketStreamSeal,
) error {
	if err := expectedAuthor.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrPacketSignature, err)
	}
	if len(packets) == 0 {
		return fmt.Errorf("%w: empty packet stream", ErrPacketSeal)
	}
	if err := nex.VerifyPacketStreamSeal(expectedAuthor, seal); err != nil {
		return err
	}
	if uint64(len(packets)) != seal.TotalPackets {
		return fmt.Errorf("%w: packet count %d != seal total_packets %d", ErrPacketSeal, len(packets), seal.TotalPackets)
	}

	var (
		verifier *nex.PacketStreamVerifier
		err      error
	)
	if manifest != nil {
		if err := nex.VerifyPacketManifest(expectedAuthor, *manifest); err != nil {
			return err
		}
		if manifest.StreamID != seal.StreamID ||
			manifest.Kind != seal.Kind ||
			manifest.AuthorID != seal.AuthorID ||
			manifest.TotalPackets != seal.TotalPackets ||
			manifest.TotalBytes != seal.TotalBytes ||
			subtle.ConstantTimeCompare([]byte(manifest.MerkleRoot), []byte(seal.MerkleRoot)) != 1 {
			return fmt.Errorf("%w: manifest/seal metadata mismatch", ErrPacketManifest)
		}
		verifier, err = nex.NewPacketStreamVerifierFromManifest(expectedAuthor, *manifest)
		if err != nil {
			return err
		}
	} else {
		verifierTotal := packets[0].TotalPackets
		if verifierTotal != 0 && verifierTotal != seal.TotalPackets {
			return fmt.Errorf("%w: packet total_packets %d != seal %d", ErrPacketSeal, verifierTotal, seal.TotalPackets)
		}
		verifier, err = nex.NewPacketStreamVerifier(expectedAuthor, seal.StreamID, seal.Kind, verifierTotal)
		if err != nil {
			return err
		}
	}

	for _, pkt := range packets {
		if err := nex.VerifyPacket(expectedAuthor, pkt); err != nil {
			return err
		}
		if err := verifier.VerifyNext(pkt); err != nil {
			return err
		}
	}
	return verifier.VerifySeal(seal)
}

// VerifyCanonicalNexPacketStream strictly converts comlinkbridge packet structs into
// canonical Nexum v3.3.0 packet types and delegates all cryptographic verification
// directly to nex.VerifyPacket* / nex.PacketStreamVerifier verbatim.
func VerifyCanonicalNexPacketStream(
	manifest *PacketManifest,
	packets []SignedPacket,
	seal PacketStreamSeal,
	expectedAuthor nex.Public,
) error {
	_, err := reassembleCanonicalNexPacketStream(manifest, packets, seal, expectedAuthor, false)
	return err
}

// ReassembleCanonicalNexPacketStream verifies the stream via VerifyCanonicalNexPacketStream
// and returns the ordered reassembled payload bytes.
func ReassembleCanonicalNexPacketStream(
	manifest *PacketManifest,
	packets []SignedPacket,
	seal PacketStreamSeal,
	expectedAuthor nex.Public,
) ([]byte, error) {
	return reassembleCanonicalNexPacketStream(manifest, packets, seal, expectedAuthor, true)
}

func reassembleCanonicalNexPacketStream(
	manifest *PacketManifest,
	packets []SignedPacket,
	seal PacketStreamSeal,
	expectedAuthor nex.Public,
	wantBytes bool,
) ([]byte, error) {
	if err := expectedAuthor.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrPacketSignature, err)
	}
	if len(packets) == 0 {
		return nil, fmt.Errorf("%w: empty packet stream", ErrPacketSeal)
	}

	nexSeal, err := ToNexPacketStreamSeal(seal)
	if err != nil {
		return nil, err
	}
	if err := validateOptionalAuthorPubMatch(seal.AuthorPubKey, expectedAuthor, ErrPacketSeal, "seal"); err != nil {
		return nil, err
	}

	var nexManifestPtr *nex.PacketManifest
	if manifest != nil {
		nm, err := ToNexPacketManifest(*manifest)
		if err != nil {
			return nil, err
		}
		if err := validateOptionalAuthorPubMatch(manifest.AuthorPubKey, expectedAuthor, ErrPacketManifest, "manifest"); err != nil {
			return nil, err
		}
		if manifest.SwarmID != seal.SwarmID || manifest.TaskID != seal.TaskID || manifest.Generation != seal.Generation {
			return nil, fmt.Errorf("%w: manifest/seal swarm/task/generation mismatch", ErrPacketManifest)
		}
		if manifest.TotalSHA256 != "" && seal.TotalSHA256 != "" &&
			subtle.ConstantTimeCompare([]byte(manifest.TotalSHA256), []byte(seal.TotalSHA256)) != 1 {
			return nil, fmt.Errorf("%w: manifest/seal total_sha256 mismatch", ErrPacketManifest)
		}
		nexManifestPtr = &nm
	}

	nexPackets := make([]nex.SignedPacket, len(packets))
	for i := range packets {
		if err := validateOptionalAuthorPubMatch(packets[i].AuthorPubKey, expectedAuthor, ErrPacketSignature, fmt.Sprintf("packet[%d]", i)); err != nil {
			return nil, err
		}
		if packets[i].SwarmID != seal.SwarmID || packets[i].TaskID != seal.TaskID || packets[i].Generation != seal.Generation {
			return nil, fmt.Errorf("%w: packet[%d] swarm/task/generation mismatch", ErrPacketSeal, i)
		}
		np, err := ToNexSignedPacket(packets[i])
		if err != nil {
			return nil, err
		}
		if packets[i].MerkleProof != nil {
			npProof, err := ToNexPacketMerkleProof(*packets[i].MerkleProof)
			if err != nil {
				return nil, err
			}
			leafHash, err := np.TryPacketHash()
			if err != nil {
				return nil, err
			}
			if npProof.Index != np.Seq ||
				npProof.Total != nexSeal.TotalPackets ||
				subtle.ConstantTimeCompare([]byte(npProof.LeafHash), []byte(leafHash)) != 1 ||
				subtle.ConstantTimeCompare([]byte(npProof.Root), []byte(nexSeal.MerkleRoot)) != 1 {
				return nil, fmt.Errorf("%w: packet[%d] merkle proof metadata mismatch", ErrPacketMerkleProof, i)
			}
			if err := npProof.Verify(); err != nil {
				return nil, err
			}
		}
		nexPackets[i] = np
	}

	if err := VerifyNexPacketStream(expectedAuthor, nexManifestPtr, nexPackets, nexSeal); err != nil {
		return nil, err
	}

	wantTotalSHA := seal.TotalSHA256
	if wantTotalSHA == "" && manifest != nil {
		wantTotalSHA = manifest.TotalSHA256
	}
	if !wantBytes && wantTotalSHA == "" {
		return nil, nil
	}

	var buf bytes.Buffer
	if seal.TotalBytes <= uint64(len(nexPackets))*uint64(nex.MaxPacketPayloadBytes) {
		buf.Grow(int(seal.TotalBytes))
	}
	h := sha256.New()
	for i := range nexPackets {
		if len(nexPackets[i].PayloadBytes) > 0 {
			if wantBytes {
				buf.Write(nexPackets[i].PayloadBytes)
			}
			if wantTotalSHA != "" {
				_, _ = h.Write(nexPackets[i].PayloadBytes)
			}
		}
	}
	if wantTotalSHA != "" {
		gotSHA := hex.EncodeToString(h.Sum(nil))
		if subtle.ConstantTimeCompare([]byte(gotSHA), []byte(wantTotalSHA)) != 1 {
			return nil, fmt.Errorf("%w: reassembled total_sha256 mismatch", ErrPacketSeal)
		}
	}
	if !wantBytes {
		return nil, nil
	}
	return buf.Bytes(), nil
}
