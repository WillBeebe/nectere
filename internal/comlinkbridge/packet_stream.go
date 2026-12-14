package comlinkbridge

import (
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

// --- PacketManifest & PacketStreamSeal ---

// PacketManifest announces a signed packet stream's bounds, MTU, optional precomputed
// MerkleRoot, and author identity over OpPacketManifest.
type PacketManifest struct {
	Version      uint8      `json:"version"`
	StreamID     string     `json:"stream_id"`
	SwarmID      string     `json:"swarm_id,omitempty"`
	TaskID       string     `json:"task_id,omitempty"`
	Generation   uint64     `json:"generation,omitempty"`
	Kind         PacketKind `json:"kind"`
	TotalPackets uint64     `json:"total_packets,omitempty"`
	TotalBytes   uint64     `json:"total_bytes,omitempty"`
	PayloadMTU   int        `json:"payload_mtu"`
	TotalSHA256  string     `json:"total_sha256,omitempty"`
	MerkleRoot   string     `json:"merkle_root,omitempty"`
	GenesisHash  string     `json:"genesis_hash,omitempty"`
	Summary      string     `json:"summary,omitempty"`
	TimestampUTC string     `json:"timestamp_utc"`
	AuthorID     string     `json:"author_id"`
	AuthorPubKey []byte     `json:"author_pub_key"`
	Signature    []byte     `json:"signature"`
}

// Clone returns a deep detached copy of m.
func (m PacketManifest) Clone() PacketManifest {
	out := m
	out.AuthorPubKey = slices.Clone(m.AuthorPubKey)
	out.Signature = slices.Clone(m.Signature)
	return out
}

type packetManifestSignPayload struct {
	Version      uint8      `json:"version"`
	StreamID     string     `json:"stream_id"`
	SwarmID      string     `json:"swarm_id,omitempty"`
	TaskID       string     `json:"task_id,omitempty"`
	Generation   uint64     `json:"generation,omitempty"`
	Kind         PacketKind `json:"kind"`
	TotalPackets uint64     `json:"total_packets,omitempty"`
	TotalBytes   uint64     `json:"total_bytes,omitempty"`
	PayloadMTU   int        `json:"payload_mtu"`
	TotalSHA256  string     `json:"total_sha256,omitempty"`
	MerkleRoot   string     `json:"merkle_root,omitempty"`
	GenesisHash  string     `json:"genesis_hash,omitempty"`
	Summary      string     `json:"summary,omitempty"`
	TimestampUTC string     `json:"timestamp_utc"`
	AuthorID     string     `json:"author_id"`
	AuthorPubKey []byte     `json:"author_pub_key"`
}

func (m PacketManifest) signingBytes() ([]byte, error) {
	body, err := json.Marshal(packetManifestSignPayload{
		Version:      m.Version,
		StreamID:     m.StreamID,
		SwarmID:      m.SwarmID,
		TaskID:       m.TaskID,
		Generation:   m.Generation,
		Kind:         m.Kind,
		TotalPackets: m.TotalPackets,
		TotalBytes:   m.TotalBytes,
		PayloadMTU:   m.PayloadMTU,
		TotalSHA256:  m.TotalSHA256,
		MerkleRoot:   m.MerkleRoot,
		GenesisHash:  m.GenesisHash,
		Summary:      m.Summary,
		TimestampUTC: m.TimestampUTC,
		AuthorID:     m.AuthorID,
		AuthorPubKey: m.AuthorPubKey,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: marshal manifest: %v", ErrPacketManifest, err)
	}
	out := make([]byte, 0, len(PacketManifestSignDomain)+len(body))
	out = append(out, PacketManifestSignDomain...)
	out = append(out, body...)
	return out, nil
}

// Validate checks structural fields of m.
func (m PacketManifest) Validate() error {
	if m.Version != PacketWireVersion {
		return fmt.Errorf("%w: unsupported version %d", ErrPacketManifest, m.Version)
	}
	if !validPacketToken(m.StreamID, false) || !validPacketToken(m.SwarmID, true) ||
		!validPacketToken(m.TaskID, true) || !validPacketToken(m.AuthorID, false) {
		return fmt.Errorf("%w: invalid identifier field", ErrPacketManifest)
	}
	if !m.Kind.Valid() {
		return fmt.Errorf("%w: invalid kind %q", ErrPacketManifest, m.Kind)
	}
	if m.TotalPackets > MaxPacketStreamCount {
		return fmt.Errorf("%w: total_packets %d exceeds max %d", ErrPacketManifest, m.TotalPackets, MaxPacketStreamCount)
	}
	if m.PayloadMTU <= 0 || m.PayloadMTU > MaxPacketBulkBytes {
		return fmt.Errorf("%w: payload_mtu %d out of range [1,%d]", ErrPacketManifest, m.PayloadMTU, MaxPacketBulkBytes)
	}
	if m.TotalSHA256 != "" && !isValidSHA256Hex(m.TotalSHA256) {
		return fmt.Errorf("%w: malformed total_sha256", ErrPacketManifest)
	}
	if m.MerkleRoot != "" && !isValidSHA256Hex(m.MerkleRoot) {
		return fmt.Errorf("%w: malformed merkle_root", ErrPacketManifest)
	}
	if m.GenesisHash != "" && !isValidSHA256Hex(m.GenesisHash) {
		return fmt.Errorf("%w: malformed genesis_hash", ErrPacketManifest)
	}
	if len(m.Summary) > MaxPacketSummaryBytes || !validPacketUTF8NoControl(m.Summary) {
		return fmt.Errorf("%w: invalid summary", ErrPacketManifest)
	}
	if _, err := parsePacketTimestampUTC(m.TimestampUTC); err != nil {
		return fmt.Errorf("%w: %v", ErrPacketManifest, err)
	}
	if err := validateEd25519PublicKey(m.AuthorPubKey); err != nil {
		return fmt.Errorf("%w: %v", ErrPacketManifest, err)
	}
	if len(m.Signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: expected %d-byte signature, got %d", ErrPacketManifest, ed25519.SignatureSize, len(m.Signature))
	}
	return nil
}

// SignPacketManifest signs m with priv under PacketManifestSignDomain.
func SignPacketManifest(priv ed25519.PrivateKey, m PacketManifest) (PacketManifest, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return PacketManifest{}, fmt.Errorf("%w: invalid Ed25519 private key length %d", ErrPacketManifest, len(priv))
	}
	pub, ok := priv.Public().(ed25519.PublicKey)
	if !ok || validateEd25519PublicKey(pub) != nil {
		return PacketManifest{}, fmt.Errorf("%w: invalid Ed25519 public key", ErrPacketManifest)
	}
	out := m.Clone()
	if out.Version == 0 {
		out.Version = PacketWireVersion
	}
	if out.PayloadMTU == 0 {
		out.PayloadMTU = DefaultPacketMTU
	}
	if out.GenesisHash == "" && out.StreamID != "" {
		out.GenesisHash = GenesisPacketHash(out.StreamID)
	}
	out.AuthorPubKey = slices.Clone(pub)
	if out.AuthorID == "" {
		out.AuthorID = PacketAuthorID(pub)
	}
	if out.TimestampUTC == "" {
		out.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	} else {
		ts, err := parsePacketTimestampUTC(out.TimestampUTC)
		if err != nil {
			return PacketManifest{}, fmt.Errorf("%w: %v", ErrPacketManifest, err)
		}
		out.TimestampUTC = ts.Format(time.RFC3339Nano)
	}
	out.Signature = make([]byte, ed25519.SignatureSize)
	if err := out.Validate(); err != nil {
		return PacketManifest{}, err
	}
	msg, err := out.signingBytes()
	if err != nil {
		return PacketManifest{}, err
	}
	out.Signature = ed25519.Sign(priv, msg)
	return out, nil
}

// SignPacketManifestWithIdentity signs m with a Nexum v3 Identity.
func SignPacketManifestWithIdentity(id nex.Identity, m PacketManifest) (PacketManifest, error) {
	pub, err := id.Public()
	if err != nil {
		return PacketManifest{}, fmt.Errorf("%w: %v", ErrPacketManifest, err)
	}
	if m.AuthorID == "" {
		m.AuthorID = pub.ID()
	}
	return SignPacketManifest(ed25519.PrivateKey(id.Signing), m)
}

// VerifyPacketManifest validates m and checks its Ed25519 signature against expectedAuthorPub.
func VerifyPacketManifest(m PacketManifest, expectedAuthorPub ed25519.PublicKey) error {
	if err := validateEd25519PublicKey(expectedAuthorPub); err != nil {
		return fmt.Errorf("%w: %v", ErrPacketManifest, err)
	}
	if err := m.Validate(); err != nil {
		return err
	}
	if subtle.ConstantTimeCompare(m.AuthorPubKey, expectedAuthorPub) != 1 {
		return fmt.Errorf("%w: author public key mismatch", ErrPacketManifest)
	}
	msg, err := m.signingBytes()
	if err != nil {
		return err
	}
	if !ed25519.Verify(expectedAuthorPub, msg, m.Signature) {
		return fmt.Errorf("%w: Ed25519 signature verification failed", ErrPacketManifest)
	}
	return nil
}

// VerifyPacketManifestWithIdentity verifies m against a Nexum v3 Public identity.
func VerifyPacketManifestWithIdentity(m PacketManifest, expectedAuthor nex.Public) error {
	if err := expectedAuthor.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrPacketManifest, err)
	}
	if m.AuthorID != expectedAuthor.ID() {
		return fmt.Errorf("%w: author_id mismatch", ErrPacketManifest)
	}
	return VerifyPacketManifest(m, ed25519.PublicKey(expectedAuthor.Signing))
}

// PacketStreamSeal finalizes a packet stream with its exact packet count, byte count,
// total SHA-256, Merkle root, chain tip hash, and Ed25519 seal signature.
type PacketStreamSeal struct {
	Version          uint8      `json:"version"`
	StreamID         string     `json:"stream_id"`
	SwarmID          string     `json:"swarm_id,omitempty"`
	TaskID           string     `json:"task_id,omitempty"`
	Generation       uint64     `json:"generation,omitempty"`
	Kind             PacketKind `json:"kind"`
	TotalPackets     uint64     `json:"total_packets"`
	TotalBytes       uint64     `json:"total_bytes"`
	TotalSHA256      string     `json:"total_sha256"`
	MerkleRoot       string     `json:"merkle_root"`
	ChainTipHash     string     `json:"chain_tip_hash"`
	SealedRootDigest string     `json:"sealed_root_digest"`
	FinalSummary     string     `json:"final_summary,omitempty"`
	TimestampUTC     string     `json:"timestamp_utc"`
	AuthorID         string     `json:"author_id"`
	AuthorPubKey     []byte     `json:"author_pub_key"`
	Signature        []byte     `json:"signature"`
}

// Clone returns a deep detached copy of s.
func (s PacketStreamSeal) Clone() PacketStreamSeal {
	out := s
	out.AuthorPubKey = slices.Clone(s.AuthorPubKey)
	out.Signature = slices.Clone(s.Signature)
	return out
}

type packetSealRootPayload struct {
	StreamID     string     `json:"stream_id"`
	SwarmID      string     `json:"swarm_id,omitempty"`
	TaskID       string     `json:"task_id,omitempty"`
	Generation   uint64     `json:"generation,omitempty"`
	Kind         PacketKind `json:"kind"`
	TotalPackets uint64     `json:"total_packets"`
	TotalBytes   uint64     `json:"total_bytes"`
	TotalSHA256  string     `json:"total_sha256"`
	MerkleRoot   string     `json:"merkle_root"`
	ChainTipHash string     `json:"chain_tip_hash"`
	FinalSummary string     `json:"final_summary,omitempty"`
}

// ComputePacketSealRoot computes the canonical SealedRootDigest over a stream seal's commitments.
func ComputePacketSealRoot(s PacketStreamSeal) (string, error) {
	raw, err := json.Marshal(packetSealRootPayload{
		StreamID:     s.StreamID,
		SwarmID:      s.SwarmID,
		TaskID:       s.TaskID,
		Generation:   s.Generation,
		Kind:         s.Kind,
		TotalPackets: s.TotalPackets,
		TotalBytes:   s.TotalBytes,
		TotalSHA256:  s.TotalSHA256,
		MerkleRoot:   s.MerkleRoot,
		ChainTipHash: s.ChainTipHash,
		FinalSummary: s.FinalSummary,
	})
	if err != nil {
		return "", fmt.Errorf("%w: marshal seal root payload: %v", ErrPacketSeal, err)
	}
	h := sha256.New()
	_, _ = h.Write([]byte(PacketSealRootDomain))
	_, _ = h.Write(raw)
	return hex.EncodeToString(h.Sum(nil)), nil
}

type packetSealSignPayload struct {
	Version          uint8      `json:"version"`
	StreamID         string     `json:"stream_id"`
	SwarmID          string     `json:"swarm_id,omitempty"`
	TaskID           string     `json:"task_id,omitempty"`
	Generation       uint64     `json:"generation,omitempty"`
	Kind             PacketKind `json:"kind"`
	TotalPackets     uint64     `json:"total_packets"`
	TotalBytes       uint64     `json:"total_bytes"`
	TotalSHA256      string     `json:"total_sha256"`
	MerkleRoot       string     `json:"merkle_root"`
	ChainTipHash     string     `json:"chain_tip_hash"`
	SealedRootDigest string     `json:"sealed_root_digest"`
	FinalSummary     string     `json:"final_summary,omitempty"`
	TimestampUTC     string     `json:"timestamp_utc"`
	AuthorID         string     `json:"author_id"`
	AuthorPubKey     []byte     `json:"author_pub_key"`
}

func (s PacketStreamSeal) signingBytes() ([]byte, error) {
	body, err := json.Marshal(packetSealSignPayload{
		Version:          s.Version,
		StreamID:         s.StreamID,
		SwarmID:          s.SwarmID,
		TaskID:           s.TaskID,
		Generation:       s.Generation,
		Kind:             s.Kind,
		TotalPackets:     s.TotalPackets,
		TotalBytes:       s.TotalBytes,
		TotalSHA256:      s.TotalSHA256,
		MerkleRoot:       s.MerkleRoot,
		ChainTipHash:     s.ChainTipHash,
		SealedRootDigest: s.SealedRootDigest,
		FinalSummary:     s.FinalSummary,
		TimestampUTC:     s.TimestampUTC,
		AuthorID:         s.AuthorID,
		AuthorPubKey:     s.AuthorPubKey,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: marshal seal: %v", ErrPacketSeal, err)
	}
	out := make([]byte, 0, len(PacketSealSignDomain)+len(body))
	out = append(out, PacketSealSignDomain...)
	out = append(out, body...)
	return out, nil
}

// Validate checks structural invariants and SealedRootDigest self-consistency of s.
func (s PacketStreamSeal) Validate() error {
	if s.Version != PacketWireVersion {
		return fmt.Errorf("%w: unsupported version %d", ErrPacketSeal, s.Version)
	}
	if !validPacketToken(s.StreamID, false) || !validPacketToken(s.SwarmID, true) ||
		!validPacketToken(s.TaskID, true) || !validPacketToken(s.AuthorID, false) {
		return fmt.Errorf("%w: invalid identifier field", ErrPacketSeal)
	}
	if !s.Kind.Valid() {
		return fmt.Errorf("%w: invalid kind %q", ErrPacketSeal, s.Kind)
	}
	if s.TotalPackets == 0 || s.TotalPackets > MaxPacketStreamCount {
		return fmt.Errorf("%w: total_packets %d out of range [1,%d]", ErrPacketSeal, s.TotalPackets, MaxPacketStreamCount)
	}
	if len(s.FinalSummary) > MaxPacketSummaryBytes || !validPacketUTF8NoControl(s.FinalSummary) {
		return fmt.Errorf("%w: invalid final_summary", ErrPacketSeal)
	}
	if !isValidSHA256Hex(s.TotalSHA256) || !isValidSHA256Hex(s.MerkleRoot) ||
		!isValidSHA256Hex(s.ChainTipHash) || !isValidSHA256Hex(s.SealedRootDigest) {
		return fmt.Errorf("%w: malformed digest field", ErrPacketSeal)
	}
	expectedRoot, err := ComputePacketSealRoot(s)
	if err != nil {
		return err
	}
	if subtle.ConstantTimeCompare([]byte(expectedRoot), []byte(s.SealedRootDigest)) != 1 {
		return fmt.Errorf("%w: sealed_root_digest mismatch", ErrPacketSeal)
	}
	if _, err := parsePacketTimestampUTC(s.TimestampUTC); err != nil {
		return fmt.Errorf("%w: %v", ErrPacketSeal, err)
	}
	if err := validateEd25519PublicKey(s.AuthorPubKey); err != nil {
		return fmt.Errorf("%w: %v", ErrPacketSeal, err)
	}
	if len(s.Signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: expected %d-byte signature, got %d", ErrPacketSeal, ed25519.SignatureSize, len(s.Signature))
	}
	return nil
}

// SignPacketStreamSeal computes SealedRootDigest and signs s with priv under PacketSealSignDomain.
func SignPacketStreamSeal(priv ed25519.PrivateKey, s PacketStreamSeal) (PacketStreamSeal, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return PacketStreamSeal{}, fmt.Errorf("%w: invalid Ed25519 private key length %d", ErrPacketSeal, len(priv))
	}
	pub, ok := priv.Public().(ed25519.PublicKey)
	if !ok || validateEd25519PublicKey(pub) != nil {
		return PacketStreamSeal{}, fmt.Errorf("%w: invalid Ed25519 public key", ErrPacketSeal)
	}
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
	} else {
		ts, err := parsePacketTimestampUTC(out.TimestampUTC)
		if err != nil {
			return PacketStreamSeal{}, fmt.Errorf("%w: %v", ErrPacketSeal, err)
		}
		out.TimestampUTC = ts.Format(time.RFC3339Nano)
	}
	root, err := ComputePacketSealRoot(out)
	if err != nil {
		return PacketStreamSeal{}, err
	}
	out.SealedRootDigest = root
	out.Signature = make([]byte, ed25519.SignatureSize)
	if err := out.Validate(); err != nil {
		return PacketStreamSeal{}, err
	}
	msg, err := out.signingBytes()
	if err != nil {
		return PacketStreamSeal{}, err
	}
	out.Signature = ed25519.Sign(priv, msg)
	return out, nil
}

// SignPacketStreamSealWithIdentity signs s with a Nexum v3 Identity.
func SignPacketStreamSealWithIdentity(id nex.Identity, s PacketStreamSeal) (PacketStreamSeal, error) {
	pub, err := id.Public()
	if err != nil {
		return PacketStreamSeal{}, fmt.Errorf("%w: %v", ErrPacketSeal, err)
	}
	if s.AuthorID == "" {
		s.AuthorID = pub.ID()
	}
	return SignPacketStreamSeal(ed25519.PrivateKey(id.Signing), s)
}

// VerifyPacketStreamSeal verifies s against expectedAuthorPub.
func VerifyPacketStreamSeal(s PacketStreamSeal, expectedAuthorPub ed25519.PublicKey) error {
	if err := validateEd25519PublicKey(expectedAuthorPub); err != nil {
		return fmt.Errorf("%w: %v", ErrPacketSeal, err)
	}
	if err := s.Validate(); err != nil {
		return err
	}
	if subtle.ConstantTimeCompare(s.AuthorPubKey, expectedAuthorPub) != 1 {
		return fmt.Errorf("%w: author public key mismatch", ErrPacketSeal)
	}
	msg, err := s.signingBytes()
	if err != nil {
		return err
	}
	if !ed25519.Verify(expectedAuthorPub, msg, s.Signature) {
		return fmt.Errorf("%w: Ed25519 signature verification failed", ErrPacketSeal)
	}
	return nil
}

// VerifyPacketStreamSealWithIdentity verifies s against a Nexum v3 Public identity.
func VerifyPacketStreamSealWithIdentity(s PacketStreamSeal, expectedAuthor nex.Public) error {
	if err := expectedAuthor.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrPacketSeal, err)
	}
	if s.AuthorID != expectedAuthor.ID() {
		return fmt.Errorf("%w: author_id mismatch", ErrPacketSeal)
	}
	return VerifyPacketStreamSeal(s, ed25519.PublicKey(expectedAuthor.Signing))
}

// VerifyPacketStreamComplete verifies an optional manifest, full ordered packet chain,
// Merkle root, chain tip hash, total bytes, total SHA-256, and final PacketStreamSeal.
func VerifyPacketStreamComplete(manifest *PacketManifest, packets []SignedPacket, seal PacketStreamSeal, expectedAuthorPub ed25519.PublicKey) error {
	if err := VerifyPacketStreamSeal(seal, expectedAuthorPub); err != nil {
		return err
	}
	if uint64(len(packets)) != seal.TotalPackets {
		return fmt.Errorf("%w: packet count %d != seal total_packets %d", ErrPacketSeal, len(packets), seal.TotalPackets)
	}
	if err := VerifyPacketChain(packets, expectedAuthorPub); err != nil {
		return err
	}
	if manifest != nil {
		if err := VerifyPacketManifest(*manifest, expectedAuthorPub); err != nil {
			return err
		}
		if manifest.StreamID != seal.StreamID || manifest.SwarmID != seal.SwarmID ||
			manifest.TaskID != seal.TaskID || manifest.Generation != seal.Generation ||
			manifest.Kind != seal.Kind || manifest.AuthorID != seal.AuthorID {
			return fmt.Errorf("%w: manifest/seal metadata mismatch", ErrPacketManifest)
		}
		if manifest.TotalPackets > 0 && manifest.TotalPackets != seal.TotalPackets {
			return fmt.Errorf("%w: manifest total_packets %d != seal %d", ErrPacketManifest, manifest.TotalPackets, seal.TotalPackets)
		}
		if manifest.TotalBytes > 0 && manifest.TotalBytes != seal.TotalBytes {
			return fmt.Errorf("%w: manifest total_bytes %d != seal %d", ErrPacketManifest, manifest.TotalBytes, seal.TotalBytes)
		}
		if manifest.TotalSHA256 != "" && subtle.ConstantTimeCompare([]byte(manifest.TotalSHA256), []byte(seal.TotalSHA256)) != 1 {
			return fmt.Errorf("%w: manifest total_sha256 mismatch", ErrPacketManifest)
		}
		if manifest.MerkleRoot != "" && subtle.ConstantTimeCompare([]byte(manifest.MerkleRoot), []byte(seal.MerkleRoot)) != 1 {
			return fmt.Errorf("%w: manifest merkle_root mismatch", ErrPacketManifest)
		}
	}

	hashes := make([]string, len(packets))
	payloadHasher := sha256.New()
	var totalBytes uint64
	for i := range packets {
		pkt := packets[i]
		if pkt.StreamID != seal.StreamID || pkt.SwarmID != seal.SwarmID ||
			pkt.TaskID != seal.TaskID || pkt.Generation != seal.Generation ||
			pkt.Kind != seal.Kind {
			return fmt.Errorf("%w: packet/seal stream metadata mismatch at seq %d", ErrPacketSeal, i)
		}
		if pkt.AuthorID != seal.AuthorID {
			return fmt.Errorf("%w: packet/seal author_id mismatch at seq %d", ErrPacketSignature, i)
		}
		if pkt.Total > 0 && pkt.Total != seal.TotalPackets {
			return fmt.Errorf("%w: packet total %d != seal %d at seq %d", ErrPacketSeal, pkt.Total, seal.TotalPackets, i)
		}
		if manifest != nil && manifest.MerkleRoot != "" && pkt.Total != seal.TotalPackets {
			return fmt.Errorf("%w: static stream packet total %d != seal %d at seq %d", ErrPacketSeal, pkt.Total, seal.TotalPackets, i)
		}
		if pkt.MerkleProof != nil {
			if err := VerifySignedPacketMerkleProof(pkt, seal.MerkleRoot, seal.TotalPackets); err != nil {
				return err
			}
		}
		h := pkt.PacketHash()
		hashes[i] = h
		totalBytes += uint64(len(pkt.Payload))
		_, _ = payloadHasher.Write(pkt.Payload)
	}
	if totalBytes != seal.TotalBytes {
		return fmt.Errorf("%w: total bytes %d != seal %d", ErrPacketSeal, totalBytes, seal.TotalBytes)
	}
	gotTotalSHA := hex.EncodeToString(payloadHasher.Sum(nil))
	if subtle.ConstantTimeCompare([]byte(gotTotalSHA), []byte(seal.TotalSHA256)) != 1 {
		return fmt.Errorf("%w: reassembled total_sha256 mismatch", ErrPacketSeal)
	}
	if subtle.ConstantTimeCompare([]byte(hashes[len(hashes)-1]), []byte(seal.ChainTipHash)) != 1 {
		return fmt.Errorf("%w: chain_tip_hash mismatch", ErrPacketSeal)
	}
	gotMerkleRoot, err := ComputePacketMerkleRoot(hashes)
	if err != nil {
		return err
	}
	if subtle.ConstantTimeCompare([]byte(gotMerkleRoot), []byte(seal.MerkleRoot)) != 1 {
		return fmt.Errorf("%w: merkle_root mismatch", ErrPacketSeal)
	}
	return nil
}

// PacketStreamConfig configures PacketizePayload for building signed, hash-chained,
// Merkle-indexed packet streams.
type PacketStreamConfig struct {
	StreamID     string
	SwarmID      string
	TaskID       string
	Generation   uint64
	Kind         PacketKind
	MTU          int // 0 defaults to DefaultPacketMTU (4 KiB); max MaxPacketBulkBytes (64 KiB)
	FinalSummary string
	AuthorID     string
	Timestamp    time.Time
}

// PacketizePayload splits payload into MTU-sized SignedPackets (default 4 KiB, max 64 KiB),
// chains PrevPacketHash, signs each packet under "nexum/packet/v1\x00", builds the Merkle
// tree and attaches O(log N) PacketMerkleProofs, and produces signed PacketManifest and PacketStreamSeal.
func PacketizePayload(priv ed25519.PrivateKey, cfg PacketStreamConfig, payload []byte) (PacketManifest, []SignedPacket, PacketStreamSeal, error) {
	mtu := cfg.MTU
	if mtu <= 0 {
		mtu = DefaultPacketMTU
	}
	if mtu > MaxPacketBulkBytes {
		return PacketManifest{}, nil, PacketStreamSeal{}, fmt.Errorf("%w: MTU %d exceeds %d", ErrPacketTooLarge, mtu, MaxPacketBulkBytes)
	}
	if !validPacketToken(cfg.StreamID, false) || !cfg.Kind.Valid() {
		return PacketManifest{}, nil, PacketStreamSeal{}, fmt.Errorf("%w: invalid stream config", ErrInvalidPacket)
	}

	ts := cfg.Timestamp.UTC()
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	tsStr := ts.Format(time.RFC3339Nano)

	totalPackets := 1
	if len(payload) > 0 {
		totalPackets = (len(payload) + mtu - 1) / mtu
	}
	if uint64(totalPackets) > MaxPacketStreamCount {
		return PacketManifest{}, nil, PacketStreamSeal{}, fmt.Errorf("%w: stream requires %d packets > max %d", ErrPacketTooLarge, totalPackets, MaxPacketStreamCount)
	}

	packets := make([]SignedPacket, totalPackets)
	hashes := make([]string, totalPackets)
	prevHash := GenesisPacketHash(cfg.StreamID)
	for i := 0; i < totalPackets; i++ {
		var chunk []byte
		if len(payload) > 0 {
			start := i * mtu
			end := min(start+mtu, len(payload))
			chunk = payload[start:end]
		}
		signed, err := SignPacket(priv, SignedPacket{
			Version:        PacketWireVersion,
			StreamID:       cfg.StreamID,
			SwarmID:        cfg.SwarmID,
			TaskID:         cfg.TaskID,
			Generation:     cfg.Generation,
			Kind:           cfg.Kind,
			Seq:            uint64(i),
			Total:          uint64(totalPackets),
			MaxPayloadSize: mtu,
			PrevPacketHash: prevHash,
			Payload:        chunk,
			TimestampUTC:   tsStr,
			AuthorID:       cfg.AuthorID,
		})
		if err != nil {
			return PacketManifest{}, nil, PacketStreamSeal{}, err
		}
		h := signed.PacketHash()
		packets[i] = signed
		hashes[i] = h
		prevHash = h
	}

	tree, err := BuildPacketMerkleTree(hashes)
	if err != nil {
		return PacketManifest{}, nil, PacketStreamSeal{}, err
	}
	for i := range packets {
		proof, pErr := tree.Proof(uint64(i))
		if pErr != nil {
			return PacketManifest{}, nil, PacketStreamSeal{}, pErr
		}
		packets[i].MerkleProof = &proof
	}

	totalSum := sha256.Sum256(payload)
	totalSHA := hex.EncodeToString(totalSum[:])
	root := tree.Root()

	manifest, err := SignPacketManifest(priv, PacketManifest{
		Version:      PacketWireVersion,
		StreamID:     cfg.StreamID,
		SwarmID:      cfg.SwarmID,
		TaskID:       cfg.TaskID,
		Generation:   cfg.Generation,
		Kind:         cfg.Kind,
		TotalPackets: uint64(totalPackets),
		TotalBytes:   uint64(len(payload)),
		PayloadMTU:   mtu,
		TotalSHA256:  totalSHA,
		MerkleRoot:   root,
		GenesisHash:  GenesisPacketHash(cfg.StreamID),
		TimestampUTC: tsStr,
		AuthorID:     cfg.AuthorID,
	})
	if err != nil {
		return PacketManifest{}, nil, PacketStreamSeal{}, err
	}

	seal, err := SignPacketStreamSeal(priv, PacketStreamSeal{
		Version:      PacketWireVersion,
		StreamID:     cfg.StreamID,
		SwarmID:      cfg.SwarmID,
		TaskID:       cfg.TaskID,
		Generation:   cfg.Generation,
		Kind:         cfg.Kind,
		TotalPackets: uint64(totalPackets),
		TotalBytes:   uint64(len(payload)),
		TotalSHA256:  totalSHA,
		MerkleRoot:   root,
		ChainTipHash: hashes[len(hashes)-1],
		FinalSummary: cfg.FinalSummary,
		TimestampUTC: tsStr,
		AuthorID:     cfg.AuthorID,
	})
	if err != nil {
		return PacketManifest{}, nil, PacketStreamSeal{}, err
	}

	return manifest, packets, seal, nil
}
