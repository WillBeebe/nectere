package comlinkbridge

import (
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// PacketWireVersion is the current wire schema version for Comlink Nexum packets.
	PacketWireVersion uint8 = 1

	// DefaultPacketMTU is the default 4 KiB per-packet payload MTU for low-latency
	// striping across K=4 data lanes without control-lane head-of-line blocking.
	DefaultPacketMTU = 4 << 10 // 4 KiB

	// MaxPacketBulkBytes is the hard maximum payload size (64 KiB) for bulk packets.
	MaxPacketBulkBytes = 64 << 10 // 64 KiB

	MaxPacketIDBytes      = 256
	MaxPacketSummaryBytes = 4096
	MaxPacketStreamCount  = uint64(1 << 20)

	// Cryptographic domain separators matching Nexum v3.3 packet codecs.
	PacketSignatureDomain    = "nexum/packet/v1\x00"
	PacketHashDomain         = "nexum/packet/hash/v1\x00"
	PacketGenesisDomain      = "nexum/packet/genesis/v1\x00"
	PacketMerkleLeafDomain   = "nexum/packet-merkle-leaf/v1\x00"
	PacketMerkleNodeDomain   = "nexum/packet-merkle-node/v1\x00"
	PacketManifestSignDomain = "nexum/packet-manifest/v1\x00"
	PacketSealSignDomain     = nex.PacketSealSigDomain
	PacketSealRootDomain     = "nexum/packet-seal-root/v1\x00"
)

var (
	ErrInvalidPacket     = errors.New("comlinkbridge: invalid packet")
	ErrPacketSignature   = errors.New("comlinkbridge: invalid packet Ed25519 signature")
	ErrPacketDigest      = errors.New("comlinkbridge: packet SHA-256 digest mismatch")
	ErrPacketChain       = errors.New("comlinkbridge: broken packet prev_packet_hash chain")
	ErrPacketMerkleProof = errors.New("comlinkbridge: invalid packet Merkle inclusion proof")
	ErrPacketManifest    = errors.New("comlinkbridge: invalid packet manifest")
	ErrPacketSeal        = errors.New("comlinkbridge: invalid packet stream seal")
	ErrPacketTooLarge    = errors.New("comlinkbridge: packet payload exceeds limit")
	ErrPacketKindDenied  = errors.New("comlinkbridge: packet kind denied by policy")
)

// PacketKind classifies Comlink Nexum packet streams.
type PacketKind string

const (
	PacketKindWork       PacketKind = "work"
	PacketKindReview     PacketKind = "review"
	PacketKindAudit      PacketKind = "audit"
	PacketKindArtifact   PacketKind = "artifact"
	PacketKindBundle     PacketKind = "bundle"
	PacketKindReplLog    PacketKind = "repl_log"
	PacketKindTranscript PacketKind = "transcript"
	PacketKindRelease    PacketKind = "release"
)

// AllPacketKinds returns all valid PacketKind values in canonical order.
func AllPacketKinds() []PacketKind {
	return []PacketKind{
		PacketKindWork,
		PacketKindReview,
		PacketKindAudit,
		PacketKindArtifact,
		PacketKindBundle,
		PacketKindReplLog,
		PacketKindTranscript,
		PacketKindRelease,
	}
}

// Valid reports whether k is one of the 8 recognized PacketKind values.
func (k PacketKind) Valid() bool {
	switch k {
	case PacketKindWork,
		PacketKindReview,
		PacketKindAudit,
		PacketKindArtifact,
		PacketKindBundle,
		PacketKindReplLog,
		PacketKindTranscript,
		PacketKindRelease:
		return true
	default:
		return false
	}
}

// IsDarkPacketKind reports whether k is a sensitive dark-plane packet kind
// (transcript or repl_log) that must never be exposed to custody or witness peers.
func IsDarkPacketKind(k PacketKind) bool {
	return k == PacketKindTranscript || k == PacketKindReplLog
}

// DefaultCustodyAllowedKinds returns the default PacketKind allowlist for
// custody and witness peers.
func DefaultCustodyAllowedKinds() []PacketKind {
	return []PacketKind{
		PacketKindBundle,
		PacketKindRelease,
		PacketKindArtifact,
		PacketKindReview,
		PacketKindAudit,
	}
}

// DefaultCustodyKindPolicy returns the fail-closed custody/witness PacketKindPolicy
// permitting {bundle, release, artifact, review, audit} and explicitly denying
// {transcript, repl_log}.
func DefaultCustodyKindPolicy() PacketKindPolicy {
	return PacketKindPolicy{
		AllowedKinds: DefaultCustodyAllowedKinds(),
		DeniedKinds:  []PacketKind{PacketKindTranscript, PacketKindReplLog},
	}
}

// PacketKindPolicy restricts which PacketKind values are permitted.
// DeniedKinds always takes precedence over AllowedKinds; a non-empty
// AllowedKinds rejects any kind not explicitly listed.
type PacketKindPolicy struct {
	AllowedKinds []PacketKind `json:"allowed_kinds,omitempty"`
	DeniedKinds  []PacketKind `json:"denied_kinds,omitempty"`
}

// Clone returns a deep detached copy of p.
func (p PacketKindPolicy) Clone() PacketKindPolicy {
	return PacketKindPolicy{
		AllowedKinds: slices.Clone(p.AllowedKinds),
		DeniedKinds:  slices.Clone(p.DeniedKinds),
	}
}

// IsEmpty reports whether p configures neither an allowlist nor a denylist.
func (p PacketKindPolicy) IsEmpty() bool {
	return len(p.AllowedKinds) == 0 && len(p.DeniedKinds) == 0
}

// Validate checks that every PacketKind listed in AllowedKinds and DeniedKinds is valid.
func (p PacketKindPolicy) Validate() error {
	for _, k := range p.AllowedKinds {
		if !k.Valid() {
			return fmt.Errorf("%w: invalid allowed packet kind %q", ErrInvalidPacket, k)
		}
	}
	for _, k := range p.DeniedKinds {
		if !k.Valid() {
			return fmt.Errorf("%w: invalid denied packet kind %q", ErrInvalidPacket, k)
		}
	}
	return nil
}

// Allows checks whether k is permitted by p, failing closed with ErrInvalidPacket
// for unrecognized kinds and ErrPacketKindDenied when denied by policy.
func (p PacketKindPolicy) Allows(k PacketKind) error {
	if !k.Valid() {
		return fmt.Errorf("%w: invalid packet kind %q", ErrInvalidPacket, k)
	}
	if slices.Contains(p.DeniedKinds, k) {
		return fmt.Errorf("%w: packet kind %q denied", ErrPacketKindDenied, k)
	}
	if len(p.AllowedKinds) > 0 && !slices.Contains(p.AllowedKinds, k) {
		return fmt.Errorf("%w: packet kind %q not in allowed kinds", ErrPacketKindDenied, k)
	}
	return nil
}

// PacketMerkleProof carries an O(log N) domain-separated Merkle inclusion proof
// verifying a SignedPacket's PacketHash against a PacketManifest or PacketStreamSeal root.
type PacketMerkleProof struct {
	Index     uint64   `json:"index"`
	LeafCount uint64   `json:"leaf_count"`
	LeafHash  string   `json:"leaf_hash,omitempty"`
	Siblings  []string `json:"siblings"`
	Root      string   `json:"root,omitempty"`
}

// Clone returns a deep detached copy of p, or nil if p is nil.
func (p *PacketMerkleProof) Clone() *PacketMerkleProof {
	if p == nil {
		return nil
	}
	cp := *p
	cp.Siblings = slices.Clone(p.Siblings)
	return &cp
}

// SignedPacket represents a single Ed25519-signed, hash-chained Comlink Nexum
// packet designed to alias Nexum v3.2 SignedPacket directly.
type SignedPacket struct {
	Version        uint8              `json:"version"`
	StreamID       string             `json:"stream_id"`
	SwarmID        string             `json:"swarm_id,omitempty"`
	TaskID         string             `json:"task_id,omitempty"`
	Generation     uint64             `json:"generation,omitempty"`
	Kind           PacketKind         `json:"kind"`
	Seq            uint64             `json:"seq"`
	Total          uint64             `json:"total,omitempty"`
	MaxPayloadSize int                `json:"max_payload_size,omitempty"`
	PrevPacketHash string             `json:"prev_packet_hash,omitempty"`
	PayloadSHA256  string             `json:"payload_sha256"`
	PayloadLen     int                `json:"payload_len"`
	Payload        []byte             `json:"payload,omitempty"`
	TimestampUTC   string             `json:"timestamp_utc"`
	AuthorID       string             `json:"author_id"`
	AuthorPubKey   []byte             `json:"author_pub_key"`
	MerkleProof    *PacketMerkleProof `json:"merkle_proof,omitempty"`
	Signature      []byte             `json:"signature"`
}

// Clone returns a deep detached copy of p so caller mutations never alias cached memory.
func (p SignedPacket) Clone() SignedPacket {
	out := p
	out.Payload = slices.Clone(p.Payload)
	out.AuthorPubKey = slices.Clone(p.AuthorPubKey)
	out.Signature = slices.Clone(p.Signature)
	out.MerkleProof = p.MerkleProof.Clone()
	return out
}

// HeaderCopy returns a detached copy of p without Payload bytes (used for disk-spilled index metadata).
func (p SignedPacket) HeaderCopy() SignedPacket {
	out := p
	out.Payload = nil
	out.AuthorPubKey = slices.Clone(p.AuthorPubKey)
	out.Signature = slices.Clone(p.Signature)
	out.MerkleProof = p.MerkleProof.Clone()
	return out
}

type signedPacketBody struct {
	Version        uint8      `json:"version"`
	StreamID       string     `json:"stream_id"`
	SwarmID        string     `json:"swarm_id,omitempty"`
	TaskID         string     `json:"task_id,omitempty"`
	Generation     uint64     `json:"generation,omitempty"`
	Kind           PacketKind `json:"kind"`
	Seq            uint64     `json:"seq"`
	Total          uint64     `json:"total,omitempty"`
	MaxPayloadSize int        `json:"max_payload_size,omitempty"`
	PrevPacketHash string     `json:"prev_packet_hash,omitempty"`
	PayloadSHA256  string     `json:"payload_sha256"`
	PayloadLen     int        `json:"payload_len"`
	TimestampUTC   string     `json:"timestamp_utc"`
	AuthorID       string     `json:"author_id"`
	AuthorPubKey   []byte     `json:"author_pub_key"`
}

func (p SignedPacket) canonicalBodyBytes() ([]byte, error) {
	return json.Marshal(signedPacketBody{
		Version:        p.Version,
		StreamID:       p.StreamID,
		SwarmID:        p.SwarmID,
		TaskID:         p.TaskID,
		Generation:     p.Generation,
		Kind:           p.Kind,
		Seq:            p.Seq,
		Total:          p.Total,
		MaxPayloadSize: p.MaxPayloadSize,
		PrevPacketHash: p.PrevPacketHash,
		PayloadSHA256:  p.PayloadSHA256,
		PayloadLen:     p.PayloadLen,
		TimestampUTC:   p.TimestampUTC,
		AuthorID:       p.AuthorID,
		AuthorPubKey:   p.AuthorPubKey,
	})
}

// SigningBytes returns the domain-separated ("nexum/packet/v1\x00") canonical bytes
// covered by SignedPacket.Signature.
func (p SignedPacket) SigningBytes() ([]byte, error) {
	body, err := p.canonicalBodyBytes()
	if err != nil {
		return nil, fmt.Errorf("%w: marshal body: %v", ErrInvalidPacket, err)
	}
	out := make([]byte, 0, len(PacketSignatureDomain)+len(body))
	out = append(out, PacketSignatureDomain...)
	out = append(out, body...)
	return out, nil
}

// PacketHashBytes computes the domain-separated 32-byte commitment for live
// PrevPacketHash chaining and Merkle tree leaves.
func (p SignedPacket) PacketHashBytes() ([32]byte, error) {
	if err := p.validateMetaFields(false); err != nil {
		return [32]byte{}, err
	}
	if len(p.Signature) != ed25519.SignatureSize {
		return [32]byte{}, fmt.Errorf("%w: expected %d-byte signature, got %d", ErrPacketSignature, ed25519.SignatureSize, len(p.Signature))
	}
	body, err := p.canonicalBodyBytes()
	if err != nil {
		return [32]byte{}, fmt.Errorf("%w: marshal body: %v", ErrInvalidPacket, err)
	}
	h := sha256.New()
	_, _ = h.Write([]byte(PacketHashDomain))
	_, _ = h.Write(body)
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(p.Signature)
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out, nil
}

// PacketHash returns the lowercase 64-char hex SHA-256 commitment of p, or "" if invalid.
func (p SignedPacket) PacketHash() string {
	d, err := p.PacketHashBytes()
	if err != nil {
		return ""
	}
	return hex.EncodeToString(d[:])
}

// Validate checks structural invariants, payload size bounds, SHA-256 payload digest,
// and signature shape without validating trust against an external author key.
func (p SignedPacket) Validate() error {
	if err := p.validateMetaFields(true); err != nil {
		return err
	}
	if len(p.Signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: expected %d-byte signature, got %d", ErrPacketSignature, ed25519.SignatureSize, len(p.Signature))
	}
	return nil
}

func (p SignedPacket) validateMetaFields(checkPayloadBytes bool) error {
	if p.Version != PacketWireVersion {
		return fmt.Errorf("%w: unsupported version %d", ErrInvalidPacket, p.Version)
	}
	if !validPacketToken(p.StreamID, false) {
		return fmt.Errorf("%w: invalid stream_id", ErrInvalidPacket)
	}
	if !validPacketToken(p.SwarmID, true) || !validPacketToken(p.TaskID, true) || !validPacketToken(p.AuthorID, false) {
		return fmt.Errorf("%w: invalid swarm/task/author identifier", ErrInvalidPacket)
	}
	if !p.Kind.Valid() {
		return fmt.Errorf("%w: invalid kind %q", ErrInvalidPacket, p.Kind)
	}
	if p.Total > 0 {
		if p.Total > MaxPacketStreamCount || p.Seq >= p.Total {
			return fmt.Errorf("%w: seq %d out of bounds for total %d", ErrInvalidPacket, p.Seq, p.Total)
		}
	}
	if p.MaxPayloadSize < 0 || p.MaxPayloadSize > MaxPacketBulkBytes {
		return fmt.Errorf("%w: max_payload_size %d exceeds %d", ErrPacketTooLarge, p.MaxPayloadSize, MaxPacketBulkBytes)
	}
	limit := MaxPacketBulkBytes
	if p.MaxPayloadSize > 0 {
		limit = p.MaxPayloadSize
	}
	if p.PayloadLen < 0 || p.PayloadLen > limit {
		return fmt.Errorf("%w: payload_len %d exceeds %d", ErrPacketTooLarge, p.PayloadLen, limit)
	}
	if checkPayloadBytes {
		if len(p.Payload) != p.PayloadLen {
			return fmt.Errorf("%w: payload length %d != declared payload_len %d", ErrInvalidPacket, len(p.Payload), p.PayloadLen)
		}
		if len(p.Payload) > limit {
			return fmt.Errorf("%w: payload bytes %d exceeds %d", ErrPacketTooLarge, len(p.Payload), limit)
		}
		sum := sha256.Sum256(p.Payload)
		gotHex := hex.EncodeToString(sum[:])
		if subtle.ConstantTimeCompare([]byte(gotHex), []byte(p.PayloadSHA256)) != 1 {
			return fmt.Errorf("%w: payload sha256 %s != %s", ErrPacketDigest, gotHex, p.PayloadSHA256)
		}
	}
	if !isValidSHA256Hex(p.PayloadSHA256) {
		return fmt.Errorf("%w: malformed payload_sha256", ErrPacketDigest)
	}
	if p.PrevPacketHash != "" && !isValidSHA256Hex(p.PrevPacketHash) {
		return fmt.Errorf("%w: malformed prev_packet_hash", ErrPacketChain)
	}
	if _, err := parsePacketTimestampUTC(p.TimestampUTC); err != nil {
		return err
	}
	if err := validateEd25519PublicKey(p.AuthorPubKey); err != nil {
		return err
	}
	return nil
}

// PacketAuthorID derives the canonical 64-char hex author identifier from an Ed25519 public key.
func PacketAuthorID(pub ed25519.PublicKey) string {
	sum := sha256.Sum256(pub)
	return hex.EncodeToString(sum[:])
}

// GenesisPacketHash computes the deterministic genesis PrevPacketHash for streamID at Seq == 0.
func GenesisPacketHash(streamID string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(PacketGenesisDomain))
	writeLenPrefixedString(h, streamID)
	return hex.EncodeToString(h.Sum(nil))
}

// SignPacket canonicalizes, digests, and Ed25519-signs pkt under PacketSignatureDomain ("nexum/packet/v1\x00").
func SignPacket(priv ed25519.PrivateKey, pkt SignedPacket) (SignedPacket, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return SignedPacket{}, fmt.Errorf("%w: expected %d-byte private key, got %d", ErrPacketSignature, ed25519.PrivateKeySize, len(priv))
	}
	pub, ok := priv.Public().(ed25519.PublicKey)
	if !ok || validateEd25519PublicKey(pub) != nil {
		return SignedPacket{}, fmt.Errorf("%w: invalid Ed25519 public key derived from private key", ErrPacketSignature)
	}

	out := pkt.Clone()
	if out.Version == 0 {
		out.Version = PacketWireVersion
	}
	if out.MaxPayloadSize == 0 && len(out.Payload) <= DefaultPacketMTU {
		out.MaxPayloadSize = DefaultPacketMTU
	}
	limit := MaxPacketBulkBytes
	if out.MaxPayloadSize > 0 && out.MaxPayloadSize <= MaxPacketBulkBytes {
		limit = out.MaxPayloadSize
	}
	if len(out.Payload) > limit {
		return SignedPacket{}, fmt.Errorf("%w: payload bytes %d exceeds limit %d", ErrPacketTooLarge, len(out.Payload), limit)
	}
	out.PayloadLen = len(out.Payload)
	sum := sha256.Sum256(out.Payload)
	out.PayloadSHA256 = hex.EncodeToString(sum[:])
	out.AuthorPubKey = slices.Clone(pub)
	if out.AuthorID == "" {
		out.AuthorID = PacketAuthorID(pub)
	}
	if out.TimestampUTC == "" {
		out.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	} else {
		ts, err := parsePacketTimestampUTC(out.TimestampUTC)
		if err != nil {
			return SignedPacket{}, err
		}
		out.TimestampUTC = ts.Format(time.RFC3339Nano)
	}
	if out.Seq == 0 && out.PrevPacketHash == "" {
		out.PrevPacketHash = GenesisPacketHash(out.StreamID)
	}

	if err := out.validateMetaFields(true); err != nil {
		return SignedPacket{}, err
	}
	msg, err := out.SigningBytes()
	if err != nil {
		return SignedPacket{}, err
	}
	out.Signature = ed25519.Sign(priv, msg)
	return out, nil
}

// SignPacketWithIdentity signs pkt using a Nexum v3 Identity, setting AuthorID to id.Public().ID() when empty.
func SignPacketWithIdentity(id nex.Identity, pkt SignedPacket) (SignedPacket, error) {
	pub, err := id.Public()
	if err != nil {
		return SignedPacket{}, fmt.Errorf("%w: %v", ErrPacketSignature, err)
	}
	if pkt.AuthorID == "" {
		pkt.AuthorID = pub.ID()
	}
	return SignPacket(ed25519.PrivateKey(id.Signing), pkt)
}

// VerifyPacket fails closed unless pkt passes structural, SHA-256 payload, key-pinning,
// and Ed25519 signature verification against expectedAuthorPub under "nexum/packet/v1\x00".
func VerifyPacket(pkt SignedPacket, expectedAuthorPub ed25519.PublicKey) error {
	if err := validateEd25519PublicKey(expectedAuthorPub); err != nil {
		return err
	}
	if err := pkt.Validate(); err != nil {
		return err
	}
	if subtle.ConstantTimeCompare(pkt.AuthorPubKey, expectedAuthorPub) != 1 {
		return fmt.Errorf("%w: author public key mismatch", ErrPacketSignature)
	}
	msg, err := pkt.SigningBytes()
	if err != nil {
		return err
	}
	if !ed25519.Verify(expectedAuthorPub, msg, pkt.Signature) {
		return fmt.Errorf("%w: Ed25519 verification failed", ErrPacketSignature)
	}
	return nil
}

// VerifyPacketWithIdentity verifies pkt against a Nexum v3 Public identity.
func VerifyPacketWithIdentity(pkt SignedPacket, expectedAuthor nex.Public) error {
	if err := expectedAuthor.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrPacketSignature, err)
	}
	if pkt.AuthorID != expectedAuthor.ID() {
		return fmt.Errorf("%w: author_id %q != expected %q", ErrPacketSignature, pkt.AuthorID, expectedAuthor.ID())
	}
	return VerifyPacket(pkt, ed25519.PublicKey(expectedAuthor.Signing))
}

// VerifyPacketChain verifies an ordered contiguous stream slice [0..len-1] including
// individual Ed25519 signatures, monotonic Seq, and unbroken PrevPacketHash chaining.
func VerifyPacketChain(packets []SignedPacket, expectedAuthorPub ed25519.PublicKey) error {
	if len(packets) == 0 {
		return fmt.Errorf("%w: empty packet chain", ErrPacketChain)
	}
	streamID := packets[0].StreamID
	swarmID := packets[0].SwarmID
	kind := packets[0].Kind
	prevHash := GenesisPacketHash(streamID)
	for i, pkt := range packets {
		if pkt.StreamID != streamID || pkt.SwarmID != swarmID || pkt.Kind != kind {
			return fmt.Errorf("%w: stream metadata mismatch at seq %d", ErrPacketChain, i)
		}
		if pkt.Seq != uint64(i) {
			return fmt.Errorf("%w: expected seq %d, got %d", ErrPacketChain, i, pkt.Seq)
		}
		if err := VerifyPacket(pkt, expectedAuthorPub); err != nil {
			return err
		}
		if subtle.ConstantTimeCompare([]byte(pkt.PrevPacketHash), []byte(prevHash)) != 1 {
			return fmt.Errorf("%w: prev_packet_hash mismatch at seq %d", ErrPacketChain, i)
		}
		h := pkt.PacketHash()
		if h == "" {
			return fmt.Errorf("%w: failed to compute packet hash at seq %d", ErrPacketChain, i)
		}
		prevHash = h
	}
	return nil
}

// --- Domain-Separated Merkle Tree & O(log N) Inclusion Proofs ---

// PacketMerkleLeafHash computes SHA256("nexum/packet-merkle-leaf/v1\x00" || packetHash).
func PacketMerkleLeafHash(packetHash [32]byte) [32]byte {
	h := sha256.New()
	_, _ = h.Write([]byte(PacketMerkleLeafDomain))
	_, _ = h.Write(packetHash[:])
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// PacketMerkleNodeHash computes SHA256("nexum/packet-merkle-node/v1\x00" || left || right).
func PacketMerkleNodeHash(left, right [32]byte) [32]byte {
	h := sha256.New()
	_, _ = h.Write([]byte(PacketMerkleNodeDomain))
	_, _ = h.Write(left[:])
	_, _ = h.Write(right[:])
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// PacketMerkleTree stores all Merkle tree levels for O(log N) inclusion proof extraction.
type PacketMerkleTree struct {
	leafCount uint64
	levels    [][][32]byte // levels[0] = leaves, levels[last][0] = root
}

// BuildPacketMerkleTree constructs a domain-separated binary Merkle tree from hex packet hashes.
func BuildPacketMerkleTree(packetHashes []string) (*PacketMerkleTree, error) {
	if len(packetHashes) == 0 || uint64(len(packetHashes)) > MaxPacketStreamCount {
		return nil, fmt.Errorf("%w: invalid leaf count %d", ErrPacketMerkleProof, len(packetHashes))
	}
	leaves := make([][32]byte, len(packetHashes))
	for i, hexHash := range packetHashes {
		raw, err := decodeSHA256Hex(hexHash)
		if err != nil {
			return nil, fmt.Errorf("%w: leaf %d: %v", ErrPacketMerkleProof, i, err)
		}
		leaves[i] = PacketMerkleLeafHash(raw)
	}

	levels := make([][][32]byte, 0, merkleTreeDepth(uint64(len(leaves)))+1)
	cur := leaves
	levels = append(levels, cur)
	for len(cur) > 1 {
		nextLen := (len(cur) + 1) / 2
		next := make([][32]byte, nextLen)
		for i := 0; i < nextLen; i++ {
			left := cur[2*i]
			right := left
			if 2*i+1 < len(cur) {
				right = cur[2*i+1]
			}
			next[i] = PacketMerkleNodeHash(left, right)
		}
		levels = append(levels, next)
		cur = next
	}
	return &PacketMerkleTree{
		leafCount: uint64(len(packetHashes)),
		levels:    levels,
	}, nil
}

// Root returns the lowercase 64-char hex Merkle root digest.
func (t *PacketMerkleTree) Root() string {
	if t == nil || len(t.levels) == 0 || len(t.levels[len(t.levels)-1]) == 0 {
		return ""
	}
	root := t.levels[len(t.levels)-1][0]
	return hex.EncodeToString(root[:])
}

// Proof extracts an O(log N) inclusion proof for leaf index.
func (t *PacketMerkleTree) Proof(index uint64) (PacketMerkleProof, error) {
	if t == nil || len(t.levels) == 0 || index >= t.leafCount {
		return PacketMerkleProof{}, fmt.Errorf("%w: index %d out of range [0,%d)", ErrPacketMerkleProof, index, t.leafCount)
	}
	depth := len(t.levels) - 1
	siblings := make([]string, 0, depth)
	curIdx := int(index)
	for lvl := 0; lvl < depth; lvl++ {
		nodes := t.levels[lvl]
		sibIdx := curIdx ^ 1
		if sibIdx >= len(nodes) {
			sibIdx = curIdx
		}
		siblings = append(siblings, hex.EncodeToString(nodes[sibIdx][:]))
		curIdx >>= 1
	}
	leaf := t.levels[0][index]
	return PacketMerkleProof{
		Index:     index,
		LeafCount: t.leafCount,
		LeafHash:  hex.EncodeToString(leaf[:]),
		Siblings:  siblings,
		Root:      t.Root(),
	}, nil
}

// ComputePacketMerkleRoot computes the domain-separated Merkle root hex digest over packetHashes.
func ComputePacketMerkleRoot(packetHashes []string) (string, error) {
	tree, err := BuildPacketMerkleTree(packetHashes)
	if err != nil {
		return "", err
	}
	return tree.Root(), nil
}

// BuildPacketMerkleProof builds an O(log N) inclusion proof for index within packetHashes.
func BuildPacketMerkleProof(packetHashes []string, index uint64) (PacketMerkleProof, error) {
	tree, err := BuildPacketMerkleTree(packetHashes)
	if err != nil {
		return PacketMerkleProof{}, err
	}
	return tree.Proof(index)
}

func merkleTreeDepth(leafCount uint64) int {
	if leafCount <= 1 {
		return 0
	}
	return bits.Len64(leafCount - 1)
}

// VerifyPacketMerkleProof verifies an O(log N) domain-separated inclusion proof against expectedRoot.
func VerifyPacketMerkleProof(packetHash string, proof PacketMerkleProof, expectedRoot string) error {
	if proof.LeafCount == 0 || proof.LeafCount > MaxPacketStreamCount || proof.Index >= proof.LeafCount {
		return fmt.Errorf("%w: invalid proof index %d / leaf_count %d", ErrPacketMerkleProof, proof.Index, proof.LeafCount)
	}
	wantDepth := merkleTreeDepth(proof.LeafCount)
	if len(proof.Siblings) != wantDepth {
		return fmt.Errorf("%w: expected %d siblings for %d leaves, got %d", ErrPacketMerkleProof, wantDepth, proof.LeafCount, len(proof.Siblings))
	}
	pktHashBytes, err := decodeSHA256Hex(packetHash)
	if err != nil {
		return fmt.Errorf("%w: packet hash: %v", ErrPacketMerkleProof, err)
	}
	expRootBytes, err := decodeSHA256Hex(expectedRoot)
	if err != nil {
		return fmt.Errorf("%w: expected root: %v", ErrPacketMerkleProof, err)
	}
	if proof.Root != "" {
		if subtle.ConstantTimeCompare([]byte(proof.Root), []byte(expectedRoot)) != 1 {
			return fmt.Errorf("%w: proof root mismatch", ErrPacketMerkleProof)
		}
	}

	cur := PacketMerkleLeafHash(pktHashBytes)
	if proof.LeafHash != "" {
		gotLeafHex := hex.EncodeToString(cur[:])
		if subtle.ConstantTimeCompare([]byte(gotLeafHex), []byte(proof.LeafHash)) != 1 {
			return fmt.Errorf("%w: leaf hash mismatch", ErrPacketMerkleProof)
		}
	}

	idx := proof.Index
	for depthIdx, sibHex := range proof.Siblings {
		sibBytes, sErr := decodeSHA256Hex(sibHex)
		if sErr != nil {
			return fmt.Errorf("%w: sibling %d: %v", ErrPacketMerkleProof, depthIdx, sErr)
		}
		if idx&1 == 0 {
			cur = PacketMerkleNodeHash(cur, sibBytes)
		} else {
			cur = PacketMerkleNodeHash(sibBytes, cur)
		}
		idx >>= 1
	}

	if subtle.ConstantTimeCompare(cur[:], expRootBytes[:]) != 1 {
		return fmt.Errorf("%w: computed Merkle root mismatch", ErrPacketMerkleProof)
	}
	return nil
}

// VerifySignedPacketMerkleProof verifies pkt's signature, embedded MerkleProof, Index==Seq,
// and LeafCount==expectedTotal (if >0) against expectedRoot in O(log N).
func VerifySignedPacketMerkleProof(pkt SignedPacket, expectedRoot string, expectedTotal uint64) error {
	if pkt.MerkleProof == nil {
		return fmt.Errorf("%w: missing merkle_proof on packet seq %d", ErrPacketMerkleProof, pkt.Seq)
	}
	if pkt.MerkleProof.Index != pkt.Seq {
		return fmt.Errorf("%w: proof index %d != packet seq %d", ErrPacketMerkleProof, pkt.MerkleProof.Index, pkt.Seq)
	}
	if expectedTotal > 0 && pkt.MerkleProof.LeafCount != expectedTotal {
		return fmt.Errorf("%w: proof leaf_count %d != expected total %d", ErrPacketMerkleProof, pkt.MerkleProof.LeafCount, expectedTotal)
	}
	if pkt.Total > 0 && pkt.MerkleProof.LeafCount != pkt.Total {
		return fmt.Errorf("%w: proof leaf_count %d != packet total %d", ErrPacketMerkleProof, pkt.MerkleProof.LeafCount, pkt.Total)
	}
	pktHash := pkt.PacketHash()
	if pktHash == "" {
		return fmt.Errorf("%w: invalid packet hash", ErrPacketMerkleProof)
	}
	return VerifyPacketMerkleProof(pktHash, *pkt.MerkleProof, expectedRoot)
}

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

// --- Internal validation helpers ---

func validPacketToken(s string, allowEmpty bool) bool {
	if s == "" {
		return allowEmpty
	}
	if len(s) > MaxPacketIDBytes || strings.TrimSpace(s) != s {
		return false
	}
	if !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if r <= 0x1f || r == 0x7f || r == ' ' || r == '\t' {
			return false
		}
	}
	return true
}

func validPacketUTF8NoControl(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if (r < 0x20 && r != '\n' && r != '\t') || r == 0x7f {
			return false
		}
	}
	return true
}

func isValidSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < 64; i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func decodeSHA256Hex(s string) ([32]byte, error) {
	var out [32]byte
	if !isValidSHA256Hex(s) {
		return out, errors.New("expected 64-char lowercase hex sha256")
	}
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 32 {
		return out, errors.New("decode sha256 hex failed")
	}
	copy(out[:], b)
	return out, nil
}

func validateEd25519PublicKey(pub ed25519.PublicKey) error {
	if len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: expected %d-byte Ed25519 public key, got %d", ErrPacketSignature, ed25519.PublicKeySize, len(pub))
	}
	var acc byte
	for _, b := range pub {
		acc |= b
	}
	if acc == 0 {
		return fmt.Errorf("%w: all-zero Ed25519 public key", ErrPacketSignature)
	}
	return nil
}

func parsePacketTimestampUTC(ts string) (time.Time, error) {
	if !strings.HasSuffix(ts, "Z") {
		return time.Time{}, fmt.Errorf("%w: timestamp_utc must be UTC ending in Z", ErrInvalidPacket)
	}
	parsed, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: invalid timestamp_utc: %v", ErrInvalidPacket, err)
	}
	if parsed.UTC().Format(time.RFC3339Nano) != ts {
		return time.Time{}, fmt.Errorf("%w: non-canonical timestamp_utc", ErrInvalidPacket)
	}
	return parsed.UTC(), nil
}

func writeLenPrefixedString(h interface{ Write([]byte) (int, error) }, s string) {
	var lenBuf [8]byte
	binary.BigEndian.PutUint64(lenBuf[:], uint64(len(s)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write([]byte(s))
}
