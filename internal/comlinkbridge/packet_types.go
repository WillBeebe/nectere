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
