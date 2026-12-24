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

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge/internal/pktw5"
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
	s := string(k)
	if len(s) > 64 || !utf8.ValidString(s) {
		return false
	}
	info, err := pktw5.TryClassifyPacketKind(s)
	return err == nil && info.Valid
}

// IsDarkPacketKind reports whether k is a sensitive dark-plane packet kind
// (transcript or repl_log) that must never be exposed to custody or witness peers.
func IsDarkPacketKind(k PacketKind) bool {
	s := string(k)
	if len(s) > 64 || !utf8.ValidString(s) {
		return false
	}
	info, err := pktw5.TryClassifyPacketKind(s)
	return err == nil && info.IsDark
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
	toValidStrs := func(kinds []PacketKind) ([]string, int) {
		out := make([]string, len(kinds))
		for i, k := range kinds {
			s := string(k)
			if len(s) > 64 || !utf8.ValidString(s) {
				return nil, i
			}
			out[i] = s
		}
		return out, -1
	}
	allowStrs, badIdx := toValidStrs(p.AllowedKinds)
	if badIdx >= 0 {
		return fmt.Errorf("%w: invalid allowed packet kind %q", ErrInvalidPacket, p.AllowedKinds[badIdx])
	}
	denyStrs, badIdx := toValidStrs(p.DeniedKinds)
	if badIdx >= 0 {
		return fmt.Errorf("%w: invalid denied packet kind %q", ErrInvalidPacket, p.DeniedKinds[badIdx])
	}
	for off := 0; off < len(allowStrs); off += 256 {
		chunk := allowStrs[off:min(off+256, len(allowStrs))]
		chk, err := pktw5.TryValidateKindPolicy(chunk, nil)
		if err != nil {
			return fmt.Errorf("%w: packet kind policy validation: %v", ErrInvalidPacket, err)
		}
		if chk.Status == 4 && chk.BadIdx >= 0 {
			return fmt.Errorf("%w: invalid allowed packet kind %q", ErrInvalidPacket, p.AllowedKinds[off+int(chk.BadIdx)])
		}
	}
	for off := 0; off < len(denyStrs); off += 256 {
		chunk := denyStrs[off:min(off+256, len(denyStrs))]
		chk, err := pktw5.TryValidateKindPolicy(nil, chunk)
		if err != nil {
			return fmt.Errorf("%w: packet kind policy validation: %v", ErrInvalidPacket, err)
		}
		if chk.Status == 5 && chk.BadIdx >= 0 {
			return fmt.Errorf("%w: invalid denied packet kind %q", ErrInvalidPacket, p.DeniedKinds[off+int(chk.BadIdx)])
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
	ks := string(k)
	for off := 0; off < len(p.DeniedKinds); off += 256 {
		end := min(off+256, len(p.DeniedKinds))
		chunk := make([]string, 0, end-off)
		for _, dk := range p.DeniedKinds[off:end] {
			if s := string(dk); len(s) <= 64 && utf8.ValidString(s) {
				chunk = append(chunk, s)
			}
		}
		code, err := pktw5.TryEvalKindPolicyAllows(nil, chunk, ks)
		if err != nil {
			return fmt.Errorf("%w: packet kind policy check: %v", ErrPacketKindDenied, err)
		}
		if code == 2 {
			return fmt.Errorf("%w: packet kind %q denied", ErrPacketKindDenied, k)
		}
	}
	if len(p.AllowedKinds) > 0 {
		allowedHit := false
		for off := 0; off < len(p.AllowedKinds); off += 256 {
			end := min(off+256, len(p.AllowedKinds))
			chunk := make([]string, 0, end-off)
			for _, ak := range p.AllowedKinds[off:end] {
				if s := string(ak); len(s) <= 64 && utf8.ValidString(s) {
					chunk = append(chunk, s)
				}
			}
			if len(chunk) == 0 {
				continue
			}
			code, err := pktw5.TryEvalKindPolicyAllows(chunk, nil, ks)
			if err != nil {
				return fmt.Errorf("%w: packet kind policy check: %v", ErrPacketKindDenied, err)
			}
			if code == 0 {
				allowedHit = true
				break
			}
		}
		if !allowedHit {
			return fmt.Errorf("%w: packet kind %q not in allowed kinds", ErrPacketKindDenied, k)
		}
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
	if len(p.StreamID) > 512 {
		return fmt.Errorf("%w: invalid stream_id", ErrInvalidPacket)
	}
	if len(p.SwarmID) > 512 || len(p.TaskID) > 512 || len(p.AuthorID) > 512 {
		return fmt.Errorf("%w: invalid swarm/task/author identifier", ErrInvalidPacket)
	}
	if ks := string(p.Kind); len(ks) > 64 || !utf8.ValidString(ks) {
		return fmt.Errorf("%w: invalid kind %q", ErrInvalidPacket, p.Kind)
	}
	if len(p.PayloadSHA256) > 128 {
		return fmt.Errorf("%w: malformed payload_sha256", ErrPacketDigest)
	}
	if len(p.PrevPacketHash) > 128 {
		return fmt.Errorf("%w: malformed prev_packet_hash", ErrPacketChain)
	}
	if len(p.TimestampUTC) > 128 {
		_, err := parsePacketTimestampUTC(p.TimestampUTC)
		return err
	}
	if len(p.AuthorPubKey) > 128 {
		return fmt.Errorf("%w: expected %d-byte Ed25519 public key, got %d", ErrPacketSignature, ed25519.PublicKeySize, len(p.AuthorPubKey))
	}
	var gotHex string
	digestMatch := true
	if checkPayloadBytes {
		sum := sha256.Sum256(p.Payload)
		gotHex = hex.EncodeToString(sum[:])
		digestMatch = subtle.ConstantTimeCompare([]byte(gotHex), []byte(p.PayloadSHA256)) == 1
	}
	out, err := pktw5.TryValidateSignedPacketMeta(pktw5.PacketMetaIn{
		Version:            p.Version,
		StreamId:           []byte(p.StreamID),
		SwarmId:            []byte(p.SwarmID),
		TaskId:             []byte(p.TaskID),
		AuthorId:           []byte(p.AuthorID),
		Kind:               string(p.Kind),
		Seq:                p.Seq,
		Total:              p.Total,
		MaxPayloadSize:     int64(p.MaxPayloadSize),
		PayloadLen:         int64(p.PayloadLen),
		ActualPayloadLen:   int64(len(p.Payload)),
		CheckPayloadBytes:  checkPayloadBytes,
		PayloadDigestMatch: digestMatch,
		PayloadSha256:      []byte(p.PayloadSHA256),
		PrevPacketHash:     []byte(p.PrevPacketHash),
		TimestampUtc:       []byte(p.TimestampUTC),
		AuthorPubKey:       p.AuthorPubKey,
	})
	if err != nil {
		return fmt.Errorf("%w: meta validation: %v", ErrInvalidPacket, err)
	}
	switch out.ErrCode {
	case 0:
		_, tsErr := parsePacketTimestampUTC(p.TimestampUTC)
		return tsErr
	case 1:
		return fmt.Errorf("%w: unsupported version %d", ErrInvalidPacket, p.Version)
	case 2:
		return fmt.Errorf("%w: invalid stream_id", ErrInvalidPacket)
	case 3:
		return fmt.Errorf("%w: invalid swarm/task/author identifier", ErrInvalidPacket)
	case 4:
		return fmt.Errorf("%w: invalid kind %q", ErrInvalidPacket, p.Kind)
	case 5:
		return fmt.Errorf("%w: seq %d out of bounds for total %d", ErrInvalidPacket, p.Seq, p.Total)
	case 6:
		return fmt.Errorf("%w: max_payload_size %d exceeds %d", ErrPacketTooLarge, p.MaxPayloadSize, MaxPacketBulkBytes)
	case 7:
		return fmt.Errorf("%w: payload_len %d exceeds %d", ErrPacketTooLarge, p.PayloadLen, out.ErrDetail)
	case 8:
		return fmt.Errorf("%w: payload length %d != declared payload_len %d", ErrInvalidPacket, len(p.Payload), p.PayloadLen)
	case 9:
		return fmt.Errorf("%w: payload bytes %d exceeds %d", ErrPacketTooLarge, len(p.Payload), out.ErrDetail)
	case 10:
		return fmt.Errorf("%w: payload sha256 %s != %s", ErrPacketDigest, gotHex, p.PayloadSHA256)
	case 11:
		return fmt.Errorf("%w: malformed payload_sha256", ErrPacketDigest)
	case 12:
		return fmt.Errorf("%w: malformed prev_packet_hash", ErrPacketChain)
	case 13:
		return fmt.Errorf("%w: timestamp_utc must be UTC ending in Z", ErrInvalidPacket)
	case 14:
		_, tsErr := parsePacketTimestampUTC(p.TimestampUTC)
		return tsErr
	case 15:
		return fmt.Errorf("%w: expected %d-byte Ed25519 public key, got %d", ErrPacketSignature, ed25519.PublicKeySize, len(p.AuthorPubKey))
	case 16:
		return fmt.Errorf("%w: all-zero Ed25519 public key", ErrPacketSignature)
	default:
		return fmt.Errorf("%w: metadata error code %d", ErrInvalidPacket, out.ErrCode)
	}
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
	plan, err := pktw5.TryPlanSignPacket(out.Version, int64(out.MaxPayloadSize), int64(len(out.Payload)), out.AuthorID == "", out.Seq, out.PrevPacketHash == "")
	if err != nil {
		return SignedPacket{}, fmt.Errorf("%w: plan sign packet: %v", ErrInvalidPacket, err)
	}
	out.Version = plan.Version
	out.MaxPayloadSize = int(plan.MaxPayloadSize)
	if plan.PayloadTooLarge {
		return SignedPacket{}, fmt.Errorf("%w: payload bytes %d exceeds limit %d", ErrPacketTooLarge, len(out.Payload), plan.Limit)
	}
	out.PayloadLen = len(out.Payload)
	sum := sha256.Sum256(out.Payload)
	out.PayloadSHA256 = hex.EncodeToString(sum[:])
	out.AuthorPubKey = slices.Clone(pub)
	if plan.UsePubAuthorId {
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
	if plan.SetGenesisHash {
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
	if len(s) > MaxPacketIDBytes {
		return false
	}
	ok, err := pktw5.TryValidPacketTokenBytes([]byte(s), allowEmpty)
	return err == nil && ok
}

func validPacketUTF8NoControl(s string) bool {
	if len(s) <= 8192 {
		ok, err := pktw5.TryValidPacketUtf8NoCtrlBytes([]byte(s))
		return err == nil && ok
	}
	if !utf8.ValidString(s) {
		return false
	}
	for pos := 0; pos < len(s); {
		end := min(pos+8192, len(s))
		for end < len(s) && !utf8.RuneStart(s[end]) {
			end--
		}
		if end <= pos {
			return false
		}
		ok, err := pktw5.TryValidPacketUtf8NoCtrlBytes([]byte(s[pos:end]))
		if err != nil || !ok {
			return false
		}
		pos = end
	}
	return true
}

func isValidSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	ok, err := pktw5.TryIsValidSha256HexBytes([]byte(s))
	return err == nil && ok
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
	if len(pub) > 128 {
		return fmt.Errorf("%w: expected %d-byte Ed25519 public key, got %d", ErrPacketSignature, ed25519.PublicKeySize, len(pub))
	}
	rc, err := pktw5.TryValidateEd25519Pubkey(pub)
	if err != nil {
		return fmt.Errorf("%w: validate Ed25519 public key: %v", ErrPacketSignature, err)
	}
	switch rc {
	case 0:
		return nil
	case 1:
		return fmt.Errorf("%w: expected %d-byte Ed25519 public key, got %d", ErrPacketSignature, ed25519.PublicKeySize, len(pub))
	default:
		return fmt.Errorf("%w: all-zero Ed25519 public key", ErrPacketSignature)
	}
}

func parsePacketTimestampUTC(ts string) (time.Time, error) {
	if !strings.HasSuffix(ts, "Z") {
		return time.Time{}, fmt.Errorf("%w: timestamp_utc must be UTC ending in Z", ErrInvalidPacket)
	}
	if len(ts) <= 128 {
		ok, fErr := pktw5.TryIsCanonicalRfc3339UtcBytes([]byte(ts))
		if fErr != nil {
			return time.Time{}, fmt.Errorf("%w: invalid timestamp_utc: %v", ErrInvalidPacket, fErr)
		}
		if !ok {
			if parsed, pErr := time.Parse(time.RFC3339Nano, ts); pErr == nil {
				if parsed.UTC().Format(time.RFC3339Nano) != ts {
					return time.Time{}, fmt.Errorf("%w: non-canonical timestamp_utc", ErrInvalidPacket)
				}
			} else {
				return time.Time{}, fmt.Errorf("%w: invalid timestamp_utc: %v", ErrInvalidPacket, pErr)
			}
		}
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
