package latent

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
)

const (
	// Magic0 and Magic1 identify a Nectere Rung 2 latent packet inside a Fari v1
	// uint16 token stream. They sit in 0xfe00..0xfeff, disjoint from Nectere's
	// UTF-8 byte token range (0xfd00..0xfdff), so describeFrame leaves them as
	// raw tokens and never decodes them as text.
	Magic0 uint16 = 0xfe4c // 'L'
	Magic1 uint16 = 0xfe41 // 'A'

	PacketVersion   uint8 = 1
	HeaderTokens          = 16
	MaxFrameTokens        = 4096
	MaxStreamTokens       = 65536
	MaxPayloadWords       = MaxStreamTokens - HeaderTokens

	FlagCoalitionTaint uint16 = 1 << 0
	FlagModelPinned    uint16 = 1 << 1

	modelDigestDomain     = "nectere.latent.model.v1\x00"
	coalitionDigestDomain = "nectere.latent.coalition.v1\x00"
	packetDigestDomain    = "nectere.latent.packet.v1\x00"

	kvRefPayloadWords       = 22 // 16 words SHA-256 + 4 words uint64 size + 2 words uint32 seqLen
	probeSignalPayloadWords = 7  // 4 words bps + 1 word calls + 2 words uint32 samples
	maxBasisPoints          = 10000
	layerIndexAll           = 0xffff
)

// Kind enumerates the Rung 2/3 latent payload kinds carried in Fari v1 streams.
type Kind uint8

const (
	KindVQCodes     Kind = 1
	KindKVRef       Kind = 2
	KindProbeSignal Kind = 3
	KindSteeringRef Kind = 4
)

func (k Kind) String() string {
	switch k {
	case KindVQCodes:
		return "vq_codes"
	case KindKVRef:
		return "kv_ref"
	case KindProbeSignal:
		return "probe_signal"
	case KindSteeringRef:
		return "steering_ref"
	default:
		return ""
	}
}

// Header is the decoded 16-token (32-byte) big-endian header of a latent packet.
type Header struct {
	Version         uint8   `json:"version"`
	Kind            Kind    `json:"kind"`
	Flags           uint16  `json:"flags"`
	ModelDigest8    [8]byte `json:"model_digest8"`
	CoalitionDigest [8]byte `json:"coalition_digest8"`
	LayerIndex      uint16  `json:"layer_index"`
	CodebookBits    uint8   `json:"codebook_bits"`
	GroupSize       uint8   `json:"group_size"`
	PayloadLen      uint16  `json:"payload_len"`
	PayloadCheck16  uint16  `json:"payload_check16"`
}

// Packet is a canonical Fari v1 latent payload plus its 16-token header.
type Packet struct {
	Header  Header   `json:"header"`
	Payload []uint16 `json:"payload"`
}

// KVRefPayload is a compact single-frame pointer to a same-host KV slice stored
// in KVBroker so raw MB/GB KV caches never cross Fari JSON or WAN relays.
type KVRefPayload struct {
	DigestHex string `json:"digest_sha256"`
	ByteSize  uint64 `json:"byte_size"`
	SeqLen    uint32 `json:"seq_len"`
}

// ProbeSignalPayload encodes quantized hidden-state probe telemetry (0..10000 bps).
type ProbeSignalPayload struct {
	UncertaintyBps uint16 `json:"uncertainty_bps"`
	StallBps       uint16 `json:"stall_bps"`
	DefectRiskBps  uint16 `json:"defect_risk_bps"`
	CtxFillBps     uint16 `json:"ctx_fill_bps"`
	CallsElapsed   uint16 `json:"calls_elapsed"`
	SampleCount    uint32 `json:"sample_count"`
}

// IsLatentTokens reports whether a Fari token slice begins with the latent magic prefix.
func IsLatentTokens(tokens []uint16) bool {
	return len(tokens) >= 2 && tokens[0] == Magic0 && tokens[1] == Magic1
}

// ModelDigestPrefix returns the domain-separated 8-byte SHA-256 prefix of a model fingerprint.
func ModelDigestPrefix(fingerprint string) [8]byte {
	var out [8]byte
	fp := strings.TrimSpace(fingerprint)
	if fp == "" {
		return out
	}
	sum := sha256.Sum256([]byte(modelDigestDomain + fp))
	copy(out[:], sum[:8])
	return out
}

// CoalitionDigestPrefix returns the domain-separated 8-byte SHA-256 prefix of a LatentTaintID.
func CoalitionDigestPrefix(taintID string) [8]byte {
	var out [8]byte
	tid := strings.TrimSpace(taintID)
	if tid == "" {
		return out
	}
	sum := sha256.Sum256([]byte(coalitionDigestDomain + tid))
	copy(out[:], sum[:8])
	return out
}

func payloadChecksum16(payload []uint16) uint16 {
	h := sha256.New()
	var buf [2]byte
	for _, tok := range payload {
		binary.BigEndian.PutUint16(buf[:], tok)
		_, _ = h.Write(buf[:])
	}
	sum := h.Sum(nil)
	return binary.BigEndian.Uint16(sum[:2])
}

func packBytes8(b [8]byte, dst []uint16) {
	for i := 0; i < 4; i++ {
		dst[i] = binary.BigEndian.Uint16(b[i*2 : i*2+2])
	}
}

func unpackBytes8(src []uint16) [8]byte {
	var out [8]byte
	for i := 0; i < 4; i++ {
		binary.BigEndian.PutUint16(out[i*2:i*2+2], src[i])
	}
	return out
}

// Encode serializes pkt into canonical big-endian Fari v1 uint16 tokens after
// enforcing the compiled Fari 2 token_bounds policy.
func Encode(pkt Packet) ([]uint16, error) {
	kindName := pkt.Header.Kind.String()
	if kindName == "" {
		return nil, fmt.Errorf("latent: unknown packet kind %d", pkt.Header.Kind)
	}
	ver := pkt.Header.Version
	if ver == 0 {
		ver = PacketVersion
	}
	if ver != PacketVersion {
		return nil, fmt.Errorf("latent: unsupported packet version %d", ver)
	}
	if len(pkt.Payload) > MaxPayloadWords {
		return nil, fmt.Errorf("latent: payload %d words exceeds max %d", len(pkt.Payload), MaxPayloadWords)
	}
	total := HeaderTokens + len(pkt.Payload)
	res, err := LatentPolicyTokenBounds(LatentPolicyTokenBoundsInput{
		PayloadKind: kindName,
		TokenCount:  uint64(total),
	})
	if err != nil {
		return nil, fmt.Errorf("latent: token bounds check: %w", err)
	}
	if res.Ruling != "grant" {
		return nil, fmt.Errorf("%w: %s", ErrLatentPolicyDenied, res.Reason)
	}
	out := make([]uint16, total)
	out[0] = Magic0
	out[1] = Magic1
	out[2] = uint16(ver)<<8 | uint16(pkt.Header.Kind)
	out[3] = pkt.Header.Flags
	packBytes8(pkt.Header.ModelDigest8, out[4:8])
	packBytes8(pkt.Header.CoalitionDigest, out[8:12])
	out[12] = pkt.Header.LayerIndex
	out[13] = uint16(pkt.Header.CodebookBits)<<8 | uint16(pkt.Header.GroupSize)
	out[14] = uint16(len(pkt.Payload))
	out[15] = payloadChecksum16(pkt.Payload)
	copy(out[HeaderTokens:], pkt.Payload)
	return out, nil
}

// DecodeHeader validates and parses the 16-token prefix of a single-frame or
// opening multipart latent frame without requiring continuation chunks yet.
func DecodeHeader(tokens []uint16) (Header, error) {
	if !IsLatentTokens(tokens) {
		return Header{}, errors.New("latent: missing magic prefix")
	}
	if len(tokens) < HeaderTokens {
		return Header{}, fmt.Errorf("latent: truncated header (%d < %d tokens)", len(tokens), HeaderTokens)
	}
	ver := uint8(tokens[2] >> 8)
	if ver != PacketVersion {
		return Header{}, fmt.Errorf("latent: unsupported packet version %d", ver)
	}
	kind := Kind(tokens[2] & 0xff)
	if kind.String() == "" {
		return Header{}, fmt.Errorf("latent: unknown packet kind %d", kind)
	}
	hdr := Header{
		Version:         ver,
		Kind:            kind,
		Flags:           tokens[3],
		ModelDigest8:    unpackBytes8(tokens[4:8]),
		CoalitionDigest: unpackBytes8(tokens[8:12]),
		LayerIndex:      tokens[12],
		CodebookBits:    uint8(tokens[13] >> 8),
		GroupSize:       uint8(tokens[13] & 0xff),
		PayloadLen:      tokens[14],
		PayloadCheck16:  tokens[15],
	}
	total := uint64(HeaderTokens) + uint64(hdr.PayloadLen)
	res, err := LatentPolicyTokenBounds(LatentPolicyTokenBoundsInput{
		PayloadKind: kind.String(),
		TokenCount:  total,
	})
	if err != nil {
		return Header{}, fmt.Errorf("latent: token bounds check: %w", err)
	}
	if res.Ruling != "grant" {
		return Header{}, fmt.Errorf("%w: %s", ErrLatentPolicyDenied, res.Reason)
	}
	return hdr, nil
}

// Decode validates a complete latent token stream (header, length, bounds, and
// payload checksum) and returns an owned Packet copy.
func Decode(tokens []uint16) (Packet, error) {
	hdr, err := DecodeHeader(tokens)
	if err != nil {
		return Packet{}, err
	}
	want := HeaderTokens + int(hdr.PayloadLen)
	if len(tokens) != want {
		return Packet{}, fmt.Errorf("latent: token length %d != declared %d", len(tokens), want)
	}
	payload := slices.Clone(tokens[HeaderTokens:])
	if got := payloadChecksum16(payload); got != hdr.PayloadCheck16 {
		return Packet{}, fmt.Errorf("latent: payload checksum mismatch (got 0x%04x, want 0x%04x)", got, hdr.PayloadCheck16)
	}
	return Packet{Header: hdr, Payload: payload}, nil
}

// PacketTokensDigest returns a domain-separated SHA-256 hex digest over raw Fari tokens.
func PacketTokensDigest(tokens []uint16) string {
	h := sha256.New()
	_, _ = h.Write([]byte(packetDigestDomain))
	var buf [2]byte
	for _, tok := range tokens {
		binary.BigEndian.PutUint16(buf[:], tok)
		_, _ = h.Write(buf[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Chunk splits encoded latent tokens into slices of at most MaxFrameTokens (4096)
// for sending as a single Fari `say` (len == 1) or `part`..`end` sequence.
func Chunk(tokens []uint16) ([][]uint16, error) {
	if len(tokens) == 0 {
		return nil, errors.New("latent: cannot chunk empty token slice")
	}
	if len(tokens) > MaxStreamTokens {
		return nil, fmt.Errorf("latent: %d tokens exceeds max stream %d", len(tokens), MaxStreamTokens)
	}
	n := (len(tokens) + MaxFrameTokens - 1) / MaxFrameTokens
	out := make([][]uint16, 0, n)
	for off := 0; off < len(tokens); off += MaxFrameTokens {
		end := min(off+MaxFrameTokens, len(tokens))
		out = append(out, slices.Clone(tokens[off:end]))
	}
	return out, nil
}

// Assemble joins Fari frame chunks back into a single slice bounded by MaxStreamTokens.
func Assemble(chunks [][]uint16) ([]uint16, error) {
	total := 0
	for _, c := range chunks {
		total += len(c)
		if total > MaxStreamTokens {
			return nil, fmt.Errorf("latent: assembled stream exceeds max %d tokens", MaxStreamTokens)
		}
	}
	out := make([]uint16, 0, total)
	for _, c := range chunks {
		out = append(out, c...)
	}
	return out, nil
}

// EncodeKVRef packs a KVRefPayload into a canonical 22-word payload slice.
func EncodeKVRef(ref KVRefPayload) ([]uint16, error) {
	raw, err := hex.DecodeString(strings.TrimSpace(ref.DigestHex))
	if err != nil || len(raw) != sha256.Size {
		return nil, errors.New("latent: kv_ref digest must be 64-char hex SHA-256")
	}
	words := make([]uint16, kvRefPayloadWords)
	for i := 0; i < 16; i++ {
		words[i] = binary.BigEndian.Uint16(raw[i*2 : i*2+2])
	}
	var sz [8]byte
	binary.BigEndian.PutUint64(sz[:], ref.ByteSize)
	for i := 0; i < 4; i++ {
		words[16+i] = binary.BigEndian.Uint16(sz[i*2 : i*2+2])
	}
	var sl [4]byte
	binary.BigEndian.PutUint32(sl[:], ref.SeqLen)
	words[20] = binary.BigEndian.Uint16(sl[0:2])
	words[21] = binary.BigEndian.Uint16(sl[2:4])
	return words, nil
}

// DecodeKVRef unpacks a 22-word KVRefPayload.
func DecodeKVRef(words []uint16) (KVRefPayload, error) {
	if len(words) != kvRefPayloadWords {
		return KVRefPayload{}, fmt.Errorf("latent: kv_ref payload must be %d words, got %d", kvRefPayloadWords, len(words))
	}
	var raw [sha256.Size]byte
	for i := 0; i < 16; i++ {
		binary.BigEndian.PutUint16(raw[i*2:i*2+2], words[i])
	}
	var sz [8]byte
	for i := 0; i < 4; i++ {
		binary.BigEndian.PutUint16(sz[i*2:i*2+2], words[16+i])
	}
	var sl [4]byte
	binary.BigEndian.PutUint16(sl[0:2], words[20])
	binary.BigEndian.PutUint16(sl[2:4], words[21])
	return KVRefPayload{
		DigestHex: hex.EncodeToString(raw[:]),
		ByteSize:  binary.BigEndian.Uint64(sz[:]),
		SeqLen:    binary.BigEndian.Uint32(sl[:]),
	}, nil
}

// EncodeProbeSignal packs a ProbeSignalPayload into a canonical 7-word slice.
func EncodeProbeSignal(sig ProbeSignalPayload) ([]uint16, error) {
	if sig.UncertaintyBps > maxBasisPoints || sig.StallBps > maxBasisPoints ||
		sig.DefectRiskBps > maxBasisPoints || sig.CtxFillBps > maxBasisPoints {
		return nil, errors.New("latent: probe basis points must be in 0..10000")
	}
	return []uint16{
		sig.UncertaintyBps,
		sig.StallBps,
		sig.DefectRiskBps,
		sig.CtxFillBps,
		sig.CallsElapsed,
		uint16(sig.SampleCount >> 16),
		uint16(sig.SampleCount & 0xffff),
	}, nil
}

// DecodeProbeSignal unpacks a 7-word ProbeSignalPayload.
func DecodeProbeSignal(words []uint16) (ProbeSignalPayload, error) {
	if len(words) != probeSignalPayloadWords {
		return ProbeSignalPayload{}, fmt.Errorf("latent: probe_signal payload must be %d words, got %d", probeSignalPayloadWords, len(words))
	}
	sig := ProbeSignalPayload{
		UncertaintyBps: words[0],
		StallBps:       words[1],
		DefectRiskBps:  words[2],
		CtxFillBps:     words[3],
		CallsElapsed:   words[4],
		SampleCount:    uint32(words[5])<<16 | uint32(words[6]),
	}
	if sig.UncertaintyBps > maxBasisPoints || sig.StallBps > maxBasisPoints ||
		sig.DefectRiskBps > maxBasisPoints || sig.CtxFillBps > maxBasisPoints {
		return ProbeSignalPayload{}, errors.New("latent: probe basis points out of range 0..10000")
	}
	return sig, nil
}

// DefaultFSQLevels packs 4 bounded coordinates (8*8*8*5 = 2560 <= 65536) per uint16 token.
var DefaultFSQLevels = []int{8, 8, 8, 5}

func validateFSQLevels(levels []int) ([]int, error) {
	if len(levels) == 0 {
		return nil, errors.New("latent: FSQ levels must be non-empty")
	}
	strides := make([]int, len(levels))
	prod := 1
	for i, L := range levels {
		if L < 2 {
			return nil, fmt.Errorf("latent: FSQ level[%d]=%d must be >= 2", i, L)
		}
		strides[i] = prod
		prod *= L
		if prod > 65536 {
			return nil, fmt.Errorf("latent: FSQ codebook size %d exceeds uint16 max 65536", prod)
		}
	}
	return strides, nil
}

// EncodeFSQ deterministically quantizes vec into uint16 codebook indices using
// Finite Scalar Quantization (tanh-bounded coordinates packed in mixed radix).
// Trailing partial groups are zero-padded.
func EncodeFSQ(vec []float64, levels []int) ([]uint16, error) {
	strides, err := validateFSQLevels(levels)
	if err != nil {
		return nil, err
	}
	if len(vec) == 0 {
		return nil, errors.New("latent: cannot FSQ-encode empty vector")
	}
	g := len(levels)
	numCodes := (len(vec) + g - 1) / g
	codes := make([]uint16, numCodes)
	for c := 0; c < numCodes; c++ {
		idx := 0
		for j, L := range levels {
			var v float64
			if pos := c*g + j; pos < len(vec) {
				v = vec[pos]
			}
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return nil, fmt.Errorf("latent: non-finite value at index %d", c*g+j)
			}
			half := float64(L-1) / 2.0
			q := int(math.Round(math.Tanh(v)*half + half))
			if q < 0 {
				q = 0
			}
			if q >= L {
				q = L - 1
			}
			idx += q * strides[j]
		}
		codes[c] = uint16(idx)
	}
	return codes, nil
}

// DecodeFSQ unpacks FSQ uint16 indices back to normalized bounded coordinates in [-1, 1],
// truncating to origDim when origDim > 0.
func DecodeFSQ(codes []uint16, levels []int, origDim int) ([]float64, error) {
	strides, err := validateFSQLevels(levels)
	if err != nil {
		return nil, err
	}
	total := len(codes) * len(levels)
	if origDim > total {
		return nil, fmt.Errorf("latent: origDim %d exceeds decoded capacity %d", origDim, total)
	}
	outLen := total
	if origDim > 0 {
		outLen = origDim
	}
	out := make([]float64, 0, outLen)
	for _, code := range codes {
		v := int(code)
		for j, L := range levels {
			q := (v / strides[j]) % L
			half := float64(L-1) / 2.0
			val := (float64(q) - half) / half
			out = append(out, val)
			if len(out) == outLen {
				return out, nil
			}
		}
	}
	return out, nil
}
