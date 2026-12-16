package comlinkbridge

import (
	"cmp"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strings"
)

const (
	// Wire ops for Comlink Nexum Packet multipath mesh (striped across K=4 data lanes).
	OpPacketManifest = "packet_manifest"
	OpPacketData     = "packet_data"
	OpPacketHave     = "packet_have"
	OpPacketWant     = "packet_want"
	OpPacketAck      = "packet_ack"
	OpPacketSeal     = "packet_seal"

	// MaxPacketRanges caps ranges in a single OpPacketWant frame.
	MaxPacketRanges = 4096
	// MaxPacketBitsetBytes caps raw or RLE bitset payloads to prevent OOM allocations.
	MaxPacketBitsetBytes = 1 << 20 // 1 MiB
	// MaxPacketWireFrameBytes bounds JSON wire envelopes before unmarshaling.
	MaxPacketWireFrameBytes = 128 << 10 // 128 KiB (supports 64 KiB bulk + base64/header)

	packetRLEVersionMask = 0xfe
	packetRLEVersion1    = 0x02
)

var (
	ErrInvalidPacketOp = errors.New("comlinkbridge: invalid packet wire operation")
)

// AllPacketOps returns all 6 Comlink Nexum Packet wire op identifiers.
func AllPacketOps() []string {
	return []string{
		OpPacketManifest,
		OpPacketData,
		OpPacketHave,
		OpPacketWant,
		OpPacketAck,
		OpPacketSeal,
	}
}

// IsPacketOp reports whether op is one of the 6 OpPacket* wire ops.
const (
	fariMaxTextBytes        = 2048
	fariNonMatchingSentinel = "__non_matching__"
)

func fariIsPrintableASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

func fariSanitizeASCII(s string, repl byte) string {
	if fariIsPrintableASCII(s) {
		return s
	}
	buf := []byte(s)
	for i, b := range buf {
		if b < 0x20 || b > 0x7e {
			buf[i] = repl
		}
	}
	return string(buf)
}

func fariExactASCII(s string) string {
	if len(s) > fariMaxTextBytes || !fariIsPrintableASCII(s) {
		return fariNonMatchingSentinel
	}
	return s
}

func fariPrefixASCII(s string, maxBytes int) string {
	if len(s) > maxBytes {
		s = s[:maxBytes]
	}
	return fariSanitizeASCII(s, '?')
}

func fariVisitASCIIChunks(s string, overlap int, fn func(chunk string) bool) {
	if len(s) <= fariMaxTextBytes {
		fn(fariSanitizeASCII(s, '|'))
		return
	}
	if overlap <= 0 || overlap >= fariMaxTextBytes {
		overlap = 64
	}
	for start := 0; ; {
		end := start + fariMaxTextBytes
		if end > len(s) {
			end = len(s)
		}
		if fn(fariSanitizeASCII(s[start:end], '|')) || end == len(s) {
			return
		}
		start = end - overlap
	}
}

func fariEncodeSignedInt(v int) uint64 {
	return uint64(int64(v)) ^ (uint64(1) << 63)
}

func IsPacketOp(op string) bool {
	res, err := DecidePacketOp(DecidePacketOpInput{Op: fariExactASCII(op)})
	return err == nil && res == "yes"
}

// PacketBitsetEncoding selects the wire encoding for bitset payloads.
type PacketBitsetEncoding string

const (
	BitsetEncodingBitset PacketBitsetEncoding = "bitset"
	BitsetEncodingRLE    PacketBitsetEncoding = "rle"
	BitsetEncodingAuto   PacketBitsetEncoding = "auto"
)

// PacketRange represents a half-open packet sequence interval [Start, End).
type PacketRange struct {
	Start uint64 `json:"start"`
	End   uint64 `json:"end"`
}

// Count returns the number of sequence numbers in r.
func (r PacketRange) Count() uint64 {
	if r.End <= r.Start {
		return 0
	}
	return r.End - r.Start
}

// Contains reports whether seq falls inside [Start, End).
func (r PacketRange) Contains(seq uint64) bool {
	return seq >= r.Start && seq < r.End
}

// ValidatePacketRanges validates a range list without mutating it.
func ValidatePacketRanges(ranges []PacketRange) error {
	if len(ranges) > MaxPacketRanges {
		return fmt.Errorf("%w: range count %d exceeds max %d", ErrInvalidPacketOp, len(ranges), MaxPacketRanges)
	}
	for i, r := range ranges {
		if r.Start >= r.End {
			return fmt.Errorf("%w: range[%d] invalid [%d,%d)", ErrInvalidPacketOp, i, r.Start, r.End)
		}
		if r.End > MaxPacketStreamCount {
			return fmt.Errorf("%w: range[%d] end %d exceeds max %d", ErrInvalidPacketOp, i, r.End, MaxPacketStreamCount)
		}
	}
	return nil
}

// NormalizePacketRanges validates, sorts, and merges overlapping or adjacent [Start, End) ranges.
func NormalizePacketRanges(ranges []PacketRange) ([]PacketRange, error) {
	if err := ValidatePacketRanges(ranges); err != nil {
		return nil, err
	}
	if len(ranges) == 0 {
		return nil, nil
	}
	sorted := slices.Clone(ranges)
	slices.SortFunc(sorted, func(a, b PacketRange) int {
		if c := cmp.Compare(a.Start, b.Start); c != 0 {
			return c
		}
		return cmp.Compare(a.End, b.End)
	})
	merged := make([]PacketRange, 0, len(sorted))
	cur := sorted[0]
	for _, r := range sorted[1:] {
		if r.Start <= cur.End {
			if r.End > cur.End {
				cur.End = r.End
			}
		} else {
			merged = append(merged, cur)
			cur = r
		}
	}
	merged = append(merged, cur)
	return merged, nil
}

func validateBitsetSlice(bitCount uint64, bitset []byte) error {
	if bitCount > MaxPacketStreamCount {
		return fmt.Errorf("%w: bit_count %d exceeds max %d", ErrInvalidPacketOp, bitCount, MaxPacketStreamCount)
	}
	wantBytes := int((bitCount + 7) / 8)
	if len(bitset) != wantBytes {
		return fmt.Errorf("%w: expected %d bitset bytes for %d bits, got %d", ErrInvalidPacketOp, wantBytes, bitCount, len(bitset))
	}
	if rem := bitCount % 8; rem != 0 && wantBytes > 0 {
		unusedMask := byte(0xFF << rem)
		if bitset[wantBytes-1]&unusedMask != 0 {
			return fmt.Errorf("%w: non-zero padding bits in final bitset byte", ErrInvalidPacketOp)
		}
	}
	return nil
}

// EncodeBitsetFromSeqs packs seqs relative to baseSeq into a canonical LSB-first bitset of bitCount bits.
func EncodeBitsetFromSeqs(baseSeq, bitCount uint64, seqs []uint64) ([]byte, error) {
	if bitCount > MaxPacketStreamCount {
		return nil, fmt.Errorf("%w: bit_count %d exceeds max %d", ErrInvalidPacketOp, bitCount, MaxPacketStreamCount)
	}
	if bitCount == 0 {
		if len(seqs) > 0 {
			return nil, fmt.Errorf("%w: seqs provided for zero bit_count", ErrInvalidPacketOp)
		}
		return nil, nil
	}
	out := make([]byte, (bitCount+7)/8)
	for _, seq := range seqs {
		if seq < baseSeq || seq-baseSeq >= bitCount {
			return nil, fmt.Errorf("%w: seq %d out of window [%d,%d)", ErrInvalidPacketOp, seq, baseSeq, baseSeq+bitCount)
		}
		off := seq - baseSeq
		out[off/8] |= 1 << (off % 8)
	}
	return out, nil
}

// DecodeSeqsFromBitset extracts all set sequence numbers [baseSeq, baseSeq+bitCount) in ascending order.
func DecodeSeqsFromBitset(baseSeq, bitCount uint64, bitset []byte) ([]uint64, error) {
	if err := validateBitsetSlice(bitCount, bitset); err != nil {
		return nil, err
	}
	if bitCount == 0 {
		return nil, nil
	}
	var seqs []uint64
	for byteIdx, b := range bitset {
		for b != 0 {
			bit := bits.TrailingZeros8(b)
			seqs = append(seqs, baseSeq+uint64(byteIdx)*8+uint64(bit))
			b &= b - 1
		}
	}
	return seqs, nil
}

// BitsetHasSeq reports whether seq is set in bitset over [baseSeq, baseSeq+bitCount).
func BitsetHasSeq(baseSeq, bitCount uint64, bitset []byte, seq uint64) (bool, error) {
	if err := validateBitsetSlice(bitCount, bitset); err != nil {
		return false, err
	}
	if seq < baseSeq || seq-baseSeq >= bitCount {
		return false, nil
	}
	off := seq - baseSeq
	return bitset[off/8]&(1<<(off%8)) != 0, nil
}

// BitsetMissingRanges returns sorted, coalesced half-open [Start, End) intervals for all
// unset (0) bits in [baseSeq, baseSeq+bitCount).
func BitsetMissingRanges(baseSeq, bitCount uint64, bitset []byte) ([]PacketRange, error) {
	if err := validateBitsetSlice(bitCount, bitset); err != nil {
		return nil, err
	}
	if bitCount == 0 {
		return nil, nil
	}
	var out []PacketRange
	inGap := false
	gapStart := uint64(0)
	fullBytes := int(bitCount / 8)
	for byteIdx := 0; byteIdx < len(bitset); byteIdx++ {
		b := bitset[byteIdx]
		limit := 8
		if byteIdx == fullBytes {
			limit = int(bitCount % 8)
		}
		if limit == 8 && b == 0xff {
			if inGap {
				out = append(out, PacketRange{Start: baseSeq + gapStart, End: baseSeq + uint64(byteIdx)*8})
				inGap = false
			}
			continue
		}
		if limit == 8 && b == 0x00 {
			if !inGap {
				gapStart = uint64(byteIdx) * 8
				inGap = true
			}
			continue
		}
		baseOff := uint64(byteIdx) * 8
		for bit := 0; bit < limit; bit++ {
			present := b&(1<<bit) != 0
			off := baseOff + uint64(bit)
			if !present {
				if !inGap {
					gapStart = off
					inGap = true
				}
			} else if inGap {
				out = append(out, PacketRange{Start: baseSeq + gapStart, End: baseSeq + off})
				inGap = false
			}
		}
	}
	if inGap {
		out = append(out, PacketRange{Start: baseSeq + gapStart, End: baseSeq + bitCount})
	}
	return out, nil
}

// EncodeBitsetRLE encodes a bitCount-bit LSB-first bitset into canonical binary RLE:
// [version|initialBit, uvarint(bitCount), uvarint(run0), uvarint(run1), ...].
func EncodeBitsetRLE(bitset []byte, bitCount uint64) ([]byte, error) {
	if err := validateBitsetSlice(bitCount, bitset); err != nil {
		return nil, err
	}
	if bitCount == 0 {
		return []byte{packetRLEVersion1, 0}, nil
	}
	firstBit := bitset[0] & 1
	header := byte(packetRLEVersion1) | firstBit
	out := make([]byte, 0, 16)
	out = append(out, header)
	out = binary.AppendUvarint(out, bitCount)

	curBit := firstBit
	runLen := uint64(0)
	var processed uint64
	for byteIdx, b := range bitset {
		rem := int(bitCount - processed)
		if rem <= 0 {
			break
		}
		bitsInByte := min(8, rem)
		if bitsInByte == 8 && ((curBit == 1 && b == 0xff) || (curBit == 0 && b == 0x00)) {
			runLen += 8
			processed += 8
			continue
		}
		_ = byteIdx
		for bit := 0; bit < bitsInByte; bit++ {
			v := (b >> bit) & 1
			if v == curBit {
				runLen++
			} else {
				out = binary.AppendUvarint(out, runLen)
				curBit = v
				runLen = 1
			}
		}
		processed += uint64(bitsInByte)
	}
	if runLen > 0 {
		out = binary.AppendUvarint(out, runLen)
	}
	return out, nil
}

// DecodeBitsetRLE decodes canonical RLE bytes back into an LSB-first bitset and bitCount,
// rejecting malformed headers, zero-length runs, truncated inputs, or oversized bit counts.
func DecodeBitsetRLE(rle []byte, maxBits uint64) ([]byte, uint64, error) {
	if len(rle) < 2 || len(rle) > MaxPacketBitsetBytes {
		return nil, 0, fmt.Errorf("%w: invalid RLE length %d", ErrInvalidPacketOp, len(rle))
	}
	if maxBits == 0 || maxBits > MaxPacketStreamCount {
		maxBits = MaxPacketStreamCount
	}
	hdr := rle[0]
	if hdr&packetRLEVersionMask != packetRLEVersion1 {
		return nil, 0, fmt.Errorf("%w: unsupported RLE header 0x%02x", ErrInvalidPacketOp, hdr)
	}
	curBit := hdr & 1
	pos := 1
	bitCount, n := binary.Uvarint(rle[pos:])
	if n <= 0 {
		return nil, 0, fmt.Errorf("%w: malformed RLE bit_count", ErrInvalidPacketOp)
	}
	pos += n
	if bitCount > maxBits {
		return nil, 0, fmt.Errorf("%w: RLE bit_count %d exceeds max %d", ErrInvalidPacketOp, bitCount, maxBits)
	}
	if bitCount == 0 {
		if pos != len(rle) {
			return nil, 0, fmt.Errorf("%w: trailing bytes after empty RLE stream", ErrInvalidPacketOp)
		}
		return nil, 0, nil
	}
	out := make([]byte, (bitCount+7)/8)
	var offset uint64
	for pos < len(rle) {
		runLen, rn := binary.Uvarint(rle[pos:])
		if rn <= 0 || runLen == 0 {
			return nil, 0, fmt.Errorf("%w: invalid RLE run length", ErrInvalidPacketOp)
		}
		pos += rn
		if runLen > bitCount-offset {
			return nil, 0, fmt.Errorf("%w: RLE run overflows bit_count %d", ErrInvalidPacketOp, bitCount)
		}
		if curBit == 1 {
			setBitRange(out, offset, offset+runLen)
		}
		offset += runLen
		curBit ^= 1
	}
	if offset != bitCount {
		return nil, 0, fmt.Errorf("%w: RLE decoded %d bits, want %d", ErrInvalidPacketOp, offset, bitCount)
	}
	return out, bitCount, nil
}

func setBitRange(dst []byte, start, end uint64) {
	if end <= start {
		return
	}
	startByte := start / 8
	startBit := start % 8
	endByte := (end - 1) / 8
	endBit := (end - 1) % 8
	if startByte == endByte {
		mask := byte(((uint(1) << (endBit - startBit + 1)) - 1) << startBit)
		dst[startByte] |= mask
		return
	}
	dst[startByte] |= byte(0xff << startBit)
	for b := startByte + 1; b < endByte; b++ {
		dst[b] = 0xff
	}
	dst[endByte] |= byte((uint(1) << (endBit + 1)) - 1)
}

func encodeBitsetForMode(bitset []byte, bitCount uint64, mode PacketBitsetEncoding) (PacketBitsetEncoding, []byte, error) {
	if err := validateBitsetSlice(bitCount, bitset); err != nil {
		return "", nil, err
	}
	switch mode {
	case "", BitsetEncodingBitset:
		return BitsetEncodingBitset, slices.Clone(bitset), nil
	case BitsetEncodingRLE:
		rle, err := EncodeBitsetRLE(bitset, bitCount)
		if err != nil {
			return "", nil, err
		}
		return BitsetEncodingRLE, rle, nil
	case BitsetEncodingAuto:
		rle, err := EncodeBitsetRLE(bitset, bitCount)
		if err != nil {
			return "", nil, err
		}
		if len(rle) < len(bitset) {
			return BitsetEncodingRLE, rle, nil
		}
		return BitsetEncodingBitset, slices.Clone(bitset), nil
	default:
		return "", nil, fmt.Errorf("%w: unsupported bitset encoding %q", ErrInvalidPacketOp, mode)
	}
}

func decodeBitsetForMode(data []byte, bitCount uint64, mode PacketBitsetEncoding) ([]byte, error) {
	switch mode {
	case "", BitsetEncodingBitset:
		if err := validateBitsetSlice(bitCount, data); err != nil {
			return nil, err
		}
		return slices.Clone(data), nil
	case BitsetEncodingRLE:
		raw, decodedBits, err := DecodeBitsetRLE(data, MaxPacketStreamCount)
		if err != nil {
			return nil, err
		}
		if decodedBits != bitCount {
			return nil, fmt.Errorf("%w: RLE bit_count %d != declared %d", ErrInvalidPacketOp, decodedBits, bitCount)
		}
		return raw, nil
	default:
		return nil, fmt.Errorf("%w: unsupported bitset encoding %q", ErrInvalidPacketOp, mode)
	}
}

// PacketHave advertises available packet sequences over OpPacketHave using either
// raw bitset or compact RLE encoding.
type PacketHave struct {
	StreamID string               `json:"stream_id"`
	SwarmID  string               `json:"swarm_id,omitempty"`
	BaseSeq  uint64               `json:"base_seq,omitempty"`
	BitCount uint64               `json:"bit_count"`
	Encoding PacketBitsetEncoding `json:"encoding"`
	Data     []byte               `json:"data,omitempty"`
}

// NewPacketHaveBitset constructs an OpPacketHave payload using raw bitset encoding.
func NewPacketHaveBitset(streamID, swarmID string, baseSeq, bitCount uint64, present []uint64) (PacketHave, error) {
	return newPacketHave(streamID, swarmID, baseSeq, bitCount, present, BitsetEncodingBitset)
}

// NewPacketHaveRLE constructs an OpPacketHave payload using RLE bitset compression.
func NewPacketHaveRLE(streamID, swarmID string, baseSeq, bitCount uint64, present []uint64) (PacketHave, error) {
	return newPacketHave(streamID, swarmID, baseSeq, bitCount, present, BitsetEncodingRLE)
}

// NewPacketHaveAuto constructs an OpPacketHave payload choosing the smaller of RLE vs raw bitset.
func NewPacketHaveAuto(streamID, swarmID string, baseSeq, bitCount uint64, present []uint64) (PacketHave, error) {
	return newPacketHave(streamID, swarmID, baseSeq, bitCount, present, BitsetEncodingAuto)
}

func newPacketHave(streamID, swarmID string, baseSeq, bitCount uint64, present []uint64, mode PacketBitsetEncoding) (PacketHave, error) {
	raw, err := EncodeBitsetFromSeqs(baseSeq, bitCount, present)
	if err != nil {
		return PacketHave{}, err
	}
	return newPacketHaveFromBitset(streamID, swarmID, baseSeq, bitCount, raw, mode)
}

func newPacketHaveFromBitset(streamID, swarmID string, baseSeq, bitCount uint64, bitset []byte, mode PacketBitsetEncoding) (PacketHave, error) {
	if !validPacketToken(streamID, false) || !validPacketToken(swarmID, true) {
		return PacketHave{}, fmt.Errorf("%w: invalid stream/swarm id", ErrInvalidPacketOp)
	}
	enc, data, err := encodeBitsetForMode(bitset, bitCount, mode)
	if err != nil {
		return PacketHave{}, err
	}
	h := PacketHave{
		StreamID: streamID,
		SwarmID:  swarmID,
		BaseSeq:  baseSeq,
		BitCount: bitCount,
		Encoding: enc,
		Data:     data,
	}
	if err := h.Validate(); err != nil {
		return PacketHave{}, err
	}
	return h, nil
}

// Validate verifies structural bounds and decodability of h.
func (h PacketHave) Validate() error {
	if !validPacketToken(h.StreamID, false) || !validPacketToken(h.SwarmID, true) {
		return fmt.Errorf("%w: invalid stream/swarm id", ErrInvalidPacketOp)
	}
	if h.BitCount > MaxPacketStreamCount || len(h.Data) > MaxPacketBitsetBytes {
		return fmt.Errorf("%w: PacketHave exceeds bounds", ErrInvalidPacketOp)
	}
	if h.BaseSeq > math.MaxUint64-h.BitCount {
		return fmt.Errorf("%w: base_seq + bit_count overflow", ErrInvalidPacketOp)
	}
	_, err := decodeBitsetForMode(h.Data, h.BitCount, h.Encoding)
	return err
}

// ToBitset decodes h into canonical LSB-first bitset bytes and bit count.
func (h PacketHave) ToBitset() ([]byte, uint64, error) {
	if err := h.Validate(); err != nil {
		return nil, 0, err
	}
	raw, err := decodeBitsetForMode(h.Data, h.BitCount, h.Encoding)
	if err != nil {
		return nil, 0, err
	}
	return raw, h.BitCount, nil
}

// DecodeSeqs returns the sorted list of available sequence numbers advertised by h.
func (h PacketHave) DecodeSeqs() ([]uint64, error) {
	raw, count, err := h.ToBitset()
	if err != nil {
		return nil, err
	}
	return DecodeSeqsFromBitset(h.BaseSeq, count, raw)
}

// HasSeq reports whether h advertises possession of seq.
func (h PacketHave) HasSeq(seq uint64) (bool, error) {
	raw, count, err := h.ToBitset()
	if err != nil {
		return false, err
	}
	return BitsetHasSeq(h.BaseSeq, count, raw, seq)
}

// PacketWant requests missing packet ranges over OpPacketWant.
type PacketWant struct {
	StreamID        string        `json:"stream_id"`
	SwarmID         string        `json:"swarm_id,omitempty"`
	Ranges          []PacketRange `json:"ranges"`
	MaxPackets      uint64        `json:"max_packets,omitempty"`
	TimestampUnixMs int64         `json:"timestamp_unix_ms,omitempty"`
}

// NewPacketWant builds a normalized, validated OpPacketWant frame payload.
func NewPacketWant(streamID, swarmID string, ranges []PacketRange, maxPackets uint64, tsUnixMs int64) (PacketWant, error) {
	if !validPacketToken(streamID, false) || !validPacketToken(swarmID, true) {
		return PacketWant{}, fmt.Errorf("%w: invalid stream/swarm id", ErrInvalidPacketOp)
	}
	norm, err := NormalizePacketRanges(ranges)
	if err != nil {
		return PacketWant{}, err
	}
	if len(norm) == 0 {
		return PacketWant{}, fmt.Errorf("%w: PacketWant requires at least one range", ErrInvalidPacketOp)
	}
	w := PacketWant{
		StreamID:        streamID,
		SwarmID:         swarmID,
		Ranges:          norm,
		MaxPackets:      maxPackets,
		TimestampUnixMs: tsUnixMs,
	}
	if err := w.Validate(); err != nil {
		return PacketWant{}, err
	}
	return w, nil
}

// Validate checks structural and bound invariants on w.
func (w PacketWant) Validate() error {
	if !validPacketToken(w.StreamID, false) || !validPacketToken(w.SwarmID, true) {
		return fmt.Errorf("%w: invalid stream/swarm id", ErrInvalidPacketOp)
	}
	if len(w.Ranges) == 0 {
		return fmt.Errorf("%w: PacketWant requires at least one range", ErrInvalidPacketOp)
	}
	if err := ValidatePacketRanges(w.Ranges); err != nil {
		return err
	}
	return nil
}

// TotalWanted returns the total distinct packet count requested across normalized ranges.
func (w PacketWant) TotalWanted() (uint64, error) {
	norm, err := NormalizePacketRanges(w.Ranges)
	if err != nil {
		return 0, err
	}
	var sum uint64
	for _, r := range norm {
		sum += r.Count()
	}
	return sum, nil
}

// Contains reports whether seq falls inside any range in w.
func (w PacketWant) Contains(seq uint64) bool {
	for _, r := range w.Ranges {
		if r.Contains(seq) {
			return true
		}
	}
	return false
}

// PacketAck carries cumulative ACK, selective ACK bitset (raw or RLE), and echo timestamp
// over OpPacketAck for multipath pacing, RTT estimation, and selective retransmit.
type PacketAck struct {
	StreamID          string               `json:"stream_id"`
	SwarmID           string               `json:"swarm_id,omitempty"`
	CumulativeAck     uint64               `json:"cumulative_ack"`
	SelectiveBaseSeq  uint64               `json:"selective_base_seq,omitempty"`
	SelectiveBitCount uint64               `json:"selective_bit_count,omitempty"`
	SelectiveEncoding PacketBitsetEncoding `json:"selective_encoding,omitempty"`
	SelectiveBitset   []byte               `json:"selective_bitset,omitempty"`
	EchoTimestampMs   int64                `json:"echo_timestamp_ms,omitempty"`
	AckedAtUnixMs     int64                `json:"acked_at_unix_ms,omitempty"`
	Complete          bool                 `json:"complete,omitempty"`
	Error             string               `json:"error,omitempty"`
}

// NewPacketAckFromBitset constructs a validated PacketAck with cumulative ACK + selective bitset.
func NewPacketAckFromBitset(
	streamID, swarmID string,
	cumulativeAck, selectiveBase, selectiveBitCount uint64,
	selectiveBitset []byte,
	echoTimestampMs, ackedAtUnixMs int64,
	encoding PacketBitsetEncoding,
	complete bool,
) (PacketAck, error) {
	if !validPacketToken(streamID, false) || !validPacketToken(swarmID, true) {
		return PacketAck{}, fmt.Errorf("%w: invalid stream/swarm id", ErrInvalidPacketOp)
	}
	if encoding == "" {
		encoding = BitsetEncodingBitset
	}
	var encoded []byte
	var encMode PacketBitsetEncoding
	if selectiveBitCount > 0 || len(selectiveBitset) > 0 {
		var err error
		encMode, encoded, err = encodeBitsetForMode(selectiveBitset, selectiveBitCount, encoding)
		if err != nil {
			return PacketAck{}, err
		}
	} else {
		encMode = encoding
	}
	ack := PacketAck{
		StreamID:          streamID,
		SwarmID:           swarmID,
		CumulativeAck:     cumulativeAck,
		SelectiveBaseSeq:  selectiveBase,
		SelectiveBitCount: selectiveBitCount,
		SelectiveEncoding: encMode,
		SelectiveBitset:   encoded,
		EchoTimestampMs:   echoTimestampMs,
		AckedAtUnixMs:     ackedAtUnixMs,
		Complete:          complete,
	}
	if err := ack.Validate(); err != nil {
		return PacketAck{}, err
	}
	return ack, nil
}

// NewPacketAckFromSeqs computes CumulativeAck (contiguous [0, CumulativeAck)) and the
// selective ACK bitset over [CumulativeAck, total) from receivedSeqs.
func NewPacketAckFromSeqs(
	streamID, swarmID string,
	total uint64,
	receivedSeqs []uint64,
	echoTimestampMs, ackedAtUnixMs int64,
	encoding PacketBitsetEncoding,
) (PacketAck, error) {
	if total > MaxPacketStreamCount {
		return PacketAck{}, fmt.Errorf("%w: total %d exceeds max %d", ErrInvalidPacketOp, total, MaxPacketStreamCount)
	}
	if total == 0 {
		return NewPacketAckFromBitset(streamID, swarmID, 0, 0, 0, nil, echoTimestampMs, ackedAtUnixMs, encoding, true)
	}
	seen := make([]bool, total)
	for _, seq := range receivedSeqs {
		if seq >= total {
			return PacketAck{}, fmt.Errorf("%w: seq %d >= total %d", ErrInvalidPacketOp, seq, total)
		}
		seen[seq] = true
	}
	var cum uint64
	for cum < total && seen[cum] {
		cum++
	}
	if cum == total {
		return NewPacketAckFromBitset(streamID, swarmID, cum, cum, 0, nil, echoTimestampMs, ackedAtUnixMs, encoding, true)
	}
	selCount := total - cum
	var selSeqs []uint64
	for seq := cum; seq < total; seq++ {
		if seen[seq] {
			selSeqs = append(selSeqs, seq)
		}
	}
	selRaw, err := EncodeBitsetFromSeqs(cum, selCount, selSeqs)
	if err != nil {
		return PacketAck{}, err
	}
	return NewPacketAckFromBitset(streamID, swarmID, cum, cum, selCount, selRaw, echoTimestampMs, ackedAtUnixMs, encoding, false)
}

// Validate checks bounds and selective bitset decodability on a.
func (a PacketAck) Validate() error {
	if !validPacketToken(a.StreamID, false) || !validPacketToken(a.SwarmID, true) {
		return fmt.Errorf("%w: invalid stream/swarm id", ErrInvalidPacketOp)
	}
	if a.CumulativeAck > MaxPacketStreamCount || a.SelectiveBitCount > MaxPacketStreamCount {
		return fmt.Errorf("%w: PacketAck sequence count exceeds max", ErrInvalidPacketOp)
	}
	if len(a.SelectiveBitset) > MaxPacketBitsetBytes {
		return fmt.Errorf("%w: PacketAck bitset size %d exceeds max", ErrInvalidPacketOp, len(a.SelectiveBitset))
	}
	if a.SelectiveBaseSeq > math.MaxUint64-a.SelectiveBitCount {
		return fmt.Errorf("%w: selective_base_seq + selective_bit_count overflow", ErrInvalidPacketOp)
	}
	if a.SelectiveBitCount > 0 || len(a.SelectiveBitset) > 0 {
		if _, err := decodeBitsetForMode(a.SelectiveBitset, a.SelectiveBitCount, a.SelectiveEncoding); err != nil {
			return err
		}
	}
	if len(a.Error) > MaxPacketSummaryBytes || !validPacketUTF8NoControl(a.Error) {
		return fmt.Errorf("%w: invalid PacketAck error text", ErrInvalidPacketOp)
	}
	return nil
}

// IsAcked reports whether seq is acknowledged either cumulatively (< CumulativeAck)
// or selectively inside SelectiveBitset.
func (a PacketAck) IsAcked(seq uint64) (bool, error) {
	if err := a.Validate(); err != nil {
		return false, err
	}
	if seq < a.CumulativeAck {
		return true, nil
	}
	if a.SelectiveBitCount == 0 {
		return false, nil
	}
	raw, err := decodeBitsetForMode(a.SelectiveBitset, a.SelectiveBitCount, a.SelectiveEncoding)
	if err != nil {
		return false, err
	}
	return BitsetHasSeq(a.SelectiveBaseSeq, a.SelectiveBitCount, raw, seq)
}

// SelectiveSeqs returns the sorted selective ACK sequences above CumulativeAck.
func (a PacketAck) SelectiveSeqs() ([]uint64, error) {
	if err := a.Validate(); err != nil {
		return nil, err
	}
	if a.SelectiveBitCount == 0 {
		return nil, nil
	}
	raw, err := decodeBitsetForMode(a.SelectiveBitset, a.SelectiveBitCount, a.SelectiveEncoding)
	if err != nil {
		return nil, err
	}
	return DecodeSeqsFromBitset(a.SelectiveBaseSeq, a.SelectiveBitCount, raw)
}

// PacketWireEnvelope wraps one of the 6 OpPacket* wire ops for Comlink JSON framing.
type PacketWireEnvelope struct {
	NectereOp    string            `json:"nectere_op"`
	ProtoVersion int               `json:"nectere_proto,omitempty"`
	MsgID        string            `json:"msg_id,omitempty"`
	SwarmID      string            `json:"swarm_id,omitempty"`
	StreamID     string            `json:"stream_id"`
	SentAtUnixMs int64             `json:"sent_at_unix_ms,omitempty"`
	Manifest     *PacketManifest   `json:"manifest,omitempty"`
	Packet       *SignedPacket     `json:"packet,omitempty"`
	Have         *PacketHave       `json:"have,omitempty"`
	Want         *PacketWant       `json:"want,omitempty"`
	Ack          *PacketAck        `json:"ack,omitempty"`
	Seal         *PacketStreamSeal `json:"seal,omitempty"`
}

func NewPacketManifestEnvelope(msgID string, sentAtUnixMs int64, m PacketManifest) PacketWireEnvelope {
	cp := m.Clone()
	return PacketWireEnvelope{
		NectereOp:    OpPacketManifest,
		ProtoVersion: ComlinkProtoV3,
		MsgID:        msgID,
		SwarmID:      cp.SwarmID,
		StreamID:     cp.StreamID,
		SentAtUnixMs: sentAtUnixMs,
		Manifest:     &cp,
	}
}

func NewPacketDataEnvelope(msgID string, sentAtUnixMs int64, pkt SignedPacket) PacketWireEnvelope {
	cp := pkt.Clone()
	return PacketWireEnvelope{
		NectereOp:    OpPacketData,
		ProtoVersion: ComlinkProtoV3,
		MsgID:        msgID,
		SwarmID:      cp.SwarmID,
		StreamID:     cp.StreamID,
		SentAtUnixMs: sentAtUnixMs,
		Packet:       &cp,
	}
}

func NewPacketHaveEnvelope(msgID string, sentAtUnixMs int64, have PacketHave) PacketWireEnvelope {
	cp := have
	cp.Data = slices.Clone(have.Data)
	return PacketWireEnvelope{
		NectereOp:    OpPacketHave,
		ProtoVersion: ComlinkProtoV3,
		MsgID:        msgID,
		SwarmID:      cp.SwarmID,
		StreamID:     cp.StreamID,
		SentAtUnixMs: sentAtUnixMs,
		Have:         &cp,
	}
}

func NewPacketWantEnvelope(msgID string, sentAtUnixMs int64, want PacketWant) PacketWireEnvelope {
	cp := want
	cp.Ranges = slices.Clone(want.Ranges)
	return PacketWireEnvelope{
		NectereOp:    OpPacketWant,
		ProtoVersion: ComlinkProtoV3,
		MsgID:        msgID,
		SwarmID:      cp.SwarmID,
		StreamID:     cp.StreamID,
		SentAtUnixMs: sentAtUnixMs,
		Want:         &cp,
	}
}

func NewPacketAckEnvelope(msgID string, sentAtUnixMs int64, ack PacketAck) PacketWireEnvelope {
	cp := ack
	cp.SelectiveBitset = slices.Clone(ack.SelectiveBitset)
	return PacketWireEnvelope{
		NectereOp:    OpPacketAck,
		ProtoVersion: ComlinkProtoV3,
		MsgID:        msgID,
		SwarmID:      cp.SwarmID,
		StreamID:     cp.StreamID,
		SentAtUnixMs: sentAtUnixMs,
		Ack:          &cp,
	}
}

func NewPacketSealEnvelope(msgID string, sentAtUnixMs int64, seal PacketStreamSeal) PacketWireEnvelope {
	cp := seal.Clone()
	return PacketWireEnvelope{
		NectereOp:    OpPacketSeal,
		ProtoVersion: ComlinkProtoV3,
		MsgID:        msgID,
		SwarmID:      cp.SwarmID,
		StreamID:     cp.StreamID,
		SentAtUnixMs: sentAtUnixMs,
		Seal:         &cp,
	}
}

// Validate checks that e carries a single matching OpPacket* payload and valid bounds.
func (e PacketWireEnvelope) Validate() error {
	if !IsPacketOp(e.NectereOp) {
		return fmt.Errorf("%w: unknown packet op %q", ErrInvalidPacketOp, e.NectereOp)
	}
	if !validPacketToken(e.StreamID, false) || !validPacketToken(e.SwarmID, true) || !validPacketToken(e.MsgID, true) {
		return fmt.Errorf("%w: invalid envelope identifier", ErrInvalidPacketOp)
	}
	nonNil := 0
	for _, present := range []bool{e.Manifest != nil, e.Packet != nil, e.Have != nil, e.Want != nil, e.Ack != nil, e.Seal != nil} {
		if present {
			nonNil++
		}
	}
	if nonNil != 1 {
		return fmt.Errorf("%w: envelope must contain exactly one payload, got %d", ErrInvalidPacketOp, nonNil)
	}
	checkStreamSwarm := func(streamID, swarmID string) error {
		if streamID != e.StreamID || swarmID != e.SwarmID {
			return fmt.Errorf("%w: envelope stream/swarm mismatch", ErrInvalidPacketOp)
		}
		return nil
	}
	switch e.NectereOp {
	case OpPacketManifest:
		if e.Manifest == nil {
			return fmt.Errorf("%w: missing manifest payload", ErrInvalidPacketOp)
		}
		if err := e.Manifest.Validate(); err != nil {
			return err
		}
		return checkStreamSwarm(e.Manifest.StreamID, e.Manifest.SwarmID)
	case OpPacketData:
		if e.Packet == nil {
			return fmt.Errorf("%w: missing packet payload", ErrInvalidPacketOp)
		}
		if err := e.Packet.Validate(); err != nil {
			return err
		}
		return checkStreamSwarm(e.Packet.StreamID, e.Packet.SwarmID)
	case OpPacketHave:
		if e.Have == nil {
			return fmt.Errorf("%w: missing have payload", ErrInvalidPacketOp)
		}
		if err := e.Have.Validate(); err != nil {
			return err
		}
		return checkStreamSwarm(e.Have.StreamID, e.Have.SwarmID)
	case OpPacketWant:
		if e.Want == nil {
			return fmt.Errorf("%w: missing want payload", ErrInvalidPacketOp)
		}
		if err := e.Want.Validate(); err != nil {
			return err
		}
		return checkStreamSwarm(e.Want.StreamID, e.Want.SwarmID)
	case OpPacketAck:
		if e.Ack == nil {
			return fmt.Errorf("%w: missing ack payload", ErrInvalidPacketOp)
		}
		if err := e.Ack.Validate(); err != nil {
			return err
		}
		return checkStreamSwarm(e.Ack.StreamID, e.Ack.SwarmID)
	case OpPacketSeal:
		if e.Seal == nil {
			return fmt.Errorf("%w: missing seal payload", ErrInvalidPacketOp)
		}
		if err := e.Seal.Validate(); err != nil {
			return err
		}
		return checkStreamSwarm(e.Seal.StreamID, e.Seal.SwarmID)
	default:
		return fmt.Errorf("%w: unsupported op %q", ErrInvalidPacketOp, e.NectereOp)
	}
}

// MarshalPacketEnvelope validates and serializes e within MaxPacketWireFrameBytes.
func MarshalPacketEnvelope(e PacketWireEnvelope) ([]byte, error) {
	if err := e.Validate(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(e)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal envelope: %v", ErrInvalidPacketOp, err)
	}
	if len(raw) > MaxPacketWireFrameBytes {
		return nil, fmt.Errorf("%w: frame %d bytes exceeds %d", ErrPacketTooLarge, len(raw), MaxPacketWireFrameBytes)
	}
	return raw, nil
}

// UnmarshalPacketEnvelope bounds raw before JSON decoding and validates the resulting envelope.
func UnmarshalPacketEnvelope(raw []byte) (PacketWireEnvelope, error) {
	trimmed := strings.TrimSpace(string(raw))
	if len(trimmed) == 0 || len(raw) > MaxPacketWireFrameBytes {
		return PacketWireEnvelope{}, fmt.Errorf("%w: invalid envelope byte size %d", ErrInvalidPacketOp, len(raw))
	}
	var env PacketWireEnvelope
	if err := json.Unmarshal([]byte(trimmed), &env); err != nil {
		return PacketWireEnvelope{}, fmt.Errorf("%w: decode envelope: %v", ErrInvalidPacketOp, err)
	}
	if err := env.Validate(); err != nil {
		return PacketWireEnvelope{}, err
	}
	return env, nil
}
