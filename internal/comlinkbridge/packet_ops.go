package comlinkbridge

import (
	"cmp"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge/internal/pktw5"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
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

// An exact keyword longer than any literal cannot match a registry entry.
func bridgeAPrintableASCII(s string) bool {
	return faritext.Exact(s) == s
}

func fariExactASCII(s string) string {
	return faritext.Exact(s)
}

func fariPrefixASCII(s string, maxBytes int) string {
	return faritext.Substring(s[:min(len(s), maxBytes)])
}

func fariVisitASCIIChunks(s string, overlap int, fn func(chunk string) bool) {
	for _, chunk := range faritext.Windows(s, overlap) {
		if fn(faritext.Substring(chunk)) {
			return
		}
	}
}

func fariEncodeSignedInt(v int) uint64 {
	return uint64(int64(v)) ^ (uint64(1) << 63)
}

// IsPacketOp reports whether op is one of the six OpPacket identifiers.
func IsPacketOp(op string) bool {
	if len(op) > 64 || !utf8.ValidString(op) {
		return false
	}
	ok, err := pktw5.TryIsPacketOpValid(op)
	return err == nil && ok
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

func rangeStartsStops(ranges []PacketRange) ([]uint64, []uint64) {
	starts := make([]uint64, len(ranges))
	stops := make([]uint64, len(ranges))
	for i, r := range ranges {
		starts[i] = r.Start
		stops[i] = r.End
	}
	return starts, stops
}

func mapRangeCheckError(errCode int64, badIdx int64, badStart, badStop uint64, rawCount int) error {
	switch errCode {
	case 0:
		return nil
	case 1:
		return fmt.Errorf("%w: range count %d exceeds max %d", ErrInvalidPacketOp, rawCount, MaxPacketRanges)
	case 2:
		return fmt.Errorf("%w: range[%d] invalid [%d,%d)", ErrInvalidPacketOp, badIdx, badStart, badStop)
	default:
		return fmt.Errorf("%w: range[%d] end %d exceeds max %d", ErrInvalidPacketOp, badIdx, badStop, MaxPacketStreamCount)
	}
}

// ValidatePacketRanges validates a range list without mutating it.
func ValidatePacketRanges(ranges []PacketRange) error {
	if len(ranges) > MaxPacketRanges {
		return fmt.Errorf("%w: range count %d exceeds max %d", ErrInvalidPacketOp, len(ranges), MaxPacketRanges)
	}
	starts, stops := rangeStartsStops(ranges)
	chk, err := pktw5.TryValidatePacketRanges(starts, stops, int64(len(ranges)))
	if err != nil {
		return fmt.Errorf("%w: range check: %v", ErrInvalidPacketOp, err)
	}
	return mapRangeCheckError(chk.ErrCode, chk.BadIdx, chk.BadStart, chk.BadStop, len(ranges))
}

// NormalizePacketRanges validates, sorts, and merges overlapping or adjacent [Start, End) ranges.
func NormalizePacketRanges(ranges []PacketRange) ([]PacketRange, error) {
	if len(ranges) > MaxPacketRanges {
		return nil, fmt.Errorf("%w: range count %d exceeds max %d", ErrInvalidPacketOp, len(ranges), MaxPacketRanges)
	}
	if len(ranges) == 0 {
		return nil, nil
	}
	starts, stops := rangeStartsStops(ranges)
	res, err := pktw5.TryNormalizePacketRanges(starts, stops, int64(len(ranges)))
	if err != nil {
		return nil, fmt.Errorf("%w: normalize ranges: %v", ErrInvalidPacketOp, err)
	}
	if err := mapRangeCheckError(res.ErrCode, res.BadIdx, res.BadStart, res.BadStop, len(ranges)); err != nil {
		return nil, err
	}
	out := make([]PacketRange, len(res.Ranges))
	for i, r := range res.Ranges {
		out[i] = PacketRange{Start: r.Start, End: r.Stop}
	}
	return out, nil
}

func validateBitsetSlice(bitCount uint64, bitset []byte) error {
	var lastB byte
	if len(bitset) > 0 {
		lastB = bitset[len(bitset)-1]
	}
	rc, err := pktw5.TryValidateBitsetSliceMeta(bitCount, int64(len(bitset)), lastB)
	if err != nil {
		return fmt.Errorf("%w: bitset validation: %v", ErrInvalidPacketOp, err)
	}
	switch rc {
	case 0:
		return nil
	case 1:
		return fmt.Errorf("%w: bit_count %d exceeds max %d", ErrInvalidPacketOp, bitCount, MaxPacketStreamCount)
	case 2:
		wantBytes := int((bitCount + 7) / 8)
		return fmt.Errorf("%w: expected %d bitset bytes for %d bits, got %d", ErrInvalidPacketOp, wantBytes, bitCount, len(bitset))
	default:
		return fmt.Errorf("%w: non-zero padding bits in final bitset byte", ErrInvalidPacketOp)
	}
}

// EncodeBitsetFromSeqs packs seqs relative to baseSeq into a canonical LSB-first bitset of bitCount bits.
func EncodeBitsetFromSeqs(baseSeq, bitCount uint64, seqs []uint64) ([]byte, error) {
	if bitCount > MaxPacketStreamCount {
		return nil, fmt.Errorf("%w: bit_count %d exceeds max %d", ErrInvalidPacketOp, bitCount, MaxPacketStreamCount)
	}
	if bitCount == 0 {
		chk, err := pktw5.TryValidateEncodeBitsetSeqs(baseSeq, 0, nil)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidPacketOp, err)
		}
		_ = chk
		if len(seqs) > 0 {
			return nil, fmt.Errorf("%w: seqs provided for zero bit_count", ErrInvalidPacketOp)
		}
		return nil, nil
	}
	const seqChunkCap = int(MaxPacketStreamCount)
	for off := 0; off < len(seqs); off += seqChunkCap {
		chunk := seqs[off:min(off+seqChunkCap, len(seqs))]
		chk, err := pktw5.TryValidateEncodeBitsetSeqs(baseSeq, bitCount, chunk)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidPacketOp, err)
		}
		if chk.ErrCode == 3 {
			return nil, fmt.Errorf("%w: seq %d out of window [%d,%d)", ErrInvalidPacketOp, chk.BadSeq, baseSeq, baseSeq+bitCount)
		}
	}
	out := make([]byte, (bitCount+7)/8)
	for _, seq := range seqs {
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
	res, err := pktw5.TryDecodeSeqsFromBitset(baseSeq, bitCount, bitset)
	if err != nil || res.ErrCode != 0 {
		return nil, fmt.Errorf("%w: decode bitset: %v", ErrInvalidPacketOp, cmp.Or(err, fmt.Errorf("code %d", res.ErrCode)))
	}
	var totalLen int
	for _, ch := range res.Chunks {
		totalLen += len(ch.Items)
	}
	if totalLen == 0 {
		return nil, nil
	}
	seqs := make([]uint64, 0, totalLen)
	for _, ch := range res.Chunks {
		seqs = append(seqs, ch.Items...)
	}
	return seqs, nil
}

// BitsetHasSeq reports whether seq is set in bitset over [baseSeq, baseSeq+bitCount).
func BitsetHasSeq(baseSeq, bitCount uint64, bitset []byte, seq uint64) (bool, error) {
	if err := validateBitsetSlice(bitCount, bitset); err != nil {
		return false, err
	}
	res, err := pktw5.TryBitsetHasSeq(baseSeq, bitCount, bitset, seq)
	if err != nil || res.ErrCode != 0 {
		return false, fmt.Errorf("%w: bitset lookup: %v", ErrInvalidPacketOp, cmp.Or(err, fmt.Errorf("code %d", res.ErrCode)))
	}
	return res.Has, nil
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
	res, err := pktw5.TryBitsetMissingRanges(baseSeq, bitCount, bitset)
	if err != nil || res.ErrCode != 0 {
		return nil, fmt.Errorf("%w: bitset missing ranges: %v", ErrInvalidPacketOp, cmp.Or(err, fmt.Errorf("code %d", res.ErrCode)))
	}
	var totalLen int
	for _, ch := range res.Chunks {
		totalLen += len(ch.Items)
	}
	if totalLen == 0 {
		return nil, nil
	}
	out := make([]PacketRange, 0, totalLen)
	for _, ch := range res.Chunks {
		for _, sp := range ch.Items {
			out = append(out, PacketRange{Start: sp.Start, End: sp.Stop})
		}
	}
	return out, nil
}

const pktw5MaxRLERuns = 128*2048 - 2 // pktw5 encode_bitset_rle outer*cur token cap minus 2 header tokens

func bitsetExceedsPktw5RLECapacity(bitset []byte, bitCount uint64) bool {
	if bitCount <= pktw5MaxRLERuns {
		return false
	}
	runs := uint64(1)
	prevBit := bitset[0] & 1
	fullBytes := int(bitCount / 8)
	for i := 0; i < fullBytes; i++ {
		b := bitset[i]
		runs += uint64(bits.OnesCount8(b ^ ((b << 1) | prevBit)))
		if runs > pktw5MaxRLERuns {
			return true
		}
		prevBit = b >> 7
	}
	if rem := int(bitCount % 8); rem > 0 {
		b := bitset[fullBytes]
		mask := byte((1 << rem) - 1)
		runs += uint64(bits.OnesCount8((b ^ ((b << 1) | prevBit)) & mask))
	}
	return runs > pktw5MaxRLERuns
}

// EncodeBitsetRLE encodes a bitCount-bit LSB-first bitset into canonical binary RLE:
// [version|initialBit, uvarint(bitCount), uvarint(run0), uvarint(run1), ...].
func EncodeBitsetRLE(bitset []byte, bitCount uint64) ([]byte, error) {
	if err := validateBitsetSlice(bitCount, bitset); err != nil {
		return nil, err
	}
	if bitsetExceedsPktw5RLECapacity(bitset, bitCount) {
		return encodeBitsetRLEFallback(bitset, bitCount), nil
	}
	res, err := pktw5.TryEncodeBitsetRle(bitset, bitCount)
	if err == nil && res.ErrCode == 0 {
		return res.Data, nil
	}
	if err == nil && res.ErrCode != 8 {
		return nil, fmt.Errorf("%w: encode bitset rle: code %d", ErrInvalidPacketOp, res.ErrCode)
	}
	return encodeBitsetRLEFallback(bitset, bitCount), nil
}

func encodeBitsetRLEFallback(bitset []byte, bitCount uint64) []byte {
	if bitCount == 0 {
		return []byte{packetRLEVersion1, 0}
	}
	firstBit := bitset[0] & 1
	header := byte(packetRLEVersion1) | firstBit
	out := make([]byte, 0, 16)
	out = append(out, header)
	out = binary.AppendUvarint(out, bitCount)

	curBit := firstBit
	runLen := uint64(0)
	var processed uint64
	for _, b := range bitset {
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
	return out
}

// DecodeBitsetRLE decodes canonical RLE bytes back into an LSB-first bitset and bitCount,
// rejecting malformed headers, zero-length runs, truncated inputs, or oversized bit counts.
func DecodeBitsetRLE(rle []byte, maxBits uint64) ([]byte, uint64, error) {
	if len(rle) < 2 || len(rle) > MaxPacketBitsetBytes {
		return nil, 0, fmt.Errorf("%w: invalid RLE length %d", ErrInvalidPacketOp, len(rle))
	}
	effMax := maxBits
	if effMax == 0 || effMax > MaxPacketStreamCount {
		effMax = MaxPacketStreamCount
	}
	res, err := pktw5.TryDecodeBitsetRle(rle, effMax)
	if err != nil {
		return nil, 0, fmt.Errorf("%w: decode RLE: %v", ErrInvalidPacketOp, err)
	}
	switch res.ErrCode {
	case 0:
	case 1:
		return nil, 0, fmt.Errorf("%w: invalid RLE length %d", ErrInvalidPacketOp, len(rle))
	case 2:
		return nil, 0, fmt.Errorf("%w: unsupported RLE header 0x%02x", ErrInvalidPacketOp, rle[0])
	case 3:
		return nil, 0, fmt.Errorf("%w: malformed RLE bit_count", ErrInvalidPacketOp)
	case 4:
		return nil, 0, fmt.Errorf("%w: RLE bit_count %d exceeds max %d", ErrInvalidPacketOp, res.BadDetail, effMax)
	case 5:
		return nil, 0, fmt.Errorf("%w: trailing bytes after empty RLE stream", ErrInvalidPacketOp)
	case 6:
		return nil, 0, fmt.Errorf("%w: invalid RLE run length", ErrInvalidPacketOp)
	case 7:
		return nil, 0, fmt.Errorf("%w: RLE run overflows bit_count %d", ErrInvalidPacketOp, res.BitCount)
	case 9:
		return nil, 0, fmt.Errorf("%w: RLE decoded %d bits, want %d", ErrInvalidPacketOp, res.BadDetail, res.BitCount)
	default:
		return nil, 0, fmt.Errorf("%w: RLE decode error %d", ErrInvalidPacketOp, res.ErrCode)
	}
	if res.BitCount == 0 {
		return nil, 0, nil
	}
	out := make([]byte, (res.BitCount+7)/8)
	for _, ch := range res.SpanChunks {
		for _, sp := range ch.Items {
			setBitRange(out, sp.Start, sp.Stop)
		}
	}
	return out, res.BitCount, nil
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
	if len(h.StreamID) > 512 || len(h.SwarmID) > 512 {
		return fmt.Errorf("%w: invalid stream/swarm id", ErrInvalidPacketOp)
	}
	rc, err := pktw5.TryValidatePacketHaveMeta([]byte(h.StreamID), []byte(h.SwarmID), h.BaseSeq, h.BitCount, int64(len(h.Data)))
	if err != nil {
		return fmt.Errorf("%w: validate PacketHave: %v", ErrInvalidPacketOp, err)
	}
	switch rc {
	case 1:
		return fmt.Errorf("%w: invalid stream/swarm id", ErrInvalidPacketOp)
	case 2:
		return fmt.Errorf("%w: PacketHave exceeds bounds", ErrInvalidPacketOp)
	case 3:
		return fmt.Errorf("%w: base_seq + bit_count overflow", ErrInvalidPacketOp)
	}
	_, err = decodeBitsetForMode(h.Data, h.BitCount, h.Encoding)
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
// TotalWanted returns the total distinct packet count requested across normalized ranges.
func (w PacketWant) TotalWanted() (uint64, error) {
	if len(w.Ranges) > MaxPacketRanges {
		return 0, fmt.Errorf("%w: range count %d exceeds max %d", ErrInvalidPacketOp, len(w.Ranges), MaxPacketRanges)
	}
	starts, stops := rangeStartsStops(w.Ranges)
	res, err := pktw5.TryNormalizePacketRanges(starts, stops, int64(len(w.Ranges)))
	if err != nil {
		return 0, fmt.Errorf("%w: total wanted: %v", ErrInvalidPacketOp, err)
	}
	if err := mapRangeCheckError(res.ErrCode, res.BadIdx, res.BadStart, res.BadStop, len(w.Ranges)); err != nil {
		return 0, err
	}
	return res.TotalWanted, nil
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
	if len(a.StreamID) > 512 || len(a.SwarmID) > 512 {
		return fmt.Errorf("%w: invalid stream/swarm id", ErrInvalidPacketOp)
	}
	if len(a.Error) > MaxPacketSummaryBytes || !validPacketUTF8NoControl(a.Error) {
		return fmt.Errorf("%w: invalid PacketAck error text", ErrInvalidPacketOp)
	}
	rc, err := pktw5.TryValidatePacketAckMeta([]byte(a.StreamID), []byte(a.SwarmID), a.CumulativeAck, a.SelectiveBaseSeq, a.SelectiveBitCount, int64(len(a.SelectiveBitset)), []byte(a.Error))
	if err != nil {
		return fmt.Errorf("%w: validate PacketAck: %v", ErrInvalidPacketOp, err)
	}
	switch rc {
	case 1:
		return fmt.Errorf("%w: invalid stream/swarm id", ErrInvalidPacketOp)
	case 2:
		return fmt.Errorf("%w: PacketAck sequence count exceeds max", ErrInvalidPacketOp)
	case 3:
		return fmt.Errorf("%w: PacketAck bitset size %d exceeds max", ErrInvalidPacketOp, len(a.SelectiveBitset))
	case 4:
		return fmt.Errorf("%w: selective_base_seq + selective_bit_count overflow", ErrInvalidPacketOp)
	case 5:
		return fmt.Errorf("%w: invalid PacketAck error text", ErrInvalidPacketOp)
	}
	if a.SelectiveBitCount > 0 || len(a.SelectiveBitset) > 0 {
		if _, err := decodeBitsetForMode(a.SelectiveBitset, a.SelectiveBitCount, a.SelectiveEncoding); err != nil {
			return err
		}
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
	if len(e.NectereOp) > 64 || !utf8.ValidString(e.NectereOp) || !IsPacketOp(e.NectereOp) {
		return fmt.Errorf("%w: unknown packet op %q", ErrInvalidPacketOp, e.NectereOp)
	}
	if len(e.StreamID) > 512 || len(e.SwarmID) > 512 || len(e.MsgID) > 512 {
		return fmt.Errorf("%w: invalid envelope identifier", ErrInvalidPacketOp)
	}
	var mask uint64
	var childStream, childSwarm string
	var payloadErr error
	if e.Manifest != nil {
		mask |= 1
		childStream, childSwarm = e.Manifest.StreamID, e.Manifest.SwarmID
		if e.NectereOp == OpPacketManifest {
			payloadErr = e.Manifest.Validate()
		}
	}
	if e.Packet != nil {
		mask |= 2
		childStream, childSwarm = e.Packet.StreamID, e.Packet.SwarmID
		if e.NectereOp == OpPacketData {
			payloadErr = e.Packet.Validate()
		}
	}
	if e.Have != nil {
		mask |= 4
		childStream, childSwarm = e.Have.StreamID, e.Have.SwarmID
		if e.NectereOp == OpPacketHave {
			payloadErr = e.Have.Validate()
		}
	}
	if e.Want != nil {
		mask |= 8
		childStream, childSwarm = e.Want.StreamID, e.Want.SwarmID
		if e.NectereOp == OpPacketWant {
			payloadErr = e.Want.Validate()
		}
	}
	if e.Ack != nil {
		mask |= 16
		childStream, childSwarm = e.Ack.StreamID, e.Ack.SwarmID
		if e.NectereOp == OpPacketAck {
			payloadErr = e.Ack.Validate()
		}
	}
	if e.Seal != nil {
		mask |= 32
		childStream, childSwarm = e.Seal.StreamID, e.Seal.SwarmID
		if e.NectereOp == OpPacketSeal {
			payloadErr = e.Seal.Validate()
		}
	}
	if len(childStream) > 512 || len(childSwarm) > 512 {
		return fmt.Errorf("%w: envelope stream/swarm mismatch", ErrInvalidPacketOp)
	}
	res, err := pktw5.TryValidatePacketEnvelopeMeta(pktw5.PacketEnvelopeIn{
		Op:            e.NectereOp,
		StreamId:      []byte(e.StreamID),
		SwarmId:       []byte(e.SwarmID),
		MsgId:         []byte(e.MsgID),
		PresentMask:   mask,
		ChildStreamId: []byte(childStream),
		ChildSwarmId:  []byte(childSwarm),
	})
	if err != nil {
		return fmt.Errorf("%w: validate envelope: %v", ErrInvalidPacketOp, err)
	}
	switch res.ErrCode {
	case 1:
		return fmt.Errorf("%w: unknown packet op %q", ErrInvalidPacketOp, e.NectereOp)
	case 2:
		return fmt.Errorf("%w: invalid envelope identifier", ErrInvalidPacketOp)
	case 3:
		return fmt.Errorf("%w: envelope must contain exactly one payload, got %d", ErrInvalidPacketOp, res.NonNilCount)
	case 4:
		return fmt.Errorf("%w: missing %s payload", ErrInvalidPacketOp, strings.TrimPrefix(e.NectereOp, "packet_"))
	}
	if payloadErr != nil {
		return payloadErr
	}
	if res.ErrCode == 5 {
		return fmt.Errorf("%w: envelope stream/swarm mismatch", ErrInvalidPacketOp)
	}
	return nil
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
