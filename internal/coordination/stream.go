// Package coordination spells one Nectere operation in a signed Fari v1 stream.
// Pin the call and both identities independently of the packet. As with Fari,
// the transport provides confidentiality and the caller enforces authorization,
// operation idempotency and replay policy.
package coordination

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	Protocol = "nectere/fari-coordination/v1"
	Prefix   = Protocol + "\n"

	MaxPayloadBytes = 2 * fari.MaxStreamTokensV1
	maxFrames       = (fari.MaxStreamTokensV1 + fari.MaxTokensV1 - 1) / fari.MaxTokensV1
	saltBytes       = 16
	proofBytes      = saltBytes + ed25519.SignatureSize
	nonceBytes      = 16
	headerBytes     = len(Prefix) + 4 + nonceBytes
	MaxPacketBytes  = headerBytes + MaxPayloadBytes + maxFrames*proofBytes
)

var errPacket = errors.New("coordination: malformed packet")

// IsPacket identifies the protocol prefix. Open authenticates the packet.
func IsPacket(packet []byte) bool { return bytes.HasPrefix(packet, []byte(Prefix)) }

// Each message gets its own ledger, even if two concurrent sends carry the
// same operation. The nonce is bound by every Fari signature in that ledger.
func replica(callID string, sender, recipient nex.Public, nonce []byte) (*fari.Stream, error) {
	if !utf8.ValidString(callID) || strings.TrimSpace(callID) == "" {
		return nil, errors.New("coordination: missing call binding")
	}
	substream := nex.Hash([]string{Protocol, callID, hex.EncodeToString(nonce)})
	return fari.NewV1(substream, vocabulary, sender, recipient)
}

// Seal signs one compact, ordered JSON operation and returns a binary packet.
func Seal(callID string, sender nex.Identity, recipient nex.Public, payload []byte) ([]byte, error) {
	packet, _, err := SealWithReceipt(callID, sender, recipient, payload)
	return packet, err
}

// SealWithReceipt also returns the final say or assembled end frame.
func SealWithReceipt(callID string, sender nex.Identity, recipient nex.Public, payload []byte) ([]byte, fari.Frame, error) {
	pub, err := sender.Public()
	if err != nil {
		return nil, fari.Frame{}, err
	}
	var nonce [nonceBytes]byte
	rand.Read(nonce[:])
	stream, err := replica(callID, pub, recipient, nonce[:])
	if err != nil {
		return nil, fari.Frame{}, err
	}
	tokens, err := Encode(payload)
	if err != nil {
		return nil, fari.Frame{}, err
	}
	return sign(stream, sender, nonce[:], tokens)
}

// The binary spelling omits every envelope field determined by the grammar.
// Prefix | token count (u32 BE) | nonce | tokens (u16 BE) | one salt + signature per
// turn. Each turn uses all available symbols except possibly the last.
func sign(stream *fari.Stream, sender nex.Identity, nonce []byte, tokens []uint16) ([]byte, fari.Frame, error) {
	out := make([]byte, 0, packetSize(len(tokens)))
	out = append(out, Prefix...)
	out = binary.BigEndian.AppendUint32(out, uint32(len(tokens)))
	out = append(out, nonce...)
	for _, t := range tokens {
		out = binary.BigEndian.AppendUint16(out, t)
	}
	var last fari.Frame
	for len(tokens) != 0 {
		kind, n := nextTurn(last, len(tokens))
		raw, frame, err := stream.SignAs("", sender, kind, tokens[:n], last.ID)
		if err != nil {
			return nil, fari.Frame{}, fmt.Errorf("coordination: signing %s: %w", kind, err)
		}
		var proof struct {
			Salt string `json:"salt"`
			Sig  []byte `json:"sig"`
		}
		if json.Unmarshal(raw, &proof) != nil || len(proof.Salt) != 2*saltBytes || len(proof.Sig) != ed25519.SignatureSize {
			return nil, fari.Frame{}, errPacket
		}
		out, err = hex.AppendDecode(out, []byte(proof.Salt))
		if err != nil {
			return nil, fari.Frame{}, errPacket
		}
		out = append(out, proof.Sig...)
		last, tokens = frame, tokens[n:]
	}
	return out, last, nil
}

func nextTurn(last fari.Frame, remaining int) (string, int) {
	switch {
	case remaining > fari.MaxTokensV1:
		return "part", fari.MaxTokensV1
	case last.Seq == 0:
		return "say", remaining
	default:
		return "end", remaining
	}
}

func packetSize(n int) int {
	return headerBytes + 2*n + ((n+fari.MaxTokensV1-1)/fari.MaxTokensV1)*proofBytes
}

// Open verifies the whole stream before releasing a single payload byte.
func Open(callID string, sender, recipient nex.Public, packet []byte) ([]byte, error) {
	payload, _, err := OpenWithReceipt(callID, sender, recipient, packet)
	return payload, err
}

// envelope follows Fari's canonical v1 field order exactly. All derived fields,
// including the previous part ID, are covered by Stream.Open's verification.
type envelope struct {
	From    string   `json:"from"`
	Tokens  []uint16 `json:"tokens"`
	Kind    string   `json:"kind"`
	ReplyTo string   `json:"reply_to,omitempty"`
	Salt    string   `json:"salt"`
	Seq     int      `json:"seq"`
	Sig     []byte   `json:"sig"`
}

// OpenWithReceipt also returns the verified say or assembled end frame.
func OpenWithReceipt(callID string, sender, recipient nex.Public, packet []byte) ([]byte, fari.Frame, error) {
	if len(packet) < headerBytes || len(packet) > MaxPacketBytes || !IsPacket(packet) {
		return nil, fari.Frame{}, errPacket
	}
	count := binary.BigEndian.Uint32(packet[len(Prefix):])
	if count == 0 || count > fari.MaxStreamTokensV1 || packetSize(int(count)) != len(packet) {
		return nil, fari.Frame{}, errPacket
	}
	stream, err := replica(callID, sender, recipient, packet[headerBytes-nonceBytes:headerBytes])
	if err != nil {
		return nil, fari.Frame{}, err
	}
	body := packet[headerBytes : headerBytes+2*int(count)]
	proofs := packet[headerBytes+len(body):]
	author := sender.ID()
	var last fari.Frame
	var chunk [fari.MaxTokensV1]uint16
	for len(body) != 0 {
		kind, n := nextTurn(last, len(body)/2)
		for i := range n {
			chunk[i] = binary.BigEndian.Uint16(body[2*i:])
		}
		raw, err := json.Marshal(envelope{
			From: "a", Tokens: chunk[:n], Kind: kind, ReplyTo: last.ID, Seq: last.Seq + 1,
			Salt: hex.EncodeToString(proofs[:saltBytes]), Sig: proofs[saltBytes:proofBytes],
		})
		if err != nil {
			return nil, fari.Frame{}, err
		}
		last, err = stream.Open(author, raw)
		if err != nil {
			return nil, fari.Frame{}, fmt.Errorf("coordination: verifying %s: %w", kind, err)
		}
		body, proofs = body[2*n:], proofs[proofBytes:]
	}
	payload, err := Decode(last.Tokens)
	if err != nil {
		return nil, fari.Frame{}, err
	}
	return payload, last, nil
}
