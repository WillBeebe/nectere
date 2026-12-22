package codevents

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// streamChunkTokens stays well below fari.MaxTokensV1 (4096) so each JSON
	// fari/stream/v1 envelope + base64 prefix fits comfortably under Comlink's
	// 64 KiB text-frame limit and Fari's 32 KiB canonical envelope limit.
	streamChunkTokens  = 2048
	streamMaxParts     = (MaxEnvelopeBytes + streamChunkTokens - 1) / streamChunkTokens
	streamMaxPending   = 64
	streamMaxWireBytes = 60 * 1024
	streamPendingTTL   = time.Minute
	streamNonceBytes   = 16
	streamSeenWindow   = 1024
)

// SealStreamFrames wraps a verified codifiable Envelope inside a fresh,
// independently signed fari/stream/v1 conversation (using UTF-8 byte tokens
// 0xfd00..0xfdff) bound to callBinding, a 16-byte random nonce, sender, and
// recipient. Using a fresh per-event nonce keeps delivery resilient to dropped
// or reordered telemetry frames while preserving full fari/stream/v1 verification.
func SealStreamFrames(callBinding string, sender nex.Identity, recipient nex.Public, env Envelope) ([]string, error) {
	if strings.TrimSpace(callBinding) == "" {
		return nil, errors.New("codevents: callBinding is required")
	}
	pub, err := sender.Public()
	if err != nil {
		return nil, err
	}
	if err := recipient.Validate(); err != nil {
		return nil, err
	}
	tokens, err := EncodeFariTokens(env)
	if err != nil {
		return nil, err
	}
	var nonce [streamNonceBytes]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	nonceHex := hex.EncodeToString(nonce[:])
	substream := nex.Hash([]string{StreamWirePrefix, callBinding, nonceHex})
	st, err := fari.NewV1(substream, VocabularyDigest(), pub, recipient)
	if err != nil {
		return nil, err
	}
	total := (len(tokens) + streamChunkTokens - 1) / streamChunkTokens
	if total > streamMaxParts {
		return nil, fmt.Errorf("codevents: event exceeds max stream parts (%d)", streamMaxParts)
	}
	out := make([]string, 0, total)
	var prevID string
	for i := 0; i < total; i++ {
		chunk := tokens[i*streamChunkTokens : min(len(tokens), (i+1)*streamChunkTokens)]
		kind := "part"
		if i == total-1 {
			if total == 1 {
				kind = "say"
			} else {
				kind = "end"
			}
		}
		raw, frame, err := st.SignAs(pub.ID(), sender, kind, chunk, prevID)
		if err != nil {
			return nil, fmt.Errorf("codevents: sign fari/stream/v1 part %d: %w", i, err)
		}
		prevID = frame.ID
		wire := fmt.Sprintf("%s%s.%d.%d.", StreamWirePrefix, nonceHex, i, total) + base64.RawStdEncoding.EncodeToString(raw)
		if len(wire) > streamMaxWireBytes {
			return nil, fmt.Errorf("codevents: encoded stream frame %d exceeds %d bytes", i, streamMaxWireBytes)
		}
		out = append(out, wire)
	}
	return out, nil
}

type pendingStream struct {
	stream  *fari.Stream
	created time.Time
	parts   [][]byte
	total   int
	got     int
	opened  int
}

// StreamReceiver verifies and reassembles inbound `nectere/fari-event/v1\n`
// frames from one pinned remote Comlink peer on a fixed callBinding.
type StreamReceiver struct {
	mu          sync.Mutex
	callBinding string
	peer        nex.Public
	local       nex.Public
	pending     map[string]*pendingStream
	seen        map[string]struct{}
	seenOrder   []string
}

// NewStreamReceiver constructs a receiver bound to (callBinding, peer, local).
func NewStreamReceiver(callBinding string, peer, local nex.Public) (*StreamReceiver, error) {
	if strings.TrimSpace(callBinding) == "" {
		return nil, errors.New("codevents: callBinding is required")
	}
	if err := peer.Validate(); err != nil {
		return nil, err
	}
	if err := local.Validate(); err != nil {
		return nil, err
	}
	return &StreamReceiver{
		callBinding: callBinding,
		peer:        peer,
		local:       local,
		pending:     make(map[string]*pendingStream),
		seen:        make(map[string]struct{}),
	}, nil
}

// Accept parses one wire frame. When all parts of an event arrive and both the
// fari/stream/v1 replica and the inner Envelope verify, it returns (env, true, nil).
func (r *StreamReceiver) Accept(wire string, now time.Time) (Envelope, bool, error) {
	if r == nil || len(wire) > streamMaxWireBytes {
		return Envelope{}, false, errors.New("codevents: invalid wire frame")
	}
	rest, ok := strings.CutPrefix(wire, StreamWirePrefix)
	if !ok {
		return Envelope{}, false, errors.New("codevents: missing event stream prefix")
	}
	fields := strings.SplitN(rest, ".", 4)
	if len(fields) != 4 || len(fields[0]) != 2*streamNonceBytes {
		return Envelope{}, false, errors.New("codevents: malformed event stream header")
	}
	nonceHex := fields[0]
	if _, err := hex.DecodeString(nonceHex); err != nil {
		return Envelope{}, false, errors.New("codevents: invalid event nonce")
	}
	idx, e0 := strconv.Atoi(fields[1])
	total, e1 := strconv.Atoi(fields[2])
	if e0 != nil || e1 != nil || total < 1 || total > streamMaxParts || idx < 0 || idx >= total {
		return Envelope{}, false, errors.New("codevents: invalid event part index")
	}
	raw, err := base64.RawStdEncoding.Strict().DecodeString(fields[3])
	if err != nil {
		return Envelope{}, false, errors.New("codevents: invalid base64 frame")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.seen[nonceHex]; dup {
		return Envelope{}, false, errors.New("codevents: replayed event nonce")
	}
	for k, p := range r.pending {
		if now.Sub(p.created) > streamPendingTTL {
			delete(r.pending, k)
		}
	}
	p := r.pending[nonceHex]
	if p == nil {
		if len(r.pending) >= streamMaxPending {
			return Envelope{}, false, errors.New("codevents: pending event assembly limit reached")
		}
		substream := nex.Hash([]string{StreamWirePrefix, r.callBinding, nonceHex})
		st, err := fari.NewV1(substream, VocabularyDigest(), r.peer, r.local)
		if err != nil {
			return Envelope{}, false, err
		}
		p = &pendingStream{stream: st, created: now, parts: make([][]byte, total), total: total}
		r.pending[nonceHex] = p
	}
	if p.total != total || p.parts[idx] != nil {
		return Envelope{}, false, errors.New("codevents: conflicting or duplicate event part")
	}
	p.parts[idx] = raw
	p.got++

	var lastFrame fari.Frame
	for p.opened < p.total && p.parts[p.opened] != nil {
		fr, err := p.stream.Open(r.peer.ID(), p.parts[p.opened])
		if err != nil {
			delete(r.pending, nonceHex)
			return Envelope{}, false, fmt.Errorf("codevents: verify fari/stream/v1 frame: %w", err)
		}
		p.parts[p.opened] = nil
		p.opened++
		lastFrame = fr
	}
	if p.opened < p.total {
		return Envelope{}, false, nil
	}
	delete(r.pending, nonceHex)
	if len(r.seenOrder) >= streamSeenWindow {
		evict := r.seenOrder[0]
		r.seenOrder = r.seenOrder[1:]
		delete(r.seen, evict)
	}
	r.seen[nonceHex] = struct{}{}
	r.seenOrder = append(r.seenOrder, nonceHex)

	env, err := DecodeFariTokens(lastFrame.Tokens)
	if err != nil {
		return Envelope{}, false, err
	}
	return env, true, nil
}
