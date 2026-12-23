package fari

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/WillBeebe/fari/wire/stream"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	maxFragPayload   = stream.MaxTokensV1 - 1 // 4095 payload tokens per signed Fari v1 fragment
	defaultMaxTokens = 1 << 20                // 1 MiB-token logical message limit (matches cogitamus/memread/link)
)

// Role identifies the endpoint's fixed role in a bilateral control session.
type Role uint8

const (
	RoleInitiator Role = 1
	RoleResponder Role = 2
)

// Config configures a Session (and Dial / Answer).
type Config struct {
	Binding            ControlBinding
	Clock              func() time.Time
	Identity           *nex.Identity
	ExpectedPeerAuthor *nex.Public
	Grant              *ControlGrant
	IssuerKey          *nex.Public
	GenerationFence    *GenerationFence
	MaxMessageTokens   int
	BootstrapTimeout   time.Duration
}

func (c Config) now() time.Time {
	if c.Clock != nil {
		return c.Clock().UTC()
	}
	return time.Now().UTC()
}

func (c Config) endpointOptions() []EndpointOption {
	var opts []EndpointOption
	if c.Identity != nil {
		opts = append(opts, WithIdentity(*c.Identity))
	}
	if c.ExpectedPeerAuthor != nil {
		opts = append(opts, WithExpectedPeerAuthor(*c.ExpectedPeerAuthor))
	}
	if c.BootstrapTimeout > 0 {
		opts = append(opts, WithBootstrapTimeout(c.BootstrapTimeout))
	}
	return opts
}

// Stats captures live resource usage and session state counters.
type Stats struct {
	CallsUsed  uint64
	FramesUsed uint64
	BytesUsed  uint64
	TokensUsed uint64
	LastSeq    uint64
	Bound      bool
	Finished   bool
	AckedCount uint64
	RetiredErr error
}

type queryRecord struct {
	callID    string
	scope     string
	retracted bool
	answered  bool
}

type msgRecord struct {
	op     Opcode
	digest string
	acked  bool
}

// Session enforces fail-closed ControlBinding, Limits, generation fencing,
// monotonic anti-replay, explicit signed Ack verification, and multipart framing
// over a signed Fari v1 Transport.
type Session struct {
	transport      Transport
	role           Role
	clock          func() time.Time
	expectedIssuer *nex.Public
	localGrant     *ControlGrant
	fence          *GenerationFence
	maxMsgTokens   int

	opMu      sync.Mutex
	stateMu   sync.RWMutex
	closeOnce sync.Once

	binding            ControlBinding
	allowedScopes      map[string]bool
	lastSeq            uint64
	lastWireID         string
	bound              bool
	bindPending        bool
	bindPendingInbound bool
	finishing          bool
	finished           bool
	retiredErr         error

	callsUsed  uint64
	framesUsed uint64
	bytesUsed  uint64
	tokensUsed uint64
	ackedCount uint64

	openQueries   map[uint64]queryRecord
	openCallIDs   map[string]uint64
	sentMsgs      map[uint64]msgRecord
	recvMsgs      map[uint64]msgRecord
	retractedSeqs map[uint64]bool
	rollbackSeq   uint64
}

// NewSession constructs a new unbound control Session over ep. Call Bind (initiator)
// or AcceptBind (responder) before exchanging application turns.
func NewSession(ep Transport, role Role, cfg Config) (*Session, error) {
	if ep == nil || ep.Stream() == nil {
		return nil, ErrInvalidFrame
	}
	st := ep.Stream()
	if st.Protocol() != stream.ProtocolV1 {
		return nil, ErrWrongProtocol
	}
	aID, bID := st.Authors()
	if expectedLedger := nex.Hash([]string{stream.ProtocolV1, st.CallID(), ProtocolDigest(), aID, bID}); st.Ledger() != expectedLedger {
		return nil, ErrWrongProtocol
	}
	if role != RoleInitiator && role != RoleResponder {
		return nil, ErrInvalidBinding
	}
	now := cfg.now()
	if err := cfg.Binding.ValidateAt(now); err != nil {
		return nil, err
	}
	if cfg.Identity != nil {
		pub, err := cfg.Identity.Public()
		if err != nil || pub.ID() != ep.LocalAuthor().ID() {
			return nil, ErrAuthorMismatch
		}
	}
	if cfg.ExpectedPeerAuthor != nil {
		if cfg.ExpectedPeerAuthor.Validate() != nil || cfg.ExpectedPeerAuthor.ID() != ep.PeerAuthor().ID() {
			return nil, ErrAuthorMismatch
		}
	}
	var issuerCopy *nex.Public
	if cfg.IssuerKey != nil {
		if cfg.IssuerKey.Validate() != nil {
			return nil, ErrInvalidGrant
		}
		cp := *cfg.IssuerKey
		cp.Signing = slices.Clone(cfg.IssuerKey.Signing)
		cp.Encryption = slices.Clone(cfg.IssuerKey.Encryption)
		issuerCopy = &cp
	}
	if cfg.GenerationFence != nil {
		if err := cfg.GenerationFence.Admit(cfg.Binding); err != nil {
			return nil, err
		}
	}
	maxTok := cfg.MaxMessageTokens
	if maxTok <= 0 {
		maxTok = defaultMaxTokens
	}
	clockFn := cfg.Clock
	if clockFn == nil {
		clockFn = func() time.Time { return time.Now().UTC() }
	}
	binding := cfg.Binding.Clone()
	scopes := make(map[string]bool, len(binding.Limits.AllowedScopes))
	for _, sc := range binding.Limits.AllowedScopes {
		scopes[sc] = true
	}
	return &Session{
		transport:      ep,
		role:           role,
		clock:          clockFn,
		expectedIssuer: issuerCopy,
		localGrant:     cfg.Grant.Clone(),
		fence:          cfg.GenerationFence,
		maxMsgTokens:   maxTok,
		binding:        binding,
		allowedScopes:  scopes,
		lastSeq:        binding.Seq,
		openQueries:    make(map[uint64]queryRecord),
		openCallIDs:    make(map[string]uint64),
		sentMsgs:       make(map[uint64]msgRecord),
		recvMsgs:       make(map[uint64]msgRecord),
		retractedSeqs:  make(map[uint64]bool),
	}, nil
}

// Transport returns the underlying signed Fari Transport.
func (s *Session) Transport() Transport { return s.transport }

// Binding returns a snapshot of the session's ControlBinding with current Seq.
func (s *Session) Binding() ControlBinding {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	cp := s.binding.Clone()
	cp.Seq = s.lastSeq
	return cp
}

// Stats returns a consistent snapshot of session counters and state.
func (s *Session) Stats() Stats {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	return Stats{
		CallsUsed:  s.callsUsed,
		FramesUsed: s.framesUsed,
		BytesUsed:  s.bytesUsed,
		TokensUsed: s.tokensUsed,
		LastSeq:    s.lastSeq,
		Bound:      s.bound,
		Finished:   s.finished,
		AckedCount: s.ackedCount,
		RetiredErr: s.retiredErr,
	}
}

// IsAcknowledged reports whether outbound message seq received a verified signed OpAck or OpFinished.
func (s *Session) IsAcknowledged(seq uint64) bool {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	rec, ok := s.sentMsgs[seq]
	return ok && rec.acked
}

// Bind (initiator) sends OpBind (with optional local ControlGrant) and requires
// an explicit signed OpAck from the responder.
func (s *Session) Bind(ctx context.Context) error {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	if s.role != RoleInitiator {
		return ErrInvalidBinding
	}
	sent, err := s.sendLocked(ctx, ControlMessage{
		Op:    OpBind,
		Grant: s.localGrant.Clone(),
	})
	if err != nil {
		return err
	}
	if err := s.waitAckLocked(ctx, sent, OpAck); err != nil {
		s.retire(err)
		return err
	}
	return nil
}

// AcceptBind (responder) receives and verifies the initiator's OpBind and
// sends an explicit signed OpAck.
func (s *Session) AcceptBind(ctx context.Context) error {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	if s.role != RoleResponder {
		return ErrInvalidBinding
	}
	s.stateMu.RLock()
	retired := s.retiredErr
	finished := s.finished
	alreadyBound := s.bound || s.bindPending
	s.stateMu.RUnlock()
	if retired != nil {
		return retired
	}
	if finished {
		return ErrSessionClosed
	}
	if alreadyBound {
		return ErrAlreadyBound
	}
	msg, err := s.receiveLocked(ctx, false)
	if err != nil {
		s.retire(err)
		return err
	}
	if msg.Op != OpBind {
		s.retire(ErrNotBound)
		return ErrNotBound
	}
	digest, err := msg.Digest()
	if err != nil {
		s.retire(err)
		return err
	}
	_, err = s.sendLocked(ctx, ControlMessage{
		Op:        OpAck,
		AckSeq:    msg.Binding.Seq,
		AckDigest: digest,
	})
	if err != nil {
		s.retire(err)
	}
	return err
}

// SendQuery transmits one scoped OpQuery turn and returns the sent ControlMessage.
func (s *Session) SendQuery(ctx context.Context, scope, callID string, payload []byte) (ControlMessage, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	return s.sendLocked(ctx, ControlMessage{
		Op:      OpQuery,
		Scope:   scope,
		CallID:  callID,
		Payload: slices.Clone(payload),
	})
}

// Query executes one complete request-reply-ack round trip: sends OpQuery,
// validates the correlated OpReply, and transmits a signed OpAck for the reply.
func (s *Session) Query(ctx context.Context, scope, callID string, payload []byte) (ControlMessage, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	q, err := s.sendLocked(ctx, ControlMessage{
		Op:      OpQuery,
		Scope:   scope,
		CallID:  callID,
		Payload: slices.Clone(payload),
	})
	if err != nil {
		return ControlMessage{}, err
	}
	reply, err := s.receiveLocked(ctx, false)
	if err != nil {
		derr := disconnectAwareErr(err)
		s.retire(derr)
		return ControlMessage{}, derr
	}
	if reply.Op != OpReply || reply.RefSeq != q.Binding.Seq || reply.CallID != q.CallID || reply.Scope != q.Scope {
		s.retire(ErrUnexpectedReply)
		return ControlMessage{}, ErrUnexpectedReply
	}
	digest, err := reply.Digest()
	if err != nil {
		s.retire(err)
		return ControlMessage{}, err
	}
	if _, err := s.sendLocked(ctx, ControlMessage{
		Op:        OpAck,
		Scope:     reply.Scope,
		CallID:    reply.CallID,
		AckSeq:    reply.Binding.Seq,
		AckDigest: digest,
	}); err != nil {
		s.retire(err)
		return ControlMessage{}, err
	}
	return reply, nil
}

// Reply sends a signed OpReply referencing query.
func (s *Session) Reply(ctx context.Context, query ControlMessage, payload []byte) (ControlMessage, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	return s.sendLocked(ctx, ControlMessage{
		Op:      OpReply,
		Scope:   query.Scope,
		CallID:  query.CallID,
		RefSeq:  query.Binding.Seq,
		Payload: slices.Clone(payload),
	})
}

// ReplyAndWaitAck sends OpReply and verifies an explicit signed OpAck from the peer,
// distinguishing transport disconnect from signed acknowledgement.
func (s *Session) ReplyAndWaitAck(ctx context.Context, query ControlMessage, payload []byte) error {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	reply, err := s.sendLocked(ctx, ControlMessage{
		Op:      OpReply,
		Scope:   query.Scope,
		CallID:  query.CallID,
		RefSeq:  query.Binding.Seq,
		Payload: slices.Clone(payload),
	})
	if err != nil {
		return err
	}
	return s.waitAckLocked(ctx, reply, OpAck)
}

// Ack sends an explicit signed OpAck committing to target's sequence and digest.
func (s *Session) Ack(ctx context.Context, target ControlMessage) (ControlMessage, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	digest, err := target.Digest()
	if err != nil {
		return ControlMessage{}, err
	}
	return s.sendLocked(ctx, ControlMessage{
		Op:        OpAck,
		Scope:     target.Scope,
		CallID:    target.CallID,
		AckSeq:    target.Binding.Seq,
		AckDigest: digest,
	})
}

// WaitAck waits for and verifies an explicit signed OpAck matching target.
func (s *Session) WaitAck(ctx context.Context, target ControlMessage) error {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	return s.waitAckLocked(ctx, target, OpAck)
}

// SendHeartbeat transmits one signed OpHeartbeat without waiting for OpAck.
func (s *Session) SendHeartbeat(ctx context.Context, payload []byte) (ControlMessage, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	return s.sendLocked(ctx, ControlMessage{
		Op:      OpHeartbeat,
		Payload: slices.Clone(payload),
	})
}

// Heartbeat transmits a signed OpHeartbeat and verifies an explicit signed OpAck.
func (s *Session) Heartbeat(ctx context.Context, payload []byte) (ControlMessage, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	hb, err := s.sendLocked(ctx, ControlMessage{
		Op:      OpHeartbeat,
		Payload: slices.Clone(payload),
	})
	if err != nil {
		return ControlMessage{}, err
	}
	if err := s.waitAckLocked(ctx, hb, OpAck); err != nil {
		return ControlMessage{}, err
	}
	return hb, nil
}

// SendRetract transmits a signed OpRetract targeting refSeq without waiting for OpAck.
func (s *Session) SendRetract(ctx context.Context, refSeq uint64, scope, callID string, reason []byte) (ControlMessage, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	return s.sendLocked(ctx, ControlMessage{
		Op:      OpRetract,
		Scope:   scope,
		CallID:  callID,
		RefSeq:  refSeq,
		Payload: slices.Clone(reason),
	})
}

// Retract transmits OpRetract and verifies an explicit signed OpAck.
func (s *Session) Retract(ctx context.Context, refSeq uint64, scope, callID string, reason []byte) (ControlMessage, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	msg, err := s.sendLocked(ctx, ControlMessage{
		Op:      OpRetract,
		Scope:   scope,
		CallID:  callID,
		RefSeq:  refSeq,
		Payload: slices.Clone(reason),
	})
	if err != nil {
		return ControlMessage{}, err
	}
	if err := s.waitAckLocked(ctx, msg, OpAck); err != nil {
		return ControlMessage{}, err
	}
	return msg, nil
}

// SendRollback transmits a signed OpRollback referencing refSeq without resetting monotonic Seq.
func (s *Session) SendRollback(ctx context.Context, refSeq uint64, scope string, reason []byte) (ControlMessage, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	return s.sendLocked(ctx, ControlMessage{
		Op:      OpRollback,
		Scope:   scope,
		RefSeq:  refSeq,
		Payload: slices.Clone(reason),
	})
}

// Rollback transmits OpRollback and verifies an explicit signed OpAck.
func (s *Session) Rollback(ctx context.Context, refSeq uint64, scope string, reason []byte) (ControlMessage, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	msg, err := s.sendLocked(ctx, ControlMessage{
		Op:      OpRollback,
		Scope:   scope,
		RefSeq:  refSeq,
		Payload: slices.Clone(reason),
	})
	if err != nil {
		return ControlMessage{}, err
	}
	if err := s.waitAckLocked(ctx, msg, OpAck); err != nil {
		return ControlMessage{}, err
	}
	return msg, nil
}

// Finish sends OpFinish and requires an explicit signed OpFinished from the peer.
// Transport disconnect or EOF before OpFinished fails closed with ErrAckMissing
// wrapping ErrTransportDisconnected.
func (s *Session) Finish(ctx context.Context) error {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	msg, err := s.sendLocked(ctx, ControlMessage{Op: OpFinish})
	if err != nil {
		return err
	}
	return s.waitAckLocked(ctx, msg, OpFinished)
}

// RespondFinished sends the explicit signed OpFinished acknowledging finishMsg
// and cleanly marks the session finished.
func (s *Session) RespondFinished(ctx context.Context, finishMsg ControlMessage) error {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	if finishMsg.Op != OpFinish {
		return ErrInvalidOpcode
	}
	digest, err := finishMsg.Digest()
	if err != nil {
		return err
	}
	_, err = s.sendLocked(ctx, ControlMessage{
		Op:        OpFinished,
		AckSeq:    finishMsg.Binding.Seq,
		AckDigest: digest,
	})
	return err
}

// Send transmits an arbitrary ControlMessage after running full fail-closed validation.
func (s *Session) Send(ctx context.Context, msg ControlMessage) (ControlMessage, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	return s.sendLocked(ctx, msg)
}

// Receive receives, reassembles, and strictly validates the next peer ControlMessage.
func (s *Session) Receive(ctx context.Context) (ControlMessage, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	return s.receiveLocked(ctx, true)
}

// Close closes the underlying transport and retires any bound generation on GenerationFence.
func (s *Session) Close() error {
	var err error
	s.closeOnce.Do(func() {
		err = s.transport.Close()
		s.stateMu.Lock()
		if (s.bound || s.bindPending) && s.fence != nil {
			s.fence.Retire(s.binding)
		}
		if s.retiredErr == nil && !s.finished {
			s.retiredErr = ErrSessionClosed
		}
		s.stateMu.Unlock()
	})
	return err
}

func (s *Session) retire(err error) {
	if err == nil {
		return
	}
	s.stateMu.Lock()
	if s.retiredErr == nil {
		s.retiredErr = err
	}
	if (s.bound || s.bindPending) && s.fence != nil {
		s.fence.Retire(s.binding)
	}
	s.stateMu.Unlock()
	_ = s.transport.Close()
}

func (s *Session) waitAckLocked(ctx context.Context, target ControlMessage, expectedOp Opcode) error {
	expectedDigest, err := target.Digest()
	if err != nil {
		s.retire(err)
		return err
	}
	msg, err := s.receiveLocked(ctx, false)
	if err != nil {
		ackErr := fmt.Errorf("%w: %w", ErrAckMissing, err)
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
			errors.Is(err, io.ErrClosedPipe) || errors.Is(err, context.DeadlineExceeded) ||
			errors.Is(err, context.Canceled) {
			ackErr = fmt.Errorf("%w: %w: %w", ErrAckMissing, ErrTransportDisconnected, err)
		}
		s.retire(ackErr)
		return ackErr
	}
	if msg.Op != expectedOp {
		s.retire(ErrAckMismatch)
		return fmt.Errorf("%w: got %s, want %s", ErrAckMismatch, msg.Op, expectedOp)
	}
	if msg.AckSeq != target.Binding.Seq || msg.AckDigest != expectedDigest {
		s.retire(ErrAckMismatch)
		return ErrAckMismatch
	}
	return nil
}

func disconnectAwareErr(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.ErrClosedPipe) {
		return fmt.Errorf("%w: %w", ErrTransportDisconnected, err)
	}
	return err
}

func isZeroBinding(b ControlBinding) bool {
	return b.Protocol == "" && b.Principal == "" && b.PeerPrincipal == "" &&
		b.SessionID == "" && b.Generation == 0 && b.Seq == 0 &&
		b.Parent == (ParentRef{}) && b.Expiry.IsZero() &&
		b.Limits.MaxCalls == 0 && b.Limits.MaxFrames == 0 &&
		b.Limits.MaxBytes == 0 && b.Limits.MaxTokens == 0 &&
		len(b.Limits.AllowedScopes) == 0
}

func (s *Session) sendLocked(ctx context.Context, msg ControlMessage) (ControlMessage, error) {
	if err := context.Cause(ctx); err != nil {
		return ControlMessage{}, err
	}
	now := s.clock()
	prepared, wireID, framesUsed, tokensUsed, bytesUsed, err := s.prepareOutbound(msg, now)
	if err != nil {
		if errors.Is(err, ErrBindingExpired) {
			s.retire(err)
		}
		return ControlMessage{}, err
	}
	words, err := EncodeMessage(prepared)
	if err != nil {
		return ControlMessage{}, err
	}
	if len(words) == 0 || len(words) > s.maxMsgTokens {
		return ControlMessage{}, ErrInvalidMessage
	}

	// Pre-check minimum frame/token budget before emitting any fragment onto the stream.
	numChunks := 1
	if len(words) > maxFragPayload {
		numChunks = (len(words) + maxFragPayload - 1) / maxFragPayload
	}
	minWireFrames := uint64(2*numChunks - 1) // each non-final chunk also requires a peer fragNext frame
	minWireTokens := uint64(len(words) + numChunks + (numChunks - 1))
	limits := prepared.Binding.Limits
	if framesUsed+minWireFrames > limits.MaxFrames {
		return ControlMessage{}, ErrFrameLimitExceeded
	}
	if tokensUsed+minWireTokens > limits.MaxTokens {
		return ControlMessage{}, ErrTokenLimitExceeded
	}

	kind := "say"
	replyTo := wireID
	nextWireSeq := s.transport.Stream().Count() + 1
	roleLbl := s.transport.LocalRoleLabel()

	for len(words) > maxFragPayload {
		if isExpired(s.clock(), prepared.Binding.Expiry) {
			s.retire(ErrBindingExpired)
			return ControlMessage{}, ErrBindingExpired
		}
		frag := append([]uint16{fragMore}, words[:maxFragPayload]...)
		estBytes := uint64(canonicalEnvelopeSize(roleLbl, frag, kind, replyTo, nextWireSeq))
		if framesUsed+1 > limits.MaxFrames {
			s.retire(ErrFrameLimitExceeded)
			return ControlMessage{}, ErrFrameLimitExceeded
		}
		if tokensUsed+uint64(len(frag)) > limits.MaxTokens {
			s.retire(ErrTokenLimitExceeded)
			return ControlMessage{}, ErrTokenLimitExceeded
		}
		if bytesUsed+estBytes > limits.MaxBytes {
			s.retire(ErrByteLimitExceeded)
			return ControlMessage{}, ErrByteLimitExceeded
		}

		f, wb, err := s.transport.SendFrame(ctx, kind, frag, replyTo)
		if err != nil {
			s.retire(err)
			return ControlMessage{}, err
		}
		framesUsed++
		tokensUsed += uint64(len(frag))
		bytesUsed += uint64(wb)
		wireID = f.ID
		nextWireSeq = f.Seq + 1

		nf, nwb, err := s.transport.RecvFrame(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			s.retire(err)
			return ControlMessage{}, err
		}
		if isExpired(s.clock(), prepared.Binding.Expiry) {
			s.retire(ErrBindingExpired)
			return ControlMessage{}, ErrBindingExpired
		}
		framesUsed++
		tokensUsed += uint64(len(nf.Tokens))
		bytesUsed += uint64(nwb)
		if framesUsed > limits.MaxFrames {
			s.retire(ErrFrameLimitExceeded)
			return ControlMessage{}, ErrFrameLimitExceeded
		}
		if tokensUsed > limits.MaxTokens {
			s.retire(ErrTokenLimitExceeded)
			return ControlMessage{}, ErrTokenLimitExceeded
		}
		if bytesUsed > limits.MaxBytes {
			s.retire(ErrByteLimitExceeded)
			return ControlMessage{}, ErrByteLimitExceeded
		}
		if nf.Sender != s.transport.PeerAuthor().ID() {
			s.retire(ErrAuthorMismatch)
			return ControlMessage{}, ErrAuthorMismatch
		}
		if nf.Kind != "which" || nf.ReplyTo != f.ID || len(nf.Tokens) != 1 || nf.Tokens[0] != fragNext {
			s.retire(ErrInvalidFrame)
			return ControlMessage{}, ErrInvalidFrame
		}
		words = words[maxFragPayload:]
		kind = "clarify"
		replyTo = nf.ID
		wireID = nf.ID
		nextWireSeq = nf.Seq + 1
	}

	if isExpired(s.clock(), prepared.Binding.Expiry) {
		s.retire(ErrBindingExpired)
		return ControlMessage{}, ErrBindingExpired
	}
	finalFrag := append([]uint16{fragFinal}, words...)
	estBytes := uint64(canonicalEnvelopeSize(roleLbl, finalFrag, kind, replyTo, nextWireSeq))
	if framesUsed+1 > limits.MaxFrames {
		if wireID == s.lastWireIDValue() {
			// Single-frame send refused before touching transport.
			return ControlMessage{}, ErrFrameLimitExceeded
		}
		s.retire(ErrFrameLimitExceeded)
		return ControlMessage{}, ErrFrameLimitExceeded
	}
	if tokensUsed+uint64(len(finalFrag)) > limits.MaxTokens {
		if wireID == s.lastWireIDValue() {
			return ControlMessage{}, ErrTokenLimitExceeded
		}
		s.retire(ErrTokenLimitExceeded)
		return ControlMessage{}, ErrTokenLimitExceeded
	}
	if bytesUsed+estBytes > limits.MaxBytes {
		if wireID == s.lastWireIDValue() {
			return ControlMessage{}, ErrByteLimitExceeded
		}
		s.retire(ErrByteLimitExceeded)
		return ControlMessage{}, ErrByteLimitExceeded
	}

	f, wb, err := s.transport.SendFrame(ctx, kind, finalFrag, replyTo)
	if err != nil {
		s.retire(err)
		return ControlMessage{}, err
	}
	framesUsed++
	tokensUsed += uint64(len(finalFrag))
	bytesUsed += uint64(wb)
	wireID = f.ID

	if err := s.commitOutbound(prepared, wireID, framesUsed, tokensUsed, bytesUsed); err != nil {
		s.retire(err)
		return ControlMessage{}, err
	}
	return prepared, nil
}

func (s *Session) lastWireIDValue() string {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	return s.lastWireID
}

func (s *Session) prepareOutbound(raw ControlMessage, now time.Time) (ControlMessage, string, uint64, uint64, uint64, error) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	if s.retiredErr != nil {
		return ControlMessage{}, "", 0, 0, 0, s.retiredErr
	}
	if s.finished {
		return ControlMessage{}, "", 0, 0, 0, ErrSessionClosed
	}
	if isExpired(now, s.binding.Expiry) {
		return ControlMessage{}, "", 0, 0, 0, ErrBindingExpired
	}
	if !raw.Op.Valid() {
		return ControlMessage{}, "", 0, 0, 0, ErrInvalidOpcode
	}
	if (s.bound || s.bindPending) && raw.Op == OpBind {
		return ControlMessage{}, "", 0, 0, 0, ErrAlreadyBound
	}
	if !s.bound {
		if !s.bindPending {
			if raw.Op != OpBind {
				return ControlMessage{}, "", 0, 0, 0, ErrNotBound
			}
			if s.role != RoleInitiator {
				return ControlMessage{}, "", 0, 0, 0, ErrInvalidBinding
			}
			if s.fence != nil {
				if err := s.fence.Admit(s.binding); err != nil {
					return ControlMessage{}, "", 0, 0, 0, err
				}
			}
		} else if raw.Op != OpAck || !s.bindPendingInbound {
			return ControlMessage{}, "", 0, 0, 0, ErrNotBound
		}
	}
	if s.finishing && raw.Op != OpFinished && raw.Op != OpAck && raw.Op != OpHeartbeat {
		return ControlMessage{}, "", 0, 0, 0, ErrSessionClosed
	}

	msg := raw.Clone()
	expectedSeq := s.lastSeq + 1
	if isZeroBinding(msg.Binding) {
		msg.Binding = s.binding.Clone()
		msg.Binding.Seq = expectedSeq
	} else {
		if err := s.checkOutboundBindingLocked(msg.Binding, expectedSeq, now); err != nil {
			return ControlMessage{}, "", 0, 0, 0, err
		}
		msg.Binding.Expiry = msg.Binding.Expiry.UTC()
	}

	if err := s.checkOpcodeRulesLocked(msg, false); err != nil {
		return ControlMessage{}, "", 0, 0, 0, err
	}
	return msg, s.lastWireID, s.framesUsed, s.tokensUsed, s.bytesUsed, nil
}

func (s *Session) checkOutboundBindingLocked(b ControlBinding, expectedSeq uint64, now time.Time) error {
	if b.Protocol != Protocol {
		return fmt.Errorf("%w: got %q, want %q", ErrWrongProtocol, b.Protocol, Protocol)
	}
	if b.Principal != s.binding.Principal || b.PeerPrincipal != s.binding.PeerPrincipal {
		return ErrPrincipalMismatch
	}
	if b.SessionID != s.binding.SessionID {
		return ErrSessionMismatch
	}
	if b.Generation == 0 {
		return ErrInvalidGeneration
	}
	if b.Generation < s.binding.Generation {
		return ErrStaleGeneration
	}
	if b.Generation > s.binding.Generation {
		return ErrFutureGeneration
	}
	if b.Seq == 0 || b.Seq < expectedSeq {
		if b.Seq > 0 && b.Seq <= s.lastSeq {
			return ErrReplaySeq
		}
		return ErrSequenceOrder
	}
	if b.Seq > expectedSeq {
		return ErrSequenceOrder
	}
	if b.Parent != s.binding.Parent {
		return ErrParentMismatch
	}
	if !b.Expiry.UTC().Equal(s.binding.Expiry.UTC()) {
		return ErrExpiryMismatch
	}
	if isExpired(now, b.Expiry) {
		return ErrBindingExpired
	}
	if !b.Limits.Equal(s.binding.Limits) {
		return ErrLimitsMismatch
	}
	return nil
}

func (s *Session) checkOpcodeRulesLocked(msg ControlMessage, inbound bool) error {
	switch msg.Op {
	case OpBind:
		if msg.Scope != "" && !s.allowedScopes[msg.Scope] {
			return ErrScopeDenied
		}
	case OpQuery:
		if !s.allowedScopes[msg.Scope] {
			return ErrScopeDenied
		}
		if !validTokenIdent(msg.CallID, maxIdentLen) {
			return ErrInvalidMessage
		}
		if _, dup := s.openCallIDs[msg.CallID]; dup {
			return ErrReplaySeq
		}
		if s.callsUsed+1 > s.binding.Limits.MaxCalls {
			return ErrCallLimitExceeded
		}
	case OpReply:
		if !s.allowedScopes[msg.Scope] {
			return ErrScopeDenied
		}
		q, ok := s.openQueries[msg.RefSeq]
		if !ok || q.retracted || q.answered ||
			q.callID != msg.CallID || q.scope != msg.Scope {
			if ok && q.retracted {
				return ErrRetracted
			}
			return ErrUnexpectedReply
		}
	case OpAck:
		if msg.Scope != "" && !s.allowedScopes[msg.Scope] {
			return ErrScopeDenied
		}
		if msg.AckSeq == 0 || msg.AckSeq > s.lastSeq {
			return ErrAckMismatch
		}
		if inbound {
			rec, ok := s.sentMsgs[msg.AckSeq]
			if !ok || rec.acked || rec.digest != msg.AckDigest || (!s.bound && rec.op != OpBind) {
				return ErrAckMismatch
			}
		} else {
			rec, ok := s.recvMsgs[msg.AckSeq]
			if !ok || rec.acked || rec.digest != msg.AckDigest || (!s.bound && rec.op != OpBind) {
				return ErrAckMismatch
			}
		}
	case OpRetract:
		if msg.Scope != "" && !s.allowedScopes[msg.Scope] {
			return ErrScopeDenied
		}
		if msg.RefSeq == 0 || msg.RefSeq > s.lastSeq || s.retractedSeqs[msg.RefSeq] {
			return ErrRetracted
		}
	case OpRollback:
		if msg.Scope != "" && !s.allowedScopes[msg.Scope] {
			return ErrScopeDenied
		}
		if msg.RefSeq > s.lastSeq {
			return ErrSequenceOrder
		}
	case OpFinish:
		if msg.Scope != "" && !s.allowedScopes[msg.Scope] {
			return ErrScopeDenied
		}
		if s.finishing || s.finished {
			return ErrSessionClosed
		}
	case OpFinished:
		if msg.Scope != "" && !s.allowedScopes[msg.Scope] {
			return ErrScopeDenied
		}
		if inbound {
			rec, ok := s.sentMsgs[msg.AckSeq]
			if !ok || rec.op != OpFinish || rec.acked || rec.digest != msg.AckDigest {
				return ErrAckMismatch
			}
		} else {
			rec, ok := s.recvMsgs[msg.AckSeq]
			if !ok || rec.op != OpFinish || rec.acked || rec.digest != msg.AckDigest {
				return ErrAckMismatch
			}
		}
	case OpHeartbeat:
		if msg.Scope != "" && !s.allowedScopes[msg.Scope] {
			return ErrScopeDenied
		}
	default:
		return ErrInvalidOpcode
	}
	return nil
}

func (s *Session) commitOutbound(msg ControlMessage, wireID string, framesUsed, tokensUsed, bytesUsed uint64) error {
	digest, err := msg.Digest()
	if err != nil {
		return err
	}
	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	s.lastSeq = msg.Binding.Seq
	s.binding.Seq = msg.Binding.Seq
	s.lastWireID = wireID
	s.framesUsed = framesUsed
	s.tokensUsed = tokensUsed
	s.bytesUsed = bytesUsed
	s.sentMsgs[msg.Binding.Seq] = msgRecord{op: msg.Op, digest: digest}

	s.applyCommonStateLocked(msg, false)
	return nil
}

func (s *Session) receiveLocked(ctx context.Context, retireOnEOF bool) (ControlMessage, error) {
	if err := context.Cause(ctx); err != nil {
		return ControlMessage{}, err
	}
	s.stateMu.RLock()
	retired := s.retiredErr
	finished := s.finished
	expiry := s.binding.Expiry
	limits := s.binding.Limits
	wireID := s.lastWireID
	framesUsed := s.framesUsed
	tokensUsed := s.tokensUsed
	bytesUsed := s.bytesUsed
	s.stateMu.RUnlock()

	if retired != nil {
		return ControlMessage{}, retired
	}
	if finished {
		return ControlMessage{}, ErrSessionClosed
	}
	if isExpired(s.clock(), expiry) {
		s.retire(ErrBindingExpired)
		return ControlMessage{}, ErrBindingExpired
	}

	var assembled []uint16
	roleLbl := s.transport.LocalRoleLabel()
	peerAuthorID := s.transport.PeerAuthor().ID()
	expectedClarifyReplyTo := ""

	for {
		f, wb, err := s.transport.RecvFrame(ctx)
		if err != nil {
			if len(assembled) > 0 {
				if errors.Is(err, io.EOF) {
					err = io.ErrUnexpectedEOF
				}
				s.retire(err)
				return ControlMessage{}, err
			}
			if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				if retireOnEOF || !errors.Is(err, io.EOF) {
					s.retire(err)
				}
			}
			return ControlMessage{}, err
		}
		if isExpired(s.clock(), expiry) {
			s.retire(ErrBindingExpired)
			return ControlMessage{}, ErrBindingExpired
		}
		framesUsed++
		tokensUsed += uint64(len(f.Tokens))
		bytesUsed += uint64(wb)
		if framesUsed > limits.MaxFrames {
			s.retire(ErrFrameLimitExceeded)
			return ControlMessage{}, ErrFrameLimitExceeded
		}
		if tokensUsed > limits.MaxTokens {
			s.retire(ErrTokenLimitExceeded)
			return ControlMessage{}, ErrTokenLimitExceeded
		}
		if bytesUsed > limits.MaxBytes {
			s.retire(ErrByteLimitExceeded)
			return ControlMessage{}, ErrByteLimitExceeded
		}
		if f.Sender != peerAuthorID {
			s.retire(ErrAuthorMismatch)
			return ControlMessage{}, ErrAuthorMismatch
		}
		if len(assembled) == 0 {
			if f.Kind != "say" || (wireID != "" && f.ReplyTo != wireID) {
				s.retire(ErrInvalidFrame)
				return ControlMessage{}, ErrInvalidFrame
			}
		} else {
			if f.Kind != "clarify" || f.ReplyTo != expectedClarifyReplyTo {
				s.retire(ErrInvalidFrame)
				return ControlMessage{}, ErrInvalidFrame
			}
		}
		wireID = f.ID

		if len(f.Tokens) < 2 || len(f.Tokens)-1 > s.maxMsgTokens-len(assembled) {
			s.retire(ErrInvalidFrame)
			return ControlMessage{}, ErrInvalidFrame
		}
		switch f.Tokens[0] {
		case fragFinal:
			assembled = append(assembled, f.Tokens[1:]...)
			goto decoded
		case fragMore:
			if len(f.Tokens) != stream.MaxTokensV1 || len(assembled)+maxFragPayload >= s.maxMsgTokens {
				s.retire(ErrInvalidFrame)
				return ControlMessage{}, ErrInvalidFrame
			}
			assembled = append(assembled, f.Tokens[1:]...)
			if isExpired(s.clock(), expiry) {
				s.retire(ErrBindingExpired)
				return ControlMessage{}, ErrBindingExpired
			}
			nextSeq := f.Seq + 1
			nextTokens := []uint16{fragNext}
			estBytes := uint64(canonicalEnvelopeSize(roleLbl, nextTokens, "which", f.ID, nextSeq))
			if framesUsed+1 > limits.MaxFrames {
				s.retire(ErrFrameLimitExceeded)
				return ControlMessage{}, ErrFrameLimitExceeded
			}
			if tokensUsed+1 > limits.MaxTokens {
				s.retire(ErrTokenLimitExceeded)
				return ControlMessage{}, ErrTokenLimitExceeded
			}
			if bytesUsed+estBytes > limits.MaxBytes {
				s.retire(ErrByteLimitExceeded)
				return ControlMessage{}, ErrByteLimitExceeded
			}
			nf, nwb, err := s.transport.SendFrame(ctx, "which", nextTokens, f.ID)
			if err != nil {
				s.retire(err)
				return ControlMessage{}, err
			}
			framesUsed++
			tokensUsed++
			bytesUsed += uint64(nwb)
			wireID = nf.ID
			expectedClarifyReplyTo = nf.ID
		default:
			s.retire(ErrInvalidFrame)
			return ControlMessage{}, ErrInvalidFrame
		}
	}

decoded:
	msg, err := DecodeMessage(assembled)
	if err != nil {
		s.retire(err)
		return ControlMessage{}, err
	}
	if err := s.commitInbound(msg, wireID, framesUsed, tokensUsed, bytesUsed, s.clock()); err != nil {
		s.retire(err)
		return ControlMessage{}, err
	}
	return msg, nil
}

func (s *Session) commitInbound(msg ControlMessage, wireID string, framesUsed, tokensUsed, bytesUsed uint64, now time.Time) error {
	digest, err := msg.Digest()
	if err != nil {
		return err
	}

	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	if s.retiredErr != nil {
		return s.retiredErr
	}
	if s.finished {
		return ErrSessionClosed
	}
	if err := s.validateInboundLocked(msg, now); err != nil {
		return err
	}

	s.lastSeq = msg.Binding.Seq
	s.binding.Seq = msg.Binding.Seq
	s.lastWireID = wireID
	s.framesUsed = framesUsed
	s.tokensUsed = tokensUsed
	s.bytesUsed = bytesUsed
	s.recvMsgs[msg.Binding.Seq] = msgRecord{op: msg.Op, digest: digest}

	s.applyCommonStateLocked(msg, true)
	return nil
}

func (s *Session) validateInboundLocked(msg ControlMessage, now time.Time) error {
	if !msg.Op.Valid() {
		return ErrInvalidOpcode
	}
	if msg.Binding.Protocol != Protocol {
		return fmt.Errorf("%w: got %q, want %q", ErrWrongProtocol, msg.Binding.Protocol, Protocol)
	}
	if msg.Binding.Principal != s.binding.PeerPrincipal || msg.Binding.PeerPrincipal != s.binding.Principal {
		if msg.Grant != nil {
			return fmt.Errorf("%w: principal %q != expected peer %q", ErrUnauthorizedForward, msg.Binding.Principal, s.binding.PeerPrincipal)
		}
		return fmt.Errorf("%w: got (%s->%s), want (%s->%s)",
			ErrPrincipalMismatch, msg.Binding.Principal, msg.Binding.PeerPrincipal, s.binding.PeerPrincipal, s.binding.Principal)
	}
	if msg.Binding.SessionID != s.binding.SessionID {
		return ErrSessionMismatch
	}
	if msg.Binding.Generation == 0 {
		return ErrInvalidGeneration
	}
	if msg.Binding.Generation < s.binding.Generation {
		return ErrStaleGeneration
	}
	if msg.Binding.Generation > s.binding.Generation {
		return ErrFutureGeneration
	}
	expectedSeq := s.lastSeq + 1
	if msg.Binding.Seq == 0 {
		return ErrSequenceOrder
	}
	if msg.Binding.Seq <= s.lastSeq {
		return ErrReplaySeq
	}
	if msg.Binding.Seq != expectedSeq {
		return ErrSequenceOrder
	}
	if msg.Binding.Parent != s.binding.Parent {
		return ErrParentMismatch
	}
	if !msg.Binding.Expiry.UTC().Equal(s.binding.Expiry.UTC()) {
		return ErrExpiryMismatch
	}
	if isExpired(now, s.binding.Expiry) || isExpired(now, msg.Binding.Expiry) {
		return ErrBindingExpired
	}
	if !msg.Binding.Limits.Equal(s.binding.Limits) {
		return ErrLimitsMismatch
	}

	if (s.bound || s.bindPending) && msg.Op == OpBind {
		return ErrAlreadyBound
	}
	if !s.bound {
		if !s.bindPending {
			if msg.Op != OpBind {
				return ErrNotBound
			}
			if s.role != RoleResponder {
				return ErrInvalidBinding
			}
		} else if msg.Op != OpAck || s.bindPendingInbound {
			return ErrNotBound
		}
	}
	if s.finishing && msg.Op != OpFinished && msg.Op != OpAck && msg.Op != OpHeartbeat {
		return ErrSessionClosed
	}

	if msg.Op == OpBind {
		if s.expectedIssuer != nil && msg.Grant == nil {
			return fmt.Errorf("%w: missing required control grant", ErrInvalidGrant)
		}
		if msg.Grant != nil && s.expectedIssuer == nil {
			return fmt.Errorf("%w: unexpected grant without pinned issuer", ErrInvalidGrant)
		}
		if msg.Grant != nil {
			if err := msg.Grant.Verify(*s.expectedIssuer, s.transport.PeerAuthor(), s.binding.PeerBinding(), now); err != nil {
				return err
			}
		}
		if s.fence != nil {
			if err := s.fence.Admit(s.binding); err != nil {
				return err
			}
		}
	}

	return s.checkOpcodeRulesLocked(msg, true)
}

func (s *Session) applyCommonStateLocked(msg ControlMessage, inbound bool) {
	switch msg.Op {
	case OpBind:
		s.bindPending = true
		s.bindPendingInbound = inbound
	case OpQuery:
		s.callsUsed++
		s.openQueries[msg.Binding.Seq] = queryRecord{
			callID: msg.CallID,
			scope:  msg.Scope,
		}
		s.openCallIDs[msg.CallID] = msg.Binding.Seq
	case OpReply:
		q := s.openQueries[msg.RefSeq]
		q.answered = true
		s.openQueries[msg.RefSeq] = q
		delete(s.openCallIDs, q.callID)
	case OpAck:
		if inbound {
			rec := s.sentMsgs[msg.AckSeq]
			rec.acked = true
			s.sentMsgs[msg.AckSeq] = rec
			s.ackedCount++
			if rec.op == OpBind {
				s.bindPending = false
				s.bindPendingInbound = false
				s.bound = true
			}
		} else {
			rec := s.recvMsgs[msg.AckSeq]
			rec.acked = true
			s.recvMsgs[msg.AckSeq] = rec
			if rec.op == OpBind {
				s.bindPending = false
				s.bindPendingInbound = false
				s.bound = true
			}
		}
	case OpRetract:
		s.retractedSeqs[msg.RefSeq] = true
		if q, ok := s.openQueries[msg.RefSeq]; ok {
			q.retracted = true
			s.openQueries[msg.RefSeq] = q
			delete(s.openCallIDs, q.callID)
		}
	case OpRollback:
		if msg.RefSeq > s.rollbackSeq {
			s.rollbackSeq = msg.RefSeq
		}
		for seq, q := range s.openQueries {
			if seq > msg.RefSeq {
				q.retracted = true
				s.openQueries[seq] = q
				delete(s.openCallIDs, q.callID)
			}
		}
	case OpFinish:
		s.finishing = true
	case OpFinished:
		if inbound {
			rec := s.sentMsgs[msg.AckSeq]
			rec.acked = true
			s.sentMsgs[msg.AckSeq] = rec
			s.ackedCount++
		} else {
			rec := s.recvMsgs[msg.AckSeq]
			rec.acked = true
			s.recvMsgs[msg.AckSeq] = rec
		}
		s.finishing = true
		s.finished = true
		if s.fence != nil {
			s.fence.Retire(s.binding)
		}
	}
}
