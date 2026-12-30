//go:build !google3

package comlinkbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/comlink/delivery"
	"github.com/WillBeebe/comlink/endpoint"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/adapter"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/session"
)

const inprocAgreementWirePrefix = "comlink-agreement-v"

// InProcCarrier implements Carrier and DirectAgreementCarrier directly atop
// github.com/WillBeebe/comlink/endpoint and github.com/WillBeebe/nexum/v3/session
// without spawning an MCP stdio handset subprocess.
//
// Isolated behind //go:build !google3 so google3 builds never pull in
// comlink/endpoint or github.com/modelcontextprotocol/go-sdk.
type InProcCarrier struct {
	ctx            context.Context
	cancel         context.CancelFunc
	cfg            Config
	profilePath    string
	rootsPath      string
	endpoint       string
	caCert         string
	defaultMaxCall int
	auth           endpoint.TransportAuth
	local          *endpoint.LocalConfig

	ring           *EventRing
	onTerminal     func(Event)
	onBackpressure func(BackpressureSignal)
	bpDebounce     time.Duration
	disableBPFrame bool
	bpCh           chan BackpressureSignal

	regMu        sync.Mutex
	mu           sync.Mutex
	phone        *endpoint.Phone
	hcfg         endpoint.Config
	sess         *session.Session
	releaseLease func()
	dataHandlers map[string]*inprocHandlerSlot
	specsMu      sync.Mutex
	specs        map[string]nex.ProtocolSpecV3

	eventMu  sync.Mutex
	eventSeq uint64

	closed     atomic.Bool
	closeOnce  sync.Once
	done       chan struct{}
	selfNumber atomic.Value // string populated by Register()
}

type inprocHandlerSlot struct {
	fn atomic.Pointer[DataChannelHandler]
}

func (s *inprocHandlerSlot) handle(call string, sender nex.Public, payload []byte) (string, error) {
	if h := s.fn.Load(); h != nil && *h != nil {
		return (*h)(call, sender, payload)
	}
	return "", nil
}

var (
	_ Carrier                = (*InProcCarrier)(nil)
	_ DirectAgreementCarrier = (*InProcCarrier)(nil)
)

func isNilInProcCarrier(c Carrier) bool {
	ic, ok := c.(*InProcCarrier)
	return ok && ic == nil
}

// ConnectInProcess constructs an in-process Comlink handset carrier validated
// against cfg and opts. Call Register to acquire the profile lease, enroll or
// load the local profile, connect the handset, and open its agreement session.
func ConnectInProcess(parent context.Context, cfg Config, opts ClientOptions) (Carrier, error) {
	stateDir := strings.TrimSpace(cfg.StateDir)
	if !filepath.IsAbs(stateDir) {
		return nil, errors.New("comlinkbridge: absolute state directory required")
	}
	localPath := strings.TrimSpace(cfg.LocalConfig)
	if localPath != "" && !filepath.IsAbs(localPath) {
		return nil, errors.New("comlinkbridge: absolute local pairing config required")
	}
	clientCert := strings.TrimSpace(cfg.ClientCert)
	clientKey := strings.TrimSpace(cfg.ClientKey)
	if clientCert != "" && clientKey == "" {
		return nil, errors.New("comlinkbridge: ClientCert requires ClientKey to be set")
	}
	if clientKey != "" && clientCert == "" {
		return nil, errors.New("comlinkbridge: ClientKey requires ClientCert to be set")
	}
	if opts.Events != nil && cap(opts.Events) < 1 {
		return nil, errors.New("comlinkbridge: Events channel must be buffered when supplied")
	}
	auth := endpoint.TransportAuth{
		ClientCert:     clientCert,
		ClientKey:      clientKey,
		AuthHeaderCmd:  strings.TrimSpace(cfg.AuthHeaderCmd),
		AuthHeaderFile: strings.TrimSpace(cfg.AuthHeaderFile),
	}
	if err := auth.Validate(); err != nil {
		return nil, mapHandsetError(endpoint.NewError(endpoint.CodeInvalidConfig, false, 0, "config", "", err))
	}
	local, err := endpoint.LoadLocalConfig(localPath)
	if err != nil {
		return nil, mapHandsetError(endpoint.NewError(endpoint.CodeInvalidConfig, false, 0, "config", "", err))
	}
	maxCalls := cfg.MaxCalls
	if maxCalls <= 0 {
		maxCalls = DefaultMaxCalls
	}
	if maxCalls > MaxAllowedCalls {
		maxCalls = MaxAllowedCalls
	}
	addr := strings.TrimSpace(cfg.Endpoint)
	if addr == "" {
		addr = DefaultEndpoint
	}
	ringCap := opts.RingCap
	if ringCap <= 0 {
		ringCap = EventRingCapFromEnv()
	}
	bpDebounce := opts.BackpressureDebounce
	if bpDebounce <= 0 {
		bpDebounce = DefaultBackpressureDebounce
	}
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	c := &InProcCarrier{
		ctx:            ctx,
		cancel:         cancel,
		cfg:            cfg,
		profilePath:    filepath.Join(stateDir, "handset.json"),
		rootsPath:      filepath.Join(stateDir, "roots.json"),
		endpoint:       addr,
		caCert:         strings.TrimSpace(cfg.CACert),
		defaultMaxCall: maxCalls,
		auth:           auth,
		local:          local,
		ring:           NewEventRing(ringCap),
		onTerminal:     opts.OnTerminal,
		onBackpressure: opts.OnBackpressure,
		bpDebounce:     bpDebounce,
		disableBPFrame: opts.DisableBPFrame,
		bpCh:           make(chan BackpressureSignal, 64),
		done:           make(chan struct{}),
	}
	go runBackpressureLoop(c.ctx, c.done, c.ring, c.bpCh, c.bpDebounce, c.disableBPFrame, c.onBackpressure, c.SayFrame)
	if opts.Events != nil {
		go runEventChanPump(c.ctx, c.ring, opts.Events)
	}
	go func() {
		select {
		case <-ctx.Done():
			c.Close()
		case <-c.done:
		}
	}()
	return c, nil
}

func mapHandsetError(err error) error {
	if err == nil {
		return nil
	}
	var existing *HandsetError
	if errors.As(err, &existing) && existing != nil {
		return existing
	}
	var he *endpoint.HandsetError
	if !errors.As(err, &he) || he == nil {
		return err
	}
	code := strings.ToLower(strings.TrimSpace(string(he.Code)))
	if code == "" {
		return err
	}
	msg := sanitizeStatusText(he.Message)
	if msg == "" {
		msg = SanitizeStatusError(he)
	}
	return &HandsetError{
		Code:       code,
		Message:    msg,
		Retryable:  he.Retryable,
		HTTPStatus: he.HTTPStatus,
		Phase:      sanitizeStatusText(he.Phase),
		err:        he,
	}
}

func wrapInProcOutcome(env delivery.Envelope, err error, expectCall string) (delivery.Envelope, error) {
	if env.Call == "" {
		env.Call = expectCall
	}
	if env.Reason != "" {
		env.Reason = boundDeliveryReason(env.Reason)
	}
	if err != nil {
		if env.Outcome == "" || env.Outcome == OutcomeSwitchAccepted {
			env.Outcome = delivery.From(err).Outcome
			if env.Outcome == OutcomeSwitchAccepted {
				env.Outcome = OutcomeUnknown
			}
		}
		if env.Reason == "" {
			env.Reason = delivery.BoundReason(err)
		}
		return env, &DeliveryError{Envelope: env, Err: err}
	}
	if env.Outcome == "" {
		env.Outcome = OutcomeSwitchAccepted
	}
	if env.Outcome != OutcomeSwitchAccepted {
		e := fmt.Errorf("comlinkbridge: delivery %s (%s)", env.Outcome, env.Reason)
		return env, &DeliveryError{Envelope: env, Err: e}
	}
	return env, nil
}

// Register acquires the profile lease (once), loads or enrolls the handset
// profile, connects endpoint.Phone, opens the local nexum/v3/session.Session,
// and wires HandleData("comlink-agreement-v", ...) for inbound agreements.
func (c *InProcCarrier) Register(ctx context.Context, maxCalls int) (string, int, error) {
	if c == nil || c.closed.Load() {
		return "", 0, errors.New("comlinkbridge: session closed")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	reqMaxCalls := c.defaultMaxCall
	if maxCalls > 0 {
		reqMaxCalls = maxCalls
	}
	if reqMaxCalls > MaxAllowedCalls {
		reqMaxCalls = MaxAllowedCalls
	}

	c.regMu.Lock()
	defer c.regMu.Unlock()

	if c.closed.Load() || c.ctx.Err() != nil {
		return "", 0, errors.New("comlinkbridge: session closed")
	}

	c.mu.Lock()
	if c.phone != nil && c.phone.Connected() {
		num := c.hcfg.Credential.Number
		mc := c.phone.MaxCalls()
		c.mu.Unlock()
		return num, mc, nil
	}
	oldPhone := c.phone
	c.phone = nil
	haveLease := c.releaseLease != nil
	existingSess := c.sess
	c.mu.Unlock()

	if oldPhone != nil {
		oldPhone.Close()
	}

	var newRelease func()
	if !haveLease {
		rel, err := endpoint.LeaseProfile(c.profilePath)
		if err != nil {
			return "", 0, mapHandsetError(endpoint.AsError(err))
		}
		newRelease = rel
	}
	cleanupNewLease := func() {
		if newRelease != nil {
			newRelease()
			newRelease = nil
		}
	}

	var (
		hcfg      endpoint.Config
		token     string
		expiresAt time.Time
		err       error
	)
	if c.local != nil && c.local.Only {
		if _, err = os.Lstat(c.profilePath); err != nil {
			cleanupNewLease()
			return "", 0, mapHandsetError(endpoint.NewError(endpoint.CodeInvalidConfig, false, 0, "register", "", err))
		}
		hcfg, err = endpoint.PublicProfile(c.profilePath, c.rootsPath, c.endpoint)
	} else {
		hcfg, token, expiresAt, err = endpoint.EnrollWithExpiry(ctx, c.profilePath, c.rootsPath, c.endpoint, c.caCert, c.auth)
	}
	if err != nil {
		cleanupNewLease()
		return "", 0, mapHandsetError(endpoint.AsError(err))
	}
	if !numberBase36Regex.MatchString(hcfg.Credential.Number) {
		cleanupNewLease()
		return "", 0, errors.New("comlinkbridge: invalid number from register")
	}
	hcfg.Local = c.local

	sess := existingSess
	if sess == nil {
		sess, err = session.Open(c.profilePath, hcfg.Identity, hcfg.Credential.Number)
		if err != nil {
			cleanupNewLease()
			return "", 0, mapHandsetError(endpoint.NewError(endpoint.CodeInvalidConfig, false, 0, "register", "", err))
		}
		if c.cfg.AgreementUnixHeight {
			sess.SetHeight(func() uint64 { return uint64(time.Now().Unix()) })
		}
	}

	maxMsgBytes := MaxTransferBytesFromEnv()
	if c.cfg.MaxTransferMB > 0 {
		maxMsgBytes = int64(c.cfg.MaxTransferMB) << 20
	}
	if maxMsgBytes < int64(endpoint.DefaultDataChannelMaxMessageBytes) {
		maxMsgBytes = int64(endpoint.DefaultDataChannelMaxMessageBytes)
	}
	// Reserve headroom for the "nectere-xfer-v2\n<json>\n" frame header on max-size transfers.
	maxMsgInt := int(min(maxMsgBytes+8192, 256<<20))
	maxInFlightInt := max(maxMsgInt*4, endpoint.DefaultDataChannelMaxInFlightBytes)
	if maxInFlightInt > 512<<20 {
		maxInFlightInt = 512 << 20
	}

	remoteEnded := false
	connectOpts := endpoint.ConnectOptions{
		MaxCalls:       reqMaxCalls,
		TokenExpiresAt: expiresAt,
		TransportAuth:  c.auth,
		DataChannel: endpoint.DataChannelOptions{
			MaxMessageBytes:  maxMsgInt,
			MaxInFlightBytes: maxInFlightInt,
		},
	}
	if c.local == nil || !c.local.Only {
		snapCfg := hcfg
		connectOpts.TokenRefresh = func(rctx context.Context) (string, time.Time, error) {
			return endpoint.RefreshWithAuth(rctx, snapCfg, c.endpoint, c.caCert, c.auth)
		}
	}
	newPhone, err := endpoint.ConnectWithOptions(ctx, hcfg, c.endpoint, token, c.caCert, func(he endpoint.Event) {
		c.handlePhoneEvent(he, &remoteEnded)
	}, connectOpts)
	if err != nil {
		cleanupNewLease()
		return "", 0, mapHandsetError(endpoint.AsError(err))
	}
	newPhone.HandleData(inprocAgreementWirePrefix, func(_ string, sender nex.Public, payload []byte) (string, error) {
		if _, _, err := sess.IncomingWithAck(payload, sender); err != nil {
			return "", err
		}
		c.cacheOpenSpecFromEnvelope(payload)
		return "agreement", nil
	})

	c.mu.Lock()
	if c.closed.Load() || c.ctx.Err() != nil {
		c.mu.Unlock()
		newPhone.Close()
		cleanupNewLease()
		return "", 0, errors.New("comlinkbridge: session closed")
	}
	if newRelease != nil {
		c.releaseLease = newRelease
		newRelease = nil
	}
	c.phone = newPhone
	c.hcfg = hcfg
	c.sess = sess
	var extraHandlers []struct {
		prefix string
		slot   *inprocHandlerSlot
	}
	for prefix, slot := range c.dataHandlers {
		extraHandlers = append(extraHandlers, struct {
			prefix string
			slot   *inprocHandlerSlot
		}{prefix: prefix, slot: slot})
	}
	c.mu.Unlock()
	for _, h := range extraHandlers {
		newPhone.HandleData(h.prefix, h.slot.handle)
	}

	c.selfNumber.Store(hcfg.Credential.Number)
	return hcfg.Credential.Number, newPhone.MaxCalls(), nil
}

func (c *InProcCarrier) handlePhoneEvent(he endpoint.Event, remoteEnded *bool) {
	c.eventMu.Lock()
	if *remoteEnded || c.closed.Load() {
		c.eventMu.Unlock()
		return
	}
	c.eventSeq++
	seq := c.eventSeq
	if he.Type == "disconnected" {
		*remoteEnded = true
	}
	c.eventMu.Unlock()

	ev := Event{
		Version: EventVersion,
		Seq:     seq,
		Type:    he.Type,
		Call:    he.Call,
		From:    he.Packet.From,
		Text:    he.Text,
	}
	terminal := false
	switch ev.Type {
	case "reject", "hangup", "closed", "disconnected":
		terminal = true
	case "ring", "answer", "say", "agreement":
	default:
		return
	}
	if (ev.Type != "disconnected" && !callHex64Pattern.MatchString(ev.Call)) ||
		((ev.Type == "ring" || ev.Type == "say") && !numberBase36Regex.MatchString(ev.From)) ||
		(ev.From != "" && !numberBase36Regex.MatchString(ev.From)) ||
		len(ev.Text) > MaxEventTextBytes ||
		(ev.Type != "say" && ev.Text != "") {
		return
	}
	if ev.Type == "disconnected" {
		telemetry.Default().Comlink.ObserveDisconnect(disconnectReasonDisconnected)
		if c.onTerminal != nil {
			c.onTerminal(Event{Type: "disconnected"})
		}
		// Phone.Close waits for notification handlers; always run off this stack.
		go c.Close()
		return
	}
	if terminal {
		telemetry.Default().Comlink.ObserveDisconnect(normalizeDisconnectReason(ev.Type))
		if c.onTerminal != nil {
			c.onTerminal(ev)
		}
	}
	classifyInboundSayEvent(&ev)
	dropped, underPressure, depth := c.ring.Push(ev)
	if dropped || underPressure {
		select {
		case c.bpCh <- BackpressureSignal{
			CallID:           ev.Call,
			QueueDepth:       depth,
			RingCap:          c.ring.Cap(),
			DroppedTelemetry: c.ring.droppedTelemetry.Load(),
		}:
		default:
		}
	}
}

func (c *InProcCarrier) activePhone() (*endpoint.Phone, error) {
	if c == nil || c.closed.Load() {
		return nil, errors.New("comlinkbridge: session closed")
	}
	c.mu.Lock()
	p := c.phone
	c.mu.Unlock()
	if p == nil || !p.Connected() {
		return nil, errors.New("register a connected handset first")
	}
	return p, nil
}

func (c *InProcCarrier) activeSession() (*endpoint.Phone, *session.Session, error) {
	if c == nil || c.closed.Load() {
		return nil, nil, errors.New("comlinkbridge: session closed")
	}
	c.mu.Lock()
	p := c.phone
	sess := c.sess
	c.mu.Unlock()
	if p == nil || !p.Connected() {
		return nil, nil, errors.New("register a connected handset first")
	}
	if sess == nil {
		return nil, nil, errors.New("persistent profile required for agreements")
	}
	return p, sess, nil
}

// Close shuts down the in-process phone, closes the event ring, and releases
// the exclusive profile lease.
func (c *InProcCarrier) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		c.cancel()
		if c.ring != nil {
			c.ring.Close()
		}
		c.mu.Lock()
		p := c.phone
		c.phone = nil
		c.sess = nil
		rel := c.releaseLease
		c.releaseLease = nil
		c.mu.Unlock()
		if p != nil {
			p.Close()
		}
		if rel != nil {
			rel()
		}
		close(c.done)
	})
}

func (c *InProcCarrier) Closed() bool { return c == nil || c.closed.Load() }

func (c *InProcCarrier) Done() <-chan struct{} { return c.done }

func (c *InProcCarrier) SupportsOutcomes() bool { return c != nil && !c.closed.Load() }

// SupportsBinaryDataChannel reports whether this in-process carrier supports
// capability-gated binary data-channel v2 framing and flow control.
func (c *InProcCarrier) SupportsBinaryDataChannel() bool {
	return c != nil && !c.closed.Load()
}

// EnableBinaryDataChannel enables or disables binary data-channel v2 framing
// on call after mutual OpHostHello capability negotiation.
func (c *InProcCarrier) EnableBinaryDataChannel(call string, enabled bool) {
	if c == nil || c.closed.Load() {
		return
	}
	if p, err := c.activePhone(); err == nil {
		p.EnableBinaryDataChannel(call, enabled)
	}
}

// BinaryDataChannelEnabled reports whether binary data-channel v2 framing is
// active on call.
func (c *InProcCarrier) BinaryDataChannelEnabled(call string) bool {
	if c == nil || c.closed.Load() {
		return false
	}
	if p, err := c.activePhone(); err == nil {
		return p.BinaryDataChannelEnabled(call)
	}
	return false
}

// SendData transmits payload over the in-process phone's data channel on call.
func (c *InProcCarrier) SendData(ctx context.Context, call string, payload []byte) error {
	p, err := c.activePhone()
	if err != nil {
		env := delivery.Local(OutcomeNotSubmitted, call, 0, err)
		return &DeliveryError{Envelope: env, Err: err}
	}
	env, sendErr := p.SendData(ctx, call, payload)
	_, werr := wrapInProcOutcome(env, sendErr, call)
	return werr
}

// HandleData registers or replaces a prefix handler for inbound SendData payloads.
func (c *InProcCarrier) HandleData(prefix string, handler DataChannelHandler) {
	if c == nil || prefix == "" || handler == nil || c.closed.Load() {
		return
	}
	h := handler
	c.mu.Lock()
	if c.closed.Load() {
		c.mu.Unlock()
		return
	}
	if c.dataHandlers == nil {
		c.dataHandlers = make(map[string]*inprocHandlerSlot)
	}
	slot, existed := c.dataHandlers[prefix]
	if !existed {
		slot = &inprocHandlerSlot{}
		c.dataHandlers[prefix] = slot
	}
	slot.fn.Store(&h)
	p := c.phone
	c.mu.Unlock()
	if !existed && p != nil {
		p.HandleData(prefix, slot.handle)
	}
}

// DroppedDataCount returns the number of inbound binary data-channel v2 frames
// dropped because v2 was disabled or malformed on a call.
func (c *InProcCarrier) DroppedDataCount() uint64 {
	if c == nil || c.closed.Load() {
		return 0
	}
	if p, err := c.activePhone(); err == nil {
		return p.DroppedDataCount()
	}
	return 0
}

func (c *InProcCarrier) NextEvent(ctx context.Context) (Event, bool) {
	if c == nil || c.ring == nil {
		return Event{}, false
	}
	return c.ring.Pop(ctx)
}

func (c *InProcCarrier) SelfNumber() string {
	if c == nil {
		return ""
	}
	if v, ok := c.selfNumber.Load().(string); ok {
		return v
	}
	return ""
}

func (c *InProcCarrier) ResolvePeerNumber(_ context.Context, peer string) (string, error) {
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return "", errors.New("comlinkbridge: empty peer")
	}
	if numberBase36Regex.MatchString(peer) {
		return peer, nil
	}
	book := endpoint.AddressBook{Path: c.profilePath + ".contacts.json"}
	rawContacts, err := book.Access(nil)
	if err != nil {
		return "", fmt.Errorf("resolve contact %q: %w", peer, err)
	}
	contacts := make([]Contact, len(rawContacts))
	for i, ct := range rawContacts {
		contacts[i] = Contact{
			Name:                  ct.Name,
			Number:                ct.Number,
			CommunicationApproved: ct.CommunicationApproved,
		}
	}
	return resolveApprovedContact(peer, contacts)
}

func (c *InProcCarrier) Whois(ctx context.Context, number string) (bool, error) {
	res, err := c.WhoisProfile(ctx, number)
	if err != nil {
		return false, err
	}
	return res.Online, nil
}

func (c *InProcCarrier) WhoisProfile(ctx context.Context, number string) (WhoisResult, error) {
	if c == nil {
		return WhoisResult{}, errors.New("comlinkbridge: nil client")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p, err := c.activePhone()
	if err != nil {
		return WhoisResult{}, err
	}
	out, err := p.Whois(ctx, number)
	if err != nil {
		return WhoisResult{}, err
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return WhoisResult{}, fmt.Errorf("comlinkbridge: encode whois: %w", err)
	}
	return ParseWhoisResult(number, raw)
}

func (c *InProcCarrier) UpdateProfile(ctx context.Context, profile IntroductionProfile) (IntroductionProfile, error) {
	if !profile.Valid() {
		return IntroductionProfile{}, errors.New("comlinkbridge: invalid introduction profile")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p, err := c.activePhone()
	if err != nil {
		return IntroductionProfile{}, err
	}
	if err := p.UpdateIntroduction(ctx, profile); err != nil {
		return IntroductionProfile{}, err
	}
	next := profile
	c.mu.Lock()
	if c.phone == p {
		c.hcfg.Introduction = &next
		snapCfg := c.hcfg
		c.mu.Unlock()
		if err := endpoint.SaveProfile(c.profilePath, snapCfg); err != nil {
			return IntroductionProfile{}, errors.New("public introduction updated, but local save failed")
		}
		return next, nil
	}
	c.mu.Unlock()
	return next, nil
}

func (c *InProcCarrier) Dial(ctx context.Context, to string) (string, error) {
	p, err := c.activePhone()
	if err != nil {
		env := delivery.Local(OutcomeNotSubmitted, "", 0, err)
		return "", &DeliveryError{Envelope: env, Err: err}
	}
	env, callErr := p.DialSubmission(ctx, to)
	wrapped, werr := wrapInProcOutcome(env, callErr, "")
	if werr != nil {
		return "", werr
	}
	if !callHex64Pattern.MatchString(wrapped.Call) {
		invalidErr := errors.New("comlinkbridge: invalid call id from dial")
		wrapped.Outcome = OutcomeUnknown
		wrapped.Reason = delivery.BoundReason(invalidErr)
		return "", &DeliveryError{Envelope: wrapped, Err: invalidErr}
	}
	return wrapped.Call, nil
}

func (c *InProcCarrier) act(ctx context.Context, call, action, text string) error {
	p, err := c.activePhone()
	if err != nil {
		env := delivery.Local(OutcomeNotSubmitted, call, 0, err)
		return &DeliveryError{Envelope: env, Err: err}
	}
	env, callErr := p.ActSubmission(ctx, call, action, text)
	_, werr := wrapInProcOutcome(env, callErr, call)
	return werr
}

func (c *InProcCarrier) Answer(ctx context.Context, call string) error {
	return c.act(ctx, call, "answer", "")
}

func (c *InProcCarrier) Reject(ctx context.Context, call string) error {
	return c.act(ctx, call, "reject", "")
}

func (c *InProcCarrier) Hangup(ctx context.Context, call string) error {
	return c.act(ctx, call, "hangup", "")
}

func (c *InProcCarrier) Say(ctx context.Context, call, text string) error {
	if len(text) > 60000 {
		text = text[:60000] + "\n...[truncated]"
	}
	return c.act(ctx, call, "say", text)
}

func (c *InProcCarrier) SayFrame(ctx context.Context, call, text string) error {
	if len(text) > MaxEventTextBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		err := fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, len(text), MaxEventTextBytes)
		env := delivery.Local(OutcomeNotSubmitted, call, 0, err)
		return &DeliveryError{Envelope: env, Err: err}
	}
	if err := c.act(ctx, call, "say", text); err != nil {
		return err
	}
	if strings.HasPrefix(text, ComlinkCapFari+"\n") {
		return nil
	} // counted after signing
	op, ok := extractNectereOp(text)
	if !ok {
		op = "other"
	}
	telemetry.Default().Comlink.ObserveFrame(op, int64(len(text)))
	return nil
}

var _ DirectAgreementCarrier = (*InProcCarrier)(nil)

func (c *InProcCarrier) cacheSpecV3(spec nex.ProtocolSpecV3) {
	if c == nil || spec.ProtocolID == "" {
		return
	}
	c.specsMu.Lock()
	if c.specs == nil {
		c.specs = make(map[string]nex.ProtocolSpecV3)
	}
	c.specs[spec.ProtocolID] = spec
	c.specsMu.Unlock()
}

func (c *InProcCarrier) lookupSpecV3(protocolID string) (nex.ProtocolSpecV3, bool) {
	if c == nil || protocolID == "" {
		return nex.ProtocolSpecV3{}, false
	}
	c.specsMu.Lock()
	spec, ok := c.specs[protocolID]
	c.specsMu.Unlock()
	return spec, ok
}

func (c *InProcCarrier) cacheOpenSpecFromEnvelope(raw []byte) {
	rest, ok := bytes.CutPrefix(raw, []byte("comlink-agreement-v3\n"))
	if !ok {
		return
	}
	var env struct {
		Kind   string              `json:"kind"`
		SpecV3 *nex.ProtocolSpecV3 `json:"spec_v3,omitempty"`
	}
	if json.Unmarshal(rest, &env) == nil && env.Kind == "open_v3" && env.SpecV3 != nil {
		c.cacheSpecV3(*env.SpecV3)
	}
}

// HandsetPublic returns the registered handset owner's verified nex.Public identity.
func (c *InProcCarrier) HandsetPublic(_ context.Context) (nex.Public, error) {
	p, _, err := c.activeSession()
	if err != nil {
		return nex.Public{}, err
	}
	pub := p.Config.Credential.Owner
	if err := pub.Validate(); err != nil {
		return nex.Public{}, err
	}
	return pub, nil
}

// OpenAgreementTerms implements DirectAgreementCarrier using session.OpenTerms
// and endpoint.Phone.SendData without MCP JSON round-tripping.
func (c *InProcCarrier) OpenAgreementTerms(ctx context.Context, call, purpose, nonce string, terms *session.Terms) (string, error) {
	p, sess, err := c.activeSession()
	if err != nil {
		return "", err
	}
	peer, _, err := p.AcceptedPeer(call)
	if err != nil {
		return "", err
	}
	resp, raw, err := sess.OpenTerms(peer, nil, purpose, nonce, terms)
	if err != nil {
		return "", err
	}
	c.cacheOpenSpecFromEnvelope(raw)
	env, sendErr := p.SendData(ctx, call, raw)
	if _, werr := wrapInProcOutcome(env, sendErr, call); werr != nil {
		return "", werr
	}
	return resp.AgreementID, nil
}

func specHasParticipants(spec nex.ProtocolSpecV3, selfID, peerID string) bool {
	if selfID == "" || peerID == "" {
		return false
	}
	var haveSelf, havePeer bool
	for _, party := range spec.Participants {
		haveSelf = haveSelf || party.ID() == selfID
		havePeer = havePeer || party.ID() == peerID
	}
	return haveSelf && havePeer
}

// OpenSpecV3 implements DirectAgreementCarrier using session.OpenSpecV3 and
// endpoint.Phone.SendData without MCP JSON round-tripping.
func (c *InProcCarrier) OpenSpecV3(ctx context.Context, call string, spec nex.ProtocolSpecV3) (string, error) {
	p, sess, err := c.activeSession()
	if err != nil {
		return "", err
	}
	peer, _, err := p.AcceptedPeer(call)
	if err != nil {
		return "", err
	}
	if !specHasParticipants(spec, p.Config.Credential.Owner.ID(), peer.ID()) {
		return "", errors.New("agreement does not match call participants")
	}
	resp, raw, err := sess.OpenSpecV3(spec)
	if err != nil {
		return "", err
	}
	c.cacheOpenSpecFromEnvelope(raw)
	env, sendErr := p.SendData(ctx, call, raw)
	if _, werr := wrapInProcOutcome(env, sendErr, call); werr != nil {
		return "", werr
	}
	return resp.AgreementID, nil
}

// ViewAgreementOnCall implements DirectAgreementCarrier using session.View,
// endpoint.Phone.AcceptedPeer, and session.ExportBundle (or verified cached open
// spec pre-finalization), checking call binding before returning spec and participant IDs.
func (c *InProcCarrier) ViewAgreementOnCall(_ context.Context, protocolID, call string) (nex.ProtocolSpecV3, string, string, error) {
	p, sess, err := c.activeSession()
	if err != nil {
		return nex.ProtocolSpecV3{}, "", "", err
	}
	return c.viewBoundBundle(p, sess, protocolID, call)
}

func (c *InProcCarrier) viewBoundBundle(p *endpoint.Phone, sess *session.Session, protocolID, call string) (nex.ProtocolSpecV3, string, string, error) {
	peer, _, err := p.AcceptedPeer(call)
	if err != nil {
		return nex.ProtocolSpecV3{}, "", "", err
	}
	view, _, err := sess.View(protocolID)
	if err != nil {
		return nex.ProtocolSpecV3{}, "", "", err
	}
	var spec nex.ProtocolSpecV3
	bundle, err := sess.ExportBundle(protocolID)
	if err == nil {
		spec = bundle.Spec
	} else if errors.Is(err, nex.ErrProtocolV3Evidence) {
		cached, ok := c.lookupSpecV3(protocolID)
		if !ok {
			return nex.ProtocolSpecV3{}, "", "", err
		}
		digest, derr := cached.Digest()
		if derr != nil || digest != view.SpecDigest {
			return nex.ProtocolSpecV3{}, "", "", errors.New("agreement spec digest mismatch")
		}
		spec = cached
	} else {
		return nex.ProtocolSpecV3{}, "", "", err
	}
	self := p.Config.Credential.Owner.ID()
	if !specHasParticipants(spec, self, peer.ID()) || spec.ProtocolID != protocolID {
		return nex.ProtocolSpecV3{}, "", "", errors.New("agreement does not match call participants")
	}
	return spec, self, peer.ID(), nil
}

type inprocAgreementResult struct {
	Agreement       adapter.AuthenticatedResponse      `json:"agreement"`
	Delivery        *DeliveryEnvelope                  `json:"delivery,omitempty"`
	Phase           string                             `json:"phase,omitempty"`
	WorkSucceeded   bool                               `json:"work_succeeded"`
	PeerConvergence map[string]session.PeerSyncSummary `json:"peer_convergence,omitempty"`
}

func (c *InProcCarrier) AgreementOpen(ctx context.Context, args map[string]any) (json.RawMessage, error) {
	encoded, err := json.Marshal(args)
	if err != nil {
		return nil, err
	}
	var in struct {
		Call      string         `json:"call"`
		Purpose   string         `json:"purpose"`
		Nonce     string         `json:"nonce"`
		Witness   *nex.Public    `json:"witness,omitempty"`
		Witnesses []nex.Public   `json:"witnesses,omitempty"`
		Terms     *session.Terms `json:"terms,omitempty"`
	}
	dec := json.NewDecoder(bytes.NewReader(encoded))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		return nil, fmt.Errorf("comlinkbridge: decode agreement_open args: %w", err)
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return nil, errors.New("comlinkbridge: unexpected trailing data in agreement_open args")
	}
	if in.Witness != nil && len(in.Witnesses) > 0 {
		return nil, errors.New("specify witness or witnesses, not both")
	}
	p, sess, err := c.activeSession()
	if err != nil {
		return nil, err
	}
	peer, _, err := p.AcceptedPeer(in.Call)
	if err != nil {
		return nil, err
	}
	var (
		resp adapter.AuthenticatedResponse
		raw  []byte
	)
	if len(in.Witnesses) > 0 {
		resp, raw, err = sess.OpenMultiWitnessTerms(peer, in.Witnesses, in.Purpose, in.Nonce, in.Terms)
	} else {
		resp, raw, err = sess.OpenTerms(peer, in.Witness, in.Purpose, in.Nonce, in.Terms)
	}
	if err != nil {
		return nil, err
	}
	c.cacheOpenSpecFromEnvelope(raw)
	env, sendErr := p.SendData(ctx, in.Call, raw)
	wrappedEnv, werr := wrapInProcOutcome(env, sendErr, in.Call)
	out := inprocAgreementResult{
		Agreement: resp,
		Delivery:  &wrappedEnv,
		Phase:     resp.Phase,
	}
	if resp.AgreementID != "" {
		if view, work, verr := sess.View(resp.AgreementID); verr == nil {
			out.Phase = string(view.ProtocolPhase)
			out.WorkSucceeded = work
		}
		if conv, cerr := sess.PeerConvergence(resp.AgreementID); cerr == nil {
			out.PeerConvergence = conv
		}
	}
	if werr != nil && out.Agreement.Error == "" {
		out.Agreement.Error = werr.Error()
	}
	outRaw, merr := json.Marshal(out)
	if merr != nil {
		return nil, merr
	}
	if werr != nil {
		return outRaw, werr
	}
	return outRaw, nil
}

func (c *InProcCarrier) AgreementView(ctx context.Context, protocolID string) (json.RawMessage, error) {
	return c.AgreementViewOnCall(ctx, protocolID, "")
}

func (c *InProcCarrier) AgreementViewOnCall(_ context.Context, protocolID, call string) (json.RawMessage, error) {
	p, sess, err := c.activeSession()
	if err != nil {
		return nil, err
	}
	view, work, err := sess.View(protocolID)
	if err != nil {
		return nil, err
	}
	conv, _ := sess.PeerConvergence(protocolID)
	out := map[string]any{
		"view":             view,
		"work_succeeded":   work,
		"peer_convergence": conv,
	}
	if call != "" {
		spec, selfID, peerID, err := c.viewBoundBundle(p, sess, protocolID, call)
		if err != nil {
			return nil, err
		}
		out["spec"], out["self_id"], out["peer_id"] = spec, selfID, peerID
	}
	return json.Marshal(out)
}
