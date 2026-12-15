package comlinkbridge

import (
	"context"
	"encoding/json"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/session"
)

// Carrier abstracts the Comlink handset surface used by Bridge, PeerSessions,
// EscalationBridge, and internal/exchange. Implementations MUST be comparable
// (typically pointer receivers) because PeerSessions tracks circuit bindings
// and SwapClient transitions by Carrier identity. Callers should pass untyped
// nil when absent.
//
// *Client is the default MCP-subprocess implementation. Phase 5b adds an
// in-process implementation backed directly by github.com/WillBeebe/comlink.
// Binary data-channel methods (e.g. SupportsBinaryDataChannel, SendData,
// HandleData) are deferred to Phase 5b/6 so signatures align with
// comlink/handset directly.
type Carrier interface {
	// Lifecycle and prioritized event delivery.
	Close()
	Closed() bool
	Done() <-chan struct{}
	NextEvent(ctx context.Context) (Event, bool)
	SupportsOutcomes() bool

	// Identity, contacts, presence, and signed introduction profile.
	Register(ctx context.Context, maxCalls int) (string, int, error)
	SelfNumber() string
	ResolvePeerNumber(ctx context.Context, peer string) (string, error)
	Whois(ctx context.Context, number string) (bool, error)
	WhoisProfile(ctx context.Context, number string) (WhoisResult, error)
	UpdateProfile(ctx context.Context, profile IntroductionProfile) (IntroductionProfile, error)

	// Call lifecycle and framed messaging.
	Dial(ctx context.Context, to string) (string, error)
	Answer(ctx context.Context, call string) error
	Reject(ctx context.Context, call string) error
	Hangup(ctx context.Context, call string) error
	Say(ctx context.Context, call, text string) error
	SayFrame(ctx context.Context, call, text string) error

	// Nexum protocol agreements (used by internal/exchange and fabrica_ops).
	AgreementOpen(ctx context.Context, args map[string]any) (json.RawMessage, error)
	AgreementView(ctx context.Context, protocolID string) (json.RawMessage, error)
	AgreementViewOnCall(ctx context.Context, protocolID, call string) (json.RawMessage, error)
}

// DirectAgreementCarrier is an optional extension implemented by carriers backed
// directly by a local nexum/v3/session.Session (such as InProcCarrier), letting
// callers open and view agreements with typed session.Terms and handset.Phone
// SendData/AcceptedPeer instead of MCP JSON round-trips.
type DirectAgreementCarrier interface {
	OpenAgreementTerms(ctx context.Context, call, purpose, outcome, scope, nonce string, terms *session.Terms) (protocolID string, err error)
	ViewAgreementOnCall(ctx context.Context, protocolID, call string) (spec nex.ProtocolSpec, selfID, peerID string, err error)
}

var _ Carrier = (*Client)(nil)

// normalizeCarrier converts a typed-nil *Client or *InProcCarrier interface value
// into untyped nil so callers forwarding a nil pointer variable preserve standard
// client == nil semantics.
func normalizeCarrier(c Carrier) Carrier {
	if cl, ok := c.(*Client); ok && cl == nil {
		return nil
	}
	if isNilInProcCarrier(c) {
		return nil
	}
	return c
}
