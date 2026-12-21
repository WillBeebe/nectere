package farirecord_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/coordination"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/recordpolicy"
	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	v3 "github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
	_ "modernc.org/sqlite"
)

// Synthetic high-entropy private custody canaries spanning all four protected
// classes (dealer, share, opening, handle) plus sensitive swarm metadata.
const (
	canaryDealerPrime   = "CUSTODY_CANARY_DEALER_PRIME_P_9f41e82a7c1d3e5f0a2b"
	canaryDealerLambda  = "CUSTODY_CANARY_DEALER_LAMBDA_3b07d51e9a4c6e8f1b3d"
	canaryShareScalar   = "CUSTODY_CANARY_SHARE_SI_4d8a21f6e39b0c2d4e6f"
	canaryShareLease    = "CUSTODY_CANARY_SHARE_LEASE_8c19b47f025a7c9e1d3f"
	canaryOpeningR      = "CUSTODY_CANARY_OPENING_R_6e23a90d518b2c4d6e8f"
	canaryOpeningV1     = "CUSTODY_CANARY_BALLOT_OPENING_V1_a71c5f089d2e4f6a"
	canaryOpeningV2     = "CUSTODY_CANARY_BALLOT_OPENING_V2_b82d6e19ae3f507b"
	canaryOpeningV3     = "CUSTODY_CANARY_BALLOT_OPENING_V3_c93e7f2abf40618c"
	canaryVetoReason    = "CUSTODY_CANARY_VETO_REASON_d04f803bc051729d"
	canaryExpiredOpen   = "CUSTODY_CANARY_EXPIRED_OPENING_e150914cd16283ae"
	canaryHandleScope   = "CUSTODY_CANARY_HANDLE_SCOPE_77019904deadbeef1234"
	canaryHandleTally   = "CUSTODY_CANARY_TALLY_KEY_HANDLE_5a6b7c8d9e0f1a2b"
	canarySwarmGoal     = "CUSTODY_CANARY_SWARM_GOAL_SENSITIVE_1a2b3c4d5e6f7a8b"
	canaryTaskPurpose   = "CUSTODY_CANARY_TASK_PURPOSE_SENSITIVE_5e6f7a8b9c0d1e2f"
	canaryCoordConv     = "conv-custody-canary-coord-9c0d1e2f3a4b5c6d"
	canaryPublicRatOK   = "PUBLIC_ALLOWLISTED_RATIONALE_OK"
	canaryPeerFariMsgOK = "PRIVATE_EXCHANGE_PEER_COORDINATION_OK"
)

// --- Redacted & non-serializable synthetic custody carriers (fari.custody/1 shape) ---

var errCustodyRedactedMarshal = errors.New("custody handle cannot be serialized")

const custodyRedactedText = "<custody:redacted>"

type privateCustodyKind string

const (
	kindDealer  privateCustodyKind = "dealer"
	kindShare   privateCustodyKind = "share"
	kindOpening privateCustodyKind = "opening"
	kindHandle  privateCustodyKind = "handle"
)

type dealerSecretCanary struct{ raw string }
type shareLeaseCanary struct{ raw string }
type ballotOpeningCanary struct{ raw string }
type custodyHandleCanary struct{ raw string }

func (dealerSecretCanary) String() string                  { return custodyRedactedText }
func (dealerSecretCanary) GoString() string                { return custodyRedactedText }
func (dealerSecretCanary) MarshalText() ([]byte, error)    { return nil, errCustodyRedactedMarshal }
func (dealerSecretCanary) MarshalJSON() ([]byte, error)    { return nil, errCustodyRedactedMarshal }
func (dealerSecretCanary) custodyKind() privateCustodyKind { return kindDealer }

func (shareLeaseCanary) String() string                  { return custodyRedactedText }
func (shareLeaseCanary) GoString() string                { return custodyRedactedText }
func (shareLeaseCanary) MarshalText() ([]byte, error)    { return nil, errCustodyRedactedMarshal }
func (shareLeaseCanary) MarshalJSON() ([]byte, error)    { return nil, errCustodyRedactedMarshal }
func (shareLeaseCanary) custodyKind() privateCustodyKind { return kindShare }

func (ballotOpeningCanary) String() string                  { return custodyRedactedText }
func (ballotOpeningCanary) GoString() string                { return custodyRedactedText }
func (ballotOpeningCanary) MarshalText() ([]byte, error)    { return nil, errCustodyRedactedMarshal }
func (ballotOpeningCanary) MarshalJSON() ([]byte, error)    { return nil, errCustodyRedactedMarshal }
func (ballotOpeningCanary) custodyKind() privateCustodyKind { return kindOpening }

func (custodyHandleCanary) String() string                  { return custodyRedactedText }
func (custodyHandleCanary) GoString() string                { return custodyRedactedText }
func (custodyHandleCanary) MarshalText() ([]byte, error)    { return nil, errCustodyRedactedMarshal }
func (custodyHandleCanary) MarshalJSON() ([]byte, error)    { return nil, errCustodyRedactedMarshal }
func (custodyHandleCanary) custodyKind() privateCustodyKind { return kindHandle }

type privateCustodyValue interface {
	custodyKind() privateCustodyKind
}

// allowlistedProjection represents the closed set of public outputs permitted
// to cross from custody/Accord handling into Fari tokenization, recording, and
// audio/WAV sinks. Field NectereOp uses the real coordination vocabulary.
type allowlistedProjection struct {
	Op      string         `json:"nectere_op"`
	GateID  string         `json:"gate_id,omitempty"`
	Privacy string         `json:"privacy,omitempty"`
	Phase   string         `json:"phase,omitempty"`
	Winner  string         `json:"winner,omitempty"`
	Status  string         `json:"status,omitempty"`
	Option  string         `json:"option_id,omitempty"`
	Text    string         `json:"text,omitempty"`
	Private bool           `json:"-"`
	Extra   map[string]any `json:"extra,omitempty"`
}

var (
	errBlockedBeforeTokenization = errors.New("custody boundary blocked private value before tokenization")
	allowedProjectionOps         = map[string]bool{
		"accord_open":          true,
		"accord_vote":          true,
		"accord_resolve":       true,
		"custody_status":       true,
		"custody_status_reply": true,
		"fari_request":         true,
	}
	forbiddenFieldKeys = []string{
		"dealer", "prime", "lambda", "mu", "secret", "share", "s_i",
		"opening", "blinding", "handle", "slot_id", "scope_id", "raw_key",
		"private_state", "veto_reason",
	}
)

// preTokenizationDeliveryGate models the application-controlled delivery
// boundary described in the custody architecture: private dealer, share,
// opening, and handle values are rejected BEFORE tokenization, signing,
// recording, or WAV/audio emission is ever invoked.
type preTokenizationDeliveryGate struct {
	swarmID       string
	callID        string
	sender        nex.Identity
	senderPub     nex.Public
	recipientPub  nex.Public
	fariSender    *fari.Stream
	fariRecip     *fari.Stream
	recorder      *farirecord.Recorder
	wavSink       *wavSinkSpy
	tokenizeCalls atomic.Int64
	signCalls     atomic.Int64
	captureCalls  atomic.Int64
	blockedCalls  atomic.Int64
}

type wavSinkSpy struct {
	mu      sync.Mutex
	calls   int
	packets [][]uint16
}

func (w *wavSinkSpy) Emit(tokens []uint16) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls++
	w.packets = append(w.packets, slices.Clone(tokens))
}

func (w *wavSinkSpy) Calls() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.calls
}

func (w *wavSinkSpy) Packets() [][]uint16 {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([][]uint16, len(w.packets))
	for i, p := range w.packets {
		out[i] = slices.Clone(p)
	}
	return out
}

func inspectBlockedValue(v any) error {
	switch x := v.(type) {
	case nil:
		return nil
	case privateCustodyValue:
		return fmt.Errorf("%w: category=%s", errBlockedBeforeTokenization, x.custodyKind())
	case *v3.ThresholdAuthorityCustodian, *v3.ThresholdDKGCustody, *nex.SealedTallyKey, nex.SealedTallyPrivateState, *nex.ThresholdKeyDistribution:
		return fmt.Errorf("%w: category=custody_object", errBlockedBeforeTokenization)
	case allowlistedProjection:
		if !allowedProjectionOps[x.Op] {
			return fmt.Errorf("%w: unallowlisted op", errBlockedBeforeTokenization)
		}
		if x.Op == "accord_vote" && x.Privacy != "" && x.Privacy != string(nex.BallotPrivacyPublic) {
			if x.Option != "" || x.Text != "" || len(x.Extra) > 0 {
				return fmt.Errorf("%w: sealed vote projection exceeds {gate_id,privacy}", errBlockedBeforeTokenization)
			}
		}
		for k, val := range x.Extra {
			low := strings.ToLower(k)
			for _, bad := range forbiddenFieldKeys {
				if strings.Contains(low, bad) {
					return fmt.Errorf("%w: forbidden field", errBlockedBeforeTokenization)
				}
			}
			if err := inspectBlockedValue(val); err != nil {
				return err
			}
		}
		return nil
	case map[string]any:
		for k, val := range x {
			low := strings.ToLower(k)
			for _, bad := range forbiddenFieldKeys {
				if strings.Contains(low, bad) {
					return fmt.Errorf("%w: forbidden field", errBlockedBeforeTokenization)
				}
			}
			if err := inspectBlockedValue(val); err != nil {
				return err
			}
		}
		return nil
	case []any:
		for _, elem := range x {
			if err := inspectBlockedValue(elem); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("%w: non-allowlisted type %T", errBlockedBeforeTokenization, v)
	}
}

func (g *preTokenizationDeliveryGate) Deliver(item any) (farirecord.Frame, error) {
	if err := inspectBlockedValue(item); err != nil {
		g.blockedCalls.Add(1)
		return farirecord.Frame{}, err
	}
	proj, ok := item.(allowlistedProjection)
	if !ok {
		g.blockedCalls.Add(1)
		return farirecord.Frame{}, fmt.Errorf("%w: expected allowlisted projection", errBlockedBeforeTokenization)
	}
	payload, err := json.Marshal(proj)
	if err != nil {
		return farirecord.Frame{}, err
	}

	var frame farirecord.Frame
	if proj.Private || proj.Op == "fari_request" {
		g.tokenizeCalls.Add(1)
		tokens, err := coordination.Encode(payload)
		if err != nil {
			return farirecord.Frame{}, err
		}
		g.signCalls.Add(1)
		raw, err := g.fariSender.Sign(g.sender, "say", tokens, "")
		if err != nil {
			return farirecord.Frame{}, err
		}
		opened, err := g.fariRecip.Open(g.senderPub.ID(), raw)
		if err != nil {
			return farirecord.Frame{}, err
		}
		session := g.recorder.Session(g.swarmID, true)
		frame = farirecord.Frame{
			Session: session,
			At:      time.Now().UnixMilli(),
			From:    "v1",
			To:      "v2",
			Op:      "nex_fari",
			Kind:    opened.Kind,
			ID:      opened.ID,
			Root:    opened.Root,
			Tokens:  opened.Tokens,
			Payload: string(payload),
		}
		g.captureCalls.Add(1)
		g.recorder.TryCapture(g.swarmID, frame)
		g.wavSink.Emit(opened.Tokens)
		return frame, nil
	}

	g.tokenizeCalls.Add(1)
	g.signCalls.Add(1)
	packet, _, err := coordination.SealWithReceipt(g.callID, g.sender, g.recipientPub, payload)
	if err != nil {
		return farirecord.Frame{}, err
	}
	decodedBody, got, err := coordination.OpenWithReceipt(g.callID, g.senderPub, g.recipientPub, packet)
	if err != nil {
		return farirecord.Frame{}, err
	}
	session := g.recorder.Session(g.swarmID, false)
	frame = farirecord.Frame{
		Session: session,
		At:      time.Now().UnixMilli(),
		From:    "v1",
		To:      "$controller",
		Op:      proj.Op,
		Kind:    got.Kind,
		ID:      got.ID,
		Root:    got.Root,
		Tokens:  got.Tokens,
		Payload: string(decodedBody),
	}
	g.captureCalls.Add(1)
	g.recorder.TryCapture(g.swarmID, frame)
	g.wavSink.Emit(got.Tokens)
	return frame, nil
}

// --- Multi-encoding canary scanner ---

type canaryOracle struct {
	rawMarkers   [][]byte
	labelByIndex []string
}

func newCanaryOracle() *canaryOracle { return &canaryOracle{} }

func (o *canaryOracle) AddString(label, marker string) {
	if marker == "" {
		return
	}
	variants := []struct {
		suffix string
		data   []byte
	}{
		{"", []byte(marker)},
		{"/lower", []byte(strings.ToLower(marker))},
		{"/b64", []byte(base64.StdEncoding.EncodeToString([]byte(marker)))},
		{"/hex", []byte(hex.EncodeToString([]byte(marker)))},
	}
	for _, v := range variants {
		o.rawMarkers = append(o.rawMarkers, v.data)
		o.labelByIndex = append(o.labelByIndex, label+v.suffix)
	}
}

func (o *canaryOracle) addFullLengthBytes(label string, secret []byte) {
	if len(secret) == 0 {
		return
	}
	// Register full-length encodings unconditionally so large (>64-byte) secrets
	// such as 3072..8192-bit Paillier Lambda/Mu (~384..1024 bytes) always match
	// Go's encoding/json base64.StdEncoding output as well as raw/hex dumps.
	o.rawMarkers = append(o.rawMarkers, bytes.Clone(secret))
	o.labelByIndex = append(o.labelByIndex, label+"/full-raw")
	o.rawMarkers = append(o.rawMarkers, []byte(hex.EncodeToString(secret)))
	o.labelByIndex = append(o.labelByIndex, label+"/full-hex")
	o.rawMarkers = append(o.rawMarkers, []byte(strings.ToUpper(hex.EncodeToString(secret))))
	o.labelByIndex = append(o.labelByIndex, label+"/full-hex-upper")
	o.rawMarkers = append(o.rawMarkers, []byte(base64.StdEncoding.EncodeToString(secret)))
	o.labelByIndex = append(o.labelByIndex, label+"/full-b64")
	o.rawMarkers = append(o.rawMarkers, []byte(base64.RawStdEncoding.EncodeToString(secret)))
	o.labelByIndex = append(o.labelByIndex, label+"/full-raw-b64")
}

func (o *canaryOracle) AddBytes(label string, secret []byte) {
	if len(secret) == 0 {
		return
	}
	o.addFullLengthBytes(label, secret)

	// Also register multiple-of-3 aligned 30-byte substrings (40 unpadded Base64
	// chars, zero '=' padding) at all three mod-3 phases so prefix or embedded
	// slices align with encoding/json Base64 regardless of surrounding framing.
	const alignedWindow = 30
	if len(secret) >= alignedWindow {
		p0 := secret[:alignedWindow]
		o.rawMarkers = append(o.rawMarkers, bytes.Clone(p0))
		o.labelByIndex = append(o.labelByIndex, label+"/prefix30-raw")
		o.rawMarkers = append(o.rawMarkers, []byte(hex.EncodeToString(p0)))
		o.labelByIndex = append(o.labelByIndex, label+"/prefix30-hex")
		o.rawMarkers = append(o.rawMarkers, []byte(base64.RawStdEncoding.EncodeToString(p0)))
		o.labelByIndex = append(o.labelByIndex, label+"/prefix30-b64")
		for _, off := range []int{1, 2} {
			if len(secret) >= off+alignedWindow {
				win := secret[off : off+alignedWindow]
				o.rawMarkers = append(o.rawMarkers, []byte(base64.RawStdEncoding.EncodeToString(win)))
				o.labelByIndex = append(o.labelByIndex, fmt.Sprintf("%s/off%d-30-b64", label, off))
			}
		}
	}
}

func (o *canaryOracle) matchBytesAt(data []byte) (label string, idx, needleLen int, ok bool) {
	if len(data) == 0 {
		return "", -1, 0, false
	}
	for i, needle := range o.rawMarkers {
		if len(needle) > 0 {
			if pos := bytes.Index(data, needle); pos >= 0 {
				return o.labelByIndex[i], pos, len(needle), true
			}
		}
	}
	return "", -1, 0, false
}

func (o *canaryOracle) MatchBytes(data []byte) (string, bool) {
	label, _, _, ok := o.matchBytesAt(data)
	return label, ok
}

func (o *canaryOracle) checkBytes(sinkName string, data []byte) error {
	if matched, idx, needleLen, ok := o.matchBytesAt(data); ok {
		lo := max(0, idx-64)
		hi := min(len(data), idx+needleLen+64)
		return fmt.Errorf("SINK LEAK in %s: matched forbidden marker %q (offset=%d dataLen=%d ctx=%q)", sinkName, matched, idx, len(data), string(data[lo:hi]))
	}
	return nil
}

func (o *canaryOracle) AssertCleanBytes(t *testing.T, sinkName string, data []byte) {
	t.Helper()
	if err := o.checkBytes(sinkName, data); err != nil {
		t.Fatal(err)
	}
}

func (o *canaryOracle) AssertDetectsJSON(t *testing.T, caseName string, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %s for oracle self-check: %v", caseName, err)
	}
	if _, ok := o.MatchBytes(raw); !ok {
		t.Fatalf("ORACLE FALSE NEGATIVE in %s: failed to detect injected secret in JSON payload", caseName)
	}
}

func (o *canaryOracle) AssertCleanString(t *testing.T, sinkName, text string) {
	t.Helper()
	o.AssertCleanBytes(t, sinkName, []byte(text))
}

func (o *canaryOracle) checkJSON(sinkName string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("marshal %s for leak scan: %w", sinkName, err)
	}
	return o.checkBytes(sinkName, raw)
}

func (o *canaryOracle) AssertCleanJSON(t *testing.T, sinkName string, v any) {
	t.Helper()
	if err := o.checkJSON(sinkName, v); err != nil {
		t.Fatal(err)
	}
}

// paillierSecretLowerHalf returns the private-factor-dependent lower suffix of
// Paillier Lambda = (N - (p+q-1)) / gcd(p-1, q-1) past the upper half where
// Lambda aligns with N >> log2(gcd(p-1, q-1)) whenever gcd(p-1, q-1) is a
// small power of 2 (notably gcd=4 -> (N>>2)==Lambda across the top ~191 bytes,
// causing Lambda[1:31] base64 /off1-30-b64 to match public base64(N)[1:41]).
func paillierSecretLowerHalf(lambda []byte) []byte {
	off := len(lambda)/2 + 16
	if rem := off % 3; rem != 0 {
		off += 3 - rem
	}
	if off >= len(lambda) {
		return nil
	}
	return lambda[off:]
}

func registerSealedAccordNonModulusCanaries(o *canaryOracle, mu, recKey, lambdaLow []byte) {
	o.AddBytes("paillier_lambda_low", lambdaLow)
	o.AddBytes("paillier_mu", mu)
	o.AddBytes("recording_key", recKey)
	o.AddString("opening_v1", canaryOpeningV1)
	o.AddString("opening_v2", canaryOpeningV2)
	o.AddString("opening_v3", canaryOpeningV3)
	o.AddString("veto_reason", canaryVetoReason)
	o.AddString("expired_opening", canaryExpiredOpen)
}

// checkTwoPhaseSealedBundleLeak audits a TwoPhaseSealedAccordBundle without
// weakening canaryOracle.AddBytes prefix/offset windows:
//  1. Verifies Spec.PaillierPublicKey matches the public modulus N verbatim.
//  2. Scans the unredacted bundle with unredactedOracle (full-length Lambda,
//     30-byte-windowed private lower-half Lambda_low, Mu, keys, and openings).
//  3. Zeros only Spec.PaillierPublicKey on a shallow copy and scans every
//     remaining bundle field with fullOracle (full Lambda MSB+offset windows).
func checkTwoPhaseSealedBundleLeak(
	sinkName string,
	bundle nex.TwoPhaseSealedAccordBundle,
	state nex.SealedTallyPrivateState,
	fullOracle *canaryOracle,
	unredactedOracle *canaryOracle,
) error {
	if len(state.N) == 0 || !bytes.Equal(bundle.Spec.PaillierPublicKey, state.N) {
		return fmt.Errorf("SINK LEAK in %s: Spec.PaillierPublicKey mismatch vs public modulus N (got len=%d want len=%d)",
			sinkName, len(bundle.Spec.PaillierPublicKey), len(state.N))
	}
	if err := unredactedOracle.checkJSON(sinkName+"/unredacted", bundle); err != nil {
		return err
	}
	withoutModulus := bundle
	withoutModulus.Spec.PaillierPublicKey = nil
	return fullOracle.checkJSON(sinkName+"/non-modulus-fields", withoutModulus)
}

func assertCleanTwoPhaseSealedBundle(
	t *testing.T,
	sinkName string,
	bundle nex.TwoPhaseSealedAccordBundle,
	state nex.SealedTallyPrivateState,
	fullOracle *canaryOracle,
	unredactedOracle *canaryOracle,
) {
	t.Helper()
	if err := checkTwoPhaseSealedBundleLeak(sinkName, bundle, state, fullOracle, unredactedOracle); err != nil {
		t.Fatal(err)
	}
}

func (o *canaryOracle) AssertCleanTokens(t *testing.T, sinkName string, tokens []uint16) {
	t.Helper()
	if len(tokens) == 0 {
		return
	}
	be := make([]byte, 2*len(tokens))
	le := make([]byte, 2*len(tokens))
	for i, tok := range tokens {
		binary.BigEndian.PutUint16(be[2*i:], tok)
		binary.LittleEndian.PutUint16(le[2*i:], tok)
	}
	o.AssertCleanBytes(t, sinkName+"[tokens-be]", be)
	o.AssertCleanBytes(t, sinkName+"[tokens-le]", le)
	if decoded, err := coordination.Decode(tokens); err == nil {
		o.AssertCleanBytes(t, sinkName+"[tokens-decoded]", decoded)
	}
}

func (o *canaryOracle) AssertCleanFrames(t *testing.T, sinkName string, frames []farirecord.Frame) {
	t.Helper()
	for i, f := range frames {
		label := fmt.Sprintf("%s[seq=%d op=%s idx=%d]", sinkName, f.Sequence, f.Op, i)
		o.AssertCleanJSON(t, label, f)
		o.AssertCleanTokens(t, label, f.Tokens)
	}
}

// --- Synchronized log + slog spy and lsclient.API wake spy ---

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buf.Bytes())
}

func captureLogs(t *testing.T) *syncBuffer {
	t.Helper()
	buf := &syncBuffer{}
	origLogOut := log.Writer()
	origSlog := slog.Default()
	log.SetOutput(buf)
	slog.SetDefault(slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() {
		log.SetOutput(origLogOut)
		slog.SetDefault(origSlog)
	})
	return buf
}

type leakSpyLS struct {
	mu      sync.Mutex
	nextID  int
	started []lsclient.StartCascadeParams
	sent    []lsclient.SendMessageParams
}

func (s *leakSpyLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{
		{Label: "Gemini Flash Lite", ModelEnum: "MODEL_GEMINI_FLASH_LITE"},
		{Label: "Gemini Pro Max", ModelEnum: "MODEL_GEMINI_PRO_MAX"},
	}, nil
}

func (s *leakSpyLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_FLASH_LITE", Label: q}, nil
}

func (s *leakSpyLS) StartCascade(_ context.Context, p lsclient.StartCascadeParams) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	s.started = append(s.started, p)
	return fmt.Sprintf("conv-leak-spy-%d-%s", s.nextID, p.AgentName), nil
}

func (s *leakSpyLS) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, p)
	return nil
}

func (s *leakSpyLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return true, nil
}

func (s *leakSpyLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}

func (s *leakSpyLS) GetCascadeTrajectory(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	return &lsclient.TrajectorySnapshot{CascadeID: cid}, nil
}

func (s *leakSpyLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}

func (s *leakSpyLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}

func (s *leakSpyLS) CancelCascadeInvocation(context.Context, string, bool) error { return nil }

func (s *leakSpyLS) SnapshotPayloads() ([]lsclient.StartCascadeParams, []lsclient.SendMessageParams) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.started), slices.Clone(s.sent)
}

// --- Shared 3072-bit real crypto fixtures (generated once per test binary) ---

var (
	paillier3072Once  sync.Once
	paillier3072State nex.SealedTallyPrivateState
	paillier3072Err   error

	threshold3072Once sync.Once
	threshold3072Dist *nex.ThresholdKeyDistribution
	threshold3072Err  error
)

func hasNonZeroByte(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return true
		}
	}
	return false
}

// assertNonZeroCanarySecret verifies secret byte material (and its 30-byte
// base64-aligned oracle windows) has not been zeroed/wiped before registering
// derived canaries with canaryOracle.
func assertNonZeroCanarySecret(t *testing.T, label string, secret []byte) {
	t.Helper()
	if len(secret) == 0 || !hasNonZeroByte(secret) {
		t.Fatalf("canary secret %q is empty or all-zero (len=%d)", label, len(secret))
	}
	const alignedWindow = 30
	if len(secret) >= alignedWindow {
		for _, off := range []int{0, 1, 2} {
			if len(secret) >= off+alignedWindow && !hasNonZeroByte(secret[off:off+alignedWindow]) {
				t.Fatalf("canary secret %q window [%d:%d] is all-zero before oracle registration", label, off, off+alignedWindow)
			}
		}
	}
}

func cloneSealedTallyPrivateState(st nex.SealedTallyPrivateState) nex.SealedTallyPrivateState {
	return nex.SealedTallyPrivateState{
		Version: st.Version,
		N:       slices.Clone(st.N),
		Lambda:  slices.Clone(st.Lambda),
		Mu:      slices.Clone(st.Mu),
	}
}

func sharedPaillier3072State(t *testing.T) nex.SealedTallyPrivateState {
	t.Helper()
	paillier3072Once.Do(func() {
		tk, err := nex.NewSealedTallyKey(3072)
		if err != nil {
			paillier3072Err = err
			return
		}
		paillier3072State, paillier3072Err = tk.ExportPrivateState()
	})
	if paillier3072Err != nil {
		t.Fatalf("generate 3072-bit Paillier key: %v", paillier3072Err)
	}
	// Return defensive clones so caller slice mutation cannot alias paillier3072State.
	cloned := cloneSealedTallyPrivateState(paillier3072State)
	assertNonZeroCanarySecret(t, "shared_paillier_lambda", cloned.Lambda)
	assertNonZeroCanarySecret(t, "shared_paillier_mu", cloned.Mu)
	return cloned
}

func installFastRealPaillier3072(t *testing.T) nex.SealedTallyPrivateState {
	t.Helper()
	st := sharedPaillier3072State(t)
	v3.ConfigurePaillierForTesting(2, 1, func() (*nex.SealedTallyKey, error) {
		return nex.RestoreSealedTallyKey(st)
	})
	return st
}

func sharedThreshold3072Dist(t *testing.T) *nex.ThresholdKeyDistribution {
	t.Helper()
	v3.SuppressThresholdRefillForTesting(3072, 2, 3)
	threshold3072Once.Do(func() {
		pubs := make([]nex.Public, 3)
		for i := range pubs {
			id, err := nex.NewIdentity()
			if err != nil {
				threshold3072Err = err
				return
			}
			pub, err := id.Public()
			if err != nil {
				threshold3072Err = err
				return
			}
			pubs[i] = pub
		}
		threshold3072Dist, threshold3072Err = nex.NewThresholdKeyDistribution(3072, 2, pubs)
	})
	if threshold3072Err != nil {
		t.Fatalf("NewThresholdKeyDistribution(3072,2,3): %v", threshold3072Err)
	}
	return threshold3072Dist
}

// --- Recording policy & transcript helpers ---

func isolateRecordingEnv(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, ".config"))
	t.Setenv("NECTERE_DISABLE_TRANSCRIPT_ARCHIVE", "1")
	t.Setenv("NECTERE_STORE_BACKEND", "sqlite")
	return home
}

func provisionPolicyAndRecorder(
	t *testing.T,
	dataDir, keyDir, id string,
	instructions, privateExchanges bool,
) (*farirecord.Recorder, recordpolicy.Policy, []byte, []byte, string) {
	t.Helper()
	keyPath := filepath.Join(keyDir, id+".key")
	policyPath, err := recordpolicy.Create(id, keyPath, instructions, privateExchanges)
	if err != nil {
		t.Fatalf("recordpolicy.Create(%s): %v", id, err)
	}
	rawKeyB64, err := os.ReadFile(keyPath)
	if err != nil {
		t.Fatalf("read key file: %v", err)
	}
	key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(rawKeyB64)))
	if err != nil || len(key) != 32 {
		t.Fatalf("invalid key bytes: len=%d err=%v", len(key), err)
	}
	pol, err := recordpolicy.Load(id)
	if err != nil {
		t.Fatalf("recordpolicy.Load(%s): %v", id, err)
	}
	if !pol.Matches(key) {
		t.Fatalf("loaded policy does not match provisioned key")
	}
	if pol.Allows(false) != instructions || pol.Allows(true) != privateExchanges {
		t.Fatalf("unexpected policy grants: instructions=%v private=%v", pol.Allows(false), pol.Allows(true))
	}
	rec := farirecord.New(dataDir)
	t.Cleanup(rec.Close)
	rec.SetPolicy(func(targetID string, private bool) bool {
		if targetID != id {
			return false
		}
		cur, loadErr := recordpolicy.Load(targetID)
		return loadErr == nil && cur.Allows(private)
	})
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		t.Fatalf("rand salt: %v", err)
	}
	ctxFrame := farirecord.Frame{
		At:     time.Now().UnixMilli(),
		Build:  "custody-leak-test",
		Policy: pol.Digest(),
		Config: pol.Source(),
	}
	if err := rec.StartWithContext(id, key, salt, ctxFrame); err != nil {
		t.Fatalf("StartWithContext(%s): %v", id, err)
	}
	return rec, pol, key, salt, policyPath
}

func readAllFrames(t *testing.T, rec *farirecord.Recorder, id string, key []byte) []farirecord.Frame {
	t.Helper()
	var all []farirecord.Frame
	for {
		page, more, err := rec.Read(id, key, len(all))
		if err != nil {
			t.Fatalf("rec.Read(%s, after=%d): %v", id, len(all), err)
		}
		all = append(all, page...)
		if !more {
			return all
		}
	}
}

func waitForFramesMatching(t *testing.T, rec *farirecord.Recorder, id string, key []byte, desc string, pred func([]farirecord.Frame) bool) []farirecord.Frame {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		frames := readAllFrames(t, rec, id, key)
		if pred(frames) {
			return frames
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s (got %d frames)", desc, len(frames))
		}
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		rec.WaitChange(ctx, id, len(frames))
		cancel()
	}
}

func recordingFilePath(dataDir, id string) string {
	sum := sha256.Sum256([]byte(id))
	return filepath.Join(dataDir, "fari-recordings", fmt.Sprintf("%x.nfr", sum))
}

func newIdentityPair(t *testing.T) (nex.Identity, nex.Public) {
	t.Helper()
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("nex.NewIdentity: %v", err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatalf("id.Public: %v", err)
	}
	return id, pub
}

func setupRecordedSwarm(t *testing.T, instructions, privateExchanges bool, voters ...string) (
	mgr *swarm.Manager,
	ls *leakSpyLS,
	rec *farirecord.Recorder,
	pol recordpolicy.Policy,
	key, salt []byte,
	policyPath string,
	swarmID string,
	coordConv string,
	convs map[string]string,
	dataDir string,
) {
	t.Helper()
	home := isolateRecordingEnv(t)
	dataDir = t.TempDir()
	ls = &leakSpyLS{}
	var err error
	mgr, err = swarm.NewManager(ls, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)
	mgr.SetTimingForTests(time.Hour, 5*time.Millisecond)

	coordConv = canaryCoordConv
	autoDispatchFalse := false
	snap, err := mgr.InitSwarm(t.Context(), swarm.InitSwarmRequest{
		Title:             "Custody sink leak test",
		GoalPurpose:       canarySwarmGoal,
		CoordinatorConvID: coordConv,
		AutoDispatch:      &autoDispatchFalse,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	swarmID = snap.SwarmID

	convs = make(map[string]string, len(voters))
	for _, name := range voters {
		mem, err := mgr.SpawnMember(t.Context(), swarm.SpawnMemberRequest{
			SwarmID:      swarmID,
			CallerConvID: coordConv,
			Name:         name,
			Role:         swarm.RoleVerifier,
			Model:        "flash-lite",
			StartParked:  true,
			Brief:        "verifier for custody sink leak test",
		})
		if err != nil {
			t.Fatalf("SpawnMember(%s): %v", name, err)
		}
		convs[name] = mem.ConversationID
	}

	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		Name:         "t_sensitive_meta",
		Purpose:      canaryTaskPurpose,
		ReadOnly:     true,
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}

	rec, pol, key, salt, policyPath = provisionPolicyAndRecorder(t, dataDir, home, swarmID, instructions, privateExchanges)
	mgr.SetFariRecorder(rec)
	mgr.CaptureFariState(swarmID)
	return
}

// TestCustodyPreTokenizationGateBlocksPrivateMarkersAndAllowsPublicProjections
// proves that synthetic private dealer, share, opening, and handle markers are
// blocked BEFORE tokenization, Fari signing, recording, or WAV/audio emission
// even with private_exchanges=true enabled, while allowlisted public projections
// and peer Fari exchanges pass cleanly end-to-end.
func TestCustodyPreTokenizationGateBlocksPrivateMarkersAndAllowsPublicProjections(t *testing.T) {
	home := isolateRecordingEnv(t)
	logBuf := captureLogs(t)
	dataDir := t.TempDir()
	const swarmID = "swm-custody-pretoken-gate"

	rec, pol, key, _, policyPath := provisionPolicyAndRecorder(t, dataDir, home, swarmID, true, true)
	if !rec.Enabled(swarmID) || !rec.PrivateEnabled(swarmID) {
		t.Fatalf("expected both instruction and private_exchanges recording enabled")
	}

	senderID, senderPub := newIdentityPair(t)
	_, recipPub := newIdentityPair(t)
	bundleHash := nex.Hash("custody-pretoken-bundle")
	fariSender, err := fari.NewV1("call-pretoken-gate", bundleHash, senderPub, recipPub)
	if err != nil {
		t.Fatalf("fari.NewV1(sender): %v", err)
	}
	fariRecip, err := fari.NewV1("call-pretoken-gate", bundleHash, senderPub, recipPub)
	if err != nil {
		t.Fatalf("fari.NewV1(recip): %v", err)
	}

	wavSpy := &wavSinkSpy{}
	gate := &preTokenizationDeliveryGate{
		swarmID:      swarmID,
		callID:       "coord-pretoken-gate",
		sender:       senderID,
		senderPub:    senderPub,
		recipientPub: recipPub,
		fariSender:   fariSender,
		fariRecip:    fariRecip,
		recorder:     rec,
		wavSink:      wavSpy,
	}

	oracle := newCanaryOracle()
	oracle.AddString("dealer_prime", canaryDealerPrime)
	oracle.AddString("dealer_lambda", canaryDealerLambda)
	oracle.AddString("share_scalar", canaryShareScalar)
	oracle.AddString("share_lease", canaryShareLease)
	oracle.AddString("opening_r", canaryOpeningR)
	oracle.AddString("opening_v1", canaryOpeningV1)
	oracle.AddString("veto_reason", canaryVetoReason)
	oracle.AddString("handle_scope", canaryHandleScope)
	oracle.AddString("handle_tally", canaryHandleTally)
	oracle.AddBytes("recording_key", key)

	// 1. Verify custody carriers self-redact on fmt formatting and fail closed on
	// JSON/text marshaling (matching fari.custody/1 handle contract).
	carriers := []struct {
		name string
		val  any
	}{
		{"dealer_prime", dealerSecretCanary{raw: canaryDealerPrime}},
		{"dealer_lambda", dealerSecretCanary{raw: canaryDealerLambda}},
		{"share_scalar", shareLeaseCanary{raw: canaryShareScalar}},
		{"share_lease", shareLeaseCanary{raw: canaryShareLease}},
		{"opening_r", ballotOpeningCanary{raw: canaryOpeningR}},
		{"opening_v1", ballotOpeningCanary{raw: canaryOpeningV1}},
		{"handle_scope", custodyHandleCanary{raw: canaryHandleScope}},
		{"handle_tally", custodyHandleCanary{raw: canaryHandleTally}},
	}
	for _, c := range carriers {
		for _, verb := range []string{"%s", "%v", "%+v", "%#v"} {
			rendered := fmt.Sprintf(verb, c.val)
			if rendered != custodyRedactedText {
				t.Fatalf("%s formatted with %s = %q, want %q", c.name, verb, rendered, custodyRedactedText)
			}
			oracle.AssertCleanString(t, "fmt/"+c.name+"/"+verb, rendered)
		}
		if raw, err := json.Marshal(c.val); err == nil || len(raw) != 0 {
			t.Fatalf("%s unexpectedly marshaled to JSON: %q (err=%v)", c.name, raw, err)
		} else {
			oracle.AssertCleanString(t, "json-err/"+c.name, err.Error())
		}
	}

	// 2. Submit every private custody marker (directly, wrapped in maps, and
	// smuggled inside sealed-vote projections) into the pre-tokenization gate.
	// Every attempt must fail BEFORE tokenization, signing, recording, or WAV.
	blockedCases := []struct {
		name string
		item any
	}{
		{"direct_dealer_prime", dealerSecretCanary{raw: canaryDealerPrime}},
		{"direct_dealer_lambda", dealerSecretCanary{raw: canaryDealerLambda}},
		{"direct_share_scalar", shareLeaseCanary{raw: canaryShareScalar}},
		{"direct_share_lease", shareLeaseCanary{raw: canaryShareLease}},
		{"direct_opening_r", ballotOpeningCanary{raw: canaryOpeningR}},
		{"direct_handle_scope", custodyHandleCanary{raw: canaryHandleScope}},
		{"direct_handle_tally", custodyHandleCanary{raw: canaryHandleTally}},
		{"nested_extra_dealer", allowlistedProjection{Op: "custody_status_reply", Extra: map[string]any{"payload": dealerSecretCanary{raw: canaryDealerPrime}}}},
		{"nested_extra_share", allowlistedProjection{Op: "fari_request", Private: true, Extra: map[string]any{"payload": shareLeaseCanary{raw: canaryShareLease}}}},
		{"nested_extra_opening", allowlistedProjection{Op: "accord_resolve", Extra: map[string]any{"blinding": canaryOpeningR}}},
		{"nested_extra_handle", allowlistedProjection{Op: "custody_status_reply", Extra: map[string]any{"slot_id": canaryHandleScope}}},
		{"sealed_vote_with_option", allowlistedProjection{Op: "accord_vote", GateID: "g1", Privacy: string(swarm.BallotPrivacyTwoPhaseSealed), Option: "opt_a"}},
		{"sealed_vote_with_rationale", allowlistedProjection{Op: "accord_vote", GateID: "g1", Privacy: string(swarm.BallotPrivacyThresholdPaillier), Text: canaryOpeningV1}},
		{"raw_private_state_struct", nex.SealedTallyPrivateState{Version: 1, Lambda: []byte(canaryDealerLambda), Mu: []byte(canaryDealerPrime)}},
	}
	for _, tc := range blockedCases {
		_, err := gate.Deliver(tc.item)
		if !errors.Is(err, errBlockedBeforeTokenization) {
			t.Fatalf("blocked case %s: got err=%v, want errBlockedBeforeTokenization", tc.name, err)
		}
		oracle.AssertCleanString(t, "gate-error/"+tc.name, err.Error())
		slog.Warn("custody projection blocked", "case", tc.name, "class", telemetry.ClassifyMCPError(err))
		log.Printf("[custody] rejected %s: %v", tc.name, err)
	}

	if gate.tokenizeCalls.Load() != 0 || gate.signCalls.Load() != 0 || gate.captureCalls.Load() != 0 || wavSpy.Calls() != 0 {
		t.Fatalf("private markers reached downstream sinks before blocking: tokenize=%d sign=%d capture=%d wav=%d",
			gate.tokenizeCalls.Load(), gate.signCalls.Load(), gate.captureCalls.Load(), wavSpy.Calls())
	}
	if gate.blockedCalls.Load() != int64(len(blockedCases)) {
		t.Fatalf("expected %d blocked calls, got %d", len(blockedCases), gate.blockedCalls.Load())
	}

	// 3. Confirm positive allowlisted public & private-exchange delivery still
	// passes cleanly through tokenization, signing, encrypted recording, and WAV.
	allowedCases := []allowlistedProjection{
		{Op: "accord_vote", GateID: "g_pub", Privacy: string(nex.BallotPrivacyPublic), Option: "opt_a", Text: canaryPublicRatOK},
		{Op: "accord_vote", GateID: "g_sealed", Privacy: string(swarm.BallotPrivacyTwoPhaseSealed)},
		{Op: "accord_resolve", GateID: "g_sealed", Phase: string(nex.AccordPhaseDecided), Winner: "opt_a"},
		{Op: "custody_status_reply", GateID: "g_sealed", Status: "verified_offline"},
		{Op: "fari_request", GateID: "g_sealed", Text: canaryPeerFariMsgOK, Private: true},
	}
	for _, ac := range allowedCases {
		f, err := gate.Deliver(ac)
		if err != nil {
			t.Fatalf("allowlisted delivery %s failed: %v", ac.Op, err)
		}
		if len(f.Tokens) == 0 {
			t.Fatalf("allowlisted delivery %s produced empty Fari tokens", ac.Op)
		}
	}
	if gate.tokenizeCalls.Load() != int64(len(allowedCases)) || gate.captureCalls.Load() != int64(len(allowedCases)) || wavSpy.Calls() != len(allowedCases) {
		t.Fatalf("allowlisted sink counts mismatch: tokenize=%d capture=%d wav=%d want=%d",
			gate.tokenizeCalls.Load(), gate.captureCalls.Load(), wavSpy.Calls(), len(allowedCases))
	}

	rec.Stop(swarmID)

	// 4. Verify encrypted transcript integrity, zero plaintext on disk, and zero
	// private marker leaks across every sink.
	count, root, err := rec.Verify(swarmID, key)
	if err != nil {
		t.Fatalf("rec.Verify: %v", err)
	}
	frames := readAllFrames(t, rec, swarmID, key)
	// Expected: recording_start + len(allowedCases) + recording_stop.
	wantFrames := len(allowedCases) + 2
	if count != wantFrames || len(frames) != wantFrames || frames[len(frames)-1].Hash != root {
		t.Fatalf("unexpected frame count/root: verify=%d read=%d want=%d", count, len(frames), wantFrames)
	}
	oracle.AssertCleanFrames(t, "pretoken/transcript", frames)

	var sawPublicRat, sawSealedIntent, sawPeerFari bool
	for _, f := range frames {
		if len(f.Tokens) > 0 {
			decoded, decErr := coordination.Decode(f.Tokens)
			if decErr != nil {
				t.Fatalf("coordination.Decode(op=%s): %v", f.Op, decErr)
			}
			if string(decoded) != f.Payload {
				t.Fatalf("decoded token payload mismatch for op=%s", f.Op)
			}
		}
		if f.Op == "accord_vote" && strings.Contains(f.Payload, canaryPublicRatOK) {
			sawPublicRat = true
		}
		if f.Op == "accord_vote" && strings.Contains(f.Payload, string(swarm.BallotPrivacyTwoPhaseSealed)) {
			sawSealedIntent = true
		}
		if f.Op == "nex_fari" && strings.Contains(f.Payload, canaryPeerFariMsgOK) {
			sawPeerFari = true
		}
	}
	if !sawPublicRat || !sawSealedIntent || !sawPeerFari {
		t.Fatalf("missing positive allowlisted deliveries: pub=%v sealedIntent=%v peerFari=%v", sawPublicRat, sawSealedIntent, sawPeerFari)
	}

	for i, pkt := range wavSpy.Packets() {
		oracle.AssertCleanTokens(t, fmt.Sprintf("wav[%d]", i), pkt)
	}

	// On-disk encrypted .nfr log must leak neither private canaries nor public plaintext nor key.
	diskBytes, err := os.ReadFile(recordingFilePath(dataDir, swarmID))
	if err != nil {
		t.Fatalf("read encrypted .nfr file: %v", err)
	}
	oracle.AssertCleanBytes(t, "nfr-disk", diskBytes)
	for _, plain := range [][]byte{[]byte(canaryPublicRatOK), []byte(canaryPeerFariMsgOK)} {
		if bytes.Contains(diskBytes, plain) {
			t.Fatalf("plaintext %q appeared unencrypted in .nfr transcript file", plain)
		}
	}

	// Recording policy file, Status projection, and logs must remain leak-free.
	polBytes, err := os.ReadFile(policyPath)
	if err != nil {
		t.Fatalf("read policy file: %v", err)
	}
	oracle.AssertCleanBytes(t, "recordpolicy-file", polBytes)
	oracle.AssertCleanString(t, "recordpolicy-source", pol.Source())

	st, err := rec.Status(swarmID)
	if err != nil {
		t.Fatalf("rec.Status: %v", err)
	}
	oracle.AssertCleanJSON(t, "farirecord-status", st)
	oracle.AssertCleanBytes(t, "logs", logBuf.Bytes())
}

// TestLiveRecordingEnabled_V3TwoPhaseSealedAndPublicAccord_ZeroLeak exercises a
// live swarm.Manager with recordpolicy(instructions=true, private_exchanges=true)
// across public voting, peer nex_fari turns, 3072-bit V3 two_phase_sealed
// Accords (dynamic proposals, freeze, sealed ballots, rejected veto, resolution,
// offline verification), and expired V3 sealed Accords.
func TestLiveRecordingEnabled_V3TwoPhaseSealedAndPublicAccord_ZeroLeak(t *testing.T) {
	if !link.Available {
		t.Skip("in-process Comlink handset unavailable in google3 builds")
	}
	logBuf := captureLogs(t)
	paillierState := installFastRealPaillier3072(t)

	mgr, ls, rec, pol, key, _, policyPath, sid, coordConv, convs, dataDir := setupRecordedSwarm(t, true, true, "v1", "v2", "v3")
	if !rec.Enabled(sid) || !rec.PrivateEnabled(sid) {
		t.Fatal("expected instruction + private_exchanges recording enabled on swarm")
	}

	// Build strict oracle covering real 3072-bit Lambda/Mu, recording key,
	// synthetic private ballot openings, rejected veto reason, and expired opening.
	// Note: canaryOpeningV1..V3 are also checked separately before vs after tally
	// because AccordRecord.ReleasedRationales intentionally publishes anonymous
	// rationales post-tally while NEVER entering Fari tokens, recordings, board,
	// wakes, logs, or offline proof bundles.
	// Regression guard: ensure Paillier private state bytes remain non-zero across
	// oracle registration and after RestoreSealedTallyKey + Wipe lifecycle.
	assertNonZeroCanarySecret(t, "paillier_lambda", paillierState.Lambda)
	assertNonZeroCanarySecret(t, "paillier_mu", paillierState.Mu)
	lambdaLow := paillierSecretLowerHalf(paillierState.Lambda)
	assertNonZeroCanarySecret(t, "paillier_lambda_low", lambdaLow)
	probeKey, err := nex.RestoreSealedTallyKey(paillierState)
	if err != nil {
		t.Fatalf("RestoreSealedTallyKey probe: %v", err)
	}
	probeKey.Wipe()
	assertNonZeroCanarySecret(t, "paillier_lambda/post-restore-wipe", paillierState.Lambda)
	assertNonZeroCanarySecret(t, "paillier_mu/post-restore-wipe", paillierState.Mu)

	alwaysForbidden := newCanaryOracle()
	alwaysForbidden.AddBytes("paillier_lambda", paillierState.Lambda)
	alwaysForbidden.AddBytes("paillier_lambda_low", lambdaLow)
	alwaysForbidden.AddBytes("paillier_mu", paillierState.Mu)
	alwaysForbidden.AddBytes("recording_key", key)
	alwaysForbidden.AddString("veto_reason", canaryVetoReason)
	alwaysForbidden.AddString("expired_opening", canaryExpiredOpen)

	neverInTokensOrWire := newCanaryOracle()
	neverInTokensOrWire.AddBytes("paillier_lambda", paillierState.Lambda)
	registerSealedAccordNonModulusCanaries(neverInTokensOrWire, paillierState.Mu, key, lambdaLow)

	bundleUnredactedOracle := newCanaryOracle()
	bundleUnredactedOracle.addFullLengthBytes("paillier_lambda", paillierState.Lambda)
	registerSealedAccordNonModulusCanaries(bundleUnredactedOracle, paillierState.Mu, key, lambdaLow)

	// Oracle falsification self-check: prove all oracles actually catch
	// JSON/Base64-serialized 3072-bit Lambda/Mu (~384 bytes), lower-half Lambda,
	// and recording key across direct and offset-shifted byte embeddings.
	for name, o := range map[string]*canaryOracle{
		"alwaysForbidden":        alwaysForbidden,
		"neverInTokensOrWire":    neverInTokensOrWire,
		"bundleUnredactedOracle": bundleUnredactedOracle,
	} {
		o.AssertDetectsJSON(t, name+"/paillier-private-state", paillierState)
		o.AssertDetectsJSON(t, name+"/lambda-only", struct{ Lambda []byte }{Lambda: paillierState.Lambda})
		o.AssertDetectsJSON(t, name+"/lambda-low", struct{ LambdaLow []byte }{LambdaLow: lambdaLow})
		o.AssertDetectsJSON(t, name+"/lambda-low-off1", struct{ Blob []byte }{Blob: append([]byte{0xaa}, lambdaLow...)})
		o.AssertDetectsJSON(t, name+"/mu-only", struct{ Mu []byte }{Mu: paillierState.Mu})
		o.AssertDetectsJSON(t, name+"/lambda-off1", struct{ Blob []byte }{Blob: append([]byte{0xaa}, paillierState.Lambda...)})
		o.AssertDetectsJSON(t, name+"/mu-off2", struct{ Blob []byte }{Blob: append([]byte{0xaa, 0xbb}, paillierState.Mu...)})
		o.AssertDetectsJSON(t, name+"/recording-key", struct{ Key []byte }{Key: key})
	}

	stateCheckpointOracle := newCanaryOracle()
	stateCheckpointOracle.AddString("swarm_goal", canarySwarmGoal)
	stateCheckpointOracle.AddString("task_purpose", canaryTaskPurpose)
	stateCheckpointOracle.AddString("coord_conv", canaryCoordConv)
	for name, cid := range convs {
		stateCheckpointOracle.AddString("conv_"+name, cid)
	}

	beforeTel := telemetry.Default().Nexum.Snapshot()
	autoFalse := false

	// --- Phase A: Positive Public Accord delivery ---
	if _, err := mgr.OpenAccord(swarm.OpenAccordRequest{
		SwarmID:              sid,
		CallerConvID:         coordConv,
		GateID:               "g_public_pos",
		Purpose:              "Public baseline decision",
		Privacy:              nex.BallotPrivacyPublic,
		AllowProposals:       true,
		RequireProposalClose: true,
		AutoResolve:          &autoFalse,
		Voters:               []string{"v1", "v2"},
		Options:              []swarm.AccordOptionSpec{{ID: "opt_keep", Title: "Keep"}},
	}); err != nil {
		t.Fatalf("OpenAccord(public): %v", err)
	}
	if _, err := mgr.ProposeAccordOption(swarm.ProposeOptionRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_public_pos",
		Option: swarm.AccordOptionSpec{ID: "opt_ship", Title: "Ship"},
	}); err != nil {
		t.Fatalf("ProposeAccordOption(public): %v", err)
	}
	if _, err := mgr.CloseAccordProposals(swarm.CloseProposalsRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_public_pos",
	}); err != nil {
		t.Fatalf("CloseAccordProposals(public): %v", err)
	}
	for _, voter := range []string{"v1", "v2"} {
		if _, err := mgr.CastAccordBallot(swarm.CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[voter], GateID: "g_public_pos",
			OptionID: "opt_ship", Rationale: canaryPublicRatOK,
		}); err != nil {
			t.Fatalf("CastAccordBallot(public %s): %v", voter, err)
		}
	}
	if _, err := mgr.ResolveAccord(swarm.ResolveAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_public_pos", Reason: "settle public",
	}); err != nil {
		t.Fatalf("ResolveAccord(public): %v", err)
	}

	// --- Phase B: Positive peer nex_fari turn with private_exchanges=true ---
	if _, err := mgr.Fari(t.Context(), sid, convs["v1"], swarm.FariRequest{
		Action: "send", Peer: "v2", Kind: "say", Text: canaryPeerFariMsgOK,
	}); err != nil {
		t.Fatalf("mgr.Fari(send): %v", err)
	}

	// --- Phase C: V3 3072-bit two_phase_sealed Accord ---
	if _, err := mgr.OpenAccord(swarm.OpenAccordRequest{
		SwarmID:              sid,
		CallerConvID:         coordConv,
		GateID:               "g_v3_sealed",
		Purpose:              "V3 two-phase sealed custody test",
		Privacy:              swarm.BallotPrivacyTwoPhaseSealed,
		PaillierBits:         3072,
		AllowProposals:       true,
		RequireProposalClose: true,
		AutoResolve:          &autoFalse,
		Voters:               []string{"v1", "v2", "v3"},
		BallotMode:           nex.BallotSingleChoice,
		Options:              []swarm.AccordOptionSpec{{ID: "opt_alpha", Title: "Alpha"}},
	}); err != nil {
		t.Fatalf("OpenAccord(two_phase_sealed): %v", err)
	}
	if _, err := mgr.ProposeAccordOption(swarm.ProposeOptionRequest{
		SwarmID: sid, CallerConvID: convs["v2"], GateID: "g_v3_sealed",
		Option: swarm.AccordOptionSpec{ID: "opt_beta", Title: "Beta"},
	}); err != nil {
		t.Fatalf("ProposeAccordOption(two_phase_sealed): %v", err)
	}

	// Voting before proposal freeze must fail without leaking rationale canary.
	if _, err := mgr.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_v3_sealed",
		OptionID: "opt_alpha", Rationale: canaryOpeningV1,
	}); err == nil {
		t.Fatal("expected vote before proposal freeze to fail")
	} else {
		neverInTokensOrWire.AssertCleanString(t, "err/vote-before-freeze", err.Error())
	}

	if _, err := mgr.CloseAccordProposals(swarm.CloseProposalsRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_v3_sealed", Reason: "freeze v3 options",
	}); err != nil {
		t.Fatalf("CloseAccordProposals(two_phase_sealed): %v", err)
	}

	// Veto attempt on V3 two_phase_sealed must fail closed BEFORE tokenization and
	// never leak VetoReason or Rationale into error/log/recording/board.
	if _, err := mgr.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_v3_sealed",
		OptionID: "opt_alpha", VetoOptionID: "opt_beta", VetoReason: canaryVetoReason,
		Rationale: canaryOpeningV1,
	}); err == nil {
		t.Fatal("expected V3 blocking veto attempt to fail closed")
	} else {
		neverInTokensOrWire.AssertCleanString(t, "err/rejected-v3-veto", err.Error())
	}

	// Cast 3 real 3072-bit NXOR01 CDS94 sealed ballots with distinct canary openings.
	sealedVotes := []struct {
		voter, opt, opening string
	}{
		{"v1", "opt_alpha", canaryOpeningV1},
		{"v2", "opt_alpha", canaryOpeningV2},
		{"v3", "opt_beta", canaryOpeningV3},
	}
	for _, sv := range sealedVotes {
		if _, err := mgr.CastAccordBallot(swarm.CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[sv.voter], GateID: "g_v3_sealed",
			OptionID: sv.opt, Rationale: sv.opening,
		}); err != nil {
			t.Fatalf("CastAccordBallot(two_phase_sealed %s): %v", sv.voter, err)
		}
	}

	// --- Visibility invariant BEFORE resolution: zero openings/choices/rationales ---
	midFrames := waitForFramesMatching(t, rec, sid, key, "3 sealed accord_vote frames", func(fs []farirecord.Frame) bool {
		n := 0
		for _, f := range fs {
			if f.Op == "accord_vote" && strings.Contains(f.Payload, `"g_v3_sealed"`) {
				n++
			}
		}
		return n == 3
	})
	neverInTokensOrWire.AssertCleanFrames(t, "pre-resolve/transcript", midFrames)

	midSnap, ok := mgr.GetSwarm(sid)
	if !ok {
		t.Fatal("GetSwarm missing")
	}
	neverInTokensOrWire.AssertCleanJSON(t, "pre-resolve/swarm-snapshot", midSnap)

	midV3Rec, err := mgr.V3Accords().Record(sid, "g_v3_sealed")
	if err != nil {
		t.Fatalf("V3Accords.Record pre-resolve: %v", err)
	}
	neverInTokensOrWire.AssertCleanJSON(t, "pre-resolve/v3-record", midV3Rec)

	midBoard, _, err := mgr.ReadBoard(sid, coordConv, 0, "", "", "g_v3_sealed", 100)
	if err != nil {
		t.Fatalf("ReadBoard pre-resolve: %v", err)
	}
	neverInTokensOrWire.AssertCleanJSON(t, "pre-resolve/board", midBoard)

	// --- Resolve two_phase_sealed Accord & verify offline ---
	resolved, err := mgr.ResolveAccord(swarm.ResolveAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_v3_sealed", Reason: "tally sealed v3",
	})
	if err != nil {
		t.Fatalf("ResolveAccord(two_phase_sealed): %v", err)
	}
	if resolved.Phase != nex.AccordPhaseDecided || resolved.Outcome == nil || resolved.Outcome.WinningOptionID != "opt_alpha" || !resolved.SealedProofOK {
		t.Fatalf("unexpected two_phase_sealed outcome: phase=%s winner=%+v proofOK=%v", resolved.Phase, resolved.Outcome, resolved.SealedProofOK)
	}
	if len(resolved.ReleasedRationales) != 3 {
		t.Fatalf("expected 3 anonymous released rationales, got %d", len(resolved.ReleasedRationales))
	}
	for _, rr := range resolved.ReleasedRationales {
		if rr.Author != "" || rr.Salt != "" || rr.RationaleHash != "" || !rr.Verified {
			t.Fatalf("released rationale leaked author/salt/hash or unverified: %+v", rr)
		}
	}

	singleBundle, err := mgr.V3Accords().ExportBundle(sid, "g_v3_sealed")
	if err != nil {
		t.Fatalf("ExportBundle(g_v3_sealed): %v", err)
	}
	if err := nex.VerifyTwoPhaseSealedAccord(singleBundle); err != nil {
		t.Fatalf("offline VerifyTwoPhaseSealedAccord: %v", err)
	}
	assertCleanTwoPhaseSealedBundle(t, "post-resolve/offline-bundle", singleBundle, paillierState, neverInTokensOrWire, bundleUnredactedOracle)

	// --- Phase D: Expired V3 sealed Accord suppresses opening permanently ---
	if _, err := mgr.OpenAccord(swarm.OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_v3_expired",
		Purpose:      "Expired sealed custody test",
		Privacy:      swarm.BallotPrivacyTwoPhaseSealed,
		PaillierBits: 3072,
		AutoResolve:  &autoFalse,
		Voters:       []string{"v1", "v2"},
		Options:      []swarm.AccordOptionSpec{{ID: "opt_x", Title: "X"}},
	}); err != nil {
		t.Fatalf("OpenAccord(expired): %v", err)
	}
	if _, err := mgr.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_v3_expired",
		OptionID: "opt_x", Rationale: canaryExpiredOpen,
	}); err != nil {
		t.Fatalf("CastAccordBallot(expired): %v", err)
	}
	expRec, err := mgr.ExpireAccord(swarm.ResolveAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_v3_expired", Reason: "deadline reached",
	})
	if err != nil {
		t.Fatalf("ExpireAccord: %v", err)
	}
	if expRec.Phase != nex.AccordPhaseExpired || len(expRec.ReleasedRationales) != 0 {
		t.Fatalf("expired Accord leaked rationales or wrong phase: %+v", expRec)
	}

	if _, err := mgr.FinishSwarm(sid, coordConv, swarm.SwarmStatusCancelled); err != nil {
		t.Fatalf("FinishSwarm: %v", err)
	}
	rec.Stop(sid)

	// --- Full Post-Lifecycle Multi-Sink Audit ---
	verifiedCount, tipRoot, err := rec.Verify(sid, key)
	if err != nil {
		t.Fatalf("rec.Verify: %v", err)
	}
	allFrames := readAllFrames(t, rec, sid, key)
	if verifiedCount != len(allFrames) || len(allFrames) == 0 || allFrames[len(allFrames)-1].Hash != tipRoot {
		t.Fatalf("transcript verification mismatch: verify=%d read=%d", verifiedCount, len(allFrames))
	}
	neverInTokensOrWire.AssertCleanFrames(t, "post-resolve/transcript", allFrames)

	var (
		sawPubVoteToken    bool
		sawPeerFari        bool
		sealedVoteCount    int
		recordingStateSeen bool
	)
	for _, f := range allFrames {
		switch f.Op {
		case "recording_state":
			recordingStateSeen = true
			if len(f.Tokens) != 0 {
				t.Fatalf("recording_state must not carry Fari tokens")
			}
			stateCheckpointOracle.AssertCleanString(t, "recording_state", f.State)
		case "nex_fari":
			if strings.Contains(f.Payload, canaryPeerFariMsgOK) && len(f.Tokens) > 0 {
				sawPeerFari = true
			}
		case "accord_vote":
			decoded, decErr := coordination.Decode(f.Tokens)
			if decErr != nil {
				t.Fatalf("coordination.Decode(accord_vote): %v", decErr)
			}
			if string(decoded) != f.Payload {
				t.Fatalf("accord_vote token decode mismatch")
			}
			var envelope struct {
				Request map[string]any `json:"request"`
			}
			if err := json.Unmarshal(decoded, &envelope); err != nil {
				t.Fatalf("unmarshal accord_vote command: %v", err)
			}
			switch envelope.Request["gate_id"] {
			case "g_public_pos":
				if envelope.Request["option_id"] == "opt_ship" && envelope.Request["rationale"] == canaryPublicRatOK {
					sawPubVoteToken = true
				}
			case "g_v3_sealed", "g_v3_expired":
				sealedVoteCount++
				// Strict allowlist check: sealed accord_vote tokens contain ONLY gate_id + privacy.
				if len(envelope.Request) != 2 || envelope.Request["privacy"] != string(swarm.BallotPrivacyTwoPhaseSealed) {
					t.Fatalf("sealed accord_vote Fari token leaked extra fields: %+v", envelope.Request)
				}
			}
		}
	}
	if !sawPubVoteToken || !sawPeerFari || sealedVoteCount != 4 || !recordingStateSeen {
		t.Fatalf("missing expected positive/sealed frames: pubVote=%v peerFari=%v sealedVotes=%d state=%v",
			sawPubVoteToken, sawPeerFari, sealedVoteCount, recordingStateSeen)
	}

	// Raw on-disk .nfr file must be fully encrypted (zero plaintext).
	diskRaw, err := os.ReadFile(recordingFilePath(dataDir, sid))
	if err != nil {
		t.Fatalf("read .nfr: %v", err)
	}
	neverInTokensOrWire.AssertCleanBytes(t, "post-resolve/nfr-disk", diskRaw)
	if bytes.Contains(diskRaw, []byte(canaryPublicRatOK)) || bytes.Contains(diskRaw, []byte(canaryPeerFariMsgOK)) {
		t.Fatal("encrypted .nfr file contained unencrypted public/peer plaintext")
	}

	// Policy file, recording Status, SwarmSnapshot, Board, V3Record, Wakes, Logs, Telemetry.
	polFileBytes, err := os.ReadFile(policyPath)
	if err != nil {
		t.Fatalf("read policy file: %v", err)
	}
	alwaysForbidden.AssertCleanBytes(t, "recordpolicy-file", polFileBytes)
	alwaysForbidden.AssertCleanString(t, "recordpolicy-source", pol.Source())

	recStatus, err := rec.Status(sid)
	if err != nil {
		t.Fatalf("rec.Status: %v", err)
	}
	neverInTokensOrWire.AssertCleanJSON(t, "farirecord-status", recStatus)

	finalSnap, ok := mgr.GetSwarm(sid)
	if !ok {
		t.Fatal("final GetSwarm missing")
	}
	alwaysForbidden.AssertCleanJSON(t, "final/swarm-snapshot", finalSnap)

	finalV3Rec, err := mgr.V3Accords().Record(sid, "g_v3_sealed")
	if err != nil {
		t.Fatalf("final V3Record: %v", err)
	}
	neverInTokensOrWire.AssertCleanJSON(t, "final/v3-record", finalV3Rec)

	allBoard, _, err := mgr.ReadBoard(sid, coordConv, 0, "", "", "", 200)
	if err != nil {
		t.Fatalf("final ReadBoard: %v", err)
	}
	neverInTokensOrWire.AssertCleanJSON(t, "final/board", allBoard)

	startedWakes, sentWakes := ls.SnapshotPayloads()
	neverInTokensOrWire.AssertCleanJSON(t, "final/ls-started", startedWakes)
	neverInTokensOrWire.AssertCleanJSON(t, "final/ls-wakes", sentWakes)
	neverInTokensOrWire.AssertCleanBytes(t, "final/logs", logBuf.Bytes())

	afterTel := telemetry.Default().Nexum.Snapshot()
	neverInTokensOrWire.AssertCleanJSON(t, "final/telemetry", afterTel)
	if afterTel.PaillierEncrypt.Count < beforeTel.PaillierEncrypt.Count+4 {
		t.Fatalf("expected PaillierEncrypt count to advance by >=4, before=%d after=%d",
			beforeTel.PaillierEncrypt.Count, afterTel.PaillierEncrypt.Count)
	}
	if afterTel.PaillierTally.Count < beforeTel.PaillierTally.Count+1 {
		t.Fatalf("expected PaillierTally count to advance by >=1, before=%d after=%d",
			beforeTel.PaillierTally.Count, afterTel.PaillierTally.Count)
	}
}

// TestLiveRecordingEnabled_V3ThresholdPaillier_ZeroShareDealerLeak exercises
// 3072-bit (2,3)-Threshold Paillier Accords with private_exchanges=true
// recording enabled across BOTH external_zero_single_host (ThresholdPublicBundle
// + SubmitAccordThresholdPartial) and LocalAuthorityShares custodian isolation,
// proving zero share/dealer/opening markers enter Fari tokens, transcripts,
// board, status, wakes, errors, or logs.
func TestLiveRecordingEnabled_V3ThresholdPaillier_ZeroShareDealerLeak(t *testing.T) {
	if !link.Available {
		t.Skip("in-process Comlink handset unavailable in google3 builds")
	}
	logBuf := captureLogs(t)
	dist := sharedThreshold3072Dist(t)

	mgr, ls, rec, _, key, _, _, sid, coordConv, convs, dataDir := setupRecordedSwarm(t, true, true, "v1", "v2", "v3")

	oracle := newCanaryOracle()
	oracle.AddBytes("recording_key", key)
	oracle.AddString("opening_v1", canaryOpeningV1)
	oracle.AddString("opening_v2", canaryOpeningV2)
	oracle.AddString("opening_v3", canaryOpeningV3)
	oracle.AddString("veto_reason", canaryVetoReason)
	oracle.AddString("dealer_prime", canaryDealerPrime)
	oracle.AddString("share_scalar", canaryShareScalar)
	oracle.AddString("handle_scope", canaryHandleScope)

	// Build 3 external threshold authorities bound to the genuine 3072-bit DKG.
	authIDs := make([]nex.Identity, 3)
	authPubs := make([]nex.Public, 3)
	for i := range 3 {
		authIDs[i], authPubs[i] = newIdentityPair(t)
	}
	dkg, err := v3.NewSharedThresholdCustodyForTesting(authPubs, dist)
	if err != nil {
		t.Fatalf("NewSharedThresholdCustodyForTesting: %v", err)
	}
	t.Cleanup(dkg.WipeUndetached)

	pubBundle, err := dkg.PublicBundle()
	if err != nil {
		t.Fatalf("PublicBundle: %v", err)
	}
	// Public bundle must be pure public JSON (zero secret share fields).
	pubBundleJSON, err := json.Marshal(pubBundle)
	if err != nil {
		t.Fatalf("marshal ThresholdPublicBundle: %v", err)
	}
	for _, forbiddenKey := range []string{`"share"`, `"lambda"`, `"mu"`, `"dealer"`, `"secret"`} {
		if strings.Contains(strings.ToLower(string(pubBundleJSON)), forbiddenKey) {
			t.Fatalf("ThresholdPublicBundle JSON contained forbidden key %s", forbiddenKey)
		}
	}

	// Transfer shares exclusively into isolated custodians stored in LocalAuthorityShares.
	reg := v3.NewLocalAuthorityShares()
	t.Cleanup(reg.WipeAll)
	custMap := make(map[string]*v3.ThresholdAuthorityCustodian, 3)
	for i, pub := range authPubs {
		c, taken := dkg.TakeCustodian(pub.ID())
		if !taken || c == nil {
			t.Fatalf("TakeCustodian(%d) failed", i)
		}
		// Double-take must fail (linear detachment).
		if _, again := dkg.TakeCustodian(pub.ID()); again {
			t.Fatalf("TakeCustodian(%d) succeeded twice", i)
		}
		// ThresholdAuthorityCustodian must marshal to empty JSON object (zero exported secret fields).
		cJSON, err := json.Marshal(c)
		if err != nil || string(cJSON) != "{}" {
			t.Fatalf("ThresholdAuthorityCustodian marshaled to %q (err=%v), want {}", cJSON, err)
		}
		custMap[fmt.Sprintf("auth-%d", i+1)] = c
	}
	if dkg.RemainingCount() != 0 {
		t.Fatalf("expected 0 remaining custodians after detachment, got %d", dkg.RemainingCount())
	}
	reg.Store(sid, "g_v3_threshold", custMap)

	autoFalse := false
	ac, err := mgr.OpenAccord(swarm.OpenAccordRequest{
		SwarmID:               sid,
		CallerConvID:          coordConv,
		GateID:                "g_v3_threshold",
		Purpose:               "V3 (2,3)-threshold Paillier sink leak test",
		Privacy:               swarm.BallotPrivacyThresholdPaillier,
		Threshold:             2,
		ThresholdBits:         3072,
		ThresholdPublicBundle: pubBundle,
		AutoResolve:           &autoFalse,
		Voters:                []string{"v1", "v2", "v3"},
		BallotMode:            nex.BallotSingleChoice,
		MinApprovalW:          2,
		Options: []swarm.AccordOptionSpec{
			{ID: "opt_canary", Title: "Canary rollout"},
			{ID: "opt_halt", Title: "Halt rollout"},
		},
	})
	if err != nil {
		t.Fatalf("OpenAccord(threshold_paillier): %v", err)
	}
	if ac.ConsensusMode != "threshold_paillier" || ac.ThresholdT != 2 || ac.ThresholdN != 3 {
		t.Fatalf("unexpected threshold accord metadata: %+v", ac)
	}
	if mgr.V3Accords().HasSingleHostTallyKey(sid, "g_v3_threshold") {
		t.Fatal("external threshold Accord must never allocate a single-host tally key")
	}

	// Positive peer nex_fari turn while private_exchanges=true.
	if _, err := mgr.Fari(t.Context(), sid, convs["v1"], swarm.FariRequest{
		Action: "send", Peer: "v3", Kind: "say", Text: canaryPeerFariMsgOK,
	}); err != nil {
		t.Fatalf("mgr.Fari(send): %v", err)
	}

	// Veto attempt on V3 threshold_paillier must fail closed BEFORE tokenization
	// and never leak VetoReason or Rationale into error/log/recording/board.
	if _, err := mgr.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_v3_threshold",
		OptionID: "opt_canary", VetoOptionID: "opt_halt", VetoReason: canaryVetoReason,
		Rationale: canaryOpeningV1,
	}); err == nil {
		t.Fatal("expected V3 threshold blocking veto attempt to fail closed")
	} else {
		oracle.AssertCleanString(t, "err/threshold-rejected-veto", err.Error())
	}

	// Cast 3 sealed threshold ballots with synthetic private opening canaries.
	for _, vb := range []struct{ voter, opt, opening string }{
		{"v1", "opt_canary", canaryOpeningV1},
		{"v2", "opt_canary", canaryOpeningV2},
		{"v3", "opt_halt", canaryOpeningV3},
	} {
		if _, err := mgr.CastAccordBallot(swarm.CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[vb.voter], GateID: "g_v3_threshold",
			OptionID: vb.opt, Rationale: vb.opening,
		}); err != nil {
			t.Fatalf("CastAccordBallot(threshold %s): %v", vb.voter, err)
		}
	}

	// Forged partial carrying synthetic dealer/share/handle markers must fail
	// closed cleanly without echoing any private marker into errors, recordings,
	// board entries, wakes, or logs.
	badTS, err := mgr.V3Accords().NextPartialTimestamp(sid, "g_v3_threshold")
	if err != nil {
		t.Fatalf("NextPartialTimestamp(forged): %v", err)
	}
	if _, err := mgr.SubmitAccordThresholdPartial(swarm.SubmitThresholdPartialRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_v3_threshold",
		Partial: nex.TwoPhaseThresholdPartialDecryption{
			AccordID:        canaryHandleScope,
			SpecDigest:      canaryDealerPrime,
			AggregateDigest: canaryDealerPrime,
			AuthorityIndex:  1,
			AuthorityActor:  canaryShareScalar,
			CreatedAt:       badTS,
		},
	}); err == nil {
		t.Fatal("expected forged threshold partial carrying private canaries to fail closed")
	} else {
		oracle.AssertCleanString(t, "err/forged-threshold-partial", err.Error())
	}

	// Premature resolution & non-authority contribute must fail closed with clean errors.
	if _, err := mgr.ResolveAccord(swarm.ResolveAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_v3_threshold", Reason: "premature",
	}); !errors.Is(err, nex.ErrThresholdQuorum) {
		t.Fatalf("expected ErrThresholdQuorum before partials, got %v", err)
	} else {
		oracle.AssertCleanString(t, "err/premature-threshold-resolve", err.Error())
	}
	if _, _, err := mgr.ContributeAccordThresholdPartial(swarm.ContributeThresholdPartialRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_v3_threshold",
	}); !errors.Is(err, nex.ErrTwoPhaseAuthority) {
		t.Fatalf("expected ErrTwoPhaseAuthority for non-authority coordinator, got %v", err)
	} else {
		oracle.AssertCleanString(t, "err/non-authority-contribute", err.Error())
	}

	snap, err := mgr.PrepareAccordThresholdSnapshot(swarm.PrepareThresholdSnapshotRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_v3_threshold",
	})
	if err != nil {
		t.Fatalf("PrepareAccordThresholdSnapshot: %v", err)
	}
	oracle.AssertCleanJSON(t, "threshold-snapshot", snap)

	v3Rec, err := mgr.V3Accords().Record(sid, "g_v3_threshold")
	if err != nil {
		t.Fatalf("V3Accords.Record: %v", err)
	}

	// Wrong authority calling custodian 1 must fail closed without leaking share data.
	cust1, ok := reg.Get(sid, "g_v3_threshold", "auth-1")
	if !ok {
		t.Fatal("missing auth-1 custodian")
	}
	if _, err := cust1.ComputePartial(v3Rec.ThresholdAuthorities, snap, authIDs[1], 0); !errors.Is(err, nex.ErrTwoPhaseAuthority) {
		t.Fatalf("expected ErrTwoPhaseAuthority for mismatched identity, got %v", err)
	} else {
		oracle.AssertCleanString(t, "err/custodian-wrong-auth", err.Error())
	}

	// Authorities 1 and 3 compute isolated Chaum-Pedersen partials outside Fari
	// tokenization and submit only verified public partial proofs.
	for _, idx := range []int{0, 2} {
		cust, ok := reg.Get(sid, "g_v3_threshold", fmt.Sprintf("auth-%d", idx+1))
		if !ok {
			t.Fatalf("missing auth-%d custodian", idx+1)
		}
		ts, err := mgr.V3Accords().NextPartialTimestamp(sid, "g_v3_threshold")
		if err != nil {
			t.Fatalf("NextPartialTimestamp: %v", err)
		}
		partial, err := cust.ComputePartial(v3Rec.ThresholdAuthorities, snap, authIDs[idx], ts)
		if err != nil {
			t.Fatalf("ComputePartial(auth-%d): %v", idx+1, err)
		}
		oracle.AssertCleanJSON(t, fmt.Sprintf("partial-auth-%d", idx+1), partial)
		if _, err := mgr.SubmitAccordThresholdPartial(swarm.SubmitThresholdPartialRequest{
			SwarmID: sid, CallerConvID: coordConv, GateID: "g_v3_threshold", Partial: partial,
		}); err != nil {
			t.Fatalf("SubmitAccordThresholdPartial(auth-%d): %v", idx+1, err)
		}
	}

	// Wipe custodians on terminal commit and verify post-wipe fails closed cleanly.
	resolved, err := mgr.ResolveAccord(swarm.ResolveAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_v3_threshold", Reason: "settle 2-of-3 quorum",
	})
	if err != nil {
		t.Fatalf("ResolveAccord(threshold): %v", err)
	}
	if resolved.Phase != nex.AccordPhaseDecided || resolved.Outcome == nil || resolved.Outcome.WinningOptionID != "opt_canary" || !resolved.SealedProofOK {
		t.Fatalf("unexpected threshold resolution: %+v", resolved)
	}
	reg.Wipe(sid, "g_v3_threshold")
	if _, err := cust1.ComputePartial(v3Rec.ThresholdAuthorities, snap, authIDs[0], 0); err == nil {
		t.Fatal("expected wiped custodian ComputePartial to fail closed")
	} else {
		oracle.AssertCleanString(t, "err/wiped-custodian", err.Error())
	}

	thBundle, err := mgr.V3Accords().ExportThresholdBundle(sid, "g_v3_threshold")
	if err != nil {
		t.Fatalf("ExportThresholdBundle: %v", err)
	}
	if err := nex.VerifyTwoPhaseThresholdAccord(thBundle); err != nil {
		t.Fatalf("offline VerifyTwoPhaseThresholdAccord: %v", err)
	}
	oracle.AssertCleanJSON(t, "offline-threshold-bundle", thBundle)

	if _, err := mgr.FinishSwarm(sid, coordConv, swarm.SwarmStatusCancelled); err != nil {
		t.Fatalf("FinishSwarm: %v", err)
	}
	rec.Stop(sid)

	// Audit every recorded frame, decoded token stream, on-disk ciphertext, board,
	// V3 record, wakes, and logs.
	count, root, err := rec.Verify(sid, key)
	if err != nil {
		t.Fatalf("rec.Verify: %v", err)
	}
	frames := readAllFrames(t, rec, sid, key)
	if count != len(frames) || len(frames) == 0 || frames[len(frames)-1].Hash != root {
		t.Fatalf("verify/read mismatch: %d vs %d", count, len(frames))
	}
	oracle.AssertCleanFrames(t, "threshold/transcript", frames)

	var thresholdVoteTokens int
	var sawPeerFari bool
	for _, f := range frames {
		if f.Op == "accord_threshold_partial" || strings.Contains(f.Op, "partial") || strings.Contains(f.Op, "share") {
			t.Fatalf("protected threshold share/partial operation crossed into Fari stream: op=%s", f.Op)
		}
		if f.Op == "nex_fari" && strings.Contains(f.Payload, canaryPeerFariMsgOK) {
			sawPeerFari = true
		}
		if f.Op == "accord_vote" {
			decoded, decErr := coordination.Decode(f.Tokens)
			if decErr != nil {
				t.Fatalf("coordination.Decode(threshold accord_vote): %v", decErr)
			}
			var env struct {
				Request map[string]any `json:"request"`
			}
			if err := json.Unmarshal(decoded, &env); err != nil {
				t.Fatalf("unmarshal accord_vote: %v", err)
			}
			if len(env.Request) != 2 || env.Request["gate_id"] != "g_v3_threshold" || env.Request["privacy"] != string(swarm.BallotPrivacyThresholdPaillier) {
				t.Fatalf("threshold accord_vote Fari token leaked extra fields: %+v", env.Request)
			}
			thresholdVoteTokens++
		}
	}
	if thresholdVoteTokens != 3 || !sawPeerFari {
		t.Fatalf("expected 3 sealed threshold vote intent frames + peer Fari frame, got votes=%d peer=%v", thresholdVoteTokens, sawPeerFari)
	}

	diskRaw, err := os.ReadFile(recordingFilePath(dataDir, sid))
	if err != nil {
		t.Fatalf("read threshold .nfr: %v", err)
	}
	oracle.AssertCleanBytes(t, "threshold/nfr-disk", diskRaw)

	boardEntries, _, err := mgr.ReadBoard(sid, coordConv, 0, "", "", "", 200)
	if err != nil {
		t.Fatalf("ReadBoard: %v", err)
	}
	oracle.AssertCleanJSON(t, "threshold/board", boardEntries)

	finalV3Rec, err := mgr.V3Accords().Record(sid, "g_v3_threshold")
	if err != nil {
		t.Fatalf("V3Record: %v", err)
	}
	oracle.AssertCleanJSON(t, "threshold/v3-record", finalV3Rec)

	started, sent := ls.SnapshotPayloads()
	oracle.AssertCleanJSON(t, "threshold/ls-started", started)
	oracle.AssertCleanJSON(t, "threshold/ls-wakes", sent)
	oracle.AssertCleanBytes(t, "threshold/logs", logBuf.Bytes())
}

// TestPrivateOnlyRecordingPolicy_EnforcesScopeAndBlocksCustodyLeaks verifies
// that when recordpolicy grants ONLY private_exchanges=true (instructions=false),
// coordination frames are denied, recording_state stays minimal (no tasks/members/
// config/accords), AdaAgents scope stays strictly isolated, and private custody
// markers never cross into recordings.
func TestPrivateOnlyRecordingPolicy_EnforcesScopeAndBlocksCustodyLeaks(t *testing.T) {
	if !link.Available {
		t.Skip("in-process Comlink handset unavailable in google3 builds")
	}
	logBuf := captureLogs(t)
	installFastRealPaillier3072(t)

	mgr, _, rec, pol, key, _, _, sid, coordConv, convs, dataDir := setupRecordedSwarm(t, false, true, "v1", "v2")
	if pol.Allows(false) || !pol.Allows(true) {
		t.Fatalf("expected private-only policy, got instructions=%v private=%v", pol.Allows(false), pol.Allows(true))
	}
	if rec.Enabled(sid) || !rec.PrivateEnabled(sid) {
		t.Fatalf("expected Enabled=false PrivateEnabled=true, got enabled=%v private=%v", rec.Enabled(sid), rec.PrivateEnabled(sid))
	}

	oracle := newCanaryOracle()
	oracle.AddBytes("recording_key", key)
	oracle.AddString("opening_v1", canaryOpeningV1)
	oracle.AddString("opening_v2", canaryOpeningV2)
	oracle.AddString("swarm_goal", canarySwarmGoal)
	oracle.AddString("task_purpose", canaryTaskPurpose)
	oracle.AddString("coord_conv", canaryCoordConv)

	// Open and vote on a V3 sealed Accord + send a legitimate peer nex_fari turn.
	autoFalse := false
	if _, err := mgr.OpenAccord(swarm.OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_priv_only",
		Purpose:      "Private-only recording scope test",
		Privacy:      swarm.BallotPrivacyTwoPhaseSealed,
		PaillierBits: 3072,
		AutoResolve:  &autoFalse,
		Voters:       []string{"v1", "v2"},
		Options:      []swarm.AccordOptionSpec{{ID: "opt_a", Title: "A"}},
	}); err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}
	for _, vb := range []struct{ voter, opening string }{
		{"v1", canaryOpeningV1},
		{"v2", canaryOpeningV2},
	} {
		if _, err := mgr.CastAccordBallot(swarm.CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[vb.voter], GateID: "g_priv_only",
			OptionID: "opt_a", Rationale: vb.opening,
		}); err != nil {
			t.Fatalf("CastAccordBallot(%s): %v", vb.voter, err)
		}
	}
	if _, err := mgr.Fari(t.Context(), sid, convs["v1"], swarm.FariRequest{
		Action: "send", Peer: "v2", Kind: "say", Text: canaryPeerFariMsgOK,
	}); err != nil {
		t.Fatalf("mgr.Fari: %v", err)
	}

	// Scope boundary: Ada agent frames must be rejected on a swarm recording.
	if rec.TryCapture(sid, farirecord.Frame{Op: "ada_agent", Payload: canaryDealerPrime}) {
		t.Fatal("swarm recording admitted ada_agent frame")
	}
	if rec.TryCapture(sid, farirecord.Frame{Op: "ada_stream", Payload: canaryShareScalar}) {
		t.Fatal("swarm recording admitted ada_stream frame")
	}

	if _, err := mgr.FinishSwarm(sid, coordConv, swarm.SwarmStatusCancelled); err != nil {
		t.Fatalf("FinishSwarm: %v", err)
	}
	rec.Stop(sid)

	frames := readAllFrames(t, rec, sid, key)
	oracle.AssertCleanFrames(t, "private-only/transcript", frames)

	var sawPrivateFari, sawState bool
	for _, f := range frames {
		switch f.Op {
		case "accord_open", "accord_vote", "accord_resolve", "task_create":
			t.Fatalf("instruction op %q leaked into private-only recording", f.Op)
		case "nex_fari":
			if strings.Contains(f.Payload, canaryPeerFariMsgOK) {
				sawPrivateFari = true
			}
		case "recording_state":
			sawState = true
			var delta map[string]any
			if err := json.Unmarshal([]byte(f.State), &delta); err != nil {
				t.Fatalf("unmarshal private-only state: %v", err)
			}
			for _, disallowed := range []string{"members", "tasks", "config", "accords"} {
				if _, exists := delta[disallowed]; exists {
					t.Fatalf("private-only recording_state disclosed %q: %s", disallowed, f.State)
				}
			}
		}
	}
	if !sawPrivateFari || !sawState {
		t.Fatalf("expected private nex_fari + minimal recording_state, got fari=%v state=%v", sawPrivateFari, sawState)
	}

	diskRaw, err := os.ReadFile(recordingFilePath(dataDir, sid))
	if err != nil {
		t.Fatalf("read private-only .nfr: %v", err)
	}
	oracle.AssertCleanBytes(t, "private-only/nfr-disk", diskRaw)
	oracle.AssertCleanBytes(t, "private-only/logs", logBuf.Bytes())
}

// TestRecordingInterruptionAndRecovery_ConsistentPrefixZeroLeak defines the
// visibility invariant at the commit boundary (pre-tokenization gate ->
// policy/session fence -> atomic encrypted header/tip commit) and tests
// interruption on each side of that boundary, verifying recovery leaves one
// consistent hash-chained transcript with zero private leaks.
func TestRecordingInterruptionAndRecovery_ConsistentPrefixZeroLeak(t *testing.T) {
	home := isolateRecordingEnv(t)
	logBuf := captureLogs(t)
	dataDir := t.TempDir()
	const swarmID = "swm-custody-interrupt-recovery"

	rec, pol, key, salt, policyPath := provisionPolicyAndRecorder(t, dataDir, home, swarmID, true, true)
	oracle := newCanaryOracle()
	oracle.AddBytes("recording_key", key)
	oracle.AddString("dealer_prime", canaryDealerPrime)
	oracle.AddString("share_lease", canaryShareLease)
	oracle.AddString("opening_r", canaryOpeningR)
	oracle.AddString("handle_scope", canaryHandleScope)

	senderID, senderPub := newIdentityPair(t)
	_, recipPub := newIdentityPair(t)
	bundleHash := nex.Hash("interrupt-bundle")
	fariSender, err := fari.NewV1("call-interrupt", bundleHash, senderPub, recipPub)
	if err != nil {
		t.Fatalf("fari.NewV1(sender): %v", err)
	}
	fariRecip, err := fari.NewV1("call-interrupt", bundleHash, senderPub, recipPub)
	if err != nil {
		t.Fatalf("fari.NewV1(recip): %v", err)
	}
	wavSpy := &wavSinkSpy{}
	gate := &preTokenizationDeliveryGate{
		swarmID:      swarmID,
		callID:       "coord-interrupt",
		sender:       senderID,
		senderPub:    senderPub,
		recipientPub: recipPub,
		fariSender:   fariSender,
		fariRecip:    fariRecip,
		recorder:     rec,
		wavSink:      wavSpy,
	}

	// Commit phase 1: allowlisted sealed vote intent + peer turn become visible.
	sess1 := rec.Session(swarmID, false)
	if sess1 == 0 {
		t.Fatal("expected nonzero initial recording session fence")
	}
	if _, err := gate.Deliver(allowlistedProjection{Op: "accord_vote", GateID: "g_int", Privacy: string(swarm.BallotPrivacyTwoPhaseSealed)}); err != nil {
		t.Fatalf("phase1 sealed intent: %v", err)
	}
	if _, err := gate.Deliver(allowlistedProjection{Op: "fari_request", Text: canaryPeerFariMsgOK, Private: true}); err != nil {
		t.Fatalf("phase1 peer turn: %v", err)
	}

	// Side A interruption (BEFORE visibility/commit):
	// 1) Private marker blocked pre-tokenization.
	if _, err := gate.Deliver(dealerSecretCanary{raw: canaryDealerPrime}); !errors.Is(err, errBlockedBeforeTokenization) {
		t.Fatalf("expected pre-tokenization block, got %v", err)
	}
	// 2) Stale/wrong session fence dropped before commit.
	if rec.TryCapture(swarmID, farirecord.Frame{Session: sess1 + 999, Op: "accord_vote", Payload: canaryOpeningR}) {
		t.Fatal("mismatched session fence was admitted")
	}
	// 3) Policy disabled mid-flight -> subsequent captures fail closed before commit.
	if _, err := recordpolicy.Disable(swarmID); err != nil {
		t.Fatalf("recordpolicy.Disable: %v", err)
	}
	disabledPol, err := recordpolicy.Load(swarmID)
	if err != nil || disabledPol.Allows(false) || disabledPol.Allows(true) {
		t.Fatalf("disabled policy still granted capture: %+v err=%v", disabledPol, err)
	}
	if rec.TryCapture(swarmID, farirecord.Frame{Op: "nex_fari", Payload: canaryShareLease}) {
		t.Fatal("capture succeeded after recordpolicy.Disable")
	}
	if rec.TryCapture(swarmID, farirecord.Frame{Op: "accord_vote", Payload: canaryHandleScope}) {
		t.Fatal("instruction capture succeeded after recordpolicy.Disable")
	}

	// Clean stop seals phase 1 prefix.
	rec.StopWithReason(swarmID, "policy disabled")
	count1, root1, err := rec.Verify(swarmID, key)
	if err != nil {
		t.Fatalf("phase1 Verify: %v", err)
	}
	// Expect: recording_start + 2 allowlisted frames + recording_stop = 4.
	if count1 != 4 {
		t.Fatalf("phase1 count=%d, want 4", count1)
	}

	// Side B recovery (AFTER commit):
	// First verify same-Recorder stop+resume advances the session fence and
	// rejects delayed frames carrying the prior session fence (sess1).
	if err := os.WriteFile(policyPath, []byte(pol.Source()), 0o600); err != nil {
		t.Fatalf("restore policy file: %v", err)
	}
	if err := rec.StartWithContext(swarmID, key, salt, farirecord.Frame{
		At:     time.Now().UnixMilli(),
		Build:  "custody-leak-test-resume-same-recorder",
		Policy: pol.Digest(),
		Config: pol.Source(),
	}); err != nil {
		t.Fatalf("rec.StartWithContext(resume): %v", err)
	}
	sess2 := rec.Session(swarmID, false)
	if sess2 == 0 || sess2 == sess1 {
		t.Fatalf("expected resumed session fence to advance beyond %d, got %d", sess1, sess2)
	}
	if rec.TryCapture(swarmID, farirecord.Frame{Session: sess1, Op: "accord_vote", Payload: canaryOpeningR}) {
		t.Fatal("stale session fence from prior session was admitted after same-recorder resume")
	}
	rec.StopWithReason(swarmID, "handover to fresh recorder")

	// Next verify cross-restart recovery on a brand-new Recorder instance.
	recovered := farirecord.New(dataDir)
	t.Cleanup(recovered.Close)
	recovered.SetPolicy(func(targetID string, private bool) bool {
		if targetID != swarmID {
			return false
		}
		cur, loadErr := recordpolicy.Load(targetID)
		return loadErr == nil && cur.Allows(private)
	})

	// Wrong key or wrong salt on resume must fail closed with non-leaking ErrLocked.
	wrongKey := bytes.Repeat([]byte{0x42}, 32)
	if err := recovered.StartWithContext(swarmID, wrongKey, salt, farirecord.Frame{Policy: pol.Digest()}); !errors.Is(err, farirecord.ErrLocked) {
		t.Fatalf("wrong key resume got %v, want ErrLocked", err)
	} else {
		oracle.AssertCleanString(t, "err/wrong-key-resume", err.Error())
	}
	if err := recovered.StartWithContext(swarmID, key, make([]byte, 16), farirecord.Frame{Policy: pol.Digest()}); !errors.Is(err, farirecord.ErrLocked) {
		t.Fatalf("wrong salt resume got %v, want ErrLocked", err)
	} else {
		oracle.AssertCleanString(t, "err/wrong-salt-resume", err.Error())
	}

	// Resume cleanly with matching key + salt on fresh Recorder.
	if err := recovered.StartWithContext(swarmID, key, salt, farirecord.Frame{
		At:     time.Now().UnixMilli(),
		Build:  "custody-leak-test-resume-fresh",
		Policy: pol.Digest(),
		Config: pol.Source(),
	}); err != nil {
		t.Fatalf("recovered.StartWithContext: %v", err)
	}
	sess3 := recovered.Session(swarmID, false)
	if sess3 == 0 {
		t.Fatal("expected nonzero session fence on recovered recorder")
	}
	if recovered.TryCapture(swarmID, farirecord.Frame{Session: sess3 + 1, Op: "accord_vote", Payload: canaryOpeningR}) {
		t.Fatal("mismatched session fence was admitted on recovered recorder")
	}

	gate.recorder = recovered
	// Private marker still blocked pre-tokenization post-recovery.
	if _, err := gate.Deliver(custodyHandleCanary{raw: canaryHandleScope}); !errors.Is(err, errBlockedBeforeTokenization) {
		t.Fatalf("expected post-recovery pre-tokenization block, got %v", err)
	}
	// Commit phase 2 allowlisted verified tally projection.
	if _, err := gate.Deliver(allowlistedProjection{Op: "accord_resolve", GateID: "g_int", Phase: string(nex.AccordPhaseDecided), Winner: "opt_a"}); err != nil {
		t.Fatalf("phase2 verified tally: %v", err)
	}
	recovered.Stop(swarmID)

	// Final consistent chain check across both interruption/recovery boundaries.
	count2, root2, err := recovered.Verify(swarmID, key)
	if err != nil {
		t.Fatalf("phase2 Verify: %v", err)
	}
	frames := readAllFrames(t, recovered, swarmID, key)
	// Phase 1 (4) + same-recorder resume start/stop (2) + fresh-recorder start/tally/stop (3) = 9.
	if count2 != 9 || len(frames) != 9 || frames[len(frames)-1].Hash != root2 {
		t.Fatalf("recovered chain mismatch: verify=%d read=%d want=9", count2, len(frames))
	}
	if frames[3].Hash != root1 || frames[4].Previous != root1 || frames[4].Op != "recording_start" || frames[6].Previous != frames[5].Hash || frames[6].Op != "recording_start" {
		t.Fatalf("hash chain discontinuity across interruption/recovery: f3=%s f4.prev=%s root1=%s",
			frames[3].Hash, frames[4].Previous, root1)
	}
	oracle.AssertCleanFrames(t, "recovered/transcript", frames)

	diskRaw, err := os.ReadFile(recordingFilePath(dataDir, swarmID))
	if err != nil {
		t.Fatalf("read recovered .nfr: %v", err)
	}
	oracle.AssertCleanBytes(t, "recovered/nfr-disk", diskRaw)
	oracle.AssertCleanBytes(t, "recovered/logs", logBuf.Bytes())
}

// TestErrorLogStatusTelemetryProjections_NeverExposeCustodyCanaries exercises
// negative error, status, recordpolicy, v3 custody validation, and telemetry
// sanitization paths to ensure no raw custody marker or key leaks via error
// wrapping, status structs, or metric labels.
func TestErrorLogStatusTelemetryProjections_NeverExposeCustodyCanaries(t *testing.T) {
	home := isolateRecordingEnv(t)
	logBuf := captureLogs(t)
	dataDir := t.TempDir()
	const swarmID = "swm-custody-err-proj"

	rec, _, key, salt, _ := provisionPolicyAndRecorder(t, dataDir, home, swarmID, true, true)

	oracle := newCanaryOracle()
	oracle.AddBytes("recording_key", key)
	oracle.AddString("dealer_prime", canaryDealerPrime)
	oracle.AddString("dealer_lambda", canaryDealerLambda)
	oracle.AddString("share_scalar", canaryShareScalar)
	oracle.AddString("share_lease", canaryShareLease)
	oracle.AddString("opening_r", canaryOpeningR)
	oracle.AddString("handle_scope", canaryHandleScope)

	// 1. farirecord error projections & unauthenticated Status.
	wrongKey := bytes.Repeat([]byte{0x7f}, 32)
	for _, tc := range []struct {
		name string
		err  error
		want error
	}{
		{"duplicate_start", rec.Start(swarmID, key, salt), farirecord.ErrActive},
		{"delete_active", rec.Delete(swarmID, key), farirecord.ErrActive},
		{"wrong_key_read", func() error { _, _, e := rec.Read(swarmID, wrongKey, 0); return e }(), farirecord.ErrLocked},
		{"wrong_key_verify", func() error { _, _, e := rec.Verify(swarmID, wrongKey); return e }(), farirecord.ErrLocked},
		{"bad_key_len", func() error { _, _, e := rec.Read(swarmID, []byte("short"), 0); return e }(), farirecord.ErrLocked},
		{"empty_id_start", rec.Start("", key, salt), farirecord.ErrUnavailable},
	} {
		if !errors.Is(tc.err, tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.name, tc.err, tc.want)
		}
		oracle.AssertCleanString(t, "farirecord-err/"+tc.name, tc.err.Error())
		cls := telemetry.ClassifyMCPError(tc.err)
		oracle.AssertCleanString(t, "farirecord-err-class/"+tc.name, cls)
	}

	st, err := rec.Status(swarmID)
	if err != nil {
		t.Fatalf("rec.Status: %v", err)
	}
	oracle.AssertCleanJSON(t, "farirecord-status", st)
	rec.Stop(swarmID)

	// 2. recordpolicy invalid/tampered inputs fail closed without leaking key.
	for _, badID := range []string{"../" + canaryHandleScope, canaryDealerPrime + "\n", ""} {
		if _, err := recordpolicy.Create(badID, filepath.Join(home, "unused.key"), true, true); err == nil {
			t.Fatalf("expected recordpolicy.Create(%q) to fail", badID)
		} else {
			oracle.AssertCleanString(t, "recordpolicy-err", err.Error())
		}
	}
	if _, err := recordpolicy.Create(recordpolicy.AdaAgents, filepath.Join(home, "ada-bad.key"), true, true); err == nil {
		t.Fatal("expected AdaAgents with instructions=true to fail")
	} else {
		oracle.AssertCleanString(t, "recordpolicy-ada-err", err.Error())
	}

	// 3. v3 threshold & custodian negative paths fail closed with clean errors.
	_, pub1 := newIdentityPair(t)
	_, pub2 := newIdentityPair(t)
	if _, err := v3.NewThresholdDKGCustody(2048, 2, []nex.Public{pub1, pub2}); err == nil {
		t.Fatal("expected NewThresholdDKGCustody(2048) to fail closed")
	} else {
		oracle.AssertCleanString(t, "v3-dkg-bits-err", err.Error())
	}
	var spec nex.TwoPhaseSealedAccordSpec
	if err := v3.ApplyThresholdPublicBundleToSpec(&spec, nil); !errors.Is(err, v3.ErrV3ThresholdBundleRequired) {
		t.Fatalf("expected ErrV3ThresholdBundleRequired, got %v", err)
	} else {
		oracle.AssertCleanString(t, "v3-bundle-nil-err", err.Error())
	}
	var nilCust *v3.ThresholdAuthorityCustodian
	authID, _ := newIdentityPair(t)
	if _, err := nilCust.ComputePartial(nil, nex.TwoPhaseThresholdSnapshot{}, authID, 0); !errors.Is(err, nex.ErrTwoPhaseAuthority) {
		t.Fatalf("expected ErrTwoPhaseAuthority on nil custodian, got %v", err)
	} else {
		oracle.AssertCleanString(t, "v3-nil-custodian-err", err.Error())
	}

	// 4. Telemetry token sanitization & error classification must collapse/reject
	// synthetic custody canaries, hex runs, UUIDs, and swarm IDs.
	allowedErrorClasses := map[string]bool{
		"timeout": true, "canceled": true, "rate_limited": true,
		"permission_denied": true, "not_found": true, "invalid_argument": true,
		"unavailable": true, "conflict": true, "internal": true,
	}
	taintedLabels := []struct {
		raw        string
		exactClass string
	}{
		{canaryDealerPrime, "permission_denied"},
		{canaryShareScalar, "permission_denied"},
		{canaryOpeningR, "permission_denied"},
		{canaryHandleScope, "permission_denied"},
		{"swm-20261219-185723-ce2a11bc", "permission_denied"},
		// Random 32-byte hex may contain substring "429" (classified before
		// "unauthorized"), so assert it collapses to a coarse allowlisted class.
		{hex.EncodeToString(key), ""},
		{"550e8400-e29b-41d4-a716-446655440000", "permission_denied"},
	}
	for _, tc := range taintedLabels {
		if tok, ok := telemetry.SanitizeToken(tc.raw); ok {
			t.Fatalf("telemetry.SanitizeToken unexpectedly accepted tainted label %q -> %q", tc.raw, tok)
		}
		if got := telemetry.SanitizeOrOther(tc.raw); got != "other" {
			t.Fatalf("telemetry.SanitizeOrOther(%q) = %q, want \"other\"", tc.raw, got)
		}
		taintedErr := fmt.Errorf("unauthorized custody op: %s", tc.raw)
		cls := telemetry.ClassifyMCPError(taintedErr)
		if !allowedErrorClasses[cls] {
			t.Fatalf("ClassifyMCPError(%q) = %q, want coarse allowlisted class", taintedErr, cls)
		}
		if tc.exactClass != "" && cls != tc.exactClass {
			t.Fatalf("ClassifyMCPError(%q) = %q, want %s", taintedErr, cls, tc.exactClass)
		}
		oracle.AssertCleanString(t, "telemetry-class", cls)
	}

	oracle.AssertCleanBytes(t, "err-proj/logs", logBuf.Bytes())
}

// TestCanaryOracleDetectsMultiEncodingAndLargeByteSecrets falsifies the canary
// oracle itself across 32-byte keys, 384-byte (~3072-bit) and 1024-byte
// (~8192-bit) Paillier secret blobs, JSON Base64 encoding, raw/hex/uppercase-hex,
// and mod-3 offset-shifted byte embeddings so leak scans cannot go silently blind.
func TestCanaryOracleDetectsMultiEncodingAndLargeByteSecrets(t *testing.T) {
	for _, size := range []int{32, 384, 1024} {
		secret := make([]byte, size)
		if _, err := rand.Read(secret); err != nil {
			t.Fatalf("rand.Read(%d): %v", size, err)
		}
		o := newCanaryOracle()
		o.AddBytes(fmt.Sprintf("secret-%d", size), secret)

		// Must catch JSON []byte serialization (base64.StdEncoding) directly and
		// inside nested structs, plus mod-3 offset-shifted embeddings, raw bytes,
		// lowercase hex, uppercase hex, and unpadded base64.
		o.AssertDetectsJSON(t, fmt.Sprintf("json-struct-%d", size), struct {
			Secret []byte `json:"secret"`
		}{Secret: secret})
		o.AssertDetectsJSON(t, fmt.Sprintf("json-off1-%d", size), struct {
			Blob []byte `json:"blob"`
		}{Blob: append([]byte{0x5a}, secret...)})
		o.AssertDetectsJSON(t, fmt.Sprintf("json-off2-%d", size), struct {
			Blob []byte `json:"blob"`
		}{Blob: append([]byte{0x5a, 0xa5}, secret...)})
		for encName, payload := range map[string][]byte{
			"raw":          secret,
			"prefix30-raw": secret[:30],
			"hex-lower":    []byte(hex.EncodeToString(secret)),
			"hex-upper":    []byte(strings.ToUpper(hex.EncodeToString(secret))),
			"raw-b64":      []byte(base64.RawStdEncoding.EncodeToString(secret)),
			"prefix30-b64": []byte(base64.RawStdEncoding.EncodeToString(secret[:30])),
			"std-b64":      []byte(base64.StdEncoding.EncodeToString(secret)),
		} {
			if _, ok := o.MatchBytes(payload); !ok {
				t.Fatalf("oracle failed to detect %d-byte secret encoded as %s", size, encName)
			}
		}

		// Unrelated public payload must stay clean (no false positives).
		o.AssertCleanJSON(t, fmt.Sprintf("clean-public-%d", size), struct {
			GateID string `json:"gate_id"`
			Winner string `json:"winner"`
		}{GateID: "g_public", Winner: "opt_alpha"})
	}
}

// TestCanaryOraclePaillierModulusGCD4PrefixCollision deterministically
// reproduces the ~12.4% algebraic collision where gcd(p-1, q-1) == 4 makes
// Lambda = (N - (p+q-1)) / 4 match N >> 2 in its top ~191 bytes, causing
// base64(Lambda[1:31]) (off1-30-b64) to match base64(N)[1:41] inside
// Spec.PaillierPublicKey without any secret leak. It verifies that
// assertCleanTwoPhaseSealedBundle passes clean gcd=4 bundles while still
// rejecting full Lambda/lower-half Lambda leaks anywhere (even inside
// Spec.PaillierPublicKey) and MSB/offset Lambda leaks in any non-modulus field.
func TestCanaryOraclePaillierModulusGCD4PrefixCollision(t *testing.T) {
	expand1536 := func(tag string) *big.Int {
		buf := make([]byte, 192)
		for blk := range 6 {
			sum := sha256.Sum256(fmt.Appendf(nil, "%s:%d", tag, blk))
			copy(buf[blk*32:], sum[:])
		}
		buf[0] |= 0xc0                                  // ensure N = p*q has MSB >= 0x90 (full 3072-bit modulus & N>>2 >= 384 bytes)
		buf[len(buf)-1] = (buf[len(buf)-1] &^ 0x07) | 5 // p,q == 5 mod 8 -> p-1,q-1 divisible by 4
		return new(big.Int).SetBytes(buf)
	}
	p := expand1536("paillier-gcd4-p")
	q := expand1536("paillier-gcd4-q")
	one := big.NewInt(1)
	four := big.NewInt(4)
	eight := big.NewInt(8)
	var n, lambda, mu *big.Int
	for range 10000 {
		pm1 := new(big.Int).Sub(p, one)
		qm1 := new(big.Int).Sub(q, one)
		if new(big.Int).GCD(nil, nil, pm1, qm1).Cmp(four) == 0 {
			n = new(big.Int).Mul(p, q)
			lambda = new(big.Int).Div(new(big.Int).Mul(pm1, qm1), four)
			if inv := new(big.Int).ModInverse(lambda, n); inv != nil {
				mu = inv
				break
			}
		}
		q = new(big.Int).Add(q, eight)
	}
	if mu == nil {
		t.Fatal("failed to construct deterministic gcd(p-1, q-1)==4 3072-bit fixture")
	}

	state := nex.SealedTallyPrivateState{
		N:      n.Bytes(),
		Lambda: lambda.Bytes(),
		Mu:     mu.Bytes(),
	}
	if len(state.N) != 384 || len(state.Lambda) != 384 || len(state.Mu) != 384 {
		t.Fatalf("unexpected modulus lengths N=%d Lambda=%d Mu=%d", len(state.N), len(state.Lambda), len(state.Mu))
	}
	if got, want := new(big.Int).Rsh(n, 2).Bytes()[:180], state.Lambda[:180]; !bytes.Equal(got, want) {
		t.Fatal("expected (N>>2)[:180] == Lambda[:180]")
	}
	if got, want := base64.RawStdEncoding.EncodeToString(state.Lambda[1:31]), base64.StdEncoding.EncodeToString(state.N)[1:41]; got != want {
		t.Fatalf("expected off1-30-b64 %q == base64(N)[1:41] %q", got, want)
	}

	lowLambda := paillierSecretLowerHalf(state.Lambda)
	assertNonZeroCanarySecret(t, "gcd4_lambda", state.Lambda)
	assertNonZeroCanarySecret(t, "gcd4_lambda_low", lowLambda)
	recKey := bytes.Repeat([]byte{0x42}, 32)

	fullOracle := newCanaryOracle()
	fullOracle.AddBytes("paillier_lambda", state.Lambda)
	registerSealedAccordNonModulusCanaries(fullOracle, state.Mu, recKey, lowLambda)

	unredactedOracle := newCanaryOracle()
	unredactedOracle.addFullLengthBytes("paillier_lambda", state.Lambda)
	registerSealedAccordNonModulusCanaries(unredactedOracle, state.Mu, recKey, lowLambda)

	validBundle := nex.TwoPhaseSealedAccordBundle{
		Spec: nex.TwoPhaseSealedAccordSpec{
			AccordID:          "g_gcd4_repro",
			Purpose:           "GCD=4 public modulus prefix collision regression",
			PaillierPublicKey: slices.Clone(state.N),
		},
		Tally: &nex.TwoPhaseTallyResult{
			AccordID:  "g_gcd4_repro",
			Signature: bytes.Repeat([]byte{0x7e}, 64),
		},
	}

	// Unredacted raw scan with fullOracle must reproduce bb-27's exact off1-30-b64 hit
	// strictly inside Spec.PaillierPublicKey.
	rawValid, err := json.Marshal(validBundle)
	if err != nil {
		t.Fatalf("marshal validBundle: %v", err)
	}
	matchedLabel, matchedOff, _, matched := fullOracle.matchBytesAt(rawValid)
	if !matched || matchedLabel != "paillier_lambda/off1-30-b64" {
		t.Fatalf("expected unredacted scan to reproduce paillier_lambda/off1-30-b64 collision, got matched=%v label=%q", matched, matchedLabel)
	}
	if !strings.Contains(string(rawValid[max(0, matchedOff-32):matchedOff]), `"paillier_public_key"`) {
		t.Fatalf("expected off1-30-b64 match inside paillier_public_key field, got ctx=%q",
			string(rawValid[max(0, matchedOff-32):min(len(rawValid), matchedOff+48)]))
	}

	// Paired check must accept the clean gcd=4 bundle.
	assertCleanTwoPhaseSealedBundle(t, "gcd4/valid-bundle", validBundle, state, fullOracle, unredactedOracle)

	// Negative 1: replacing PaillierPublicKey with Lambda must fail both modulus equality
	// AND unredactedOracle scanning independently.
	swappedModulus := validBundle
	swappedModulus.Spec.PaillierPublicKey = slices.Clone(state.Lambda)
	if err := checkTwoPhaseSealedBundleLeak("gcd4/swapped-modulus", swappedModulus, state, fullOracle, unredactedOracle); err == nil {
		t.Fatal("expected Spec.PaillierPublicKey == Lambda to be rejected")
	}
	if err := unredactedOracle.checkJSON("gcd4/swapped-modulus-unredacted", swappedModulus); err == nil {
		t.Fatal("expected unredactedOracle to detect Lambda injected into Spec.PaillierPublicKey")
	}

	// Negative 2: leaking even 30 MSB bytes of Lambda into a non-modulus field must be caught by off1-30-b64.
	msbNonModulusLeak := validBundle
	msbNonModulusLeak.Tally = &nex.TwoPhaseTallyResult{
		AccordID:  "g_gcd4_repro",
		Signature: slices.Clone(state.Lambda[1:31]),
	}
	err = checkTwoPhaseSealedBundleLeak("gcd4/msb-non-modulus", msbNonModulusLeak, state, fullOracle, unredactedOracle)
	if err == nil || !strings.Contains(err.Error(), "paillier_lambda/off1-30-b64") {
		t.Fatalf("expected non-modulus MSB Lambda leak to trigger paillier_lambda/off1-30-b64, got %v", err)
	}

	// Negative 3: leaking secret lower-half Lambda into a non-modulus field or inside
	// PaillierPublicKey must be caught by paillier_lambda_low/*.
	lowLeak := validBundle
	lowLeak.Tally = &nex.TwoPhaseTallyResult{
		AccordID:  "g_gcd4_repro",
		Signature: slices.Clone(lowLambda[:32]),
	}
	err = checkTwoPhaseSealedBundleLeak("gcd4/low-half-leak", lowLeak, state, fullOracle, unredactedOracle)
	if err == nil || !strings.Contains(err.Error(), "paillier_lambda_low/") {
		t.Fatalf("expected lower-half Lambda leak to trigger paillier_lambda_low/*, got %v", err)
	}
	lowInModulus := validBundle
	lowInModulus.Spec.PaillierPublicKey = slices.Clone(state.N)
	copy(lowInModulus.Spec.PaillierPublicKey[210:], lowLambda[:32])
	if err := unredactedOracle.checkJSON("gcd4/low-half-in-modulus", lowInModulus); err == nil || !strings.Contains(err.Error(), "paillier_lambda_low/") {
		t.Fatalf("expected lower-half Lambda overwrite in PaillierPublicKey to trigger paillier_lambda_low/*, got %v", err)
	}
}

// TestLiveMCPServerRecordingAndTelemetry_ZeroLeak wires a live recording-enabled
// swarm through real HTTP /api/mcp/call (ExecuteRaw + Decode*Strict ingress),
// farirecord playback, encrypted .nfr disk transcripts, and /api/swarms/{id}/telemetry,
// verifying V3 sealed custody and fail-closed rejection with zero secret leaks.
func TestLiveMCPServerRecordingAndTelemetry_ZeroLeak(t *testing.T) {
	if !link.Available {
		t.Skip("in-process Comlink handset unavailable in google3 builds")
	}
	logBuf := captureLogs(t)
	paillierState := installFastRealPaillier3072(t)

	mgr, ls, rec, pol, key, _, policyPath, sid, coordConv, convs, dataDir := setupRecordedSwarm(t, true, true, "v1", "v2", "v3")
	exec := &mcp.Executor{Swarms: mgr, DataDir: dataDir, LS: ls, AllowUnverified: true}
	srv := server.New(server.Config{
		DataDir: dataDir,
		Token:   "mcp-custody-tok",
		Swarms:  mgr,
		MCP:     exec,
		LS:      ls,
	})
	defer srv.Close()
	handler := srv.Handler()

	assertNonZeroCanarySecret(t, "mcp/paillier_lambda", paillierState.Lambda)
	assertNonZeroCanarySecret(t, "mcp/paillier_mu", paillierState.Mu)
	mcpLambdaLow := paillierSecretLowerHalf(paillierState.Lambda)
	assertNonZeroCanarySecret(t, "mcp/paillier_lambda_low", mcpLambdaLow)

	oracle := newCanaryOracle()
	oracle.AddBytes("paillier_lambda", paillierState.Lambda)
	oracle.AddBytes("paillier_lambda_low", mcpLambdaLow)
	oracle.AddBytes("paillier_mu", paillierState.Mu)
	oracle.AddBytes("recording_key", key)
	oracle.AddString("opening_v1", canaryOpeningV1)
	oracle.AddString("opening_v2", canaryOpeningV2)
	oracle.AddString("opening_v3", canaryOpeningV3)
	oracle.AddString("veto_reason", canaryVetoReason)

	postMCP := func(rawJSON string) (int, mcp.CallResult, string) {
		req := httptest.NewRequest(http.MethodPost, "/api/mcp/call", strings.NewReader(rawJSON))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Sidecar-Token", "mcp-custody-tok")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		var out mcp.CallResult
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out, w.Body.String()
	}

	// Open two_phase_sealed Accord over real HTTP /api/mcp/call.
	openPayload, _ := json.Marshal(map[string]any{
		"name": "nex_accord_open",
		"arguments": map[string]any{
			"swarm_id":       sid,
			"caller_conv_id": coordConv,
			"gate_id":        "g_mcp_sealed_rec",
			"purpose":        "Live MCP recorded V3 custody gate",
			"privacy":        "two_phase_sealed",
			"paillier_bits":  3072,
			"auto_resolve":   false,
			"voters":         []string{"v1", "v2", "v3"},
			"options":        []map[string]any{{"id": "opt_alpha", "title": "Alpha"}, {"id": "opt_beta", "title": "Beta"}},
		},
	})
	if code, res, body := postMCP(string(openPayload)); code != http.StatusOK || res.IsError {
		t.Fatalf("HTTP nex_accord_open failed: code=%d body=%s", code, body)
	}

	// Cast confidential sealed ballots over HTTP /api/mcp/call without exposing openings to recordings or telemetry.
	for _, tc := range []struct{ voter, opt, rat string }{
		{"v1", "opt_alpha", canaryOpeningV1},
		{"v2", "opt_alpha", canaryOpeningV2},
		{"v3", "opt_beta", canaryOpeningV3},
	} {
		votePayload, _ := json.Marshal(map[string]any{
			"name": "nex_accord_vote",
			"arguments": map[string]any{
				"swarm_id":       sid,
				"caller_conv_id": convs[tc.voter],
				"gate_id":        "g_mcp_sealed_rec",
				"option_id":      tc.opt,
				"rationale":      tc.rat,
			},
		})
		if code, res, body := postMCP(string(votePayload)); code != http.StatusOK || res.IsError {
			t.Fatalf("HTTP nex_accord_vote(%s) failed: code=%d body=%s", tc.voter, code, body)
		}
	}

	// Probe fail-closed HTTP signed ingress with tainted error carrying canaryVetoReason; neither recording nor telemetry may retain it.
	badPartialPayload := fmt.Sprintf(`{"name":"nex_accord_resolve","arguments":{"swarm_id":%q,"caller_conv_id":%q,"gate_id":"g_mcp_sealed_rec","threshold_partial":{"accord_id":"%s","accord_id":"%s","reason":%q}}}`,
		sid, coordConv, strings.Repeat("a", 64), strings.Repeat("a", 64), canaryVetoReason)
	if code, res, _ := postMCP(badPartialPayload); code != http.StatusOK || !res.IsError {
		t.Fatalf("expected fail-closed duplicate threshold_partial over HTTP, got code=%d res=%+v", code, res)
	}

	// Check live HTTP telemetry endpoint and telemetry sinks contain zero custody/opening/policy canaries.
	telReq := httptest.NewRequest(http.MethodGet, "/api/swarms/"+sid+"/telemetry", nil)
	telReq.Header.Set("X-Sidecar-Token", "mcp-custody-tok")
	telW := httptest.NewRecorder()
	handler.ServeHTTP(telW, telReq)
	if telW.Code != http.StatusOK {
		t.Fatalf("GET telemetry failed: code=%d body=%s", telW.Code, telW.Body.String())
	}
	oracle.AssertCleanBytes(t, "http-telemetry", telW.Body.Bytes())
	if !strings.Contains(telW.Body.String(), string(swarm.BallotPrivacyTwoPhaseSealed)) {
		t.Fatalf("expected two_phase_sealed privacy rollup in telemetry, got %s", telW.Body.String())
	}
	oracle.AssertCleanJSON(t, "telemetry-mcp-snap", telemetry.Default().MCP.Snapshot())
	oracle.AssertCleanJSON(t, "telemetry-nexum-snap", telemetry.Default().Nexum.Snapshot())

	frames := readAllFrames(t, rec, sid, key)
	for i, f := range frames {
		oracle.AssertCleanString(t, fmt.Sprintf("mcp-rec-frame[%d].Op", i), f.Op)
		oracle.AssertCleanString(t, fmt.Sprintf("mcp-rec-frame[%d].Payload", i), f.Payload)
	}
	if diskBytes, err := os.ReadFile(recordingFilePath(dataDir, sid)); err != nil {
		t.Fatalf("read encrypted .nfr file: %v", err)
	} else {
		oracle.AssertCleanBytes(t, "mcp-nfr-disk", diskBytes)
	}
	if polBytes, err := os.ReadFile(policyPath); err != nil {
		t.Fatalf("read policy file: %v", err)
	} else {
		oracle.AssertCleanBytes(t, "mcp-policy-file", polBytes)
	}
	oracle.AssertCleanString(t, "mcp-policy-source", pol.Source())
	oracle.AssertCleanBytes(t, "mcp-custody-logs", logBuf.Bytes())
}
