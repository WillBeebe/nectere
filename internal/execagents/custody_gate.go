package execagents

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/buildbroker"
	"github.com/WillBeebe/nectere/internal/release"
	"github.com/WillBeebe/nexum/v3/nex"
	_ "modernc.org/sqlite"
)

const (
	custodyGateAgentName = "custody-gate"

	// EnvCustodyGateConfig is the optional environment variable pointing to a
	// CustodyGateConfig JSON file when nectere-custody-gate starts via multicall CLI.
	EnvCustodyGateConfig = "NECTERE_CUSTODY_GATE_CONFIG"

	// Wire-compatible Ed25519 domain separators matching comlinkbridge verbatim
	// (without importing internal/comlinkbridge).
	CustodyGateApplyResponseSignDomain  = "comlink/custody-apply-response/v1\x00"
	CustodyGateStatusResponseSignDomain = "comlink/custody-status-response/v1\x00"
	CustodyGateActionCardReplySchema    = "comlink.action_card_reply/v1"
	CustodyGateActionCardWirePrefix     = "comlink-action-card-reply-v1\n"
	CustodyGateActionCardSignDomain     = "comlink/action-card-reply/v1"

	// CustodyGatePolicyHashDomain domain-separates deterministic CustodyGateConfig.PolicyHash().
	CustodyGatePolicyHashDomain = "nectere/custody-gate-policy/v1\x00"

	// CustodyAuditEntryDomain domain-separates hash-chained JSONL audit log entries.
	CustodyAuditEntryDomain = "nectere/custody-audit-entry/v1\x00"

	// CustodyAuditLogGenesisHash is the initial prev_hash for entry seq=1 of a custody audit log.
	CustodyAuditLogGenesisHash = "0000000000000000000000000000000000000000000000000000000000000000"

	// Structural & wire size bounds matching comlinkbridge and nexum v3.3.
	MaxCustodyGateIDBytes          = 256
	MaxCustodyGateResponseBytes    = 56000
	MaxCustodyGateReceiptJSONBytes = 16 << 10
	MaxCustodyGateOutputBytes      = 16 << 10
	MaxCustodyGateErrorBytes       = 1024
	MaxCustodyGateActionCardBytes  = 3500
	MaxCustodyGateConfigBytes      = 1 << 20
	MaxCustodyGateKeyFileBytes     = 16 << 10
	MaxCustodyGateAuditLineBytes   = 1 << 20
	DefaultMaxCustodyRequestBytes  = 4 << 20
	DefaultMaxCustodyPayloadBytes  = 8 << 20
	MaxCustodyGateClockSkew        = 1 * time.Minute
	maxGitCommandOutputBytes       = 64 << 10
	custodyGateSQLiteTimeout       = 10 * time.Second
	custodyGateSQLiteBusyMS        = 5000

	custodyGateSQLSchema = `
CREATE TABLE IF NOT EXISTS custody_actuations (
	namespace           TEXT NOT NULL,
	idempotency_key     TEXT NOT NULL,
	swarm_id            TEXT NOT NULL,
	claim_digest        TEXT NOT NULL,
	payload_sha256      TEXT NOT NULL,
	policy_hash         TEXT NOT NULL,
	external_receipt_id TEXT NOT NULL,
	response_json       BLOB NOT NULL,
	created_at_utc      TEXT NOT NULL,
	PRIMARY KEY (namespace, idempotency_key)
);`
)

var (
	ErrCustodyGateConfig         = errors.New("custody-gate: invalid configuration")
	ErrCustodyGatePolicy         = errors.New("custody-gate: policy rejected")
	ErrCustodyGateInvalidRequest = errors.New("custody-gate: invalid request")
	ErrCustodyGateConflict       = errors.New("custody-gate: idempotency key conflict")
	ErrCustodyGateReceipt        = errors.New("custody-gate: invalid execution receipt")
	ErrCustodyGateUnpinnedBroker = errors.New("custody-gate: unpinned broker key")
	ErrCustodyGatePacket         = errors.New("custody-gate: packet verification or reassembly failed")
	ErrCustodyGateActionCard     = errors.New("custody-gate: invalid or missing action card reply")
	ErrCustodyGateActuation      = errors.New("custody-gate: actuation failed")
	ErrCustodyGateAuditLog       = errors.New("custody-gate: audit log integrity or I/O error")
	ErrCustodyGateResponseSig    = errors.New("custody-gate: invalid custodian response signature")
)

// CustodyGateConfig configures a fail-closed zero-token CustodyGateEngine.
type CustodyGateConfig struct {
	CustodianPeerID        string             `json:"custodian_peer_id"`
	Policy                 nex.CustodyPolicy  `json:"policy"`
	CustodianSignerKeyPath string             `json:"custodian_signer_key_path,omitempty"`
	CustodianSignerKey     ed25519.PrivateKey `json:"-"`
	ReleaseSignerKeyPath   string             `json:"release_signer_key_path,omitempty"`
	ReleaseSignerKey       ed25519.PrivateKey `json:"-"`
	OwnerPublicKey         string             `json:"owner_public_key,omitempty"`
	OwnerPublicKeyBytes    ed25519.PublicKey  `json:"-"`
	PinnedBrokerKeys       map[string]string  `json:"pinned_broker_keys"`
	AllowedPushRemotes     []string           `json:"allowed_push_remotes,omitempty"`
	AllowedPushBranches    []string           `json:"allowed_push_branches,omitempty"`
	StateDBPath            string             `json:"state_db_path"`
	AuditLogPath           string             `json:"audit_log_path"`
	GitBinary              string             `json:"git_binary,omitempty"`
	MaxRequestBytes        int                `json:"max_request_bytes,omitempty"`
	MaxPayloadBytes        int                `json:"max_payload_bytes,omitempty"`
}

// CustodyGateApplyRequest mirrors comlinkbridge.CustodyApplyRequest on the wire
// plus optional git_push target parameters.
type CustodyGateApplyRequest struct {
	RequestID          string                 `json:"request_id"`
	IdempotencyKey     string                 `json:"idempotency_key"`
	SourcePeer         string                 `json:"source_peer"`
	Namespace          string                 `json:"namespace,omitempty"`
	Claim              nex.BoundaryProofClaim `json:"claim"`
	ReceiptJSON        []byte                 `json:"receipt_json,omitempty"`
	ActionCardReplyRaw []byte                 `json:"action_card_reply_raw,omitempty"`
	TimestampUTC       string                 `json:"timestamp_utc,omitempty"`
	Remote             string                 `json:"remote,omitempty"`
	Branch             string                 `json:"branch,omitempty"`
	TargetRef          string                 `json:"target_ref,omitempty"`
	SourceRef          string                 `json:"source_ref,omitempty"`
	Params             map[string]any         `json:"params,omitempty"`
}

// CustodyGateApplyResponse matches comlinkbridge.CustodyApplyResponse wire layout
// and Ed25519 canonical signing bytes verbatim.
type CustodyGateApplyResponse struct {
	RequestID          string         `json:"request_id"`
	IdempotencyKey     string         `json:"idempotency_key,omitempty"`
	Confirmed          bool           `json:"confirmed"`
	CustodianPeerID    string         `json:"custodian_peer_id"`
	PolicyHash         string         `json:"policy_hash"`
	ExternalReceiptID  string         `json:"external_receipt_id,omitempty"`
	PayloadSHA256      string         `json:"payload_sha256,omitempty"`
	ActionCardVerified bool           `json:"action_card_verified,omitempty"`
	Output             map[string]any `json:"output,omitempty"`
	Error              string         `json:"error,omitempty"`
	TimestampUTC       string         `json:"timestamp_utc"`
	Signature          []byte         `json:"signature"`
}

type custodyGateApplyResponseSigningPayload struct {
	RequestID          string         `json:"request_id"`
	IdempotencyKey     string         `json:"idempotency_key,omitempty"`
	Confirmed          bool           `json:"confirmed"`
	CustodianPeerID    string         `json:"custodian_peer_id"`
	PolicyHash         string         `json:"policy_hash"`
	ExternalReceiptID  string         `json:"external_receipt_id,omitempty"`
	PayloadSHA256      string         `json:"payload_sha256,omitempty"`
	ActionCardVerified bool           `json:"action_card_verified,omitempty"`
	Output             map[string]any `json:"output,omitempty"`
	Error              string         `json:"error,omitempty"`
	TimestampUTC       string         `json:"timestamp_utc"`
}

// CustodyGateStatusRequest matches comlinkbridge.CustodyStatusRequest on the wire.
type CustodyGateStatusRequest struct {
	RequestID      string `json:"request_id"`
	SourcePeer     string `json:"source_peer"`
	SwarmID        string `json:"swarm_id"`
	Namespace      string `json:"namespace"`
	IdempotencyKey string `json:"idempotency_key"`
	EffectID       string `json:"effect_id,omitempty"`
	TimestampUTC   string `json:"timestamp_utc,omitempty"`
}

// CustodyGateStatusResponse matches comlinkbridge.CustodyStatusResponse wire layout
// and Ed25519 canonical signing bytes verbatim.
type CustodyGateStatusResponse struct {
	RequestID          string         `json:"request_id"`
	SwarmID            string         `json:"swarm_id"`
	Namespace          string         `json:"namespace"`
	IdempotencyKey     string         `json:"idempotency_key"`
	Found              bool           `json:"found"`
	Confirmed          bool           `json:"confirmed"`
	Status             string         `json:"status,omitempty"`
	CustodianPeerID    string         `json:"custodian_peer_id"`
	PolicyHash         string         `json:"policy_hash,omitempty"`
	ExternalReceiptID  string         `json:"external_receipt_id,omitempty"`
	PayloadSHA256      string         `json:"payload_sha256,omitempty"`
	ActionCardVerified bool           `json:"action_card_verified,omitempty"`
	Output             map[string]any `json:"output,omitempty"`
	Error              string         `json:"error,omitempty"`
	TimestampUTC       string         `json:"timestamp_utc"`
	Signature          []byte         `json:"signature"`
}

type custodyGateStatusResponseSigningPayload struct {
	RequestID          string         `json:"request_id"`
	SwarmID            string         `json:"swarm_id"`
	Namespace          string         `json:"namespace"`
	IdempotencyKey     string         `json:"idempotency_key"`
	Found              bool           `json:"found"`
	Confirmed          bool           `json:"confirmed"`
	Status             string         `json:"status,omitempty"`
	CustodianPeerID    string         `json:"custodian_peer_id"`
	PolicyHash         string         `json:"policy_hash,omitempty"`
	ExternalReceiptID  string         `json:"external_receipt_id,omitempty"`
	PayloadSHA256      string         `json:"payload_sha256,omitempty"`
	ActionCardVerified bool           `json:"action_card_verified,omitempty"`
	Output             map[string]any `json:"output,omitempty"`
	Error              string         `json:"error,omitempty"`
	TimestampUTC       string         `json:"timestamp_utc"`
}

// CustodyGateTurnPayload is the deterministic turn payload accepted by CustodyGateEngine.HandleTurn.
type CustodyGateTurnPayload struct {
	Action     string                    `json:"action,omitempty"`
	Op         string                    `json:"op,omitempty"`
	ConfigPath string                    `json:"config_path,omitempty"`
	Apply      *CustodyGateApplyRequest  `json:"apply,omitempty"`
	Status     *CustodyGateStatusRequest `json:"status,omitempty"`
}

// CustodyPacketWithProof pairs a fetched SignedPacket with an optional Merkle inclusion proof.
type CustodyPacketWithProof struct {
	Packet nex.SignedPacket       `json:"packet"`
	Proof  *nex.PacketMerkleProof `json:"proof,omitempty"`
}

// CustodyPacketFetchRequest describes missing non-dark packets requested from a PacketFetcher.
type CustodyPacketFetchRequest struct {
	SwarmID       string               `json:"swarm_id"`
	Namespace     string               `json:"namespace"`
	StreamID      string               `json:"stream_id"`
	Kind          nex.PacketKind       `json:"kind"`
	AuthorPub     nex.Public           `json:"author_pub"`
	Manifest      nex.PacketManifest   `json:"manifest"`
	MissingRanges []nex.PacketSeqRange `json:"missing_ranges"`
}

// PacketFetcher supplies missing packets for selective-disclosure stream completion.
type PacketFetcher interface {
	FetchPackets(ctx context.Context, req CustodyPacketFetchRequest) ([]CustodyPacketWithProof, error)
}

// PacketFetcherFunc adapts a function to PacketFetcher.
type PacketFetcherFunc func(ctx context.Context, req CustodyPacketFetchRequest) ([]CustodyPacketWithProof, error)

func (f PacketFetcherFunc) FetchPackets(ctx context.Context, req CustodyPacketFetchRequest) ([]CustodyPacketWithProof, error) {
	return f(ctx, req)
}

// CustodyActuationInput carries verified claim, execution receipt, and reassembled payload to an actuator.
type CustodyActuationInput struct {
	Request            CustodyGateApplyRequest
	Receipt            buildbroker.ExecutionReceipt
	Payload            []byte
	ClaimDigest        string
	ActionCardVerified bool
}

// CustodyActuationResult is the structured side-effect outcome returned by a CustodyActuator.
type CustodyActuationResult struct {
	ExternalReceiptID string
	Output            map[string]any
}

// CustodyActuator performs the final side effect once all cryptographic proofs pass.
type CustodyActuator interface {
	Actuate(ctx context.Context, in CustodyActuationInput) (CustodyActuationResult, error)
}

// CustodyActuatorFunc adapts a function to CustodyActuator.
type CustodyActuatorFunc func(ctx context.Context, in CustodyActuationInput) (CustodyActuationResult, error)

func (f CustodyActuatorFunc) Actuate(ctx context.Context, in CustodyActuationInput) (CustodyActuationResult, error) {
	return f(ctx, in)
}

// CustodyAuditEntry is one line in the append-only hash-chained custody JSONL audit log.
type CustodyAuditEntry struct {
	Seq                uint64 `json:"seq"`
	TimestampUTC       string `json:"timestamp_utc"`
	CustodianPeerID    string `json:"custodian_peer_id"`
	PolicyHash         string `json:"policy_hash"`
	Action             string `json:"action"` // "apply" | "replay" | "reject"
	RequestID          string `json:"request_id,omitempty"`
	SourcePeer         string `json:"source_peer,omitempty"`
	SwarmID            string `json:"swarm_id,omitempty"`
	Namespace          string `json:"namespace,omitempty"`
	IdempotencyKey     string `json:"idempotency_key,omitempty"`
	ClaimDigest        string `json:"claim_digest,omitempty"`
	PayloadSHA256      string `json:"payload_sha256,omitempty"`
	Confirmed          bool   `json:"confirmed"`
	ActionCardVerified bool   `json:"action_card_verified,omitempty"`
	ExternalReceiptID  string `json:"external_receipt_id,omitempty"`
	Error              string `json:"error,omitempty"`
	PrevHash           string `json:"prev_hash"`
	EntryHash          string `json:"entry_hash"`
}

// CustodyGateOption customizes CustodyGateEngine actuators, packet fetching, clock, or env lookup.
type CustodyGateOption func(*custodyGateOptions)

type custodyGateOptions struct {
	actuator      CustodyActuator
	packetFetcher PacketFetcher
	clock         func() time.Time
	getenv        func(string) string
	gitBinary     string
}

// WithCustodyActuator overrides the engine's side-effect actuator (useful for custom namespaces or tests).
func WithCustodyActuator(act CustodyActuator) CustodyGateOption {
	return func(o *custodyGateOptions) { o.actuator = act }
}

// WithCustodyActuatorFunc overrides the engine's side-effect actuator with a function.
func WithCustodyActuatorFunc(fn func(ctx context.Context, in CustodyActuationInput) (CustodyActuationResult, error)) CustodyGateOption {
	if fn == nil {
		return func(*custodyGateOptions) {}
	}
	return func(o *custodyGateOptions) { o.actuator = CustodyActuatorFunc(fn) }
}

// WithCustodyPacketFetcher configures an optional PacketFetcher for selective-disclosure streams.
func WithCustodyPacketFetcher(fetcher PacketFetcher) CustodyGateOption {
	return func(o *custodyGateOptions) { o.packetFetcher = fetcher }
}

// WithCustodyClock injects a deterministic UTC clock for verification windows, timestamps, and audit entries.
func WithCustodyClock(nowFn func() time.Time) CustodyGateOption {
	return func(o *custodyGateOptions) { o.clock = nowFn }
}

// WithCustodyGetenv overrides environment variable lookup (e.g. NECTERE_CUSTODY_GATE_CONFIG).
func WithCustodyGetenv(getenv func(string) string) CustodyGateOption {
	return func(o *custodyGateOptions) { o.getenv = getenv }
}

// WithCustodyGitBinary overrides the git executable path used by the git_push actuator.
func WithCustodyGitBinary(path string) CustodyGateOption {
	return func(o *custodyGateOptions) { o.gitBinary = path }
}

type custodyKeyLock struct {
	mu   sync.Mutex
	refs int
}

// CustodyGateEngine implements the zero-token nexexec1 "custody-gate" Style #3 engine.
type CustodyGateEngine struct {
	opts custodyGateOptions

	initMu             sync.Mutex
	configured         bool
	closed             bool
	configPath         string
	cfg                CustodyGateConfig
	policyHash         string
	custodianSignerKey ed25519.PrivateKey
	custodianSignerPub ed25519.PublicKey
	releaseSignerKey   ed25519.PrivateKey
	releaseSignerPub   ed25519.PublicKey
	ownerPub           ed25519.PublicKey
	pinnedBrokerKeys   map[string]ed25519.PublicKey
	allowedRemotes     map[string]struct{}
	allowedBranches    map[string]struct{}
	maxRequestBytes    int
	maxPayloadBytes    int
	gitBinary          string
	db                 *sql.DB

	keyLocksMu sync.Mutex
	keyLocks   map[string]*custodyKeyLock

	auditMu       sync.Mutex
	auditSeq      uint64
	auditPrevHash string
}

var _ Engine = (*CustodyGateEngine)(nil)

// NewCustodyGateEngine constructs an unconfigured zero-token custody-gate Engine
// suitable for multicall CLI registration (nectere-custody-gate). Configuration is
// loaded lazily on the first HandleTurn from payload.config_path, req.Meta["config_path"],
// or NECTERE_CUSTODY_GATE_CONFIG.
func NewCustodyGateEngine(opts ...CustodyGateOption) *CustodyGateEngine {
	o := custodyGateOptions{
		clock:  func() time.Time { return time.Now().UTC() },
		getenv: os.Getenv,
	}
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	if o.clock == nil {
		o.clock = func() time.Time { return time.Now().UTC() }
	}
	if o.getenv == nil {
		o.getenv = os.Getenv
	}
	return &CustodyGateEngine{
		opts:          o,
		keyLocks:      make(map[string]*custodyKeyLock),
		auditPrevHash: CustodyAuditLogGenesisHash,
	}
}

// NewCustodyGateEngineWithConfig validates cfg, loads strict 0600 keys, initializes
// the SQLite WAL idempotency store and hash-chained audit log, and returns a ready engine.
func NewCustodyGateEngineWithConfig(cfg CustodyGateConfig, opts ...CustodyGateOption) (*CustodyGateEngine, error) {
	eng := NewCustodyGateEngine(opts...)
	if err := eng.configure(cfg, ""); err != nil {
		return nil, err
	}
	return eng, nil
}

// Name implements Engine.
func (e *CustodyGateEngine) Name() string { return custodyGateAgentName }

// Capabilities implements Engine.
func (e *CustodyGateEngine) Capabilities() []string {
	return []string{
		"custody_apply",
		"custody_status",
		"verify_boundary_proof_claim",
		"verify_execution_receipt",
		"verify_action_card_reply",
		"sqlite_idempotency_store",
		"hash_chained_audit_log",
		"release_detached_sign",
		"git_push_bundle_actuate",
		"zero_llm_tokens",
	}
}

// PolicyHash returns the deterministic 64-char hex policy hash of the configured engine.
func (e *CustodyGateEngine) PolicyHash() string {
	if e == nil {
		return ""
	}
	e.initMu.Lock()
	defer e.initMu.Unlock()
	return e.policyHash
}

// CustodianPublicKey returns a copy of the custodian's Ed25519 response-signing public key.
func (e *CustodyGateEngine) CustodianPublicKey() ed25519.PublicKey {
	if e == nil {
		return nil
	}
	e.initMu.Lock()
	defer e.initMu.Unlock()
	return bytes.Clone(e.custodianSignerPub)
}

// ReleasePublicKey returns a copy of the Ed25519 release-signing public key, if configured.
func (e *CustodyGateEngine) ReleasePublicKey() ed25519.PublicKey {
	if e == nil {
		return nil
	}
	e.initMu.Lock()
	defer e.initMu.Unlock()
	return bytes.Clone(e.releaseSignerPub)
}

// Close closes the underlying SQLite state store and marks the engine closed.
func (e *CustodyGateEngine) Close() error {
	if e == nil {
		return nil
	}
	e.initMu.Lock()
	defer e.initMu.Unlock()
	e.closed = true
	if e.db != nil {
		err := e.db.Close()
		e.db = nil
		return err
	}
	return nil
}

// LoadCustodyGateConfig reads a CustodyGateConfig JSON file while rejecting symlinks,
// non-regular files, and overly permissive modes (config mode&0o022 != 0; signer key
// mode&0o077 != 0), loads referenced signer keys, and validates all policy invariants.
func LoadCustodyGateConfig(path string) (CustodyGateConfig, error) {
	clean, raw, err := readStrictRegularFile(path, 0o022, MaxCustodyGateConfigBytes, "config")
	if err != nil {
		return CustodyGateConfig{}, fmt.Errorf("%w: %w", ErrCustodyGateConfig, err)
	}
	var cfg CustodyGateConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return CustodyGateConfig{}, fmt.Errorf("%w: decode config %s: %v", ErrCustodyGateConfig, clean, err)
	}
	baseDir := filepath.Dir(clean)
	if cfg.CustodianSignerKeyPath != "" && !filepath.IsAbs(cfg.CustodianSignerKeyPath) {
		cfg.CustodianSignerKeyPath = filepath.Join(baseDir, cfg.CustodianSignerKeyPath)
	}
	if cfg.ReleaseSignerKeyPath != "" && !filepath.IsAbs(cfg.ReleaseSignerKeyPath) {
		cfg.ReleaseSignerKeyPath = filepath.Join(baseDir, cfg.ReleaseSignerKeyPath)
	}
	if cfg.StateDBPath != "" && !filepath.IsAbs(cfg.StateDBPath) {
		cfg.StateDBPath = filepath.Join(baseDir, cfg.StateDBPath)
	}
	if cfg.AuditLogPath != "" && !filepath.IsAbs(cfg.AuditLogPath) {
		cfg.AuditLogPath = filepath.Join(baseDir, cfg.AuditLogPath)
	}
	if cfg.CustodianSignerKeyPath != "" {
		priv, err := loadStrictPrivateKeyFile(cfg.CustodianSignerKeyPath, "custodian_signer_key")
		if err != nil {
			return CustodyGateConfig{}, err
		}
		cfg.CustodianSignerKey = priv
	}
	if cfg.ReleaseSignerKeyPath != "" {
		priv, err := loadStrictPrivateKeyFile(cfg.ReleaseSignerKeyPath, "release_signer_key")
		if err != nil {
			return CustodyGateConfig{}, err
		}
		cfg.ReleaseSignerKey = priv
	}
	if err := cfg.Validate(); err != nil {
		return CustodyGateConfig{}, err
	}
	return cfg, nil
}

// Validate enforces all fail-closed invariants on cfg, including strict
// Policy.RequireActionCard == true on release, pinned broker keys, owner public key,
// and push remote/branch safety checks.
func (c CustodyGateConfig) Validate() error {
	if !validCustodyGateTextToken(c.CustodianPeerID, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid custodian_peer_id", ErrCustodyGateConfig)
	}
	if err := c.Policy.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrCustodyGatePolicy, err)
	}
	if c.Policy.Namespace == nex.CustodyNamespaceRelease && !c.Policy.RequireActionCard {
		return fmt.Errorf("%w: %w: namespace %q strictly requires require_action_card=true",
			ErrCustodyGatePolicy, nex.ErrCustodyActionCardRequired, c.Policy.Namespace)
	}
	if _, err := resolveCustodyOwnerPub(c); err != nil {
		return err
	}
	if len(c.CustodianSignerKey) == 0 && strings.TrimSpace(c.CustodianSignerKeyPath) == "" {
		return fmt.Errorf("%w: custodian signer key or custodian_signer_key_path is required", ErrCustodyGateConfig)
	}
	if len(c.CustodianSignerKey) > 0 && len(c.CustodianSignerKey) != ed25519.PrivateKeySize {
		return fmt.Errorf("%w: invalid custodian signer key length %d", ErrCustodyGateConfig, len(c.CustodianSignerKey))
	}
	if c.Policy.Namespace == nex.CustodyNamespaceRelease {
		if len(c.ReleaseSignerKey) == 0 && strings.TrimSpace(c.ReleaseSignerKeyPath) == "" {
			return fmt.Errorf("%w: release signer key or release_signer_key_path is required for release namespace", ErrCustodyGateConfig)
		}
	}
	if len(c.ReleaseSignerKey) > 0 && len(c.ReleaseSignerKey) != ed25519.PrivateKeySize {
		return fmt.Errorf("%w: invalid release signer key length %d", ErrCustodyGateConfig, len(c.ReleaseSignerKey))
	}
	brokers, err := parsePinnedBrokerKeys(c.PinnedBrokerKeys)
	if err != nil {
		return err
	}
	for brokerID, brokerPub := range brokers {
		for witnessID, pw := range c.Policy.PinnedWitnesses {
			if brokerID == witnessID {
				return fmt.Errorf("%w: %w: pinned broker_id %q collides with pinned witness",
					ErrCustodyGateConfig, nex.ErrCustodySoDViolation, brokerID)
			}
			if subtle.ConstantTimeCompare(brokerPub, pw.Public.Signing) == 1 {
				return fmt.Errorf("%w: %w: pinned broker %q shares Ed25519 key with witness %q",
					ErrCustodyGateConfig, nex.ErrCustodySoDViolation, brokerID, witnessID)
			}
		}
	}
	for _, remote := range c.AllowedPushRemotes {
		if err := validateGitPushRemote(remote); err != nil {
			return fmt.Errorf("%w: allowed_push_remotes: %w", ErrCustodyGateConfig, err)
		}
	}
	for _, branch := range c.AllowedPushBranches {
		if _, err := normalizeAndValidateGitPushBranch(branch); err != nil {
			return fmt.Errorf("%w: allowed_push_branches: %w", ErrCustodyGateConfig, err)
		}
	}
	if err := validateCustodyFilePath(c.StateDBPath, "state_db_path"); err != nil {
		return err
	}
	if err := validateCustodyFilePath(c.AuditLogPath, "audit_log_path"); err != nil {
		return err
	}
	if c.GitBinary != "" && (strings.IndexByte(c.GitBinary, 0) >= 0 || strings.TrimSpace(c.GitBinary) == "") {
		return fmt.Errorf("%w: invalid git_binary", ErrCustodyGateConfig)
	}
	if c.MaxRequestBytes < 0 {
		return fmt.Errorf("%w: negative max_request_bytes", ErrCustodyGateConfig)
	}
	if c.MaxPayloadBytes < 0 {
		return fmt.Errorf("%w: negative max_payload_bytes", ErrCustodyGateConfig)
	}
	return nil
}

// PolicyHash computes a deterministic domain-separated 64-char lowercase hex SHA-256
// commitment over the custody gate's security policy, pinned witnesses, pinned brokers,
// owner public key, and push allowlists.
func (c CustodyGateConfig) PolicyHash() string {
	type canonicalWitness struct {
		ID            string `json:"id"`
		OperatorID    string `json:"operator_id"`
		SigningHex    string `json:"signing_hex"`
		EncryptionHex string `json:"encryption_hex,omitempty"`
	}
	type canonicalBroker struct {
		ID         string `json:"id"`
		SigningHex string `json:"signing_hex"`
	}
	type canonicalPolicy struct {
		CustodianPeerID          string             `json:"custodian_peer_id"`
		Namespace                string             `json:"namespace"`
		MinWitnesses             int                `json:"min_witnesses"`
		RequireDistinctOperators bool               `json:"require_distinct_operators"`
		RequireCompleteStream    bool               `json:"require_complete_stream"`
		RequireActionCard        bool               `json:"require_action_card"`
		MaxClaimAgeNs            int64              `json:"max_claim_age_ns"`
		AllowedKinds             []string           `json:"allowed_kinds"`
		PinnedWitnesses          []canonicalWitness `json:"pinned_witnesses"`
		PinnedBrokers            []canonicalBroker  `json:"pinned_brokers"`
		OwnerPublicKeyHex        string             `json:"owner_public_key_hex,omitempty"`
		AllowedPushRemotes       []string           `json:"allowed_push_remotes,omitempty"`
		AllowedPushBranches      []string           `json:"allowed_push_branches,omitempty"`
	}

	kinds := make([]string, 0, len(c.Policy.AllowedKinds))
	for _, k := range c.Policy.AllowedKinds {
		kinds = append(kinds, string(k))
	}
	slices.Sort(kinds)
	kinds = slices.Compact(kinds)

	witnesses := make([]canonicalWitness, 0, len(c.Policy.PinnedWitnesses))
	for id, pw := range c.Policy.PinnedWitnesses {
		witnesses = append(witnesses, canonicalWitness{
			ID:            id,
			OperatorID:    pw.OperatorID,
			SigningHex:    hex.EncodeToString(pw.Public.Signing),
			EncryptionHex: hex.EncodeToString(pw.Public.Encryption),
		})
	}
	sort.Slice(witnesses, func(i, j int) bool { return witnesses[i].ID < witnesses[j].ID })

	brokers := make([]canonicalBroker, 0, len(c.PinnedBrokerKeys))
	for id, rawKey := range c.PinnedBrokerKeys {
		normKey := strings.TrimSpace(rawKey)
		if pub, err := release.ParsePublicKey(normKey); err == nil {
			normKey = hex.EncodeToString(pub)
		}
		brokers = append(brokers, canonicalBroker{ID: strings.TrimSpace(id), SigningHex: normKey})
	}
	sort.Slice(brokers, func(i, j int) bool { return brokers[i].ID < brokers[j].ID })

	ownerHex := ""
	if len(c.OwnerPublicKeyBytes) == ed25519.PublicKeySize {
		ownerHex = hex.EncodeToString(c.OwnerPublicKeyBytes)
	} else if trimmed := strings.TrimSpace(c.OwnerPublicKey); trimmed != "" {
		if pub, err := release.ParsePublicKey(trimmed); err == nil {
			ownerHex = hex.EncodeToString(pub)
		} else {
			ownerHex = trimmed
		}
	}

	remotes := make([]string, 0, len(c.AllowedPushRemotes))
	for _, r := range c.AllowedPushRemotes {
		remotes = append(remotes, strings.TrimSpace(r))
	}
	slices.Sort(remotes)
	remotes = slices.Compact(remotes)

	branches := make([]string, 0, len(c.AllowedPushBranches))
	for _, b := range c.AllowedPushBranches {
		if norm, err := normalizeAndValidateGitPushBranch(b); err == nil {
			branches = append(branches, norm)
		} else {
			branches = append(branches, strings.TrimSpace(b))
		}
	}
	slices.Sort(branches)
	branches = slices.Compact(branches)

	raw, _ := json.Marshal(canonicalPolicy{
		CustodianPeerID:          strings.TrimSpace(c.CustodianPeerID),
		Namespace:                strings.TrimSpace(c.Policy.Namespace),
		MinWitnesses:             c.Policy.MinWitnesses,
		RequireDistinctOperators: c.Policy.RequireDistinctOperators,
		RequireCompleteStream:    c.Policy.RequireCompleteStream,
		RequireActionCard:        c.Policy.RequireActionCard,
		MaxClaimAgeNs:            int64(c.Policy.MaxClaimAge),
		AllowedKinds:             kinds,
		PinnedWitnesses:          witnesses,
		PinnedBrokers:            brokers,
		OwnerPublicKeyHex:        ownerHex,
		AllowedPushRemotes:       remotes,
		AllowedPushBranches:      branches,
	})
	h := sha256.New()
	_, _ = h.Write([]byte(CustodyGatePolicyHashDomain))
	_, _ = h.Write(raw)
	return hex.EncodeToString(h.Sum(nil))
}

func (e *CustodyGateEngine) configure(cfg CustodyGateConfig, configPath string) error {
	e.initMu.Lock()
	defer e.initMu.Unlock()
	if e.closed {
		return errors.New("custody-gate: engine is closed")
	}

	resolvedCfg := cfg
	if strings.TrimSpace(resolvedCfg.CustodianSignerKeyPath) != "" {
		priv, err := loadStrictPrivateKeyFile(resolvedCfg.CustodianSignerKeyPath, "custodian_signer_key")
		if err != nil {
			return err
		}
		if len(resolvedCfg.CustodianSignerKey) == 0 {
			resolvedCfg.CustodianSignerKey = priv
		} else {
			clear(priv)
		}
	}
	if strings.TrimSpace(resolvedCfg.ReleaseSignerKeyPath) != "" {
		priv, err := loadStrictPrivateKeyFile(resolvedCfg.ReleaseSignerKeyPath, "release_signer_key")
		if err != nil {
			return err
		}
		if len(resolvedCfg.ReleaseSignerKey) == 0 {
			resolvedCfg.ReleaseSignerKey = priv
		} else {
			clear(priv)
		}
	}
	if err := resolvedCfg.Validate(); err != nil {
		return err
	}

	custPriv := bytes.Clone(resolvedCfg.CustodianSignerKey)
	custPub, ok := ed25519.PrivateKey(custPriv).Public().(ed25519.PublicKey)
	if !ok || validateCustodyEd25519Pub(custPub) != nil {
		return fmt.Errorf("%w: invalid custodian Ed25519 signing key", ErrCustodyGateConfig)
	}

	var relPriv ed25519.PrivateKey
	var relPub ed25519.PublicKey
	if len(resolvedCfg.ReleaseSignerKey) > 0 {
		relPriv = bytes.Clone(resolvedCfg.ReleaseSignerKey)
		var rok bool
		relPub, rok = relPriv.Public().(ed25519.PublicKey)
		if !rok || validateCustodyEd25519Pub(relPub) != nil {
			return fmt.Errorf("%w: invalid release Ed25519 signing key", ErrCustodyGateConfig)
		}
	}

	ownerPub, err := resolveCustodyOwnerPub(resolvedCfg)
	if err != nil {
		return err
	}
	brokers, err := parsePinnedBrokerKeys(resolvedCfg.PinnedBrokerKeys)
	if err != nil {
		return err
	}

	allowedRemotes := make(map[string]struct{}, len(resolvedCfg.AllowedPushRemotes))
	for _, r := range resolvedCfg.AllowedPushRemotes {
		allowedRemotes[strings.TrimSpace(r)] = struct{}{}
	}
	allowedBranches := make(map[string]struct{}, len(resolvedCfg.AllowedPushBranches))
	for _, b := range resolvedCfg.AllowedPushBranches {
		norm, err := normalizeAndValidateGitPushBranch(b)
		if err != nil {
			return fmt.Errorf("%w: allowed_push_branches: %w", ErrCustodyGateConfig, err)
		}
		allowedBranches[norm] = struct{}{}
	}

	// Verify existing audit log (if present) before opening state DB so tampering or
	// symlink/permission attacks fail closed at startup.
	auditSeq, auditPrevHash, err := initCustodyAuditState(resolvedCfg.AuditLogPath)
	if err != nil {
		return err
	}

	db, err := openCustodySQLiteWAL(resolvedCfg.StateDBPath)
	if err != nil {
		return err
	}

	maxReq := posOr(resolvedCfg.MaxRequestBytes, DefaultMaxCustodyRequestBytes)
	maxPay := posOr(resolvedCfg.MaxPayloadBytes, DefaultMaxCustodyPayloadBytes)
	gitBin := firstNonEmpty(e.opts.gitBinary, resolvedCfg.GitBinary, "git")

	e.cfg = resolvedCfg
	e.configPath = configPath
	e.policyHash = resolvedCfg.PolicyHash()
	e.custodianSignerKey = custPriv
	e.custodianSignerPub = bytes.Clone(custPub)
	e.releaseSignerKey = relPriv
	e.releaseSignerPub = bytes.Clone(relPub)
	e.ownerPub = bytes.Clone(ownerPub)
	e.pinnedBrokerKeys = brokers
	e.allowedRemotes = allowedRemotes
	e.allowedBranches = allowedBranches
	e.maxRequestBytes = maxReq
	e.maxPayloadBytes = maxPay
	e.gitBinary = gitBin
	e.db = db
	e.auditSeq = auditSeq
	e.auditPrevHash = auditPrevHash
	e.configured = true
	return nil
}

func (e *CustodyGateEngine) ensureConfigured(configPath string) error {
	e.initMu.Lock()
	if e.closed {
		e.initMu.Unlock()
		return errors.New("custody-gate: engine is closed")
	}
	if e.configured {
		existingPath := e.configPath
		e.initMu.Unlock()
		if trimmed := strings.TrimSpace(configPath); trimmed != "" && existingPath != "" && filepath.Clean(trimmed) != filepath.Clean(existingPath) {
			return fmt.Errorf("%w: refusing runtime config_path override", ErrCustodyGatePolicy)
		}
		return nil
	}
	e.initMu.Unlock()

	trimmed := strings.TrimSpace(configPath)
	if trimmed == "" {
		return fmt.Errorf("%w: custody gate config not configured", ErrCustodyGateConfig)
	}
	cfg, err := LoadCustodyGateConfig(trimmed)
	if err != nil {
		return err
	}
	return e.configure(cfg, filepath.Clean(trimmed))
}

func (e *CustodyGateEngine) nowUTC() time.Time {
	if e != nil && e.opts.clock != nil {
		return e.opts.clock().UTC()
	}
	return time.Now().UTC()
}

// HandleTurn implements execagents.Engine with zero LLM calls and zero MCP calls,
// supporting deterministic "apply" and "status" operations.
func (e *CustodyGateEngine) HandleTurn(ctx context.Context, _ SidecarClient, _ activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	if e == nil {
		return failClosed(custodyGateAgentName, "nil custody gate engine")
	}
	raw := bytes.TrimSpace(req.Payload)
	if len(raw) == 0 {
		if p := strings.TrimSpace(req.Prompt); strings.HasPrefix(p, "{") {
			raw = []byte(p)
		}
	}
	if len(raw) == 0 {
		return failClosed(custodyGateAgentName, "empty custody-gate turn payload")
	}

	var env CustodyGateTurnPayload
	if err := json.Unmarshal(raw, &env); err != nil {
		return TurnResponse{Action: "error", Summary: "invalid custody-gate payload"}, fmt.Errorf("%s: parse payload: %w", custodyGateAgentName, err)
	}

	cfgPath := firstNonEmpty(env.ConfigPath, req.Meta["config_path"], e.opts.getenv(EnvCustodyGateConfig))
	if err := e.ensureConfigured(cfgPath); err != nil {
		return failClosed(custodyGateAgentName, err.Error())
	}

	action := strings.ToLower(strings.TrimSpace(firstNonEmpty(env.Action, env.Op)))
	if action == "" {
		switch {
		case env.Apply != nil:
			action = "apply"
		case env.Status != nil:
			action = "status"
		}
	}

	switch action {
	case "apply", "custody_apply":
		var applyReq CustodyGateApplyRequest
		if env.Apply != nil {
			applyReq = *env.Apply
		} else {
			if err := json.Unmarshal(raw, &applyReq); err != nil {
				return TurnResponse{Action: "error", Summary: "invalid custody apply request"}, fmt.Errorf("%s: decode apply request: %w", custodyGateAgentName, err)
			}
		}
		resp, err := e.Apply(ctx, applyReq)
		if err != nil {
			return TurnResponse{
				Action:  "rejected",
				Summary: fmt.Sprintf("custody-gate rejected %s: %v", applyReq.IdempotencyKey, err),
				Data:    resp,
			}, err
		}
		return TurnResponse{
			Action:  "applied",
			Summary: fmt.Sprintf("custody-gate confirmed %s/%s (receipt=%s)", applyReq.Claim.Namespace, applyReq.IdempotencyKey, resp.ExternalReceiptID),
			Data:    resp,
		}, nil

	case "status", "custody_status":
		var statusReq CustodyGateStatusRequest
		if env.Status != nil {
			statusReq = *env.Status
		} else {
			if err := json.Unmarshal(raw, &statusReq); err != nil {
				return TurnResponse{Action: "error", Summary: "invalid custody status request"}, fmt.Errorf("%s: decode status request: %w", custodyGateAgentName, err)
			}
		}
		resp, err := e.Status(ctx, statusReq)
		if err != nil {
			return TurnResponse{
				Action:  "fail_closed",
				Summary: fmt.Sprintf("custody-gate status failed: %v", err),
				Data:    resp,
			}, err
		}
		return TurnResponse{
			Action:  "status",
			Summary: fmt.Sprintf("custody-gate status %s/%s found=%v confirmed=%v", statusReq.Namespace, statusReq.IdempotencyKey, resp.Found, resp.Confirmed),
			Data:    resp,
		}, nil

	default:
		return failClosed(custodyGateAgentName, fmt.Sprintf("unsupported action %q (want apply or status)", action))
	}
}

// Apply verifies and executes a blind-effect custody request strictly fail-closed in order:
//  1. request/size bounds
//  2. namespace & release RequireActionCard check
//  3. SQLite (namespace, idempotency_key) replay lookup under per-key concurrency serialization
//  4. nex.VerifyBoundaryProofClaim
//  5. broker ExecutionReceipt SHA-256, pinned key, Ed25519 signature, ExitCode==0, SoD, OutputArtifactSHA256
//  6. AllowedKinds-only non-dark packet reassembly + SHA-256 binding
//  7. ActionCard Ed25519 reply verification (required on release / RequireActionCard; verified if non-empty elsewhere)
//  8. actuation
//  9. durable SQLite persist
//  10. hash-chained JSONL audit log append (rejected attempts are also logged)
//  11. custodian Ed25519 response signature matching comlinkbridge.SignCustodyApplyResponse verbatim
func (e *CustodyGateEngine) Apply(ctx context.Context, req CustodyGateApplyRequest) (CustodyGateApplyResponse, error) {
	if e == nil {
		return CustodyGateApplyResponse{}, fmt.Errorf("%w: nil custody gate engine", ErrCustodyGateConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return CustodyGateApplyResponse{}, err
	}

	e.initMu.Lock()
	configured := e.configured
	closed := e.closed
	e.initMu.Unlock()
	if closed || !configured {
		return CustodyGateApplyResponse{}, fmt.Errorf("%w: custody gate engine not initialized", ErrCustodyGateConfig)
	}

	now := e.nowUTC()
	reject := func(claimDigest string, cause error) (CustodyGateApplyResponse, error) {
		auditErr := e.appendAuditEntry(CustodyAuditEntry{
			TimestampUTC:    now.Format(time.RFC3339Nano),
			CustodianPeerID: e.cfg.CustodianPeerID,
			PolicyHash:      e.policyHash,
			Action:          "reject",
			RequestID:       sanitizeAuditString(req.RequestID, MaxCustodyGateIDBytes),
			SourcePeer:      sanitizeAuditString(req.SourcePeer, MaxCustodyGateIDBytes),
			SwarmID:         sanitizeAuditString(req.Claim.SwarmID, MaxCustodyGateIDBytes),
			Namespace:       sanitizeAuditString(firstNonEmpty(req.Claim.Namespace, req.Namespace), 64),
			IdempotencyKey:  sanitizeAuditString(firstNonEmpty(req.IdempotencyKey, req.Claim.IdempotencyKey), MaxCustodyGateIDBytes),
			ClaimDigest:     claimDigest,
			PayloadSHA256:   sanitizeAuditString(req.Claim.PayloadSHA256, 64),
			Confirmed:       false,
			Error:           truncateCustodyGateError(cause.Error()),
		})
		if auditErr != nil {
			cause = fmt.Errorf("%w (audit log error: %v)", cause, auditErr)
		}
		resp := e.buildRejectedApplyResponse(req, now, cause)
		return resp, cause
	}

	// Step 1: Request & size bounds validation.
	effectiveReply, err := e.validateApplyRequestBounds(req)
	if err != nil {
		return reject("", err)
	}

	// Step 2: Namespace & release RequireActionCard enforcement.
	ns := strings.ToLower(strings.TrimSpace(req.Claim.Namespace))
	if ns != e.cfg.Policy.Namespace {
		return reject("", fmt.Errorf("%w: request namespace %q does not match configured namespace %q",
			ErrCustodyGatePolicy, ns, e.cfg.Policy.Namespace))
	}
	if ns == nex.CustodyNamespaceRelease && !e.cfg.Policy.RequireActionCard {
		return reject("", fmt.Errorf("%w: %w: namespace %q requires require_action_card=true",
			ErrCustodyGatePolicy, nex.ErrCustodyActionCardRequired, ns))
	}
	requireActionCard := e.cfg.Policy.RequireActionCard || ns == nex.CustodyNamespaceRelease
	if requireActionCard && len(bytes.TrimSpace(effectiveReply)) == 0 {
		return reject("", fmt.Errorf("%w: %w: namespace %q requires signed ActionCard approval",
			ErrCustodyGateActionCard, nex.ErrCustodyActionCardRequired, ns))
	}

	normalizedClaim := req.Claim
	if len(bytes.TrimSpace(effectiveReply)) > 0 {
		normalizedClaim.ActionReply = slices.Clone(effectiveReply)
	}
	claimDigest, err := nex.ComputeBoundaryClaimDigest(normalizedClaim)
	if err != nil {
		return reject("", fmt.Errorf("%w: compute claim digest: %v", ErrCustodyGateInvalidRequest, err))
	}

	// Step 3: SQLite (namespace, idempotency_key) replay lookup under per-key lock.
	unlockKey := e.lockIdempotencyKey(ns, req.IdempotencyKey)
	defer unlockKey()

	if cached, found, err := e.lookupReplayRecord(ctx, ns, req.IdempotencyKey, claimDigest, req.Claim.PayloadSHA256); err != nil {
		return reject(claimDigest, err)
	} else if found {
		outResp := cached
		if outResp.RequestID != req.RequestID {
			rebound := outResp.Clone()
			rebound.RequestID = req.RequestID
			signedRebound, sErr := SignCustodyGateApplyResponse(e.custodianSignerKey, rebound)
			if sErr != nil {
				return reject(claimDigest, sErr)
			}
			outResp = signedRebound
		}
		if err := e.appendAuditEntry(CustodyAuditEntry{
			TimestampUTC:       now.Format(time.RFC3339Nano),
			CustodianPeerID:    e.cfg.CustodianPeerID,
			PolicyHash:         e.policyHash,
			Action:             "replay",
			RequestID:          req.RequestID,
			SourcePeer:         req.SourcePeer,
			SwarmID:            req.Claim.SwarmID,
			Namespace:          ns,
			IdempotencyKey:     req.IdempotencyKey,
			ClaimDigest:        claimDigest,
			PayloadSHA256:      outResp.PayloadSHA256,
			Confirmed:          outResp.Confirmed,
			ActionCardVerified: outResp.ActionCardVerified,
			ExternalReceiptID:  outResp.ExternalReceiptID,
		}); err != nil {
			return reject(claimDigest, err)
		}
		return outResp, nil
	}

	// Step 4: Verify Nexum v3.3 BoundaryProofClaim (witness pinning, SoD, Merkle proofs, non-dark kind, window).
	if err := nex.VerifyBoundaryProofClaim(normalizedClaim, e.cfg.Policy, now); err != nil {
		return reject(claimDigest, err)
	}
	if err := e.verifyWitnessSigningKeyDisjointness(normalizedClaim); err != nil {
		return reject(claimDigest, err)
	}

	// Step 5: Verify broker ExecutionReceipt (digest, pinned key, Ed25519 sig, ExitCode==0, SoD, OutputArtifactSHA256).
	receipt, err := e.verifyExecutionReceipt(req.ReceiptJSON, normalizedClaim)
	if err != nil {
		return reject(claimDigest, err)
	}

	// Step 6: AllowedKinds-only non-dark packet reassembly + constant-time SHA-256 == PayloadSHA256 == OutputArtifactSHA256.
	payload, err := e.reassembleAndVerifyPayload(ctx, normalizedClaim, receipt)
	if err != nil {
		return reject(claimDigest, err)
	}

	// Step 7: ActionCard Ed25519 reply verification.
	actionCardVerified, err := VerifyCustodyGateActionCardReplyWithExpiry(
		normalizedClaim,
		req.ActionCardReplyRaw,
		e.ownerPub,
		requireActionCard,
		time.Time{},
		now,
	)
	if err != nil {
		return reject(claimDigest, err)
	}

	// Step 8: Actuate verified effect.
	actRes, err := e.actuate(ctx, CustodyActuationInput{
		Request:            req,
		Receipt:            receipt,
		Payload:            payload,
		ClaimDigest:        claimDigest,
		ActionCardVerified: actionCardVerified,
	})
	if err != nil {
		return reject(claimDigest, err)
	}

	// Normalize Output through JSON round-trip before signing so SQLite cached copies
	// always produce byte-for-byte identical canonical signing bytes after unmarshaling.
	normOutput, err := canonicalizeCustodyOutputMap(actRes.Output)
	if err != nil {
		return reject(claimDigest, fmt.Errorf("%w: %v", ErrCustodyGateActuation, err))
	}

	// Step 11 (sign response before durable SQLite storage so replays serve the signed response).
	unsignedResp := CustodyGateApplyResponse{
		RequestID:          req.RequestID,
		IdempotencyKey:     req.IdempotencyKey,
		Confirmed:          true,
		CustodianPeerID:    e.cfg.CustodianPeerID,
		PolicyHash:         e.policyHash,
		ExternalReceiptID:  actRes.ExternalReceiptID,
		PayloadSHA256:      normalizedClaim.PayloadSHA256,
		ActionCardVerified: actionCardVerified,
		Output:             normOutput,
		TimestampUTC:       now.Format(time.RFC3339Nano),
	}
	signedResp, err := SignCustodyGateApplyResponse(e.custodianSignerKey, unsignedResp)
	if err != nil {
		return reject(claimDigest, err)
	}

	// Step 9: Durable SQLite persist (strict INSERT on PRIMARY KEY (namespace, idempotency_key)).
	if err := e.persistActuationRecord(ctx, ns, req.IdempotencyKey, normalizedClaim.SwarmID, claimDigest, normalizedClaim.PayloadSHA256, signedResp); err != nil {
		return reject(claimDigest, err)
	}

	// Step 10: Hash-chained JSONL audit log append.
	if err := e.appendAuditEntry(CustodyAuditEntry{
		TimestampUTC:       now.Format(time.RFC3339Nano),
		CustodianPeerID:    e.cfg.CustodianPeerID,
		PolicyHash:         e.policyHash,
		Action:             "apply",
		RequestID:          req.RequestID,
		SourcePeer:         req.SourcePeer,
		SwarmID:            normalizedClaim.SwarmID,
		Namespace:          ns,
		IdempotencyKey:     req.IdempotencyKey,
		ClaimDigest:        claimDigest,
		PayloadSHA256:      normalizedClaim.PayloadSHA256,
		Confirmed:          true,
		ActionCardVerified: actionCardVerified,
		ExternalReceiptID:  signedResp.ExternalReceiptID,
	}); err != nil {
		return signedResp, err
	}

	return signedResp, nil
}

// Status queries durable SQLite actuation state for (namespace, idempotency_key)
// and returns a canonically Ed25519-signed CustodyGateStatusResponse.
func (e *CustodyGateEngine) Status(ctx context.Context, req CustodyGateStatusRequest) (CustodyGateStatusResponse, error) {
	if e == nil {
		return CustodyGateStatusResponse{}, fmt.Errorf("%w: nil custody gate engine", ErrCustodyGateConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return CustodyGateStatusResponse{}, err
	}

	e.initMu.Lock()
	configured := e.configured
	closed := e.closed
	e.initMu.Unlock()
	if closed || !configured {
		return CustodyGateStatusResponse{}, fmt.Errorf("%w: custody gate engine not initialized", ErrCustodyGateConfig)
	}

	if err := validateCustodyGateStatusRequest(req); err != nil {
		return CustodyGateStatusResponse{}, err
	}
	ns := strings.ToLower(strings.TrimSpace(req.Namespace))
	if ns != e.cfg.Policy.Namespace {
		return CustodyGateStatusResponse{}, fmt.Errorf("%w: status namespace %q does not match configured namespace %q",
			ErrCustodyGatePolicy, ns, e.cfg.Policy.Namespace)
	}

	now := e.nowUTC()
	var (
		swarmID string
		rawResp []byte
	)
	err := retryCustodySQLiteBusy(ctx, func() error {
		return e.db.QueryRowContext(
			ctx,
			`SELECT swarm_id, response_json FROM custody_actuations WHERE namespace = ? AND idempotency_key = ?`,
			ns, req.IdempotencyKey,
		).Scan(&swarmID, &rawResp)
	})
	if errors.Is(err, sql.ErrNoRows) {
		resp := CustodyGateStatusResponse{
			RequestID:       req.RequestID,
			SwarmID:         req.SwarmID,
			Namespace:       ns,
			IdempotencyKey:  req.IdempotencyKey,
			Found:           false,
			Confirmed:       false,
			Status:          "not_found",
			CustodianPeerID: e.cfg.CustodianPeerID,
			PolicyHash:      e.policyHash,
			TimestampUTC:    now.Format(time.RFC3339Nano),
		}
		return SignCustodyGateStatusResponse(e.custodianSignerKey, resp)
	}
	if err != nil {
		return CustodyGateStatusResponse{}, fmt.Errorf("custody-gate: query status: %w", err)
	}

	// Prevent cross-swarm status probing.
	if subtle.ConstantTimeCompare([]byte(swarmID), []byte(req.SwarmID)) != 1 {
		resp := CustodyGateStatusResponse{
			RequestID:       req.RequestID,
			SwarmID:         req.SwarmID,
			Namespace:       ns,
			IdempotencyKey:  req.IdempotencyKey,
			Found:           false,
			Confirmed:       false,
			Status:          "not_found",
			CustodianPeerID: e.cfg.CustodianPeerID,
			PolicyHash:      e.policyHash,
			TimestampUTC:    now.Format(time.RFC3339Nano),
		}
		return SignCustodyGateStatusResponse(e.custodianSignerKey, resp)
	}

	var cached CustodyGateApplyResponse
	if err := json.Unmarshal(rawResp, &cached); err != nil {
		return CustodyGateStatusResponse{}, fmt.Errorf("custody-gate: decode cached actuation response: %w", err)
	}
	if err := VerifyCustodyGateApplyResponse(cached, e.custodianSignerPub); err != nil {
		return CustodyGateStatusResponse{}, fmt.Errorf("custody-gate: cached actuation signature check failed: %w", err)
	}

	statusLabel := "confirmed"
	if !cached.Confirmed {
		statusLabel = "rejected"
	}
	resp := CustodyGateStatusResponse{
		RequestID:          req.RequestID,
		SwarmID:            req.SwarmID,
		Namespace:          ns,
		IdempotencyKey:     req.IdempotencyKey,
		Found:              true,
		Confirmed:          cached.Confirmed,
		Status:             statusLabel,
		CustodianPeerID:    e.cfg.CustodianPeerID,
		PolicyHash:         e.policyHash,
		ExternalReceiptID:  cached.ExternalReceiptID,
		PayloadSHA256:      cached.PayloadSHA256,
		ActionCardVerified: cached.ActionCardVerified,
		Output:             maps.Clone(cached.Output),
		Error:              cached.Error,
		TimestampUTC:       now.Format(time.RFC3339Nano),
	}
	return SignCustodyGateStatusResponse(e.custodianSignerKey, resp)
}

func (e *CustodyGateEngine) validateApplyRequestBounds(req CustodyGateApplyRequest) ([]byte, error) {
	if !validCustodyGateToken(req.RequestID, MaxCustodyGateIDBytes, false) {
		return nil, fmt.Errorf("%w: invalid request_id", ErrCustodyGateInvalidRequest)
	}
	if !validCustodyGateToken(req.IdempotencyKey, MaxCustodyGateIDBytes, false) {
		return nil, fmt.Errorf("%w: invalid idempotency_key", ErrCustodyGateInvalidRequest)
	}
	if !validCustodyGateToken(req.SourcePeer, MaxCustodyGateIDBytes, false) {
		return nil, fmt.Errorf("%w: invalid source_peer", ErrCustodyGateInvalidRequest)
	}
	if len(req.ReceiptJSON) > MaxCustodyGateReceiptJSONBytes {
		return nil, fmt.Errorf("%w: receipt_json %d bytes exceeds %d", ErrCustodyGateInvalidRequest, len(req.ReceiptJSON), MaxCustodyGateReceiptJSONBytes)
	}
	if len(req.ReceiptJSON) > 0 && !json.Valid(req.ReceiptJSON) {
		return nil, fmt.Errorf("%w: receipt_json is not valid JSON", ErrCustodyGateInvalidRequest)
	}
	if len(req.ActionCardReplyRaw) > MaxCustodyGateActionCardBytes {
		return nil, fmt.Errorf("%w: action_card_reply_raw %d bytes exceeds %d", ErrCustodyGateActionCard, len(req.ActionCardReplyRaw), MaxCustodyGateActionCardBytes)
	}
	if len(req.Claim.ActionReply) > MaxCustodyGateActionCardBytes {
		return nil, fmt.Errorf("%w: claim.action_reply %d bytes exceeds %d", ErrCustodyGateActionCard, len(req.Claim.ActionReply), MaxCustodyGateActionCardBytes)
	}
	trimmedRaw := bytes.TrimSpace(req.ActionCardReplyRaw)
	trimmedClaim := bytes.TrimSpace(req.Claim.ActionReply)
	if len(trimmedRaw) > 0 && len(trimmedClaim) > 0 && !bytes.Equal(trimmedRaw, trimmedClaim) {
		return nil, fmt.Errorf("%w: action_card_reply_raw conflicts with claim.action_reply", ErrCustodyGateActionCard)
	}
	effectiveReply := req.ActionCardReplyRaw
	if len(trimmedRaw) == 0 {
		effectiveReply = req.Claim.ActionReply
	}
	if err := req.Claim.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCustodyGateInvalidRequest, err)
	}
	if req.IdempotencyKey != req.Claim.IdempotencyKey {
		return nil, fmt.Errorf("%w: idempotency_key %q != claim %q", ErrCustodyGateInvalidRequest, req.IdempotencyKey, req.Claim.IdempotencyKey)
	}
	if req.Namespace != "" && req.Namespace != req.Claim.Namespace {
		return nil, fmt.Errorf("%w: namespace %q != claim %q", ErrCustodyGateInvalidRequest, req.Namespace, req.Claim.Namespace)
	}
	if req.TimestampUTC != "" {
		if _, err := parseCustodyTimestampUTC(req.TimestampUTC); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrCustodyGateInvalidRequest, err)
		}
	}
	if _, err := marshalCustodyJSONBounded(req, e.maxRequestBytes, "custody_apply_request"); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCustodyGateInvalidRequest, err)
	}
	return effectiveReply, nil
}

func (e *CustodyGateEngine) verifyWitnessSigningKeyDisjointness(claim nex.BoundaryProofClaim) error {
	seenSigning := make(map[string]string, len(claim.Reviews))
	authorSigningHex := hex.EncodeToString(claim.AuthorPub.Signing)
	for _, rev := range claim.Reviews {
		pw, ok := e.cfg.Policy.PinnedWitnesses[rev.ReviewerID]
		if !ok {
			return fmt.Errorf("%w: witness %q not pinned", nex.ErrCustodyUnpinnedWitness, rev.ReviewerID)
		}
		wHex := hex.EncodeToString(pw.Public.Signing)
		if subtle.ConstantTimeCompare([]byte(wHex), []byte(authorSigningHex)) == 1 {
			return fmt.Errorf("%w: witness %q shares Ed25519 signing key with author", nex.ErrCustodySoDViolation, rev.ReviewerID)
		}
		if prevID, dup := seenSigning[wHex]; dup {
			return fmt.Errorf("%w: witnesses %q and %q share the same Ed25519 signing key", nex.ErrCustodySoDViolation, prevID, rev.ReviewerID)
		}
		seenSigning[wHex] = rev.ReviewerID
	}
	return nil
}

func (e *CustodyGateEngine) verifyExecutionReceipt(receiptJSON []byte, claim nex.BoundaryProofClaim) (buildbroker.ExecutionReceipt, error) {
	if len(bytes.TrimSpace(receiptJSON)) == 0 {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: receipt_json is required", ErrCustodyGateReceipt)
	}
	gotDigest := sha256HexBytes(receiptJSON)
	if subtle.ConstantTimeCompare([]byte(gotDigest), []byte(claim.ExecutionReceiptDigest)) != 1 {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: sha256(receipt_json) %s != claim.execution_receipt_digest %s",
			ErrCustodyGateReceipt, gotDigest, claim.ExecutionReceiptDigest)
	}
	var receipt buildbroker.ExecutionReceipt
	if err := json.Unmarshal(receiptJSON, &receipt); err != nil {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: decode receipt_json: %v", ErrCustodyGateReceipt, err)
	}
	brokerID := strings.TrimSpace(claim.BrokerID)
	if brokerID == "" {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: %w: claim.broker_id is required", ErrCustodyGateReceipt, nex.ErrCustodySoDViolation)
	}
	if subtle.ConstantTimeCompare([]byte(receipt.RunnerID), []byte(brokerID)) != 1 {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: %w: receipt runner_id %q does not match claim.broker_id %q",
			ErrCustodyGateReceipt, nex.ErrCustodySoDViolation, receipt.RunnerID, brokerID)
	}

	authorID := claim.AuthorPub.ID()
	if receipt.RunnerID == authorID {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: receipt runner_id %q matches claim author", nex.ErrCustodySoDViolation, receipt.RunnerID)
	}
	for _, rev := range claim.Reviews {
		if receipt.RunnerID == rev.ReviewerID {
			return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: receipt runner_id %q matches witness %q", nex.ErrCustodySoDViolation, receipt.RunnerID, rev.ReviewerID)
		}
	}

	brokerPub, ok := e.pinnedBrokerKeys[brokerID]
	if !ok {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: broker_id %q is not in pinned_broker_keys", ErrCustodyGateUnpinnedBroker, brokerID)
	}
	if subtle.ConstantTimeCompare(brokerPub, claim.AuthorPub.Signing) == 1 {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: broker %q Ed25519 key collides with claim author", nex.ErrCustodySoDViolation, brokerID)
	}
	for _, rev := range claim.Reviews {
		if pw, hasW := e.cfg.Policy.PinnedWitnesses[rev.ReviewerID]; hasW && subtle.ConstantTimeCompare(brokerPub, pw.Public.Signing) == 1 {
			return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: broker %q Ed25519 key collides with witness %q", nex.ErrCustodySoDViolation, brokerID, rev.ReviewerID)
		}
	}

	if err := buildbroker.VerifyExecutionReceipt(receipt, brokerPub); err != nil {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: %w", ErrCustodyGateReceipt, err)
	}
	if receipt.ExitCode != 0 {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: non-zero exit_code %d", ErrCustodyGateReceipt, receipt.ExitCode)
	}
	if receipt.OutputArtifactSHA256 == "" ||
		subtle.ConstantTimeCompare([]byte(receipt.OutputArtifactSHA256), []byte(claim.PayloadSHA256)) != 1 {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: %w: receipt output_artifact_sha256 %q != claim payload_sha256 %q",
			ErrCustodyGateReceipt, nex.ErrCustodyPayloadMismatch, receipt.OutputArtifactSHA256, claim.PayloadSHA256)
	}
	return receipt, nil
}

func (e *CustodyGateEngine) reassembleAndVerifyPayload(
	ctx context.Context,
	claim nex.BoundaryProofClaim,
	receipt buildbroker.ExecutionReceipt,
) ([]byte, error) {
	if nex.IsDarkPacketKind(claim.PayloadKind) || nex.IsDarkPacketKind(claim.Manifest.Kind) || nex.IsDarkPacketKind(claim.Seal.Kind) {
		return nil, fmt.Errorf("%w: dark packet kind %q is forbidden", nex.ErrCustodyDisallowedKind, claim.PayloadKind)
	}
	if !slices.Contains(e.cfg.Policy.AllowedKinds, claim.PayloadKind) {
		return nil, fmt.Errorf("%w: packet kind %q not in allowed_kinds", nex.ErrCustodyDisallowedKind, claim.PayloadKind)
	}
	if claim.Manifest.Kind != claim.PayloadKind || claim.Seal.Kind != claim.PayloadKind {
		return nil, fmt.Errorf("%w: stream kind mismatch between claim, manifest, and seal", ErrCustodyGatePacket)
	}
	if claim.Manifest.TotalBytes > uint64(e.maxPayloadBytes) {
		return nil, fmt.Errorf("%w: stream total_bytes %d exceeds max_payload_bytes %d", ErrCustodyGatePacket, claim.Manifest.TotalBytes, e.maxPayloadBytes)
	}

	verifier, err := nex.NewPacketStreamVerifierFromManifest(claim.AuthorPub, claim.Manifest)
	if err != nil {
		return nil, fmt.Errorf("%w: init stream verifier: %v", ErrCustodyGatePacket, err)
	}

	var selectedBuf bytes.Buffer
	for i, pkt := range claim.SelectedPackets {
		if nex.IsDarkPacketKind(pkt.Kind) {
			return nil, fmt.Errorf("%w: dark packet kind %q in selected_packets[%d]", nex.ErrCustodyDisallowedKind, pkt.Kind, i)
		}
		if !slices.Contains(e.cfg.Policy.AllowedKinds, pkt.Kind) || pkt.Kind != claim.PayloadKind {
			return nil, fmt.Errorf("%w: disallowed packet kind %q in selected_packets[%d]", nex.ErrCustodyDisallowedKind, pkt.Kind, i)
		}
		if err := verifier.VerifyPacketAt(pkt, claim.Proofs[i]); err != nil {
			return nil, fmt.Errorf("%w: verify selected packet[%d]: %v", ErrCustodyGatePacket, i, err)
		}
		if selectedBuf.Len()+len(pkt.PayloadBytes) > e.maxPayloadBytes {
			return nil, fmt.Errorf("%w: selected payload exceeds max_payload_bytes %d", ErrCustodyGatePacket, e.maxPayloadBytes)
		}
		_, _ = selectedBuf.Write(pkt.PayloadBytes)
	}

	var payload []byte
	if verifier.Complete() {
		if err := verifier.VerifySeal(claim.Seal); err != nil {
			return nil, fmt.Errorf("%w: verify stream seal: %v", ErrCustodyGatePacket, err)
		}
		var fullBuf bytes.Buffer
		if _, err := verifier.Reassemble(&fullBuf); err != nil {
			return nil, fmt.Errorf("%w: reassemble complete stream: %v", ErrCustodyGatePacket, err)
		}
		payload = fullBuf.Bytes()
	} else if e.opts.packetFetcher != nil {
		missing := verifier.MissingRanges()
		fetched, err := e.opts.packetFetcher.FetchPackets(ctx, CustodyPacketFetchRequest{
			SwarmID:       claim.SwarmID,
			Namespace:     claim.Namespace,
			StreamID:      claim.Manifest.StreamID,
			Kind:          claim.PayloadKind,
			AuthorPub:     claim.AuthorPub,
			Manifest:      claim.Manifest,
			MissingRanges: missing,
		})
		if err != nil {
			return nil, fmt.Errorf("%w: fetch missing packets: %v", ErrCustodyGatePacket, err)
		}
		sort.Slice(fetched, func(i, j int) bool { return fetched[i].Packet.Seq < fetched[j].Packet.Seq })
		for i, item := range fetched {
			if nex.IsDarkPacketKind(item.Packet.Kind) {
				return nil, fmt.Errorf("%w: fetched packet[%d] has dark kind %q", nex.ErrCustodyDisallowedKind, i, item.Packet.Kind)
			}
			if !slices.Contains(e.cfg.Policy.AllowedKinds, item.Packet.Kind) || item.Packet.Kind != claim.PayloadKind {
				return nil, fmt.Errorf("%w: fetched packet[%d] has disallowed kind %q", nex.ErrCustodyDisallowedKind, i, item.Packet.Kind)
			}
			if verifier.HasSeq(item.Packet.Seq) {
				continue
			}
			if item.Proof != nil {
				if err := verifier.VerifyPacketAt(item.Packet, *item.Proof); err != nil {
					return nil, fmt.Errorf("%w: verify fetched packet seq=%d: %v", ErrCustodyGatePacket, item.Packet.Seq, err)
				}
			} else {
				if err := verifier.VerifyNext(item.Packet); err != nil {
					return nil, fmt.Errorf("%w: verify fetched sequential packet seq=%d: %v", ErrCustodyGatePacket, item.Packet.Seq, err)
				}
			}
		}
		if !verifier.Complete() {
			return nil, fmt.Errorf("%w: packet stream still incomplete after fetch (missing=%v)", ErrCustodyGatePacket, verifier.MissingRanges())
		}
		if err := verifier.VerifySeal(claim.Seal); err != nil {
			return nil, fmt.Errorf("%w: verify fetched stream seal: %v", ErrCustodyGatePacket, err)
		}
		var fullBuf bytes.Buffer
		if _, err := verifier.Reassemble(&fullBuf); err != nil {
			return nil, fmt.Errorf("%w: reassemble fetched stream: %v", ErrCustodyGatePacket, err)
		}
		fullSHA := sha256HexBytes(fullBuf.Bytes())
		if subtle.ConstantTimeCompare([]byte(fullSHA), []byte(claim.PayloadSHA256)) == 1 {
			payload = fullBuf.Bytes()
		} else {
			payload = selectedBuf.Bytes()
		}
	} else {
		// Selective disclosure without PacketFetcher: SelectedPackets were already verified
		// against Manifest.MerkleRoot via PacketStreamVerifier.VerifyPacketAt, and Seal was
		// verified against AuthorPub & Manifest by nex.VerifyBoundaryProofClaim.
		if e.cfg.Policy.RequireCompleteStream {
			return nil, fmt.Errorf("%w: complete stream required (have %d of %d packets)",
				ErrCustodyGatePacket, len(claim.SelectedPackets), claim.Manifest.TotalPackets)
		}
		payload = selectedBuf.Bytes()
	}

	if len(payload) > e.maxPayloadBytes {
		return nil, fmt.Errorf("%w: reassembled payload %d bytes exceeds max %d", ErrCustodyGatePacket, len(payload), e.maxPayloadBytes)
	}
	gotSHA := sha256HexBytes(payload)
	if subtle.ConstantTimeCompare([]byte(gotSHA), []byte(claim.PayloadSHA256)) != 1 {
		return nil, fmt.Errorf("%w: reassembled sha256 %s != claim payload_sha256 %s",
			nex.ErrCustodyPayloadMismatch, gotSHA, claim.PayloadSHA256)
	}
	if subtle.ConstantTimeCompare([]byte(gotSHA), []byte(receipt.OutputArtifactSHA256)) != 1 {
		return nil, fmt.Errorf("%w: reassembled sha256 %s != receipt output_artifact_sha256 %s",
			nex.ErrCustodyPayloadMismatch, gotSHA, receipt.OutputArtifactSHA256)
	}
	return payload, nil
}

func (e *CustodyGateEngine) actuate(ctx context.Context, in CustodyActuationInput) (CustodyActuationResult, error) {
	if e.opts.actuator != nil {
		return e.opts.actuator.Actuate(ctx, in)
	}
	switch e.cfg.Policy.Namespace {
	case nex.CustodyNamespaceRelease:
		return e.actuateRelease(in)
	case nex.CustodyNamespaceGitPush:
		return e.actuateGitPush(ctx, in)
	default:
		return CustodyActuationResult{}, fmt.Errorf("%w: no built-in actuator configured for namespace %q", ErrCustodyGateActuation, e.cfg.Policy.Namespace)
	}
}

func (e *CustodyGateEngine) actuateRelease(in CustodyActuationInput) (CustodyActuationResult, error) {
	if len(e.releaseSignerKey) != ed25519.PrivateKeySize || len(e.releaseSignerPub) != ed25519.PublicKeySize {
		return CustodyActuationResult{}, fmt.Errorf("%w: release signing key not configured", ErrCustodyGateActuation)
	}
	manifest, err := release.ParseManifestJSON(in.Payload)
	if err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: parse release manifest: %v", ErrCustodyGateActuation, err)
	}
	if err := manifest.ValidateUnsigned(); err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: validate release manifest: %v", ErrCustodyGateActuation, err)
	}
	keyID := release.KeyID(e.releaseSignerPub)
	if manifest.KeyID != "" && manifest.KeyID != keyID {
		return CustodyActuationResult{}, fmt.Errorf("%w: manifest key_id %q does not match release signer key_id %q",
			ErrCustodyGateActuation, manifest.KeyID, keyID)
	}
	sig, err := release.SignManifestDetached(manifest, e.releaseSignerKey)
	if err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: sign detached release manifest: %v", ErrCustodyGateActuation, err)
	}
	sigHex, err := release.EncodeSignatureHex(sig)
	if err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: encode detached signature: %v", ErrCustodyGateActuation, err)
	}
	if _, err := release.VerifyManifestJSON(in.Payload, []byte(sigHex), e.releaseSignerPub); err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: self-verify release manifest signature failed: %v", ErrCustodyGateActuation, err)
	}
	return CustodyActuationResult{
		ExternalReceiptID: fmt.Sprintf("release:%s:%s:%s", manifest.Version, keyID, shortHex(in.Request.Claim.PayloadSHA256)),
		Output: map[string]any{
			"signature_hex": sigHex,
			"key_id":        keyID,
			"version":       manifest.Version,
			"channel":       manifest.Channel,
			"git_sha":       manifest.GitSHA,
		},
	}, nil
}

func (e *CustodyGateEngine) actuateGitPush(ctx context.Context, in CustodyActuationInput) (CustodyActuationResult, error) {
	remote := firstNonEmpty(in.Request.Remote, custodyStringParam(in.Request.Params, "remote"))
	rawBranch := firstNonEmpty(in.Request.TargetRef, in.Request.Branch, custodyStringParam(in.Request.Params, "target_ref"), custodyStringParam(in.Request.Params, "branch"))
	sourceRef := firstNonEmpty(in.Request.SourceRef, custodyStringParam(in.Request.Params, "source_ref"))

	if err := validateGitPushRemote(remote); err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: %w", ErrCustodyGatePolicy, err)
	}
	targetRef, err := normalizeAndValidateGitPushBranch(rawBranch)
	if err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: %w", ErrCustodyGatePolicy, err)
	}
	if sourceRef != "" {
		if err := validateGitBundleSourceRef(sourceRef); err != nil {
			return CustodyActuationResult{}, fmt.Errorf("%w: %w", ErrCustodyGatePolicy, err)
		}
	}
	if _, ok := e.allowedRemotes[remote]; !ok {
		return CustodyActuationResult{}, fmt.Errorf("%w: remote %q is not in allowed_push_remotes", ErrCustodyGatePolicy, remote)
	}
	if _, ok := e.allowedBranches[targetRef]; !ok {
		return CustodyActuationResult{}, fmt.Errorf("%w: target branch %q is not in allowed_push_branches", ErrCustodyGatePolicy, targetRef)
	}

	if len(in.Payload) == 0 || (!bytes.HasPrefix(in.Payload, []byte("# v2 git bundle\n")) && !bytes.HasPrefix(in.Payload, []byte("# v3 git bundle\n"))) {
		return CustodyActuationResult{}, fmt.Errorf("%w: payload is not a valid git bundle", ErrCustodyGateActuation)
	}

	tmpDir, err := os.MkdirTemp("", "nectere-custody-git-*")
	if err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: create temp dir: %v", ErrCustodyGateActuation, err)
	}
	defer os.RemoveAll(tmpDir)
	_ = os.Chmod(tmpDir, 0o700)

	bundlePath := filepath.Join(tmpDir, "verified.bundle")
	if err := os.WriteFile(bundlePath, in.Payload, 0o600); err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: write bundle file: %v", ErrCustodyGateActuation, err)
	}
	bareDir := filepath.Join(tmpDir, "bare.git")
	if err := os.Mkdir(bareDir, 0o700); err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: mkdir bare repo: %v", ErrCustodyGateActuation, err)
	}

	if _, err := e.runGit(ctx, tmpDir, "", "init", "--bare", "--quiet", bareDir); err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: git init --bare: %v", ErrCustodyGateActuation, err)
	}
	if _, err := e.runGit(ctx, tmpDir, bareDir, "bundle", "verify", bundlePath); err != nil {
		// Support incremental bundles whose prerequisites already live on the allowlisted target ref.
		_, fetchErr := e.runGit(ctx, tmpDir, bareDir, "fetch", "--no-tags", "--", remote, targetRef+":refs/custody/remote-base")
		if fetchErr != nil {
			return CustodyActuationResult{}, fmt.Errorf("%w: git bundle verify failed: %v", ErrCustodyGateActuation, err)
		}
		if _, verifyErr := e.runGit(ctx, tmpDir, bareDir, "bundle", "verify", bundlePath); verifyErr != nil {
			return CustodyActuationResult{}, fmt.Errorf("%w: git bundle verify failed: %v", ErrCustodyGateActuation, verifyErr)
		}
	}

	unbundleOut, err := e.runGit(ctx, tmpDir, bareDir, "bundle", "unbundle", bundlePath)
	if err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: git bundle unbundle failed: %v", ErrCustodyGateActuation, err)
	}
	oid, err := selectBundleCommitOID(unbundleOut, sourceRef, targetRef)
	if err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: %v", ErrCustodyGateActuation, err)
	}
	objType, err := e.runGit(ctx, tmpDir, bareDir, "cat-file", "-t", oid)
	if err != nil || strings.TrimSpace(objType) != "commit" {
		return CustodyActuationResult{}, fmt.Errorf("%w: bundle ref %s is not a commit object", ErrCustodyGateActuation, oid)
	}

	const dstRef = "refs/custody/verified"
	if _, err := e.runGit(ctx, tmpDir, bareDir, "update-ref", "--", dstRef, oid); err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: git update-ref failed: %v", ErrCustodyGateActuation, err)
	}

	// Non-force push with explicit "--" separator, GIT_TERMINAL_PROMPT=0, and zero shell interpolation.
	refspec := dstRef + ":" + targetRef
	if _, err := e.runGit(ctx, tmpDir, bareDir, "push", "--", remote, refspec); err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: git push failed: %v", ErrCustodyGateActuation, err)
	}

	return CustodyActuationResult{
		ExternalReceiptID: fmt.Sprintf("git_push:%s:%s", shortHex(oid), shortHex(in.Request.Claim.PayloadSHA256)),
		Output: map[string]any{
			"remote":     remote,
			"target_ref": targetRef,
			"commit_sha": oid,
		},
	}, nil
}

func (e *CustodyGateEngine) runGit(ctx context.Context, workDir, gitDir string, args ...string) (string, error) {
	fullArgs := make([]string, 0, len(args)+6)
	if gitDir != "" {
		fullArgs = append(fullArgs, "--git-dir="+gitDir)
	}
	fullArgs = append(fullArgs, "-c", "core.hooksPath=/dev/null", "-c", "gc.auto=0")
	fullArgs = append(fullArgs, args...)

	cmd := exec.CommandContext(ctx, e.gitBinary, fullArgs...)
	cmd.Dir = workDir
	cmd.Env = scrubbedGitEnv(workDir)

	var stdout, stderr custodyLimitedBuffer
	stdout.limit = maxGitCommandOutputBytes
	stderr.limit = maxGitCommandOutputBytes
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		detail := strings.TrimSpace(stderr.String())
		if detail == "" {
			detail = strings.TrimSpace(stdout.String())
		}
		if detail != "" {
			return "", fmt.Errorf("%v: %s", err, truncateString(detail, 512))
		}
		return "", err
	}
	return stdout.String(), nil
}

func scrubbedGitEnv(homeDir string) []string {
	env := []string{
		"GIT_TERMINAL_PROMPT=0",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"HOME=" + homeDir,
	}
	pathVal := os.Getenv("PATH")
	if strings.TrimSpace(pathVal) == "" {
		pathVal = "/usr/bin:/bin"
	}
	env = append(env, "PATH="+pathVal)
	for _, k := range []string{"SSH_AUTH_SOCK", "GIT_SSL_CAINFO", "SSL_CERT_FILE", "HTTPS_PROXY", "HTTP_PROXY", "NO_PROXY"} {
		if v, ok := os.LookupEnv(k); ok && strings.IndexByte(v, 0) < 0 {
			env = append(env, k+"="+v)
		}
	}
	return env
}

type custodyLimitedBuffer struct {
	buf   bytes.Buffer
	limit int
}

func (b *custodyLimitedBuffer) Write(p []byte) (int, error) {
	if b.limit <= 0 {
		return len(p), nil
	}
	rem := b.limit - b.buf.Len()
	if rem > 0 {
		if len(p) > rem {
			_, _ = b.buf.Write(p[:rem])
		} else {
			_, _ = b.buf.Write(p)
		}
	}
	return len(p), nil
}

func (b *custodyLimitedBuffer) String() string { return b.buf.String() }

func selectBundleCommitOID(unbundleOutput, sourceRef, targetRef string) (string, error) {
	type refEntry struct {
		oid string
		ref string
	}
	var entries []refEntry
	for _, line := range strings.Split(unbundleOutput, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		oid, ref, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		oid = strings.TrimSpace(oid)
		ref = strings.TrimSpace(ref)
		if !isValidGitOIDHex(oid) || ref == "" {
			continue
		}
		entries = append(entries, refEntry{oid: oid, ref: ref})
	}
	if len(entries) == 0 {
		return "", errors.New("git bundle contained no refs")
	}
	if sourceRef != "" {
		wantFull := sourceRef
		if !strings.HasPrefix(wantFull, "refs/") && wantFull != "HEAD" {
			wantFull = "refs/heads/" + wantFull
		}
		for _, ent := range entries {
			if ent.ref == sourceRef || ent.ref == wantFull {
				return ent.oid, nil
			}
		}
		return "", fmt.Errorf("requested source_ref %q not found in git bundle", sourceRef)
	}
	for _, ent := range entries {
		if ent.ref == targetRef {
			return ent.oid, nil
		}
	}
	if len(entries) == 1 {
		return entries[0].oid, nil
	}
	for _, ent := range entries {
		if ent.ref == "HEAD" {
			return ent.oid, nil
		}
	}
	return "", fmt.Errorf("git bundle has %d refs and none matched %q; specify source_ref", len(entries), targetRef)
}

func isValidGitOIDHex(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func (e *CustodyGateEngine) buildRejectedApplyResponse(req CustodyGateApplyRequest, now time.Time, cause error) CustodyGateApplyResponse {
	resp := CustodyGateApplyResponse{
		RequestID:       req.RequestID,
		IdempotencyKey:  req.IdempotencyKey,
		Confirmed:       false,
		CustodianPeerID: e.cfg.CustodianPeerID,
		PolicyHash:      e.policyHash,
		PayloadSHA256:   req.Claim.PayloadSHA256,
		Error:           truncateCustodyGateError(cause.Error()),
		TimestampUTC:    now.Format(time.RFC3339Nano),
	}
	if !isValidCustodySHA256Hex(resp.PayloadSHA256) {
		resp.PayloadSHA256 = ""
	}
	if !validCustodyGateToken(resp.IdempotencyKey, MaxCustodyGateIDBytes, true) {
		resp.IdempotencyKey = ""
	}
	if validCustodyGateToken(resp.RequestID, MaxCustodyGateIDBytes, false) && len(e.custodianSignerKey) == ed25519.PrivateKeySize {
		if signed, err := SignCustodyGateApplyResponse(e.custodianSignerKey, resp); err == nil {
			return signed
		}
	}
	return resp
}

// --- Per-key concurrency locking & SQLite WAL idempotency store ---

func (e *CustodyGateEngine) lockIdempotencyKey(namespace, idempotencyKey string) func() {
	k := namespace + "\x00" + idempotencyKey
	e.keyLocksMu.Lock()
	kl := e.keyLocks[k]
	if kl == nil {
		kl = &custodyKeyLock{}
		e.keyLocks[k] = kl
	}
	kl.refs++
	e.keyLocksMu.Unlock()

	kl.mu.Lock()
	return func() {
		kl.mu.Unlock()
		e.keyLocksMu.Lock()
		kl.refs--
		if kl.refs == 0 {
			delete(e.keyLocks, k)
		}
		e.keyLocksMu.Unlock()
	}
}

func (e *CustodyGateEngine) lookupReplayRecord(
	ctx context.Context,
	namespace, idempotencyKey, claimDigest, payloadSHA256 string,
) (CustodyGateApplyResponse, bool, error) {
	var (
		storedClaimDigest string
		storedPayloadSHA  string
		rawResp           []byte
	)
	err := retryCustodySQLiteBusy(ctx, func() error {
		return e.db.QueryRowContext(
			ctx,
			`SELECT claim_digest, payload_sha256, response_json FROM custody_actuations WHERE namespace = ? AND idempotency_key = ?`,
			namespace, idempotencyKey,
		).Scan(&storedClaimDigest, &storedPayloadSHA, &rawResp)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return CustodyGateApplyResponse{}, false, nil
	}
	if err != nil {
		return CustodyGateApplyResponse{}, false, fmt.Errorf("custody-gate: query idempotency store: %w", err)
	}
	if subtle.ConstantTimeCompare([]byte(storedClaimDigest), []byte(claimDigest)) != 1 ||
		subtle.ConstantTimeCompare([]byte(storedPayloadSHA), []byte(payloadSHA256)) != 1 {
		return CustodyGateApplyResponse{}, false, fmt.Errorf("%w: (%s, %s) already committed with a different claim_digest or payload_sha256",
			ErrCustodyGateConflict, namespace, idempotencyKey)
	}
	var cached CustodyGateApplyResponse
	if err := json.Unmarshal(rawResp, &cached); err != nil {
		return CustodyGateApplyResponse{}, false, fmt.Errorf("custody-gate: corrupt cached response json: %w", err)
	}
	if err := VerifyCustodyGateApplyResponse(cached, e.custodianSignerPub); err != nil {
		return CustodyGateApplyResponse{}, false, fmt.Errorf("custody-gate: cached response signature verification failed: %w", err)
	}
	return cached, true, nil
}

func (e *CustodyGateEngine) persistActuationRecord(
	ctx context.Context,
	namespace, idempotencyKey, swarmID, claimDigest, payloadSHA256 string,
	resp CustodyGateApplyResponse,
) error {
	rawResp, err := json.Marshal(resp)
	if err != nil {
		return fmt.Errorf("custody-gate: marshal signed response: %w", err)
	}
	return retryCustodySQLiteBusy(ctx, func() error {
		_, execErr := e.db.ExecContext(
			ctx,
			`INSERT INTO custody_actuations(
				namespace, idempotency_key, swarm_id, claim_digest, payload_sha256,
				policy_hash, external_receipt_id, response_json, created_at_utc
			) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			namespace, idempotencyKey, swarmID, claimDigest, payloadSHA256,
			resp.PolicyHash, resp.ExternalReceiptID, rawResp, resp.TimestampUTC,
		)
		if execErr != nil {
			if strings.Contains(strings.ToLower(execErr.Error()), "unique constraint") {
				return fmt.Errorf("%w: (%s, %s) concurrently committed", ErrCustodyGateConflict, namespace, idempotencyKey)
			}
			return fmt.Errorf("custody-gate: persist actuation record: %w", execErr)
		}
		return nil
	})
}

func openCustodySQLiteWAL(dbPath string) (*sql.DB, error) {
	clean, err := checkNoSymlinkAndPerm(dbPath, 0o077, "state_db_path")
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCustodyGateConfig, err)
	}
	for _, sidecar := range []string{clean + "-wal", clean + "-shm"} {
		if _, err := checkNoSymlinkAndPerm(sidecar, 0o077, "state_db_sidecar"); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrCustodyGateConfig, err)
		}
	}
	if err := os.MkdirAll(filepath.Dir(clean), 0o700); err != nil {
		return nil, fmt.Errorf("%w: mkdir state_db_path parent: %v", ErrCustodyGateConfig, err)
	}
	// Pre-create with strict 0600 permissions so the file is never world/group-readable.
	if f, err := os.OpenFile(clean, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600); err == nil {
		_ = f.Chmod(0o600)
		_ = f.Close()
	} else if !errors.Is(err, os.ErrExist) {
		return nil, fmt.Errorf("%w: create state_db_path %s: %v", ErrCustodyGateConfig, clean, err)
	}

	absPath, err := filepath.Abs(clean)
	if err != nil {
		return nil, fmt.Errorf("%w: abs state_db_path: %v", ErrCustodyGateConfig, err)
	}
	slash := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slash, "/") {
		slash = "/" + slash
	}
	dsn := (&url.URL{
		Scheme:   "file",
		Path:     slash,
		RawQuery: fmt.Sprintf("_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=busy_timeout(%d)&_pragma=foreign_keys(ON)", custodyGateSQLiteBusyMS),
	}).String()

	ctx, cancel := context.WithTimeout(context.Background(), custodyGateSQLiteTimeout)
	defer cancel()

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("%w: open sqlite %s: %v", ErrCustodyGateConfig, clean, err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("%w: ping sqlite %s: %v", ErrCustodyGateConfig, clean, err)
	}
	if err := retryCustodySQLiteBusy(ctx, func() error {
		_, eErr := db.ExecContext(ctx, custodyGateSQLSchema)
		return eErr
	}); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("%w: init sqlite schema: %v", ErrCustodyGateConfig, err)
	}

	_ = os.Chmod(clean, 0o600)
	for _, sidecar := range []string{clean + "-wal", clean + "-shm"} {
		if info, sErr := os.Lstat(sidecar); sErr == nil && info.Mode().IsRegular() {
			_ = os.Chmod(sidecar, 0o600)
		}
	}
	if _, err := checkNoSymlinkAndPerm(clean, 0o077, "state_db_path"); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("%w: %w", ErrCustodyGateConfig, err)
	}
	return db, nil
}

func isCustodySQLiteBusyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "sqlite_busy") || strings.Contains(msg, "database is locked") || strings.Contains(msg, "database table is locked")
}

func retryCustodySQLiteBusy(ctx context.Context, fn func() error) error {
	var err error
	backoff := 2 * time.Millisecond
	for attempt := 0; attempt < 8; attempt++ {
		if err = fn(); err == nil || !isCustodySQLiteBusyErr(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 32*time.Millisecond)
	}
	return err
}

// --- Hash-chained JSONL Audit Log ---

func computeCustodyAuditEntryHash(e CustodyAuditEntry) (string, error) {
	cp := e
	cp.EntryHash = ""
	raw, err := json.Marshal(cp)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	_, _ = h.Write([]byte(CustodyAuditEntryDomain))
	_, _ = h.Write(raw)
	return hex.EncodeToString(h.Sum(nil)), nil
}

// VerifyCustodyAuditLog verifies that path is a regular non-symlink file with strict
// mode (mode&0o077 == 0) and that every JSONL entry forms an unbroken domain-separated
// SHA-256 hash chain from CustodyAuditLogGenesisHash with contiguous sequence numbers.
func VerifyCustodyAuditLog(path string) ([]CustodyAuditEntry, error) {
	clean, err := validatePathClean(path, "audit_log_path")
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCustodyGateAuditLog, err)
	}
	linfo, err := os.Lstat(clean)
	if err != nil {
		return nil, fmt.Errorf("%w: stat %s: %v", ErrCustodyGateAuditLog, clean, err)
	}
	if linfo.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: refusing symlink audit log %s", ErrCustodyGateAuditLog, clean)
	}
	if !linfo.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: refusing non-regular audit log %s", ErrCustodyGateAuditLog, clean)
	}
	if perm := linfo.Mode().Perm(); perm&0o077 != 0 {
		return nil, fmt.Errorf("%w: insecure audit log permissions %04o (require 0600)", ErrCustodyGateAuditLog, perm)
	}

	f, err := os.Open(clean)
	if err != nil {
		return nil, fmt.Errorf("%w: open %s: %v", ErrCustodyGateAuditLog, clean, err)
	}
	defer f.Close()

	finfo, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("%w: fstat %s: %v", ErrCustodyGateAuditLog, clean, err)
	}
	if !os.SameFile(linfo, finfo) || !finfo.Mode().IsRegular() || finfo.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%w: audit log %s changed or has insecure mode", ErrCustodyGateAuditLog, clean)
	}

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 16*1024), MaxCustodyGateAuditLineBytes)

	var entries []CustodyAuditEntry
	expectedPrev := CustodyAuditLogGenesisHash
	var expectedSeq uint64 = 1

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var ent CustodyAuditEntry
		if err := json.Unmarshal([]byte(line), &ent); err != nil {
			return nil, fmt.Errorf("%w: decode entry %d: %v", ErrCustodyGateAuditLog, expectedSeq, err)
		}
		if ent.Seq != expectedSeq {
			return nil, fmt.Errorf("%w: entry seq %d != expected %d", ErrCustodyGateAuditLog, ent.Seq, expectedSeq)
		}
		if _, err := parseCustodyTimestampUTC(ent.TimestampUTC); err != nil {
			return nil, fmt.Errorf("%w: entry %d timestamp: %v", ErrCustodyGateAuditLog, ent.Seq, err)
		}
		if !isValidCustodySHA256Hex(ent.PrevHash) || !isValidCustodySHA256Hex(ent.EntryHash) {
			return nil, fmt.Errorf("%w: entry %d malformed hash", ErrCustodyGateAuditLog, ent.Seq)
		}
		if subtle.ConstantTimeCompare([]byte(ent.PrevHash), []byte(expectedPrev)) != 1 {
			return nil, fmt.Errorf("%w: entry %d prev_hash mismatch", ErrCustodyGateAuditLog, ent.Seq)
		}
		wantHash, err := computeCustodyAuditEntryHash(ent)
		if err != nil {
			return nil, fmt.Errorf("%w: compute hash for entry %d: %v", ErrCustodyGateAuditLog, ent.Seq, err)
		}
		if subtle.ConstantTimeCompare([]byte(ent.EntryHash), []byte(wantHash)) != 1 {
			return nil, fmt.Errorf("%w: entry %d entry_hash mismatch (log tampered)", ErrCustodyGateAuditLog, ent.Seq)
		}
		entries = append(entries, ent)
		expectedPrev = ent.EntryHash
		expectedSeq++
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("%w: read %s: %v", ErrCustodyGateAuditLog, clean, err)
	}
	return entries, nil
}

func initCustodyAuditState(auditPath string) (uint64, string, error) {
	clean, err := checkNoSymlinkAndPerm(auditPath, 0o077, "audit_log_path")
	if err != nil {
		return 0, "", fmt.Errorf("%w: %w", ErrCustodyGateAuditLog, err)
	}
	if _, statErr := os.Lstat(clean); errors.Is(statErr, os.ErrNotExist) {
		if err := os.MkdirAll(filepath.Dir(clean), 0o700); err != nil {
			return 0, "", fmt.Errorf("%w: mkdir audit log parent: %v", ErrCustodyGateAuditLog, err)
		}
		return 0, CustodyAuditLogGenesisHash, nil
	}
	entries, err := VerifyCustodyAuditLog(clean)
	if err != nil {
		return 0, "", err
	}
	if len(entries) == 0 {
		return 0, CustodyAuditLogGenesisHash, nil
	}
	last := entries[len(entries)-1]
	return last.Seq, last.EntryHash, nil
}

func (e *CustodyGateEngine) appendAuditEntry(entry CustodyAuditEntry) error {
	e.auditMu.Lock()
	defer e.auditMu.Unlock()

	clean, err := checkNoSymlinkAndPerm(e.cfg.AuditLogPath, 0o077, "audit_log_path")
	if err != nil {
		return fmt.Errorf("%w: %w", ErrCustodyGateAuditLog, err)
	}
	if err := os.MkdirAll(filepath.Dir(clean), 0o700); err != nil {
		return fmt.Errorf("%w: mkdir audit log parent: %v", ErrCustodyGateAuditLog, err)
	}

	linfo, lerr := os.Lstat(clean)
	existed := lerr == nil
	if lerr != nil && !errors.Is(lerr, os.ErrNotExist) {
		return fmt.Errorf("%w: stat %s: %v", ErrCustodyGateAuditLog, clean, lerr)
	}

	f, err := os.OpenFile(clean, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("%w: open %s: %v", ErrCustodyGateAuditLog, clean, err)
	}
	defer f.Close()

	finfo, err := f.Stat()
	if err != nil {
		return fmt.Errorf("%w: fstat %s: %v", ErrCustodyGateAuditLog, clean, err)
	}
	if !finfo.Mode().IsRegular() {
		return fmt.Errorf("%w: refusing non-regular audit log %s", ErrCustodyGateAuditLog, clean)
	}
	if existed && !os.SameFile(linfo, finfo) {
		return fmt.Errorf("%w: audit log %s replaced concurrently", ErrCustodyGateAuditLog, clean)
	}
	if !existed {
		if err := f.Chmod(0o600); err != nil {
			return fmt.Errorf("%w: chmod 0600 %s: %v", ErrCustodyGateAuditLog, clean, err)
		}
	} else if perm := finfo.Mode().Perm(); perm&0o077 != 0 {
		return fmt.Errorf("%w: insecure audit log permissions %04o (require 0600)", ErrCustodyGateAuditLog, perm)
	}

	entry.Seq = e.auditSeq + 1
	entry.PrevHash = e.auditPrevHash
	if entry.TimestampUTC == "" {
		entry.TimestampUTC = e.nowUTC().Format(time.RFC3339Nano)
	}
	hash, err := computeCustodyAuditEntryHash(entry)
	if err != nil {
		return fmt.Errorf("%w: hash entry: %v", ErrCustodyGateAuditLog, err)
	}
	entry.EntryHash = hash

	raw, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("%w: marshal entry: %v", ErrCustodyGateAuditLog, err)
	}
	raw = append(raw, '\n')
	if _, err := f.Write(raw); err != nil {
		return fmt.Errorf("%w: write entry: %v", ErrCustodyGateAuditLog, err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("%w: sync %s: %v", ErrCustodyGateAuditLog, clean, err)
	}

	e.auditSeq = entry.Seq
	e.auditPrevHash = entry.EntryHash
	return nil
}

// --- Wire-Compatible Canonical Signing & Verification (Zero comlinkbridge imports) ---

// Clone returns a deep detached copy of r.
func (r CustodyGateApplyResponse) Clone() CustodyGateApplyResponse {
	out := r
	out.Signature = slices.Clone(r.Signature)
	if r.Output != nil {
		out.Output = maps.Clone(r.Output)
	}
	return out
}

// ValidateFields checks structural and boundedness invariants on r (excluding signature).
func (r CustodyGateApplyResponse) ValidateFields() error {
	if !validCustodyGateToken(r.RequestID, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid request_id", ErrCustodyGateResponseSig)
	}
	if !validCustodyGateToken(r.IdempotencyKey, MaxCustodyGateIDBytes, true) {
		return fmt.Errorf("%w: invalid idempotency_key", ErrCustodyGateResponseSig)
	}
	if !validCustodyGateTextToken(r.CustodianPeerID, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid custodian_peer_id", ErrCustodyGateResponseSig)
	}
	if r.Confirmed {
		if !isValidCustodySHA256Hex(r.PolicyHash) {
			return fmt.Errorf("%w: confirmed custody response requires 64-char hex policy_hash", ErrCustodyGateResponseSig)
		}
	} else if r.PolicyHash != "" && !isValidCustodySHA256Hex(r.PolicyHash) {
		return fmt.Errorf("%w: malformed policy_hash", ErrCustodyGateResponseSig)
	}
	if !validCustodyGateTextToken(r.ExternalReceiptID, MaxCustodyGateIDBytes, true) {
		return fmt.Errorf("%w: invalid external_receipt_id", ErrCustodyGateResponseSig)
	}
	if r.PayloadSHA256 != "" && !isValidCustodySHA256Hex(r.PayloadSHA256) {
		return fmt.Errorf("%w: malformed payload_sha256", ErrCustodyGateResponseSig)
	}
	if len(r.Error) > MaxCustodyGateErrorBytes || !validCustodyUTF8NoControl(r.Error) {
		return fmt.Errorf("%w: invalid error field", ErrCustodyGateResponseSig)
	}
	if len(r.Output) > 0 {
		if _, err := marshalCustodyJSONBounded(r.Output, MaxCustodyGateOutputBytes, "custody_output"); err != nil {
			return fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
		}
	}
	if _, err := parseCustodyTimestampUTC(r.TimestampUTC); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
	}
	if _, err := marshalCustodyJSONBounded(r, MaxCustodyGateResponseBytes, "custody_apply_response"); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
	}
	return nil
}

// CanonicalSigningBytes returns the exact domain-separated bytes signed by
// comlinkbridge.SignCustodyApplyResponse ("comlink/custody-apply-response/v1\x00" + JSON).
func (r CustodyGateApplyResponse) CanonicalSigningBytes() ([]byte, error) {
	body, err := json.Marshal(custodyGateApplyResponseSigningPayload{
		RequestID:          r.RequestID,
		IdempotencyKey:     r.IdempotencyKey,
		Confirmed:          r.Confirmed,
		CustodianPeerID:    r.CustodianPeerID,
		PolicyHash:         r.PolicyHash,
		ExternalReceiptID:  r.ExternalReceiptID,
		PayloadSHA256:      r.PayloadSHA256,
		ActionCardVerified: r.ActionCardVerified,
		Output:             r.Output,
		Error:              r.Error,
		TimestampUTC:       r.TimestampUTC,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: marshal response signing payload: %v", ErrCustodyGateResponseSig, err)
	}
	out := make([]byte, 0, len(CustodyGateApplyResponseSignDomain)+len(body))
	out = append(out, CustodyGateApplyResponseSignDomain...)
	out = append(out, body...)
	return out, nil
}

// SignCustodyGateApplyResponse validates, normalizes TimestampUTC, and Ed25519-signs resp
// under CustodyGateApplyResponseSignDomain matching comlinkbridge.SignCustodyApplyResponse verbatim.
func SignCustodyGateApplyResponse(priv ed25519.PrivateKey, resp CustodyGateApplyResponse) (CustodyGateApplyResponse, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return CustodyGateApplyResponse{}, fmt.Errorf("%w: expected %d-byte Ed25519 private key, got %d",
			ErrCustodyGateResponseSig, ed25519.PrivateKeySize, len(priv))
	}
	out := resp.Clone()
	out.Signature = nil
	if out.TimestampUTC == "" {
		out.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	} else {
		ts, err := parseCustodyTimestampUTC(out.TimestampUTC)
		if err != nil {
			return CustodyGateApplyResponse{}, fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
		}
		out.TimestampUTC = ts.Format(time.RFC3339Nano)
	}
	if err := out.ValidateFields(); err != nil {
		return CustodyGateApplyResponse{}, err
	}
	msg, err := out.CanonicalSigningBytes()
	if err != nil {
		return CustodyGateApplyResponse{}, err
	}
	out.Signature = ed25519.Sign(priv, msg)
	if _, err := marshalCustodyJSONBounded(out, MaxCustodyGateResponseBytes, "custody_apply_response"); err != nil {
		return CustodyGateApplyResponse{}, fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
	}
	return out, nil
}

// VerifyCustodyGateApplyResponse verifies resp invariants and its Ed25519 signature against expectedPub.
func VerifyCustodyGateApplyResponse(resp CustodyGateApplyResponse, expectedPub ed25519.PublicKey) error {
	if err := validateCustodyEd25519Pub(expectedPub); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
	}
	if err := resp.ValidateFields(); err != nil {
		return err
	}
	if len(resp.Signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: expected %d-byte signature, got %d",
			ErrCustodyGateResponseSig, ed25519.SignatureSize, len(resp.Signature))
	}
	msg, err := resp.CanonicalSigningBytes()
	if err != nil {
		return err
	}
	if !ed25519.Verify(expectedPub, msg, resp.Signature) {
		return fmt.Errorf("%w: Ed25519 verification failed", ErrCustodyGateResponseSig)
	}
	return nil
}

// Clone returns a deep detached copy of r.
func (r CustodyGateStatusResponse) Clone() CustodyGateStatusResponse {
	out := r
	out.Signature = slices.Clone(r.Signature)
	if r.Output != nil {
		out.Output = maps.Clone(r.Output)
	}
	return out
}

// ValidateFields checks structural and boundedness invariants on CustodyGateStatusResponse.
func (r CustodyGateStatusResponse) ValidateFields() error {
	if !validCustodyGateToken(r.RequestID, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid status request_id", ErrCustodyGateResponseSig)
	}
	if !validCustodyGateToken(r.SwarmID, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid status swarm_id", ErrCustodyGateResponseSig)
	}
	if !nex.ValidCustodyNamespace(r.Namespace) {
		return fmt.Errorf("%w: unsupported custody namespace %q", ErrCustodyGateResponseSig, r.Namespace)
	}
	if !validCustodyGateToken(r.IdempotencyKey, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid status idempotency_key", ErrCustodyGateResponseSig)
	}
	if !validCustodyGateTextToken(r.Status, 64, true) {
		return fmt.Errorf("%w: invalid status label", ErrCustodyGateResponseSig)
	}
	if !validCustodyGateTextToken(r.CustodianPeerID, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid custodian_peer_id", ErrCustodyGateResponseSig)
	}
	if r.Confirmed {
		if !isValidCustodySHA256Hex(r.PolicyHash) {
			return fmt.Errorf("%w: confirmed custody status requires 64-char hex policy_hash", ErrCustodyGateResponseSig)
		}
	} else if r.PolicyHash != "" && !isValidCustodySHA256Hex(r.PolicyHash) {
		return fmt.Errorf("%w: malformed policy_hash", ErrCustodyGateResponseSig)
	}
	if !validCustodyGateTextToken(r.ExternalReceiptID, MaxCustodyGateIDBytes, true) {
		return fmt.Errorf("%w: invalid external_receipt_id", ErrCustodyGateResponseSig)
	}
	if r.PayloadSHA256 != "" && !isValidCustodySHA256Hex(r.PayloadSHA256) {
		return fmt.Errorf("%w: malformed payload_sha256", ErrCustodyGateResponseSig)
	}
	if len(r.Error) > MaxCustodyGateErrorBytes || !validCustodyUTF8NoControl(r.Error) {
		return fmt.Errorf("%w: invalid error field", ErrCustodyGateResponseSig)
	}
	if len(r.Output) > 0 {
		if _, err := marshalCustodyJSONBounded(r.Output, MaxCustodyGateOutputBytes, "custody_output"); err != nil {
			return fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
		}
	}
	if _, err := parseCustodyTimestampUTC(r.TimestampUTC); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
	}
	if _, err := marshalCustodyJSONBounded(r, MaxCustodyGateResponseBytes, "custody_status_response"); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
	}
	return nil
}

// CanonicalSigningBytes returns the exact domain-separated bytes signed by
// comlinkbridge.SignCustodyStatusResponse ("comlink/custody-status-response/v1\x00" + JSON).
func (r CustodyGateStatusResponse) CanonicalSigningBytes() ([]byte, error) {
	body, err := json.Marshal(custodyGateStatusResponseSigningPayload{
		RequestID:          r.RequestID,
		SwarmID:            r.SwarmID,
		Namespace:          r.Namespace,
		IdempotencyKey:     r.IdempotencyKey,
		Found:              r.Found,
		Confirmed:          r.Confirmed,
		Status:             r.Status,
		CustodianPeerID:    r.CustodianPeerID,
		PolicyHash:         r.PolicyHash,
		ExternalReceiptID:  r.ExternalReceiptID,
		PayloadSHA256:      r.PayloadSHA256,
		ActionCardVerified: r.ActionCardVerified,
		Output:             r.Output,
		Error:              r.Error,
		TimestampUTC:       r.TimestampUTC,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: marshal status response signing payload: %v", ErrCustodyGateResponseSig, err)
	}
	out := make([]byte, 0, len(CustodyGateStatusResponseSignDomain)+len(body))
	out = append(out, CustodyGateStatusResponseSignDomain...)
	out = append(out, body...)
	return out, nil
}

// SignCustodyGateStatusResponse validates, normalizes TimestampUTC, and Ed25519-signs resp.
func SignCustodyGateStatusResponse(priv ed25519.PrivateKey, resp CustodyGateStatusResponse) (CustodyGateStatusResponse, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return CustodyGateStatusResponse{}, fmt.Errorf("%w: expected %d-byte Ed25519 private key, got %d",
			ErrCustodyGateResponseSig, ed25519.PrivateKeySize, len(priv))
	}
	out := resp.Clone()
	out.Signature = nil
	if out.TimestampUTC == "" {
		out.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	} else {
		ts, err := parseCustodyTimestampUTC(out.TimestampUTC)
		if err != nil {
			return CustodyGateStatusResponse{}, fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
		}
		out.TimestampUTC = ts.Format(time.RFC3339Nano)
	}
	if err := out.ValidateFields(); err != nil {
		return CustodyGateStatusResponse{}, err
	}
	msg, err := out.CanonicalSigningBytes()
	if err != nil {
		return CustodyGateStatusResponse{}, err
	}
	out.Signature = ed25519.Sign(priv, msg)
	if _, err := marshalCustodyJSONBounded(out, MaxCustodyGateResponseBytes, "custody_status_response"); err != nil {
		return CustodyGateStatusResponse{}, fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
	}
	return out, nil
}

// VerifyCustodyGateStatusResponse verifies resp invariants and its Ed25519 signature against expectedPub.
func VerifyCustodyGateStatusResponse(resp CustodyGateStatusResponse, expectedPub ed25519.PublicKey) error {
	if err := validateCustodyEd25519Pub(expectedPub); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
	}
	if err := resp.ValidateFields(); err != nil {
		return err
	}
	if len(resp.Signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: expected %d-byte signature, got %d",
			ErrCustodyGateResponseSig, ed25519.SignatureSize, len(resp.Signature))
	}
	msg, err := resp.CanonicalSigningBytes()
	if err != nil {
		return err
	}
	if !ed25519.Verify(expectedPub, msg, resp.Signature) {
		return fmt.Errorf("%w: Ed25519 verification failed", ErrCustodyGateResponseSig)
	}
	return nil
}

// --- ActionCard Reply Verification (Matches comlinkbridge/action_card.go & custody_rpc.go verbatim) ---

// CustodyClaimApprovalDigest computes the canonical BoundaryProofClaim SHA-256
// digest excluding ActionReply, matching comlinkbridge.CustodyClaimApprovalDigest verbatim.
func CustodyClaimApprovalDigest(claim nex.BoundaryProofClaim) (string, error) {
	clean := claim
	clean.ActionReply = nil
	return nex.ComputeBoundaryClaimDigest(clean)
}

type custodyActionCardReply struct {
	Schema       string    `json:"schema"`
	CardID       string    `json:"card_id"`
	ActionID     string    `json:"action_id"`
	Text         string    `json:"text,omitempty"`
	Nonce        string    `json:"nonce"`
	SwarmID      string    `json:"swarm_id,omitempty"`
	TaskName     string    `json:"task_name,omitempty"`
	GateID       string    `json:"gate_id,omitempty"`
	CallID       string    `json:"call_id,omitempty"`
	SignerNumber string    `json:"signer_number,omitempty"`
	OwnerPubKey  []byte    `json:"owner_pub_key"`
	SignedAt     time.Time `json:"signed_at"`
	Signature    []byte    `json:"signature"`
}

type custodyActionCardReplySigningPayload struct {
	Schema       string    `json:"schema"`
	CardID       string    `json:"card_id"`
	ActionID     string    `json:"action_id"`
	Text         string    `json:"text,omitempty"`
	Nonce        string    `json:"nonce"`
	SwarmID      string    `json:"swarm_id,omitempty"`
	TaskName     string    `json:"task_name,omitempty"`
	GateID       string    `json:"gate_id,omitempty"`
	CallID       string    `json:"call_id,omitempty"`
	SignerNumber string    `json:"signer_number,omitempty"`
	OwnerPubKey  []byte    `json:"owner_pub_key"`
	SignedAt     time.Time `json:"signed_at"`
}

func (r custodyActionCardReply) signingBytes() []byte {
	raw, _ := json.Marshal(custodyActionCardReplySigningPayload{
		Schema:       r.Schema,
		CardID:       r.CardID,
		ActionID:     r.ActionID,
		Text:         r.Text,
		Nonce:        r.Nonce,
		SwarmID:      r.SwarmID,
		TaskName:     r.TaskName,
		GateID:       r.GateID,
		CallID:       r.CallID,
		SignerNumber: r.SignerNumber,
		OwnerPubKey:  r.OwnerPubKey,
		SignedAt:     r.SignedAt.UTC(),
	})
	return append(append([]byte(CustodyGateActionCardSignDomain), 0), raw...)
}

func (r custodyActionCardReply) validateFields() error {
	if r.Schema != CustodyGateActionCardReplySchema {
		return errors.New("action_card_reply: unexpected schema")
	}
	if !validCustodyActionRunes(r.CardID, 128, false, custodyCharToken) {
		return errors.New("action_card_reply: invalid card_id")
	}
	if !validCustodyActionRunes(r.ActionID, 64, false, custodyCharToken) {
		return errors.New("action_card_reply: invalid action_id")
	}
	if !validCustodyActionRunes(r.Text, 2000, true, custodyCharText) {
		return errors.New("action_card_reply: invalid text")
	}
	if !validCustodyActionRunes(r.Nonce, 128, false, custodyCharToken) {
		return errors.New("action_card_reply: invalid nonce")
	}
	for _, meta := range []string{r.SwarmID, r.TaskName, r.GateID, r.CallID, r.SignerNumber} {
		if !validCustodyActionRunes(meta, 128, true, custodyCharToken) {
			return errors.New("action_card_reply: invalid metadata field")
		}
	}
	if r.SignedAt.IsZero() {
		return errors.New("action_card_reply: signed_at required")
	}
	if len(r.OwnerPubKey) != ed25519.PublicKeySize {
		return errors.New("action_card_reply: invalid owner public key")
	}
	return nil
}

func parseCustodyActionCardReplyWire(text string) (custodyActionCardReply, bool, error) {
	var body string
	prefixed := false
	if strings.HasPrefix(text, CustodyGateActionCardWirePrefix) {
		body, prefixed = strings.TrimPrefix(text, CustodyGateActionCardWirePrefix), true
	} else {
		trimmed := strings.TrimSpace(text)
		if !strings.HasPrefix(trimmed, "{") {
			return custodyActionCardReply{}, false, nil
		}
		if len(trimmed) > MaxCustodyGateActionCardBytes {
			head := trimmed[:min(len(trimmed), MaxCustodyGateActionCardBytes)]
			if strings.Contains(head, `"schema"`) && strings.Contains(head, CustodyGateActionCardReplySchema) {
				return custodyActionCardReply{}, true, fmt.Errorf("action_card_reply: invalid payload size %d", len(trimmed))
			}
			return custodyActionCardReply{}, false, nil
		}
		var probe struct {
			Schema string `json:"schema"`
		}
		if json.Unmarshal([]byte(trimmed), &probe) != nil || probe.Schema != CustodyGateActionCardReplySchema {
			return custodyActionCardReply{}, false, nil
		}
		body = trimmed
	}
	if len(body) == 0 || len(body) > MaxCustodyGateActionCardBytes {
		return custodyActionCardReply{}, true, fmt.Errorf("action_card_reply: invalid payload size %d", len(body))
	}
	var reply custodyActionCardReply
	if err := json.Unmarshal([]byte(body), &reply); err != nil {
		return custodyActionCardReply{}, true, err
	}
	if prefixed && reply.Schema == "" {
		reply.Schema = CustodyGateActionCardReplySchema
	}
	if reply.Schema != CustodyGateActionCardReplySchema {
		return custodyActionCardReply{}, true, errors.New("action_card_reply: unexpected schema")
	}
	return reply, true, nil
}

// VerifyCustodyGateActionCardReplyWithExpiry verifies a signed ActionCard reply bound to claim
// using the exact wire format of comlinkbridge/action_card.go and comlinkbridge/custody_rpc.go.
func VerifyCustodyGateActionCardReplyWithExpiry(
	claim nex.BoundaryProofClaim,
	replyRaw []byte,
	expectedOwnerPub ed25519.PublicKey,
	requireActionCard bool,
	cardExpiresAt, nowUTC time.Time,
) (bool, error) {
	ns := strings.ToLower(strings.TrimSpace(claim.Namespace))
	if !nex.ValidCustodyNamespace(ns) {
		return false, fmt.Errorf("%w: unsupported custody namespace %q", ErrCustodyGateActionCard, claim.Namespace)
	}
	mustHaveCard := requireActionCard || ns == nex.CustodyNamespaceRelease

	trimmedRaw := bytes.TrimSpace(replyRaw)
	trimmedClaim := bytes.TrimSpace(claim.ActionReply)
	if len(trimmedRaw) > MaxCustodyGateActionCardBytes || len(trimmedClaim) > MaxCustodyGateActionCardBytes {
		return false, fmt.Errorf("%w: reply exceeds %d byte cap", ErrCustodyGateActionCard, MaxCustodyGateActionCardBytes)
	}
	if len(trimmedRaw) > 0 && len(trimmedClaim) > 0 && !bytes.Equal(trimmedRaw, trimmedClaim) {
		return false, fmt.Errorf("%w: action_card_reply_raw conflicts with claim.action_reply", ErrCustodyGateActionCard)
	}
	effective := replyRaw
	if len(trimmedRaw) == 0 {
		effective = claim.ActionReply
	}
	if len(bytes.TrimSpace(effective)) == 0 {
		if mustHaveCard {
			return false, fmt.Errorf("%w: %w: namespace %q requires signed ActionCard reply",
				ErrCustodyGateActionCard, nex.ErrCustodyActionCardRequired, ns)
		}
		return false, nil
	}

	if len(expectedOwnerPub) == 0 {
		return false, fmt.Errorf("%w: non-empty owner Ed25519 public key required", ErrCustodyGateActionCard)
	}
	if err := validateCustodyEd25519Pub(expectedOwnerPub); err != nil {
		return false, fmt.Errorf("%w: invalid owner Ed25519 public key: %v", ErrCustodyGateActionCard, err)
	}
	if len(effective) > MaxCustodyGateActionCardBytes {
		return false, fmt.Errorf("%w: reply %d bytes exceeds %d byte cap", ErrCustodyGateActionCard, len(effective), MaxCustodyGateActionCardBytes)
	}

	reply, isCard, parseErr := parseCustodyActionCardReplyWire(string(effective))
	if !isCard {
		return false, fmt.Errorf("%w: payload is not a %s reply", ErrCustodyGateActionCard, CustodyGateActionCardReplySchema)
	}
	if parseErr != nil {
		return false, fmt.Errorf("%w: %v", ErrCustodyGateActionCard, parseErr)
	}
	if err := reply.validateFields(); err != nil {
		return false, fmt.Errorf("%w: %v", ErrCustodyGateActionCard, err)
	}
	if len(reply.Signature) != ed25519.SignatureSize {
		return false, fmt.Errorf("%w: invalid signature length", ErrCustodyGateActionCard)
	}
	normalizedReply := reply
	normalizedReply.SignedAt = normalizedReply.SignedAt.UTC()
	if _, err := marshalCustodyJSONBounded(normalizedReply, MaxCustodyGateActionCardBytes, "action_card_reply"); err != nil {
		return false, fmt.Errorf("%w: %v", ErrCustodyGateActionCard, err)
	}
	if !ed25519.Verify(ed25519.PublicKey(reply.OwnerPubKey), reply.signingBytes(), reply.Signature) {
		return false, fmt.Errorf("%w: invalid Ed25519 signature", ErrCustodyGateActionCard)
	}
	if subtle.ConstantTimeCompare(reply.OwnerPubKey, expectedOwnerPub) != 1 {
		return false, fmt.Errorf("%w: owner public key mismatch", ErrCustodyGateActionCard)
	}

	if !strings.EqualFold(strings.TrimSpace(reply.ActionID), "approve") {
		return false, fmt.Errorf("%w: action_id %q is not an approval", ErrCustodyGateActionCard, reply.ActionID)
	}
	if strings.TrimSpace(claim.SwarmID) == "" || strings.TrimSpace(reply.SwarmID) == "" ||
		subtle.ConstantTimeCompare([]byte(reply.SwarmID), []byte(claim.SwarmID)) != 1 {
		return false, fmt.Errorf("%w: reply swarm_id %q does not match claim %q", ErrCustodyGateActionCard, reply.SwarmID, claim.SwarmID)
	}

	claimDigest, err := CustodyClaimApprovalDigest(claim)
	if err != nil {
		return false, fmt.Errorf("%w: %v", ErrCustodyGateActionCard, err)
	}
	nonceMatch := subtle.ConstantTimeCompare([]byte(reply.Nonce), []byte(claimDigest)) == 1
	cardMatch := subtle.ConstantTimeCompare([]byte(reply.CardID), []byte(claimDigest)) == 1
	gateMatch := subtle.ConstantTimeCompare([]byte(reply.GateID), []byte(claimDigest)) == 1
	if !nonceMatch && !cardMatch && !gateMatch {
		return false, fmt.Errorf("%w: reply does not bind to boundary claim digest", ErrCustodyGateActionCard)
	}
	if !cardMatch && subtle.ConstantTimeCompare([]byte(reply.CardID), []byte(claim.ClaimID)) != 1 {
		return false, fmt.Errorf("%w: reply card_id %q does not match claim %q", ErrCustodyGateActionCard, reply.CardID, claim.ClaimID)
	}
	if reply.GateID != "" && !gateMatch && reply.GateID != ns && reply.GateID != claim.IdempotencyKey {
		return false, fmt.Errorf("%w: reply gate_id %q does not match claim namespace/idempotency", ErrCustodyGateActionCard, reply.GateID)
	}

	if nowUTC.IsZero() {
		nowUTC = time.Now().UTC()
	} else {
		nowUTC = nowUTC.UTC()
	}
	claimCreated, err := parseCustodyTimestampUTC(claim.CreatedAtUTC)
	if err != nil {
		return false, fmt.Errorf("%w: claim created_at_utc: %v", ErrCustodyGateActionCard, err)
	}
	claimExpires, err := parseCustodyTimestampUTC(claim.ExpiresAtUTC)
	if err != nil {
		return false, fmt.Errorf("%w: claim expires_at_utc: %v", ErrCustodyGateActionCard, err)
	}
	if !claimExpires.After(claimCreated) || claimExpires.Sub(claimCreated) > nex.MaxCustodyClaimAge {
		return false, fmt.Errorf("%w: invalid claim validity window", ErrCustodyGateActionCard)
	}
	effectiveExpiry := claimExpires
	if !cardExpiresAt.IsZero() && cardExpiresAt.UTC().Before(effectiveExpiry) {
		effectiveExpiry = cardExpiresAt.UTC()
	}
	if nowUTC.Before(claimCreated) || nowUTC.After(effectiveExpiry) {
		return false, fmt.Errorf("%w: action card approval window expired", ErrCustodyGateActionCard)
	}
	signedAt := reply.SignedAt.UTC()
	if signedAt.After(effectiveExpiry) {
		return false, fmt.Errorf("%w: action card reply signed after expiration", ErrCustodyGateActionCard)
	}
	if signedAt.After(nowUTC.Add(MaxCustodyGateClockSkew)) {
		return false, fmt.Errorf("%w: action card reply signed_at is in the future", ErrCustodyGateActionCard)
	}
	if signedAt.Before(claimCreated.Add(-MaxCustodyGateClockSkew)) {
		return false, fmt.Errorf("%w: action card reply predates claim issuance", ErrCustodyGateActionCard)
	}
	return true, nil
}

// --- Validation, Key Loading, Git Ref Safety & Utility Helpers ---

func validateCustodyGateStatusRequest(req CustodyGateStatusRequest) error {
	if !validCustodyGateToken(req.RequestID, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid status request_id", ErrCustodyGateInvalidRequest)
	}
	if !validCustodyGateToken(req.SourcePeer, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid status source_peer", ErrCustodyGateInvalidRequest)
	}
	if !validCustodyGateToken(req.SwarmID, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid status swarm_id", ErrCustodyGateInvalidRequest)
	}
	if !nex.ValidCustodyNamespace(req.Namespace) {
		return fmt.Errorf("%w: unsupported custody namespace %q", ErrCustodyGateInvalidRequest, req.Namespace)
	}
	if !validCustodyGateToken(req.IdempotencyKey, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid status idempotency_key", ErrCustodyGateInvalidRequest)
	}
	if !validCustodyGateToken(req.EffectID, MaxCustodyGateIDBytes, true) {
		return fmt.Errorf("%w: invalid status effect_id", ErrCustodyGateInvalidRequest)
	}
	if req.TimestampUTC != "" {
		if _, err := parseCustodyTimestampUTC(req.TimestampUTC); err != nil {
			return fmt.Errorf("%w: %v", ErrCustodyGateInvalidRequest, err)
		}
	}
	return nil
}

func resolveCustodyOwnerPub(cfg CustodyGateConfig) (ed25519.PublicKey, error) {
	if len(cfg.OwnerPublicKeyBytes) > 0 {
		if err := validateCustodyEd25519Pub(cfg.OwnerPublicKeyBytes); err != nil {
			return nil, fmt.Errorf("%w: owner_public_key: %v", ErrCustodyGateConfig, err)
		}
		if trimmed := strings.TrimSpace(cfg.OwnerPublicKey); trimmed != "" {
			parsed, err := release.ParsePublicKey(trimmed)
			if err != nil {
				return nil, fmt.Errorf("%w: owner_public_key: %v", ErrCustodyGateConfig, err)
			}
			if subtle.ConstantTimeCompare(parsed, cfg.OwnerPublicKeyBytes) != 1 {
				return nil, fmt.Errorf("%w: owner_public_key conflicts with owner_public_key_bytes", ErrCustodyGateConfig)
			}
		}
		return bytes.Clone(cfg.OwnerPublicKeyBytes), nil
	}
	trimmed := strings.TrimSpace(cfg.OwnerPublicKey)
	if trimmed == "" {
		if cfg.Policy.RequireActionCard || cfg.Policy.Namespace == nex.CustodyNamespaceRelease {
			return nil, fmt.Errorf("%w: owner_public_key is required when require_action_card is enabled", ErrCustodyGateConfig)
		}
		return nil, nil
	}
	pub, err := release.ParsePublicKey(trimmed)
	if err != nil {
		return nil, fmt.Errorf("%w: owner_public_key: %v", ErrCustodyGateConfig, err)
	}
	if err := validateCustodyEd25519Pub(pub); err != nil {
		return nil, fmt.Errorf("%w: owner_public_key: %v", ErrCustodyGateConfig, err)
	}
	return pub, nil
}

func parsePinnedBrokerKeys(raw map[string]string) (map[string]ed25519.PublicKey, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("%w: pinned_broker_keys must contain at least one broker key", ErrCustodyGateConfig)
	}
	out := make(map[string]ed25519.PublicKey, len(raw))
	for id, keySpec := range raw {
		if !validCustodyGateToken(id, MaxCustodyGateIDBytes, false) {
			return nil, fmt.Errorf("%w: invalid pinned broker id %q", ErrCustodyGateConfig, id)
		}
		pub, err := release.ParsePublicKey(keySpec)
		if err != nil {
			return nil, fmt.Errorf("%w: pinned broker %q key: %v", ErrCustodyGateConfig, id, err)
		}
		if err := validateCustodyEd25519Pub(pub); err != nil {
			return nil, fmt.Errorf("%w: pinned broker %q key: %v", ErrCustodyGateConfig, id, err)
		}
		out[id] = pub
	}
	return out, nil
}

func validateGitPushRemote(remote string) error {
	if remote == "" || len(remote) > 1024 || strings.TrimSpace(remote) != remote || !utf8.ValidString(remote) {
		return fmt.Errorf("invalid push remote %q", remote)
	}
	if strings.HasPrefix(remote, "-") {
		return fmt.Errorf("push remote %q must not start with '-'", remote)
	}
	if strings.HasPrefix(remote, "+") {
		return fmt.Errorf("push remote %q must not start with '+'", remote)
	}
	if strings.Contains(remote, "..") {
		return fmt.Errorf("push remote %q must not contain '..'", remote)
	}
	lower := strings.ToLower(remote)
	if strings.HasPrefix(lower, "ext::") || strings.HasPrefix(lower, "fd::") {
		return fmt.Errorf("push remote %q uses forbidden git helper scheme", remote)
	}
	for _, r := range remote {
		if r <= 0x1f || r == 0x7f || unicode.IsSpace(r) {
			return fmt.Errorf("push remote %q contains disallowed control or whitespace character", remote)
		}
	}
	return nil
}

func normalizeAndValidateGitPushBranch(branch string) (string, error) {
	if branch == "" || len(branch) > 256 || strings.TrimSpace(branch) != branch || !utf8.ValidString(branch) {
		return "", fmt.Errorf("invalid push branch %q", branch)
	}
	if strings.HasPrefix(branch, "-") {
		return "", fmt.Errorf("push branch %q must not start with '-'", branch)
	}
	if strings.HasPrefix(branch, "+") || strings.ContainsRune(branch, '+') {
		return "", fmt.Errorf("push branch %q must not contain force prefix '+'", branch)
	}
	if strings.Contains(branch, "..") {
		return "", fmt.Errorf("push branch %q must not contain '..'", branch)
	}
	if strings.HasPrefix(branch, "/") || strings.HasSuffix(branch, "/") || strings.Contains(branch, "//") {
		return "", fmt.Errorf("push branch %q has invalid slash structure", branch)
	}
	if strings.HasSuffix(branch, ".") || strings.HasSuffix(branch, ".lock") || strings.Contains(branch, "@{") {
		return "", fmt.Errorf("push branch %q violates git ref format rules", branch)
	}
	for _, r := range branch {
		if r <= 0x1f || r == 0x7f || unicode.IsSpace(r) {
			return "", fmt.Errorf("push branch %q contains disallowed control or whitespace character", branch)
		}
		switch r {
		case '~', '^', ':', '?', '*', '[', '\\':
			return "", fmt.Errorf("push branch %q contains forbidden git ref character %q", branch, r)
		}
	}
	if strings.HasPrefix(branch, "refs/") {
		if !strings.HasPrefix(branch, "refs/heads/") && !strings.HasPrefix(branch, "refs/tags/") {
			return "", fmt.Errorf("push branch %q must target refs/heads/* or refs/tags/*", branch)
		}
		rest := strings.TrimPrefix(strings.TrimPrefix(branch, "refs/heads/"), "refs/tags/")
		if rest == "" || strings.HasPrefix(rest, "-") || strings.HasPrefix(rest, "+") {
			return "", fmt.Errorf("push branch %q has invalid target ref name", branch)
		}
		return branch, nil
	}
	return "refs/heads/" + branch, nil
}

func validateGitBundleSourceRef(ref string) error {
	if ref == "HEAD" {
		return nil
	}
	_, err := normalizeAndValidateGitPushBranch(ref)
	return err
}

func validatePathClean(raw, label string) (string, error) {
	if strings.TrimSpace(raw) == "" || strings.IndexByte(raw, 0) >= 0 {
		return "", fmt.Errorf("%s is required", label)
	}
	clean := filepath.Clean(strings.TrimSpace(raw))
	if clean == "" || clean == "." {
		return "", fmt.Errorf("invalid %s %q", label, raw)
	}
	return clean, nil
}

func validateCustodyFilePath(raw, label string) error {
	if _, err := validatePathClean(raw, label); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyGateConfig, err)
	}
	return nil
}

func checkNoSymlinkAndPerm(path string, forbiddenPermMask os.FileMode, label string) (string, error) {
	clean, err := validatePathClean(path, label)
	if err != nil {
		return "", err
	}
	info, err := os.Lstat(clean)
	if errors.Is(err, os.ErrNotExist) {
		return clean, nil
	}
	if err != nil {
		return "", fmt.Errorf("stat %s %s: %v", label, clean, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("refusing symlink %s %s", label, clean)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("refusing non-regular %s %s", label, clean)
	}
	if perm := info.Mode().Perm(); perm&forbiddenPermMask != 0 {
		return "", fmt.Errorf("%s %s has insecure permissions %04o (mask %04o)", label, clean, perm, forbiddenPermMask)
	}
	return clean, nil
}

func readStrictRegularFile(path string, forbiddenPermMask os.FileMode, maxBytes int64, label string) (string, []byte, error) {
	clean, err := validatePathClean(path, label)
	if err != nil {
		return "", nil, err
	}
	linfo, err := os.Lstat(clean)
	if err != nil {
		return "", nil, fmt.Errorf("stat %s %s: %v", label, clean, err)
	}
	if linfo.Mode()&os.ModeSymlink != 0 {
		return "", nil, fmt.Errorf("refusing symlink %s %s", label, clean)
	}
	if !linfo.Mode().IsRegular() {
		return "", nil, fmt.Errorf("refusing non-regular %s %s", label, clean)
	}
	if perm := linfo.Mode().Perm(); perm&forbiddenPermMask != 0 {
		return "", nil, fmt.Errorf("%s %s has insecure permissions %04o (disallowed bits %04o)", label, clean, perm, forbiddenPermMask)
	}
	if linfo.Size() <= 0 || linfo.Size() > maxBytes {
		return "", nil, fmt.Errorf("%s %s size %d out of bounds (1..%d)", label, clean, linfo.Size(), maxBytes)
	}

	f, err := os.Open(clean)
	if err != nil {
		return "", nil, fmt.Errorf("open %s %s: %v", label, clean, err)
	}
	defer f.Close()

	finfo, err := f.Stat()
	if err != nil {
		return "", nil, fmt.Errorf("fstat %s %s: %v", label, clean, err)
	}
	if !os.SameFile(linfo, finfo) || !finfo.Mode().IsRegular() || finfo.Mode().Perm()&forbiddenPermMask != 0 {
		return "", nil, fmt.Errorf("%s %s changed or has insecure mode during read", label, clean)
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return "", nil, fmt.Errorf("read %s %s: %v", label, clean, err)
	}
	if int64(len(raw)) > maxBytes {
		return "", nil, fmt.Errorf("%s %s exceeds %d byte cap", label, clean, maxBytes)
	}
	return clean, raw, nil
}

func loadStrictPrivateKeyFile(path, label string) (ed25519.PrivateKey, error) {
	clean, raw, err := readStrictRegularFile(path, 0o077, MaxCustodyGateKeyFileBytes, label)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCustodyGateConfig, err)
	}
	defer clear(raw)

	switch len(raw) {
	case ed25519.SeedSize:
		return ed25519.NewKeyFromSeed(raw), nil
	case ed25519.PrivateKeySize:
		return bytes.Clone(raw), nil
	}
	priv, err := release.ParsePrivateKey(string(raw))
	if err != nil {
		return nil, fmt.Errorf("%w: parse %s %s: %v", ErrCustodyGateConfig, label, clean, err)
	}
	return priv, nil
}

func canonicalizeCustodyOutputMap(out map[string]any) (map[string]any, error) {
	if len(out) == 0 {
		return nil, nil
	}
	raw, err := marshalCustodyJSONBounded(out, MaxCustodyGateOutputBytes, "custody_output")
	if err != nil {
		return nil, err
	}
	var norm map[string]any
	if err := json.Unmarshal(raw, &norm); err != nil {
		return nil, err
	}
	return norm, nil
}

func custodyStringParam(params map[string]any, key string) string {
	if len(params) == 0 {
		return ""
	}
	if v, ok := params[key].(string); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

func marshalCustodyJSONBounded(v any, maxBytes int, prefix string) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if len(raw) > maxBytes {
		return nil, fmt.Errorf("%s: payload %d bytes exceeds %d byte cap", prefix, len(raw), maxBytes)
	}
	return raw, nil
}

func validateCustodyEd25519Pub(pub ed25519.PublicKey) error {
	if len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("expected %d-byte Ed25519 public key, got %d", ed25519.PublicKeySize, len(pub))
	}
	var acc byte
	for _, b := range pub {
		acc |= b
	}
	if acc == 0 {
		return errors.New("all-zero Ed25519 public key")
	}
	return nil
}

func parseCustodyTimestampUTC(ts string) (time.Time, error) {
	if !strings.HasSuffix(ts, "Z") {
		return time.Time{}, errors.New("timestamp_utc must be UTC ending in Z")
	}
	parsed, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid timestamp_utc: %v", err)
	}
	if parsed.UTC().Format(time.RFC3339Nano) != ts {
		return time.Time{}, errors.New("non-canonical timestamp_utc")
	}
	return parsed.UTC(), nil
}

func isValidCustodySHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < 64; i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func sha256HexBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func validCustodyGateToken(s string, maxLen int, allowEmpty bool) bool {
	if s == "" {
		return allowEmpty
	}
	if len(s) > maxLen || strings.TrimSpace(s) != s || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if r <= 0x1f || r == 0x7f || r == ' ' || r == '\t' {
			return false
		}
	}
	return true
}

func validCustodyGateTextToken(s string, maxLen int, allowEmpty bool) bool {
	if s == "" {
		return allowEmpty
	}
	if len(s) > maxLen || strings.TrimSpace(s) != s || !validCustodyUTF8NoControl(s) {
		return false
	}
	return true
}

func validCustodyUTF8NoControl(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if (r < 0x20 && r != '\n' && r != '\t') || r == 0x7f {
			return false
		}
	}
	return true
}

type custodyActionCharMode uint8

const (
	custodyCharToken custodyActionCharMode = iota
	custodyCharText
)

func validCustodyActionRunes(s string, maxRunes int, allowEmpty bool, mode custodyActionCharMode) bool {
	if s == "" {
		return allowEmpty
	}
	if !utf8.ValidString(s) || utf8.RuneCountInString(s) > maxRunes {
		return false
	}
	for _, r := range s {
		if mode == custodyCharText && (r == '\n' || r == '\t') {
			continue
		}
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) || (mode == custodyCharToken && unicode.IsSpace(r)) {
			return false
		}
	}
	return true
}

func truncateCustodyGateError(msg string) string {
	msg = strings.TrimSpace(msg)
	if msg == "" {
		return ""
	}
	msg = strings.Map(func(r rune) rune {
		if (r < 0x20 && r != '\n' && r != '\t') || r == 0x7f {
			return ' '
		}
		return r
	}, msg)
	return truncateUTF8Custody(msg, MaxCustodyGateErrorBytes)
}

func sanitizeAuditString(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, s)
	return truncateUTF8Custody(s, maxBytes)
}

func truncateUTF8Custody(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
