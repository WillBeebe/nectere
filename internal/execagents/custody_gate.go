package execagents

import (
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
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/release"
	"github.com/WillBeebe/nexum/v3/nex"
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
