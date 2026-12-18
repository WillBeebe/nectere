package comlinkbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// EnvHistoryEnabled enables or disables shared run history sync over Comlink.
	// Defaults to enabled whenever Comlink is configured with a registry or history/workspace peers.
	EnvHistoryEnabled = "NECTERE_COMLINK_HISTORY_ENABLED"
	// EnvHistoryRole selects "leaf" (default) or "registry" (durable central store).
	EnvHistoryRole = "NECTERE_COMLINK_HISTORY_ROLE"
	// EnvHistoryRegistry optionally pins a central registry peer ("<peer128>[=<pubhex>]").
	EnvHistoryRegistry = "NECTERE_COMLINK_HISTORY_REGISTRY"
	// EnvHistoryPeers optionally overrides the allowed peer list for run history sync
	// (defaults to historyRegistry ∪ workspacePeers ∪ allowedOperators).
	EnvHistoryPeers = "NECTERE_COMLINK_HISTORY_PEERS"

	ComlinkCapRunHistory         = "comlink/run-history-v1"
	ComlinkCapRunHistoryRegistry = "comlink/run-history-registry-v1"

	OpHistoryPush         = "history_push"
	OpHistorySyncReq      = "history_sync_req"
	OpHistorySyncResp     = "history_sync_resp"
	OpHistorySnapshotReq  = "history_snapshot_req"
	OpHistorySnapshotResp = "history_snapshot_resp"

	defaultHistoryRPCTimeout        = 12 * time.Second
	defaultHistorySummaryDebounce   = 2 * time.Second
	defaultHistorySnapshotThrottle  = 30 * time.Second
	defaultHistoryRefreshMinGap     = 3 * time.Second
	defaultHistoryActiveCacheTTL    = 2 * time.Second
	defaultHistorySyncPageSize      = 200
	defaultHistorySyncMaxRuns       = 2000
	defaultHistoryPushBatchSize     = 50
	defaultHistoryBackfillSnapshots = 50
)

// IsHistoryOp reports whether op is a shared run history Comlink wire op.
func IsHistoryOp(op string) bool {
	switch op {
	case OpHistoryPush, OpHistorySyncReq, OpHistorySyncResp, OpHistorySnapshotReq, OpHistorySnapshotResp:
		return true
	default:
		return false
	}
}

// RunHistoryConfig captures parsed shared run history settings.
type RunHistoryConfig struct {
	Enabled           bool
	Role              string
	RegistryPeer      string
	RegistryPin       string
	ExplicitPeers     map[string]string
	HasExplicitPeers  bool
	HasExplicitConfig bool
}

func isEnvExplicitlyFalse(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "0", "false", "no", "off":
		return true
	default:
		return false
	}
}

// RunHistoryConfigFromEnv reads optional NECTERE_COMLINK_HISTORY_* settings.
func RunHistoryConfigFromEnv() (RunHistoryConfig, error) {
	cfg := RunHistoryConfig{
		Enabled:       true,
		Role:          HistoryRoleLeaf,
		ExplicitPeers: make(map[string]string),
	}
	if raw := strings.TrimSpace(os.Getenv(EnvHistoryEnabled)); raw != "" {
		cfg.Enabled = !isEnvExplicitlyFalse(raw)
	}
	if raw := strings.ToLower(strings.TrimSpace(os.Getenv(EnvHistoryRole))); raw != "" {
		switch raw {
		case HistoryRoleLeaf, HistoryRoleRegistry:
			cfg.Role = raw
			if raw == HistoryRoleRegistry {
				cfg.HasExplicitConfig = true
			}
		default:
			return cfg, fmt.Errorf("invalid %s %q (want %q or %q)", EnvHistoryRole, raw, HistoryRoleLeaf, HistoryRoleRegistry)
		}
	}
	if raw := strings.TrimSpace(os.Getenv(EnvHistoryRegistry)); raw != "" {
		parsed, err := parsePeerAllowlist(raw, EnvHistoryRegistry)
		if err != nil {
			return cfg, err
		}
		if len(parsed) > 1 {
			return cfg, fmt.Errorf("invalid %s: expected at most one peer", EnvHistoryRegistry)
		}
		for peerNum, pin := range parsed {
			cfg.RegistryPeer = peerNum
			cfg.RegistryPin = pin
			cfg.HasExplicitConfig = true
		}
	}
	if raw := strings.TrimSpace(os.Getenv(EnvHistoryPeers)); raw != "" {
		parsed, err := parsePeerAllowlist(raw, EnvHistoryPeers)
		if err != nil {
			return cfg, err
		}
		cfg.ExplicitPeers = parsed
		cfg.HasExplicitPeers = true
		cfg.HasExplicitConfig = true
	}
	return cfg, nil
}

// HistorySyncStatus describes the current state of shared run history sync for UI chrome.
type HistorySyncStatus struct {
	Configured     bool      `json:"configured"`
	Role           string    `json:"role,omitempty"`
	Syncing        bool      `json:"syncing"`
	SyncedAt       time.Time `json:"synced_at,omitempty"`
	RegistryOnline bool      `json:"registry_online"`
	RegistryHost   string    `json:"registry_host,omitempty"`
	OnlinePeers    int       `json:"online_peers"`
	RemoteCount    int       `json:"remote_count"`
	LastError      string    `json:"last_error,omitempty"`
}

// RunHistoryLocalProvider exposes local swarm summaries and UI-projected snapshots
// without coupling comlinkbridge to internal/server.
type RunHistoryLocalProvider interface {
	ListLocal() []HistoryRunRecord
	GetLocal(swarmID string) (HistoryRunRecord, bool)
	BuildLocalSnapshot(swarmID string) (HistorySnapshotRecord, bool)
	IsLocal(swarmID string) bool
}

type historyPushWire struct {
	Role     string                 `json:"role,omitempty"`
	Runs     []HistoryRunRecord     `json:"runs,omitempty"`
	Snapshot *HistorySnapshotRecord `json:"snapshot,omitempty"`
	Spill    *RemotePayloadSpillRef `json:"spill,omitempty"`
}

type historyPushSpillBody struct {
	Runs     []HistoryRunRecord     `json:"runs,omitempty"`
	Snapshot *HistorySnapshotRecord `json:"snapshot,omitempty"`
}

type historySyncReqWire struct {
	RequestID       string `json:"request_id"`
	KnownDigest     string `json:"known_digest,omitempty"`
	Limit           int    `json:"limit,omitempty"`
	Offset          int    `json:"offset,omitempty"`
	IncludeArchived bool   `json:"include_archived,omitempty"`
}

type historySyncRespWire struct {
	RequestID   string                 `json:"request_id"`
	Role        string                 `json:"role,omitempty"`
	Digest      string                 `json:"digest,omitempty"`
	Total       int                    `json:"total,omitempty"`
	Offset      int                    `json:"offset,omitempty"`
	HasMore     bool                   `json:"has_more,omitempty"`
	NotModified bool                   `json:"not_modified,omitempty"`
	Runs        []HistoryRunRecord     `json:"runs,omitempty"`
	Spill       *RemotePayloadSpillRef `json:"spill,omitempty"`
	Error       string                 `json:"error,omitempty"`
}

type historySnapshotReqWire struct {
	RequestID   string `json:"request_id"`
	SwarmID     string `json:"swarm_id"`
	MinBoardSeq uint64 `json:"min_board_seq,omitempty"`
	KnownSHA256 string `json:"known_sha256,omitempty"`
	WantFresh   bool   `json:"want_fresh,omitempty"`
	NoProxy     bool   `json:"no_proxy,omitempty"`
}

type historySnapshotRespWire struct {
	RequestID   string                 `json:"request_id"`
	SwarmID     string                 `json:"swarm_id"`
	NotFound    bool                   `json:"not_found,omitempty"`
	NotModified bool                   `json:"not_modified,omitempty"`
	Snapshot    *HistorySnapshotRecord `json:"snapshot,omitempty"`
	Spill       *RemotePayloadSpillRef `json:"spill,omitempty"`
	Error       string                 `json:"error,omitempty"`
}

type historyPeerInfo struct {
	PeerNumber string
	HostLabel  string
	PubID      string
	IsRegistry bool
}

// --- PeerSessions sidecar state (mirrors peerRemoteControlState) ---

type peerHistoryState struct {
	mu           sync.Mutex
	envLoaded    bool
	explicitCfg  bool
	cfg          RunHistoryConfig
	service      *RunHistoryService
	enabledFlag  atomic.Bool
	registryFlag atomic.Bool
}

var (
	historyStatesMu sync.Mutex
	historyStates   = make(map[weak.Pointer[PeerSessions]]*peerHistoryState)
)

func getPeerHistoryState(f *PeerSessions, create bool) *peerHistoryState {
	if f == nil {
		return nil
	}
	defer runtime.KeepAlive(f)
	wp := weak.Make(f)
	historyStatesMu.Lock()
	defer historyStatesMu.Unlock()
	if st, ok := historyStates[wp]; ok {
		return st
	}
	if !create {
		return nil
	}
	st := &peerHistoryState{
		cfg: RunHistoryConfig{Enabled: true, Role: HistoryRoleLeaf, ExplicitPeers: make(map[string]string)},
	}
	st.enabledFlag.Store(true)
	historyStates[wp] = st
	runtime.AddCleanup(f, func(key weak.Pointer[PeerSessions]) {
		historyStatesMu.Lock()
		delete(historyStates, key)
		historyStatesMu.Unlock()
	}, wp)
	return st
}

func (st *peerHistoryState) ensureEnvLoadedLocked() {
	if st.envLoaded || st.explicitCfg {
		return
	}
	st.envLoaded = true
	cfg, err := RunHistoryConfigFromEnv()
	if err != nil {
		log.Printf("[comlinkbridge/history] invalid config (%v); failing closed", err)
		st.cfg = RunHistoryConfig{Enabled: false, Role: HistoryRoleLeaf, ExplicitPeers: make(map[string]string)}
		st.enabledFlag.Store(false)
		st.registryFlag.Store(false)
		return
	}
	st.cfg = cfg
	st.enabledFlag.Store(cfg.Enabled)
	st.registryFlag.Store(cfg.Enabled && cfg.Role == HistoryRoleRegistry)
}

func (st *peerHistoryState) snapshotConfig() RunHistoryConfig {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.ensureEnvLoadedLocked()
	cp := st.cfg
	if len(st.cfg.ExplicitPeers) > 0 {
		cp.ExplicitPeers = maps.Clone(st.cfg.ExplicitPeers)
	}
	return cp
}

// SetRunHistoryConfig configures explicit history sync settings on f (used by
// dag-runner and tests; overrides NECTERE_COMLINK_HISTORY_* env vars).
func (f *PeerSessions) SetRunHistoryConfig(cfg RunHistoryConfig) {
	st := getPeerHistoryState(f, true)
	if st == nil {
		return
	}
	if cfg.Role == "" {
		cfg.Role = HistoryRoleLeaf
	}
	if cfg.ExplicitPeers == nil {
		cfg.ExplicitPeers = make(map[string]string)
	} else {
		cfg.ExplicitPeers = maps.Clone(cfg.ExplicitPeers)
	}
	st.mu.Lock()
	st.cfg = cfg
	st.explicitCfg = true
	st.envLoaded = true
	st.enabledFlag.Store(cfg.Enabled)
	st.registryFlag.Store(cfg.Enabled && cfg.Role == HistoryRoleRegistry)
	st.mu.Unlock()
}

// SetRunHistoryService attaches or detaches svc on f.
func (f *PeerSessions) SetRunHistoryService(svc *RunHistoryService) {
	st := getPeerHistoryState(f, svc != nil)
	if st == nil {
		return
	}
	st.mu.Lock()
	st.service = svc
	st.mu.Unlock()
	if svc != nil {
		f.SetRunHistoryConfig(svc.Config())
	}
}

func (f *PeerSessions) appendHistoryCapabilities(caps []string) []string {
	if f == nil {
		return caps
	}
	st := getPeerHistoryState(f, true)
	cfg := st.snapshotConfig()
	if !cfg.Enabled {
		return caps
	}
	extra := []string{ComlinkCapRunHistory}
	if cfg.Role == HistoryRoleRegistry {
		extra = append(extra, ComlinkCapRunHistoryRegistry)
	}
	return mergeCapabilities(caps, extra)
}

// explicitHistoryAllowEntry reports whether peerNum is explicitly configured via
// NECTERE_COMLINK_HISTORY_REGISTRY or NECTERE_COMLINK_HISTORY_PEERS.
// Safe to call whether or not f.mu is held (never acquires f.mu).
func (f *PeerSessions) explicitHistoryAllowEntry(peerNum string) (string, bool) {
	if f == nil || !numberBase36Regex.MatchString(peerNum) {
		return "", false
	}
	st := getPeerHistoryState(f, true)
	cfg := st.snapshotConfig()
	if !cfg.Enabled {
		return "", false
	}
	if cfg.RegistryPeer != "" && cfg.RegistryPeer == peerNum {
		return cfg.RegistryPin, true
	}
	if cfg.HasExplicitPeers {
		pin, ok := cfg.ExplicitPeers[peerNum]
		return pin, ok
	}
	return "", false
}

// isExplicitHistoryPeer is safe to call while holding f.mu.
func (f *PeerSessions) isExplicitHistoryPeer(peerNum string) bool {
	_, ok := f.explicitHistoryAllowEntry(peerNum)
	return ok
}

// explicitHistoryPeers returns peers from NECTERE_COMLINK_HISTORY_REGISTRY and
// NECTERE_COMLINK_HISTORY_PEERS for auto-redialing. Safe to call while holding f.mu.
func (f *PeerSessions) explicitHistoryPeers() map[string]string {
	if f == nil {
		return nil
	}
	st := getPeerHistoryState(f, false)
	if st == nil {
		// Check env lazily once via true only when env vars might be present.
		if os.Getenv(EnvHistoryRegistry) == "" && os.Getenv(EnvHistoryPeers) == "" {
			return nil
		}
		st = getPeerHistoryState(f, true)
	}
	cfg := st.snapshotConfig()
	if !cfg.Enabled {
		return nil
	}
	if cfg.RegistryPeer == "" && len(cfg.ExplicitPeers) == 0 {
		return nil
	}
	out := make(map[string]string, len(cfg.ExplicitPeers)+1)
	maps.Copy(out, cfg.ExplicitPeers)
	if cfg.RegistryPeer != "" {
		out[cfg.RegistryPeer] = cfg.RegistryPin
	}
	return out
}

// historyAllowEntry verifies fail-closed that peerNum is authorized for run history sync.
// Caller must NOT hold f.mu.
func (f *PeerSessions) historyAllowEntry(peerNum string) (string, bool) {
	if f == nil || !numberBase36Regex.MatchString(peerNum) {
		return "", false
	}
	st := getPeerHistoryState(f, true)
	cfg := st.snapshotConfig()
	if !cfg.Enabled {
		return "", false
	}
	if cfg.RegistryPeer != "" && cfg.RegistryPeer == peerNum {
		return cfg.RegistryPin, true
	}
	if cfg.HasExplicitPeers {
		pin, ok := cfg.ExplicitPeers[peerNum]
		return pin, ok
	}
	opPin, hasOp := f.operatorAllowEntry(peerNum)
	f.mu.Lock()
	wsPin, hasWS := f.workspacePeers[peerNum]
	f.mu.Unlock()
	if hasWS {
		return wsPin, true
	}
	if hasOp {
		return opPin, true
	}
	return "", false
}

func peerSupportsHistoryLocked(c *hostCircuit) bool {
	if c == nil || c.state != CircuitOnline || !c.helloVerified || c.protoVersion != ComlinkProtoV2 {
		return false
	}
	return capabilitySliceContains(c.peerCapabilities, ComlinkCapRunHistory) ||
		capabilitySliceContains(c.capacity.Capabilities, ComlinkCapRunHistory)
}

func peerIsHistoryRegistryLocked(c *hostCircuit, cfg RunHistoryConfig) bool {
	if c == nil {
		return false
	}
	if cfg.RegistryPeer != "" && c.peerNumber == cfg.RegistryPeer {
		return true
	}
	return capabilitySliceContains(c.peerCapabilities, ComlinkCapRunHistoryRegistry) ||
		capabilitySliceContains(c.capacity.Capabilities, ComlinkCapRunHistoryRegistry)
}

func (f *PeerSessions) daemonHistoryIdentity() (nex.Identity, string, string) {
	if f == nil {
		return nex.Identity{}, "", ""
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.daemonID, f.selfNumber, f.hostLabel
}

func (f *PeerSessions) peerHistoryHostLabel(peerNum string) string {
	if f == nil || peerNum == "" {
		return ""
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if c := f.circuits[peerNum]; c != nil {
		return strings.TrimSpace(c.capacity.HostLabel)
	}
	return ""
}

func (f *PeerSessions) onlineHistoryPeers() []historyPeerInfo {
	if f == nil {
		return nil
	}
	st := getPeerHistoryState(f, true)
	cfg := st.snapshotConfig()
	if !cfg.Enabled {
		return nil
	}
	type cand struct {
		peerNum    string
		hostLabel  string
		pubID      string
		isRegistry bool
		hasWS      bool
		wsPin      string
	}
	f.mu.Lock()
	cands := make([]cand, 0, len(f.circuits))
	for peerNum, c := range f.circuits {
		if !peerSupportsHistoryLocked(c) {
			continue
		}
		if f.selfNumber != "" && peerNum == f.selfNumber {
			continue
		}
		wsPin, hasWS := f.workspacePeers[peerNum]
		cands = append(cands, cand{
			peerNum:    peerNum,
			hostLabel:  strings.TrimSpace(c.capacity.HostLabel),
			pubID:      c.peerPubID,
			isRegistry: peerIsHistoryRegistryLocked(c, cfg),
			hasWS:      hasWS,
			wsPin:      wsPin,
		})
	}
	f.mu.Unlock()

	out := make([]historyPeerInfo, 0, len(cands))
	for _, c := range cands {
		allowed := false
		pin := ""
		if cfg.RegistryPeer != "" && c.peerNum == cfg.RegistryPeer {
			allowed = true
			pin = cfg.RegistryPin
		} else if cfg.HasExplicitPeers {
			pin, allowed = cfg.ExplicitPeers[c.peerNum]
		} else if c.hasWS {
			allowed = true
			pin = c.wsPin
		} else {
			pin, allowed = f.operatorAllowEntry(c.peerNum)
		}
		if !allowed || (pin != "" && c.pubID != pin) {
			continue
		}
		out = append(out, historyPeerInfo{
			PeerNumber: c.peerNum,
			HostLabel:  c.hostLabel,
			PubID:      c.pubID,
			IsRegistry: c.isRegistry,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].IsRegistry != out[j].IsRegistry {
			return out[i].IsRegistry
		}
		return out[i].PeerNumber < out[j].PeerNumber
	})
	return out
}

func (f *PeerSessions) sendHistoryFrame(ctx context.Context, peerNum string, op remoteOpMessage) error {
	if f == nil {
		return errors.New("comlinkbridge: nil PeerSessions")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if op.MsgID == "" {
		op.MsgID = newMsgID()
	}
	if op.ProtoVersion == 0 {
		op.ProtoVersion = ComlinkProtoV2
	}
	raw, err := json.Marshal(op)
	if err != nil {
		return err
	}
	if ShouldChunkFrame(raw) {
		return fmt.Errorf("%w: history frame %s size %d exceeds trigger %d", ErrFrameTooLarge, op.NectereOp, len(raw), FrameChunkTriggerBytes)
	}
	f.mu.Lock()
	c := f.circuits[peerNum]
	client := f.client
	if c == nil || client == nil || !peerSupportsHistoryLocked(c) || c.callID == "" {
		f.mu.Unlock()
		return fmt.Errorf("history peer %.16s offline or unsupported", peerNum)
	}
	callID := c.callID
	if c.boundClient != nil {
		client = c.boundClient
	}
	f.mu.Unlock()
	return f.sendOperation(ctx, client, callID, op, raw)
}

func (f *PeerSessions) callHistoryRPC(ctx context.Context, peerNum, reqID, expectedRespOp string, op remoteOpMessage) (remoteOpMessage, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultHistoryRPCTimeout)
		defer cancel()
	}
	ch, cleanup := f.registerPendingCall(reqID, peerNum, expectedRespOp)
	defer cleanup()
	if err := f.sendHistoryFrame(ctx, peerNum, op); err != nil {
		return remoteOpMessage{}, err
	}
	select {
	case resp := <-ch:
		return resp, nil
	case <-ctx.Done():
		return remoteOpMessage{}, fmt.Errorf("history %s timed out waiting for %s from %.16s: %w", op.NectereOp, expectedRespOp, peerNum, ctx.Err())
	}
}

func (f *PeerSessions) notifyHistoryPeerOnline(peerNum, pubID string) {
	st := getPeerHistoryState(f, false)
	if st == nil {
		return
	}
	st.mu.Lock()
	svc := st.service
	st.mu.Unlock()
	if svc != nil {
		svc.onPeerOnline(peerNum, pubID)
	}
}

func (f *PeerSessions) handleInboundHistoryOp(ctx context.Context, peerNum, callID string, rawFrameLen int, op remoteOpMessage) {
	if rawFrameLen > MaxEventTextBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return
	}
	pin, allowed := f.historyAllowEntry(peerNum)
	if !allowed {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		return
	}
	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil || c.callID != callID || c.protoVersion != ComlinkProtoV2 || !c.helloVerified {
		f.mu.Unlock()
		return
	}
	if pin != "" && c.peerPubID != pin {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		return
	}
	if op.MsgID == "" || f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	f.mu.Unlock()

	switch op.NectereOp {
	case OpHistorySyncResp:
		var env struct {
			RequestID string `json:"request_id"`
		}
		if json.Unmarshal(op.Payload, &env) == nil && env.RequestID != "" {
			_ = f.deliverPendingCall(env.RequestID, peerNum, op)
		}
		return
	case OpHistorySnapshotResp:
		var env struct {
			RequestID string `json:"request_id"`
		}
		if json.Unmarshal(op.Payload, &env) == nil && env.RequestID != "" {
			_ = f.deliverPendingCall(env.RequestID, peerNum, op)
		}
		return
	}

	st := getPeerHistoryState(f, false)
	if st == nil {
		return
	}
	st.mu.Lock()
	svc := st.service
	st.mu.Unlock()
	if svc == nil {
		return
	}
	switch op.NectereOp {
	case OpHistoryPush:
		svc.handlePush(ctx, meta, op.Payload)
	case OpHistorySyncReq:
		svc.handleSyncReq(ctx, meta, op.Payload)
	case OpHistorySnapshotReq:
		svc.handleSnapshotReq(ctx, meta, op.Payload)
	}
}

// --- RunHistoryService ---

type historySnapFlight struct {
	done chan struct{}
	snap HistorySnapshotRecord
	err  error
}

// RunHistoryService coordinates durable SQLite history persistence, debounced
// publishing of local runs, lazy summary index synchronization, and on-demand
// UI graph snapshot fetching over Comlink.
type RunHistoryService struct {
	store     *RunHistoryStore
	cfg       RunHistoryConfig
	hostLabel string
	hostKind  string
	local     RunHistoryLocalProvider
	onChange  func(swarmID string)

	mu                sync.Mutex
	ps                *PeerSessions
	closed            bool
	syncing           bool
	lastSyncedAt      time.Time
	lastRefreshTryAt  time.Time
	lastErr           string
	peerDigests       map[string]string
	peerKnownRegistry map[string]bool
	dirtySummary      map[string]time.Time
	lastSnapPushedAt  map[string]time.Time
	lastSnapPushedSHA map[string]string
	flights           map[string]*historySnapFlight

	summaryDebounce  time.Duration
	snapshotThrottle time.Duration
	refreshMinGap    time.Duration
	activeCacheTTL   time.Duration

	wakePub    chan struct{}
	stopCh     chan struct{}
	baseCtx    context.Context
	baseCancel context.CancelFunc
	wg         sync.WaitGroup
}

// NewRunHistoryService creates a shared run history coordinator backed by store.
func NewRunHistoryService(store *RunHistoryStore, cfg RunHistoryConfig, hostLabel, hostKind string, local RunHistoryLocalProvider, onChange func(swarmID string)) *RunHistoryService {
	if cfg.Role == "" {
		cfg.Role = HistoryRoleLeaf
	}
	if cfg.ExplicitPeers == nil {
		cfg.ExplicitPeers = make(map[string]string)
	}
	baseCtx, baseCancel := context.WithCancel(context.Background())
	svc := &RunHistoryService{
		store:             store,
		cfg:               cfg,
		hostLabel:         strings.TrimSpace(hostLabel),
		hostKind:          strings.TrimSpace(hostKind),
		local:             local,
		onChange:          onChange,
		peerDigests:       make(map[string]string),
		peerKnownRegistry: make(map[string]bool),
		dirtySummary:      make(map[string]time.Time),
		lastSnapPushedAt:  make(map[string]time.Time),
		lastSnapPushedSHA: make(map[string]string),
		flights:           make(map[string]*historySnapFlight),
		summaryDebounce:   defaultHistorySummaryDebounce,
		snapshotThrottle:  defaultHistorySnapshotThrottle,
		refreshMinGap:     defaultHistoryRefreshMinGap,
		activeCacheTTL:    defaultHistoryActiveCacheTTL,
		wakePub:           make(chan struct{}, 1),
		stopCh:            make(chan struct{}),
		baseCtx:           baseCtx,
		baseCancel:        baseCancel,
	}
	svc.wg.Add(1)
	go svc.publishLoop()
	return svc
}

func (s *RunHistoryService) Config() RunHistoryConfig {
	cp := s.cfg
	cp.ExplicitPeers = maps.Clone(s.cfg.ExplicitPeers)
	return cp
}

// AttachBridge binds or detaches svc against a live Bridge.
func (s *RunHistoryService) AttachBridge(b *Bridge) {
	if s == nil {
		return
	}
	var ps *PeerSessions
	if b != nil && b.Federation != nil {
		ps = b.Federation.sessionOwner()
	}
	s.AttachPeerSessions(ps)
}

// AttachPeerSessions binds or detaches svc against ps.
func (s *RunHistoryService) AttachPeerSessions(ps *PeerSessions) {
	if s == nil {
		return
	}
	s.mu.Lock()
	prev := s.ps
	if prev == ps {
		s.mu.Unlock()
		return
	}
	if s.closed {
		ps = nil
	}
	s.ps = ps
	s.mu.Unlock()

	if prev != nil {
		prev.SetRunHistoryService(nil)
	}
	if ps != nil {
		ps.SetRunHistoryService(s)
		// Ensure explicit registry/history peers dial if configured after Start().
		if len(ps.explicitHistoryPeers()) > 0 {
			ps.TriggerRedialAll()
		}
		for _, peer := range ps.onlineHistoryPeers() {
			s.onPeerOnline(peer.PeerNumber, peer.PubID)
		}
	}
}

// Close stops background publishing, detaches from Comlink, and closes the SQLite store.
func (s *RunHistoryService) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	prev := s.ps
	s.ps = nil
	close(s.stopCh)
	s.baseCancel()
	s.mu.Unlock()
	if prev != nil {
		prev.SetRunHistoryService(nil)
	}
	s.wg.Wait()
	if s.store != nil {
		return s.store.Close()
	}
	return nil
}

func (s *RunHistoryService) currentPS() *PeerSessions {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ps
}

func (s *RunHistoryService) emitChange(swarmID string) {
	if s == nil || s.onChange == nil {
		return
	}
	if swarmID == "" {
		swarmID = "_history"
	}
	s.onChange(swarmID)
}

// NotifyLocalChange schedules a debounced summary push (and snapshot push to a
// registry when appropriate) for a locally modified swarm.
//
// IMPORTANT: This runs inside swarm.Manager's synchronous SetChangeListener
// hook while swarm locks may be held. It must stay strictly non-blocking and
// never invoke s.local or s.store inline.
func (s *RunHistoryService) NotifyLocalChange(swarmID string) {
	if s == nil || !s.cfg.Enabled || strings.TrimSpace(swarmID) == "" {
		return
	}
	id := strings.TrimSpace(swarmID)
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if _, exists := s.dirtySummary[id]; !exists {
		if len(s.dirtySummary) < defaultHistorySyncMaxRuns {
			s.dirtySummary[id] = time.Now()
		}
	}
	s.mu.Unlock()
	select {
	case s.wakePub <- struct{}{}:
	default:
	}
}

func (s *RunHistoryService) publishLoop() {
	defer s.wg.Done()
	var timer *time.Timer
	var timerC <-chan time.Time
	resetTimer := func(d time.Duration) {
		if timer == nil {
			timer = time.NewTimer(d)
			timerC = timer.C
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(d)
	}
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		select {
		case <-s.stopCh:
			return
		case <-s.wakePub:
			s.flushDirtyIfDue(resetTimer)
		case <-timerC:
			s.flushDirtyIfDue(resetTimer)
		}
	}
}

func (s *RunHistoryService) flushDirtyIfDue(resetTimer func(time.Duration)) {
	now := time.Now()
	var due []string
	var nextDelay time.Duration
	s.mu.Lock()
	for id, firstAt := range s.dirtySummary {
		if now.Sub(firstAt) >= s.summaryDebounce {
			due = append(due, id)
			delete(s.dirtySummary, id)
		} else {
			rem := s.summaryDebounce - now.Sub(firstAt)
			if nextDelay == 0 || rem < nextDelay {
				nextDelay = rem
			}
		}
	}
	s.mu.Unlock()
	if nextDelay > 0 {
		resetTimer(nextDelay)
	}
	if len(due) == 0 {
		return
	}
	sort.Strings(due)
	ctx, cancel := context.WithTimeout(s.baseCtx, 20*time.Second)
	defer cancel()
	s.pushLocalSwarms(ctx, due)
}

func (s *RunHistoryService) prepareLocalRun(ps *PeerSessions, rec HistoryRunRecord) (HistoryRunRecord, bool) {
	id, selfNum, label := ps.daemonHistoryIdentity()
	if rec.SwarmID == "" || len(rec.SummaryJSON) == 0 {
		return HistoryRunRecord{}, false
	}
	if rec.OriginPeer == "" {
		rec.OriginPeer = selfNum
	}
	if rec.OriginHost == "" {
		rec.OriginHost = firstNonEmptyStr(s.hostLabel, label, DefaultHostLabel())
	}
	if rec.OriginHostKind == "" {
		rec.OriginHostKind = s.hostKind
	}
	rec.SnapshotCached = true
	rec.RemoteSnapshotAvailable = true
	if err := SignHistoryRun(id, &rec); err != nil {
		return HistoryRunRecord{}, false
	}
	return rec, true
}

func (s *RunHistoryService) prepareLocalSnapshot(ps *PeerSessions, snap HistorySnapshotRecord) (HistorySnapshotRecord, bool) {
	id, selfNum, label := ps.daemonHistoryIdentity()
	if snap.SwarmID == "" || len(snap.PayloadJSON) == 0 {
		return HistorySnapshotRecord{}, false
	}
	if snap.OriginPeer == "" {
		snap.OriginPeer = selfNum
	}
	if snap.OriginHost == "" {
		snap.OriginHost = firstNonEmptyStr(s.hostLabel, label, DefaultHostLabel())
	}
	if snap.OriginHostKind == "" {
		snap.OriginHostKind = s.hostKind
	}
	if err := SignHistorySnapshot(id, &snap); err != nil {
		return HistorySnapshotRecord{}, false
	}
	return snap, true
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

func (s *RunHistoryService) classifyOnlinePeers(ps *PeerSessions) (registries []historyPeerInfo, all []historyPeerInfo) {
	all = ps.onlineHistoryPeers()
	s.mu.Lock()
	knownReg := maps.Clone(s.peerKnownRegistry)
	s.mu.Unlock()
	for i := range all {
		if knownReg[all[i].PeerNumber] {
			all[i].IsRegistry = true
		}
		if all[i].IsRegistry {
			registries = append(registries, all[i])
		}
	}
	return registries, all
}

func (s *RunHistoryService) pushLocalSwarms(ctx context.Context, swarmIDs []string) {
	ps := s.currentPS()
	if ps == nil || s.local == nil || len(swarmIDs) == 0 {
		return
	}
	registries, allPeers := s.classifyOnlinePeers(ps)
	if len(allPeers) == 0 {
		return
	}
	runs := make([]HistoryRunRecord, 0, len(swarmIDs))
	for _, id := range swarmIDs {
		rec, ok := s.local.GetLocal(id)
		if !ok {
			continue
		}
		signed, ok := s.prepareLocalRun(ps, rec)
		if ok {
			runs = append(runs, signed)
		}
	}
	if len(runs) == 0 {
		return
	}
	// If any registry peer is online, push summaries (+ throttled/terminal snapshots)
	// only to the registry (O(1) fan-out); other leaves lazy-load from the registry.
	targets := registries
	pushSnapshots := true
	if len(targets) == 0 || s.cfg.Role == HistoryRoleRegistry {
		// In P2P mode (no registry) or when we are the registry ourselves, push
		// compact summaries only to online history peers (never eager snapshots).
		targets = allPeers
		pushSnapshots = false
	}
	for _, peer := range targets {
		_ = s.sendPushBatches(ctx, ps, peer.PeerNumber, runs)
	}
	if !pushSnapshots {
		return
	}
	now := time.Now()
	for _, rec := range runs {
		s.mu.Lock()
		lastAt := s.lastSnapPushedAt[rec.SwarmID]
		lastSHA := s.lastSnapPushedSHA[rec.SwarmID]
		s.mu.Unlock()
		if !isTerminalSwarmStatus(rec.Status) && !lastAt.IsZero() && now.Sub(lastAt) < s.snapshotThrottle {
			continue
		}
		snap, ok := s.local.BuildLocalSnapshot(rec.SwarmID)
		if !ok {
			continue
		}
		signedSnap, ok := s.prepareLocalSnapshot(ps, snap)
		if !ok {
			continue
		}
		if signedSnap.SHA256 == lastSHA && isTerminalSwarmStatus(rec.Status) {
			continue
		}
		pushedAny := false
		for _, peer := range targets {
			if err := s.sendPushPayload(ctx, ps, peer.PeerNumber, nil, &signedSnap); err == nil {
				pushedAny = true
			}
		}
		if pushedAny {
			s.mu.Lock()
			s.lastSnapPushedAt[rec.SwarmID] = now
			s.lastSnapPushedSHA[rec.SwarmID] = signedSnap.SHA256
			s.mu.Unlock()
		}
	}
}

func (s *RunHistoryService) sendPushBatches(ctx context.Context, ps *PeerSessions, peerNum string, runs []HistoryRunRecord) error {
	for start := 0; start < len(runs); start += defaultHistoryPushBatchSize {
		end := min(start+defaultHistoryPushBatchSize, len(runs))
		if err := s.sendPushPayload(ctx, ps, peerNum, runs[start:end], nil); err != nil {
			return err
		}
	}
	return nil
}

func (s *RunHistoryService) sendPushPayload(ctx context.Context, ps *PeerSessions, peerNum string, runs []HistoryRunRecord, snap *HistorySnapshotRecord) error {
	env := historyPushWire{
		Role:     s.cfg.Role,
		Runs:     runs,
		Snapshot: snap,
	}
	msgID := newMsgID()
	rawEnv, err := json.Marshal(env)
	if err != nil {
		return err
	}
	op := remoteOpMessage{
		NectereOp:    OpHistoryPush,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        msgID,
		Payload:      rawEnv,
	}
	frameBytes, err := json.Marshal(op)
	if err != nil {
		return err
	}
	if len(rawEnv) > RemoteControlSpillThreshold || ShouldChunkFrame(frameBytes) {
		bodyBytes, err := json.Marshal(historyPushSpillBody{Runs: runs, Snapshot: snap})
		if err != nil {
			return err
		}
		swarmID := "run_history"
		if snap != nil && snap.SwarmID != "" {
			swarmID = snap.SwarmID
		}
		_, spill, err := ps.spillPayloadIfOversized(ctx, peerNum, msgID, swarmID, bodyBytes, func(_ json.RawMessage, _ *RemotePayloadSpillRef) (remoteOpMessage, error) {
			return op, nil
		})
		if err != nil {
			return err
		}
		if spill != nil {
			spilledEnv, err := json.Marshal(historyPushWire{Role: s.cfg.Role, Spill: spill})
			if err != nil {
				return err
			}
			op.Payload = spilledEnv
		}
	}
	return ps.sendHistoryFrame(ctx, peerNum, op)
}

func (s *RunHistoryService) onPeerOnline(peerNum, _ string) {
	if s == nil || !s.cfg.Enabled {
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.wg.Add(1)
	s.mu.Unlock()

	go func() {
		defer s.wg.Done()
		ps := s.currentPS()
		if ps == nil {
			return
		}
		_, all := s.classifyOnlinePeers(ps)
		var info *historyPeerInfo
		for i := range all {
			if all[i].PeerNumber == peerNum {
				cp := all[i]
				info = &cp
				break
			}
		}
		if info == nil {
			return
		}
		ctx, cancel := context.WithTimeout(s.baseCtx, 30*time.Second)
		defer cancel()
		// 1. Pull lightweight digest-gated summaries (zero snapshots) first with brief
		//    retry so both sides have completed host_hello + Fari link setup after glare.
		var synced bool
		var syncErr error
		var changed bool
		for attempt, delay := range []time.Duration{0, 150 * time.Millisecond, 400 * time.Millisecond, time.Second} {
			if delay > 0 {
				select {
				case <-time.After(delay):
				case <-ctx.Done():
					return
				case <-s.stopCh:
					return
				}
			}
			rpcCtx, rpcCancel := context.WithTimeout(ctx, 2*time.Second)
			if attempt == 3 {
				rpcCancel()
				rpcCtx, rpcCancel = context.WithTimeout(ctx, 5*time.Second)
			}
			changed, syncErr = s.syncFromPeer(rpcCtx, ps, peerNum)
			rpcCancel()
			if syncErr == nil {
				synced = true
				break
			}
		}
		if !synced {
			log.Printf("[comlinkbridge/history] initial sync from %.16s failed: %v", peerNum, syncErr)
			return
		}
		if changed {
			s.emitChange("_history")
		}
		// Refresh peer classification in case sync response revealed Role=registry.
		_, allNow := s.classifyOnlinePeers(ps)
		isReg := info.IsRegistry
		for _, p := range allNow {
			if p.PeerNumber == peerNum && p.IsRegistry {
				isReg = true
				break
			}
		}
		// 2. If the peer is a registry and we are a leaf, backfill local run summaries
		//    and recent snapshots so the registry holds them when we go offline.
		if isReg && s.cfg.Role != HistoryRoleRegistry && s.local != nil {
			s.backfillPeer(ctx, ps, peerNum, true)
		}
	}()
}

func (s *RunHistoryService) backfillPeer(ctx context.Context, ps *PeerSessions, peerNum string, includeRecentSnapshots bool) {
	localRuns := s.local.ListLocal()
	if len(localRuns) == 0 {
		return
	}
	sort.Slice(localRuns, func(i, j int) bool {
		if !localRuns[i].UpdatedAt.Equal(localRuns[j].UpdatedAt) {
			return localRuns[i].UpdatedAt.After(localRuns[j].UpdatedAt)
		}
		return localRuns[i].SwarmID > localRuns[j].SwarmID
	})
	signed := make([]HistoryRunRecord, 0, len(localRuns))
	for _, r := range localRuns {
		if sr, ok := s.prepareLocalRun(ps, r); ok {
			signed = append(signed, sr)
		}
	}
	if err := s.sendPushBatches(ctx, ps, peerNum, signed); err != nil {
		log.Printf("[comlinkbridge/history] backfill summary push to %.16s failed: %v", peerNum, err)
		return
	}
	if !includeRecentSnapshots {
		return
	}
	limit := min(len(signed), defaultHistoryBackfillSnapshots)
	for i := 0; i < limit; i++ {
		if ctx.Err() != nil {
			return
		}
		r := signed[i]
		snap, ok := s.local.BuildLocalSnapshot(r.SwarmID)
		if !ok {
			continue
		}
		signedSnap, ok := s.prepareLocalSnapshot(ps, snap)
		if !ok {
			continue
		}
		s.mu.Lock()
		lastSHA := s.lastSnapPushedSHA[r.SwarmID]
		s.mu.Unlock()
		if signedSnap.SHA256 == lastSHA && isTerminalSwarmStatus(r.Status) {
			continue
		}
		if err := s.sendPushPayload(ctx, ps, peerNum, nil, &signedSnap); err == nil {
			s.mu.Lock()
			s.lastSnapPushedAt[r.SwarmID] = time.Now()
			s.lastSnapPushedSHA[r.SwarmID] = signedSnap.SHA256
			s.mu.Unlock()
		}
	}
}

func (s *RunHistoryService) expectedPinForOrigin(ps *PeerSessions, originPeer string) string {
	if originPeer == "" {
		return ""
	}
	if s.cfg.RegistryPeer == originPeer {
		return s.cfg.RegistryPin
	}
	if pin, ok := s.cfg.ExplicitPeers[originPeer]; ok {
		return pin
	}
	if ps != nil {
		if pin, ok := ps.operatorAllowEntry(originPeer); ok && pin != "" {
			return pin
		}
		ps.mu.Lock()
		wsPin := ps.workspacePeers[originPeer]
		ps.mu.Unlock()
		return wsPin
	}
	return ""
}

func (s *RunHistoryService) verifyInboundRun(ps *PeerSessions, sender InboundMessageContext, rec HistoryRunRecord) error {
	expectedPubID := ""
	if rec.OriginPeer == "" || rec.OriginPeer == sender.PeerNumber {
		expectedPubID = sender.PeerPubID
	} else {
		expectedPubID = s.expectedPinForOrigin(ps, rec.OriginPeer)
	}
	if err := VerifyHistoryRun(rec, expectedPubID); err != nil {
		return err
	}
	return nil
}

func (s *RunHistoryService) verifyInboundSnapshot(ps *PeerSessions, sender InboundMessageContext, snap HistorySnapshotRecord, expectedSwarmID string) error {
	if expectedSwarmID != "" && snap.SwarmID != expectedSwarmID {
		return fmt.Errorf("%w: snapshot swarm_id %q != %q", ErrHistoryOriginMismatch, snap.SwarmID, expectedSwarmID)
	}
	expectedPubID := ""
	if snap.OriginPeer == "" || snap.OriginPeer == sender.PeerNumber {
		expectedPubID = sender.PeerPubID
	} else {
		expectedPubID = s.expectedPinForOrigin(ps, snap.OriginPeer)
	}
	if run, ok, _ := s.store.GetRun(snap.SwarmID); ok && run.OriginPubID != "" {
		expectedPubID = run.OriginPubID
	}
	return VerifyHistorySnapshot(snap, expectedPubID)
}

func (s *RunHistoryService) handlePush(ctx context.Context, meta InboundMessageContext, rawPayload json.RawMessage) {
	ps := s.currentPS()
	if ps == nil || s.store == nil {
		return
	}
	var env historyPushWire
	if err := json.Unmarshal(rawPayload, &env); err != nil {
		return
	}
	if env.Role == HistoryRoleRegistry {
		s.mu.Lock()
		s.peerKnownRegistry[meta.PeerNumber] = true
		s.mu.Unlock()
	}
	if env.Spill != nil {
		body, _, err := ps.reassembleSpilledPayload(ctx, meta.PeerNumber, "run_history", nil, env.Spill)
		if err != nil {
			log.Printf("[comlinkbridge/history] spill reassemble failed on push from %.16s: %v", meta.PeerNumber, err)
			return
		}
		var spilled historyPushSpillBody
		if err := json.Unmarshal(body, &spilled); err != nil {
			return
		}
		env.Runs = spilled.Runs
		env.Snapshot = spilled.Snapshot
	}
	_, selfNum, _ := ps.daemonHistoryIdentity()
	source := "peer"
	if env.Role == HistoryRoleRegistry {
		source = "registry"
	}
	now := time.Now().UTC()
	changedCount := 0
	var lastChangedID string
	for _, rec := range env.Runs {
		if rec.OriginPeer == "" {
			rec.OriginPeer = meta.PeerNumber
		}
		if selfNum != "" && rec.OriginPeer == selfNum {
			continue
		}
		if s.local != nil && s.local.IsLocal(rec.SwarmID) {
			continue
		}
		if err := s.verifyInboundRun(ps, meta, rec); err != nil {
			log.Printf("[comlinkbridge/history] rejected run %q from %.16s: %v", rec.SwarmID, meta.PeerNumber, err)
			continue
		}
		if rec.OriginHost == "" && rec.OriginPeer == meta.PeerNumber {
			rec.OriginHost = ps.peerHistoryHostLabel(meta.PeerNumber)
		}
		rec.SyncedAt = now
		rec.HistorySource = source
		if changed, err := s.store.UpsertRun(rec); err == nil && changed {
			changedCount++
			lastChangedID = rec.SwarmID
		}
	}
	if env.Snapshot != nil && (s.cfg.Role == HistoryRoleRegistry || env.Snapshot.OriginPeer == meta.PeerNumber) {
		snap := *env.Snapshot
		if snap.OriginPeer == "" {
			snap.OriginPeer = meta.PeerNumber
		}
		if (selfNum == "" || snap.OriginPeer != selfNum) && (s.local == nil || !s.local.IsLocal(snap.SwarmID)) {
			if err := s.verifyInboundSnapshot(ps, meta, snap, ""); err != nil {
				log.Printf("[comlinkbridge/history] rejected snapshot %q from %.16s: %v", snap.SwarmID, meta.PeerNumber, err)
			} else {
				snap.SyncedAt = now
				snap.Source = source
				if changed, err := s.store.UpsertSnapshot(snap); err == nil && changed && changedCount == 0 {
					changedCount++
					lastChangedID = snap.SwarmID
				}
			}
		}
	}
	if changedCount > 0 {
		s.mu.Lock()
		s.lastSyncedAt = now
		s.mu.Unlock()
		if changedCount == 1 && lastChangedID != "" {
			s.emitChange(lastChangedID)
		} else {
			s.emitChange("_history")
		}
	}
}

func computeRunsDigest(runs []HistoryRunRecord) string {
	h := sha256.New()
	ordered := make([]HistoryRunRecord, len(runs))
	copy(ordered, runs)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].SwarmID < ordered[j].SwarmID })
	for _, r := range ordered {
		fmt.Fprintf(h, "%s|%s|%d|%s|%s|%t|%t|%s|%d|%s|%t\n",
			r.SwarmID, r.OriginPeer, r.BoardSeq, formatHistoryTime(r.UpdatedAt),
			r.Status, r.Archived, r.Paused, r.SummarySHA256,
			r.SnapshotBoardSeq, r.SnapshotSHA256, r.SnapshotCached || r.RemoteSnapshotAvailable)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (s *RunHistoryService) collectServeableRuns(ps *PeerSessions, excludePeer string, includeArchived bool) []HistoryRunRecord {
	byID := make(map[string]HistoryRunRecord)
	if s.cfg.Role == HistoryRoleRegistry && s.store != nil {
		stored, _, err := s.store.ListRuns(excludePeer, defaultHistorySyncMaxRuns, 0)
		if err == nil {
			for _, r := range stored {
				if !includeArchived && r.Archived {
					continue
				}
				r.RemoteSnapshotAvailable = r.SnapshotCached || r.RemoteSnapshotAvailable
				byID[r.SwarmID] = r
			}
		}
	}
	if s.local != nil {
		for _, r := range s.local.ListLocal() {
			if !includeArchived && r.Archived {
				continue
			}
			if sr, ok := s.prepareLocalRun(ps, r); ok {
				byID[sr.SwarmID] = sr
			}
		}
	}
	out := make([]HistoryRunRecord, 0, len(byID))
	for _, r := range byID {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].UpdatedAt.Equal(out[j].UpdatedAt) {
			return out[i].UpdatedAt.After(out[j].UpdatedAt)
		}
		return out[i].SwarmID > out[j].SwarmID
	})
	return out
}

func (s *RunHistoryService) handleSyncReq(ctx context.Context, meta InboundMessageContext, rawPayload json.RawMessage) {
	ps := s.currentPS()
	if ps == nil {
		return
	}
	var req historySyncReqWire
	if err := json.Unmarshal(rawPayload, &req); err != nil || req.RequestID == "" {
		return
	}
	limit := req.Limit
	if limit <= 0 || limit > defaultHistorySyncPageSize {
		limit = defaultHistorySyncPageSize
	}
	offset := max(req.Offset, 0)
	runs := s.collectServeableRuns(ps, meta.PeerNumber, true)
	digest := computeRunsDigest(runs)
	resp := historySyncRespWire{
		RequestID: req.RequestID,
		Role:      s.cfg.Role,
		Digest:    digest,
		Total:     len(runs),
		Offset:    offset,
	}
	if req.KnownDigest != "" && req.KnownDigest == digest && offset == 0 {
		resp.NotModified = true
	} else {
		start := min(offset, len(runs))
		end := min(start+limit, len(runs))
		resp.Runs = runs[start:end]
		resp.HasMore = end < len(runs)
	}
	rawResp, err := json.Marshal(resp)
	if err != nil {
		return
	}
	op := remoteOpMessage{
		NectereOp:    OpHistorySyncResp,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        newMsgID(),
		Payload:      rawResp,
	}
	frameBytes, err := json.Marshal(op)
	if err != nil {
		return
	}
	if len(rawResp) > RemoteControlSpillThreshold || ShouldChunkFrame(frameBytes) {
		runsBytes, err := json.Marshal(resp.Runs)
		if err != nil {
			return
		}
		_, spill, err := ps.spillPayloadIfOversized(ctx, meta.PeerNumber, req.RequestID, "run_history", runsBytes, func(_ json.RawMessage, _ *RemotePayloadSpillRef) (remoteOpMessage, error) {
			return op, nil
		})
		if err != nil {
			resp.Runs = nil
			resp.Error = err.Error()
		} else if spill != nil {
			resp.Runs = nil
			resp.Spill = spill
		}
		if rawSpilled, mErr := json.Marshal(resp); mErr == nil {
			op.Payload = rawSpilled
		}
	}
	_ = ps.sendHistoryFrame(ctx, meta.PeerNumber, op)
}

func (s *RunHistoryService) handleSnapshotReq(ctx context.Context, meta InboundMessageContext, rawPayload json.RawMessage) {
	ps := s.currentPS()
	if ps == nil {
		return
	}
	var req historySnapshotReqWire
	if err := json.Unmarshal(rawPayload, &req); err != nil || req.RequestID == "" || strings.TrimSpace(req.SwarmID) == "" {
		return
	}
	sid := strings.TrimSpace(req.SwarmID)
	resp := historySnapshotRespWire{
		RequestID: req.RequestID,
		SwarmID:   sid,
	}
	var snap *HistorySnapshotRecord
	if s.local != nil && s.local.IsLocal(sid) {
		if built, ok := s.local.BuildLocalSnapshot(sid); ok {
			if signed, ok := s.prepareLocalSnapshot(ps, built); ok {
				snap = &signed
			}
		}
	} else if s.cfg.Role == HistoryRoleRegistry && s.store != nil {
		run, hasRun, _ := s.store.GetRun(sid)
		cached, hasCached, _ := s.store.GetSnapshot(sid)
		if hasCached {
			cp := cached
			snap = &cp
		}
		needProxy := !req.NoProxy && hasRun && run.OriginPeer != "" && run.OriginPeer != meta.PeerNumber &&
			(!hasCached || req.WantFresh || (req.MinBoardSeq > 0 && cached.BoardSeq < req.MinBoardSeq) || (run.Status == swarm.SwarmStatusActive && run.BoardSeq > cached.BoardSeq))
		if needProxy {
			knownSHA := ""
			if hasCached {
				knownSHA = cached.SHA256
			}
			fetched, notMod, fErr := s.fetchSnapshotFromPeer(ctx, ps, run.OriginPeer, sid, max(req.MinBoardSeq, run.BoardSeq), knownSHA, true, true)
			if fErr == nil && notMod && hasCached {
				s.store.TouchSnapshotSynced(sid, time.Now().UTC())
			} else if fErr == nil && fetched != nil {
				fetched.SyncedAt = time.Now().UTC()
				fetched.Source = "peer"
				_, _ = s.store.UpsertSnapshot(*fetched)
				snap = fetched
			}
		}
	}
	if snap == nil {
		resp.NotFound = true
	} else if req.KnownSHA256 != "" && req.KnownSHA256 == snap.SHA256 {
		resp.NotModified = true
	} else {
		resp.Snapshot = snap
	}

	rawResp, err := json.Marshal(resp)
	if err != nil {
		return
	}
	op := remoteOpMessage{
		NectereOp:    OpHistorySnapshotResp,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        newMsgID(),
		SwarmID:      sid,
		Payload:      rawResp,
	}
	frameBytes, err := json.Marshal(op)
	if err != nil {
		return
	}
	if resp.Snapshot != nil && (len(rawResp) > RemoteControlSpillThreshold || ShouldChunkFrame(frameBytes)) {
		snapBytes, err := json.Marshal(resp.Snapshot)
		if err != nil {
			return
		}
		_, spill, err := ps.spillPayloadIfOversized(ctx, meta.PeerNumber, req.RequestID, sid, snapBytes, func(_ json.RawMessage, _ *RemotePayloadSpillRef) (remoteOpMessage, error) {
			return op, nil
		})
		if err != nil {
			resp.Snapshot = nil
			resp.Error = err.Error()
		} else if spill != nil {
			resp.Snapshot = nil
			resp.Spill = spill
		}
		if rawSpilled, mErr := json.Marshal(resp); mErr == nil {
			op.Payload = rawSpilled
		}
	}
	_ = ps.sendHistoryFrame(ctx, meta.PeerNumber, op)
}

func (s *RunHistoryService) syncFromPeer(ctx context.Context, ps *PeerSessions, peerNum string) (bool, error) {
	s.mu.Lock()
	knownDigest := s.peerDigests[peerNum]
	s.mu.Unlock()

	_, selfNum, _ := ps.daemonHistoryIdentity()
	ps.mu.Lock()
	var senderPubID string
	if c := ps.circuits[peerNum]; c != nil {
		senderPubID = c.peerPubID
	}
	ps.mu.Unlock()
	meta := InboundMessageContext{PeerNumber: peerNum, PeerPubID: senderPubID}

	offset := 0
	changedAny := false
	var finalDigest string
	now := time.Now().UTC()
	for offset < defaultHistorySyncMaxRuns {
		reqID := "hist-sync-" + generateRandomHex(12)
		reqBytes, err := json.Marshal(historySyncReqWire{
			RequestID:       reqID,
			KnownDigest:     knownDigest,
			Limit:           defaultHistorySyncPageSize,
			Offset:          offset,
			IncludeArchived: true,
		})
		if err != nil {
			return changedAny, err
		}
		respOp, err := ps.callHistoryRPC(ctx, peerNum, reqID, OpHistorySyncResp, remoteOpMessage{
			NectereOp:    OpHistorySyncReq,
			ProtoVersion: ComlinkProtoV2,
			MsgID:        reqID,
			Payload:      reqBytes,
		})
		if err != nil {
			return changedAny, err
		}
		var resp historySyncRespWire
		if err := json.Unmarshal(respOp.Payload, &resp); err != nil {
			return changedAny, err
		}
		if resp.Error != "" {
			return changedAny, errors.New(resp.Error)
		}
		if resp.Role == HistoryRoleRegistry {
			s.mu.Lock()
			s.peerKnownRegistry[peerNum] = true
			s.mu.Unlock()
		}
		if resp.NotModified {
			s.mu.Lock()
			s.lastSyncedAt = now
			s.mu.Unlock()
			return false, nil
		}
		runs := resp.Runs
		if resp.Spill != nil {
			body, _, err := ps.reassembleSpilledPayload(ctx, peerNum, "run_history", nil, resp.Spill)
			if err != nil {
				return changedAny, err
			}
			if err := json.Unmarshal(body, &runs); err != nil {
				return changedAny, err
			}
		}
		source := "peer"
		if resp.Role == HistoryRoleRegistry {
			source = "registry"
		}
		for _, rec := range runs {
			if rec.OriginPeer == "" {
				rec.OriginPeer = peerNum
			}
			if selfNum != "" && rec.OriginPeer == selfNum {
				continue
			}
			if s.local != nil && s.local.IsLocal(rec.SwarmID) {
				continue
			}
			if err := s.verifyInboundRun(ps, meta, rec); err != nil {
				log.Printf("[comlinkbridge/history] rejected synced run %q from %.16s: %v", rec.SwarmID, peerNum, err)
				continue
			}
			if rec.OriginHost == "" && rec.OriginPeer == peerNum {
				rec.OriginHost = ps.peerHistoryHostLabel(peerNum)
			}
			rec.SyncedAt = now
			rec.HistorySource = source
			if changed, err := s.store.UpsertRun(rec); err == nil && changed {
				changedAny = true
			}
		}
		finalDigest = resp.Digest
		if !resp.HasMore || len(runs) == 0 {
			break
		}
		offset += len(runs)
		knownDigest = ""
	}
	s.mu.Lock()
	if finalDigest != "" {
		s.peerDigests[peerNum] = finalDigest
	}
	s.lastSyncedAt = now
	s.lastErr = ""
	s.mu.Unlock()
	return changedAny, nil
}

func (s *RunHistoryService) fetchSnapshotFromPeer(ctx context.Context, ps *PeerSessions, peerNum, swarmID string, minSeq uint64, knownSHA string, wantFresh, noProxy bool) (*HistorySnapshotRecord, bool, error) {
	reqID := "hist-snap-" + generateRandomHex(12)
	reqBytes, err := json.Marshal(historySnapshotReqWire{
		RequestID:   reqID,
		SwarmID:     swarmID,
		MinBoardSeq: minSeq,
		KnownSHA256: knownSHA,
		WantFresh:   wantFresh,
		NoProxy:     noProxy,
	})
	if err != nil {
		return nil, false, err
	}
	respOp, err := ps.callHistoryRPC(ctx, peerNum, reqID, OpHistorySnapshotResp, remoteOpMessage{
		NectereOp:    OpHistorySnapshotReq,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        reqID,
		SwarmID:      swarmID,
		Payload:      reqBytes,
	})
	if err != nil {
		return nil, false, err
	}
	var resp historySnapshotRespWire
	if err := json.Unmarshal(respOp.Payload, &resp); err != nil {
		return nil, false, err
	}
	if resp.Error != "" {
		return nil, false, errors.New(resp.Error)
	}
	if resp.NotModified {
		return nil, true, nil
	}
	if resp.NotFound {
		return nil, false, ErrHistoryNotFound
	}
	snap := resp.Snapshot
	if resp.Spill != nil {
		body, _, err := ps.reassembleSpilledPayload(ctx, peerNum, swarmID, nil, resp.Spill)
		if err != nil {
			return nil, false, err
		}
		var spilled HistorySnapshotRecord
		if err := json.Unmarshal(body, &spilled); err != nil {
			return nil, false, err
		}
		snap = &spilled
	}
	if snap == nil {
		return nil, false, ErrHistoryNotFound
	}
	if snap.OriginPeer == "" {
		snap.OriginPeer = peerNum
	}
	ps.mu.Lock()
	var senderPubID string
	if c := ps.circuits[peerNum]; c != nil {
		senderPubID = c.peerPubID
	}
	ps.mu.Unlock()
	if err := s.verifyInboundSnapshot(ps, InboundMessageContext{PeerNumber: peerNum, PeerPubID: senderPubID}, *snap, swarmID); err != nil {
		return nil, false, err
	}
	if snap.OriginHost == "" && snap.OriginPeer == peerNum {
		snap.OriginHost = ps.peerHistoryHostLabel(peerNum)
	}
	return snap, false, nil
}

// RefreshIndex lazily pulls compact summary updates (never full snapshots) from
// the registry (when online) or online history peers.
func (s *RunHistoryService) RefreshIndex(ctx context.Context, force bool) HistorySyncStatus {
	if s == nil || !s.cfg.Enabled {
		return s.Status()
	}
	now := time.Now()
	s.mu.Lock()
	if s.closed || s.syncing || (!force && !s.lastRefreshTryAt.IsZero() && now.Sub(s.lastRefreshTryAt) < s.refreshMinGap) {
		s.mu.Unlock()
		return s.Status()
	}
	ps := s.ps
	if ps == nil {
		s.mu.Unlock()
		return s.Status()
	}
	s.syncing = true
	s.lastRefreshTryAt = now
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		s.syncing = false
		s.mu.Unlock()
	}()

	registries, all := s.classifyOnlinePeers(ps)
	targets := registries
	if len(targets) == 0 || s.cfg.Role == HistoryRoleRegistry {
		targets = all
	}
	if len(targets) == 0 {
		return s.Status()
	}
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	}
	var changedAny atomic.Bool
	var errMu sync.Mutex
	var lastErr string
	var wg sync.WaitGroup
	for _, peer := range targets {
		wg.Add(1)
		go func(pn string) {
			defer wg.Done()
			changed, err := s.syncFromPeer(ctx, ps, pn)
			if err != nil {
				errMu.Lock()
				lastErr = SanitizeStatusError(err)
				errMu.Unlock()
				return
			}
			if changed {
				changedAny.Store(true)
			}
		}(peer.PeerNumber)
	}
	wg.Wait()
	if lastErr != "" {
		s.mu.Lock()
		s.lastErr = lastErr
		s.mu.Unlock()
	}
	if changedAny.Load() {
		s.emitChange("_history")
	}
	return s.Status()
}

// GetSnapshot returns the UI-projected detail snapshot for a remote swarm,
// fetching lazily via Comlink when missing or stale and caching locally.
// Concurrent requests for the same swarmID are coalesced via singleflight.
func (s *RunHistoryService) GetSnapshot(ctx context.Context, swarmID string, wantFresh bool) (HistorySnapshotRecord, error) {
	if s == nil || s.store == nil || strings.TrimSpace(swarmID) == "" {
		return HistorySnapshotRecord{}, ErrHistoryNotFound
	}
	sid := strings.TrimSpace(swarmID)
	run, hasRun, _ := s.store.GetRun(sid)
	cached, hasCached, _ := s.store.GetSnapshot(sid)
	if hasCached && !wantFresh {
		if run.Status != swarm.SwarmStatusActive && (!hasRun || run.BoardSeq <= cached.BoardSeq) {
			cached.Source = "cached"
			return cached, nil
		}
		if run.Status == swarm.SwarmStatusActive && time.Since(cached.SyncedAt) < s.activeCacheTTL && run.BoardSeq <= cached.BoardSeq {
			return cached, nil
		}
	}

	s.mu.Lock()
	if fl, ok := s.flights[sid]; ok {
		s.mu.Unlock()
		select {
		case <-fl.done:
			return fl.snap, fl.err
		case <-ctx.Done():
			return HistorySnapshotRecord{}, ctx.Err()
		}
	}
	fl := &historySnapFlight{done: make(chan struct{})}
	s.flights[sid] = fl
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.flights, sid)
		s.mu.Unlock()
		close(fl.done)
	}()

	fl.snap, fl.err = s.fetchSnapshotUncached(ctx, sid, run, hasRun, cached, hasCached, wantFresh)
	return fl.snap, fl.err
}

func (s *RunHistoryService) fetchSnapshotUncached(ctx context.Context, sid string, run HistoryRunRecord, hasRun bool, cached HistorySnapshotRecord, hasCached, wantFresh bool) (HistorySnapshotRecord, error) {
	ps := s.currentPS()
	if ps != nil && s.cfg.Enabled {
		registries, all := s.classifyOnlinePeers(ps)
		onlineSet := make(map[string]historyPeerInfo, len(all))
		for _, p := range all {
			onlineSet[p.PeerNumber] = p
		}
		seen := make(map[string]struct{})
		var candidates []historyPeerInfo
		add := func(p historyPeerInfo) {
			if p.PeerNumber == "" {
				return
			}
			if _, ok := seen[p.PeerNumber]; ok {
				return
			}
			seen[p.PeerNumber] = struct{}{}
			candidates = append(candidates, p)
		}
		if hasRun && run.OriginPeer != "" {
			if p, ok := onlineSet[run.OriginPeer]; ok {
				add(p)
			}
		}
		for _, r := range registries {
			add(r)
		}
		if len(candidates) == 0 && !hasRun {
			for _, p := range all {
				add(p)
			}
		}
		knownSHA := ""
		if hasCached {
			knownSHA = cached.SHA256
		}
		minSeq := uint64(0)
		isActive := false
		if hasRun {
			minSeq = run.BoardSeq
			isActive = run.Status == swarm.SwarmStatusActive
		}
		for _, cand := range candidates {
			fetched, notMod, err := s.fetchSnapshotFromPeer(ctx, ps, cand.PeerNumber, sid, minSeq, knownSHA, wantFresh || isActive, false)
			if err == nil && notMod && hasCached {
				s.store.TouchSnapshotSynced(sid, time.Now().UTC())
				cached.SyncedAt = time.Now().UTC()
				if cand.IsRegistry {
					cached.Source = "registry"
				} else {
					cached.Source = "peer"
				}
				return cached, nil
			}
			if err == nil && fetched != nil {
				fetched.SyncedAt = time.Now().UTC()
				if cand.IsRegistry && cand.PeerNumber != fetched.OriginPeer {
					fetched.Source = "registry"
				} else {
					fetched.Source = "peer"
				}
				_, _ = s.store.UpsertSnapshot(*fetched)
				return *fetched, nil
			}
		}
	}
	if hasCached {
		cached.Source = "cached"
		return cached, nil
	}
	if hasRun {
		host := strings.TrimSpace(run.OriginHost)
		if host == "" {
			host = "remote machine"
		}
		return HistorySnapshotRecord{}, fmt.Errorf("%w: run lives on %s, which is currently offline and not cached locally", ErrHistorySnapshotUnavailable, host)
	}
	return HistorySnapshotRecord{}, ErrHistoryNotFound
}

// GetCachedSnapshot returns a snapshot solely from local SQLite without hitting Comlink.
func (s *RunHistoryService) GetCachedSnapshot(swarmID string) (HistorySnapshotRecord, bool) {
	if s == nil || s.store == nil {
		return HistorySnapshotRecord{}, false
	}
	snap, ok, err := s.store.GetSnapshot(swarmID)
	return snap, ok && err == nil
}

// ListSummaries returns all stored remote run summaries (excluding any currently local runs).
func (s *RunHistoryService) ListSummaries() []HistoryRunRecord {
	if s == nil || s.store == nil {
		return nil
	}
	var selfNum string
	if ps := s.currentPS(); ps != nil {
		_, selfNum, _ = ps.daemonHistoryIdentity()
	}
	runs, _, err := s.store.ListRuns(selfNum, defaultHistorySyncMaxRuns, 0)
	if err != nil {
		return nil
	}
	if s.local == nil {
		return runs
	}
	out := runs[:0]
	for _, r := range runs {
		if s.local.IsLocal(r.SwarmID) {
			continue
		}
		out = append(out, r)
	}
	return out
}

// HasRun reports whether swarmID exists in the shared run history store.
func (s *RunHistoryService) HasRun(swarmID string) (HistoryRunRecord, bool) {
	if s == nil || s.store == nil {
		return HistoryRunRecord{}, false
	}
	rec, ok, err := s.store.GetRun(swarmID)
	return rec, ok && err == nil
}

// Status returns a snapshot of history sync connectivity and counts for UI chrome.
func (s *RunHistoryService) Status() HistorySyncStatus {
	if s == nil {
		return HistorySyncStatus{}
	}
	s.mu.Lock()
	st := HistorySyncStatus{
		Configured: s.cfg.Enabled,
		Role:       s.cfg.Role,
		Syncing:    s.syncing,
		SyncedAt:   s.lastSyncedAt,
		LastError:  s.lastErr,
	}
	ps := s.ps
	s.mu.Unlock()
	if s.store != nil {
		st.RemoteCount = s.store.Count()
	}
	if ps != nil && s.cfg.Enabled {
		regs, all := s.classifyOnlinePeers(ps)
		st.OnlinePeers = len(all)
		if len(regs) > 0 {
			st.RegistryOnline = true
			st.RegistryHost = regs[0].HostLabel
		}
	}
	return st
}
