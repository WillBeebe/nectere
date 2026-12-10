package swarm

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

var (
	// ErrV3AuthorityClusterNotFound is returned when a cluster_id is not registered in V3AuthorityLogManager.
	ErrV3AuthorityClusterNotFound = errors.New("v3 authority cluster not found")
	// ErrV3AuthorityClusterExists is returned when initializing a duplicate cluster_id.
	ErrV3AuthorityClusterExists = errors.New("v3 authority cluster already exists")
)

// V3AuthorityClusterConfig configures a Raft (QuorumMajority) or HotStuff BFT (QuorumBFT)
// AuthorityCluster + ReplicatedAuthorityLog managed by V3AuthorityLogManager.
type V3AuthorityClusterConfig struct {
	ClusterID   string         `json:"cluster_id"`
	Mode        nex.QuorumMode `json:"mode"` // majority (Raft) | bft (HotStuff BFT)
	Authorities []nex.Public   `json:"authorities"`
	// Dir enables 0700 AES-256-GCM persistent encrypted ReplicatedAuthorityLog storage when non-empty.
	Dir string `json:"dir,omitempty"`
	// EncryptionKey must be 32 bytes when Dir is non-empty.
	EncryptionKey []byte `json:"-"`
}

// V3AuthorityClusterStatus reports a detached snapshot of an AuthorityCluster + ReplicatedAuthorityLog.
type V3AuthorityClusterStatus struct {
	ClusterID       string                     `json:"cluster_id"`
	Mode            nex.QuorumMode             `json:"mode"`
	Persistent      bool                       `json:"persistent"`
	QuorumSize      int                        `json:"quorum_size"`
	MaxFaults       int                        `json:"max_faults"`
	AuthorityCount  int                        `json:"authority_count"`
	Authorities     nex.AuthoritySet           `json:"authorities"`
	View            uint64                     `json:"view"`
	Height          uint64                     `json:"height"`
	HeadHash        string                     `json:"head_hash"`
	StateRoot       string                     `json:"state_root"`
	Leader          nex.AuthorityMember        `json:"leader"`
	CheckpointCount int                        `json:"checkpoint_count"`
	EquivocationCnt int                        `json:"equivocation_count"`
	Checkpoints     []nex.CertifiedCheckpoint  `json:"checkpoints,omitempty"`
	Commits         []nex.EpochCommit          `json:"commits,omitempty"`
	Equivocations   []nex.EquivocationEvidence `json:"equivocations,omitempty"`
}

type v3AuthorityClusterEntry struct {
	mu           sync.Mutex
	cfg          nex.AuthorityClusterConfig
	dir          string
	persistent   bool
	cluster      *nex.AuthorityCluster
	log          *nex.ReplicatedAuthorityLog
	detector     *nex.EquivocationDetector
	equivByHash  map[string]nex.EquivocationEvidence
	equivOrder   []string
	lastAnchorTS time.Time
}

// V3AuthorityLogManager orchestrates Nexum v3 Raft (QuorumMajority) and
// HotStuff BFT (QuorumBFT) AuthorityClusters, persistent or in-memory
// ReplicatedAuthorityLogs, EpochCommit QC anchoring (StreamingWorkReport,
// ProtocolV3Transcript, TwoPhaseThresholdAccord), EquivocationDetector slashing
// capture, and pure offline verification.
type V3AuthorityLogManager struct {
	mu       sync.RWMutex
	clusters map[string]*v3AuthorityClusterEntry
}

// NewV3AuthorityLogManager constructs an empty concurrency-safe V3AuthorityLogManager.
func NewV3AuthorityLogManager() *V3AuthorityLogManager {
	return &V3AuthorityLogManager{
		clusters: make(map[string]*v3AuthorityClusterEntry),
	}
}

var managerV3AuthorityLogs sync.Map // *Manager -> *V3AuthorityLogManager

// V3AuthorityLogs returns the V3AuthorityLogManager bound to m (lazy-initialized).
func (m *Manager) V3AuthorityLogs() *V3AuthorityLogManager {
	if m == nil {
		return nil
	}
	if v, ok := managerV3AuthorityLogs.Load(m); ok {
		return v.(*V3AuthorityLogManager)
	}
	fresh := NewV3AuthorityLogManager()
	actual, _ := managerV3AuthorityLogs.LoadOrStore(m, fresh)
	return actual.(*V3AuthorityLogManager)
}

func validateV3AuthorityMode(mode nex.QuorumMode) error {
	switch mode {
	case nex.QuorumMajority, nex.QuorumBFT:
		return nil
	default:
		return fmt.Errorf("%w: %q (want %q or %q)", nex.ErrInvalidQuorumMode, mode, nex.QuorumMajority, nex.QuorumBFT)
	}
}

func buildV3AuthorityClusterEntry(cfg V3AuthorityClusterConfig) (*v3AuthorityClusterEntry, error) {
	cid := strings.TrimSpace(cfg.ClusterID)
	if cid == "" {
		return nil, nex.ErrInvalidClusterID
	}
	if err := validateV3AuthorityMode(cfg.Mode); err != nil {
		return nil, err
	}
	set, err := nex.NewAuthoritySetFromPublics(cfg.Authorities)
	if err != nil {
		return nil, err
	}
	clusterCfg := nex.AuthorityClusterConfig{
		ClusterID:   cid,
		Mode:        cfg.Mode,
		Authorities: set,
	}

	var (
		authLog    *nex.ReplicatedAuthorityLog
		cluster    *nex.AuthorityCluster
		persistent bool
	)
	dir := strings.TrimSpace(cfg.Dir)
	if dir != "" {
		if len(cfg.EncryptionKey) != 32 {
			return nil, errors.New("persistent ReplicatedAuthorityLog requires 32-byte encryption key")
		}
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("mkdir authority log dir: %w", err)
		}
		authLog, err = nex.OpenReplicatedAuthorityLog(dir, cfg.EncryptionKey, clusterCfg)
		if err != nil {
			return nil, err
		}
		cluster = authLog.Cluster()
		persistent = true
	} else {
		cluster, err = nex.NewAuthorityCluster(clusterCfg)
		if err != nil {
			return nil, err
		}
		authLog, err = nex.NewReplicatedAuthorityLog(cluster)
		if err != nil {
			return nil, err
		}
	}

	detector, err := nex.NewEquivocationDetector(set)
	if err != nil {
		return nil, err
	}
	return &v3AuthorityClusterEntry{
		cfg:         clusterCfg,
		dir:         dir,
		persistent:  persistent,
		cluster:     cluster,
		log:         authLog,
		detector:    detector,
		equivByHash: make(map[string]nex.EquivocationEvidence),
	}, nil
}

// InitCluster creates (or opens if persistent on disk) a Raft/HotStuff BFT
// AuthorityCluster + ReplicatedAuthorityLog and registers it under cfg.ClusterID.
// Returns ErrV3AuthorityClusterExists if clusterID is already registered in memory.
func (m *V3AuthorityLogManager) InitCluster(cfg V3AuthorityClusterConfig) (*V3AuthorityClusterStatus, error) {
	if m == nil {
		return nil, errors.New("nil V3AuthorityLogManager")
	}
	entry, err := buildV3AuthorityClusterEntry(cfg)
	if err != nil {
		return nil, err
	}

	m.mu.Lock()
	if _, dup := m.clusters[entry.cfg.ClusterID]; dup {
		m.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrV3AuthorityClusterExists, entry.cfg.ClusterID)
	}
	m.clusters[entry.cfg.ClusterID] = entry
	m.mu.Unlock()

	return entry.statusLocked(true), nil
}

// OpenOrReopenCluster opens a persistent ReplicatedAuthorityLog (verifying any existing
// EpochCommit chain and cumulative state roots on disk via nex.OpenReplicatedAuthorityLog)
// and replaces any prior in-memory handle for cfg.ClusterID.
func (m *V3AuthorityLogManager) OpenOrReopenCluster(cfg V3AuthorityClusterConfig) (*V3AuthorityClusterStatus, error) {
	if m == nil {
		return nil, errors.New("nil V3AuthorityLogManager")
	}
	if strings.TrimSpace(cfg.Dir) == "" {
		return nil, errors.New("OpenOrReopenCluster requires non-empty Dir")
	}
	entry, err := buildV3AuthorityClusterEntry(cfg)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.clusters[entry.cfg.ClusterID] = entry
	m.mu.Unlock()
	return entry.statusLocked(true), nil
}

// InitSwarmAuthorityCluster initializes or reopens a swarm-scoped persistent
// AuthorityCluster under <swarmDir>/authority_log/<clusterID> using the specified
// swarm member names' vaulted Ed25519 keys.
func (m *Manager) InitSwarmAuthorityCluster(swarmID, clusterID string, mode nex.QuorumMode, authorityMembers []string) (*V3AuthorityClusterStatus, error) {
	if m == nil {
		return nil, errors.New("nil Manager")
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.ensureVaultAndArtifacts(ls); err != nil {
		return nil, err
	}
	pubs, err := CollectSwarmAuthorityPublics(m, swarmID, authorityMembers)
	if err != nil {
		return nil, err
	}
	cid := sanitizeName(clusterID)
	if cid == "" {
		cid = sanitizeName(swarmID + "-authority")
	}
	ls.mu.RLock()
	swarmDir := ls.dir
	ls.mu.RUnlock()
	if swarmDir == "" {
		return nil, fmt.Errorf("swarm %q has no directory for persistent authority log", swarmID)
	}
	return m.V3AuthorityLogs().OpenOrReopenCluster(V3AuthorityClusterConfig{
		ClusterID:     cid,
		Mode:          mode,
		Authorities:   pubs,
		Dir:           filepath.Join(swarmDir, "authority_log", cid),
		EncryptionKey: m.vaultKey,
	})
}

// CollectSwarmAuthorityPublics resolves active swarm members' nex.Public identities
// for use in an AuthorityCluster.
func CollectSwarmAuthorityPublics(m *Manager, swarmID string, memberNames []string) ([]nex.Public, error) {
	if m == nil {
		return nil, errors.New("nil Manager")
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.ensureVaultAndArtifacts(ls); err != nil {
		return nil, err
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()

	if len(memberNames) == 0 {
		return nil, errors.New("authority member list must be non-empty")
	}
	seen := make(map[string]bool, len(memberNames))
	pubs := make([]nex.Public, 0, len(memberNames))
	for _, raw := range memberNames {
		name := normalizeMemberName(raw)
		if name == "" || seen[name] {
			return nil, fmt.Errorf("invalid or duplicate authority member %q", raw)
		}
		seen[name] = true
		mem := ls.state.Members[name]
		if mem == nil || mem.State == MemberStateKilled {
			return nil, fmt.Errorf("authority member @%s is not active", name)
		}
		pub, ok, err := ls.memberVaultLocked(name).PublicKey(name)
		if err != nil || !ok {
			return nil, fmt.Errorf("authority member @%s identity missing", name)
		}
		pubs = append(pubs, pub)
	}
	return pubs, nil
}

func (m *V3AuthorityLogManager) getEntry(clusterID string) (*v3AuthorityClusterEntry, error) {
	if m == nil {
		return nil, errors.New("nil V3AuthorityLogManager")
	}
	cid := strings.TrimSpace(clusterID)
	if cid == "" {
		return nil, nex.ErrInvalidClusterID
	}
	m.mu.RLock()
	e, ok := m.clusters[cid]
	m.mu.RUnlock()
	if !ok || e == nil {
		return nil, fmt.Errorf("%w: %s", ErrV3AuthorityClusterNotFound, cid)
	}
	return e, nil
}

func (e *v3AuthorityClusterEntry) resolveTimestampLocked(ts time.Time) time.Time {
	t := ts.UTC()
	if ts.IsZero() {
		t = time.Now().UTC()
	}
	if !e.lastAnchorTS.IsZero() && t.Before(e.lastAnchorTS) {
		t = e.lastAnchorTS
	}
	e.lastAnchorTS = t
	return t
}

func (e *v3AuthorityClusterEntry) recordEquivocationLocked(ev *nex.EquivocationEvidence) {
	if ev == nil || ev.ProofHash == "" {
		return
	}
	if _, dup := e.equivByHash[ev.ProofHash]; dup {
		return
	}
	e.equivByHash[ev.ProofHash] = ev.Clone()
	e.equivOrder = append(e.equivOrder, ev.ProofHash)
}

func (e *v3AuthorityClusterEntry) equivocationsLocked() []nex.EquivocationEvidence {
	seen := make(map[string]bool, len(e.equivOrder))
	var out []nex.EquivocationEvidence
	for _, h := range e.equivOrder {
		if ev, ok := e.equivByHash[h]; ok && !seen[h] {
			seen[h] = true
			out = append(out, ev.Clone())
		}
	}
	for _, ev := range e.cluster.Equivocations() {
		if !seen[ev.ProofHash] {
			seen[ev.ProofHash] = true
			out = append(out, ev.Clone())
		}
	}
	return out
}

func (e *v3AuthorityClusterEntry) statusLocked(includeHistory bool) *V3AuthorityClusterStatus {
	cps := e.log.Checkpoints()
	var commits []nex.EpochCommit
	if includeHistory {
		commits = e.cluster.Commits()
	}
	eqs := e.equivocationsLocked()
	st := &V3AuthorityClusterStatus{
		ClusterID:       e.cluster.ClusterID(),
		Mode:            e.cluster.Mode(),
		Persistent:      e.persistent,
		QuorumSize:      e.cluster.QuorumSize(),
		MaxFaults:       e.cluster.MaxFaults(),
		AuthorityCount:  len(e.cfg.Authorities.Members),
		Authorities:     e.cluster.Authorities().Clone(),
		View:            e.cluster.View(),
		Height:          e.cluster.Height(),
		HeadHash:        e.cluster.HeadHash(),
		StateRoot:       e.log.StateRoot(),
		Leader:          e.cluster.Leader(),
		CheckpointCount: len(cps),
		EquivocationCnt: len(eqs),
		Equivocations:   eqs,
	}
	if includeHistory {
		st.Checkpoints = cps
		st.Commits = commits
	}
	return st
}

// Status returns a detached status snapshot for clusterID.
func (m *V3AuthorityLogManager) Status(clusterID string, includeHistory bool) (*V3AuthorityClusterStatus, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.statusLocked(includeHistory), nil
}

// AuthoritySet returns a cloned AuthoritySet for clusterID.
func (m *V3AuthorityLogManager) AuthoritySet(clusterID string) (nex.AuthoritySet, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nex.AuthoritySet{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cluster.Authorities().Clone(), nil
}

// NewAuthoritySigner initializes a per-authority SafeNode-locked signer bound to clusterID.
func (m *V3AuthorityLogManager) NewAuthoritySigner(clusterID string, id nex.Identity) (*nex.AuthoritySigner, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	cfg := e.cfg
	e.mu.Unlock()
	return nex.NewAuthoritySignerFromIdentity(cfg, id)
}

// AnchorStreamingWorkReport strictly verifies report against workerPub and anchors
// its SealedRootDigest into clusterID's ReplicatedAuthorityLog under an EpochCommit QC.
func (m *V3AuthorityLogManager) AnchorStreamingWorkReport(
	clusterID string,
	workerPub nex.Public,
	report *nex.StreamingWorkReport,
	signers map[string]ed25519.PrivateKey,
	ts time.Time,
) (nex.CertifiedCheckpoint, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nex.CertifiedCheckpoint{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	effTS := e.resolveTimestampLocked(ts)
	return nex.AnchorStreamingWorkReport(e.log, workerPub, report, signers, effTS)
}

// AnchorProtocolV3Transcript verifies exec against spec (including CausalSoD replay
// when spec.SoDValidator is attached) and anchors its canonical digest into clusterID's
// ReplicatedAuthorityLog under an EpochCommit QC.
func (m *V3AuthorityLogManager) AnchorProtocolV3Transcript(
	clusterID string,
	spec nex.ProtocolSpecV3,
	exec nex.ProtocolV3Transcript,
	signers map[string]ed25519.PrivateKey,
	ts time.Time,
) (nex.CertifiedCheckpoint, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nex.CertifiedCheckpoint{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	effTS := e.resolveTimestampLocked(ts)
	return nex.AnchorProtocolV3Transcript(e.log, spec, exec, signers, effTS)
}

// AnchorTwoPhaseThresholdAccord offline-verifies bundle and anchors its threshold
// TallyDigest and FreezeOptionsCommitment into clusterID's ReplicatedAuthorityLog
// under an EpochCommit QC.
func (m *V3AuthorityLogManager) AnchorTwoPhaseThresholdAccord(
	clusterID string,
	bundle nex.TwoPhaseThresholdAccordBundle,
	signers map[string]ed25519.PrivateKey,
	ts time.Time,
) (nex.CertifiedCheckpoint, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nex.CertifiedCheckpoint{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	effTS := e.resolveTimestampLocked(ts)
	return nex.AnchorTwoPhaseThresholdAccord(e.log, bundle, signers, effTS)
}

// AnchorCheckpoint commits an arbitrary validated CheckpointPayload under an EpochCommit QC.
func (m *V3AuthorityLogManager) AnchorCheckpoint(
	clusterID string,
	payload nex.CheckpointPayload,
	signers map[string]ed25519.PrivateKey,
	ts time.Time,
) (nex.CertifiedCheckpoint, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nex.CertifiedCheckpoint{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	effTS := e.resolveTimestampLocked(ts)
	return e.log.CommitCheckpoint(payload, signers, effTS)
}

// ApplyCertifiedCheckpoint verifies and applies an externally produced CertifiedCheckpoint
// onto follower clusterID, updating cumulative state roots and durable storage.
func (m *V3AuthorityLogManager) ApplyCertifiedCheckpoint(clusterID string, cp nex.CertifiedCheckpoint) error {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.log.ApplyCertifiedCheckpoint(cp)
}

// NextProposal constructs an unsigned ConsensusProposal template for clusterID's current leader.
func (m *V3AuthorityLogManager) NextProposal(clusterID, stateRoot, payloadHash string, ts time.Time) (nex.ConsensusProposal, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nex.ConsensusProposal{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	effTS := e.resolveTimestampLocked(ts)
	return e.cluster.NextProposal(stateRoot, payloadHash, effTS)
}

// NextLockedProposal constructs an unsigned ConsensusProposal re-proposing the cluster's LockedQC.
func (m *V3AuthorityLogManager) NextLockedProposal(clusterID string) (nex.ConsensusProposal, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nex.ConsensusProposal{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cluster.NextLockedProposal()
}

// SubmitProposal runs prop through EquivocationDetector and AuthorityCluster.SubmitProposal,
// capturing any verified slashing EquivocationEvidence if an authority equivocates.
func (m *V3AuthorityLogManager) SubmitProposal(clusterID string, prop nex.ConsensusProposal) error {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	if ev, obsErr := e.detector.ObserveProposal(prop); obsErr == nil && ev != nil {
		e.recordEquivocationLocked(ev)
	}
	err = e.cluster.SubmitProposal(prop)
	if err != nil {
		var eqErr *nex.EquivocationError
		if errors.As(err, &eqErr) {
			e.recordEquivocationLocked(&eqErr.Evidence)
		}
	}
	return err
}

// PendingPrepareQC returns the active PhasePrepare QuorumCertificate if one is pending on clusterID.
func (m *V3AuthorityLogManager) PendingPrepareQC(clusterID string) (nex.QuorumCertificate, bool, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nex.QuorumCertificate{}, false, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	qc, ok := e.cluster.PendingPrepareQC()
	return qc, ok, nil
}

// SubmitPrepareQC installs a verified PhasePrepare QuorumCertificate on clusterID.
func (m *V3AuthorityLogManager) SubmitPrepareQC(clusterID string, qc nex.QuorumCertificate) error {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cluster.SubmitPrepareQC(qc)
}

// CommitWithSigners commits a raw EpochCommit directly against clusterID's consensus engine.
func (m *V3AuthorityLogManager) CommitWithSigners(
	clusterID string,
	signers map[string]ed25519.PrivateKey,
	stateRoot, payloadHash string,
	ts time.Time,
) (nex.EpochCommit, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nex.EpochCommit{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	effTS := e.resolveTimestampLocked(ts)
	return e.cluster.CommitWithSigners(signers, stateRoot, payloadHash, effTS)
}

// SubmitVote observes vote in EquivocationDetector and submits it to AuthorityCluster.SubmitVote,
// capturing any verified slashing EquivocationEvidence on same-view or cross-view violations.
func (m *V3AuthorityLogManager) SubmitVote(clusterID string, vote nex.ConsensusVote) (*nex.EpochCommit, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	if ev, obsErr := e.detector.ObserveVote(vote); obsErr == nil && ev != nil {
		e.recordEquivocationLocked(ev)
	}
	commit, err := e.cluster.SubmitVote(vote)
	if err != nil {
		var eqErr *nex.EquivocationError
		if errors.As(err, &eqErr) {
			e.recordEquivocationLocked(&eqErr.Evidence)
		}
	}
	return commit, err
}

// ObserveProposal inspects prop via the cluster's EquivocationDetector and records any slashing proof.
func (m *V3AuthorityLogManager) ObserveProposal(clusterID string, prop nex.ConsensusProposal) (*nex.EquivocationEvidence, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	ev, err := e.detector.ObserveProposal(prop)
	if err != nil {
		return nil, err
	}
	if ev != nil {
		e.recordEquivocationLocked(ev)
		cp := ev.Clone()
		return &cp, nil
	}
	return nil, nil
}

// ObserveVote inspects vote via the cluster's EquivocationDetector and records any slashing proof.
func (m *V3AuthorityLogManager) ObserveVote(clusterID string, vote nex.ConsensusVote) (*nex.EquivocationEvidence, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	ev, err := e.detector.ObserveVote(vote)
	if err != nil {
		return nil, err
	}
	if ev != nil {
		e.recordEquivocationLocked(ev)
		cp := ev.Clone()
		return &cp, nil
	}
	return nil, nil
}

// DetectConflictingCommits extracts and records offline-verifiable cross-view lock
// violation proofs between two conflicting EpochCommits at the same height.
func (m *V3AuthorityLogManager) DetectConflictingCommits(clusterID string, a, b nex.EpochCommit) ([]nex.EquivocationEvidence, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	evs, err := nex.DetectConflictingCommits(e.cluster.Authorities(), a, b)
	if err != nil {
		return nil, err
	}
	for i := range evs {
		e.recordEquivocationLocked(&evs[i])
	}
	return evs, nil
}

// AdvanceView advances clusterID's view number and rotates the leader.
func (m *V3AuthorityLogManager) AdvanceView(clusterID string, newView uint64) (nex.AuthorityMember, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nex.AuthorityMember{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cluster.AdvanceView(newView)
}

// AdvanceViewWithQuorum advances clusterID's view using quorum-signed ViewChangeVotes
// (propagating LockedQC safety locks across leader failover).
func (m *V3AuthorityLogManager) AdvanceViewWithQuorum(clusterID string, newView uint64, votes []nex.ViewChangeVote) (nex.AuthorityMember, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nex.AuthorityMember{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cluster.AdvanceViewWithQuorum(newView, votes)
}

// Checkpoints returns a cloned slice of all CertifiedCheckpoints anchored in clusterID.
func (m *V3AuthorityLogManager) Checkpoints(clusterID string) ([]nex.CertifiedCheckpoint, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.log.Checkpoints(), nil
}

// Commits returns a cloned slice of all EpochCommits certified by clusterID.
func (m *V3AuthorityLogManager) Commits(clusterID string) ([]nex.EpochCommit, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cluster.Commits(), nil
}

// Equivocations returns all EquivocationEvidence slashing proofs observed on clusterID.
func (m *V3AuthorityLogManager) Equivocations(clusterID string) ([]nex.EquivocationEvidence, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.equivocationsLocked(), nil
}

// ObjectHead returns the latest anchored head for (domain, rawOrHashedObjectID) in clusterID.
func (m *V3AuthorityLogManager) ObjectHead(clusterID string, domain nex.CheckpointDomain, objectID string) (string, bool, error) {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return "", false, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	head, ok := e.log.ObjectHead(domain, nex.AnchorObjectID(domain, objectID))
	return head, ok, nil
}

// VerifyCluster performs complete pure-offline verification of clusterID's EpochCommit
// chain (nex.VerifyEpochChain), cumulative state roots (nex.VerifyReplicatedCheckpoints),
// and internal log integrity (log.Verify).
func (m *V3AuthorityLogManager) VerifyCluster(clusterID string) error {
	e, err := m.getEntry(clusterID)
	if err != nil {
		return err
	}
	e.mu.Lock()
	set := e.cluster.Authorities()
	checkpoints := e.log.Checkpoints()
	commits := e.cluster.Commits()
	logRef := e.log
	e.mu.Unlock()

	if err := logRef.Verify(); err != nil {
		return err
	}
	if len(commits) > 0 {
		if err := nex.VerifyEpochChain(set, commits); err != nil {
			return err
		}
	}
	if len(checkpoints) > 0 {
		if err := nex.VerifyReplicatedCheckpoints(set, checkpoints); err != nil {
			return err
		}
	}
	return nil
}

// VerifyEpochChain performs pure offline verification of commits against set.
func VerifyEpochChain(set nex.AuthoritySet, commits []nex.EpochCommit) error {
	return nex.VerifyEpochChain(set, commits)
}

// VerifyAnchoredStreamingWorkReport performs pure offline verification of report + cp against set.
func VerifyAnchoredStreamingWorkReport(set nex.AuthoritySet, workerPub nex.Public, report *nex.StreamingWorkReport, cp nex.CertifiedCheckpoint) error {
	return nex.VerifyAnchoredStreamingWorkReport(set, workerPub, report, cp)
}

// VerifyAnchoredProtocolV3Transcript performs pure offline verification of (spec, exec) + cp against set.
func VerifyAnchoredProtocolV3Transcript(set nex.AuthoritySet, spec nex.ProtocolSpecV3, exec nex.ProtocolV3Transcript, cp nex.CertifiedCheckpoint) error {
	return nex.VerifyAnchoredProtocolV3Transcript(set, spec, exec, cp)
}

// VerifyAnchoredTwoPhaseThresholdAccord performs pure offline verification of bundle + cp against set.
func VerifyAnchoredTwoPhaseThresholdAccord(set nex.AuthoritySet, bundle nex.TwoPhaseThresholdAccordBundle, cp nex.CertifiedCheckpoint) error {
	return nex.VerifyAnchoredTwoPhaseThresholdAccord(set, bundle, cp)
}

// VerifyClusterAnchoredStreamingWorkReport verifies a StreamingWorkReport + CertifiedCheckpoint
// against clusterID's AuthoritySet without requiring any private keys.
func (m *V3AuthorityLogManager) VerifyClusterAnchoredStreamingWorkReport(clusterID string, workerPub nex.Public, report *nex.StreamingWorkReport, cp nex.CertifiedCheckpoint) error {
	set, err := m.AuthoritySet(clusterID)
	if err != nil {
		return err
	}
	return nex.VerifyAnchoredStreamingWorkReport(set, workerPub, report, cp)
}

// VerifyClusterAnchoredProtocolV3Transcript verifies a ProtocolV3Transcript + CertifiedCheckpoint
// against clusterID's AuthoritySet without requiring any private keys.
func (m *V3AuthorityLogManager) VerifyClusterAnchoredProtocolV3Transcript(clusterID string, spec nex.ProtocolSpecV3, exec nex.ProtocolV3Transcript, cp nex.CertifiedCheckpoint) error {
	set, err := m.AuthoritySet(clusterID)
	if err != nil {
		return err
	}
	return nex.VerifyAnchoredProtocolV3Transcript(set, spec, exec, cp)
}

// VerifyClusterAnchoredTwoPhaseThresholdAccord verifies a TwoPhaseThresholdAccordBundle + CertifiedCheckpoint
// against clusterID's AuthoritySet without requiring any private keys.
func (m *V3AuthorityLogManager) VerifyClusterAnchoredTwoPhaseThresholdAccord(clusterID string, bundle nex.TwoPhaseThresholdAccordBundle, cp nex.CertifiedCheckpoint) error {
	set, err := m.AuthoritySet(clusterID)
	if err != nil {
		return err
	}
	return nex.VerifyAnchoredTwoPhaseThresholdAccord(set, bundle, cp)
}

// VerifyClusterEquivocation verifies an EquivocationEvidence slashing proof against clusterID's AuthoritySet.
func (m *V3AuthorityLogManager) VerifyClusterEquivocation(clusterID string, ev nex.EquivocationEvidence) error {
	set, err := m.AuthoritySet(clusterID)
	if err != nil {
		return err
	}
	return nex.VerifyEquivocation(set, ev)
}

// DeleteCluster removes an in-memory cluster registration (for test cleanup / rotation).
func (m *V3AuthorityLogManager) DeleteCluster(clusterID string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	delete(m.clusters, strings.TrimSpace(clusterID))
	m.mu.Unlock()
}
