package v3

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"os"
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

type V3AuthorityClusterConfig struct {
	ClusterID     string         `json:"cluster_id"`
	Mode          nex.QuorumMode `json:"mode"` // majority (Raft) | bft (HotStuff BFT)
	Authorities   []nex.Public   `json:"authorities"`
	Dir           string         `json:"dir,omitempty"` // 0700 AES-256-GCM encrypted dir when non-empty
	EncryptionKey []byte         `json:"-"`             // 32-byte key required when Dir is non-empty
}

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

type V3AuthorityLogManager struct {
	mu       sync.RWMutex
	clusters map[string]*v3AuthorityClusterEntry
}

func NewV3AuthorityLogManager() *V3AuthorityLogManager {
	return &V3AuthorityLogManager{clusters: make(map[string]*v3AuthorityClusterEntry)}
}

func buildV3AuthorityClusterEntry(cfg V3AuthorityClusterConfig) (*v3AuthorityClusterEntry, error) {
	cid := strings.TrimSpace(cfg.ClusterID)
	if cid == "" {
		return nil, nex.ErrInvalidClusterID
	}
	if cfg.Mode != nex.QuorumMajority && cfg.Mode != nex.QuorumBFT {
		return nil, fmt.Errorf("%w: %q (want %q or %q)", nex.ErrInvalidQuorumMode, cfg.Mode, nex.QuorumMajority, nex.QuorumBFT)
	}
	set, err := nex.NewAuthoritySetFromPublics(cfg.Authorities)
	if err != nil {
		return nil, err
	}
	clusterCfg := nex.AuthorityClusterConfig{ClusterID: cid, Mode: cfg.Mode, Authorities: set}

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
		if authLog, err = nex.OpenReplicatedAuthorityLog(dir, cfg.EncryptionKey, clusterCfg); err != nil {
			return nil, err
		}
		cluster = authLog.Cluster()
		persistent = true
	} else {
		if cluster, err = nex.NewAuthorityCluster(clusterCfg); err != nil {
			return nil, err
		}
		if authLog, err = nex.NewReplicatedAuthorityLog(cluster); err != nil {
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

func (m *V3AuthorityLogManager) registerCluster(cfg V3AuthorityClusterConfig, requireDir, disallowDup bool) (*V3AuthorityClusterStatus, error) {
	if m == nil {
		return nil, errors.New("nil V3AuthorityLogManager")
	}
	if requireDir && strings.TrimSpace(cfg.Dir) == "" {
		return nil, errors.New("OpenOrReopenCluster requires non-empty Dir")
	}
	entry, err := buildV3AuthorityClusterEntry(cfg)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	if disallowDup {
		if _, dup := m.clusters[entry.cfg.ClusterID]; dup {
			m.mu.Unlock()
			return nil, fmt.Errorf("%w: %s", ErrV3AuthorityClusterExists, entry.cfg.ClusterID)
		}
	}
	m.clusters[entry.cfg.ClusterID] = entry
	m.mu.Unlock()
	return entry.statusLocked(true), nil
}

func (m *V3AuthorityLogManager) InitCluster(cfg V3AuthorityClusterConfig) (*V3AuthorityClusterStatus, error) {
	return m.registerCluster(cfg, false, true)
}

func (m *V3AuthorityLogManager) OpenOrReopenCluster(cfg V3AuthorityClusterConfig) (*V3AuthorityClusterStatus, error) {
	return m.registerCluster(cfg, true, false)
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

func withCluster[T any](m *V3AuthorityLogManager, clusterID string, fn func(*v3AuthorityClusterEntry) (T, error)) (T, error) {
	var zero T
	e, err := m.getEntry(clusterID)
	if err != nil {
		return zero, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return fn(e)
}

func withClusterPair[A, B any](m *V3AuthorityLogManager, clusterID string, fn func(*v3AuthorityClusterEntry) (A, B, error)) (A, B, error) {
	var zeroA A
	var zeroB B
	e, err := m.getEntry(clusterID)
	if err != nil {
		return zeroA, zeroB, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return fn(e)
}

func withClusterAnchor(m *V3AuthorityLogManager, clusterID string, ts time.Time, fn func(*v3AuthorityClusterEntry, time.Time) (nex.CertifiedCheckpoint, error)) (nex.CertifiedCheckpoint, error) {
	return withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) (nex.CertifiedCheckpoint, error) {
		return fn(e, e.resolveTimestampLocked(ts))
	})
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
		st.Commits = e.cluster.Commits()
	}
	return st
}

func observeEquivocation[T any](e *v3AuthorityClusterEntry, obs func() (*nex.EquivocationEvidence, error), submit func() (T, error)) (T, error) {
	if ev, obsErr := obs(); obsErr == nil && ev != nil {
		e.recordEquivocationLocked(ev)
	}
	res, err := submit()
	if err != nil {
		var eqErr *nex.EquivocationError
		if errors.As(err, &eqErr) {
			e.recordEquivocationLocked(&eqErr.Evidence)
		}
	}
	return res, err
}

func (e *v3AuthorityClusterEntry) observeOnlyLocked(obs func() (*nex.EquivocationEvidence, error)) (*nex.EquivocationEvidence, error) {
	ev, err := obs()
	if err != nil || ev == nil {
		return nil, err
	}
	e.recordEquivocationLocked(ev)
	cp := ev.Clone()
	return &cp, nil
}

func (m *V3AuthorityLogManager) Status(clusterID string, includeHistory bool) (*V3AuthorityClusterStatus, error) {
	return withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) (*V3AuthorityClusterStatus, error) {
		return e.statusLocked(includeHistory), nil
	})
}

func (m *V3AuthorityLogManager) AuthoritySet(clusterID string) (nex.AuthoritySet, error) {
	return withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) (nex.AuthoritySet, error) {
		return e.cluster.Authorities().Clone(), nil
	})
}

func (m *V3AuthorityLogManager) NewAuthoritySigner(clusterID string, id nex.Identity) (*nex.AuthoritySigner, error) {
	cfg, err := withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) (nex.AuthorityClusterConfig, error) {
		return e.cfg, nil
	})
	if err != nil {
		return nil, err
	}
	return nex.NewAuthoritySignerFromIdentity(cfg, id)
}

func (m *V3AuthorityLogManager) AnchorStreamingWorkReport(clusterID string, workerPub nex.Public, report *nex.StreamingWorkReport, signers map[string]ed25519.PrivateKey, ts time.Time) (nex.CertifiedCheckpoint, error) {
	return withClusterAnchor(m, clusterID, ts, func(e *v3AuthorityClusterEntry, effTS time.Time) (nex.CertifiedCheckpoint, error) {
		return nex.AnchorStreamingWorkReport(e.log, workerPub, report, signers, effTS)
	})
}

func (m *V3AuthorityLogManager) AnchorProtocolV3Transcript(clusterID string, spec nex.ProtocolSpecV3, exec nex.ProtocolV3Transcript, signers map[string]ed25519.PrivateKey, ts time.Time) (nex.CertifiedCheckpoint, error) {
	return withClusterAnchor(m, clusterID, ts, func(e *v3AuthorityClusterEntry, effTS time.Time) (nex.CertifiedCheckpoint, error) {
		return nex.AnchorProtocolV3Transcript(e.log, spec, exec, signers, effTS)
	})
}

func (m *V3AuthorityLogManager) AnchorTwoPhaseThresholdAccord(clusterID string, bundle nex.TwoPhaseThresholdAccordBundle, signers map[string]ed25519.PrivateKey, ts time.Time) (nex.CertifiedCheckpoint, error) {
	return withClusterAnchor(m, clusterID, ts, func(e *v3AuthorityClusterEntry, effTS time.Time) (nex.CertifiedCheckpoint, error) {
		return nex.AnchorTwoPhaseThresholdAccord(e.log, bundle, signers, effTS)
	})
}

func (m *V3AuthorityLogManager) AnchorCheckpoint(clusterID string, payload nex.CheckpointPayload, signers map[string]ed25519.PrivateKey, ts time.Time) (nex.CertifiedCheckpoint, error) {
	return withClusterAnchor(m, clusterID, ts, func(e *v3AuthorityClusterEntry, effTS time.Time) (nex.CertifiedCheckpoint, error) {
		return e.log.CommitCheckpoint(payload, signers, effTS)
	})
}

func (m *V3AuthorityLogManager) ApplyCertifiedCheckpoint(clusterID string, cp nex.CertifiedCheckpoint) error {
	_, err := withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) (struct{}, error) {
		return struct{}{}, e.log.ApplyCertifiedCheckpoint(cp)
	})
	return err
}

func (m *V3AuthorityLogManager) NextProposal(clusterID, stateRoot, payloadHash string, ts time.Time) (nex.ConsensusProposal, error) {
	return withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) (nex.ConsensusProposal, error) {
		return e.cluster.NextProposal(stateRoot, payloadHash, e.resolveTimestampLocked(ts))
	})
}

func (m *V3AuthorityLogManager) NextLockedProposal(clusterID string) (nex.ConsensusProposal, error) {
	return withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) (nex.ConsensusProposal, error) {
		return e.cluster.NextLockedProposal()
	})
}

func (m *V3AuthorityLogManager) SubmitProposal(clusterID string, prop nex.ConsensusProposal) error {
	_, err := withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) (struct{}, error) {
		return observeEquivocation(e,
			func() (*nex.EquivocationEvidence, error) { return e.detector.ObserveProposal(prop) },
			func() (struct{}, error) { return struct{}{}, e.cluster.SubmitProposal(prop) },
		)
	})
	return err
}

func (m *V3AuthorityLogManager) PendingPrepareQC(clusterID string) (nex.QuorumCertificate, bool, error) {
	return withClusterPair(m, clusterID, func(e *v3AuthorityClusterEntry) (nex.QuorumCertificate, bool, error) {
		qc, ok := e.cluster.PendingPrepareQC()
		return qc, ok, nil
	})
}

func (m *V3AuthorityLogManager) SubmitPrepareQC(clusterID string, qc nex.QuorumCertificate) error {
	_, err := withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) (struct{}, error) {
		return struct{}{}, e.cluster.SubmitPrepareQC(qc)
	})
	return err
}

func (m *V3AuthorityLogManager) CommitWithSigners(clusterID string, signers map[string]ed25519.PrivateKey, stateRoot, payloadHash string, ts time.Time) (nex.EpochCommit, error) {
	return withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) (nex.EpochCommit, error) {
		return e.cluster.CommitWithSigners(signers, stateRoot, payloadHash, e.resolveTimestampLocked(ts))
	})
}

func (m *V3AuthorityLogManager) SubmitVote(clusterID string, vote nex.ConsensusVote) (*nex.EpochCommit, error) {
	return withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) (*nex.EpochCommit, error) {
		return observeEquivocation(e,
			func() (*nex.EquivocationEvidence, error) { return e.detector.ObserveVote(vote) },
			func() (*nex.EpochCommit, error) { return e.cluster.SubmitVote(vote) },
		)
	})
}

func (m *V3AuthorityLogManager) ObserveProposal(clusterID string, prop nex.ConsensusProposal) (*nex.EquivocationEvidence, error) {
	return withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) (*nex.EquivocationEvidence, error) {
		return e.observeOnlyLocked(func() (*nex.EquivocationEvidence, error) { return e.detector.ObserveProposal(prop) })
	})
}

func (m *V3AuthorityLogManager) ObserveVote(clusterID string, vote nex.ConsensusVote) (*nex.EquivocationEvidence, error) {
	return withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) (*nex.EquivocationEvidence, error) {
		return e.observeOnlyLocked(func() (*nex.EquivocationEvidence, error) { return e.detector.ObserveVote(vote) })
	})
}

func (m *V3AuthorityLogManager) DetectConflictingCommits(clusterID string, a, b nex.EpochCommit) ([]nex.EquivocationEvidence, error) {
	return withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) ([]nex.EquivocationEvidence, error) {
		evs, err := nex.DetectConflictingCommits(e.cluster.Authorities(), a, b)
		if err != nil {
			return nil, err
		}
		for i := range evs {
			e.recordEquivocationLocked(&evs[i])
		}
		return evs, nil
	})
}

func (m *V3AuthorityLogManager) AdvanceView(clusterID string, newView uint64) (nex.AuthorityMember, error) {
	return withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) (nex.AuthorityMember, error) {
		return e.cluster.AdvanceView(newView)
	})
}

func (m *V3AuthorityLogManager) AdvanceViewWithQuorum(clusterID string, newView uint64, votes []nex.ViewChangeVote) (nex.AuthorityMember, error) {
	return withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) (nex.AuthorityMember, error) {
		return e.cluster.AdvanceViewWithQuorum(newView, votes)
	})
}

func (m *V3AuthorityLogManager) Checkpoints(clusterID string) ([]nex.CertifiedCheckpoint, error) {
	return withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) ([]nex.CertifiedCheckpoint, error) {
		return e.log.Checkpoints(), nil
	})
}

func (m *V3AuthorityLogManager) Commits(clusterID string) ([]nex.EpochCommit, error) {
	return withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) ([]nex.EpochCommit, error) {
		return e.cluster.Commits(), nil
	})
}

func (m *V3AuthorityLogManager) Equivocations(clusterID string) ([]nex.EquivocationEvidence, error) {
	return withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) ([]nex.EquivocationEvidence, error) {
		return e.equivocationsLocked(), nil
	})
}

func (m *V3AuthorityLogManager) ObjectHead(clusterID string, domain nex.CheckpointDomain, objectID string) (string, bool, error) {
	return withClusterPair(m, clusterID, func(e *v3AuthorityClusterEntry) (string, bool, error) {
		h, ok := e.log.ObjectHead(domain, nex.AnchorObjectID(domain, objectID))
		return h, ok, nil
	})
}

func (m *V3AuthorityLogManager) VerifyCluster(clusterID string) error {
	type snapshot struct {
		set         nex.AuthoritySet
		checkpoints []nex.CertifiedCheckpoint
		commits     []nex.EpochCommit
		logRef      *nex.ReplicatedAuthorityLog
	}
	s, err := withCluster(m, clusterID, func(e *v3AuthorityClusterEntry) (snapshot, error) {
		return snapshot{
			set:         e.cluster.Authorities(),
			checkpoints: e.log.Checkpoints(),
			commits:     e.cluster.Commits(),
			logRef:      e.log,
		}, nil
	})
	if err != nil {
		return err
	}
	if err := s.logRef.Verify(); err != nil {
		return err
	}
	if len(s.commits) > 0 {
		if err := nex.VerifyEpochChain(s.set, s.commits); err != nil {
			return err
		}
	}
	if len(s.checkpoints) > 0 {
		if err := nex.VerifyReplicatedCheckpoints(s.set, s.checkpoints); err != nil {
			return err
		}
	}
	return nil
}

func (m *V3AuthorityLogManager) verifyWithAuthoritySet(clusterID string, fn func(nex.AuthoritySet) error) error {
	set, err := m.AuthoritySet(clusterID)
	if err != nil {
		return err
	}
	return fn(set)
}

func VerifyEpochChain(set nex.AuthoritySet, commits []nex.EpochCommit) error {
	return nex.VerifyEpochChain(set, commits)
}

func VerifyAnchoredStreamingWorkReport(set nex.AuthoritySet, workerPub nex.Public, report *nex.StreamingWorkReport, cp nex.CertifiedCheckpoint) error {
	return nex.VerifyAnchoredStreamingWorkReport(set, workerPub, report, cp)
}

func VerifyAnchoredProtocolV3Transcript(set nex.AuthoritySet, spec nex.ProtocolSpecV3, exec nex.ProtocolV3Transcript, cp nex.CertifiedCheckpoint) error {
	return nex.VerifyAnchoredProtocolV3Transcript(set, spec, exec, cp)
}

func VerifyAnchoredTwoPhaseThresholdAccord(set nex.AuthoritySet, bundle nex.TwoPhaseThresholdAccordBundle, cp nex.CertifiedCheckpoint) error {
	return nex.VerifyAnchoredTwoPhaseThresholdAccord(set, bundle, cp)
}

func (m *V3AuthorityLogManager) VerifyClusterAnchoredStreamingWorkReport(clusterID string, workerPub nex.Public, report *nex.StreamingWorkReport, cp nex.CertifiedCheckpoint) error {
	return m.verifyWithAuthoritySet(clusterID, func(set nex.AuthoritySet) error {
		return nex.VerifyAnchoredStreamingWorkReport(set, workerPub, report, cp)
	})
}

func (m *V3AuthorityLogManager) VerifyClusterAnchoredProtocolV3Transcript(clusterID string, spec nex.ProtocolSpecV3, exec nex.ProtocolV3Transcript, cp nex.CertifiedCheckpoint) error {
	return m.verifyWithAuthoritySet(clusterID, func(set nex.AuthoritySet) error {
		return nex.VerifyAnchoredProtocolV3Transcript(set, spec, exec, cp)
	})
}

func (m *V3AuthorityLogManager) VerifyClusterAnchoredTwoPhaseThresholdAccord(clusterID string, bundle nex.TwoPhaseThresholdAccordBundle, cp nex.CertifiedCheckpoint) error {
	return m.verifyWithAuthoritySet(clusterID, func(set nex.AuthoritySet) error {
		return nex.VerifyAnchoredTwoPhaseThresholdAccord(set, bundle, cp)
	})
}

func (m *V3AuthorityLogManager) VerifyClusterEquivocation(clusterID string, ev nex.EquivocationEvidence) error {
	return m.verifyWithAuthoritySet(clusterID, func(set nex.AuthoritySet) error {
		return nex.VerifyEquivocation(set, ev)
	})
}

func (m *V3AuthorityLogManager) DeleteCluster(clusterID string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	delete(m.clusters, strings.TrimSpace(clusterID))
	m.mu.Unlock()
}
