package swarm

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (m *Manager) V3AuthorityLogs() *V3AuthorityLogManager {
	if m == nil {
		return nil
	}
	if owner := m.v3AuthorityLogs.Load(); owner != nil {
		return owner
	}
	fresh := NewV3AuthorityLogManager()
	if m.v3AuthorityLogs.CompareAndSwap(nil, fresh) {
		return fresh
	}
	return m.v3AuthorityLogs.Load()
}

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

var ErrV3AuthorityClusterNotFound = v3.ErrV3AuthorityClusterNotFound

var ErrV3AuthorityClusterExists = v3.ErrV3AuthorityClusterExists

type V3AuthorityClusterConfig = v3.V3AuthorityClusterConfig

type V3AuthorityClusterStatus = v3.V3AuthorityClusterStatus

type V3AuthorityLogManager = v3.V3AuthorityLogManager

func NewV3AuthorityLogManager() *V3AuthorityLogManager { return v3.NewV3AuthorityLogManager() }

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
		mem := ls.aggregate.Member(name)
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

func VerifyEpochChain(set nex.AuthoritySet, commits []nex.EpochCommit) error {
	return v3.VerifyEpochChain(set, commits)
}

func VerifyAnchoredStreamingWorkReport(set nex.AuthoritySet, workerPub nex.Public, report *nex.StreamingWorkReport, cp nex.CertifiedCheckpoint) error {
	return v3.VerifyAnchoredStreamingWorkReport(set, workerPub, report, cp)
}

func VerifyAnchoredProtocolV3Transcript(set nex.AuthoritySet, spec nex.ProtocolSpecV3, exec nex.ProtocolV3Transcript, cp nex.CertifiedCheckpoint) error {
	return v3.VerifyAnchoredProtocolV3Transcript(set, spec, exec, cp)
}

func VerifyAnchoredTwoPhaseThresholdAccord(set nex.AuthoritySet, bundle nex.TwoPhaseThresholdAccordBundle, cp nex.CertifiedCheckpoint) error {
	return v3.VerifyAnchoredTwoPhaseThresholdAccord(set, bundle, cp)
}
