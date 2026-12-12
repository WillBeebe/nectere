package swarm

import (
	"crypto/ed25519"
	"errors"

	"github.com/WillBeebe/nectere/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (m *Manager) NewV3CausalSoDManager(swarmID string, policies ...nex.CausalSoDPolicy) (*V3CausalSoDManager, error) {
	if m == nil {
		return nil, errors.New("nil swarm manager")
	}
	actors, pubsByID, edges, err := m.CollectTreeLineageActorsAndEdges(swarmID, "")
	if err != nil {
		return nil, err
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	ls.mu.RLock()
	snap := cloneSwarmSnapshot(ls.state)
	ls.mu.RUnlock()

	mgr := NewV3CausalSoDManager(policies...)
	var members map[string]*MemberRecord
	if snap != nil {
		members = snap.Members
	}
	if err := mgr.ImportTopology(actors, pubsByID, members, edges); err != nil {
		return nil, err
	}
	return mgr, nil
}

type V3CausalSoDManager = v3.V3CausalSoDManager

func NewV3CausalSoDManager(policies ...nex.CausalSoDPolicy) *V3CausalSoDManager {
	return v3.NewV3CausalSoDManager(policies...)
}

func NewV3CausalSoDManagerFromSwarm(snap *SwarmSnapshot, vault, poolVault *KeyVault, policies ...nex.CausalSoDPolicy) (*V3CausalSoDManager, error) {
	return v3.NewV3CausalSoDManagerFromSwarm(snap, vault, poolVault, policies...)
}

func resolveMemberModelFamily(mem *MemberRecord) string { return v3.ResolveMemberModelFamily(mem) }

func VerifyCausalSoDProofBundleJSON(raw []byte) (nex.CausalSoDProofBundle, error) {
	return v3.VerifyCausalSoDProofBundleJSON(raw)
}

func cloneV3Actor(a nex.ActorIdentity) nex.ActorIdentity { return v3.CloneV3Actor(a) }

func cloneV3Public(p nex.Public) nex.Public { return v3.CloneV3Public(p) }

func cloneKeyMap(src map[string]ed25519.PublicKey) map[string]ed25519.PublicKey {
	return v3.CloneKeyMap(src)
}

func cloneV3CausalPolicy(p nex.CausalSoDPolicy) nex.CausalSoDPolicy { return v3.CloneV3CausalPolicy(p) }
