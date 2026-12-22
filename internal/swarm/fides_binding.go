package swarm

import (
	"errors"

	"github.com/WillBeebe/nectere/v2/fides"
)

// AcceptFidesBinding countersigns a principal's proposal with an existing
// local worker key. Keep enrollment stable through the signing operation.
func (m *Manager) AcceptFidesBinding(swarmID, member, principalID string, proposal fides.IdentityBinding) (fides.IdentityBinding, error) {
	var zero fides.IdentityBinding
	denied := errors.New("Fides binding rejected")
	if swarmID == "" || member == "" || principalID == "" || proposal.Principal.ID() != principalID {
		return zero, denied
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || m.ensureVaultAndArtifacts(ls) != nil || m.rlockHydrated(ls) != nil {
		return zero, denied
	}
	defer ls.mu.RUnlock()
	mem := ls.aggregate.Member(member)
	if ls.swarmID != swarmID || proposal.GoalID != ls.aggregate.NexumGoalID() ||
		mem == nil || mem.Name != member || mem.Role != RoleWorker || mem.Inherited ||
		mem.Transport != TransportLocal || mem.ComlinkPeer != "" || mem.ComlinkCallID != "" ||
		mem.PublicID != proposal.Worker.ID() || ls.vault == nil {
		return zero, denied
	}
	worker, pub, ok, err := ls.vault.Identity(member)
	if err != nil || !ok || pub.ID() != mem.PublicID {
		return zero, denied
	}
	return fides.AcceptBinding(proposal, worker)
}
