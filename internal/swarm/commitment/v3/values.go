package v3

import (
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/identity"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lineage"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

type SwarmSnapshot = model.SwarmSnapshot
type MemberRecord = model.MemberRecord
type KeyVault = identity.KeyVault

const RoleCoordinator = model.RoleCoordinator

func inferModelFamily(a, b, c string) string { return model.InferModelFamily(a, b, c) }
func normalizeMemberName(s string) string    { return model.NormalizeMemberName(s) }
func sanitizeName(s string) string           { return model.SanitizeName(s) }
func isHex64(s string) bool                  { return model.IsHex64(s) }
func CollectSubLeaseDelegatorEdges(s *SwarmSnapshot, stage string) []nex.SubLeaseEdge {
	return lineage.CollectSubLeaseDelegatorEdges(s, stage)
}
func (m *V3CausalSoDManager) ImportTopology(actors []nex.ActorIdentity, pubs map[string]nex.Public, members map[string]*MemberRecord, edges []nex.SubLeaseEdge) error {
	for _, a := range actors {
		if err := m.EnsureActor(a); err != nil {
			return err
		}
		if pub, ok := pubs[a.ID]; ok {
			m.mu.Lock()
			m.pubs[a.ID] = CloneV3Public(pub)
			m.mu.Unlock()
		}
	}
	m.mu.Lock()
	for name, mem := range members {
		if mem != nil && strings.TrimSpace(mem.PublicID) != "" {
			m.indexMemberNameLocked(name, strings.TrimSpace(mem.PublicID))
		}
	}
	m.mu.Unlock()
	for _, edge := range edges {
		if err := m.AddSubLeaseEdge(edge.ChildActorID, edge.DelegatorActorID, edge.StageID); err != nil {
			return err
		}
	}
	return nil
}
