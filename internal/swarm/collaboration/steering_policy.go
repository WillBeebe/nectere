package collaboration

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func BuildConstitutionalL0(swarmID, goalPurpose, constraints, explicitL0 string) (string, string) {
	text := strings.TrimSpace(explicitL0)
	if text == "" {
		text = fmt.Sprintf("L0 CONSTITUTIONAL LOCK [swarm=%s]\nGoal: %s\nConstraints: %s\nInvariants: Cryptographic Separation of Duties, immutable L0 rules, verifiable SHA-256 artifacts.",
			strings.TrimSpace(swarmID), strings.TrimSpace(goalPurpose), strings.TrimSpace(constraints))
	}
	sum := sha256.Sum256([]byte(text))
	return text, hex.EncodeToString(sum[:])
}

func CanIssueSteerDirective(mem *model.MemberRecord) bool {
	if mem == nil || mem.State == model.MemberStateKilled {
		return false
	}
	r := strings.ToLower(strings.TrimSpace(mem.Role))
	if r == model.RoleCoordinator {
		return true
	}
	return r == model.RoleOperator && slices.Contains(mem.Permissions, model.PermitSteer)
}

func BuildMemberAgentProfile(mem *model.MemberRecord, override *AgentProfileInput) nex.AgentProfile {
	var p nex.AgentProfile
	if mem != nil {
		p = nex.AgentProfile{AgentID: mem.Name, Role: mem.Role, MicroRole: mem.Agent, ModelFamily: mem.ModelFamily, Tags: slices.Clone(mem.CapabilityTags), FailStreak: mem.EscalationRung}
	}
	if override != nil {
		ov := override.ToNex()
		p.AgentID, p.Role, p.MicroRole = cmp.Or(ov.AgentID, p.AgentID), cmp.Or(ov.Role, p.Role), cmp.Or(ov.MicroRole, p.MicroRole)
		p.Subsystem, p.ModelFamily = cmp.Or(ov.Subsystem, p.Subsystem), cmp.Or(ov.ModelFamily, p.ModelFamily)
		p.Shard, p.FailStreak = cmp.Or(ov.Shard, p.Shard), cmp.Or(ov.FailStreak, p.FailStreak)
		if len(ov.Tags) > 0 {
			p.Tags = ov.Tags
		}
	}
	return p
}

func VerifySteerDirectives(dirs []PersistedSteerDirective, authorities []nex.SteerAuthority, height uint64, each func(PersistedSteerDirective, error)) {
	VerifySteerDirectivesWithCoordinator(dirs, authorities, "", height, each)
}

func VerifySteerDirectivesWithCoordinator(dirs []PersistedSteerDirective, authorities []nex.SteerAuthority, coordIssuerID string, height uint64, each func(PersistedSteerDirective, error)) {
	for _, entry := range dirs {
		var payload []byte
		if entry.Signed.Directive.Op != nex.SteerRevoke {
			payload = []byte(entry.Content)
		}
		vErr := nex.VerifySteerDirective(entry.Signed, authorities, height, payload)
		if vErr == nil {
			d := entry.Signed.Directive
			if coordIssuerID != "" && d.Issuer != coordIssuerID && (d.Layer < 3 || d.Layer > 5) {
				vErr = fmt.Errorf("%w: non-coordinator operator steering is capped to layers 3..5 (got layer=%d)", nex.ErrSteerUnauthorized, d.Layer)
			}
		}
		each(entry, vErr)
	}
}
