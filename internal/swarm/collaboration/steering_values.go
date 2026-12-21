package collaboration

import (
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

type PersistedSteerDirective = model.PersistedSteerDirective
type SteerSelectorInput struct {
	Roles         []string `json:"roles,omitempty"`
	MicroRoles    []string `json:"micro_roles,omitempty"`
	Subsystems    []string `json:"subsystems,omitempty"`
	ModelFamilies []string `json:"model_families,omitempty"`
	Tags          []string `json:"tags,omitempty"`
	AgentIDs      []string `json:"agent_ids,omitempty"`
	Shards        []int    `json:"shards,omitempty"`
	MinFailStreak int      `json:"min_fail_streak,omitempty"`
}

func (s SteerSelectorInput) ToNex() nex.SteerSelector {
	return nex.SteerSelector{
		Roles: slices.Clone(s.Roles), MicroRoles: slices.Clone(s.MicroRoles), Subsystems: slices.Clone(s.Subsystems),
		ModelFamilies: slices.Clone(s.ModelFamilies), Tags: slices.Clone(s.Tags), AgentIDs: slices.Clone(s.AgentIDs),
		Shards: slices.Clone(s.Shards), MinFailStreak: s.MinFailStreak,
	}
}

type AgentProfileInput struct {
	AgentID     string   `json:"agent_id,omitempty"`
	Role        string   `json:"role,omitempty"`
	MicroRole   string   `json:"micro_role,omitempty"`
	Subsystem   string   `json:"subsystem,omitempty"`
	ModelFamily string   `json:"model_family,omitempty"`
	Shard       int      `json:"shard,omitempty"`
	Tags        []string `json:"tags,omitempty"`
	FailStreak  int      `json:"fail_streak,omitempty"`
}

func (p AgentProfileInput) ToNex() nex.AgentProfile {
	return nex.AgentProfile{
		AgentID: strings.TrimSpace(p.AgentID), Role: strings.TrimSpace(p.Role), MicroRole: strings.TrimSpace(p.MicroRole),
		Subsystem: strings.TrimSpace(p.Subsystem), ModelFamily: strings.TrimSpace(p.ModelFamily), Shard: p.Shard,
		Tags: slices.Clone(p.Tags), FailStreak: p.FailStreak,
	}
}

type SteerRequest struct {
	SwarmID                string              `json:"swarm_id,omitempty"`
	CallerConvID           string              `json:"caller_conv_id,omitempty"`
	Action                 string              `json:"action,omitempty"`
	DirectiveID            string              `json:"directive_id,omitempty"`
	Layer                  *int                `json:"layer,omitempty"`
	Op                     string              `json:"op,omitempty"`
	Selector               *SteerSelectorInput `json:"selector,omitempty"`
	Content                string              `json:"content,omitempty"`
	Priority               int                 `json:"priority,omitempty"`
	TTLTurns               int                 `json:"ttl_turns,omitempty"`
	ExpiresHeight          uint64              `json:"expires_height,omitempty"`
	Reason                 string              `json:"reason,omitempty"`
	RatificationProtocolID string              `json:"ratification_protocol_id,omitempty"`
	Member                 string              `json:"member,omitempty"`
	Profile                *AgentProfileInput  `json:"profile,omitempty"`
}
type ComposedSteerLayer struct {
	Layer         int    `json:"layer"`
	DirectiveID   string `json:"directive_id"`
	PayloadSHA256 string `json:"payload_sha256"`
	Priority      int    `json:"priority"`
	Content       string `json:"content"`
}
type SteerDirectiveStatusEntry struct {
	DirectiveID   string `json:"directive_id"`
	Epoch         uint64 `json:"epoch"`
	Layer         int    `json:"layer"`
	Op            string `json:"op"`
	Priority      int    `json:"priority"`
	PayloadSHA256 string `json:"payload_sha256,omitempty"`
	Issuer        string `json:"issuer"`
	Author        string `json:"author,omitempty"`
	Reason        string `json:"reason,omitempty"`
	ExpiresHeight uint64 `json:"expires_height,omitempty"`
	Verified      bool   `json:"verified"`
	VerifyError   string `json:"verify_error,omitempty"`
	Content       string `json:"content,omitempty"`
}
type SteerResult struct {
	Action               string                      `json:"action"`
	SwarmID              string                      `json:"swarm_id"`
	ConstitutionalL0Hash string                      `json:"constitutional_l0_hash"`
	ConstitutionalL0     string                      `json:"constitutional_l0,omitempty"`
	SteeringEpoch        uint64                      `json:"steering_epoch"`
	Directive            *PersistedSteerDirective    `json:"directive,omitempty"`
	Directives           []SteerDirectiveStatusEntry `json:"directives,omitempty"`
	Profile              *nex.AgentProfile           `json:"profile,omitempty"`
	Layers               []ComposedSteerLayer        `json:"layers,omitempty"`
	EffectiveContextHash string                      `json:"effective_context_hash,omitempty"`
	RenderedContext      string                      `json:"rendered_context,omitempty"`
}
