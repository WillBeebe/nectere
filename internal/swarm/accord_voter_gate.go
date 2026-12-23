package swarm

import (
	"fmt"
	"strings"
)

const accordVoterGateInvalidToken = "!"

func hasComlinkVoterConvID(convID string) bool {
	trimmed := strings.ToLower(strings.TrimSpace(convID))
	return isComlinkConvID(convID) || strings.HasPrefix(trimmed, "comlink:") || strings.HasPrefix(trimmed, "comlink-ext:")
}

func normalizeVoterGateToken(raw string) string {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" {
		return ""
	}
	if len(trimmed) > 128 {
		return accordVoterGateInvalidToken
	}
	for i := 0; i < len(trimmed); i++ {
		if trimmed[i] < 32 || trimmed[i] > 126 {
			return accordVoterGateInvalidToken
		}
	}
	return trimmed
}

// accordVoterCapabilityInputLocked derives sanitized, fail-closed voter capability inputs
// from mem. Role, agent, model, arbitrary Permissions, and CapabilityTags never satisfy
// the remote nex_accord_vote capability check without an authoritative negotiated manifest.
func accordVoterCapabilityInputLocked(mem *MemberRecord) AccordVoterCapabilityInput {
	if mem == nil {
		return DefaultAccordVoterCapabilityInput()
	}
	return AccordVoterCapabilityInput{
		MemberPresent:   true,
		Killed:          mem.State == MemberStateKilled,
		RemoteMember:    isRemoteSwarmMember(mem),
		ComlinkConv:     hasComlinkVoterConvID(mem.ConversationID),
		HasComlinkPeer:  strings.TrimSpace(mem.ComlinkPeer) != "",
		HostKindComlink: strings.EqualFold(strings.TrimSpace(mem.HostKind), TransportComlink),
		Transport:       normalizeVoterGateToken(mem.Transport),
		ActualTransport: normalizeVoterGateToken(mem.ActualTransport),
		// No authoritative negotiated tool manifest exists for Comlink DRP voters to invoke nex_accord_vote.
		HasNegotiatedAccordVote: false,
	}
}

// checkAccordVoterCapabilityLocked enforces fail-closed nex_accord_vote capability at Accord open.
func checkAccordVoterCapabilityLocked(mem *MemberRecord) error {
	if mem == nil {
		return fmt.Errorf("voter member record missing")
	}
	in := accordVoterCapabilityInputLocked(mem)
	res, err := AccordVoterCapability(in)
	if err != nil {
		return fmt.Errorf("voter @%s capability check failed: %w", mem.Name, err)
	}
	if res.Ruling != "grant" || !res.Value {
		reason := strings.TrimSpace(res.Reason)
		if reason == "" {
			reason = "lacks verified nex_accord_vote capability"
		}
		return fmt.Errorf("voter @%s cannot vote on Accord: %s", mem.Name, reason)
	}
	return nil
}
