package swarm

import (
	"errors"
	"strings"
)

var errStrictPinAndSpilloverConflict = errors.New("strict_model_pin and allow_spillover are mutually exclusive")

type memberPinPolicyInput struct {
	RawModel         string
	Role             string
	EffectiveQC      string
	ExplicitModelPin bool
	AllowSpillover   bool
	StrictModelPin   bool
}

type memberPinPolicy struct {
	WasEmptyModelReq   bool
	IsAutoReq          bool
	ExplicitPin        bool
	StrictPin          bool
	SoftWorkerPin      bool
	ForceStrictNoSpill bool
	AllowSpillover     bool
}

type spawnCascadeSpillInput struct {
	RequestedModel           string
	Role                     string
	EffectiveQC              string
	Policy                   memberPinPolicy
	ReqExplicitModelPin      bool
	IsAuto                   bool
	IsFlashTrustWorker       bool
	AnthropicFamilyExhausted bool
	RequireStrictCrossFamily bool
	CodexCatalog             bool
}

func validateMemberModelPinFlags(strictModelPin, allowSpillover bool) error {
	if strictModelPin && allowSpillover {
		return errStrictPinAndSpilloverConflict
	}
	return nil
}

// resolveMemberPinPolicy computes explicit/strict/soft worker model-pin flags
// independently of any live Language Server catalog.
func resolveMemberPinPolicy(in memberPinPolicyInput) (memberPinPolicy, error) {
	if err := validateMemberModelPinFlags(in.StrictModelPin, in.AllowSpillover); err != nil {
		return memberPinPolicy{}, err
	}
	raw := strings.TrimSpace(in.RawModel)
	wasEmpty := raw == ""
	isAuto := strings.EqualFold(raw, "auto") || strings.HasPrefix(strings.ToLower(raw), "auto:")
	explicitPin := in.ExplicitModelPin || (raw != "" && !isAuto)
	strictPin := explicitPin && (in.StrictModelPin || (in.ExplicitModelPin && !in.AllowSpillover))
	softWorkerPin := explicitPin && !strictPin && IsWorkerLikeRole(in.Role) && !UsesVerifierReserve(in.EffectiveQC, in.Role)
	return memberPinPolicy{
		WasEmptyModelReq:   wasEmpty,
		IsAutoReq:          isAuto,
		ExplicitPin:        explicitPin,
		StrictPin:          strictPin,
		SoftWorkerPin:      softWorkerPin,
		ForceStrictNoSpill: strictPin && in.StrictModelPin,
		AllowSpillover:     in.AllowSpillover,
	}, nil
}

func (p memberPinPolicy) persistedAllowSpillover(codex bool) bool {
	return p.AllowSpillover || (p.SoftWorkerPin && !codex)
}

func resolveSpawnAllowSpillover(in spawnCascadeSpillInput) bool {
	if in.Policy.ForceStrictNoSpill {
		return false
	}
	allowSpill := in.Policy.AllowSpillover ||
		in.IsAuto ||
		(in.Policy.WasEmptyModelReq && !in.ReqExplicitModelPin) ||
		(IsLiteCascadeQuery(in.RequestedModel) && !in.ReqExplicitModelPin) ||
		(UsesVerifierReserve(in.EffectiveQC, in.Role) && (!in.Policy.ExplicitPin || inferModelFamily("", "", in.RequestedModel) == "anthropic")) ||
		in.IsFlashTrustWorker ||
		(in.Policy.SoftWorkerPin && !in.CodexCatalog)
	if !allowSpill && !in.ReqExplicitModelPin && inferModelFamily("", "", in.RequestedModel) == "anthropic" &&
		in.AnthropicFamilyExhausted && !in.RequireStrictCrossFamily {
		allowSpill = true
	}
	return allowSpill
}
