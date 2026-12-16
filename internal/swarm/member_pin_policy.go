package swarm

import (
	"errors"
	"strings"
)

var errStrictPinAndSpilloverConflict = errors.New("strict_model_pin and allow_spillover are mutually exclusive")

var (
	fariBoolFalse = []uint16{0}
	fariBoolTrue  = []uint16{1}
)

func fariBoolGlyph(b bool) []uint16 {
	if b {
		return fariBoolTrue
	}
	return fariBoolFalse
}

func newPinPolicyBaseInput() DecideMemberPinPolicyInput {
	return DecideMemberPinPolicyInput{
		Mode:                "pin",
		RawEmpty:            fariBoolFalse,
		IsAutoReq:           fariBoolFalse,
		ExplicitFlag:        fariBoolFalse,
		AllowSpill:          fariBoolFalse,
		StrictFlag:          fariBoolFalse,
		WorkerLike:          fariBoolFalse,
		VerifierReserve:     fariBoolFalse,
		PolicyForceStrict:   fariBoolFalse,
		PolicyAllowSpill:    fariBoolFalse,
		PolicyWasEmpty:      fariBoolFalse,
		PolicyExplicitPin:   fariBoolFalse,
		PolicySoftWorkerPin: fariBoolFalse,
		ReqExplicitPin:      fariBoolFalse,
		IsAuto:              fariBoolFalse,
		LiteCascade:         fariBoolFalse,
		IsAnthropic:         fariBoolFalse,
		IsFlashTrust:        fariBoolFalse,
		AnthropicExhausted:  fariBoolFalse,
		StrictCrossFamily:   fariBoolFalse,
		CodexCatalog:        fariBoolFalse,
	}
}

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
	fariIn := newPinPolicyBaseInput()
	fariIn.Mode = "validate"
	fariIn.StrictFlag = fariBoolGlyph(strictModelPin)
	fariIn.AllowSpill = fariBoolGlyph(allowSpillover)
	if _, err := DecideMemberPinPolicy(fariIn); err != nil {
		if err.Error() == errStrictPinAndSpilloverConflict.Error() {
			return errStrictPinAndSpilloverConflict
		}
		return err
	}
	return nil
}

// resolveMemberPinPolicy gathers string and role/QC facts and delegates every
// explicit/strict/soft pin policy choice to the generated Fari 2 program.
func resolveMemberPinPolicy(in memberPinPolicyInput) (memberPinPolicy, error) {
	raw := strings.TrimSpace(in.RawModel)
	fariIn := newPinPolicyBaseInput()
	fariIn.Mode = "pin"
	fariIn.RawEmpty = fariBoolGlyph(raw == "")
	fariIn.IsAutoReq = fariBoolGlyph(strings.EqualFold(raw, "auto") || strings.HasPrefix(strings.ToLower(raw), "auto:"))
	fariIn.ExplicitFlag = fariBoolGlyph(in.ExplicitModelPin)
	fariIn.AllowSpill = fariBoolGlyph(in.AllowSpillover)
	fariIn.StrictFlag = fariBoolGlyph(in.StrictModelPin)
	fariIn.WorkerLike = fariBoolGlyph(IsWorkerLikeRole(in.Role))
	fariIn.VerifierReserve = fariBoolGlyph(UsesVerifierReserve(in.EffectiveQC, in.Role))

	res, err := DecideMemberPinPolicy(fariIn)
	if err != nil {
		if err.Error() == errStrictPinAndSpilloverConflict.Error() {
			return memberPinPolicy{}, errStrictPinAndSpilloverConflict
		}
		return memberPinPolicy{}, err
	}
	return memberPinPolicy{
		WasEmptyModelReq:   res.WasEmpty == "yes",
		IsAutoReq:          res.IsAuto == "yes",
		ExplicitPin:        res.ExplicitPin == "yes",
		StrictPin:          res.StrictPin == "yes",
		SoftWorkerPin:      res.SoftPin == "yes",
		ForceStrictNoSpill: res.ForceStrict == "yes",
		AllowSpillover:     res.AllowSpill == "yes",
	}, nil
}

func (p memberPinPolicy) persistedAllowSpillover(codex bool) bool {
	fariIn := newPinPolicyBaseInput()
	fariIn.Mode = "persisted"
	fariIn.PolicyAllowSpill = fariBoolGlyph(p.AllowSpillover)
	fariIn.PolicySoftWorkerPin = fariBoolGlyph(p.SoftWorkerPin)
	fariIn.CodexCatalog = fariBoolGlyph(codex)
	res, err := DecideMemberPinPolicy(fariIn)
	if err != nil {
		return false
	}
	return res.Persisted == "yes"
}

func resolveSpawnAllowSpillover(in spawnCascadeSpillInput) bool {
	fariIn := newPinPolicyBaseInput()
	fariIn.Mode = "spawn"
	fariIn.PolicyForceStrict = fariBoolGlyph(in.Policy.ForceStrictNoSpill)
	fariIn.PolicyAllowSpill = fariBoolGlyph(in.Policy.AllowSpillover)
	fariIn.PolicyWasEmpty = fariBoolGlyph(in.Policy.WasEmptyModelReq)
	fariIn.PolicyExplicitPin = fariBoolGlyph(in.Policy.ExplicitPin)
	fariIn.PolicySoftWorkerPin = fariBoolGlyph(in.Policy.SoftWorkerPin)
	fariIn.ReqExplicitPin = fariBoolGlyph(in.ReqExplicitModelPin)
	fariIn.IsAuto = fariBoolGlyph(in.IsAuto)
	fariIn.LiteCascade = fariBoolGlyph(IsLiteCascadeQuery(in.RequestedModel))
	fariIn.VerifierReserve = fariBoolGlyph(UsesVerifierReserve(in.EffectiveQC, in.Role))
	fariIn.IsAnthropic = fariBoolGlyph(inferModelFamily("", "", in.RequestedModel) == "anthropic")
	fariIn.IsFlashTrust = fariBoolGlyph(in.IsFlashTrustWorker)
	fariIn.AnthropicExhausted = fariBoolGlyph(in.AnthropicFamilyExhausted)
	fariIn.StrictCrossFamily = fariBoolGlyph(in.RequireStrictCrossFamily)
	fariIn.CodexCatalog = fariBoolGlyph(in.CodexCatalog)

	res, err := DecideMemberPinPolicy(fariIn)
	if err != nil {
		return false
	}
	return res.SpawnSpill == "yes"
}
