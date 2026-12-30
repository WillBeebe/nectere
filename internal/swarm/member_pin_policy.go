package swarm

import (
	"errors"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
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

func pinRuleError(err error) error {
	if err != nil && err.Error() == errStrictPinAndSpilloverConflict.Error() {
		return errStrictPinAndSpilloverConflict
	}
	return err
}

func validateMemberModelPinFlags(strictModelPin, allowSpillover bool) error {
	res, err := MemberPinValidate(MemberPinValidateInput{StrictFlag: strictModelPin, AllowSpill: allowSpillover})
	if err != nil {
		return pinRuleError(err)
	}
	if res.Ruling != "grant" || !res.Value {
		return errors.New("invalid pin flags")
	}
	return nil
}

func resolveMemberPinPolicy(in memberPinPolicyInput) (memberPinPolicy, error) {
	p, _, err := evaluateMemberPinPolicy(in)
	return p, err
}

func evaluateMemberPinPolicy(in memberPinPolicyInput) (memberPinPolicy, model.PinDecision, error) {
	raw := strings.TrimSpace(in.RawModel)
	return classifyPin(model.PinFacts{
		RawEmpty:     raw == "",
		AutoRequest:  strings.EqualFold(raw, "auto") || strings.HasPrefix(strings.ToLower(raw), "auto:"),
		ExplicitFlag: in.ExplicitModelPin, StrictFlag: in.StrictModelPin, AllowSpill: in.AllowSpillover,
		WorkerLike: IsWorkerLikeRole(in.Role), VerifierReserve: UsesVerifierReserve(in.EffectiveQC, in.Role),
	})
}

func classifyPin(f model.PinFacts) (memberPinPolicy, model.PinDecision, error) {
	res, err := MemberPinClassify(MemberPinClassifyInput(f))
	if err != nil {
		return memberPinPolicy{}, model.PinDecision{}, pinRuleError(err)
	}
	if res.Ruling != "grant" || res.Reason == "" {
		return memberPinPolicy{}, model.PinDecision{}, errors.New("missing model pin ruling")
	}
	p := memberPinPolicy{WasEmptyModelReq: f.RawEmpty, IsAutoReq: f.AutoRequest, AllowSpillover: f.AllowSpill}
	// Decode the policy's closed set of outcomes into the enrollment flags.
	switch res.Value {
	case "force_strict", "implicit_strict":
		p.ExplicitPin, p.StrictPin = true, true
		p.ForceStrictNoSpill = res.Value == "force_strict"
	case "soft_worker", "concrete":
		p.ExplicitPin = true
		p.SoftWorkerPin = res.Value == "soft_worker"
	case "automatic", "unset":
	default:
		return memberPinPolicy{}, model.PinDecision{}, errors.New("unknown model pin outcome")
	}
	return p, model.PinDecision{SourceSHA256: res.SourceSHA256(), Rule: "classify." + res.Value, Outcome: res.Ruling, Reason: res.Reason, Facts: f}, nil
}

// ReplayMemberPinDecision checks consistency with the compiled policy, without
// consulting any live state. This does not authenticate the stored facts.
func ReplayMemberPinDecision(d model.PinDecision) string {
	if d.SourceSHA256 == "" {
		return "unavailable"
	}
	if d.SourceSHA256 != (MemberPinClassifyResult{}).SourceSHA256() {
		return "different_source"
	}
	_, replayed, err := classifyPin(d.Facts)
	if err != nil || replayed != d {
		return "changed"
	}
	return "match"
}

func (p memberPinPolicy) persistedAllowSpillover(codex bool) bool {
	res, err := MemberPinPersisted(MemberPinPersistedInput{
		AllowSpill: p.AllowSpillover, SoftWorkerPin: p.SoftWorkerPin, CodexCatalog: codex,
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

func resolveSpawnAllowSpillover(in spawnCascadeSpillInput) bool {
	res, err := MemberPinSpawnSpillover(MemberPinSpawnSpilloverInput{
		ForceStrict: in.Policy.ForceStrictNoSpill, AllowSpill: in.Policy.AllowSpillover,
		WasEmpty: in.Policy.WasEmptyModelReq, ExplicitPin: in.Policy.ExplicitPin,
		SoftWorkerPin: in.Policy.SoftWorkerPin, RequestedPin: in.ReqExplicitModelPin,
		Automatic: in.IsAuto, LiteCascade: IsLiteCascadeQuery(in.RequestedModel),
		VerifierReserve: UsesVerifierReserve(in.EffectiveQC, in.Role),
		ThreeP:          placement.Is3PQuotaFamily(inferModelFamily("", "", in.RequestedModel)),
		FlashTrust:      in.IsFlashTrustWorker, ThreePExhausted: in.AnthropicFamilyExhausted,
		StrictCrossFamily: in.RequireStrictCrossFamily, CodexCatalog: in.CodexCatalog,
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

func (p memberPinPolicy) fallbackPermittedByPin(codex bool) bool {
	if p.StrictPin || p.ForceStrictNoSpill {
		return false
	}
	if p.ExplicitPin {
		return p.persistedAllowSpillover(codex)
	}
	return true
}

// applyToEligibilityOptions monotonically folds pin and spillover constraints
// into opt; it can only tighten StrictPin/FallbackAllowed.
func (p memberPinPolicy) applyToEligibilityOptions(opt *eligibilityOptions, codex, isFallback bool) {
	if opt == nil {
		return
	}
	if p.StrictPin || p.ForceStrictNoSpill {
		opt.StrictPin = true
	}
	if isFallback {
		opt.IsFallback = true
	}
	if !p.fallbackPermittedByPin(codex) {
		f := false
		opt.FallbackAllowed = &f
	}
}

func isMemberHardPinned(mem *MemberRecord) bool {
	return mem != nil && mem.ExplicitModelPin && !mem.AllowSpillover
}

func applyMemberPinToEligibilityOptions(mem *MemberRecord, opt *eligibilityOptions, codex, isFallback bool) {
	if opt == nil || mem == nil {
		if opt != nil && isFallback {
			opt.IsFallback = true
		}
		return
	}
	p := memberPinPolicy{
		ExplicitPin:    mem.ExplicitModelPin,
		StrictPin:      mem.ExplicitModelPin && !mem.AllowSpillover,
		AllowSpillover: mem.AllowSpillover,
	}
	if p.ExplicitPin && !p.StrictPin && IsWorkerLikeRole(mem.Role) {
		p.SoftWorkerPin = true
	}
	p.applyToEligibilityOptions(opt, codex, isFallback)
}

// evaluateMemberPinPolicyWithEligibility runs evaluateMemberPinPolicy and checks
// the resulting StrictPin/FallbackAllowed facts via fari/model-eligibility/v1.
func evaluateMemberPinPolicyWithEligibility(in memberPinPolicyInput, work modelguide.Work, mem *MemberRecord, task *TaskRecord, opt eligibilityOptions, codex, isFallback bool, names ...string) (memberPinPolicy, model.PinDecision, modelguide.EligibilityDecision, error) {
	p, pinDec, err := evaluateMemberPinPolicy(in)
	if err != nil {
		return memberPinPolicy{}, model.PinDecision{}, modelguide.EligibilityDecision{}, err
	}
	p.applyToEligibilityOptions(&opt, codex, isFallback)
	return p, pinDec, evaluateEligibilityDecision(work, mem, task, opt, names...), nil
}

// resolveSpawnAllowSpilloverWithEligibility requires both the pin policy and
// fari/model-eligibility/v1 to permit a fallback/spillover transition.
func resolveSpawnAllowSpilloverWithEligibility(in spawnCascadeSpillInput, work modelguide.Work, task *TaskRecord, opt eligibilityOptions, names ...string) (bool, modelguide.EligibilityDecision) {
	allow := resolveSpawnAllowSpillover(in)
	if !allow {
		f := false
		opt.FallbackAllowed = &f
	}
	in.Policy.applyToEligibilityOptions(&opt, in.CodexCatalog, true)
	dec := evaluateEligibilityDecision(work, nil, task, opt, names...)
	return allow && dec.Allowed, dec
}
