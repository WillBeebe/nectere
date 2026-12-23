package critic

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic/internal/criticf5"
)

// Reader evaluates an immutable ParsedSnapshot and returns an independent advisory
// vote without side effects, state mutations, or LLM invocations.
type Reader interface {
	ID() string
	Kind() ReaderKind
	Evaluate(ctx context.Context, snap ParsedSnapshot) (ReaderVote, error)
}

// PanelOptions configures a 3-reader conditional voting Panel.
// Pointer-containing fields precede scalar fields.
type PanelOptions struct {
	ModelVersion       string
	Model              PanelModel
	HasCustomModel     bool
	AlwaysConsultThird bool // Offline control arm ONLY; default false invokes 3rd reader only on material disagreement.
}

// Panel coordinates conditional 2-of-3 advisory voting across three strictly
// read-only readers:
//   - Reader 0 (default: deterministic checklist baseline)
//   - Reader 1 (default: calibrated learned primary critic)
//   - Reader 2 (default: independent tie-breaker critic — invoked ONLY on material disagreement)
//
// Pointer-containing fields precede scalar fields.
type Panel struct {
	readers            [3]Reader
	modelVersion       string
	model              PanelModel
	alwaysConsultThird bool
}

var defaultPanel = func() *Panel {
	p, err := NewPanelWithModel(frozenModel, embeddedModelVersion, false)
	if err != nil {
		panic(err)
	}
	return p
}()

// DefaultPanel returns the immutable default conditional 2-of-3 Evidence Critic panel.
func DefaultPanel() *Panel {
	return defaultPanel
}

// NewPanelWithModel builds a conditional 2-of-3 panel backed by the deterministic
// checklist baseline (reader 0), primary learned head (reader 1), and tie-breaker
// learned head (reader 2).
func NewPanelWithModel(m PanelModel, modelVersion string, alwaysConsultThird bool) (*Panel, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	r0 := NewChecklistReader()
	r1, err := NewLearnedReader(m.Primary.Name, ReaderKindLearned, m.Primary)
	if err != nil {
		return nil, err
	}
	r2, err := NewLearnedReader(m.TieBreaker.Name, ReaderKindTieBreaker, m.TieBreaker)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(modelVersion) == "" {
		raw, _ := json.Marshal(m)
		modelVersion = fmt.Sprintf("%x", sha256.Sum256(raw))
	}
	return NewPanel(r0, r1, r2, PanelOptions{
		Model:              m,
		HasCustomModel:     true,
		ModelVersion:       modelVersion,
		AlwaysConsultThird: alwaysConsultThird,
	})
}

// NewPanel constructs a validated 3-reader Panel with custom or wrapped readers.
func NewPanel(r0, r1, r2 Reader, opts PanelOptions) (*Panel, error) {
	if r0 == nil || r1 == nil || r2 == nil {
		return nil, fmt.Errorf("%w: all three readers must be non-nil", ErrInvalidPanel)
	}
	model := frozenModel
	ver := embeddedModelVersion
	if opts.HasCustomModel {
		if err := opts.Model.Validate(); err != nil {
			return nil, err
		}
		model = opts.Model
		ver = opts.ModelVersion
		if strings.TrimSpace(ver) == "" {
			raw, _ := json.Marshal(model)
			ver = fmt.Sprintf("%x", sha256.Sum256(raw))
		}
	} else if strings.TrimSpace(opts.ModelVersion) != "" {
		ver = opts.ModelVersion
	}
	return &Panel{
		readers:            [3]Reader{r0, r1, r2},
		modelVersion:       ver,
		model:              model,
		alwaysConsultThird: opts.AlwaysConsultThird,
	}, nil
}

// Evaluate runs the default conditional 2-of-3 Evidence Critic panel on in.
// Strictly read-only, zero LLM calls, never accepts tasks or replaces witnesses.
func Evaluate(ctx context.Context, in SubmissionInput) (Result, error) {
	return defaultPanel.Evaluate(ctx, in)
}

// EvaluateChecklistOnly runs ONLY the deterministic checklist baseline and returns
// a comparable Result at identical input budget (ReaderCalls == 1).
func EvaluateChecklistOnly(in SubmissionInput) Result {
	res, ok := preflightResult(in, embeddedModelVersion, frozenModel)
	if !ok {
		return res
	}
	snap := buildParsedSnapshot(in, frozenModel)
	vote, err := NewChecklistReader().Evaluate(context.Background(), snap)
	if err != nil {
		return failClosedResult(in, embeddedModelVersion, snap.CheckThreshold, snap.DisagreeDeltaBPS, "reader_error_fail_closed", false)
	}
	return singleReaderResult(snap, vote, embeddedModelVersion)
}

// EvaluateLearnedOnly runs ONLY the primary calibrated learned critic and returns
// a comparable Result at identical input budget (ReaderCalls == 1).
func EvaluateLearnedOnly(in SubmissionInput) Result {
	res, ok := preflightResult(in, embeddedModelVersion, frozenModel)
	if !ok {
		return res
	}
	snap := buildParsedSnapshot(in, frozenModel)
	r1, err := NewLearnedReader(frozenModel.Primary.Name, ReaderKindLearned, frozenModel.Primary)
	if err != nil {
		return failClosedResult(in, embeddedModelVersion, snap.CheckThreshold, snap.DisagreeDeltaBPS, "invalid_model_fail_closed", false)
	}
	vote, err := r1.Evaluate(context.Background(), snap)
	if err != nil {
		return failClosedResult(in, embeddedModelVersion, snap.CheckThreshold, snap.DisagreeDeltaBPS, "reader_error_fail_closed", false)
	}
	return singleReaderResult(snap, vote, embeddedModelVersion)
}

// Evaluate executes conditional 2-of-3 voting across the panel.
// Consistency invariant: partial results after cancellation or reader failure are
// never emitted as pass_advisory or request_check; interruption on any side of a
// reader call boundary fails closed to VerdictAbstain with zero authority granted.
func (p *Panel) Evaluate(ctx context.Context, in SubmissionInput) (Result, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	threshold := resolveThreshold(in, p.model)
	disagreeDelta := resolveDisagreeDelta(in, p.model)

	// Fail closed immediately on pre-cancelled context before invoking any reader.
	if err := ctx.Err(); err != nil {
		return failClosedResult(in, p.modelVersion, threshold, disagreeDelta, "context_canceled", false), err
	}

	// Preflight authority, held-out isolation, validation, and clause presence checks.
	if res, ok := preflightResult(in, p.modelVersion, p.model); !ok {
		return res, nil
	}

	snap := buildParsedSnapshot(in, p.model)

	// Reader 0 (deterministic checklist baseline).
	v0, err := p.readers[0].Evaluate(ctx, snap)
	if err != nil || ctx.Err() != nil {
		if err == nil {
			err = ctx.Err()
		}
		return failClosedResult(in, p.modelVersion, snap.CheckThreshold, snap.DisagreeDeltaBPS, "reader_0_aborted", false), err
	}
	if !validReaderVote(v0) {
		return failClosedResult(in, p.modelVersion, snap.CheckThreshold, snap.DisagreeDeltaBPS, "invalid_reader_vote", false), nil
	}

	// Reader 1 (calibrated learned critic).
	v1, err := p.readers[1].Evaluate(ctx, snap)
	if err != nil || ctx.Err() != nil {
		if err == nil {
			err = ctx.Err()
		}
		return failClosedResult(in, p.modelVersion, snap.CheckThreshold, snap.DisagreeDeltaBPS, "reader_1_aborted", false), err
	}
	if !validReaderVote(v1) {
		return failClosedResult(in, p.modelVersion, snap.CheckThreshold, snap.DisagreeDeltaBPS, "invalid_reader_vote", false), nil
	}

	// Evaluate compiled Fari 2 panel_disagreement policy.
	riskDiff := absDiffU64(v0.RiskBPS, v1.RiskBPS)
	disjoint := areChecksDisjoint(v0, v1)
	disagreeRes, err := CriticPolicyPanelDisagreement(CriticPolicyPanelDisagreementInput{
		VerdictA:         string(v0.Verdict),
		VerdictB:         string(v1.Verdict),
		RiskDiffBps:      riskDiff,
		DisagreeDeltaBps: snap.DisagreeDeltaBPS,
		DisjointChecks:   disjoint,
	})
	if err != nil {
		return failClosedResult(in, p.modelVersion, snap.CheckThreshold, snap.DisagreeDeltaBPS, "disagreement_policy_error", false), nil
	}

	materialDisagree := disagreeRes.InvokeThird == "true"
	needThird := materialDisagree || p.alwaysConsultThird

	votes := make([]ReaderVote, 2, 3)
	votes[0] = v0
	votes[1] = v1
	var thirdVerdict string
	thirdInvoked := false

	if needThird {
		if err := ctx.Err(); err != nil {
			return failClosedResult(in, p.modelVersion, snap.CheckThreshold, snap.DisagreeDeltaBPS, "context_canceled_before_third_reader", false), err
		}
		v2, err := p.readers[2].Evaluate(ctx, snap)
		if err != nil || ctx.Err() != nil {
			if err == nil {
				err = ctx.Err()
			}
			return failClosedResult(in, p.modelVersion, snap.CheckThreshold, snap.DisagreeDeltaBPS, "reader_2_aborted", false), err
		}
		if !validReaderVote(v2) {
			return failClosedResult(in, p.modelVersion, snap.CheckThreshold, snap.DisagreeDeltaBPS, "invalid_reader_vote", false), nil
		}
		votes = append(votes, v2)
		thirdVerdict = string(v2.Verdict)
		thirdInvoked = true
	}

	// Settle 2-of-3 quorum through compiled Fari 2 panel_quorum policy.
	quorumRes, err := CriticPolicyPanelQuorum(CriticPolicyPanelQuorumInput{
		Calls:    uint64(len(votes)),
		VerdictA: string(votes[0].Verdict),
		VerdictB: string(votes[1].Verdict),
		VerdictC: thirdVerdict,
	})
	if err != nil || !Verdict(quorumRes.Verdict).Valid() {
		return failClosedResult(in, p.modelVersion, snap.CheckThreshold, snap.DisagreeDeltaBPS, "quorum_policy_error", false), nil
	}

	finalVerdict := Verdict(quorumRes.Verdict)
	finalRiskBPS := aggregateRiskBPS(votes, finalVerdict)

	// Collect calibrated probability from learned reader votes when available.
	rawProb, calProb := 0.0, 0.0
	learnedRiskBPS := uint64(0)
	for _, v := range votes {
		if v.Kind == ReaderKindLearned || (v.ReaderID != votes[0].ReaderID && v.CalibratedProb > 0) {
			rawProb = v.RawProbability
			calProb = v.CalibratedProb
			learnedRiskBPS = v.RiskBPS
			break
		}
	}
	if learnedRiskBPS == 0 && len(votes) >= 2 {
		learnedRiskBPS = votes[1].RiskBPS
	}

	var missingClauses []MissingClause
	var recommended []CheckRecommendation
	if finalVerdict == VerdictRequestCheck {
		missingClauses = mergeMissingClauses(votes, snap.Checklist.MissingClauses)
		recommended = mergePermittedRecommendations(votes, missingClauses, snap)
	}

	abstained := finalVerdict == VerdictAbstain
	basis := quorumRes.Basis
	if finalVerdict == VerdictPassAdvisory && len(votes) == 2 && votes[0].Basis != "" {
		basis = votes[0].Basis
	} else if finalVerdict == VerdictRequestCheck && len(votes) > 0 && votes[0].Verdict == VerdictRequestCheck && votes[0].Basis != "" {
		basis = votes[0].Basis
	}

	return Result{
		TaskName:           snap.Input.TaskName,
		Stage:              resolveStage(snap.Input.Stage),
		Verdict:            finalVerdict,
		Basis:              basis,
		DisagreementReason: disagreeRes.Basis,
		QuorumBasis:        quorumRes.Basis,
		ModelVersion:       p.modelVersion,
		PolicySHA256:       PolicySHA256(),
		Clauses:            slices.Clone(snap.Clauses),
		MissingClauses:     missingClauses,
		RecommendedChecks:  recommended,
		ReaderVotes:        votes,
		RiskBPS:            finalRiskBPS,
		ChecklistRiskBPS:   snap.Checklist.RiskBPS,
		LearnedRiskBPS:     learnedRiskBPS,
		CoverageBPS:        snap.Checklist.CoverageBPS,
		CheckThresholdBPS:  snap.CheckThreshold,
		DisagreeDeltaBPS:   snap.DisagreeDeltaBPS,
		RawProbability:     rawProb,
		CalibratedProb:     calProb,
		ClauseCount:        len(snap.Clauses),
		SupportedCount:     snap.Checklist.SupportedCount,
		WeakCount:          snap.Checklist.WeakCount,
		MissingCount:       snap.Checklist.MissingCount,
		ReaderCalls:        len(votes),
		ThirdReaderInvoked: thirdInvoked,
		MaterialDisagree:   materialDisagree,
		Abstained:          abstained,
		HeldOutRejected:    false,
		CanAcceptTask:      false,
		CanReplaceWitness:  false,
		UsedLLM:            false,
	}, nil
}

func preflightResult(in SubmissionInput, modelVersion string, m PanelModel) (Result, bool) {
	threshold := resolveThreshold(in, m)
	disagreeDelta := resolveDisagreeDelta(in, m)

	heldOut := DetectHeldOutInput(in)
	if heldOut {
		gateRes, _ := CriticPolicyGate(CriticPolicyGateInput{
			AuthorityMode:     AuthorityModeAdvisoryOnly,
			HeldOutDetected:   true,
			FailClosed:        false,
			ClauseCount:       0,
			RiskBps:           0,
			CheckThresholdBps: threshold,
		})
		basis := gateRes.Basis
		if basis == "" {
			basis = "held_out_forbidden"
		}
		return failClosedResult(in, modelVersion, threshold, disagreeDelta, basis, true), false
	}

	if err := in.Validate(); err != nil || in.Abstain {
		gateRes, _ := CriticPolicyGate(CriticPolicyGateInput{
			AuthorityMode:     AuthorityModeAdvisoryOnly,
			HeldOutDetected:   false,
			FailClosed:        true,
			ClauseCount:       0,
			RiskBps:           0,
			CheckThresholdBps: threshold,
		})
		basis := gateRes.Basis
		if basis == "" {
			basis = "abstain_fail_closed"
		}
		return failClosedResult(in, modelVersion, threshold, disagreeDelta, basis, false), false
	}

	clauses := ParseAcceptanceClauses(in.AcceptanceCriteria)
	if len(clauses) == 0 {
		gateRes, _ := CriticPolicyGate(CriticPolicyGateInput{
			AuthorityMode:     AuthorityModeAdvisoryOnly,
			HeldOutDetected:   false,
			FailClosed:        false,
			ClauseCount:       0,
			RiskBps:           0,
			CheckThresholdBps: threshold,
		})
		basis := gateRes.Basis
		if basis == "" {
			basis = "no_acceptance_clauses"
		}
		return failClosedResult(in, modelVersion, threshold, disagreeDelta, basis, false), false
	}

	return Result{}, true
}

func buildParsedSnapshot(in SubmissionInput, m PanelModel) ParsedSnapshot {
	cloned := cloneInput(in)
	clauses := ParseAcceptanceClauses(cloned.AcceptanceCriteria)
	headings := collectHeadings(cloned)
	permitted := resolvePermittedSet(cloned.PermittedChecks)
	threshold := resolveThreshold(cloned, m)
	disagreeDelta := resolveDisagreeDelta(cloned, m)
	checklist := evaluateChecklistParsed(cloned, clauses, headings, permitted, threshold)

	snap := ParsedSnapshot{
		Input:            cloned,
		Clauses:          clauses,
		Headings:         headings,
		PermittedSet:     permitted,
		Checklist:        checklist,
		CheckThreshold:   threshold,
		DisagreeDeltaBPS: disagreeDelta,
		HeldOutDetected:  false,
	}
	snap.Features = ExtractFeatures(snap)
	return snap
}

func cloneInput(in SubmissionInput) SubmissionInput {
	out := in
	out.ArtifactHeadings = slices.Clone(in.ArtifactHeadings)
	out.EvidenceRefs = slices.Clone(in.EvidenceRefs)
	out.OwnedPaths = slices.Clone(in.OwnedPaths)
	out.PermittedChecks = slices.Clone(in.PermittedChecks)
	if len(in.Receipts) > 0 {
		out.Receipts = make([]ReceiptSummary, len(in.Receipts))
		for i, r := range in.Receipts {
			rCopy := r
			rCopy.CommandArgv = slices.Clone(r.CommandArgv)
			out.Receipts[i] = rCopy
		}
	}
	return out
}

func singleReaderResult(snap ParsedSnapshot, vote ReaderVote, modelVersion string) Result {
	var missing []MissingClause
	var recs []CheckRecommendation
	if vote.Verdict == VerdictRequestCheck {
		missing = slices.Clone(vote.MissingClauses)
		if len(missing) == 0 {
			missing = slices.Clone(snap.Checklist.MissingClauses)
		}
		recs = mergePermittedRecommendations([]ReaderVote{vote}, missing, snap)
	}
	learnedRisk := uint64(0)
	if vote.Kind != ReaderKindChecklist {
		learnedRisk = vote.RiskBPS
	}
	return Result{
		TaskName:          snap.Input.TaskName,
		Stage:             resolveStage(snap.Input.Stage),
		Verdict:           vote.Verdict,
		Basis:             vote.Basis,
		QuorumBasis:       "single_reader",
		ModelVersion:      modelVersion,
		PolicySHA256:      PolicySHA256(),
		Clauses:           slices.Clone(snap.Clauses),
		MissingClauses:    missing,
		RecommendedChecks: recs,
		ReaderVotes:       []ReaderVote{vote},
		RiskBPS:           vote.RiskBPS,
		ChecklistRiskBPS:  snap.Checklist.RiskBPS,
		LearnedRiskBPS:    learnedRisk,
		CoverageBPS:       snap.Checklist.CoverageBPS,
		CheckThresholdBPS: snap.CheckThreshold,
		DisagreeDeltaBPS:  snap.DisagreeDeltaBPS,
		RawProbability:    vote.RawProbability,
		CalibratedProb:    vote.CalibratedProb,
		ClauseCount:       len(snap.Clauses),
		SupportedCount:    snap.Checklist.SupportedCount,
		WeakCount:         snap.Checklist.WeakCount,
		MissingCount:      snap.Checklist.MissingCount,
		ReaderCalls:       1,
		Abstained:         vote.Verdict == VerdictAbstain,
		CanAcceptTask:     false,
		CanReplaceWitness: false,
		UsedLLM:           false,
	}
}

func failClosedResult(in SubmissionInput, modelVersion string, threshold, disagreeDelta uint64, basis string, heldOut bool) Result {
	return Result{
		TaskName:          in.TaskName,
		Stage:             resolveStage(in.Stage),
		Verdict:           VerdictAbstain,
		Basis:             basis,
		ModelVersion:      modelVersion,
		PolicySHA256:      PolicySHA256(),
		CheckThresholdBPS: threshold,
		DisagreeDeltaBPS:  disagreeDelta,
		Abstained:         true,
		HeldOutRejected:   heldOut,
		CanAcceptTask:     false,
		CanReplaceWitness: false,
		UsedLLM:           false,
	}
}

func resolveThreshold(in SubmissionInput, m PanelModel) uint64 {
	return criticf5.ResolveThreshold(in.CheckThresholdBPS, m.Primary.CheckThresholdBPS)
}

func resolveDisagreeDelta(in SubmissionInput, m PanelModel) uint64 {
	return criticf5.ResolveDisagreeDelta(in.DisagreeDeltaBPS, m.DisagreeDeltaBPS)
}

func validReaderVote(v ReaderVote) bool {
	if len(v.Verdict) > 32 {
		return false
	}
	return criticf5.ValidReaderVote(fitCriticUTF8(string(v.Verdict), 32), v.RiskBPS)
}

func absDiffU64(a, b uint64) uint64 {
	return criticf5.AbsDiffU64(a, b)
}

func areChecksDisjoint(a, b ReaderVote) bool {
	na := min(len(a.RecommendedChecks), 16)
	nb := min(len(b.RecommendedChecks), 16)
	ca := make([]string, na)
	for i := 0; i < na; i++ {
		ca[i] = fitCriticUTF8(string(a.RecommendedChecks[i]), 64)
	}
	cb := make([]string, nb)
	for i := 0; i < nb; i++ {
		cb[i] = fitCriticUTF8(string(b.RecommendedChecks[i]), 64)
	}
	return criticf5.AreChecksDisjoint(fitCriticUTF8(string(a.Verdict), 32), fitCriticUTF8(string(b.Verdict), 32), ca, cb)
}

func aggregateRiskBPS(votes []ReaderVote, winner Verdict) uint64 {
	n := min(len(votes), 8)
	verdicts := make([]string, n)
	risks := make([]uint64, n)
	for i := 0; i < n; i++ {
		verdicts[i] = fitCriticUTF8(string(votes[i].Verdict), 32)
		risks[i] = votes[i].RiskBPS
	}
	return criticf5.AggregateRiskBps(verdicts, risks, fitCriticUTF8(string(winner), 32))
}

func mergeMissingClauses(votes []ReaderVote, fallback []MissingClause) []MissingClause {
	seen := make(map[string]bool)
	var out []MissingClause
	add := func(mc MissingClause) {
		if mc.ClauseID == "" || seen[mc.ClauseID] {
			return
		}
		seen[mc.ClauseID] = true
		out = append(out, mc)
	}
	for _, v := range votes {
		for _, mc := range v.MissingClauses {
			add(mc)
		}
	}
	if len(out) == 0 {
		for _, mc := range fallback {
			add(mc)
		}
	}
	slices.SortFunc(out, func(a, b MissingClause) int {
		if a.SeverityBPS != b.SeverityBPS {
			if a.SeverityBPS > b.SeverityBPS {
				return -1
			}
			return 1
		}
		return a.ClauseIndex - b.ClauseIndex
	})
	return out
}

func mergePermittedRecommendations(votes []ReaderVote, missing []MissingClause, snap ParsedSnapshot) []CheckRecommendation {
	seen := make(map[CheckKind]bool)
	var out []CheckRecommendation

	add := func(ck CheckKind, clauseID, reason string) {
		if ck == "" || seen[ck] {
			return
		}
		if !snap.PermittedSet[ck] || !IsCheckPermitted(ck) {
			return
		}
		seen[ck] = true
		out = append(out, CheckRecommendation{
			Kind:        ck,
			ClauseID:    clauseID,
			Reason:      reason,
			CommandHint: advisoryCommandHint(ck, snap.Input.OwnedPaths),
			Priority:    len(out) + 1,
			Permitted:   true,
		})
	}

	// First surface clause-anchored recommendations from missing clauses.
	for _, mc := range missing {
		add(mc.RecommendedCheck, mc.ClauseID, string(mc.GapReason))
	}
	// Then include any additional permitted check recommendations from readers supporting request_check.
	for _, v := range votes {
		if v.Verdict != VerdictRequestCheck {
			continue
		}
		for _, ck := range v.RecommendedChecks {
			add(ck, "", v.Basis)
		}
	}
	return out
}
