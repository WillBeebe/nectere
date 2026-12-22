package training

import (
	"fmt"
	"slices"
	"strings"
)

// ValidateCleanText rejects host paths, email identifiers, raw swarm IDs,
// transcript/prompt markers, and control bytes so training data remains clean
// and public-safe.
func ValidateCleanText(field, text string) error {
	if len(text) > 1024 {
		return fmt.Errorf("%w: %s exceeds 1024 bytes", ErrPublicSafetyViolation, field)
	}
	for i := 0; i < len(text); i++ {
		if text[i] < 0x20 && text[i] != '\n' && text[i] != '\t' {
			return fmt.Errorf("%w: %s contains control character", ErrPublicSafetyViolation, field)
		}
	}
	lower := strings.ToLower(text)
	for _, forbidden := range []string{
		"/usr/", "/home/", "/users/", "/var/", "/tmp/", "/etc/", `c:\`,
		"swm-", "prompt:", "transcript:",
	} {
		if strings.Contains(lower, forbidden) {
			return fmt.Errorf("%w: %s contains forbidden token %q", ErrPublicSafetyViolation, field, forbidden)
		}
	}
	if containsEmailPattern(text) {
		return fmt.Errorf("%w: %s contains email-like identifier", ErrPublicSafetyViolation, field)
	}
	return nil
}

func containsEmailPattern(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] != '@' || i == 0 || i+3 >= len(s) {
			continue
		}
		if !isIdentChar(s[i-1]) {
			continue
		}
		rest := s[i+1:]
		dot := strings.IndexByte(rest, '.')
		if dot > 0 && dot+1 < len(rest) && isIdentChar(rest[0]) && isIdentChar(rest[dot+1]) {
			return true
		}
	}
	return false
}

func isIdentChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
		(c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.'
}

func isSelfCertifiedRole(outcome *IndependentOutcomeStage, authorID string) bool {
	if outcome == nil {
		return false
	}
	role := strings.ToLower(strings.TrimSpace(outcome.WitnessRole))
	if role != "witness" && role != "verifier" && role != "independent_evaluator" {
		return true
	}
	wid := strings.TrimSpace(outcome.WitnessID)
	if wid == "" {
		return true
	}
	if strings.TrimSpace(authorID) != "" && wid == strings.TrimSpace(authorID) {
		return true
	}
	return false
}

func isUnappliedSelfCredit(rec ExposureRecord) bool {
	if rec.Proposal == nil || rec.Exposure == nil || rec.Outcome == nil {
		return false
	}
	proposed := strings.ToLower(strings.TrimSpace(rec.Proposal.ProposedAction))
	applied := strings.ToLower(strings.TrimSpace(rec.Exposure.AppliedAction))
	claimed := strings.ToLower(strings.TrimSpace(rec.Outcome.TargetActionClaim))

	// Reject explicit retrospective target overrides claiming an unapplied action
	// (e.g. proposal/exposure="keep", target_action_claim="escalate" or "frontier_heavy").
	if claimed != "" && claimed != applied {
		return true
	}
	// Reject crediting a proposal that was overridden before execution unless the
	// record explicitly grades ActualExposure rather than self-crediting Proposal.
	if !rec.Exposure.AppliedPrediction && proposed == claimed && claimed != "" && proposed != applied {
		return true
	}
	return false
}

func isHindsightSourceString(src string) bool {
	switch strings.ToLower(strings.TrimSpace(src)) {
	case "hindsight", "retrospective", "post_hoc_escalation", "inferred_from_failure",
		"self_credit", "author_self", "predicted_action":
		return true
	default:
		return false
	}
}

// ClassifyOutcome evaluates compiled Fari retry_defect_classify and enforces strict
// consistency between independent witness rejection and operational/infra recovery.
func ClassifyOutcome(o IndependentOutcomeStage) (OutcomeClassification, error) {
	if !o.RetryReason.Valid() {
		return OutcomeClassification{}, fmt.Errorf("%w: unknown retry_reason %q", ErrInvalidRecord, o.RetryReason)
	}
	if o.AcceptedGeneration < 1 {
		return OutcomeClassification{}, fmt.Errorf("%w: accepted_generation must be >= 1, got %d", ErrInvalidRecord, o.AcceptedGeneration)
	}
	res, err := TrainingPolicyRetryDefectClassify(TrainingPolicyRetryDefectClassifyInput{
		RetryReason:         exactASCII(string(o.RetryReason)),
		IndependentRejected: o.IndependentRejected,
		FirstGenAccepted:    o.FirstGenAccepted,
		ClaimedDefect:       o.DefectObserved || o.ReworkObserved,
	})
	if err != nil {
		return OutcomeClassification{}, fmt.Errorf("%w: fari retry_defect_classify: %v", ErrInvalidRecord, err)
	}
	switch res.CountsAsDefect {
	case "true":
		return OutcomeClassification{
			Category:       res.Category,
			Basis:          res.Basis,
			CountsAsDefect: true,
		}, nil
	case "false":
		return OutcomeClassification{
			Category:       res.Category,
			Basis:          res.Basis,
			CountsAsDefect: false,
		}, nil
	default:
		if res.Category == "mislabel_infra_as_defect" {
			return OutcomeClassification{}, fmt.Errorf("%w: retry_reason=%q without independent witness rejection (%s)",
				ErrInfraRetryMislabel, o.RetryReason, res.Basis)
		}
		return OutcomeClassification{}, fmt.Errorf("%w: outcome classification invalid (%s: %s)",
			ErrInvalidRecord, res.Category, res.Basis)
	}
}

// ValidateRecord checks structural completeness, zero hindsight self-credit,
// independent witness attribution, pre-claim/finite feature invariants, and
// compiled Fari exposure_record_admissible admission.
func ValidateRecord(rec ExposureRecord, duplicateTask, hasExplicitRootWeight bool) (OutcomeClassification, error) {
	if strings.TrimSpace(rec.RootID) == "" || strings.TrimSpace(rec.TaskID) == "" {
		return OutcomeClassification{}, fmt.Errorf("%w: root_id and task_id are required", ErrInvalidRecord)
	}

	textFields := []struct {
		name string
		val  string
	}{
		{"root_id", rec.RootID},
		{"task_id", rec.TaskID},
		{"task_author_id", rec.TaskAuthorID},
		{"cost_tier", rec.CostTier},
	}
	if rec.Proposal != nil {
		textFields = append(textFields,
			struct{ name, val string }{"proposal.proposal_id", rec.Proposal.ProposalID},
			struct{ name, val string }{"proposal.model_version", rec.Proposal.ModelVersion},
			struct{ name, val string }{"proposal.proposed_action", rec.Proposal.ProposedAction},
			struct{ name, val string }{"proposal.abstain_reason", rec.Proposal.AbstainReason},
		)
	}
	if rec.Arbitration != nil {
		textFields = append(textFields,
			struct{ name, val string }{"arbitration.arbitration_id", rec.Arbitration.ArbitrationID},
			struct{ name, val string }{"arbitration.arbitrated_action", rec.Arbitration.ArbitratedAction},
			struct{ name, val string }{"arbitration.override_reason", rec.Arbitration.OverrideReason},
			struct{ name, val string }{"arbitration.gate_basis", rec.Arbitration.GateBasis},
		)
	}
	if rec.Exposure != nil {
		textFields = append(textFields,
			struct{ name, val string }{"actual_exposure.exposure_id", rec.Exposure.ExposureID},
			struct{ name, val string }{"actual_exposure.applied_action", rec.Exposure.AppliedAction},
			struct{ name, val string }{"actual_exposure.applied_effort", rec.Exposure.AppliedEffort},
		)
	}
	if rec.Outcome != nil {
		textFields = append(textFields,
			struct{ name, val string }{"outcome.outcome_id", rec.Outcome.OutcomeID},
			struct{ name, val string }{"outcome.witness_id", rec.Outcome.WitnessID},
			struct{ name, val string }{"outcome.witness_role", rec.Outcome.WitnessRole},
			struct{ name, val string }{"outcome.label_source", rec.Outcome.LabelSource},
			struct{ name, val string }{"outcome.target_action_claim", rec.Outcome.TargetActionClaim},
		)
	}
	for _, tf := range textFields {
		if tf.val != "" {
			if err := ValidateCleanText(tf.name, tf.val); err != nil {
				return OutcomeClassification{}, err
			}
		}
	}

	hasProposal := rec.Proposal != nil &&
		strings.TrimSpace(rec.Proposal.ProposalID) != "" &&
		strings.TrimSpace(rec.Proposal.ProposedAction) != "" &&
		rec.Proposal.Cogito.Valid()
	hasArbitration := rec.Arbitration != nil &&
		strings.TrimSpace(rec.Arbitration.ArbitrationID) != "" &&
		strings.TrimSpace(rec.Arbitration.ArbitratedAction) != ""
	hasExposure := rec.Exposure != nil &&
		strings.TrimSpace(rec.Exposure.ExposureID) != "" &&
		strings.TrimSpace(rec.Exposure.AppliedAction) != ""
	hasOutcome := rec.Outcome != nil &&
		strings.TrimSpace(rec.Outcome.OutcomeID) != "" &&
		strings.TrimSpace(rec.Outcome.LabelSource) != ""

	hindsightSelf := rec.Outcome != nil && (rec.Outcome.HindsightSynthesized || isHindsightSourceString(rec.Outcome.LabelSource))
	unappliedSelf := isUnappliedSelfCredit(rec)
	selfCert := isSelfCertifiedRole(rec.Outcome, rec.TaskAuthorID)
	heldOut := rec.Outcome != nil && rec.Outcome.HeldOutReferenced
	labelSrc := ""
	if rec.Outcome != nil {
		labelSrc = strings.ToLower(strings.TrimSpace(rec.Outcome.LabelSource))
	}

	gate, err := TrainingPolicyExposureRecordAdmissible(TrainingPolicyExposureRecordAdmissibleInput{
		HasProposal:           hasProposal,
		HasArbitration:        hasArbitration,
		HasActualExposure:     hasExposure,
		HasIndependentOutcome: hasOutcome,
		HindsightSelfCredit:   hindsightSelf,
		UnappliedSelfCredit:   unappliedSelf,
		LabelSource:           exactASCII(labelSrc),
		SelfCertified:         selfCert,
		HeldOutLeaked:         heldOut,
		DuplicateTask:         duplicateTask,
		HasRootWeight:         hasExplicitRootWeight,
	})
	if err != nil {
		return OutcomeClassification{}, fmt.Errorf("%w: fari exposure_record_admissible: %v", ErrInvalidRecord, err)
	}
	if gate.Allow != "true" {
		switch gate.Basis {
		case "reject_hindsight_self_credit", "reject_unapplied_self_credit":
			return OutcomeClassification{}, fmt.Errorf("%w: (%s/%s) %s", ErrHindsightSelfCredit, rec.RootID, rec.TaskID, gate.Basis)
		case "reject_self_certified_outcome":
			return OutcomeClassification{}, fmt.Errorf("%w: (%s/%s) %s", ErrSelfCertifiedOutcome, rec.RootID, rec.TaskID, gate.Basis)
		case "reject_held_out_leak":
			return OutcomeClassification{}, fmt.Errorf("%w: (%s/%s) %s", ErrHeldOutLeak, rec.RootID, rec.TaskID, gate.Basis)
		case "reject_duplicate_task_grade":
			return OutcomeClassification{}, fmt.Errorf("%w: (%s/%s) %s", ErrDuplicateTaskGrade, rec.RootID, rec.TaskID, gate.Basis)
		case "reject_missing_proposal", "reject_missing_arbitration", "reject_missing_actual_exposure", "reject_missing_independent_outcome":
			return OutcomeClassification{}, fmt.Errorf("%w: (%s/%s) %s", ErrMissingChainStage, rec.RootID, rec.TaskID, gate.Basis)
		case "reject_missing_root_weight":
			return OutcomeClassification{}, fmt.Errorf("%w: (%s/%s) %s", ErrInvalidRootWeight, rec.RootID, rec.TaskID, gate.Basis)
		default:
			return OutcomeClassification{}, fmt.Errorf("%w: (%s/%s) %s", ErrInvalidRecord, rec.RootID, rec.TaskID, gate.Basis)
		}
	}

	if !rec.Proposal.PreClaimOnly {
		return OutcomeClassification{}, fmt.Errorf("%w: (%s/%s) proposal must be strictly pre_claim_only", ErrInvalidRecord, rec.RootID, rec.TaskID)
	}
	if len(rec.Proposal.Features) == 0 || len(rec.Proposal.Features) > MaxFeatureDim {
		return OutcomeClassification{}, fmt.Errorf("%w: (%s/%s) invalid feature count %d", ErrInvalidRecord, rec.RootID, rec.TaskID, len(rec.Proposal.Features))
	}
	for i, fv := range rec.Proposal.Features {
		if isInvalidFloat(fv) {
			return OutcomeClassification{}, fmt.Errorf("%w: (%s/%s) feature[%d] is non-finite", ErrInvalidRecord, rec.RootID, rec.TaskID, i)
		}
	}
	if isInvalidFloat(rec.Proposal.RawProbability) || rec.Proposal.RawProbability < 0 || rec.Proposal.RawProbability > 1 ||
		isInvalidFloat(rec.Proposal.CalibratedProb) || rec.Proposal.CalibratedProb < 0 || rec.Proposal.CalibratedProb > 1 ||
		rec.Proposal.RiskBPS > 10000 {
		return OutcomeClassification{}, fmt.Errorf("%w: (%s/%s) invalid proposal probability or risk_bps", ErrInvalidRecord, rec.RootID, rec.TaskID)
	}
	if rec.Exposure.AttemptCount < 1 || rec.Exposure.DurationMS < 0 {
		return OutcomeClassification{}, fmt.Errorf("%w: (%s/%s) invalid attempt_count or duration_ms", ErrInvalidRecord, rec.RootID, rec.TaskID)
	}
	if !rec.Arbitration.Overridden &&
		strings.TrimSpace(rec.Arbitration.ArbitratedAction) != strings.TrimSpace(rec.Proposal.ProposedAction) {
		return OutcomeClassification{}, fmt.Errorf("%w: (%s/%s) arbitrated_action differs from proposed_action without overridden=true",
			ErrInvalidRecord, rec.RootID, rec.TaskID)
	}
	if rec.Exposure.AppliedPrediction &&
		strings.TrimSpace(rec.Exposure.AppliedAction) != strings.TrimSpace(rec.Arbitration.ArbitratedAction) {
		return OutcomeClassification{}, fmt.Errorf("%w: (%s/%s) applied_prediction=true requires applied_action == arbitrated_action",
			ErrHindsightSelfCredit, rec.RootID, rec.TaskID)
	}

	return ClassifyOutcome(*rec.Outcome)
}

// PrepareTrainingSet validates ds, enforces 1 grade per task, rejects hindsight
// self-credit and operational-retry mislabeling, and applies explicit root weighting.
func PrepareTrainingSet(ds Dataset) (TrainingSet, error) {
	if ds.SchemaVersion != SchemaVersion {
		return TrainingSet{}, fmt.Errorf("%w: unsupported schema_version %q (want %q)", ErrInvalidRecord, ds.SchemaVersion, SchemaVersion)
	}
	if ds.DatasetID != "" {
		if err := ValidateCleanText("dataset_id", ds.DatasetID); err != nil {
			return TrainingSet{}, err
		}
	}
	if !ds.WeightScheme.Valid() {
		return TrainingSet{}, fmt.Errorf("%w: unknown root weight scheme %q", ErrInvalidRootWeight, ds.WeightScheme)
	}
	if len(ds.Records) == 0 {
		return TrainingSet{}, fmt.Errorf("%w: dataset has zero records", ErrInvalidRecord)
	}

	// Count tasks per root first and validate explicit root weight consistency.
	rootTaskCounts := make(map[string]int)
	explicitFromRecords := make(map[string]float64)
	seenTasks := make(map[TaskKey]struct{}, len(ds.Records))

	for i, rec := range ds.Records {
		rootID := strings.TrimSpace(rec.RootID)
		taskID := strings.TrimSpace(rec.TaskID)
		if rootID == "" || taskID == "" {
			return TrainingSet{}, fmt.Errorf("%w: record[%d] requires root_id and task_id", ErrInvalidRecord, i)
		}
		key := TaskKey{RootID: rootID, TaskID: taskID}
		if _, dup := seenTasks[key]; dup {
			return TrainingSet{}, fmt.Errorf("%w: duplicate task grade (%s/%s) at record[%d]", ErrDuplicateTaskGrade, rootID, taskID, i)
		}
		seenTasks[key] = struct{}{}
		rootTaskCounts[rootID]++

		if rec.ExplicitRootWeight != 0 {
			if isInvalidFloat(rec.ExplicitRootWeight) || rec.ExplicitRootWeight <= 0 {
				return TrainingSet{}, fmt.Errorf("%w: record[%d] (%s/%s) has invalid explicit_root_weight %v",
					ErrInvalidRootWeight, i, rootID, taskID, rec.ExplicitRootWeight)
			}
			if prev, exists := explicitFromRecords[rootID]; exists && prev != rec.ExplicitRootWeight {
				return TrainingSet{}, fmt.Errorf("%w: conflicting explicit_root_weight on root %q (%v vs %v)",
					ErrInvalidRootWeight, rootID, prev, rec.ExplicitRootWeight)
			}
			explicitFromRecords[rootID] = rec.ExplicitRootWeight
		}
	}

	// Resolve root weights explicitly before Fari record admission.
	rootWeights := make(map[string]float64, len(rootTaskCounts))
	for rootID, count := range rootTaskCounts {
		var w float64
		switch ds.WeightScheme {
		case RootWeightEqualPerRoot:
			w = 1.0
		case RootWeightUniformTask:
			w = float64(count)
		case RootWeightExplicitMap:
			if mW, ok := ds.RootWeights[rootID]; ok {
				w = mW
			} else if rW, ok := explicitFromRecords[rootID]; ok {
				w = rW
			} else {
				return TrainingSet{}, fmt.Errorf("%w: missing explicit root weight for %q", ErrInvalidRootWeight, rootID)
			}
		}
		if isInvalidFloat(w) || w <= 0 {
			return TrainingSet{}, fmt.Errorf("%w: non-positive root weight %v for %q", ErrInvalidRootWeight, w, rootID)
		}
		if mW, ok := ds.RootWeights[rootID]; ok && (isInvalidFloat(mW) || mW <= 0) {
			return TrainingSet{}, fmt.Errorf("%w: invalid root_weights[%q]=%v", ErrInvalidRootWeight, rootID, mW)
		}
		rootWeights[rootID] = w
	}

	weighted := make([]WeightedRecord, 0, len(ds.Records))
	summaryMap := make(map[string]*RootSummary, len(rootTaskCounts))
	var totalWeight, totalDefectWeight float64
	var totalDefects, totalOpsRetries int

	for _, rec := range ds.Records {
		rootID := strings.TrimSpace(rec.RootID)
		rootW := rootWeights[rootID]
		cls, err := ValidateRecord(rec, false, rootW > 0 && !isInvalidFloat(rootW))
		if err != nil {
			return TrainingSet{}, err
		}

		nRoot := rootTaskCounts[rootID]
		taskW := rootW / float64(nRoot)
		if isInvalidFloat(taskW) || taskW <= 0 {
			return TrainingSet{}, fmt.Errorf("%w: computed invalid task weight for (%s/%s)", ErrInvalidRootWeight, rootID, rec.TaskID)
		}

		defectTarget := 0.0
		if cls.CountsAsDefect {
			defectTarget = 1.0
			totalDefectWeight += taskW
			totalDefects++
		}
		if rec.Outcome.RetryReason.IsOperationalRetry() && !cls.CountsAsDefect {
			totalOpsRetries++
		}
		totalWeight += taskW

		rs, ok := summaryMap[rootID]
		if !ok {
			rs = &RootSummary{
				RootID:     rootID,
				RootWeight: rootW,
			}
			summaryMap[rootID] = rs
		}
		rs.TaskCount++
		switch {
		case cls.CountsAsDefect:
			rs.WitnessDefectCount++
		case rec.Outcome.RetryReason.IsOperationalRetry():
			rs.OperationalRetryCount++
		default:
			rs.CleanFirstGenCount++
		}

		weighted = append(weighted, WeightedRecord{
			Classification: cls,
			Record:         rec.Clone(),
			TaskWeight:     taskW,
			RootWeight:     rootW,
			DefectTarget:   defectTarget,
			RootTaskCount:  nRoot,
		})
	}

	summaries := make([]RootSummary, 0, len(summaryMap))
	for _, rs := range summaryMap {
		summaries = append(summaries, *rs)
	}
	slices.SortFunc(summaries, func(a, b RootSummary) int {
		return strings.Compare(a.RootID, b.RootID)
	})

	return TrainingSet{
		DatasetID:               DefaultDatasetID(ds.DatasetID),
		PolicySHA256:            PolicySourceSHA256(),
		WeightScheme:            ds.WeightScheme,
		Records:                 weighted,
		RootSummaries:           summaries,
		TotalWeight:             totalWeight,
		TotalDefectWeight:       totalDefectWeight,
		TotalWitnessDefects:     totalDefects,
		TotalOperationalRetries: totalOpsRetries,
	}, nil
}
