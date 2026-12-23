package taperreplay

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/scripttools/sqliteutil"
	"github.com/WillBeebe/nectere/v2/internal/scripttools/taperpolicy"
)

const (
	SRMAlpha             = 0.001
	RuleOfThree5PctMinN  = 60
	RuleOfThree1PctMinN  = 300
)

var costInvalidNoteTokens = map[string]struct{}{
	"cost_unavailable":      {},
	"zero_cost":             {},
	"pricing_unavailable":   {},
	"unbilled":              {},
	"remote_unbilled":       {},
	"excluded_cost_invalid": {},
}

// Options configures a taper replay & hook calibration audit.
type Options struct {
	DBPath               string
	ExpectedTreatmentPct float64
	ProfilePath          string
	StrictCostValid      bool
}

// CohortIsolationReport summarizes cross-category contamination findings.
type CohortIsolationReport struct {
	ViolationCount int      `json:"violation_count"`
	Violations     []string `json:"violations,omitempty"`
}

// ArmSummary summarizes trial outcomes and cost-valid distributions for one arm.
type ArmSummary struct {
	Arm                       string   `json:"arm"`
	NTotal                    int      `json:"n_total"`
	NAccepted                 int      `json:"n_accepted"`
	AcceptRatePct             *float64 `json:"accept_rate_pct"`
	NGen1Accepted             int      `json:"n_gen1_accepted"`
	Gen1AcceptRatePct         *float64 `json:"gen1_accept_rate_pct"`
	NDissentAwareGen1Accepted int      `json:"n_dissent_aware_gen1_accepted"`
	DissentAwareGen1Pct       *float64 `json:"dissent_aware_gen1_accept_rate_pct"`
	NCostValid                int      `json:"n_cost_valid"`
	NCostExcluded             int      `json:"n_cost_excluded"`
	CostExclusionReasons      []string `json:"cost_exclusion_reasons,omitempty"`
	MeanCostUSD               *float64 `json:"mean_cost_usd"`
	TrimmedMeanCostUSD        *float64 `json:"trimmed_mean_cost_usd"`
	MedianCostUSD             *float64 `json:"median_cost_usd"`
	P90CostUSD                *float64 `json:"p90_cost_usd"`
	MeanTokens                *float64 `json:"mean_tokens"`
	MeanCalls                 *float64 `json:"mean_calls"`
	DeltaAcceptPP             *float64 `json:"delta_accept_pp,omitempty"`
	DeltaGen1AcceptPP         *float64 `json:"delta_gen1_accept_pp,omitempty"`
	CostSavedPct              *float64 `json:"cost_saved_pct,omitempty"`
}

// SRMResult summarizes a two-arm Sample Ratio Mismatch test.
type SRMResult struct {
	ControlN           int     `json:"control_n"`
	TreatmentN         int     `json:"treatment_n"`
	ExpectedTreatPct   float64 `json:"expected_treatment_pct"`
	Chi2               float64 `json:"chi2"`
	PValue             float64 `json:"p_value"`
	SRMDetected        bool    `json:"srm_detected"`
}

// CohortGroupReport summarizes all arms within one (experiment_id, category, checkpoint_group).
type CohortGroupReport struct {
	ExperimentID    string                `json:"experiment_id"`
	Category        string                `json:"category"`
	CheckpointGroup string                `json:"checkpoint_group"`
	CohortType      string                `json:"cohort_type"`
	Isolation       CohortIsolationReport `json:"isolation"`
	SRM             *SRMResult            `json:"srm,omitempty"`
	Arms            map[string]*ArmSummary `json:"arms"`
}

// HookGroupSummary summarizes per-(hook, swarm_id, source, model_arm, model) calibration.
type HookGroupSummary struct {
	Hook                  string   `json:"hook"`
	SwarmID               string   `json:"swarm_id"`
	Source                string   `json:"source"`
	ModelArm              string   `json:"model_arm"`
	Model                 string   `json:"model"`
	NTotal                int      `json:"n_total"`
	NErrors               int      `json:"n_errors"`
	NBlocked              int      `json:"n_blocked"`
	NActualLabeled        int      `json:"n_actual_labeled"`
	NBaselineOnly         int      `json:"n_baseline_only"`
	NUnlabeled            int      `json:"n_unlabeled"`
	ActualAccuracyPct     *float64 `json:"actual_accuracy_pct"`
	Brier                 *float64 `json:"brier"`
	BaselineAgreementPct  *float64 `json:"baseline_agreement_pct"`
}

// HookRollupSummary aggregates hook calibration across swarms.
type HookRollupSummary struct {
	Hook                   string   `json:"hook"`
	Source                 string   `json:"source"`
	ModelArm               string   `json:"model_arm"`
	Model                  string   `json:"model"`
	SwarmCount             int      `json:"swarm_count"`
	LabeledSwarmCount      int      `json:"labeled_swarm_count"`
	NActualLabeled         int      `json:"n_actual_labeled"`
	NBaselineOnly          int      `json:"n_baseline_only"`
	MacroActualAccuracyPct *float64 `json:"macro_actual_accuracy_pct"`
	PooledActualAccPct     *float64 `json:"pooled_actual_accuracy_pct"`
	PooledBrier            *float64 `json:"pooled_brier"`
}

// HookCalibrationReport holds per-group and rolled-up hook calibration stats.
type HookCalibrationReport struct {
	Groups               []HookGroupSummary  `json:"groups"`
	RollupByHookAndModel []HookRollupSummary `json:"rollup_by_hook_and_model"`
}

// CheapTierBucket summarizes descriptive rank-1 / cheap-tier baseline outcomes + rule-of-three bounds.
type CheapTierBucket struct {
	Name                        string   `json:"name"`
	N                           int      `json:"n"`
	AcceptRatePct               *float64 `json:"accept_rate_pct"`
	DissentAwareGen1AcceptPct   *float64 `json:"dissent_aware_gen1_accept_rate_pct"`
	RuleOfThreeUpper95FailPct   *float64 `json:"rule_of_three_upper_95_failure_pct"`
	RuleOfThreeStatus           string   `json:"rule_of_three_status"`
	Warnings                    []string `json:"warnings"`
}

// CheapTierBaselineReport holds descriptive cheap-tier / rank-1 summaries.
type CheapTierBaselineReport struct {
	DescriptiveOnly bool                       `json:"descriptive_only"`
	Buckets         map[string]CheapTierBucket `json:"buckets"`
}

// Report is the top-level taper replay & calibration report.
type Report struct {
	SchemaVersion      string                  `json:"schema_version"`
	DBPath             string                  `json:"db_path"`
	ProfileSource      string                  `json:"profile_source"`
	HasTaperTrials     bool                    `json:"has_taper_trials"`
	HasCostValidCol    bool                    `json:"has_cost_valid_column"`
	StrictCostValid    bool                    `json:"strict_cost_valid"`
	Cohorts            []CohortGroupReport     `json:"cohorts"`
	IsolationViolations int                    `json:"isolation_violations"`
	HookCalibration    HookCalibrationReport   `json:"hook_calibration"`
	CheapTierBaseline  CheapTierBaselineReport `json:"cheap_tier_baseline"`
}

// AnalyzeDB opens dbPath read-only and produces a full taper replay & hook calibration report.
func AnalyzeDB(opts Options) (Report, error) {
	if opts.ExpectedTreatmentPct <= 0 || opts.ExpectedTreatmentPct >= 100 {
		opts.ExpectedTreatmentPct = 50.0
	}
	db, err := sqliteutil.OpenReadOnly(opts.DBPath)
	if err != nil {
		return Report{}, err
	}
	defer db.Close()

	report, err := AnalyzeConnection(db, opts)
	if err != nil {
		return Report{}, err
	}
	report.DBPath = opts.DBPath
	return report, nil
}

// AnalyzeConnection analyzes an already-open read-only SQLite connection.
func AnalyzeConnection(db *sql.DB, opts Options) (Report, error) {
	idx := taperpolicy.LoadProfileIndex(opts.ProfilePath)
	if opts.ExpectedTreatmentPct <= 0 || opts.ExpectedTreatmentPct >= 100 {
		opts.ExpectedTreatmentPct = 50.0
	}
	report := Report{
		SchemaVersion:   "nectere.taper_replay_audit/v1",
		ProfileSource:   idx.Source,
		StrictCostValid: opts.StrictCostValid,
		Cohorts:         make([]CohortGroupReport, 0),
		HookCalibration: HookCalibrationReport{
			Groups:               make([]HookGroupSummary, 0),
			RollupByHookAndModel: make([]HookRollupSummary, 0),
		},
		CheapTierBaseline: CheapTierBaselineReport{
			DescriptiveOnly: true,
			Buckets:         make(map[string]CheapTierBucket),
		},
	}

	hasTrials, err := sqliteutil.HasTable(db, "jev_taper_trials")
	if err != nil {
		return report, err
	}
	report.HasTaperTrials = hasTrials

	var trialRows []map[string]any
	if hasTrials {
		cols, err := sqliteutil.TableColumns(db, "jev_taper_trials")
		if err != nil {
			return report, err
		}
		report.HasCostValidCol = sqliteutil.HasColumn(cols, "cost_valid")
		trialRows, err = sqliteutil.QueryMaps(db, "SELECT * FROM jev_taper_trials ORDER BY created_at_ns, trial_id")
		if err != nil {
			return report, err
		}
	}

	analyzeTaperCohorts(trialRows, idx, opts, &report)
	if err := analyzeHookCalibration(db, idx, &report); err != nil {
		return report, err
	}
	analyzeCheapTierBaselines(trialRows, idx, &report)
	return report, nil
}

func analyzeTaperCohorts(rows []map[string]any, idx *taperpolicy.ProfileModelIndex, opts Options, report *Report) {
	type cohortKey struct {
		expID   string
		cat     string
		cpGroup string
	}
	grouped := make(map[cohortKey][]map[string]any)
	for _, r := range rows {
		k := cohortKey{
			expID:   sqliteutil.Str(r, "experiment_id"),
			cat:     sqliteutil.Str(r, "category"),
			cpGroup: sqliteutil.Str(r, "checkpoint_group"),
		}
		grouped[k] = append(grouped[k], r)
	}
	keys := make([]cohortKey, 0, len(grouped))
	for k := range grouped {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].expID != keys[j].expID {
			return keys[i].expID < keys[j].expID
		}
		if keys[i].cat != keys[j].cat {
			return keys[i].cat < keys[j].cat
		}
		return keys[i].cpGroup < keys[j].cpGroup
	})

	for _, k := range keys {
		cRows := grouped[k]
		iso := ValidateTaperTrialIsolation(cRows, idx)
		report.IsolationViolations += iso.ViolationCount

		byArm := make(map[string][]map[string]any)
		for _, r := range cRows {
			arm := strings.ToLower(sqliteutil.Str(r, "arm"))
			if arm == "" {
				arm = "unknown"
			}
			byArm[arm] = append(byArm[arm], r)
		}
		arms := make(map[string]*ArmSummary, len(byArm))
		for arm, armRows := range byArm {
			s := SummarizeTaperArm(arm, armRows, report.HasCostValidCol, opts.StrictCostValid)
			arms[arm] = &s
		}

		var srm *SRMResult
		ctrlArm := arms["control"]
		treatArm := arms["treatment"]
		if ctrlArm != nil && treatArm != nil {
			chi2, p, det := sqliteutil.ComputeTwoArmSRM(ctrlArm.NTotal, treatArm.NTotal, opts.ExpectedTreatmentPct, SRMAlpha)
			srm = &SRMResult{
				ControlN:         ctrlArm.NTotal,
				TreatmentN:       treatArm.NTotal,
				ExpectedTreatPct: opts.ExpectedTreatmentPct,
				Chi2:             chi2,
				PValue:           p,
				SRMDetected:      det,
			}
			applyControlDeltas(treatArm, ctrlArm)
		}

		cohortType := "thinking_only"
		if taperpolicy.IsModelTierGroup(k.cpGroup) || k.cat == "cross_model" {
			cohortType = "model_tier"
		}
		report.Cohorts = append(report.Cohorts, CohortGroupReport{
			ExperimentID:    k.expID,
			Category:        k.cat,
			CheckpointGroup: k.cpGroup,
			CohortType:      cohortType,
			Isolation:       iso,
			SRM:             srm,
			Arms:            arms,
		})
	}
}

// ValidateTaperTrialIsolation checks category/checkpoint-group isolation across trial switches.
func ValidateTaperTrialIsolation(rows []map[string]any, idx *taperpolicy.ProfileModelIndex) CohortIsolationReport {
	var out CohortIsolationReport
	for _, r := range rows {
		trialID := sqliteutil.Str(r, "trial_id")
		cat := strings.ToLower(sqliteutil.Str(r, "category"))
		cpGroup := strings.ToLower(sqliteutil.Str(r, "checkpoint_group"))
		models := collectTrialModels(r)
		ranks := make(map[int]struct{})
		checkpoints := make(map[string]struct{})
		for _, m := range models {
			info := taperpolicy.ClassifyModelRank(m, idx)
			if info.Rank > 0 {
				ranks[info.Rank] = struct{}{}
			}
			baseCP, _, _ := taperpolicy.DetectThinkingCheckpoint(info.Checkpoint)
			if baseCP != "" {
				checkpoints[baseCP] = struct{}{}
			}
		}

		isThinkingCat := strings.Contains(cat, "thinking") && !taperpolicy.IsModelTierGroup(cpGroup)
		if isThinkingCat && len(ranks) > 1 {
			out.Violations = append(out.Violations, fmt.Sprintf("trial %s in thinking category %s/%s crossed model ranks %v", trialID, cat, cpGroup, models))
		}
		if cpGroup == "next" || strings.Contains(cat, "next") {
			for _, m := range models {
				if taperpolicy.IsNextTierModelToken(m, idx) {
					continue
				}
				info := taperpolicy.ClassifyModelRank(m, idx)
				if info.Family != "" && !strings.Contains(m, "flash") && !strings.Contains(m, "pro") && !strings.Contains(m, "lite") {
					continue
				}
			}
		}
		if taperpolicy.IsModelTierGroup(cpGroup) && len(checkpoints) == 0 && len(models) == 0 {
			out.Violations = append(out.Violations, fmt.Sprintf("trial %s in model tier group %s missing model telemetry", trialID, cpGroup))
		}
	}
	out.ViolationCount = len(out.Violations)
	return out
}

func collectTrialModels(r map[string]any) []string {
	seen := make(map[string]struct{})
	var out []string
	add := func(m string) {
		m = strings.TrimSpace(m)
		if m == "" {
			return
		}
		if _, ok := seen[m]; ok {
			return
		}
		seen[m] = struct{}{}
		out = append(out, m)
	}
	add(sqliteutil.Str(r, "initial_model"))
	add(sqliteutil.Str(r, "final_model"))
	if raw := sqliteutil.Str(r, "switches_json"); raw != "" {
		var sws []map[string]any
		if json.Unmarshal([]byte(raw), &sws) == nil {
			for _, s := range sws {
				add(sqliteutil.Str(s, "from_model"))
				add(sqliteutil.Str(s, "to_model"))
			}
		}
	}
	return out
}

// CostExclusionReasons returns reasons a trial row is excluded from cost aggregates.
func CostExclusionReasons(r map[string]any, hasCostValidCol, strictCostValid bool) []string {
	var reasons []string
	if hasCostValidCol {
		cv, ok := sqliteutil.IntOpt(r, "cost_valid")
		if !ok {
			if strictCostValid {
				reasons = append(reasons, "cost_valid_null")
			}
		} else if cv == 0 {
			reasons = append(reasons, "cost_valid_zero")
		}
	}
	cost, ok := sqliteutil.FloatOpt(r, "cost_estimate_usd")
	if !ok {
		cost, ok = sqliteutil.FloatOpt(r, "cost_usd")
	}
	if !ok || cost <= 0 {
		reasons = append(reasons, "non_positive_cost")
	}
	notes := strings.ToLower(sqliteutil.Str(r, "notes"))
	for tok := range costInvalidNoteTokens {
		if strings.Contains(notes, tok) {
			reasons = append(reasons, "note:"+tok)
		}
	}
	return reasons
}

// DissentAwareGen1 returns true if accepted, generation==1, dissent_count==0, rework_count==0.
func DissentAwareGen1(r map[string]any) bool {
	accepted := sqliteutil.Int(r, "accepted", 0) == 1
	gen := sqliteutil.Int(r, "generation", 0)
	dissent := sqliteutil.Int(r, "dissent_count", 0)
	rework := sqliteutil.Int(r, "rework_count", 0)
	return accepted && gen == 1 && dissent == 0 && rework == 0
}

// SummarizeTaperArm computes arm-level acceptance and cost-valid statistics.
func SummarizeTaperArm(arm string, rows []map[string]any, hasCostValidCol, strictCostValid bool) ArmSummary {
	out := ArmSummary{
		Arm:    arm,
		NTotal: len(rows),
	}
	reasonSet := make(map[string]struct{})
	var validCosts []float64
	var validTokens, validCalls []float64

	for _, r := range rows {
		if sqliteutil.Int(r, "accepted", 0) == 1 {
			out.NAccepted++
		}
		if sqliteutil.Int(r, "gen1_accepted", 0) == 1 || (sqliteutil.Int(r, "accepted", 0) == 1 && sqliteutil.Int(r, "generation", 0) == 1) {
			out.NGen1Accepted++
		}
		if DissentAwareGen1(r) {
			out.NDissentAwareGen1Accepted++
		}
		reasons := CostExclusionReasons(r, hasCostValidCol, strictCostValid)
		if len(reasons) > 0 {
			out.NCostExcluded++
			for _, reas := range reasons {
				reasonSet[reas] = struct{}{}
			}
			continue
		}
		cost, ok := sqliteutil.FloatOpt(r, "cost_estimate_usd")
		if !ok {
			cost, _ = sqliteutil.FloatOpt(r, "cost_usd")
		}
		out.NCostValid++
		validCosts = append(validCosts, cost)
		validTokens = append(validTokens, float64(sqliteutil.Int(r, "total_tokens", 0)))
		validCalls = append(validCalls, float64(sqliteutil.Int(r, "total_model_calls", 0)))
	}

	out.CostExclusionReasons = sqliteutil.MapKeysSorted(reasonSet)
	if out.NTotal > 0 {
		out.AcceptRatePct = optFloat(100.0 * float64(out.NAccepted) / float64(out.NTotal))
		out.Gen1AcceptRatePct = optFloat(100.0 * float64(out.NGen1Accepted) / float64(out.NTotal))
		out.DissentAwareGen1Pct = optFloat(100.0 * float64(out.NDissentAwareGen1Accepted) / float64(out.NTotal))
	}
	if len(validCosts) > 0 {
		out.MeanCostUSD = optFloat(meanFloat(validCosts))
		out.TrimmedMeanCostUSD = optFloat(trimmedMeanFloat(validCosts, 0.10))
		out.MedianCostUSD = optFloat(percentileFloat(validCosts, 50))
		out.P90CostUSD = optFloat(percentileFloat(validCosts, 90))
		out.MeanTokens = optFloat(meanFloat(validTokens))
		out.MeanCalls = optFloat(meanFloat(validCalls))
	}
	return out
}

func applyControlDeltas(treat, ctrl *ArmSummary) {
	if treat.AcceptRatePct != nil && ctrl.AcceptRatePct != nil {
		treat.DeltaAcceptPP = optFloat(*treat.AcceptRatePct - *ctrl.AcceptRatePct)
	}
	if treat.DissentAwareGen1Pct != nil && ctrl.DissentAwareGen1Pct != nil {
		treat.DeltaGen1AcceptPP = optFloat(*treat.DissentAwareGen1Pct - *ctrl.DissentAwareGen1Pct)
	}
	if treat.MeanCostUSD != nil && ctrl.MeanCostUSD != nil && *ctrl.MeanCostUSD > 0 {
		treat.CostSavedPct = optFloat(100.0 * (*ctrl.MeanCostUSD - *treat.MeanCostUSD) / *ctrl.MeanCostUSD)
	}
}

func analyzeHookCalibration(db *sql.DB, idx *taperpolicy.ProfileModelIndex, report *Report) error {
	hasObs, err := sqliteutil.HasTable(db, "jev_observations")
	if err != nil || !hasObs {
		return err
	}
	hasOutcomes, err := sqliteutil.HasTable(db, "jev_outcomes")
	if err != nil {
		return err
	}
	obsRows, err := sqliteutil.QueryMaps(db, "SELECT * FROM jev_observations ORDER BY created_at_ns, decision_id")
	if err != nil {
		return err
	}
	outcomesByID := make(map[string]map[string]any)
	if hasOutcomes {
		outRows, err := sqliteutil.QueryMaps(db, "SELECT * FROM jev_outcomes ORDER BY created_at_ns, id")
		if err != nil {
			return err
		}
		for _, r := range outRows {
			if did := sqliteutil.Str(r, "decision_id"); did != "" {
				outcomesByID[did] = r
			}
		}
	}

	type groupKey struct {
		hook     string
		swarmID  string
		source   string
		modelArm string
		model    string
	}
	type rollupKey struct {
		hook     string
		source   string
		modelArm string
		model    string
	}
	type accGroup struct {
		nTotal        int
		nErrors       int
		nBlocked      int
		nActual       int
		nActualCorr   int
		brierSum      float64
		nBaselineOnly int
		nBaseBoth     int
		nBaseAgree    int
	}
	groups := make(map[groupKey]*accGroup)
	for _, r := range obsRows {
		hook := sqliteutil.Str(r, "hook")
		if hook == "" {
			hook = "unknown"
		}
		swarmID := sqliteutil.Str(r, "swarm_id")
		model := sqliteutil.Str(r, "model")
		source := "live"
		if IsReplayRow(r) {
			source = "replay"
		}
		modelArm := ClassifyObsModelArm(r, idx)
		gk := groupKey{hook: hook, swarmID: swarmID, source: source, modelArm: modelArm, model: model}
		g := groups[gk]
		if g == nil {
			g = &accGroup{}
			groups[gk] = g
		}
		g.nTotal++
		if sqliteutil.Str(r, "error_text") != "" {
			g.nErrors++
		}
		if sqliteutil.Int(r, "blocked", 0) != 0 {
			g.nBlocked++
		}

		outRow := outcomesByID[sqliteutil.Str(r, "decision_id")]
		if outRow == nil {
			continue
		}
		predLabel := sqliteutil.Str(r, "predicted_label")
		predBool := sqliteutil.BoolOpt(r, "predicted_bool")
		conf := EffectiveConfidence(r)

		actualLabel := sqliteutil.Str(outRow, "actual_label")
		actualBool := sqliteutil.BoolOpt(outRow, "actual_bool")
		baseLabel := sqliteutil.Str(outRow, "baseline_label")
		baseBool := sqliteutil.BoolOpt(outRow, "baseline_bool")

		hasActual := actualLabel != "" || actualBool != nil
		hasBase := baseLabel != "" || baseBool != nil

		if hasActual {
			g.nActual++
			corr := PredictionsMatch(predLabel, predBool, actualLabel, actualBool)
			if corr {
				g.nActualCorr++
			}
			y := 0.0
			if corr {
				y = 1.0
			}
			diff := conf - y
			g.brierSum += diff * diff
		} else if hasBase {
			g.nBaselineOnly++
		}
		if hasBase {
			g.nBaseBoth++
			if PredictionsMatch(predLabel, predBool, baseLabel, baseBool) {
				g.nBaseAgree++
			}
		}
	}

	gKeys := make([]groupKey, 0, len(groups))
	for k := range groups {
		gKeys = append(gKeys, k)
	}
	sort.Slice(gKeys, func(i, j int) bool {
		if gKeys[i].hook != gKeys[j].hook {
			return gKeys[i].hook < gKeys[j].hook
		}
		if gKeys[i].swarmID != gKeys[j].swarmID {
			return gKeys[i].swarmID < gKeys[j].swarmID
		}
		if gKeys[i].source != gKeys[j].source {
			return gKeys[i].source < gKeys[j].source
		}
		return gKeys[i].model < gKeys[j].model
	})

	type rollAcc struct {
		swarms        map[string]struct{}
		labeledSwarms int
		swarmAccs     []float64
		nActual       int
		nActualCorr   int
		nBaselineOnly int
		brierSum      float64
	}
	rollups := make(map[rollupKey]*rollAcc)

	for _, gk := range gKeys {
		g := groups[gk]
		nUnlbl := g.nTotal - g.nActual - g.nBaselineOnly
		if nUnlbl < 0 {
			nUnlbl = 0
		}
		var actualAcc, brier, baseAgree *float64
		if g.nActual > 0 {
			actualAcc = optFloat(100.0 * float64(g.nActualCorr) / float64(g.nActual))
			brier = optFloat(g.brierSum / float64(g.nActual))
		}
		if g.nBaseBoth > 0 {
			baseAgree = optFloat(100.0 * float64(g.nBaseAgree) / float64(g.nBaseBoth))
		}
		report.HookCalibration.Groups = append(report.HookCalibration.Groups, HookGroupSummary{
			Hook:                 gk.hook,
			SwarmID:              gk.swarmID,
			Source:               gk.source,
			ModelArm:             gk.modelArm,
			Model:                gk.model,
			NTotal:               g.nTotal,
			NErrors:              g.nErrors,
			NBlocked:             g.nBlocked,
			NActualLabeled:       g.nActual,
			NBaselineOnly:        g.nBaselineOnly,
			NUnlabeled:           nUnlbl,
			ActualAccuracyPct:    actualAcc,
			Brier:                brier,
			BaselineAgreementPct: baseAgree,
		})

		rk := rollupKey{hook: gk.hook, source: gk.source, modelArm: gk.modelArm, model: gk.model}
		ra := rollups[rk]
		if ra == nil {
			ra = &rollAcc{swarms: make(map[string]struct{})}
			rollups[rk] = ra
		}
		if gk.swarmID != "" {
			ra.swarms[gk.swarmID] = struct{}{}
		}
		if g.nActual > 0 {
			ra.labeledSwarms++
			ra.swarmAccs = append(ra.swarmAccs, *actualAcc)
		}
		ra.nActual += g.nActual
		ra.nActualCorr += g.nActualCorr
		ra.nBaselineOnly += g.nBaselineOnly
		ra.brierSum += g.brierSum
	}

	rKeys := make([]rollupKey, 0, len(rollups))
	for k := range rollups {
		rKeys = append(rKeys, k)
	}
	sort.Slice(rKeys, func(i, j int) bool {
		if rKeys[i].hook != rKeys[j].hook {
			return rKeys[i].hook < rKeys[j].hook
		}
		if rKeys[i].source != rKeys[j].source {
			return rKeys[i].source < rKeys[j].source
		}
		return rKeys[i].model < rKeys[j].model
	})

	for _, rk := range rKeys {
		ra := rollups[rk]
		var macroAcc, pooledAcc, pooledBrier *float64
		if len(ra.swarmAccs) > 0 {
			macroAcc = optFloat(meanFloat(ra.swarmAccs))
		}
		if ra.nActual > 0 {
			pooledAcc = optFloat(100.0 * float64(ra.nActualCorr) / float64(ra.nActual))
			pooledBrier = optFloat(ra.brierSum / float64(ra.nActual))
		}
		report.HookCalibration.RollupByHookAndModel = append(report.HookCalibration.RollupByHookAndModel, HookRollupSummary{
			Hook:                   rk.hook,
			Source:                 rk.source,
			ModelArm:               rk.modelArm,
			Model:                  rk.model,
			SwarmCount:             len(ra.swarms),
			LabeledSwarmCount:      ra.labeledSwarms,
			NActualLabeled:         ra.nActual,
			NBaselineOnly:          ra.nBaselineOnly,
			MacroActualAccuracyPct: macroAcc,
			PooledActualAccPct:     pooledAcc,
			PooledBrier:            pooledBrier,
		})
	}
	return nil
}

// PredictionsMatch checks whether predicted label/bool agrees with actual/baseline label/bool.
func PredictionsMatch(predLabel string, predBool *bool, targetLabel string, targetBool *bool) bool {
	if predBool != nil && targetBool != nil {
		return *predBool == *targetBool
	}
	pl := strings.ToLower(strings.TrimSpace(predLabel))
	tl := strings.ToLower(strings.TrimSpace(targetLabel))
	if pl != "" && tl != "" {
		return pl == tl
	}
	if predBool != nil && tl != "" {
		if b, ok := parseLabelPolarity(tl); ok {
			return *predBool == b
		}
	}
	if targetBool != nil && pl != "" {
		if b, ok := parseLabelPolarity(pl); ok {
			return *targetBool == b
		}
	}
	return false
}

func parseLabelPolarity(s string) (bool, bool) {
	switch s {
	case "true", "1", "yes", "pass", "passed", "accept", "accepted", "approve", "approved":
		return true, true
	case "false", "0", "no", "fail", "failed", "reject", "rejected", "deny", "denied":
		return false, true
	default:
		return false, false
	}
}

// EffectiveConfidence resolves confidence in [0,1], falling back to predicted_prob if needed.
func EffectiveConfidence(r map[string]any) float64 {
	c, ok := sqliteutil.FloatOpt(r, "confidence")
	if !ok || c == 0 {
		if p, pok := sqliteutil.FloatOpt(r, "predicted_prob"); pok {
			c = p
		}
	}
	if c < 0 {
		return 0
	}
	if c > 1 {
		return 1
	}
	return c
}

// ClassifyObsModelArm distinguishes v4xs / fallback / primary model arms cleanly.
func ClassifyObsModelArm(r map[string]any, idx *taperpolicy.ProfileModelIndex) string {
	fb := sqliteutil.Int(r, "fallback_used", 0)
	ab := strings.ToLower(sqliteutil.Str(r, "ab_group"))
	model := strings.ToLower(sqliteutil.Str(r, "model"))
	switch {
	case fb != 0:
		if strings.Contains(ab, "v4xs") || strings.Contains(model, "v4xs") {
			return "v4xs_fallback"
		}
		return "fallback"
	case strings.Contains(ab, "v4xs") || strings.Contains(model, "v4xs"):
		return "v4xs"
	case ab != "":
		return ab
	default:
		info := taperpolicy.ClassifyModelRank(model, idx)
		if info.Rank == 1 {
			return "rank_1_lite"
		}
		return "primary"
	}
}

// IsReplayRow returns true when swarm_id / run_id / question_type indicates offline replay.
func IsReplayRow(r map[string]any) bool {
	sid := strings.ToLower(sqliteutil.Str(r, "swarm_id"))
	rid := strings.ToLower(sqliteutil.Str(r, "run_id"))
	return strings.Contains(sid, "replay") || strings.Contains(rid, "replay")
}

func analyzeCheapTierBaselines(rows []map[string]any, idx *taperpolicy.ProfileModelIndex, report *Report) {
	buckets := make(map[string][]map[string]any)
	for _, r := range rows {
		m := sqliteutil.Str(r, "initial_model")
		if m == "" {
			continue
		}
		info := taperpolicy.ClassifyModelRank(m, idx)
		if info.Rank != 1 && !strings.Contains(strings.ToLower(m), "lite") {
			continue
		}
		key := info.Checkpoint
		if key == "" {
			key = strings.ToLower(m)
		}
		buckets[key] = append(buckets[key], r)
	}
	for _, name := range sqliteutil.MapKeysSorted(buckets) {
		report.CheapTierBaseline.Buckets[name] = SummarizeCheapTierBucket(name, buckets[name])
	}
}

// SummarizeCheapTierBucket evaluates rule-of-three zero-failure warnings via Fari policy.
func SummarizeCheapTierBucket(name string, rows []map[string]any) CheapTierBucket {
	b := CheapTierBucket{
		Name:     name,
		N:        len(rows),
		Warnings: make([]string, 0),
	}
	nAcc, nDA, nFail := 0, 0, 0
	for _, r := range rows {
		if sqliteutil.Int(r, "accepted", 0) == 1 {
			nAcc++
		} else {
			nFail++
		}
		if DissentAwareGen1(r) {
			nDA++
		}
	}
	if b.N > 0 {
		b.AcceptRatePct = optFloat(100.0 * float64(nAcc) / float64(b.N))
		b.DissentAwareGen1AcceptPct = optFloat(100.0 * float64(nDA) / float64(b.N))
		if nFail == 0 {
			upper := 3.0 / float64(b.N) * 100.0
			if upper > 100.0 {
				upper = 100.0
			}
			b.RuleOfThreeUpper95FailPct = optFloat(upper)
		}
	}
	res, err := taperpolicy.RuleOfThreeStatus(taperpolicy.RuleOfThreeStatusInput{
		SampleCount: uint64(b.N),
		HasFailures: nFail > 0,
	})
	if err == nil {
		b.RuleOfThreeStatus = res.Value
		if nFail == 0 && res.Value != "supported_300_plus" {
			b.Warnings = append(b.Warnings, res.Reason)
		}
	}
	return b
}

// FormatReportText formats a terminal-friendly text summary of the taper replay report.
func FormatReportText(r Report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "=== Taper Replay & Hook Calibration Audit (%s) ===\n", r.DBPath)
	fmt.Fprintf(&b, "Profile source: %s | has_taper_trials=%v | has_cost_valid=%v | strict_cost_valid=%v | isolation_violations=%d\n\n",
		r.ProfileSource, r.HasTaperTrials, r.HasCostValidCol, r.StrictCostValid, r.IsolationViolations)
	fmt.Fprintf(&b, "--- (a)/(b) Cohort Summaries (%d) ---\n", len(r.Cohorts))
	for _, c := range r.Cohorts {
		fmt.Fprintf(&b, "  cohort=%s/%s/%s (%s) isolation_violations=%d\n",
			c.ExperimentID, c.Category, c.CheckpointGroup, c.CohortType, c.Isolation.ViolationCount)
		if c.SRM != nil {
			fmt.Fprintf(&b, "    SRM: ctrl=%d treat=%d chi2=%.4f p=%.6g detected=%v\n",
				c.SRM.ControlN, c.SRM.TreatmentN, c.SRM.Chi2, c.SRM.PValue, c.SRM.SRMDetected)
		}
	}
	b.WriteString("\n--- (c) Hook Calibration ---\n")
	for _, g := range r.HookCalibration.Groups {
		fmt.Fprintf(&b, "  hook=%s swarm=%s src=%s arm=%s model=%s n=%d actual_n=%d base_only=%d actual_acc=%s brier=%s\n",
			g.Hook, g.SwarmID, g.Source, g.ModelArm, g.Model, g.NTotal, g.NActualLabeled, g.NBaselineOnly,
			fmtOptPct(g.ActualAccuracyPct), fmtOptFloat(g.Brier))
	}
	b.WriteString("\n--- (d) Rank-1 / Cheap-Tier Baseline Summary (DESCRIPTIVE ONLY) ---\n")
	for _, k := range sqliteutil.MapKeysSorted(r.CheapTierBaseline.Buckets) {
		cb := r.CheapTierBaseline.Buckets[k]
		fmt.Fprintf(&b, "  %s: [DESCRIPTIVE] n=%d accept=%s gen1_da=%s rule3_upper95=%s\n",
			cb.Name, cb.N, fmtOptPct(cb.AcceptRatePct), fmtOptPct(cb.DissentAwareGen1AcceptPct), fmtOptPct(cb.RuleOfThreeUpper95FailPct))
		for _, w := range cb.Warnings {
			fmt.Fprintf(&b, "    WARNING: %s\n", w)
		}
	}
	return b.String()
}

func fmtOptPct(v *float64) string {
	if v == nil {
		return "n/a"
	}
	return fmt.Sprintf("%.1f%%", *v)
}

func fmtOptFloat(v *float64) string {
	if v == nil {
		return "n/a"
	}
	return fmt.Sprintf("%.4f", *v)
}

func optFloat(v float64) *float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil
	}
	x := v
	return &x
}

func meanFloat(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	s := 0.0
	for _, v := range vals {
		s += v
	}
	return s / float64(len(vals))
}

func percentileFloat(vals []float64, q float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := append([]float64(nil), vals...)
	sort.Float64s(cp)
	if len(cp) == 1 {
		return cp[0]
	}
	pos := (q / 100.0) * float64(len(cp)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return cp[lo]
	}
	frac := pos - float64(lo)
	return cp[lo]*(1-frac) + cp[hi]*frac
}

func trimmedMeanFloat(vals []float64, trimFrac float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	if len(vals) < 10 {
		return percentileFloat(vals, 50)
	}
	cp := append([]float64(nil), vals...)
	sort.Float64s(cp)
	k := int(math.Floor(float64(len(cp)) * trimFrac))
	if 2*k >= len(cp) {
		return percentileFloat(cp, 50)
	}
	return meanFloat(cp[k : len(cp)-k])
}
