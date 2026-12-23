package taperab

import (
	"bufio"
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/scripttools/sqliteutil"
	"github.com/WillBeebe/nectere/v2/internal/scripttools/taperpolicy"
)

const (
	SchemaVersion             = "nectere.taper_v2.experiment_harness/v1"
	DefaultMinTrialsPerArm    = 30
	DefaultMaxGen1DropKeepPP  = 3.0
	DefaultMinCostSavedKeepPct = 10.0
	DefaultColdStartMaxCR     = 2000
	SRMAlpha                  = 0.001
)

var priceRatesByRank = map[int]float64{
	1: 0.10,
	2: 0.30,
	3: 1.25,
	4: 15.0,
}

// CacheBreakEvenResult captures break-even evaluation for a model switch.
type CacheBreakEvenResult struct {
	FromModel               string  `json:"from_model"`
	ToModel                 string  `json:"to_model"`
	FromRank                int     `json:"from_rank"`
	ToRank                  int     `json:"to_rank"`
	IsEscalation            bool    `json:"is_escalation"`
	Allow                   bool    `json:"allow"`
	Verdict                 string  `json:"verdict"`
	Reason                  string  `json:"reason"`
	ExpectedSavingsUSD      float64 `json:"expected_savings_usd"`
	EstimatedCacheBustUSD   float64 `json:"estimated_cache_bust_cost_usd"`
	ContextTokens           int     `json:"context_tokens"`
	RemainingCalls          int     `json:"remaining_calls"`
}

// EvaluateCacheBreakEven evaluates whether downgrading fromModel -> toModel breaks even
// on KV cache rebuild cost, using compiled Fari CacheBreakEvenVerdict policy.
func EvaluateCacheBreakEven(fromModel, toModel string, contextTokens, remainingCalls int, idx *taperpolicy.ProfileModelIndex) CacheBreakEvenResult {
	fromInfo := taperpolicy.ClassifyModelRank(fromModel, idx)
	toInfo := taperpolicy.ClassifyModelRank(toModel, idx)
	isEsc := toInfo.Rank > 0 && fromInfo.Rank > 0 && toInfo.Rank > fromInfo.Rank

	fromRate := priceRatesByRank[fromInfo.Rank]
	toRate := priceRatesByRank[toInfo.Rank]
	savings := 0.0
	if !isEsc && fromRate > toRate && remainingCalls > 0 && contextTokens > 0 {
		savings = float64(remainingCalls) * float64(contextTokens) * (fromRate - toRate) / 1e6
	}
	bust := 0.0
	if !isEsc && toRate > 0 && contextTokens > 0 {
		bust = float64(contextTokens) * toRate * 1.25 / 1e6
	}
	hasSavings := savings > 0
	breaksEven := savings > bust

	fariRes, err := taperpolicy.CacheBreakEvenVerdict(taperpolicy.CacheBreakEvenVerdictInput{
		IsEscalation: isEsc,
		HasSavings:   hasSavings,
		BreaksEven:   breaksEven,
	})
	verdict := "cache_bust_exceeds_expected_savings"
	reason := ""
	if err == nil && fariRes.Value != "" {
		verdict = fariRes.Value
		reason = fariRes.Reason
	}
	allow := verdict == "escalation_never_blocked" || verdict == "cache_break_even_passed"
	return CacheBreakEvenResult{
		FromModel:             fromModel,
		ToModel:               toModel,
		FromRank:              fromInfo.Rank,
		ToRank:                toInfo.Rank,
		IsEscalation:          isEsc,
		Allow:                 allow,
		Verdict:               verdict,
		Reason:                reason,
		ExpectedSavingsUSD:    round4(savings),
		EstimatedCacheBustUSD: round4(bust),
		ContextTokens:         contextTokens,
		RemainingCalls:        remainingCalls,
	}
}

// KVAuditOptions configures kv-audit.
type KVAuditOptions struct {
	TranscriptsGlob string
	DBPath          string
	ProfilePath     string
	DryRun          bool
}

// CrossModelABOptions configures cross-model-ab.
type CrossModelABOptions struct {
	DBPath           string
	ProfilePath      string
	ExperimentID     string
	ABModeFilter     string
	TreatmentPct     int
	AllowLiteTail    bool
	ApplyPolicy      bool
	ResetPolicy      bool
	ApplyActive      bool
	DryRun           bool
	MinTrials        int
	MaxGen1DropPP    float64
	MinCostSavedPct  float64
	APIURL           string
	Token            string
}

// KVProbeOptions configures kv-probe.
type KVProbeOptions struct {
	ProfilePath       string
	PairsRaw          string
	ContextTokens     int
	RemainingCalls    int
	ProbeTranscripts  string
	Execute           bool
	DryRun            bool
	APIURL            string
	Token             string
}

// EscalationProbeOptions configures escalation-probe.
type EscalationProbeOptions struct {
	DBPath      string
	ProfilePath string
	StartModel  string
	DryRun      bool
	APIURL      string
}

// RunKVAudit executes KV-cache survival audit across transcript JSONL files + jev_shadow.db.
func RunKVAudit(opts KVAuditOptions) (map[string]any, error) {
	idx := taperpolicy.LoadProfileIndex(opts.ProfilePath)
	nowUTC := time.Now().UTC().Format(time.RFC3339)

	var matches []string
	if opts.TranscriptsGlob != "" {
		m, _ := filepath.Glob(opts.TranscriptsGlob)
		sort.Strings(m)
		matches = m
	}

	if opts.DryRun {
		var tables []string
		if opts.DBPath != "" {
			if db, err := sqliteutil.OpenReadOnly(opts.DBPath); err == nil {
				tables, _ = sqliteutil.ListTables(db)
				_ = db.Close()
			}
		}
		return map[string]any{
			"schema_version":           SchemaVersion,
			"mode":                     "kv-audit",
			"dry_run":                  true,
			"generated_at_utc":         nowUTC,
			"transcripts_glob":         opts.TranscriptsGlob,
			"matched_transcript_files": len(matches),
			"db_path":                  optStringOrNil(opts.DBPath),
			"db_tables":                tables,
			"profile_path":             optStringOrNil(idx.Path),
			"profile_source":           idx.Source,
		}, nil
	}

	groupRows := make(map[string][]map[string]any)
	totalTransitions := 0
	for _, p := range matches {
		rows := scanTranscriptTransitions(p, idx)
		for _, r := range rows {
			tt, _ := r["transition_type"].(string)
			groupRows[tt] = append(groupRows[tt], r)
			totalTransitions++
		}
	}

	byGroup := make(map[string]any, len(groupRows))
	for _, tt := range sqliteutil.MapKeysSorted(groupRows) {
		byGroup[tt] = summarizeTransitionGroup(groupRows[tt], DefaultColdStartMaxCR)
	}

	dbMine := map[string]any{"available": false}
	if opts.DBPath != "" {
		var err error
		dbMine, err = mineJevShadowDB(opts.DBPath, idx)
		if err != nil {
			return nil, err
		}
	}

	return map[string]any{
		"schema_version":           SchemaVersion,
		"mode":                     "kv-audit",
		"dry_run":                  false,
		"generated_at_utc":         nowUTC,
		"transcripts_glob":         opts.TranscriptsGlob,
		"matched_transcript_files": len(matches),
		"total_transitions":        totalTransitions,
		"transitions_by_type":      byGroup,
		"db_audit":                 dbMine,
		"profile_source":           idx.Source,
	}, nil
}

func scanTranscriptTransitions(path string, idx *taperpolicy.ProfileModelIndex) []map[string]any {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 32*1024), 4*1024*1024)
	var prevModel string
	var out []map[string]any
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var obj map[string]any
		if json.Unmarshal([]byte(line), &obj) != nil {
			continue
		}
		model := sqliteutil.Str(obj, "model")
		if model == "" {
			continue
		}
		cacheRead := int(sqliteutil.Int(obj, "cache_read_input_tokens", sqliteutil.Int(obj, "cached_tokens", 0)))
		inputTok := int(sqliteutil.Int(obj, "input_tokens", sqliteutil.Int(obj, "prompt_tokens", 0)))
		totalIn := cacheRead + inputTok
		hitPct := 0.0
		if totalIn > 0 {
			hitPct = 100.0 * float64(cacheRead) / float64(totalIn)
		}
		if prevModel != "" && prevModel != model {
			fromDesc := taperpolicy.ClassifyModelRank(prevModel, idx)
			toDesc := taperpolicy.ClassifyModelRank(model, idx)
			tt := classifyTransitionType(fromDesc, toDesc)
			outcome := classifyKVOutcome(cacheRead, hitPct, DefaultColdStartMaxCR)
			out = append(out, map[string]any{
				"file":            path,
				"from_model":      prevModel,
				"to_model":        model,
				"transition_type": tt,
				"cache_read":      cacheRead,
				"input_tokens":    inputTok,
				"hit_pct":         hitPct,
				"kv_outcome":      outcome,
			})
		}
		prevModel = model
	}
	return out
}

func classifyTransitionType(fromDesc, toDesc taperpolicy.ModelRankInfo) string {
	switch {
	case fromDesc.Family != "" && toDesc.Family != "" && fromDesc.Family != toDesc.Family:
		return "cross_family"
	case fromDesc.Rank > 0 && toDesc.Rank > 0 && toDesc.Rank > fromDesc.Rank:
		return "upgrade"
	case fromDesc.Rank > 0 && toDesc.Rank > 0 && toDesc.Rank < fromDesc.Rank:
		return "downgrade"
	default:
		return "same_rank_or_unknown"
	}
}

func classifyKVOutcome(cacheRead int, hitPct float64, coldStartMaxCR int) string {
	if cacheRead <= coldStartMaxCR || hitPct < 10.0 {
		return "cold_bust"
	}
	if hitPct >= 70.0 {
		return "cache_preserved"
	}
	return "partial_hit"
}

func summarizeTransitionGroup(rows []map[string]any, coldStartMaxCR int) map[string]any {
	var hits []float64
	outcomes := map[string]int{"cache_preserved": 0, "partial_hit": 0, "cold_bust": 0}
	for _, r := range rows {
		hp := sqliteutil.Float(r, "hit_pct", 0)
		hits = append(hits, hp)
		out := classifyKVOutcome(int(sqliteutil.Int(r, "cache_read", 0)), hp, coldStartMaxCR)
		outcomes[out]++
	}
	n := len(rows)
	preservedPct := 0.0
	if n > 0 {
		preservedPct = 100.0 * float64(outcomes["cache_preserved"]) / float64(n)
	}
	return map[string]any{
		"n":                 n,
		"outcomes":          outcomes,
		"preserved_pct":     round1(preservedPct),
		"mean_hit_pct":      optRound1(meanSlice(hits)),
		"median_hit_pct":    optRound1(medianSlice(hits)),
	}
}

func mineJevShadowDB(dbPath string, idx *taperpolicy.ProfileModelIndex) (map[string]any, error) {
	db, err := sqliteutil.OpenReadOnly(dbPath)
	if err != nil {
		return nil, err
	}
	defer db.Close()

	hasTrials, err := sqliteutil.HasTable(db, "jev_taper_trials")
	if err != nil || !hasTrials {
		return map[string]any{"available": false, "reason": "jev_taper_trials missing"}, nil
	}
	cols, _ := sqliteutil.TableColumns(db, "jev_taper_trials")
	hasCostValid := sqliteutil.HasColumn(cols, "cost_valid")
	rows, err := sqliteutil.QueryMaps(db, "SELECT * FROM jev_taper_trials ORDER BY created_at_ns, trial_id")
	if err != nil {
		return nil, err
	}
	costValidCount := 0
	for _, r := range rows {
		if isTrialCostValid(r, hasCostValid) {
			costValidCount++
		}
	}
	_ = idx
	return map[string]any{
		"available":        true,
		"total_trials":     len(rows),
		"cost_valid_count": costValidCount,
	}, nil
}

func trialCostUSD(r map[string]any) (float64, bool) {
	if cost, ok := sqliteutil.FloatOpt(r, "cost_estimate_usd"); ok {
		return cost, true
	}
	return sqliteutil.FloatOpt(r, "cost_usd")
}

func isTrialCostValid(r map[string]any, hasCostValidCol bool) bool {
	if hasCostValidCol {
		if cv, ok := sqliteutil.IntOpt(r, "cost_valid"); ok && cv == 0 {
			return false
		}
	}
	cost, ok := trialCostUSD(r)
	if !ok || cost <= 0 {
		return false
	}
	notes := strings.ToLower(sqliteutil.Str(r, "notes"))
	for _, tok := range []string{"cost_unavailable", "zero_cost", "pricing_unavailable", "unbilled", "remote_unbilled", "excluded_cost_invalid"} {
		if strings.Contains(notes, tok) {
			return false
		}
	}
	return true
}

// RunKVProbe evaluates pairwise model transition KV cache break-even gates via Fari policy.
func RunKVProbe(opts KVProbeOptions) (map[string]any, error) {
	idx := taperpolicy.LoadProfileIndex(opts.ProfilePath)
	ctxTok := opts.ContextTokens
	if ctxTok <= 0 {
		ctxTok = 150000
	}
	remCalls := opts.RemainingCalls
	if remCalls <= 0 {
		remCalls = 8
	}
	pairs := parsePairs(opts.PairsRaw, [][2]string{
		{"pro", "flash"},
		{"flash", "flash-lite"},
		{"opus", "pro"},
	})
	evals := make([]CacheBreakEvenResult, 0, len(pairs))
	specs := make([]map[string]any, 0, len(pairs))
	for i, p := range pairs {
		res := EvaluateCacheBreakEven(p[0], p[1], ctxTok, remCalls, idx)
		evals = append(evals, res)
		specs = append(specs, map[string]any{
			"probe_index":    i + 1,
			"from_model":     p[0],
			"to_model":       p[1],
			"context_tokens": ctxTok,
			"turns":          3,
		})
	}
	var transcriptAudits []map[string]any
	if opts.ProbeTranscripts != "" {
		matches, _ := filepath.Glob(opts.ProbeTranscripts)
		sort.Strings(matches)
		for _, m := range matches {
			rows := scanTranscriptTransitions(m, idx)
			transcriptAudits = append(transcriptAudits, map[string]any{
				"file":        m,
				"transitions": len(rows),
			})
		}
	}
	preflight := map[string]any{"executed": false}
	if opts.Execute && opts.APIURL != "" && !opts.DryRun {
		resp, err := httpJSON(opts.APIURL, "/api/models", "GET", opts.Token, nil)
		if err != nil {
			preflight = map[string]any{"executed": true, "ok": false, "error": err.Error()}
		} else {
			preflight = map[string]any{"executed": true, "ok": true, "models_response": resp}
		}
	}

	return map[string]any{
		"schema_version":          SchemaVersion,
		"mode":                    "kv-probe",
		"dry_run":                 opts.DryRun,
		"generated_at_utc":        time.Now().UTC().Format(time.RFC3339),
		"context_tokens":          ctxTok,
		"remaining_calls":         remCalls,
		"break_even_evaluations":  evals,
		"probe_specs":             specs,
		"probe_transcript_audits": transcriptAudits,
		"sidecar_preflight":       preflight,
	}, nil
}

// RunCrossModelAB evaluates cross-model A/B cohorts and applies Fari PromotionVerdict policy.
func RunCrossModelAB(opts CrossModelABOptions) (map[string]any, error) {
	if opts.MinTrials <= 0 {
		opts.MinTrials = DefaultMinTrialsPerArm
	}
	if opts.MaxGen1DropPP <= 0 {
		opts.MaxGen1DropPP = DefaultMaxGen1DropKeepPP
	}
	if opts.MinCostSavedPct <= 0 {
		opts.MinCostSavedPct = DefaultMinCostSavedKeepPct
	}
	if opts.ABModeFilter == "" {
		opts.ABModeFilter = "ab"
	}
	if opts.TreatmentPct <= 0 {
		opts.TreatmentPct = 50
	}

	targetPolicy := map[string]any{
		"mode":                     "ab",
		"treatment_pct":            opts.TreatmentPct,
		"allow_lite_tail":          opts.AllowLiteTail,
		"apply_to_active_swarms":   opts.ApplyActive,
		"updated_by":               "tapertools",
	}

	var policyAction map[string]any
	if opts.DryRun || (!opts.ApplyPolicy && !opts.ResetPolicy) {
		policyAction = map[string]any{"status": "not_requested", "planned_payload": targetPolicy}
	} else if opts.APIURL == "" {
		return nil, fmt.Errorf("--apply-policy / --reset-policy requires --api-url or runtime.json")
	} else {
		body := targetPolicy
		if opts.ResetPolicy {
			body = map[string]any{"reset": true, "apply_to_active_swarms": opts.ApplyActive, "updated_by": "tapertools"}
		}
		resp, err := httpJSON(opts.APIURL, "/api/taper/policy", "POST", opts.Token, body)
		if err != nil {
			return nil, err
		}
		policyAction = map[string]any{"status": "applied", "response": resp}
	}

	eval := map[string]any{
		"verdict": "INSUFFICIENT_DATA",
		"reason":  "no database provided",
	}
	if opts.DBPath != "" {
		db, err := sqliteutil.OpenReadOnly(opts.DBPath)
		if err != nil {
			return nil, err
		}
		defer db.Close()
		eval, err = evaluateCrossModelCohort(db, opts)
		if err != nil {
			return nil, err
		}
	}

	return map[string]any{
		"schema_version":   SchemaVersion,
		"mode":             "cross-model-ab",
		"dry_run":          opts.DryRun,
		"generated_at_utc": time.Now().UTC().Format(time.RFC3339),
		"experiment_id":    opts.ExperimentID,
		"ab_mode_filter":   opts.ABModeFilter,
		"policy_action":    policyAction,
		"evaluation":       eval,
	}, nil
}

func evaluateCrossModelCohort(db *sql.DB, opts CrossModelABOptions) (map[string]any, error) {
	hasTrials, err := sqliteutil.HasTable(db, "jev_taper_trials")
	if err != nil || !hasTrials {
		return map[string]any{"verdict": "INSUFFICIENT_DATA", "reason": "jev_taper_trials table missing"}, nil
	}
	cols, _ := sqliteutil.TableColumns(db, "jev_taper_trials")
	hasCostValid := sqliteutil.HasColumn(cols, "cost_valid")
	rows, err := sqliteutil.QueryMaps(db, "SELECT * FROM jev_taper_trials ORDER BY created_at_ns, trial_id")
	if err != nil {
		return nil, err
	}

	var ctrlRows, treatRows []map[string]any
	for _, r := range rows {
		if opts.ExperimentID != "" && sqliteutil.Str(r, "experiment_id") != opts.ExperimentID {
			continue
		}
		if opts.ABModeFilter != "" && strings.ToLower(sqliteutil.Str(r, "mode")) != strings.ToLower(opts.ABModeFilter) {
			continue
		}
		switch strings.ToLower(sqliteutil.Str(r, "arm")) {
		case "control":
			ctrlRows = append(ctrlRows, r)
		case "treatment":
			treatRows = append(treatRows, r)
		}
	}

	ctrl := summarizeABArm(ctrlRows, hasCostValid)
	treat := summarizeABArm(treatRows, hasCostValid)
	chi2, pVal, srmDet := sqliteutil.ComputeTwoArmSRM(ctrl.n, treat.n, float64(opts.TreatmentPct), SRMAlpha)

	armComplete := ctrl.n >= opts.MinTrials && treat.n >= opts.MinTrials
	var gen1DeltaPP, costSavedPct *float64
	if ctrl.gen1RatePct != nil && treat.gen1RatePct != nil {
		d := *treat.gen1RatePct - *ctrl.gen1RatePct
		gen1DeltaPP = &d
	}
	if ctrl.meanCostUSD != nil && treat.meanCostUSD != nil && *ctrl.meanCostUSD > 0 {
		s := 100.0 * (*ctrl.meanCostUSD - *treat.meanCostUSD) / *ctrl.meanCostUSD
		costSavedPct = &s
	}

	gen1SevereDrop := gen1DeltaPP != nil && *gen1DeltaPP < -opts.MaxGen1DropPP
	costRegressed := costSavedPct != nil && *costSavedPct < 0
	gen1WithinKeep := gen1DeltaPP != nil && *gen1DeltaPP >= -opts.MaxGen1DropPP
	costSavedOK := costSavedPct != nil && *costSavedPct >= opts.MinCostSavedPct

	fariRes, err := taperpolicy.PromotionVerdict(taperpolicy.PromotionVerdictInput{
		ArmComplete:    armComplete,
		SrmDetected:    srmDet,
		Gen1SevereDrop: gen1SevereDrop,
		CostRegressed:  costRegressed,
		Gen1WithinKeep: gen1WithinKeep,
		CostSavedOk:    costSavedOK,
	})
	verdict, reason := "TUNE", ""
	if err == nil && fariRes.Value != "" {
		verdict = fariRes.Value
		reason = fariRes.Reason
	}

	return map[string]any{
		"verdict": verdict,
		"reason":  reason,
		"control": map[string]any{
			"n":                   ctrl.n,
			"accept_rate_pct":     ctrl.acceptRatePct,
			"gen1_accept_pct":     ctrl.gen1RatePct,
			"cost_valid_n":        ctrl.costValidN,
			"mean_cost_usd":       ctrl.meanCostUSD,
			"median_cost_usd":     ctrl.medianCostUSD,
		},
		"treatment": map[string]any{
			"n":                   treat.n,
			"accept_rate_pct":     treat.acceptRatePct,
			"gen1_accept_pct":     treat.gen1RatePct,
			"cost_valid_n":        treat.costValidN,
			"mean_cost_usd":       treat.meanCostUSD,
			"median_cost_usd":     treat.medianCostUSD,
		},
		"deltas": map[string]any{
			"gen1_delta_pp":  gen1DeltaPP,
			"cost_saved_pct": costSavedPct,
		},
		"srm": map[string]any{
			"chi2":         chi2,
			"p_value":      pVal,
			"srm_detected": srmDet,
		},
	}, nil
}

type abArmSummary struct {
	n             int
	acceptRatePct *float64
	gen1RatePct   *float64
	costValidN    int
	meanCostUSD   *float64
	medianCostUSD *float64
}

func summarizeABArm(rows []map[string]any, hasCostValid bool) abArmSummary {
	out := abArmSummary{n: len(rows)}
	if out.n == 0 {
		return out
	}
	acc, gen1 := 0, 0
	var costs []float64
	for _, r := range rows {
		if sqliteutil.Int(r, "accepted", 0) == 1 {
			acc++
		}
		if sqliteutil.Int(r, "gen1_accepted", 0) == 1 || (sqliteutil.Int(r, "accepted", 0) == 1 && sqliteutil.Int(r, "generation", 0) == 1) {
			gen1++
		}
		if isTrialCostValid(r, hasCostValid) {
			if c, ok := trialCostUSD(r); ok {
				costs = append(costs, c)
			}
		}
	}
	ar := 100.0 * float64(acc) / float64(out.n)
	gr := 100.0 * float64(gen1) / float64(out.n)
	out.acceptRatePct = &ar
	out.gen1RatePct = &gr
	out.costValidN = len(costs)
	if len(costs) > 0 {
		m := meanSlice(costs)
		med := medianSlice(costs)
		out.meanCostUSD = &m
		out.medianCostUSD = &med
	}
	return out
}

// RunEscalationProbe audits historical escalation/oscillation behavior + staging ladder.
func RunEscalationProbe(opts EscalationProbeOptions) (map[string]any, error) {
	idx := taperpolicy.LoadProfileIndex(opts.ProfilePath)
	startModel := opts.StartModel
	if startModel == "" {
		startModel = "flash-lite"
	}
	startInfo := taperpolicy.ClassifyModelRank(startModel, idx)
	stagingSpec := map[string]any{
		"start_model":         startModel,
		"start_rank":          startInfo.Rank,
		"profile_source":      idx.Source,
		"api_url":             optStringOrNil(opts.APIURL),
		"escalation_ladder":   []string{"flash-lite", "flash", "pro", "pro-max"},
	}

	dbEsc := map[string]any{"available": false}
	if opts.DBPath != "" {
		db, err := sqliteutil.OpenReadOnly(opts.DBPath)
		if err != nil {
			return nil, err
		}
		defer db.Close()
		if ok, _ := sqliteutil.HasTable(db, "jev_taper_trials"); ok {
			rows, err := sqliteutil.QueryMaps(db, "SELECT * FROM jev_taper_trials")
			if err != nil {
				return nil, err
			}
			dbEsc = summarizeEscalations(rows)
		}
	}
	return map[string]any{
		"schema_version":              SchemaVersion,
		"mode":                        "escalation-probe",
		"dry_run":                     opts.DryRun,
		"generated_at_utc":            time.Now().UTC().Format(time.RFC3339),
		"staging_spec":                stagingSpec,
		"historical_escalation_audit": dbEsc,
	}, nil
}

func summarizeEscalations(rows []map[string]any) map[string]any {
	escCount, escAcc, taperThenEsc, oscillations := 0, 0, 0, 0
	for _, r := range rows {
		esc := int(sqliteutil.Int(r, "escalation_count", 0))
		if esc > 0 {
			escCount++
			if sqliteutil.Int(r, "accepted", 0) == 1 {
				escAcc++
			}
		}
		rawSW := sqliteutil.Str(r, "switches_json")
		if rawSW == "" {
			continue
		}
		var sws []map[string]any
		if json.Unmarshal([]byte(rawSW), &sws) != nil {
			continue
		}
		if esc > 0 {
			for _, s := range sws {
				act := sqliteutil.Str(s, "action")
				if act == "taper_model" || act == "taper_thinking" || act == "taper_start" {
					taperThenEsc++
					break
				}
			}
		}
		var visited []string
		for _, s := range sws {
			fm := sqliteutil.Str(s, "from_model")
			tm := sqliteutil.Str(s, "to_model")
			if fm != "" && (len(visited) == 0 || visited[len(visited)-1] != fm) {
				visited = append(visited, fm)
			}
			if tm != "" {
				if len(visited) > 0 && containsStr(visited[:len(visited)-1], tm) {
					oscillations++
				}
				visited = append(visited, tm)
			}
		}
	}
	escRate := 0.0
	if len(rows) > 0 {
		escRate = round1(100.0 * float64(escCount) / float64(len(rows)))
	}
	var escAccPct *float64
	if escCount > 0 {
		v := round1(100.0 * float64(escAcc) / float64(escCount))
		escAccPct = &v
	}
	return map[string]any{
		"available":                  true,
		"total_trials":               len(rows),
		"escalated_trials":           escCount,
		"escalation_rate_pct":        escRate,
		"escalated_accepted_pct":     escAccPct,
		"taper_then_escalated_trials": taperThenEsc,
		"switch_oscillations_detected": oscillations,
	}
}

// FormatKVAuditMarkdown renders a Markdown summary of kv-audit results.
func FormatKVAuditMarkdown(audit map[string]any) string {
	var b strings.Builder
	b.WriteString("# Taper v2 KV-Cache Audit\n\n")
	fmt.Fprintf(&b, "- **Generated (UTC):** `%v`\n", audit["generated_at_utc"])
	fmt.Fprintf(&b, "- **Transcript files matched:** `%v`\n", audit["matched_transcript_files"])
	fmt.Fprintf(&b, "- **Total transitions:** `%v`\n\n", audit["total_transitions"])
	if byGrp, ok := audit["transitions_by_type"].(map[string]any); ok && len(byGrp) > 0 {
		b.WriteString("| Transition Type | N | Preserved % | Mean Hit % | Median Hit % |\n| --- | --- | --- | --- | --- |\n")
		for _, k := range sqliteutil.MapKeysSorted(byGrp) {
			g, _ := byGrp[k].(map[string]any)
			fmt.Fprintf(&b, "| `%s` | `%v` | `%v` | `%v` | `%v` |\n",
				k, g["n"], g["preserved_pct"], g["mean_hit_pct"], g["median_hit_pct"])
		}
	}
	return b.String()
}

// FormatKVAuditText renders compact text summary of kv-audit results.
func FormatKVAuditText(audit map[string]any) string {
	return FormatKVAuditMarkdown(audit)
}

func httpJSON(apiURL, endpoint, method, token string, payload map[string]any) (map[string]any, error) {
	urlStr := strings.TrimRight(apiURL, "/") + endpoint
	var bodyReader io.Reader
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, urlStr, bodyReader)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("HTTP %d from %s: %s", resp.StatusCode, endpoint, strings.TrimSpace(string(raw)))
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return map[string]any{"raw": string(raw)}, nil
	}
	return out, nil
}

func parsePairs(raw string, defaults [][2]string) [][2]string {
	if strings.TrimSpace(raw) == "" {
		return defaults
	}
	var out [][2]string
	for _, seg := range strings.Split(raw, ",") {
		parts := strings.SplitN(strings.TrimSpace(seg), "->", 2)
		if len(parts) == 2 {
			f := strings.TrimSpace(parts[0])
			t := strings.TrimSpace(parts[1])
			if f != "" && t != "" {
				out = append(out, [2]string{f, t})
			}
		}
	}
	if len(out) == 0 {
		return defaults
	}
	return out
}

func containsStr(slice []string, target string) bool {
	for _, s := range slice {
		if s == target {
			return true
		}
	}
	return false
}

func optStringOrNil(s string) any {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	return s
}

func meanSlice(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	s := 0.0
	for _, v := range vals {
		s += v
	}
	return s / float64(len(vals))
}

func medianSlice(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := append([]float64(nil), vals...)
	sort.Float64s(cp)
	mid := len(cp) / 2
	if len(cp)%2 == 1 {
		return cp[mid]
	}
	return 0.5 * (cp[mid-1] + cp[mid])
}

func round1(v float64) float64 {
	return math.Round(v*10) / 10
}

func round4(v float64) float64 {
	return math.Round(v*10000) / 10000
}

func optRound1(v float64) *float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil
	}
	r := round1(v)
	return &r
}
