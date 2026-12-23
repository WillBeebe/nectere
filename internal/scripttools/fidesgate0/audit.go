package fidesgate0

import (
	"bufio"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/scripttools/sqliteutil"
)

const (
	SchemaVersion         = "nectere.fides.gate0_audit/v1"
	DefaultMinCellAttempt = 30
	DefaultTrainFrac      = 0.70
	F1KillBelow           = 0.30
	F5KillAbove           = 0.05

	VerdictPass         = "PASS_TO_E_T08_1"
	VerdictKill         = "KILL_EARLY"
	VerdictInsufficient = "INSUFFICIENT_DATA"

	TextDisclaimer = "DISCLAIMER: Observational Gate-0 audit only (historical replay / non-randomized logs). " +
		"Metrics quantify F1 held-out sparsity and F5 label instability, NOT causal treatment lift."
)

var (
	genSuffixRe = regexp.MustCompile(`(?i)[-_]gen\d+$`)
	infraTokens = []string{
		"infra", "timeout", "deadline", "rate_limit", "429", "503", "502",
		"connection_reset", "quota_exhausted", "unavailable",
	}
	unbilledTokens = []string{
		"unbilled", "remote_unbilled", "billable=0", "billed=0",
	}
)

// AttemptRecord represents a normalized decision/trial attempt from SQLite or JSONL.
type AttemptRecord struct {
	AttemptID     string  `json:"attempt_id"`
	AttemptKey    string  `json:"attempt_key"`
	SourceTable   string  `json:"source_table"`
	SourceSeq     int64   `json:"source_seq"`
	TimestampNS   int64   `json:"timestamp_ns"`
	Hook          string  `json:"hook"`
	TaskFamily    string  `json:"task_family"`
	Domain        string  `json:"domain"`
	Model         string  `json:"model"`
	Confidence    float64 `json:"confidence"`
	OutcomeLabel  string  `json:"outcome_label"`
	HasOutcome    bool    `json:"has_outcome"`
	InfraExcluded bool    `json:"infra_excluded"`
	SwarmID       string  `json:"swarm_id,omitempty"`
	TaskName      string  `json:"task_name,omitempty"`
}

// ConfigSummary records Gate-0 audit thresholds.
type ConfigSummary struct {
	MinCellAttempts int     `json:"min_cell_attempts"`
	TrainFrac       float64 `json:"train_frac"`
	F1KillBelow     float64 `json:"f1_kill_below"`
	F5KillAbove     float64 `json:"f5_kill_above"`
}

// AuditCounts summarizes scanned, filtered, and grouped attempt counts.
type AuditCounts struct {
	TotalRowsScanned       int `json:"total_rows_scanned"`
	DeduplicatedAttempts   int `json:"deduplicated_attempts"`
	ExcludedInfraUnbilled  int `json:"excluded_infra_unbilled"`
	ExcludedMissingOutcome int `json:"excluded_missing_outcome"`
	ValidAttempts          int `json:"valid_attempts"`
	EligibleCells          int `json:"eligible_cells"`
	IneligibleCells        int `json:"ineligible_cells"`
	DistinctHooks          int `json:"distinct_hooks"`
	DistinctTaskFamilies   int `json:"distinct_task_families"`
}

// F1SparsityGate summarizes held-out feature cell coverage against F1_KILL_BELOW.
type F1SparsityGate struct {
	Passed                bool    `json:"passed"`
	HeldoutTotal          int     `json:"heldout_total_attempts"`
	HeldoutCovered        int     `json:"heldout_covered_attempts"`
	HeldoutCoverage       float64 `json:"heldout_coverage"`
	ThresholdMin          float64 `json:"threshold_min"`
}

// F5StabilityGate summarizes multi-record outcome stability against F5_KILL_ABOVE.
type F5StabilityGate struct {
	Passed               bool    `json:"passed"`
	MaxLabelFlipRate     float64 `json:"max_label_flip_rate"`
	GlobalLabelFlipRate  float64 `json:"global_label_flip_rate"`
	FlaggedKeysCount     int     `json:"flagged_keys_count"`
	TotalMultiRecordKeys int     `json:"total_multi_record_keys"`
	ThresholdMax         float64 `json:"threshold_max"`
}

// GatesReport groups F1 and F5 gate evaluations.
type GatesReport struct {
	F1Sparsity       F1SparsityGate  `json:"f1_sparsity"`
	F5LabelStability F5StabilityGate `json:"f5_label_stability"`
}

// CellReport summarizes one (hook, task_family) cell.
type CellReport struct {
	Hook            string         `json:"hook"`
	TaskFamily      string         `json:"task_family"`
	Eligible        bool           `json:"eligible"`
	TotalAttempts   int            `json:"total_attempts"`
	TrainAttempts   int            `json:"train_attempts"`
	HeldoutAttempts int            `json:"heldout_attempts"`
	HeldoutCovered  int            `json:"heldout_covered"`
	Coverage        float64        `json:"coverage"`
	MultiRecordKeys int            `json:"multi_record_keys"`
	FlippedKeys     int            `json:"flipped_keys"`
	FlipRate        float64        `json:"flip_rate"`
	OutcomeCounts   map[string]int `json:"outcome_counts"`
}

// ConfidenceBucketSummary aggregates attempt calibration by Fari confidence bucket.
type ConfidenceBucketSummary struct {
	Bucket           string  `json:"bucket"`
	Count            int     `json:"count"`
	PositiveCount    int     `json:"positive_count"`
	PositiveRate     float64 `json:"positive_rate"`
}

// AuditReport is the full Gate-0 JSON report.
type AuditReport struct {
	SchemaVersion     string                    `json:"schema_version"`
	SourceType        string                    `json:"source_type"`
	SourcePath        string                    `json:"source_path"`
	Disclaimer        string                    `json:"disclaimer"`
	Config            ConfigSummary             `json:"config"`
	Verdict           string                    `json:"verdict"`
	VerdictReason     string                    `json:"verdict_reason"`
	KillReasons       []string                  `json:"kill_reasons"`
	Counts            AuditCounts               `json:"counts"`
	Gates             GatesReport               `json:"gates"`
	Cells             []CellReport              `json:"cells"`
	ConfidenceBuckets []ConfidenceBucketSummary `json:"confidence_buckets"`
}

// AuditOptions configures a Gate-0 audit run.
type AuditOptions struct {
	DBPath          string
	JSONLPath       string
	MinCellAttempts int
	TrainFrac       float64
}

// RunAudit executes a read-only Gate-0 audit against either SQLite or JSONL.
func RunAudit(opts AuditOptions) (AuditReport, error) {
	if opts.MinCellAttempts <= 0 {
		opts.MinCellAttempts = DefaultMinCellAttempt
	}
	if opts.TrainFrac <= 0 || opts.TrainFrac >= 1 {
		opts.TrainFrac = DefaultTrainFrac
	}
	var records []AttemptRecord
	var srcType, srcPath string
	var err error
	switch {
	case strings.TrimSpace(opts.DBPath) != "" && strings.TrimSpace(opts.JSONLPath) != "":
		return AuditReport{}, fmt.Errorf("specify either --db or --input-jsonl, not both")
	case strings.TrimSpace(opts.DBPath) != "":
		srcType = "sqlite"
		srcPath = opts.DBPath
		records, err = LoadAttemptsFromSQLite(opts.DBPath)
	case strings.TrimSpace(opts.JSONLPath) != "":
		srcType = "jsonl"
		srcPath = opts.JSONLPath
		records, err = LoadAttemptsFromJSONL(opts.JSONLPath)
	default:
		return AuditReport{}, fmt.Errorf("must specify either --db or --input-jsonl")
	}
	if err != nil {
		return AuditReport{}, err
	}
	return EvaluateGate0(records, srcType, srcPath, opts.MinCellAttempts, opts.TrainFrac), nil
}

// LoadAttemptsFromSQLite opens dbPath strictly read-only and extracts normalized attempts
// from jev_taper_trials + jev_observations (joined with jev_outcomes), deduplicating linked
// observation decision IDs.
func LoadAttemptsFromSQLite(dbPath string) ([]AttemptRecord, error) {
	db, err := sqliteutil.OpenReadOnly(dbPath)
	if err != nil {
		return nil, err
	}
	defer db.Close()

	hasTrials, err := sqliteutil.HasTable(db, "jev_taper_trials")
	if err != nil {
		return nil, err
	}
	hasObs, err := sqliteutil.HasTable(db, "jev_observations")
	if err != nil {
		return nil, err
	}
	hasOutcomes, err := sqliteutil.HasTable(db, "jev_outcomes")
	if err != nil {
		return nil, err
	}

	var out []AttemptRecord
	linkedDecisionIDs := make(map[string]struct{})

	if hasTrials {
		rows, err := sqliteutil.QueryMaps(db, "SELECT * FROM jev_taper_trials ORDER BY created_at_ns, trial_id")
		if err != nil {
			return nil, err
		}
		for i, r := range rows {
			startID := sqliteutil.Str(r, "start_decision_id")
			if startID != "" {
				linkedDecisionIDs[startID] = struct{}{}
			}
			for _, id := range extractSwitchDecisionIDs(sqliteutil.Str(r, "switches_json")) {
				linkedDecisionIDs[id] = struct{}{}
			}
			rec := buildTrialRecord(r, int64(i+1))
			out = append(out, rec)
		}
	}

	if hasObs {
		outcomesByDecision := make(map[string]map[string]any)
		if hasOutcomes {
			outRows, err := sqliteutil.QueryMaps(db, "SELECT * FROM jev_outcomes ORDER BY created_at_ns, id")
			if err != nil {
				return nil, err
			}
			for _, orow := range outRows {
				did := sqliteutil.Str(orow, "decision_id")
				if did != "" {
					outcomesByDecision[did] = orow
				}
			}
		}

		obsRows, err := sqliteutil.QueryMaps(db, "SELECT * FROM jev_observations ORDER BY created_at_ns, decision_id")
		if err != nil {
			return nil, err
		}
		for i, r := range obsRows {
			did := sqliteutil.Str(r, "decision_id")
			if did != "" {
				if _, linked := linkedDecisionIDs[did]; linked {
					continue
				}
			}
			rec := buildObservationRecord(r, outcomesByDecision[did], int64(i+1))
			out = append(out, rec)
		}
	}
	return out, nil
}

// LoadAttemptsFromJSONL reads line-delimited JSON objects and normalizes them into AttemptRecords.
func LoadAttemptsFromJSONL(jsonlPath string) ([]AttemptRecord, error) {
	f, err := os.Open(jsonlPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var out []AttemptRecord
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	seq := int64(0)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		seq++
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			return nil, fmt.Errorf("jsonl line %d: %w", seq, err)
		}
		out = append(out, buildJSONLRecord(obj, seq))
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func extractSwitchDecisionIDs(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var arr []map[string]any
	if err := json.Unmarshal([]byte(raw), &arr); err != nil {
		return nil
	}
	var ids []string
	for _, s := range arr {
		for _, k := range []string{"decision_id", "switch_decision_id", "id"} {
			if id, ok := s[k].(string); ok && strings.TrimSpace(id) != "" {
				ids = append(ids, strings.TrimSpace(id))
			}
		}
	}
	return ids
}

func buildTrialRecord(r map[string]any, seq int64) AttemptRecord {
	trialID := sqliteutil.Str(r, "trial_id")
	swarmID := sqliteutil.Str(r, "swarm_id")
	taskName := sqliteutil.Str(r, "task_name")
	category := sqliteutil.Str(r, "category")
	cpGroup := sqliteutil.Str(r, "checkpoint_group")
	notes := sqliteutil.Str(r, "notes")
	noteKV := parseNoteKV(notes)

	hook := firstNonEmpty(sqliteutil.Str(r, "hook"), sqliteutil.Str(r, "mode"), noteKV["hook"], category, "taper_trial")
	taskFamily := firstNonEmpty(noteKV["archetype"], noteKV["task_kind"], sqliteutil.Str(r, "strategy"), sqliteutil.Str(r, "start_profile"), cpGroup, "unknown")
	domain := firstNonEmpty(noteKV["domain"], buildDomain(category, cpGroup, ""), "unknown")
	model := firstNonEmpty(sqliteutil.Str(r, "initial_model"), sqliteutil.Str(r, "final_model"), "unknown")

	outcomeLabel, hasOutcome := trialOutcomeLabel(r)
	infraExcl := isInfraOrUnbilled(sqliteutil.Str(r, "error_text"), notes, sqliteutil.Int(r, "blocked", 0) != 0, false)

	attemptKey := ""
	switch {
	case swarmID != "" && taskName != "":
		attemptKey = "task:" + swarmID + ":" + taskName
	case trialID != "":
		attemptKey = "id:" + stripGenSuffix(trialID)
	default:
		attemptKey = fmt.Sprintf("trial:row:%d", seq)
	}

	ts := extractTimestampNS(r)
	conf := sqliteutil.Float(r, "initial_difficulty", 0.5)
	if conf == 0 {
		conf = 0.5
	}

	return AttemptRecord{
		AttemptID:     firstNonEmpty(trialID, fmt.Sprintf("trial:%d", seq)),
		AttemptKey:    attemptKey,
		SourceTable:   "jev_taper_trials",
		SourceSeq:     seq,
		TimestampNS:   ts,
		Hook:          normToken(hook, "taper_trial"),
		TaskFamily:    normToken(taskFamily, "unknown"),
		Domain:        normToken(domain, "unknown"),
		Model:         normToken(model, "unknown"),
		Confidence:    clamp01(conf),
		OutcomeLabel:  outcomeLabel,
		HasOutcome:    hasOutcome,
		InfraExcluded: infraExcl,
		SwarmID:       swarmID,
		TaskName:      taskName,
	}
}

func buildObservationRecord(obs, outRow map[string]any, seq int64) AttemptRecord {
	did := sqliteutil.Str(obs, "decision_id")
	swarmID := sqliteutil.Str(obs, "swarm_id")
	taskName := sqliteutil.Str(obs, "task_name")
	runID := sqliteutil.Str(obs, "run_id")
	nodeID := sqliteutil.Str(obs, "node_id")
	digest := sqliteutil.Str(obs, "input_digest")
	hook := normToken(sqliteutil.Str(obs, "hook"), "unknown")
	taskFamily := normToken(firstNonEmpty(sqliteutil.Str(obs, "question_type"), sqliteutil.Str(obs, "question_id"), taskName), "unknown")
	domain := normToken(firstNonEmpty(sqliteutil.Str(obs, "question_type"), sqliteutil.Str(obs, "ab_group")), "unknown")
	model := normToken(sqliteutil.Str(obs, "model"), "unknown")

	notes := ""
	outcomeLabel := ""
	hasOutcome := false
	if outRow != nil {
		notes = sqliteutil.Str(outRow, "notes")
		outcomeLabel, hasOutcome = observationOutcomeLabel(outRow)
	}
	errText := firstNonEmpty(sqliteutil.Str(obs, "error_text"), sqliteutil.Str(obs, "block_reason"))
	infraExcl := isInfraOrUnbilled(errText, notes, sqliteutil.Int(obs, "blocked", 0) != 0, false)

	attemptKey := ""
	switch {
	case swarmID != "" && taskName != "":
		attemptKey = "obs:" + hook + ":" + swarmID + ":" + taskName
	case runID != "" && nodeID != "":
		attemptKey = "run:" + runID + ":" + nodeID
	case digest != "":
		attemptKey = "digest:" + hook + ":" + digest
	case did != "":
		attemptKey = "id:" + stripGenSuffix(did)
	default:
		attemptKey = fmt.Sprintf("obs:row:%d", seq)
	}

	conf := sqliteutil.Float(obs, "confidence", sqliteutil.Float(obs, "predicted_prob", 0.5))
	return AttemptRecord{
		AttemptID:     firstNonEmpty(did, fmt.Sprintf("obs:%d", seq)),
		AttemptKey:    attemptKey,
		SourceTable:   "jev_observations",
		SourceSeq:     seq,
		TimestampNS:   extractTimestampNS(obs),
		Hook:          hook,
		TaskFamily:    taskFamily,
		Domain:        domain,
		Model:         model,
		Confidence:    clamp01(conf),
		OutcomeLabel:  outcomeLabel,
		HasOutcome:    hasOutcome,
		InfraExcluded: infraExcl,
		SwarmID:       swarmID,
		TaskName:      taskName,
	}
}

func buildJSONLRecord(obj map[string]any, seq int64) AttemptRecord {
	notes := sqliteutil.Str(obj, "notes", "note")
	noteKV := parseNoteKV(notes)

	attemptID := firstNonEmpty(sqliteutil.Str(obj, "attempt_id", "decision_id", "trial_id", "id"), fmt.Sprintf("jsonl:%d", seq))
	claimID := sqliteutil.Str(obj, "claim_id")
	swarmID := sqliteutil.Str(obj, "swarm_id")
	taskID := sqliteutil.Str(obj, "task_id")
	taskName := sqliteutil.Str(obj, "task_name")
	runID := sqliteutil.Str(obj, "run_id")
	nodeID := sqliteutil.Str(obj, "node_id")
	digest := sqliteutil.Str(obj, "input_digest")

	hook := normToken(firstNonEmpty(sqliteutil.Str(obj, "hook", "category", "mode"), noteKV["hook"]), "unknown")
	rawKind := firstNonEmpty(
		sqliteutil.Str(obj, "archetype", "task_kind", "kind", "role", "strategy", "start_profile", "task_type", "question_id"),
		noteKV["archetype"], noteKV["task_kind"], sqliteutil.Str(obj, "task_family"),
	)
	hasExplicitKind := rawKind != ""
	taskFamily := normToken(firstNonEmpty(rawKind, taskName), "unknown")

	explicitDomain := firstNonEmpty(sqliteutil.Str(obj, "domain", "area", "cohort"), noteKV["domain"])
	category := sqliteutil.Str(obj, "category")
	cpGroup := sqliteutil.Str(obj, "checkpoint_group")
	qType := sqliteutil.Str(obj, "question_type")
	domain := "unknown"
	switch {
	case explicitDomain != "":
		domain = normToken(explicitDomain, "unknown")
	case category != "" && cpGroup != "" && strings.ToLower(category) != strings.ToLower(cpGroup):
		domain = normToken(category+"/"+cpGroup, "unknown")
	case category != "" || cpGroup != "" || qType != "":
		domain = normToken(firstNonEmpty(category, cpGroup, qType), "unknown")
	}

	outcomeLabel, hasOutcome := jsonlOutcomeLabel(obj)
	errText := sqliteutil.Str(obj, "error_text", "error", "block_reason")
	blocked := boolPtrTrue(sqliteutil.BoolOpt(obj, "blocked"))
	infraFlag := boolPtrTrue(sqliteutil.BoolOpt(obj, "infra")) ||
		boolPtrTrue(sqliteutil.BoolOpt(obj, "is_infra")) ||
		boolPtrTrue(sqliteutil.BoolOpt(obj, "infra_failure")) ||
		boolPtrTrue(sqliteutil.BoolOpt(obj, "infra_retry"))
	unbilledFlag := boolPtrTrue(sqliteutil.BoolOpt(obj, "remote_unbilled")) ||
		boolPtrTrue(sqliteutil.BoolOpt(obj, "unbilled")) ||
		(sqliteutil.BoolOpt(obj, "billable") != nil && !*sqliteutil.BoolOpt(obj, "billable"))

	infraExcl := infraFlag || unbilledFlag || isInfraOrUnbilled(errText, notes, blocked, false)

	attemptKey := ""
	switch {
	case sqliteutil.Str(obj, "attempt_key", "dedup_key", "recheck_key", "key") != "":
		attemptKey = sqliteutil.Str(obj, "attempt_key", "dedup_key", "recheck_key", "key")
	case claimID != "":
		attemptKey = "claim:" + claimID
	case swarmID != "" && (taskID != "" || taskName != ""):
		target := firstNonEmpty(taskID, taskName)
		if hook != "" && hook != "unknown" {
			attemptKey = "obs:" + hook + ":" + swarmID + ":" + target
		} else {
			attemptKey = "task:" + swarmID + ":" + target
		}
	case taskID != "":
		attemptKey = "task:" + taskID
	case runID != "" && nodeID != "":
		attemptKey = "run:" + runID + ":" + nodeID
	case digest != "":
		if hook != "" && hook != "unknown" {
			attemptKey = "digest:" + hook + ":" + digest
		} else {
			attemptKey = "digest:" + digest
		}
	case hasExplicitKind && taskName != "":
		attemptKey = "task_name:" + taskName
	case sqliteutil.Str(obj, "attempt_id", "decision_id", "trial_id", "id") != "":
		attemptKey = "id:" + stripGenSuffix(attemptID)
	default:
		attemptKey = fmt.Sprintf("jsonl:row:%d", seq)
	}

	conf := sqliteutil.Float(obj, "confidence", sqliteutil.Float(obj, "predicted_prob", 0.5))
	return AttemptRecord{
		AttemptID:     attemptID,
		AttemptKey:    attemptKey,
		SourceTable:   "jsonl",
		SourceSeq:     seq,
		TimestampNS:   extractTimestampNS(obj),
		Hook:          hook,
		TaskFamily:    taskFamily,
		Domain:        domain,
		Model:         normToken(sqliteutil.Str(obj, "model", "initial_model", "final_model"), "unknown"),
		Confidence:    clamp01(conf),
		OutcomeLabel:  outcomeLabel,
		HasOutcome:    hasOutcome,
		InfraExcluded: infraExcl,
		SwarmID:       swarmID,
		TaskName:      taskName,
	}
}

// EvaluateGate0 evaluates Gate-0 sparsity (F1) and label stability (F5) and invokes
// the compiled Fari Gate0Verdict & ConfidenceBucket policies.
func EvaluateGate0(records []AttemptRecord, sourceType, sourcePath string, minCellAttempts int, trainFrac float64) AuditReport {
	report := AuditReport{
		SchemaVersion: SchemaVersion,
		SourceType:    sourceType,
		SourcePath:    sourcePath,
		Disclaimer:    TextDisclaimer,
		Config: ConfigSummary{
			MinCellAttempts: minCellAttempts,
			TrainFrac:       trainFrac,
			F1KillBelow:     F1KillBelow,
			F5KillAbove:     F5KillAbove,
		},
		KillReasons: make([]string, 0),
		Cells:       make([]CellReport, 0),
		Gates: GatesReport{
			F1Sparsity: F1SparsityGate{
				Passed:       true,
				ThresholdMin: F1KillBelow,
			},
			F5LabelStability: F5StabilityGate{
				Passed:       true,
				ThresholdMax: F5KillAbove,
			},
		},
	}
	report.Counts.TotalRowsScanned = len(records)

	var valid []AttemptRecord
	for _, r := range records {
		if r.InfraExcluded {
			report.Counts.ExcludedInfraUnbilled++
			continue
		}
		if !r.HasOutcome {
			report.Counts.ExcludedMissingOutcome++
			continue
		}
		valid = append(valid, r)
	}

	// Sort deterministically by (timestamp_ns, attempt_id, source_table, source_seq).
	sort.Slice(valid, func(i, j int) bool {
		if valid[i].TimestampNS != valid[j].TimestampNS {
			return valid[i].TimestampNS < valid[j].TimestampNS
		}
		if valid[i].AttemptID != valid[j].AttemptID {
			return valid[i].AttemptID < valid[j].AttemptID
		}
		if valid[i].SourceTable != valid[j].SourceTable {
			return valid[i].SourceTable < valid[j].SourceTable
		}
		return valid[i].SourceSeq < valid[j].SourceSeq
	})

	// Track per-cell and global attempt_key outcome sets for F5 stability,
	// while keeping latest record per attempt_key as deduplicated representative.
	type keyGroup struct {
		labels map[string]struct{}
		latest AttemptRecord
		count  int
	}
	type cellKey struct {
		hook       string
		taskFamily string
	}
	globalKeys := make(map[string]*keyGroup)
	byCell := make(map[cellKey][]AttemptRecord)
	cellKeyGroups := make(map[cellKey]map[string]*keyGroup)
	hooks := make(map[string]struct{})
	families := make(map[string]struct{})

	for _, r := range valid {
		g, ok := globalKeys[r.AttemptKey]
		if !ok {
			g = &keyGroup{labels: make(map[string]struct{})}
			globalKeys[r.AttemptKey] = g
		}
		g.labels[r.OutcomeLabel] = struct{}{}
		g.latest = r
		g.count++

		ck := cellKey{hook: r.Hook, taskFamily: r.TaskFamily}
		if cellKeyGroups[ck] == nil {
			cellKeyGroups[ck] = make(map[string]*keyGroup)
		}
		cg, cok := cellKeyGroups[ck][r.AttemptKey]
		if !cok {
			cg = &keyGroup{labels: make(map[string]struct{})}
			cellKeyGroups[ck][r.AttemptKey] = cg
		}
		cg.labels[r.OutcomeLabel] = struct{}{}
		cg.latest = r
		cg.count++
	}

	deduped := make([]AttemptRecord, 0, len(globalKeys))
	for _, g := range globalKeys {
		deduped = append(deduped, g.latest)
		ck := cellKey{hook: g.latest.Hook, taskFamily: g.latest.TaskFamily}
		byCell[ck] = append(byCell[ck], g.latest)
		hooks[g.latest.Hook] = struct{}{}
		families[g.latest.TaskFamily] = struct{}{}
	}

	sortRecordsDeterministically(deduped)
	report.Counts.DeduplicatedAttempts = len(deduped)
	report.Counts.ValidAttempts = len(deduped)
	report.Counts.DistinctHooks = len(hooks)
	report.Counts.DistinctTaskFamilies = len(families)

	cellKeys := make([]cellKey, 0, len(byCell))
	for ck := range byCell {
		cellKeys = append(cellKeys, ck)
	}
	sort.Slice(cellKeys, func(i, j int) bool {
		if cellKeys[i].hook != cellKeys[j].hook {
			return cellKeys[i].hook < cellKeys[j].hook
		}
		return cellKeys[i].taskFamily < cellKeys[j].taskFamily
	})

	totalHeldout := 0
	totalHeldoutCovered := 0
	maxFlipRate := 0.0

	for _, ck := range cellKeys {
		rows := byCell[ck]
		sortRecordsDeterministically(rows)
		eligible := len(rows) >= minCellAttempts
		if eligible {
			report.Counts.EligibleCells++
		} else {
			report.Counts.IneligibleCells++
		}

		trainN := int(math.Floor(float64(len(rows)) * trainFrac))
		if trainN < 1 && len(rows) > 1 {
			trainN = 1
		}
		if trainN > len(rows) {
			trainN = len(rows)
		}
		heldN := len(rows) - trainN

		trainSigs := make(map[string]struct{}, trainN)
		for _, r := range rows[:trainN] {
			trainSigs[featureSignature(r)] = struct{}{}
		}
		covered := 0
		for _, r := range rows[trainN:] {
			if _, ok := trainSigs[featureSignature(r)]; ok {
				covered++
			}
		}
		cov := 0.0
		if heldN > 0 {
			cov = float64(covered) / float64(heldN)
		}

		outcomes := make(map[string]int)
		for _, r := range rows {
			outcomes[r.OutcomeLabel]++
		}

		multiKeys, flippedKeys := 0, 0
		for _, kg := range cellKeyGroups[ck] {
			if kg.count > 1 {
				multiKeys++
				if len(kg.labels) > 1 {
					flippedKeys++
				}
			}
		}
		flipRate := 0.0
		if multiKeys > 0 {
			flipRate = float64(flippedKeys) / float64(multiKeys)
		}

		if eligible {
			totalHeldout += heldN
			totalHeldoutCovered += covered
			if flipRate > maxFlipRate {
				maxFlipRate = flipRate
			}
		}

		report.Cells = append(report.Cells, CellReport{
			Hook:            ck.hook,
			TaskFamily:      ck.taskFamily,
			Eligible:        eligible,
			TotalAttempts:   len(rows),
			TrainAttempts:   trainN,
			HeldoutAttempts: heldN,
			HeldoutCovered:  covered,
			Coverage:        cov,
			MultiRecordKeys: multiKeys,
			FlippedKeys:     flippedKeys,
			FlipRate:        flipRate,
			OutcomeCounts:   outcomes,
		})
	}

	globalMulti, globalFlipped := 0, 0
	for _, kg := range globalKeys {
		if kg.count > 1 {
			globalMulti++
			if len(kg.labels) > 1 {
				globalFlipped++
			}
		}
	}
	globalFlipRate := 0.0
	if globalMulti > 0 {
		globalFlipRate = float64(globalFlipped) / float64(globalMulti)
	}
	if globalFlipRate > maxFlipRate {
		maxFlipRate = globalFlipRate
	}

	heldoutCov := 0.0
	if totalHeldout > 0 {
		heldoutCov = float64(totalHeldoutCovered) / float64(totalHeldout)
	}
	report.Gates.F1Sparsity.HeldoutTotal = totalHeldout
	report.Gates.F1Sparsity.HeldoutCovered = totalHeldoutCovered
	report.Gates.F1Sparsity.HeldoutCoverage = heldoutCov
	report.Gates.F5LabelStability.MaxLabelFlipRate = maxFlipRate
	report.Gates.F5LabelStability.GlobalLabelFlipRate = globalFlipRate
	report.Gates.F5LabelStability.FlaggedKeysCount = globalFlipped
	report.Gates.F5LabelStability.TotalMultiRecordKeys = globalMulti

	hasEligible := report.Counts.EligibleCells > 0
	sparse := hasEligible && heldoutCov < F1KillBelow
	unstable := maxFlipRate > F5KillAbove

	if sparse {
		report.Gates.F1Sparsity.Passed = false
		report.KillReasons = append(report.KillReasons, fmt.Sprintf("F1 sparsity kill: heldout coverage %.4f < %.2f", heldoutCov, F1KillBelow))
	}
	if unstable {
		report.Gates.F5LabelStability.Passed = false
		report.KillReasons = append(report.KillReasons, fmt.Sprintf("F5 label instability kill: flip rate %.4f > %.2f", maxFlipRate, F5KillAbove))
	}

	fariVerdict, err := Gate0Verdict(Gate0VerdictInput{
		HasEligibleCells: hasEligible,
		SparseCoverage:   sparse,
		UnstableLabels:   unstable,
	})
	if err == nil && fariVerdict.Value != "" {
		report.Verdict = fariVerdict.Value
		report.VerdictReason = fariVerdict.Reason
	} else {
		switch {
		case !hasEligible:
			report.Verdict = VerdictInsufficient
		case sparse || unstable:
			report.Verdict = VerdictKill
		default:
			report.Verdict = VerdictPass
		}
	}

	report.ConfidenceBuckets = buildConfidenceBuckets(deduped)
	return report
}

func sortRecordsDeterministically(rows []AttemptRecord) {
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].TimestampNS != rows[j].TimestampNS {
			return rows[i].TimestampNS < rows[j].TimestampNS
		}
		if rows[i].AttemptID != rows[j].AttemptID {
			return rows[i].AttemptID < rows[j].AttemptID
		}
		if rows[i].SourceTable != rows[j].SourceTable {
			return rows[i].SourceTable < rows[j].SourceTable
		}
		return rows[i].SourceSeq < rows[j].SourceSeq
	})
}

func featureSignature(r AttemptRecord) string {
	bucket := classifyConfidenceBucket(r.Confidence)
	if r.Domain != "" && r.Domain != "unknown" {
		return r.Hook + "|" + r.TaskFamily + "|" + r.Domain + "|" + bucket
	}
	return r.Hook + "|" + r.TaskFamily + "|" + bucket
}

func classifyConfidenceBucket(conf float64) string {
	c := clamp01(conf)
	bps := uint64(math.Round(c * 10000.0))
	if bps > 10000 {
		bps = 10000
	}
	res, err := ConfidenceBucket(ConfidenceBucketInput{ConfBps: bps})
	if err == nil && res.Value != "" {
		return res.Value
	}
	return "(0.90, 1.00]"
}

func buildConfidenceBuckets(rows []AttemptRecord) []ConfidenceBucketSummary {
	order := []string{
		"[0.00, 0.25]",
		"(0.25, 0.50]",
		"(0.50, 0.75]",
		"(0.75, 0.90]",
		"(0.90, 1.00]",
	}
	counts := make(map[string]int, len(order))
	pos := make(map[string]int, len(order))
	for _, r := range rows {
		b := classifyConfidenceBucket(r.Confidence)
		counts[b]++
		if isPositiveOutcome(r.OutcomeLabel) {
			pos[b]++
		}
	}
	out := make([]ConfidenceBucketSummary, 0, len(order))
	for _, b := range order {
		cnt := counts[b]
		rate := 0.0
		if cnt > 0 {
			rate = float64(pos[b]) / float64(cnt)
		}
		out = append(out, ConfidenceBucketSummary{
			Bucket:        b,
			Count:         cnt,
			PositiveCount: pos[b],
			PositiveRate:  rate,
		})
	}
	return out
}

// FormatTextReport formats a human-readable Gate-0 audit report with required disclaimer.
func FormatTextReport(r AuditReport) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Fides Gate-0 Audit (%s)\n", r.SchemaVersion)
	fmt.Fprintf(&b, "Source: %s (%s)\n", r.SourcePath, r.SourceType)
	fmt.Fprintf(&b, "%s\n\n", r.Disclaimer)
	fmt.Fprintf(&b, "Verdict: %s (%s)\n", r.Verdict, r.VerdictReason)
	if len(r.KillReasons) > 0 {
		for _, kr := range r.KillReasons {
			fmt.Fprintf(&b, "  KILL: %s\n", kr)
		}
	}
	fmt.Fprintf(&b, "Counts: scanned=%d valid=%d dedup=%d excluded_infra=%d excluded_missing=%d eligible_cells=%d hooks=%d families=%d\n",
		r.Counts.TotalRowsScanned, r.Counts.ValidAttempts, r.Counts.DeduplicatedAttempts,
		r.Counts.ExcludedInfraUnbilled, r.Counts.ExcludedMissingOutcome,
		r.Counts.EligibleCells, r.Counts.DistinctHooks, r.Counts.DistinctTaskFamilies)
	fmt.Fprintf(&b, "F1 Sparsity: heldout=%d covered=%d coverage=%.4f (min=%.2f) passed=%v\n",
		r.Gates.F1Sparsity.HeldoutTotal, r.Gates.F1Sparsity.HeldoutCovered,
		r.Gates.F1Sparsity.HeldoutCoverage, r.Gates.F1Sparsity.ThresholdMin, r.Gates.F1Sparsity.Passed)
	fmt.Fprintf(&b, "F5 Stability: multi_keys=%d flipped=%d max_flip_rate=%.4f (max=%.2f) passed=%v\n",
		r.Gates.F5LabelStability.TotalMultiRecordKeys, r.Gates.F5LabelStability.FlaggedKeysCount,
		r.Gates.F5LabelStability.MaxLabelFlipRate, r.Gates.F5LabelStability.ThresholdMax, r.Gates.F5LabelStability.Passed)
	return b.String()
}

func trialOutcomeLabel(r map[string]any) (string, bool) {
	if raw := sqliteutil.Str(r, "outcome_status"); raw != "" {
		if n := normOutcomeStr(raw); n != "" {
			return n, true
		}
	}
	if b := sqliteutil.BoolOpt(r, "accepted"); b != nil {
		if *b {
			return "accepted", true
		}
		return "rejected", true
	}
	if b := sqliteutil.BoolOpt(r, "gen1_accepted"); b != nil {
		if *b {
			return "accepted", true
		}
		return "rejected", true
	}
	return "", false
}

func observationOutcomeLabel(outRow map[string]any) (string, bool) {
	if raw := sqliteutil.Str(outRow, "actual_label"); raw != "" {
		if n := normOutcomeStr(raw); n != "" {
			return n, true
		}
	}
	if b := sqliteutil.BoolOpt(outRow, "actual_bool"); b != nil {
		if *b {
			return "true", true
		}
		return "false", true
	}
	if b := sqliteutil.BoolOpt(outRow, "outcome_success"); b != nil {
		if *b {
			return "success", true
		}
		return "failure", true
	}
	return "", false
}

func jsonlOutcomeLabel(obj map[string]any) (string, bool) {
	if raw := sqliteutil.Str(obj, "outcome_label", "terminal_outcome", "outcome_status", "actual_label", "outcome", "status", "label", "verdict"); raw != "" {
		if n := normOutcomeStr(raw); n != "" {
			return n, true
		}
	}
	for _, k := range []string{"accepted", "passed", "gen1_accepted"} {
		if b := sqliteutil.BoolOpt(obj, k); b != nil {
			if *b {
				return "accepted", true
			}
			return "rejected", true
		}
	}
	if b := sqliteutil.BoolOpt(obj, "actual_bool"); b != nil {
		if *b {
			return "true", true
		}
		return "false", true
	}
	for _, k := range []string{"outcome_success", "success"} {
		if b := sqliteutil.BoolOpt(obj, k); b != nil {
			if *b {
				return "success", true
			}
			return "failure", true
		}
	}
	return "", false
}

func normOutcomeStr(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "", "none", "null", "unknown", "pending":
		return ""
	case "accept", "accepted", "pass", "passed", "approve", "approved", "true", "1":
		return "accepted"
	case "reject", "rejected", "fail", "failed", "deny", "denied", "false", "0":
		return "rejected"
	default:
		return s
	}
}

func isPositiveOutcome(lbl string) bool {
	switch strings.ToLower(lbl) {
	case "accepted", "true", "success", "approve", "approved", "pass", "passed":
		return true
	default:
		return false
	}
}

func isInfraOrUnbilled(errText, notes string, blocked, explicit bool) bool {
	if explicit || blocked {
		return true
	}
	combined := strings.ToLower(errText + " " + notes)
	for _, tok := range infraTokens {
		if strings.Contains(combined, tok) {
			return true
		}
	}
	for _, tok := range unbilledTokens {
		if strings.Contains(combined, tok) {
			return true
		}
	}
	return false
}

func parseNoteKV(notes string) map[string]string {
	out := make(map[string]string)
	for _, part := range strings.FieldsFunc(notes, func(r rune) bool { return r == ';' || r == ',' || r == ' ' }) {
		if k, v, ok := strings.Cut(part, "="); ok {
			out[strings.ToLower(strings.TrimSpace(k))] = strings.TrimSpace(v)
		}
	}
	return out
}

func stripGenSuffix(id string) string {
	return genSuffixRe.ReplaceAllString(id, "")
}

func buildDomain(category, cpGroup, qType string) string {
	if category != "" && cpGroup != "" && strings.ToLower(category) != strings.ToLower(cpGroup) {
		return category + "/" + cpGroup
	}
	return firstNonEmpty(category, cpGroup, qType)
}

func extractTimestampNS(m map[string]any) int64 {
	for _, k := range []string{"timestamp_ns", "created_at_ns", "completed_at_ns", "started_at_ns"} {
		if v, ok := sqliteutil.IntOpt(m, k); ok && v > 0 {
			return v
		}
	}
	for _, k := range []string{"timestamp_ms", "ts_ms"} {
		if v, ok := sqliteutil.IntOpt(m, k); ok && v > 0 {
			return v * 1_000_000
		}
	}
	if s := sqliteutil.Str(m, "timestamp", "created_at"); s != "" {
		if v, err := strconv.ParseInt(s, 10, 64); err == nil {
			return v
		}
	}
	return 0
}

func normToken(raw, fallback string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return fallback
	}
	return s
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func boolPtrTrue(p *bool) bool {
	return p != nil && *p
}

func clamp01(v float64) float64 {
	if math.IsNaN(v) || v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}
