package main

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training"
)

const (
	adapterMaxFiles       = 2048
	adapterMaxFileBytes   = 16 << 20
	adapterMaxStreamBytes = 64 << 20
	adapterMaxLineBytes   = 1 << 20
)

// HistoryLineage mirrors swarm lineage metadata without importing internal/swarm.
type HistoryLineage struct {
	ParentSwarmID string `json:"parent_swarm_id,omitempty"`
	RootSwarmID   string `json:"root_swarm_id,omitempty"`
	Depth         int    `json:"depth,omitempty"`
}

// HistoryTaskDep mirrors model.PendingTaskDep JSON encoding (string or object).
type HistoryTaskDep struct {
	Input    string `json:"input,omitempty"`
	TaskName string `json:"task_name,omitempty"`
	Slot     string `json:"slot,omitempty"`
}

// UnmarshalJSON decodes either a legacy string dependency name or an object.
func (d *HistoryTaskDep) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) > 0 && trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		d.TaskName = strings.TrimSpace(s)
		return nil
	}
	type alias HistoryTaskDep
	var tmp alias
	if err := json.Unmarshal(trimmed, &tmp); err != nil {
		return err
	}
	*d = HistoryTaskDep(tmp)
	return nil
}

// HistoryReviewRecord mirrors model.ReviewRecord witness fields without importing internal/swarm.
type HistoryReviewRecord struct {
	Witness   string `json:"witness,omitempty"`
	WitnessID string `json:"witness_id,omitempty"`
	Dissent   bool   `json:"dissent"`
}

// HistoryTaskRecord mirrors projected fields from swarm.TaskRecord / ReadMemoriaHistory.
type HistoryTaskRecord struct {
	Name                 string                `json:"name"`
	TaskID               string                `json:"task_id,omitempty"`
	Status               string                `json:"status"`
	Outcome              string                `json:"outcome,omitempty"`
	ReportOutcome        string                `json:"report_outcome,omitempty"`
	Assignee             string                `json:"assignee,omitempty"`
	WitnessID            string                `json:"witness_id,omitempty"`
	WitnessRole          string                `json:"witness_role,omitempty"`
	CostTier             string                `json:"cost_tier,omitempty"`
	OwnedPaths           []string              `json:"owned_paths,omitempty"`
	OwnedPathCount       *int                  `json:"owned_path_count,omitempty"`
	PendingDeps          []HistoryTaskDep      `json:"pending_deps,omitempty"`
	UpstreamDeps         *int                  `json:"upstream_deps,omitempty"`
	DownstreamDeps       *int                  `json:"downstream_deps,omitempty"`
	DAGDepth             *int                  `json:"dag_depth,omitempty"`
	GraphDifficultyPrior float64               `json:"graph_difficulty_prior,omitempty"`
	HasGraphPrior        bool                  `json:"has_graph_prior,omitempty"`
	PriorTaskIDs         []string              `json:"prior_task_ids,omitempty"`
	Reviews              []HistoryReviewRecord `json:"reviews,omitempty"`
	CreatedAt            time.Time             `json:"created_at"`
	UpdatedAt            time.Time             `json:"updated_at"`
	ClaimedAt            *time.Time            `json:"claimed_at,omitempty"`
	ReportedAt           *time.Time            `json:"reported_at,omitempty"`
	Generation           uint64                `json:"generation,omitempty"`
	CodeReworkCount      int                   `json:"code_rework_count,omitempty"`
	InfraRetryCount      int                   `json:"infra_retry_count,omitempty"`
	ReadOnly             bool                  `json:"read_only,omitempty"`
}

// HistorySwarmSnapshot mirrors projected fields from swarm.SwarmSnapshot / ReadMemoriaHistory.
type HistorySwarmSnapshot struct {
	SwarmID     string                        `json:"swarm_id"`
	Title       string                        `json:"title,omitempty"`
	GoalPurpose string                        `json:"goal_purpose,omitempty"`
	Status      string                        `json:"status"`
	Lineage     *HistoryLineage               `json:"lineage,omitempty"`
	Tasks       map[string]*HistoryTaskRecord `json:"tasks"`
	TaskOrder   []string                      `json:"task_order,omitempty"`
	CreatedAt   time.Time                     `json:"created_at"`
	UpdatedAt   time.Time                     `json:"updated_at"`
}

// TimestampedExposureRecord pairs a validated ExposureRecord with explicit root bounds.
type TimestampedExposureRecord struct {
	Record         training.ExposureRecord     `json:"record"`
	RootStartedUTC time.Time                   `json:"root_started_utc"`
	RootEndedUTC   time.Time                   `json:"root_ended_utc"`
	Source         string                      `json:"source,omitempty"`
	SourceClass    training.StarterSourceClass `json:"source_class,omitempty"`
}

// StarterAdapterOptions configures deterministic pseudonymization and source classification.
type StarterAdapterOptions struct {
	Salt                    []byte
	DatasetID               string
	SourceClass             training.StarterSourceClass
	IncludeAggregateMemoria bool
	TrainCutoffUTC          time.Time
	ValCutoffUTC            time.Time
}

// StarterProjectionOutput captures projected private rows plus adapter-level exclusions
// and aggregate/event source flags for BuildStarterSplit.
type StarterProjectionOutput struct {
	Rows                   []training.StarterObservationRow
	Exclusions             training.StarterSplitExclusions
	AggregateOnlyInputs    int
	HasCumulativeSnapshots bool
	HasUnderlyingEvents    bool
}

type starterPseudonymizer struct {
	salt []byte
}

func newStarterPseudonymizer(provided []byte) (starterPseudonymizer, error) {
	if len(provided) > 0 {
		if len(provided) < training.MinSaltBytes {
			return starterPseudonymizer{}, fmt.Errorf("%w: got %d bytes", training.ErrInvalidSalt, len(provided))
		}
		cp := make([]byte, len(provided))
		copy(cp, provided)
		return starterPseudonymizer{salt: cp}, nil
	}
	salt := make([]byte, 32)
	if _, err := rand.Read(salt); err != nil {
		return starterPseudonymizer{}, fmt.Errorf("generate starter adapter salt: %w", err)
	}
	return starterPseudonymizer{salt: salt}, nil
}

func (p starterPseudonymizer) key(namespace, raw string) string {
	h := sha256.New()
	h.Write([]byte("nectere/starter-adapter/v1:"))
	h.Write([]byte(namespace))
	h.Write([]byte{0})
	h.Write(p.salt)
	h.Write([]byte{0})
	h.Write([]byte(raw))
	sum := h.Sum(nil)
	return namespace + "_" + hex.EncodeToString(sum[:12])
}

// MergeStarterProjections combines multiple adapter projection outputs while preserving
// snapshot-mixing flags and exclusion counts.
func MergeStarterProjections(parts ...StarterProjectionOutput) StarterProjectionOutput {
	var out StarterProjectionOutput
	for _, p := range parts {
		out.Rows = append(out.Rows, p.Rows...)
		out.Exclusions.Add(p.Exclusions)
		out.AggregateOnlyInputs += p.AggregateOnlyInputs
		out.HasCumulativeSnapshots = out.HasCumulativeSnapshots || p.HasCumulativeSnapshots
		out.HasUnderlyingEvents = out.HasUnderlyingEvents || p.HasUnderlyingEvents
	}
	return out
}

// BuildSplitOptions builds StarterSplitOptions propagating source class, exclusions,
// and snapshot-mixing guards from out.
func (out StarterProjectionOutput) BuildSplitOptions(opts StarterAdapterOptions) training.StarterSplitOptions {
	return training.StarterSplitOptions{
		DatasetID:              opts.DatasetID,
		SourceClass:            opts.SourceClass,
		TrainCutoffUTC:         opts.TrainCutoffUTC,
		ValCutoffUTC:           opts.ValCutoffUTC,
		PriorExclusions:        out.Exclusions,
		AggregateOnlyInputs:    out.AggregateOnlyInputs,
		HasCumulativeSnapshots: out.HasCumulativeSnapshots,
		HasUnderlyingEvents:    out.HasUnderlyingEvents,
	}
}

// ProjectSwarmHistoryJSON decodes JSON-encoded swarm snapshots (matching swarm.ReadMemoriaHistory)
// and projects them into privacy-preserving StarterObservationRows.
func ProjectSwarmHistoryJSON(raw []byte, opts StarterAdapterOptions) (StarterProjectionOutput, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return StarterProjectionOutput{}, nil
	}
	var snaps []HistorySwarmSnapshot
	if trimmed[0] == '[' {
		if err := json.Unmarshal(trimmed, &snaps); err != nil {
			return StarterProjectionOutput{}, fmt.Errorf("decode swarm history array: %w", err)
		}
	} else {
		var single HistorySwarmSnapshot
		if err := json.Unmarshal(trimmed, &single); err != nil {
			return StarterProjectionOutput{}, fmt.Errorf("decode swarm history object: %w", err)
		}
		snaps = []HistorySwarmSnapshot{single}
	}
	return ProjectSwarmHistorySnapshots(snaps, opts)
}

type resolvedHistoryRoot struct {
	rawRoot    string
	startedUTC time.Time
	endedUTC   time.Time
}

// ProjectSwarmHistorySnapshots projects swarm snapshots (from ReadMemoriaHistory or
// snapshot JSON) into StarterObservationRows, grouping children/retries with their root
// and excluding records whose lineage, initial context, or timestamps cannot be proven.
func ProjectSwarmHistorySnapshots(snaps []HistorySwarmSnapshot, opts StarterAdapterOptions) (StarterProjectionOutput, error) {
	if !opts.SourceClass.Valid() {
		return StarterProjectionOutput{}, fmt.Errorf("%w: invalid source_class %q", training.ErrStarterSplitInvalid, opts.SourceClass)
	}
	pseudo, err := newStarterPseudonymizer(opts.Salt)
	if err != nil {
		return StarterProjectionOutput{}, err
	}

	var out StarterProjectionOutput
	eligibleRoots := make(map[string]resolvedHistoryRoot)
	rootRejections := make(map[string]string)

	sortedSnaps := slices.Clone(snaps)
	slices.SortFunc(sortedSnaps, func(a, b HistorySwarmSnapshot) int {
		return strings.Compare(strings.TrimSpace(a.SwarmID), strings.TrimSpace(b.SwarmID))
	})

	// Pass 1: resolve eligible completed root swarms.
	for _, s := range sortedSnaps {
		sid := strings.TrimSpace(s.SwarmID)
		if sid == "" || isChildSnapshot(s) {
			continue
		}
		if reason := checkSwarmRootEligibility(s); reason != "" {
			rootRejections[sid] = reason
			continue
		}
		eligibleRoots[sid] = resolvedHistoryRoot{
			rawRoot:    sid,
			startedUTC: s.CreatedAt.UTC(),
			endedUTC:   s.UpdatedAt.UTC(),
		}
	}

	// Pass 2: project root and child tasks, grouping children with their root.
	for _, s := range sortedSnaps {
		sid := strings.TrimSpace(s.SwarmID)
		if sid == "" {
			out.Exclusions.MissingLineage++
			continue
		}
		if isNonLiveHistoryTraffic(sid, "", s.Title, s.GoalPurpose) {
			out.Exclusions.NonLiveSource++
			continue
		}

		var root resolvedHistoryRoot
		if isChildSnapshot(s) {
			rootID := ""
			if s.Lineage != nil {
				rootID = strings.TrimSpace(s.Lineage.RootSwarmID)
			}
			if rootID == "" {
				out.Exclusions.MissingLineage++
				continue
			}
			r, ok := eligibleRoots[rootID]
			if !ok {
				recordRootRejection(&out.Exclusions, rootRejections[rootID], true)
				continue
			}
			root = r
		} else {
			r, ok := eligibleRoots[sid]
			if !ok {
				recordRootRejection(&out.Exclusions, rootRejections[sid], false)
				continue
			}
			root = r
		}

		if len(s.Tasks) == 0 {
			continue
		}
		out.HasUnderlyingEvents = true
		downstream := computeSwarmDownstreamDeps(s.Tasks)
		rootKey := pseudo.key("rt", root.rawRoot)

		taskNames := make([]string, 0, len(s.Tasks))
		for name := range s.Tasks {
			taskNames = append(taskNames, name)
		}
		slices.Sort(taskNames)

		for _, name := range taskNames {
			t := s.Tasks[name]
			if t == nil {
				continue
			}
			rawTaskID := strings.TrimSpace(t.TaskID)
			if rawTaskID == "" {
				rawTaskID = strings.TrimSpace(t.Name)
			}
			if rawTaskID == "" {
				rawTaskID = name
			}
			if strings.TrimSpace(rawTaskID) == "" {
				out.Exclusions.MissingLineage++
				continue
			}
			// Scope child tasks by child swarm ID while keeping root task keys aligned cross-source.
			taskIdent := rawTaskID
			if sid != root.rawRoot {
				taskIdent = sid + "\x00" + rawTaskID
			}
			taskKey := pseudo.key("tk", root.rawRoot+"\x00"+taskIdent)

			if row, ok := projectSwarmDurationRow(rootKey, taskKey, root, t, opts.SourceClass, &out.Exclusions); ok {
				out.Rows = append(out.Rows, row)
			}
			if row, ok := projectSwarmReworkRow(rootKey, taskKey, root, t, downstream[name], opts.SourceClass, &out.Exclusions); ok {
				out.Rows = append(out.Rows, row)
			}
		}
	}

	out.Exclusions.Sum()
	return out, nil
}

func isChildSnapshot(s HistorySwarmSnapshot) bool {
	l := s.Lineage
	if l == nil {
		return false
	}
	return strings.TrimSpace(l.ParentSwarmID) != "" ||
		l.Depth != 0 ||
		(strings.TrimSpace(l.RootSwarmID) != "" && strings.TrimSpace(l.RootSwarmID) != strings.TrimSpace(s.SwarmID))
}

func checkSwarmRootEligibility(s HistorySwarmSnapshot) string {
	sid := strings.TrimSpace(s.SwarmID)
	if isNonLiveHistoryTraffic(sid, "", s.Title, s.GoalPurpose) {
		return "non_live"
	}
	if s.Status != "completed" {
		return "ineligible"
	}
	if s.CreatedAt.IsZero() || s.UpdatedAt.IsZero() {
		return "missing_ts"
	}
	if s.UpdatedAt.Before(s.CreatedAt) {
		return "invalid_ts"
	}
	return ""
}

func recordRootRejection(excl *training.StarterSplitExclusions, reason string, isChild bool) {
	switch reason {
	case "non_live":
		excl.NonLiveSource++
	case "missing_ts":
		excl.MissingTimestamp++
	case "invalid_ts":
		excl.InvalidTimestamp++
	case "ineligible":
		excl.IneligibleRoot++
	default:
		if isChild {
			excl.MissingLineage++
		} else {
			excl.IneligibleRoot++
		}
	}
}

func computeSwarmDownstreamDeps(tasks map[string]*HistoryTaskRecord) map[string]int {
	downstream := make(map[string]int, len(tasks))
	for _, t := range tasks {
		if t == nil {
			continue
		}
		for _, dep := range t.PendingDeps {
			if target := strings.TrimSpace(dep.TaskName); target != "" {
				downstream[target]++
			}
		}
	}
	return downstream
}

func projectSwarmDurationRow(
	rootKey, taskKey string,
	root resolvedHistoryRoot,
	t *HistoryTaskRecord,
	sourceClass training.StarterSourceClass,
	excl *training.StarterSplitExclusions,
) (training.StarterObservationRow, bool) {
	if t.Status != "accepted" {
		return training.StarterObservationRow{}, false
	}
	outLow := strings.ToLower(strings.TrimSpace(t.Outcome))
	if outLow == "rejected" || outLow == "incomplete" {
		excl.AmbiguousLabel++
		return training.StarterObservationRow{}, false
	}
	if t.ClaimedAt == nil || t.ReportedAt == nil || t.ClaimedAt.IsZero() || t.ReportedAt.IsZero() ||
		t.CreatedAt.IsZero() || t.UpdatedAt.IsZero() {
		excl.MissingTimestamp++
		return training.StarterObservationRow{}, false
	}
	created := t.CreatedAt.UTC()
	claimed := t.ClaimedAt.UTC()
	reported := t.ReportedAt.UTC()
	updated := t.UpdatedAt.UTC()
	if created.Before(root.startedUTC) || claimed.Before(created) ||
		!reported.After(claimed) || updated.Before(reported) || updated.After(root.endedUTC) {
		excl.InvalidTimestamp++
		return training.StarterObservationRow{}, false
	}

	ownedCount := len(t.OwnedPaths)
	if t.OwnedPathCount != nil {
		if *t.OwnedPathCount < 0 {
			excl.UnprovenContext++
			return training.StarterObservationRow{}, false
		}
		ownedCount = *t.OwnedPathCount
	}
	upstream := len(t.PendingDeps)
	if t.UpstreamDeps != nil {
		if *t.UpstreamDeps < 0 {
			excl.UnprovenContext++
			return training.StarterObservationRow{}, false
		}
		upstream = *t.UpstreamDeps
	}
	row, ok := makeDurationObservation(
		rootKey, taskKey, root.startedUTC, root.endedUTC,
		t.ReadOnly, ownedCount, upstream, reported.Sub(claimed),
		"swarm_history", sourceClass,
	)
	if !ok {
		excl.InvalidTimestamp++
		return training.StarterObservationRow{}, false
	}
	return row, true
}

func projectSwarmReworkRow(
	rootKey, taskKey string,
	root resolvedHistoryRoot,
	t *HistoryTaskRecord,
	inferredDownstream int,
	sourceClass training.StarterSourceClass,
	excl *training.StarterSplitExclusions,
) (training.StarterObservationRow, bool) {
	ctx12, ok := proveSwarmReworkContext(t, inferredDownstream)
	if !ok {
		excl.UnprovenContext++
		return training.StarterObservationRow{}, false
	}

	outcome, labelKnown, errKind := resolveSwarmReworkVerdict(t)
	switch errKind {
	case "self_certified":
		excl.SelfCertified++
		return training.StarterObservationRow{}, false
	case "ambiguous":
		excl.AmbiguousLabel++
		return training.StarterObservationRow{}, false
	}

	return training.StarterObservationRow{
		RootKey:        rootKey,
		TaskKey:        taskKey,
		RootStartedUTC: root.startedUTC,
		RootEndedUTC:   root.endedUTC,
		Specialist:     startermemoria.SpecialistReworkRisk,
		Context:        ctx12,
		Outcome:        outcome,
		LabelKnown:     labelKnown,
		Source:         "swarm_history",
		SourceClass:    sourceClass,
	}, true
}

func proveSwarmReworkContext(t *HistoryTaskRecord, inferredDownstream int) (int, bool) {
	tier := normalizeValidCostTier(t.CostTier)
	if tier == "" {
		// ReadMemoriaHistory strips cost_tier and exact owned_paths length; exclude rather than approximate.
		return 0, false
	}
	ownedCount := 0
	if t.OwnedPathCount != nil {
		if *t.OwnedPathCount < 0 {
			return 0, false
		}
		ownedCount = *t.OwnedPathCount
	} else if !t.ReadOnly && len(t.OwnedPaths) > 0 {
		// ReadMemoriaHistory sets []string{""} to mark presence only; exact count is unproven.
		if len(t.OwnedPaths) == 1 && t.OwnedPaths[0] == "" {
			return 0, false
		}
		ownedCount = len(t.OwnedPaths)
	}

	upstream := len(t.PendingDeps)
	if t.UpstreamDeps != nil {
		if *t.UpstreamDeps < 0 {
			return 0, false
		}
		upstream = *t.UpstreamDeps
	}
	downstream := inferredDownstream
	if t.DownstreamDeps != nil {
		if *t.DownstreamDeps < 0 {
			return 0, false
		}
		downstream = *t.DownstreamDeps
	}
	dagDepth := 0
	if t.DAGDepth != nil {
		if *t.DAGDepth < 0 {
			return 0, false
		}
		dagDepth = *t.DAGDepth
	}
	brief := rework.TaskBriefFeatures{
		CostTier:             tier,
		OwnedPathCount:       ownedCount,
		UpstreamDeps:         upstream,
		DownstreamDeps:       downstream,
		DAGDepth:             dagDepth,
		PriorReworkCount:     0, // never feed this task's post-claim CodeReworkCount into pre-claim context
		HasGraphPrior:        t.HasGraphPrior,
		GraphDifficultyPrior: t.GraphDifficultyPrior,
		ReadOnly:             t.ReadOnly,
	}
	ctx := rework.StarterContext12(brief)
	if ctx < 0 || ctx >= startermemoria.ReworkRiskContexts {
		return 0, false
	}
	return ctx, true
}

func resolveSwarmReworkVerdict(t *HistoryTaskRecord) (outcome int, labelKnown bool, errKind string) {
	statusLow := strings.ToLower(strings.TrimSpace(t.Status))
	outLow := strings.ToLower(strings.TrimSpace(t.Outcome))
	assignee := strings.TrimSpace(t.Assignee)

	hasIndependent := false
	hasDissent := false
	if len(t.Reviews) > 0 {
		for _, rev := range t.Reviews {
			w := firstNonEmptyStr(rev.WitnessID, rev.Witness)
			if w == "" || (assignee != "" && strings.EqualFold(w, assignee)) {
				continue
			}
			hasIndependent = true
			if rev.Dissent {
				hasDissent = true
			}
		}
		if !hasIndependent {
			return 0, false, "self_certified"
		}
	} else if wid := strings.TrimSpace(t.WitnessID); wid != "" {
		if assignee != "" && strings.EqualFold(wid, assignee) {
			return 0, false, "self_certified"
		}
		if !validWitnessRoleToken(t.WitnessRole) {
			return 0, false, "self_certified"
		}
		hasIndependent = true
	}

	if !hasIndependent {
		// Absence of a recorded independent verdict is never treated as negative.
		return 0, false, ""
	}
	if hasDissent || t.CodeReworkCount > 0 || statusLow == "rejected" || outLow == "rejected" {
		if statusLow == "rejected" && len(t.Reviews) > 0 && !hasDissent && t.CodeReworkCount == 0 {
			return 0, false, "ambiguous"
		}
		return 1, true, ""
	}
	if statusLow == "accepted" && (outLow == "" || outLow == "accepted") {
		return 0, true, ""
	}
	return 0, false, ""
}

// ProjectTimestampedExposureRecords projects timestamped ExposureRecords into
// StarterObservationRows while preserving Pillar 3 validation and redaction rules.
func ProjectTimestampedExposureRecords(recs []TimestampedExposureRecord, opts StarterAdapterOptions) (StarterProjectionOutput, error) {
	if !opts.SourceClass.Valid() {
		return StarterProjectionOutput{}, fmt.Errorf("%w: invalid source_class %q", training.ErrStarterSplitInvalid, opts.SourceClass)
	}
	pseudo, err := newStarterPseudonymizer(opts.Salt)
	if err != nil {
		return StarterProjectionOutput{}, err
	}

	var out StarterProjectionOutput
	for _, item := range recs {
		cls, err := training.ValidateRecord(item.Record, false, true)
		if err != nil {
			switch {
			case errors.Is(err, training.ErrSelfCertifiedOutcome):
				out.Exclusions.SelfCertified++
			case errors.Is(err, training.ErrHindsightSelfCredit), errors.Is(err, training.ErrHeldOutLeak):
				out.Exclusions.AmbiguousLabel++
			default:
				out.Exclusions.IneligibleRoot++
			}
			continue
		}
		if item.RootStartedUTC.IsZero() || item.RootEndedUTC.IsZero() {
			out.Exclusions.MissingTimestamp++
			continue
		}
		sUTC := item.RootStartedUTC.UTC()
		eUTC := item.RootEndedUTC.UTC()
		if eUTC.Before(sUTC) {
			out.Exclusions.InvalidTimestamp++
			continue
		}
		if item.SourceClass == training.StarterSourceLocalOnly && opts.SourceClass == training.StarterSourceReleaseEligible {
			return StarterProjectionOutput{}, training.ErrLocalOnlyReleaseRejected
		}

		out.HasUnderlyingEvents = true
		rootKey := pseudo.key("rt", item.Record.RootID)
		taskKey := pseudo.key("tk", item.Record.RootID+"\x00"+item.Record.TaskID)
		src := strings.TrimSpace(item.Source)
		if src == "" {
			src = "exposure_record"
		}

		if item.Record.Proposal != nil && item.Record.Proposal.Cogito == training.CogitoReworkV2 {
			ctx := item.Record.Proposal.ContextIndex
			if ctx >= 0 && ctx < startermemoria.ReworkRiskContexts {
				outcome := 0
				if cls.CountsAsDefect {
					outcome = 1
				}
				out.Rows = append(out.Rows, training.StarterObservationRow{
					RootKey:        rootKey,
					TaskKey:        taskKey,
					RootStartedUTC: sUTC,
					RootEndedUTC:   eUTC,
					Specialist:     startermemoria.SpecialistReworkRisk,
					Context:        ctx,
					Outcome:        outcome,
					LabelKnown:     true,
					Source:         src,
					SourceClass:    opts.SourceClass,
				})
			} else {
				out.Exclusions.UnprovenContext++
			}
		}

		if item.Record.Proposal != nil && item.Record.Proposal.Cogito == training.CogitoDuration &&
			item.Record.Exposure != nil && item.Record.Exposure.DurationMS > 0 &&
			item.Record.Outcome != nil && item.Record.Outcome.IndependentApproved && !item.Record.Outcome.IndependentRejected {
			ctx := item.Record.Proposal.ContextIndex
			if ctx >= 0 && ctx < startermemoria.DurationContexts {
				durClass, dErr := experience.DurationClass(time.Duration(item.Record.Exposure.DurationMS) * time.Millisecond)
				if dErr == nil {
					out.Rows = append(out.Rows, training.StarterObservationRow{
						RootKey:        rootKey,
						TaskKey:        taskKey,
						RootStartedUTC: sUTC,
						RootEndedUTC:   eUTC,
						Specialist:     startermemoria.SpecialistDuration,
						Context:        ctx,
						Outcome:        durClass,
						LabelKnown:     true,
						Source:         src,
						SourceClass:    opts.SourceClass,
					})
				}
			} else {
				out.Exclusions.UnprovenContext++
			}
		}
	}

	out.Exclusions.Sum()
	return out, nil
}

// ProjectDataDirStarterRows reads a local dag_runner/data directory safely (via os.OpenRoot,
// rejecting symlinks and skipping remote_events.jsonl) and projects provable runs/*.json
// and events/events.jsonl records into StarterObservationRows without combining cumulative
// memoria/task-elapsed-v1 snapshots with underlying events.
func ProjectDataDirStarterRows(dataDir string, opts StarterAdapterOptions) (StarterProjectionOutput, error) {
	if !opts.SourceClass.Valid() {
		return StarterProjectionOutput{}, fmt.Errorf("%w: invalid source_class %q", training.ErrStarterSplitInvalid, opts.SourceClass)
	}
	trimmed := strings.TrimSpace(dataDir)
	if trimmed == "" {
		return StarterProjectionOutput{}, fmt.Errorf("%w: empty data directory", training.ErrLocalDataDirInvalid)
	}
	info, err := os.Lstat(trimmed)
	if err != nil {
		return StarterProjectionOutput{}, fmt.Errorf("%w: cannot stat data directory", training.ErrLocalDataDirInvalid)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return StarterProjectionOutput{}, fmt.Errorf("%w: data directory cannot be symlink", training.ErrSymlinkRejected)
	}
	if !info.IsDir() {
		return StarterProjectionOutput{}, fmt.Errorf("%w: data path is not directory", training.ErrLocalDataDirInvalid)
	}
	rootFS, err := os.OpenRoot(trimmed)
	if err != nil {
		return StarterProjectionOutput{}, fmt.Errorf("%w: cannot open root", training.ErrLocalDataDirInvalid)
	}
	defer rootFS.Close()

	pseudo, err := newStarterPseudonymizer(opts.Salt)
	if err != nil {
		return StarterProjectionOutput{}, err
	}

	st := &dataDirProjectionState{
		rootFS: rootFS,
		pseudo: pseudo,
		opts:   opts,
	}
	st.scanRuns()
	st.scanEvents()
	st.inspectAggregateMemoria()
	st.out.Exclusions.Sum()
	return st.out, nil
}

type dataDirProjectionState struct {
	rootFS  *os.Root
	pseudo  starterPseudonymizer
	opts    StarterAdapterOptions
	out     StarterProjectionOutput
	scanned int
}

type adapterRunFile struct {
	CreatedAt           *time.Time                  `json:"created_at,omitempty"`
	UpdatedAt           *time.Time                  `json:"updated_at,omitempty"`
	FinishedAt          *time.Time                  `json:"finished_at,omitempty"`
	Nodes               map[string]*adapterRunNode  `json:"nodes"`
	RunID               string                      `json:"run_id"`
	Status              string                      `json:"status"`
	NexumGoalID         string                      `json:"nexum_goal_id"`
	PipelineName        string                      `json:"pipeline_name,omitempty"`
	PipelineDescription string                      `json:"pipeline_description,omitempty"`
	Pipeline            adapterRunPipeline          `json:"pipeline"`
	Layers              [][]string                  `json:"layers"`
}

type adapterRunPipeline struct {
	Nodes []adapterRunPipelineNode `json:"nodes"`
}

type adapterRunPipelineNode struct {
	ID               string                 `json:"id"`
	DependsOn        []adapterRunDependency `json:"depends_on"`
	Agent            string                 `json:"agent"`
	PermissionPolicy string                 `json:"permission_policy"`
	CostTier         string                 `json:"cost_tier,omitempty"`
	ReadOnly         *bool                  `json:"read_only,omitempty"`
	OwnedPaths       []string               `json:"owned_paths,omitempty"`
	OwnedPathCount   *int                   `json:"owned_path_count,omitempty"`
	Swarm            bool                   `json:"swarm"`
}

type adapterRunDependency struct {
	Node string `json:"node"`
}

type adapterRunInterval struct {
	StartedAt  string `json:"started_at"`
	FinishedAt string `json:"finished_at"`
	Status     string `json:"status"`
}

type adapterRunFinalized struct {
	Outcome string `json:"outcome"`
}

type adapterRunNode struct {
	ID             string               `json:"id"`
	Agent          string               `json:"agent"`
	LeaseWorker    string               `json:"lease_worker"`
	NexumSwarmID   string               `json:"nexum_swarm_id"`
	NexumTaskID    string               `json:"nexum_task_id"`
	Status         string               `json:"status"`
	Outcome        string               `json:"outcome"`
	RetryReason    string               `json:"retry_reason,omitempty"`
	WitnessID      string               `json:"witness_id,omitempty"`
	WitnessRole    string               `json:"witness_role,omitempty"`
	CostTier       string               `json:"cost_tier,omitempty"`
	ReadOnly       *bool                `json:"read_only,omitempty"`
	OwnedPaths     []string             `json:"owned_paths,omitempty"`
	OwnedPathCount *int                 `json:"owned_path_count,omitempty"`
	StartedAt      string               `json:"started_at"`
	FinishedAt     string               `json:"finished_at"`
	ClaimedAt      string               `json:"claimed_at,omitempty"`
	ReportedAt     string               `json:"reported_at,omitempty"`
	Previous       []adapterRunInterval `json:"previous"`
	Finalized      *adapterRunFinalized `json:"finalized"`
	Attempts       int                  `json:"attempts"`
	Swarm          bool                 `json:"swarm"`
}

func (s *dataDirProjectionState) listJSONFiles(subdir string) []string {
	fi, err := s.rootFS.Lstat(subdir)
	if err != nil || fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
		return nil
	}
	d, err := s.rootFS.Open(subdir)
	if err != nil {
		return nil
	}
	defer d.Close()
	entries, err := d.ReadDir(-1)
	if err != nil {
		return nil
	}
	var names []string
	for _, ent := range entries {
		if strings.HasSuffix(ent.Name(), ".json") {
			names = append(names, ent.Name())
		}
	}
	slices.Sort(names)
	var out []string
	for _, name := range names {
		rel := filepath.Join(subdir, name)
		if s.scanned >= adapterMaxFiles {
			break
		}
		info, lErr := s.rootFS.Lstat(rel)
		if lErr != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Size() > adapterMaxFileBytes {
			continue
		}
		out = append(out, rel)
	}
	return out
}

func (s *dataDirProjectionState) readRegularBytes(rel string) ([]byte, bool) {
	if s.scanned >= adapterMaxFiles {
		return nil, false
	}
	info, err := s.rootFS.Lstat(rel)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Size() > adapterMaxFileBytes {
		return nil, false
	}
	f, err := s.rootFS.Open(rel)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	s.scanned++
	raw, err := io.ReadAll(io.LimitReader(f, adapterMaxFileBytes+1))
	if err != nil || int64(len(raw)) > adapterMaxFileBytes {
		return nil, false
	}
	return raw, true
}

func (s *dataDirProjectionState) scanRuns() {
	for _, rel := range s.listJSONFiles("runs") {
		if filepath.Base(rel) == "index.json" {
			continue
		}
		raw, ok := s.readRegularBytes(rel)
		if !ok {
			continue
		}
		var run adapterRunFile
		if err := json.Unmarshal(raw, &run); err != nil {
			continue
		}
		rawRoot := firstNonEmptyStr(run.NexumGoalID, "")
		if rawRoot == "" && strings.TrimSpace(run.RunID) != "" {
			rawRoot = "run:" + strings.TrimSpace(run.RunID)
		}
		if rawRoot == "" || len(run.Nodes) == 0 {
			s.out.Exclusions.MissingLineage++
			continue
		}
		if isNonLiveHistoryTraffic(run.NexumGoalID, run.RunID, run.PipelineName, run.PipelineDescription) {
			s.out.Exclusions.NonLiveSource++
			continue
		}
		if strings.ToLower(strings.TrimSpace(run.Status)) != "completed" {
			s.out.Exclusions.IneligibleRoot++
			continue
		}
		rootStart, rootEnd, tsStatus := resolveRunTimestamps(run)
		switch tsStatus {
		case "missing":
			s.out.Exclusions.MissingTimestamp++
			continue
		case "invalid":
			s.out.Exclusions.InvalidTimestamp++
			continue
		}

		s.out.HasUnderlyingEvents = true
		specByID := make(map[string]adapterRunPipelineNode, len(run.Pipeline.Nodes))
		upDeps := make(map[string]int, len(run.Pipeline.Nodes))
		downDeps := make(map[string]int, len(run.Pipeline.Nodes))
		for _, pn := range run.Pipeline.Nodes {
			specByID[pn.ID] = pn
			upDeps[pn.ID] = len(pn.DependsOn)
			for _, dep := range pn.DependsOn {
				downDeps[dep.Node]++
			}
		}
		dagDepth := make(map[string]int, len(run.Nodes))
		for idx, layer := range run.Layers {
			for _, id := range layer {
				dagDepth[id] = idx
			}
		}

		rootKey := s.pseudo.key("rt", rawRoot)
		nodeIDs := make([]string, 0, len(run.Nodes))
		for id := range run.Nodes {
			nodeIDs = append(nodeIDs, id)
		}
		slices.Sort(nodeIDs)

		for _, nodeID := range nodeIDs {
			node := run.Nodes[nodeID]
			if node == nil {
				continue
			}
			spec := specByID[nodeID]
			rawTask := firstNonEmptyStr(node.NexumTaskID, run.RunID+":"+nodeID)
			taskKey := s.pseudo.key("tk", rawRoot+"\x00"+rawTask)

			readOnly, ownedCount, hasDurCtx := proveRunNodeScope(node, spec)
			if !hasDurCtx {
				s.out.Exclusions.UnprovenContext++
				continue
			}

			// Duration: accepted completed nodes with proven first-claim-to-last-report interval.
			statusLow := strings.ToLower(strings.TrimSpace(node.Status))
			outLow := strings.ToLower(strings.TrimSpace(node.Outcome))
			if statusLow == "completed" && outLow == "accepted" {
				if durMS, ok, tsKind := resolveRunNodeDurationMS(node); ok {
					if row, rowOK := makeDurationObservation(
						rootKey, taskKey, rootStart, rootEnd,
						readOnly, ownedCount, upDeps[nodeID], time.Duration(durMS)*time.Millisecond,
						"local_runs", s.opts.SourceClass,
					); rowOK {
						s.out.Rows = append(s.out.Rows, row)
					}
				} else if tsKind == "missing" {
					s.out.Exclusions.MissingTimestamp++
				} else if tsKind == "invalid" {
					s.out.Exclusions.InvalidTimestamp++
				}
			}

			// ReworkRisk: requires explicit cost tier and explicit independent non-author witness.
			tier := normalizeValidCostTier(firstNonEmptyStr(node.CostTier, spec.CostTier))
			if tier == "" {
				s.out.Exclusions.UnprovenContext++
				continue
			}
			author := firstNonEmptyStr(node.LeaseWorker, node.Agent, spec.Agent)
			witness := strings.TrimSpace(node.WitnessID)
			if witness == "" || (author != "" && strings.EqualFold(witness, author)) || !validWitnessRoleToken(node.WitnessRole) {
				if witness != "" && ((author != "" && strings.EqualFold(witness, author)) || !validWitnessRoleToken(node.WitnessRole)) {
					s.out.Exclusions.SelfCertified++
				} else {
					s.out.Exclusions.UnknownLabel++
				}
				continue
			}
			if statusLow != "completed" || (outLow != "accepted" && outLow != "rejected") {
				s.out.Exclusions.UnknownLabel++
				continue
			}
			rwOutcome, known := classifyRunReworkOutcome(outLow, node.RetryReason, node.Finalized)
			s.out.Rows = append(s.out.Rows, makeReworkObservation(
				rootKey, taskKey, rootStart, rootEnd,
				tier, readOnly, ownedCount, upDeps[nodeID], downDeps[nodeID], dagDepth[nodeID],
				rwOutcome, known, "local_runs", s.opts.SourceClass,
			))
		}
	}
}

func resolveRunTimestamps(run adapterRunFile) (time.Time, time.Time, string) {
	if run.CreatedAt == nil || run.CreatedAt.IsZero() {
		return time.Time{}, time.Time{}, "missing"
	}
	var end *time.Time
	if run.FinishedAt != nil && !run.FinishedAt.IsZero() {
		end = run.FinishedAt
	} else if run.UpdatedAt != nil && !run.UpdatedAt.IsZero() {
		end = run.UpdatedAt
	}
	if end == nil {
		return time.Time{}, time.Time{}, "missing"
	}
	sUTC := run.CreatedAt.UTC()
	eUTC := end.UTC()
	if eUTC.Before(sUTC) {
		return time.Time{}, time.Time{}, "invalid"
	}
	return sUTC, eUTC, ""
}

func proveRunNodeScope(node *adapterRunNode, spec adapterRunPipelineNode) (readOnly bool, ownedCount int, ok bool) {
	var hasRO bool
	if node.ReadOnly != nil {
		readOnly = *node.ReadOnly
		hasRO = true
	} else if spec.ReadOnly != nil {
		readOnly = *spec.ReadOnly
		hasRO = true
	}

	var hasOwned bool
	switch {
	case node.OwnedPathCount != nil:
		if *node.OwnedPathCount < 0 {
			return false, 0, false
		}
		ownedCount = *node.OwnedPathCount
		hasOwned = true
	case spec.OwnedPathCount != nil:
		if *spec.OwnedPathCount < 0 {
			return false, 0, false
		}
		ownedCount = *spec.OwnedPathCount
		hasOwned = true
	case len(node.OwnedPaths) > 0:
		ownedCount = len(node.OwnedPaths)
		hasOwned = true
	case len(spec.OwnedPaths) > 0:
		ownedCount = len(spec.OwnedPaths)
		hasOwned = true
	case hasRO && readOnly:
		ownedCount = 0
		hasOwned = true
	}
	if !hasRO || !hasOwned {
		return false, 0, false
	}
	return readOnly, ownedCount, true
}

func resolveRunNodeDurationMS(node *adapterRunNode) (int64, bool, string) {
	startStr := strings.TrimSpace(node.ClaimedAt)
	endStr := strings.TrimSpace(node.ReportedAt)
	if startStr == "" || endStr == "" {
		if node.Attempts > 1 || len(node.Previous) > 0 {
			if len(node.Previous) == 0 || strings.TrimSpace(node.Previous[0].StartedAt) == "" {
				return 0, false, "missing"
			}
			startStr = strings.TrimSpace(node.Previous[0].StartedAt)
			endStr = strings.TrimSpace(node.FinishedAt)
		} else {
			startStr = strings.TrimSpace(node.StartedAt)
			endStr = strings.TrimSpace(node.FinishedAt)
		}
	}
	if startStr == "" || endStr == "" {
		return 0, false, "missing"
	}
	t0, ok0 := parseAdapterTime(startStr)
	t1, ok1 := parseAdapterTime(endStr)
	if !ok0 || !ok1 || !t1.After(t0) {
		return 0, false, "invalid"
	}
	return t1.Sub(t0).Milliseconds(), true, ""
}

func classifyRunReworkOutcome(outcomeLow, retryStr string, finalized *adapterRunFinalized) (int, bool) {
	if outcomeLow == "rejected" || (finalized != nil && strings.EqualFold(strings.TrimSpace(finalized.Outcome), "rejected")) {
		return 1, true
	}
	rr := training.RetryReason(strings.ToLower(strings.TrimSpace(retryStr)))
	if rr.IsWitnessDefect() {
		return 1, true
	}
	if rr == "" || rr == training.RetryNone || rr.IsOperationalRetry() {
		return 0, true
	}
	return 0, false
}

type adapterEventEnvelope struct {
	Author    json.RawMessage     `json:"author"`
	Record    *adapterEventRecord `json:"record"`
	Attrs     map[string]any      `json:"attrs"`
	Metrics   map[string]float64  `json:"metrics"`
	Outcome   string              `json:"outcome"`
}

type adapterEventRecord struct {
	Attrs   map[string]any     `json:"attrs"`
	Metrics map[string]float64 `json:"metrics"`
	Outcome string             `json:"outcome"`
}

func (s *dataDirProjectionState) scanEvents() {
	// Strictly read events/events.jsonl; never remote_events.jsonl.
	rel := filepath.Join("events", "events.jsonl")
	fi, err := s.rootFS.Lstat(rel)
	if err != nil || fi.Mode()&os.ModeSymlink != 0 || !fi.Mode().IsRegular() {
		return
	}
	f, err := s.rootFS.Open(rel)
	if err != nil {
		return
	}
	defer f.Close()

	limited := &io.LimitedReader{R: f, N: adapterMaxStreamBytes}
	reader := bufio.NewReaderSize(limited, 64*1024)
	for {
		line, oversized, rErr := readAdapterLine(reader, adapterMaxLineBytes)
		if oversized {
			if rErr == io.EOF {
				break
			}
			continue
		}
		trimmed := bytes.TrimSpace(line)
		budgetCut := errors.Is(rErr, io.EOF) && limited.N == 0 && !bytes.HasSuffix(line, []byte("\n"))
		if len(trimmed) > 0 && !budgetCut {
			s.processEventLine(trimmed)
		}
		if rErr != nil {
			break
		}
	}
}

func readAdapterLine(r *bufio.Reader, maxBytes int) ([]byte, bool, error) {
	var buf []byte
	oversized := false
	for {
		frag, err := r.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			if !oversized {
				if len(buf)+len(frag) > maxBytes {
					oversized = true
					buf = nil
				} else {
					buf = append(buf, frag...)
				}
			}
			continue
		}
		if !oversized {
			if len(buf)+len(frag) > maxBytes {
				oversized = true
				buf = nil
			} else {
				buf = append(buf, frag...)
			}
		}
		return buf, oversized, err
	}
}

func (s *dataDirProjectionState) processEventLine(line []byte) {
	var env adapterEventEnvelope
	if err := json.Unmarshal(line, &env); err != nil {
		return
	}
	attrs, metrics, outcome := env.Attrs, env.Metrics, env.Outcome
	if env.Record != nil {
		attrs, metrics, outcome = env.Record.Attrs, env.Record.Metrics, env.Record.Outcome
	}
	if attrs == nil && metrics == nil && outcome == "" {
		return
	}

	rawRoot := firstNonEmptyStr(mapStr(attrs, "root_id"), mapStr(attrs, "swarm_id"), mapStr(attrs, "goal_id"))
	rawTask := firstNonEmptyStr(mapStr(attrs, "task_id"), mapStr(attrs, "task_name"), mapStr(attrs, "node_id"), mapStr(attrs, "stage_id"))
	if rawRoot == "" || rawTask == "" {
		s.out.Exclusions.MissingLineage++
		return
	}
	if isNonLiveHistoryTraffic(rawRoot, "", mapStr(attrs, "title"), mapStr(attrs, "traffic_source")) {
		s.out.Exclusions.NonLiveSource++
		return
	}
	startStr := mapStr(attrs, "root_started_utc")
	endStr := mapStr(attrs, "root_ended_utc")
	if startStr == "" || endStr == "" {
		s.out.Exclusions.MissingTimestamp++
		return
	}
	sUTC, okS := parseAdapterTime(startStr)
	eUTC, okE := parseAdapterTime(endStr)
	if !okS || !okE || eUTC.Before(sUTC) {
		s.out.Exclusions.InvalidTimestamp++
		return
	}

	outcomeLow := strings.ToLower(strings.TrimSpace(firstNonEmptyStr(outcome, mapStr(attrs, "outcome"))))
	if outcomeLow != "accepted" && outcomeLow != "rejected" {
		s.out.Exclusions.UnknownLabel++
		return
	}

	witness := firstNonEmptyStr(mapStr(attrs, "witness_id"), mapStr(attrs, "verifier_id"), mapStr(attrs, "evaluator_id"))
	author := firstNonEmptyStr(mapStr(attrs, "task_author_id"), mapStr(attrs, "author"), mapStr(attrs, "worker_id"), decodeJSONAuthor(env.Author))
	witnessRole := mapStr(attrs, "witness_role")
	if witness == "" {
		s.out.Exclusions.UnknownLabel++
		return
	}
	if (author != "" && strings.EqualFold(witness, author)) || !validWitnessRoleToken(witnessRole) {
		s.out.Exclusions.SelfCertified++
		return
	}

	ro, hasRO := mapBool(attrs, "read_only")
	ownedCount, hasOwned := mapInt(attrs, "owned_path_count", metrics)
	if !hasOwned {
		if arr, ok := attrs["owned_paths"].([]any); ok {
			ownedCount = len(arr)
			hasOwned = true
		} else if hasRO && ro {
			ownedCount = 0
			hasOwned = true
		}
	}
	upDeps, hasUp := mapInt(attrs, "upstream_deps", metrics)
	if !hasRO || !hasOwned || !hasUp || ownedCount < 0 || upDeps < 0 {
		s.out.Exclusions.UnprovenContext++
		return
	}

	s.out.HasUnderlyingEvents = true
	rootKey := s.pseudo.key("rt", rawRoot)
	taskKey := s.pseudo.key("tk", rawRoot+"\x00"+rawTask)

	if outcomeLow == "accepted" {
		durMS := int64(metrics["duration_ms"])
		if durMS <= 0 {
			durMS = int64(metrics["elapsed_ms"])
		}
		if durMS > 0 {
			if row, ok := makeDurationObservation(
				rootKey, taskKey, sUTC.UTC(), eUTC.UTC(),
				ro, ownedCount, upDeps, time.Duration(durMS)*time.Millisecond,
				"local_events", s.opts.SourceClass,
			); ok {
				s.out.Rows = append(s.out.Rows, row)
			}
		}
	}

	tier := normalizeValidCostTier(mapStr(attrs, "cost_tier"))
	if tier != "" {
		downDeps, _ := mapInt(attrs, "downstream_deps", metrics)
		dagDepth, _ := mapInt(attrs, "dag_depth", metrics)
		rwOutcome, known := classifyEventReworkOutcome(outcomeLow, mapStr(attrs, "retry_reason"), attrs, metrics)
		s.out.Rows = append(s.out.Rows, makeReworkObservation(
			rootKey, taskKey, sUTC.UTC(), eUTC.UTC(),
			tier, ro, ownedCount, upDeps, max(0, downDeps), max(0, dagDepth),
			rwOutcome, known, "local_events", s.opts.SourceClass,
		))
	}
}

func classifyEventReworkOutcome(outcomeLow, retryStr string, attrs map[string]any, metrics map[string]float64) (int, bool) {
	if outcomeLow == "rejected" {
		return 1, true
	}
	rr := training.RetryReason(strings.ToLower(strings.TrimSpace(retryStr)))
	if rr.IsWitnessDefect() {
		return 1, true
	}
	if b, ok := mapBool(attrs, "independent_rejected"); ok && b {
		return 1, true
	}
	if b, ok := mapBool(attrs, "defect"); ok && b {
		return 1, true
	}
	if b, ok := mapBool(attrs, "rework"); ok && b {
		return 1, true
	}
	if metrics["rework"] > 0 || metrics["code_reworks"] > 0 || metrics["witness_defects"] > 0 {
		return 1, true
	}
	if rr == "" || rr == training.RetryNone || rr.IsOperationalRetry() {
		return 0, true
	}
	return 0, false
}

func (s *dataDirProjectionState) inspectAggregateMemoria() {
	memDir := filepath.Join("memoria", experience.Room)
	memRoomDir := filepath.Join(memDir, experience.Room)
	var aggCount int
	for _, dir := range []string{memDir, memRoomDir} {
		for _, rel := range s.listJSONFiles(dir) {
			base := filepath.Base(rel)
			if base == "ledger.json" || isHex64File(base) {
				aggCount++
			}
		}
	}
	if aggCount == 0 {
		return
	}
	if s.opts.IncludeAggregateMemoria {
		s.out.AggregateOnlyInputs += aggCount
		s.out.HasCumulativeSnapshots = true
		return
	}
	// Never combine cumulative snapshots with underlying events: exclude aggregate-only memoria files.
	s.out.Exclusions.AggregateOnlySkipped += aggCount
}

func isHex64File(base string) bool {
	stem := strings.TrimSuffix(base, ".json")
	if len(stem) != 64 {
		return false
	}
	for i := 0; i < len(stem); i++ {
		c := stem[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func isNonLiveHistoryTraffic(swarmID, runID, title, goal string) bool {
	if strings.HasPrefix(strings.TrimSpace(title), "[BENCHMARK-SOAK]") {
		return true
	}
	for _, field := range []string{swarmID, runID} {
		low := strings.ToLower(strings.TrimSpace(field))
		if strings.HasPrefix(low, "swm-replay") || strings.Contains(low, "replay-") ||
			low == "stress" || strings.HasPrefix(low, "stress-") || strings.HasPrefix(low, "swm-stress") {
			return true
		}
	}
	for _, text := range []string{title, goal} {
		low := strings.ToLower(text)
		if strings.Contains(low, "[replay]") || strings.Contains(low, "[stress]") ||
			strings.Contains(low, "source=replay") || strings.Contains(low, "source=stress") {
			return true
		}
	}
	return false
}

func normalizeValidCostTier(tier string) string {
	switch strings.ToLower(strings.TrimSpace(tier)) {
	case "trivial", "standard", "complex", "critical":
		return strings.ToLower(strings.TrimSpace(tier))
	default:
		return ""
	}
}

func validWitnessRoleToken(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case "", "witness", "verifier", "independent_evaluator":
		return true
	default:
		return false
	}
}

func parseAdapterTime(s string) (time.Time, bool) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return time.Time{}, false
	}
	if t, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
		return t.UTC(), true
	}
	if t, err := time.Parse(time.RFC3339, trimmed); err == nil {
		return t.UTC(), true
	}
	return time.Time{}, false
}

func decodeJSONAuthor(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var asStr string
	if json.Unmarshal(trimmed, &asStr) == nil {
		return strings.TrimSpace(asStr)
	}
	sum := sha256.Sum256(trimmed)
	return "pub:" + hex.EncodeToString(sum[:16])
}

func mapStr(attrs map[string]any, key string) string {
	if attrs == nil {
		return ""
	}
	v, ok := attrs[key]
	if !ok || v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}

func mapBool(attrs map[string]any, key string) (bool, bool) {
	if attrs == nil {
		return false, false
	}
	v, ok := attrs[key]
	if !ok || v == nil {
		return false, false
	}
	switch x := v.(type) {
	case bool:
		return x, true
	case string:
		b, err := strconv.ParseBool(strings.TrimSpace(x))
		return b, err == nil
	default:
		return false, false
	}
}

func mapInt(attrs map[string]any, key string, metrics map[string]float64) (int, bool) {
	if attrs != nil {
		if v, ok := attrs[key]; ok && v != nil {
			switch x := v.(type) {
			case float64:
				return int(x), true
			case string:
				if n, err := strconv.Atoi(strings.TrimSpace(x)); err == nil {
					return n, true
				}
			}
		}
	}
	if metrics != nil {
		if v, ok := metrics[key]; ok {
			return int(v), true
		}
	}
	return 0, false
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func makeDurationObservation(
	rootKey, taskKey string,
	rootStart, rootEnd time.Time,
	readOnly bool,
	ownedCount, upstream int,
	elapsed time.Duration,
	source string,
	sourceClass training.StarterSourceClass,
) (training.StarterObservationRow, bool) {
	durClass, err := experience.DurationClass(elapsed)
	if err != nil {
		return training.StarterObservationRow{}, false
	}
	a, b := experience.Context(readOnly, ownedCount, upstream)
	return training.StarterObservationRow{
		RootKey:        rootKey,
		TaskKey:        taskKey,
		RootStartedUTC: rootStart,
		RootEndedUTC:   rootEnd,
		Specialist:     startermemoria.SpecialistDuration,
		Context:        a*3 + b,
		Outcome:        durClass,
		LabelKnown:     true,
		Source:         source,
		SourceClass:    sourceClass,
	}, true
}

func makeReworkObservation(
	rootKey, taskKey string,
	rootStart, rootEnd time.Time,
	costTier string,
	readOnly bool,
	ownedCount, upstream, downstream, dagDepth int,
	outcome int,
	labelKnown bool,
	source string,
	sourceClass training.StarterSourceClass,
) training.StarterObservationRow {
	brief := rework.TaskBriefFeatures{
		CostTier:       costTier,
		OwnedPathCount: ownedCount,
		UpstreamDeps:   upstream,
		DownstreamDeps: downstream,
		DAGDepth:       dagDepth,
		ReadOnly:       readOnly,
	}
	return training.StarterObservationRow{
		RootKey:        rootKey,
		TaskKey:        taskKey,
		RootStartedUTC: rootStart,
		RootEndedUTC:   rootEnd,
		Specialist:     startermemoria.SpecialistReworkRisk,
		Context:        rework.StarterContext12(brief),
		Outcome:        outcome,
		LabelKnown:     labelKnown,
		Source:         source,
		SourceClass:    sourceClass,
	}
}
