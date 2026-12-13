package server

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/swarm"
)

const (
	// DefaultReplayLimit caps stratified historical swarm sampling at 40 swarms.
	DefaultReplayLimit = 40

	// Canonical historical swarm strata for stratified replay sampling.
	StratumRealEngineering = "real_engineering"
	StratumSurgeryMutation = "surgery_mutation"
	StratumDissentHeavy    = "dissent_heavy"
	StratumStressTest      = "stress_test"

	maxReplayCasesPerHookPerSwarm = 6
)

// DefaultReplayHooks lists the 5 decision surfaces evaluated during historical swarm replay.
var DefaultReplayHooks = []string{
	decisions.HookCostRouter,
	decisions.HookDissentTriage,
	decisions.HookDAGReflex,
	decisions.HookPlanLint,
	decisions.HookWakeRouter,
}

var replayStrataOrder = []string{
	StratumRealEngineering,
	StratumSurgeryMutation,
	StratumDissentHeavy,
	StratumStressTest,
}

// ReplayOptions configures ReplayHistoricalSwarms.
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type ReplayOptions struct {
	Experiments       []string `json:"experiments,omitempty"`
	Model             string   `json:"model,omitempty"`
	ABModel           string   `json:"ab_model,omitempty"`
	Limit             int      `json:"limit,omitempty"`
	MaxDecisions      int      `json:"max_decisions,omitempty"`
	DisagreementLimit int      `json:"disagreement_limit,omitempty"`
	DryRun            bool     `json:"dry_run,omitempty"`
}

// ReplayResult reports replay sampling counts, persisted evaluations, and Keep/Tune/Toss scorecards.
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type ReplayResult struct {
	Model              string                         `json:"model"`
	ABModel            string                         `json:"ab_model"`
	Scorecard          decisions.Scorecard            `json:"scorecard"`
	Experiments        []decisions.Scorecard          `json:"experiments"`
	Disagreements      []decisions.DisagreementRecord `json:"disagreements"`
	StrataCounts       map[string]int                 `json:"strata_counts,omitempty"`
	SampledStrata      map[string]int                 `json:"sampled_strata,omitempty"`
	HookCounts         map[string]int                 `json:"hook_counts,omitempty"`
	SwarmsScanned      int                            `json:"swarms_scanned"`
	SwarmsReplayed     int                            `json:"swarms_replayed"`
	SkippedCount       int                            `json:"skipped_count,omitempty"`
	DecisionsEvaluated int                            `json:"decisions_evaluated"`
	DryRun             bool                           `json:"dry_run"`
}

type loadedReplaySwarm struct {
	dirName    string
	snap       *swarm.SwarmSnapshot
	board      []swarm.BoardEntry
	blackboard []swarm.BlackboardEntry
	topo       swarm.DAGTopology
	stratum    string
	richness   int
}

type replayCase struct {
	BaselineBool   *bool
	ActualBool     *bool
	OutcomeSuccess *bool
	Hook           string
	SwarmID        string
	TaskName       string
	NodeID         string
	BaselineLabel  string
	ActualLabel    string
	Notes          string
	Spec           decisions.PromptSpec
}

type boardDissentEvent struct {
	TaskName   string
	Witness    string
	Severity   string
	Assessment string
	Seq        uint64
}

func normalizeReplayExperiments(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return slices.Clone(DefaultReplayHooks), nil
	}
	out := make([]string, 0, len(raw))
	seen := make(map[string]bool, len(raw))
	for _, item := range raw {
		h := strings.ToLower(strings.TrimSpace(item))
		if h == "" {
			continue
		}
		if !slices.Contains(DefaultReplayHooks, h) {
			return nil, fmt.Errorf("unsupported replay experiment %q (want one of %s)", item, strings.Join(DefaultReplayHooks, ", "))
		}
		if !seen[h] {
			seen[h] = true
			out = append(out, h)
		}
	}
	if len(out) == 0 {
		return slices.Clone(DefaultReplayHooks), nil
	}
	return out, nil
}

func hasPersistedSwarmMarker(dir string) bool {
	for _, name := range []string{"nexum.db", ".db_owner", "state.json", "nexum"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
			return true
		}
	}
	return false
}

// ReplayHistoricalSwarms scans persisted swarms in swarmsDir using swarm.LoadPersistedSwarmDir,
// performs stratified sampling across real engineering, surgery/mutation, dissent-heavy, and
// stress-test strata, evaluates cost_router, dissent_triage, dag_reflex, plan_lint, and wake_router
// against historical ground truth, persists source='replay' observations and outcomes in
// jev_shadow.db (unless DryRun is true), and returns the Scorecard report.
func ReplayHistoricalSwarms(
	ctx context.Context,
	swarmsDir string,
	runner *decisions.ShadowRunner,
	opts ReplayOptions,
) (*ReplayResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	swarmsDir = strings.TrimSpace(swarmsDir)
	if swarmsDir == "" {
		return nil, errors.New("jev replay: swarmsDir is required")
	}
	info, err := os.Stat(swarmsDir)
	if err != nil {
		return nil, fmt.Errorf("jev replay: stat swarmsDir %q: %w", swarmsDir, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("jev replay: %q is not a directory", swarmsDir)
	}
	if !opts.DryRun && runner == nil {
		return nil, errors.New("jev replay: ShadowRunner is required when dry_run is false")
	}
	if opts.Limit < 0 || opts.MaxDecisions < 0 || opts.DisagreementLimit < 0 {
		return nil, errors.New("jev replay: limit, max_decisions, and disagreement_limit must be non-negative")
	}

	exps, err := normalizeReplayExperiments(opts.Experiments)
	if err != nil {
		return nil, err
	}
	limit := opts.Limit
	if limit <= 0 {
		limit = DefaultReplayLimit
	}
	disLimit := opts.DisagreementLimit
	if disLimit <= 0 {
		disLimit = defaultJevDisagreementLim
	}
	disLimit = min(disLimit, maxJevDisagreementLim)

	model := cmp.Or(strings.TrimSpace(opts.Model), decisions.DefaultModel)
	abModel := cmp.Or(strings.TrimSpace(opts.ABModel), decisions.DefaultABModel)

	loaded, skipped, err := scanPersistedSwarmsForReplay(ctx, swarmsDir)
	if err != nil {
		return nil, err
	}

	strataCounts := make(map[string]int, len(replayStrataOrder))
	for _, sw := range loaded {
		strataCounts[sw.stratum]++
	}
	sampled, sampledStrata := stratifiedSampleSwarms(loaded, limit)

	wantHooks := make(map[string]bool, len(exps))
	for _, h := range exps {
		wantHooks[h] = true
	}

	perSwarmCases := make([][]replayCase, len(sampled))
	for i, sw := range sampled {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		perSwarmCases[i] = extractSwarmReplayCases(sw, wantHooks)
	}
	cases := interleaveReplayCases(perSwarmCases, opts.MaxDecisions)

	hookCounts := make(map[string]int, len(exps))
	for _, c := range cases {
		hookCounts[c.Hook]++
	}

	res := &ReplayResult{
		Model:              model,
		ABModel:            abModel,
		StrataCounts:       strataCounts,
		SampledStrata:      sampledStrata,
		HookCounts:         hookCounts,
		SwarmsScanned:      len(loaded),
		SwarmsReplayed:     len(sampled),
		SkippedCount:       skipped,
		DecisionsEvaluated: len(cases),
		DryRun:             opts.DryRun,
	}

	var evals []decisions.JoinedEvaluation
	if opts.DryRun {
		evals = evaluateDryRunReplayCases(cases, model, abModel)
	} else {
		evals, err = executeRunnerReplayCases(ctx, runner, cases, model, abModel)
		if err != nil {
			return nil, err
		}
	}

	thresholds := decisions.DefaultScorecardThresholds()
	overall := decisions.ComputeScorecardFromEvaluations(evals, decisions.ScorecardFilter{
		DisagreementLimit: disLimit,
	}, thresholds)
	experiments := make([]decisions.Scorecard, 0, len(exps))
	for _, h := range exps {
		experiments = append(experiments, decisions.ComputeScorecardFromEvaluations(evals, decisions.ScorecardFilter{
			Hook:              h,
			DisagreementLimit: disLimit,
		}, thresholds))
	}

	res.Scorecard = overall
	res.Experiments = experiments
	res.Disagreements = nonNilSlice(overall.RecentDisagreements)
	return res, nil
}

func scanPersistedSwarmsForReplay(ctx context.Context, swarmsDir string) ([]loadedReplaySwarm, int, error) {
	entries, err := os.ReadDir(swarmsDir)
	if err != nil {
		return nil, 0, fmt.Errorf("jev replay: read swarmsDir %q: %w", swarmsDir, err)
	}
	var names []string
	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() || name == "archive" || strings.HasPrefix(name, ".") {
			continue
		}
		names = append(names, name)
	}
	slices.Sort(names)

	var (
		loaded  []loadedReplaySwarm
		skipped int
	)
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, skipped, err
		}
		dir := filepath.Join(swarmsDir, name)
		if !hasPersistedSwarmMarker(dir) {
			skipped++
			continue
		}
		snap, board, blackboard, err := swarm.LoadPersistedSwarmDir(dir)
		if err != nil || snap == nil {
			skipped++
			continue
		}
		topo := swarm.ComputeDAGTopology(snap, board)
		stratum, richness := classifySwarmStratum(snap, board, blackboard, topo)
		loaded = append(loaded, loadedReplaySwarm{
			dirName:    name,
			snap:       snap,
			board:      board,
			blackboard: blackboard,
			topo:       topo,
			stratum:    stratum,
			richness:   richness,
		})
	}
	return loaded, skipped, nil
}

func classifySwarmStratum(snap *swarm.SwarmSnapshot, board []swarm.BoardEntry, blackboard []swarm.BlackboardEntry, topo swarm.DAGTopology) (string, int) {
	metaLow := strings.ToLower(strings.TrimSpace(snap.SwarmID + " " + snap.Title + " " + snap.GoalPurpose))
	isStressKeyword := containsAnyFold(metaLow, "stress", "soak", "benchmark", "bench", "scale test", "scale_test", "synthetic", "storm", "flood", "churn")

	var (
		reviewDissents int
		vetoes         int
		reworks        int
		failedTasks    int
		ownedPathTasks int
	)
	for _, t := range snap.Tasks {
		if t == nil {
			continue
		}
		if len(t.OwnedPaths) > 0 {
			ownedPathTasks++
		}
		if t.Generation > 1 {
			reworks++
		}
		if t.Status == swarm.TaskStatusRejected || t.Status == swarm.TaskStatusIncomplete {
			failedTasks++
		}
		for _, rev := range t.Reviews {
			if rev.Dissent {
				reviewDissents++
			}
		}
	}
	for _, ac := range snap.Accords {
		if ac != nil {
			vetoes += len(ac.Vetoes)
		}
	}
	boardDissents := len(collectBoardDissents(board))
	totalDissents := max(reviewDissents, boardDissents) + vetoes
	specDefects := countBoardAction(board, "spec_defect_routed")
	richness := len(snap.Tasks) + len(board) + len(blackboard) + totalDissents*3 + topo.MutationScore*2 + reworks*2

	if isStressKeyword || len(snap.Tasks) >= 45 || (len(snap.Tasks) >= 20 && ownedPathTasks == 0 && len(board) <= len(snap.Tasks)*2) {
		return StratumStressTest, richness
	}

	hasDissentSignal := totalDissents >= 2 ||
		specDefects > 0 ||
		(totalDissents >= 1 && (reworks > 0 || failedTasks > 0)) ||
		failedTasks >= 2
	hasSurgerySignal := topo.MutationScore > 0 ||
		topo.TotalSurgeryActions > 0 ||
		topo.NodesAddedMidFlight > 0 ||
		topo.NodesRemovedMidFlight > 0 ||
		topo.PlanRevisionWaves > 1 ||
		topo.CoordinatorMidRunActions > 0

	if hasDissentSignal && (!hasSurgerySignal || totalDissents >= topo.TotalSurgeryActions) {
		return StratumDissentHeavy, richness
	}
	if hasSurgerySignal {
		return StratumSurgeryMutation, richness
	}
	if hasDissentSignal {
		return StratumDissentHeavy, richness
	}
	return StratumRealEngineering, richness
}

func stratifiedSampleSwarms(loaded []loadedReplaySwarm, limit int) ([]loadedReplaySwarm, map[string]int) {
	sampledStrata := make(map[string]int, len(replayStrataOrder))
	if len(loaded) == 0 || limit <= 0 {
		return nil, sampledStrata
	}
	if len(loaded) <= limit {
		out := slices.Clone(loaded)
		for _, sw := range out {
			sampledStrata[sw.stratum]++
		}
		return out, sampledStrata
	}

	buckets := make(map[string][]loadedReplaySwarm, len(replayStrataOrder))
	for _, sw := range loaded {
		buckets[sw.stratum] = append(buckets[sw.stratum], sw)
	}
	for _, st := range replayStrataOrder {
		b := buckets[st]
		slices.SortStableFunc(b, func(a, b loadedReplaySwarm) int {
			if c := cmp.Compare(b.richness, a.richness); c != 0 {
				return c
			}
			if !a.snap.CreatedAt.Equal(b.snap.CreatedAt) {
				if b.snap.CreatedAt.After(a.snap.CreatedAt) {
					return 1
				}
				return -1
			}
			return cmp.Compare(a.snap.SwarmID, b.snap.SwarmID)
		})
		buckets[st] = b
	}

	out := make([]loadedReplaySwarm, 0, limit)
	idxs := make(map[string]int, len(replayStrataOrder))
	for len(out) < limit {
		progressed := false
		for _, st := range replayStrataOrder {
			if len(out) >= limit {
				break
			}
			b := buckets[st]
			i := idxs[st]
			if i < len(b) {
				out = append(out, b[i])
				idxs[st] = i + 1
				sampledStrata[st]++
				progressed = true
			}
		}
		if !progressed {
			break
		}
	}
	return out, sampledStrata
}

func interleaveReplayCases(perSwarm [][]replayCase, maxDecisions int) []replayCase {
	total := 0
	for _, list := range perSwarm {
		total += len(list)
	}
	if total == 0 {
		return nil
	}
	if maxDecisions <= 0 || total <= maxDecisions {
		out := make([]replayCase, 0, total)
		for _, list := range perSwarm {
			out = append(out, list...)
		}
		return out
	}

	out := make([]replayCase, 0, maxDecisions)
	idxs := make([]int, len(perSwarm))
	for len(out) < maxDecisions {
		progressed := false
		for i, list := range perSwarm {
			if len(out) >= maxDecisions {
				break
			}
			if idxs[i] < len(list) {
				out = append(out, list[idxs[i]])
				idxs[i]++
				progressed = true
			}
		}
		if !progressed {
			break
		}
	}
	return out
}

func evaluateDryRunReplayCases(cases []replayCase, model, abModel string) []decisions.JoinedEvaluation {
	now := time.Now().UTC()
	evals := make([]decisions.JoinedEvaluation, 0, len(cases))
	for i, c := range cases {
		decID := fmt.Sprintf("replay-dry-%s-%d", decisions.SanitizeQuestionID(c.Hook), i+1)
		chosenModel := model
		abGroup := classifyModelABGroup(chosenModel)
		if abModel != "" && !strings.EqualFold(abModel, model) && i%10 == 0 {
			chosenModel = abModel
			abGroup = classifyModelABGroup(chosenModel)
		}
		qType := decisions.QuestionTypeChoice
		if q, ok := c.Spec.Request.Questions[c.Spec.PrimaryQuestionID]; ok && q.Type() != "" {
			qType = q.Type()
		}
		obs := decisions.Observation{
			DecisionID:     decID,
			Hook:           c.Hook,
			QuestionID:     c.Spec.PrimaryQuestionID,
			QuestionType:   string(qType),
			Model:          chosenModel,
			ABGroup:        abGroup,
			SwarmID:        c.SwarmID,
			TaskName:       c.TaskName,
			RunID:          "replay",
			NodeID:         c.NodeID,
			PredictedLabel: c.BaselineLabel,
			PredictedBool:  cloneBoolPtr(c.BaselineBool),
			Confidence:     0.50,
			Applicability:  1.0,
			InputDigest:    c.Spec.InputDigest,
			CreatedAt:      now.Add(time.Duration(i) * time.Millisecond),
		}
		out := &decisions.Outcome{
			DecisionID:     decID,
			Hook:           c.Hook,
			BaselineLabel:  c.BaselineLabel,
			BaselineBool:   cloneBoolPtr(c.BaselineBool),
			ActualLabel:    c.ActualLabel,
			ActualBool:     cloneBoolPtr(c.ActualBool),
			OutcomeSuccess: cloneBoolPtr(c.OutcomeSuccess),
			Notes:          c.Notes,
			CreatedAt:      obs.CreatedAt,
		}
		evals = append(evals, decisions.JoinedEvaluation{
			Observation: obs,
			Outcome:     out,
		})
	}
	return evals
}

func executeRunnerReplayCases(
	ctx context.Context,
	runner *decisions.ShadowRunner,
	cases []replayCase,
	model, abModel string,
) ([]decisions.JoinedEvaluation, error) {
	if len(cases) == 0 {
		return nil, nil
	}
	var rnd [4]byte
	_, _ = rand.Read(rnd[:])
	runNonce := fmt.Sprintf("%d-%s", time.Now().UTC().UnixNano(), hex.EncodeToString(rnd[:]))

	st := runner.Stats()
	batchSize := max(1, min(32, st.QueueCap/2))
	if st.QueueCap <= 0 {
		batchSize = 16
	}

	type submittedItem struct {
		decID string
		rc    replayCase
	}
	submitted := make([]submittedItem, 0, len(cases))
	submittedSet := make(map[string]bool, len(cases))

	for start := 0; start < len(cases); start += batchSize {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(len(cases), start+batchSize)
		for i := start; i < end; i++ {
			c := cases[i]
			spec := c.Spec
			if model != "" && !strings.EqualFold(model, decisions.DefaultModel) {
				spec.Request.Model = model
				if abModel != "" && !strings.EqualFold(abModel, model) && i%10 == 0 {
					spec.Request.Model = abModel
				}
			}
			decID := fmt.Sprintf("replay-%s-%s-%d", decisions.SanitizeQuestionID(c.Hook), runNonce, i+1)
			meta := decisions.ShadowMeta{
				DecisionID:    decID,
				SwarmID:       c.SwarmID,
				TaskName:      c.TaskName,
				RunID:         "replay",
				NodeID:        c.NodeID,
				BaselineLabel: c.BaselineLabel,
				BaselineBool:  cloneBoolPtr(c.BaselineBool),
			}
			if runner.SubmitPrompt(spec, meta) {
				submitted = append(submitted, submittedItem{decID: decID, rc: c})
				submittedSet[decID] = true
			}
		}
		if err := runner.Flush(ctx); err != nil {
			return nil, err
		}
	}

	now := time.Now().UTC()
	for _, item := range submitted {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		_ = runner.RecordOutcome(ctx, decisions.Outcome{
			DecisionID:     item.decID,
			Hook:           item.rc.Hook,
			BaselineLabel:  item.rc.BaselineLabel,
			BaselineBool:   cloneBoolPtr(item.rc.BaselineBool),
			ActualLabel:    item.rc.ActualLabel,
			ActualBool:     cloneBoolPtr(item.rc.ActualBool),
			OutcomeSuccess: cloneBoolPtr(item.rc.OutcomeSuccess),
			Notes:          item.rc.Notes,
			CreatedAt:      now,
		})
	}

	store := runner.Store()
	if store == nil {
		return nil, nil
	}
	allEvals, err := store.ListJoinedEvaluations(ctx, decisions.ScorecardFilter{})
	if err != nil {
		return nil, err
	}
	evals := make([]decisions.JoinedEvaluation, 0, len(submitted))
	for _, ev := range allEvals {
		if submittedSet[ev.Observation.DecisionID] {
			evals = append(evals, ev)
		}
	}
	return evals, nil
}

func classifyModelABGroup(model string) string {
	low := strings.ToLower(strings.TrimSpace(model))
	switch {
	case strings.Contains(low, "v4xs"):
		return "v4xs"
	case strings.Contains(low, "v5xs"):
		return "v5xs"
	default:
		return ""
	}
}

func extractSwarmReplayCases(sw loadedReplaySwarm, wantHooks map[string]bool) []replayCase {
	tasks := orderedTasksForReplay(sw.snap)
	sortedBoard := sortBoardEntriesCopy(sw.board)
	bbEntries := mergeBlackboardEntries(sw.snap.SeededBlackboard, sw.blackboard)
	overlaps := computeBlackboardTaskOverlaps(tasks, bbEntries)
	escalatedMembers := collectEscalatedMembers(sw.snap, sortedBoard)
	boardDissents := collectBoardDissents(sortedBoard)
	downstream := computeDownstreamCounts(tasks)

	var out []replayCase
	if wantHooks[decisions.HookCostRouter] {
		out = append(out, extractCostRouterCases(sw, tasks, overlaps, escalatedMembers, boardDissents)...)
	}
	if wantHooks[decisions.HookDissentTriage] {
		out = append(out, extractDissentTriageCases(sw, tasks, sortedBoard, boardDissents)...)
	}
	if wantHooks[decisions.HookDAGReflex] {
		out = append(out, extractDAGReflexCases(sw, tasks, sortedBoard, escalatedMembers, boardDissents, downstream)...)
	}
	if wantHooks[decisions.HookPlanLint] {
		out = append(out, extractPlanLintCase(sw, tasks, overlaps, boardDissents))
	}
	if wantHooks[decisions.HookWakeRouter] {
		out = append(out, extractWakeRouterCases(sw, sortedBoard)...)
	}
	return out
}

type namedTaskPair struct {
	name string
	rec  *swarm.TaskRecord
}

func orderedTasksForReplay(snap *swarm.SwarmSnapshot) []namedTaskPair {
	if snap == nil || len(snap.Tasks) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(snap.Tasks))
	out := make([]namedTaskPair, 0, len(snap.Tasks))
	for _, k := range snap.TaskOrder {
		t := snap.Tasks[k]
		if t == nil {
			continue
		}
		name := cmp.Or(t.Name, k)
		if !seen[name] {
			seen[name] = true
			out = append(out, namedTaskPair{name: name, rec: t})
		}
	}
	var extras []string
	for k, t := range snap.Tasks {
		if t != nil {
			name := cmp.Or(t.Name, k)
			if !seen[name] {
				extras = append(extras, k)
			}
		}
	}
	slices.Sort(extras)
	for _, k := range extras {
		t := snap.Tasks[k]
		name := cmp.Or(t.Name, k)
		if !seen[name] {
			seen[name] = true
			out = append(out, namedTaskPair{name: name, rec: t})
		}
	}
	return out
}

func sortBoardEntriesCopy(board []swarm.BoardEntry) []swarm.BoardEntry {
	if len(board) == 0 {
		return nil
	}
	cp := slices.Clone(board)
	slices.SortStableFunc(cp, func(a, b swarm.BoardEntry) int {
		return cmp.Compare(a.Seq, b.Seq)
	})
	return cp
}

func mergeBlackboardEntries(seeded, live []swarm.BlackboardEntry) []swarm.BlackboardEntry {
	if len(seeded) == 0 {
		return live
	}
	if len(live) == 0 {
		return seeded
	}
	out := make([]swarm.BlackboardEntry, 0, len(seeded)+len(live))
	seen := make(map[string]bool, len(seeded)+len(live))
	for _, e := range seeded {
		if e.ID != "" {
			seen[e.ID] = true
		}
		out = append(out, e)
	}
	for _, e := range live {
		if e.ID != "" && seen[e.ID] {
			continue
		}
		out = append(out, e)
	}
	return out
}

func normalizeOverlapPath(raw string) string {
	p := filepath.ToSlash(strings.TrimSpace(raw))
	p = strings.TrimPrefix(p, "./")
	p = strings.TrimSuffix(p, "/**")
	p = strings.TrimSuffix(p, "/*")
	p = strings.TrimSuffix(p, "/")
	return strings.ToLower(p)
}

func pathsOverlap(a, b string) bool {
	na, nb := normalizeOverlapPath(a), normalizeOverlapPath(b)
	if na == "" || nb == "" {
		return false
	}
	if na == nb || strings.HasPrefix(na, nb+"/") || strings.HasPrefix(nb, na+"/") {
		return true
	}
	ba, bb := filepath.Base(na), filepath.Base(nb)
	return ba == bb && strings.Contains(ba, ".")
}

func computeBlackboardTaskOverlaps(tasks []namedTaskPair, bb []swarm.BlackboardEntry) map[string]int {
	overlaps := make(map[string]int, len(tasks))
	for _, nt := range tasks {
		tPaths := make([]string, 0, len(nt.rec.OwnedPaths)+len(nt.rec.ReadPaths))
		tPaths = append(tPaths, nt.rec.OwnedPaths...)
		tPaths = append(tPaths, nt.rec.ReadPaths...)
		if len(tPaths) == 0 {
			continue
		}
		cnt := 0
		for _, entry := range bb {
			matched := false
			for _, bf := range entry.Files {
				for _, tp := range tPaths {
					if pathsOverlap(tp, bf) {
						matched = true
						break
					}
				}
				if matched {
					break
				}
			}
			if matched {
				cnt++
			}
		}
		for _, other := range tasks {
			if other.name == nt.name {
				continue
			}
			for _, op := range nt.rec.OwnedPaths {
				for _, sp := range other.rec.OwnedPaths {
					if pathsOverlap(op, sp) {
						cnt++
						goto nextSibling
					}
				}
			}
		nextSibling:
		}
		if cnt > 0 {
			overlaps[nt.name] = cnt
		}
	}
	return overlaps
}

func collectEscalatedMembers(snap *swarm.SwarmSnapshot, board []swarm.BoardEntry) map[string]bool {
	out := make(map[string]bool)
	if snap != nil {
		for name, mem := range snap.Members {
			if mem == nil {
				continue
			}
			if mem.EscalationRung > 0 || mem.AnnealStep > 0 || mem.HorizontalSwitches > 0 ||
				(mem.InitialModel != "" && mem.ModelLabel != "" && !strings.EqualFold(mem.InitialModel, mem.ModelLabel)) {
				out[cmp.Or(mem.Name, name)] = true
			}
		}
	}
	for _, e := range board {
		if strings.EqualFold(strings.TrimSpace(e.Action), "model_cascaded") {
			for _, m := range e.Mentions {
				if strings.TrimSpace(m) != "" {
					out[strings.TrimSpace(m)] = true
				}
			}
			if strings.TrimSpace(e.Author) != "" {
				out[strings.TrimSpace(e.Author)] = true
			}
		}
	}
	return out
}

func collectBoardDissents(board []swarm.BoardEntry) map[string][]boardDissentEvent {
	out := make(map[string][]boardDissentEvent)
	for _, e := range board {
		act := strings.ToLower(strings.TrimSpace(e.Action))
		if act != "witness_reviewed" && act != "spec_defect_routed" {
			continue
		}
		isDissent := act == "spec_defect_routed" ||
			(e.Meta != nil && strings.EqualFold(strings.TrimSpace(e.Meta["dissent"]), "true")) ||
			strings.Contains(strings.ToUpper(e.Text), "DISSENT")
		if !isDissent {
			continue
		}
		tn := strings.TrimSpace(e.TaskName)
		if tn == "" {
			continue
		}
		sev := ""
		if e.Meta != nil {
			sev = strings.TrimSpace(e.Meta["review_severity"])
		}
		out[tn] = append(out[tn], boardDissentEvent{
			TaskName:   tn,
			Witness:    strings.TrimSpace(e.Author),
			Severity:   sev,
			Assessment: strings.TrimSpace(e.Text),
			Seq:        e.Seq,
		})
	}
	return out
}

func countBoardAction(board []swarm.BoardEntry, action string) int {
	n := 0
	for _, e := range board {
		if strings.EqualFold(strings.TrimSpace(e.Action), action) {
			n++
		}
	}
	return n
}

func boardHasActionForTask(board []swarm.BoardEntry, taskName, action string) bool {
	for _, e := range board {
		if strings.EqualFold(strings.TrimSpace(e.Action), action) && strings.TrimSpace(e.TaskName) == taskName {
			return true
		}
	}
	return false
}

func computeDownstreamCounts(tasks []namedTaskPair) map[string]int {
	byID := make(map[string]string, len(tasks))
	for _, nt := range tasks {
		if tid := strings.TrimSpace(nt.rec.TaskID); tid != "" {
			byID[tid] = nt.name
		}
	}
	counts := make(map[string]int, len(tasks))
	for _, nt := range tasks {
		seen := make(map[string]bool)
		for _, dep := range nt.rec.PendingDeps {
			up := cmp.Or(strings.TrimSpace(dep.TaskName), strings.TrimSpace(dep.Input))
			if up != "" && !seen[up] {
				seen[up] = true
				counts[up]++
			}
		}
		for _, dep := range nt.rec.PinnedDeps {
			up := strings.TrimSpace(byID[strings.TrimSpace(dep.TaskID)])
			if up == "" {
				up = strings.TrimSpace(dep.Input)
			}
			if up != "" && !seen[up] {
				seen[up] = true
				counts[up]++
			}
		}
	}
	return counts
}

func hasTaskDissent(t *swarm.TaskRecord, taskName string, boardDissents map[string][]boardDissentEvent) bool {
	if len(boardDissents[taskName]) > 0 {
		return true
	}
	for _, r := range t.Reviews {
		if r.Dissent {
			return true
		}
	}
	return false
}

func validCostTierOrEmpty(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case swarm.CostTierTrivial:
		return swarm.CostTierTrivial
	case swarm.CostTierStandard:
		return swarm.CostTierStandard
	case swarm.CostTierComplex:
		return swarm.CostTierComplex
	case swarm.CostTierCritical:
		return swarm.CostTierCritical
	default:
		return ""
	}
}

func inferBaselineCostTier(nt namedTaskPair, snap *swarm.SwarmSnapshot) string {
	if tier := validCostTierOrEmpty(nt.rec.CostTier); tier != "" {
		return tier
	}
	if auto := validCostTierOrEmpty(swarm.SuggestAutoTaskCostTier(nt.name, nt.rec.Purpose, nt.rec.ReadOnly)); auto != "" {
		return auto
	}
	if snap != nil && nt.rec.Assignee != "" {
		if mem := snap.Members[nt.rec.Assignee]; mem != nil {
			if tier := validCostTierOrEmpty(mem.CostTier); tier != "" {
				return tier
			}
			rank := swarm.InferModelCostRank(cmp.Or(mem.InitialModel, mem.ModelLabel), mem.ModelEnum, "")
			if tier := validCostTierOrEmpty(swarm.CostTierFromRank(rank)); tier != "" {
				return tier
			}
		}
	}
	return swarm.CostTierStandard
}

func escalateCostTier(tier string) string {
	switch tier {
	case swarm.CostTierTrivial:
		return swarm.CostTierStandard
	case swarm.CostTierStandard:
		return swarm.CostTierComplex
	case swarm.CostTierComplex, swarm.CostTierCritical:
		return swarm.CostTierCritical
	default:
		return swarm.CostTierComplex
	}
}

func extractCostRouterCases(
	sw loadedReplaySwarm,
	tasks []namedTaskPair,
	overlaps map[string]int,
	escalatedMembers map[string]bool,
	boardDissents map[string][]boardDissentEvent,
) []replayCase {
	type scoredTask struct {
		nt       namedTaskPair
		priority int
	}
	var candidates []scoredTask
	for _, nt := range tasks {
		st := strings.ToLower(strings.TrimSpace(nt.rec.Status))
		if st == "" || st == swarm.TaskStatusUnclaimed || st == swarm.TaskStatusWaitingDeps || st == swarm.TaskStatusWaitingGate {
			continue
		}
		prio := 0
		if nt.rec.Generation > 1 {
			prio += 3
		}
		if escalatedMembers[nt.rec.Assignee] {
			prio += 3
		}
		if overlaps[nt.name] > 0 {
			prio += 2
		}
		if validCostTierOrEmpty(nt.rec.CostTier) != "" {
			prio++
		}
		if st == swarm.TaskStatusRejected || st == swarm.TaskStatusIncomplete {
			prio += 2
		}
		candidates = append(candidates, scoredTask{nt: nt, priority: prio})
	}
	slices.SortStableFunc(candidates, func(a, b scoredTask) int {
		return cmp.Compare(b.priority, a.priority)
	})
	if len(candidates) > maxReplayCasesPerHookPerSwarm {
		candidates = candidates[:maxReplayCasesPerHookPerSwarm]
	}

	out := make([]replayCase, 0, len(candidates))
	for _, cand := range candidates {
		nt := cand.nt
		t := nt.rec
		baseline := inferBaselineCostTier(nt, sw.snap)
		escalated := escalatedMembers[t.Assignee]
		reworked := t.Generation > 1 || hasTaskDissent(t, nt.name, boardDissents) || t.ChallengeCount > 0
		failed := t.Status == swarm.TaskStatusRejected || t.Status == swarm.TaskStatusIncomplete
		bbOverlap := overlaps[nt.name]

		actual := baseline
		switch {
		case escalated || reworked || failed:
			actual = escalateCostTier(baseline)
			if bbOverlap > 0 && actual == swarm.CostTierStandard {
				actual = swarm.CostTierComplex
			}
		case t.Status == swarm.TaskStatusAccepted && t.Generation <= 1:
			if bbOverlap > 0 && (baseline == swarm.CostTierTrivial || baseline == swarm.CostTierStandard) {
				actual = swarm.CostTierComplex
			} else if t.ReadOnly && len(t.OwnedPaths) == 0 {
				actual = swarm.CostTierTrivial
			}
		}

		agentName := t.RequiredAgent
		if agentName == "" && t.Assignee != "" {
			if mem := sw.snap.Members[t.Assignee]; mem != nil {
				agentName = cmp.Or(mem.Agent, mem.Role)
			}
		}
		ctxSummary := fmt.Sprintf("deps=%d bb_overlaps=%d gen=%d status=%s",
			len(t.PendingDeps)+len(t.PinnedDeps), bbOverlap, t.Generation, t.Status)
		spec := decisions.BuildCostRouterPrompt(decisions.CostRouterInput{
			TaskName:           nt.name,
			Purpose:            t.Purpose,
			AcceptanceCriteria: t.AcceptanceCriteria,
			Agent:              agentName,
			CurrentTier:        baseline,
			ContextSummary:     ctxSummary,
			OwnedPaths:         t.OwnedPaths,
			ReadOnly:           t.ReadOnly,
		})
		succ := t.Status == swarm.TaskStatusAccepted && !reworked && !escalated
		out = append(out, replayCase{
			Hook:           decisions.HookCostRouter,
			SwarmID:        sw.snap.SwarmID,
			TaskName:       nt.name,
			NodeID:         cmp.Or(t.TaskID, nt.name),
			Spec:           spec,
			BaselineLabel:  baseline,
			ActualLabel:    actual,
			OutcomeSuccess: &succ,
			Notes:          fmt.Sprintf("source=replay; stratum=%s; gen=%d; bb_overlaps=%d; escalated=%t", sw.stratum, t.Generation, bbOverlap, escalated),
		})
	}
	return out
}

func extractDissentTriageCases(
	sw loadedReplaySwarm,
	tasks []namedTaskPair,
	board []swarm.BoardEntry,
	boardDissents map[string][]boardDissentEvent,
) []replayCase {
	taskMap := make(map[string]*swarm.TaskRecord, len(tasks))
	for _, nt := range tasks {
		taskMap[nt.name] = nt.rec
	}

	var out []replayCase
	for _, nt := range tasks {
		t := nt.rec
		seenWitness := make(map[string]bool)
		var events []boardDissentEvent
		for _, r := range t.Reviews {
			if !r.Dissent {
				continue
			}
			w := strings.TrimSpace(r.Witness)
			seenWitness[w+"|"+strings.TrimSpace(r.Assessment)] = true
			events = append(events, boardDissentEvent{
				TaskName:   nt.name,
				Witness:    w,
				Severity:   string(r.ReviewSeverity),
				Assessment: r.Assessment,
			})
		}
		for _, bd := range boardDissents[nt.name] {
			key := bd.Witness + "|" + bd.Assessment
			if seenWitness[key] {
				continue
			}
			events = append(events, bd)
		}
		for _, ev := range events {
			if len(out) >= maxReplayCasesPerHookPerSwarm {
				return out
			}
			baseline := "rework"
			if strings.EqualFold(t.DissentPolicy, "record") {
				baseline = "override_accept"
			} else if t.Status == swarm.TaskStatusSuperseded || boardHasActionForTask(board, nt.name, "spec_defect_routed") {
				baseline = "escalate_witness"
			}

			actual := "rework"
			switch {
			case t.Status == swarm.TaskStatusAccepted && t.Generation <= 1 && !boardHasActionForTask(board, nt.name, "task_rejected"):
				actual = "override_accept"
			case t.Status == swarm.TaskStatusSuperseded || boardHasActionForTask(board, nt.name, "spec_defect_routed") ||
				strings.Contains(strings.ToLower(t.ResolutionDisposition), "renegotiate") || len(t.GateDeps) > 0:
				actual = "escalate_witness"
			case t.Generation > 1 || boardHasActionForTask(board, nt.name, "task_rejected") || t.Status == swarm.TaskStatusAccepted:
				actual = "rework"
			case t.Status == swarm.TaskStatusRejected || t.Status == swarm.TaskStatusIncomplete || t.Status == swarm.TaskStatusCancelled:
				actual = "reject_or_abort"
			}

			spec := decisions.BuildDissentTriagePrompt(decisions.DissentTriageInput{
				SwarmID:        sw.snap.SwarmID,
				TaskName:       nt.name,
				DissentPolicy:  t.DissentPolicy,
				Witness:        ev.Witness,
				Worker:         t.Assignee,
				ReviewSeverity: ev.Severity,
				Assessment:     ev.Assessment,
				ReportSummary:  t.ReportSummary,
				Generation:     max(1, t.Generation),
			})
			succ := t.Status == swarm.TaskStatusAccepted
			out = append(out, replayCase{
				Hook:           decisions.HookDissentTriage,
				SwarmID:        sw.snap.SwarmID,
				TaskName:       nt.name,
				NodeID:         cmp.Or(t.TaskID, nt.name),
				Spec:           spec,
				BaselineLabel:  baseline,
				ActualLabel:    actual,
				OutcomeSuccess: &succ,
				Notes:          fmt.Sprintf("source=replay; stratum=%s; policy=%s; gen=%d", sw.stratum, t.DissentPolicy, t.Generation),
			})
		}
	}
	_ = taskMap
	return out
}

func hasLaterDependentTask(nt namedTaskPair, tasks []namedTaskPair) bool {
	if nt.rec == nil || nt.rec.CreatedAt.IsZero() {
		return false
	}
	for _, other := range tasks {
		if other.name == nt.name || other.rec == nil || other.rec.CreatedAt.IsZero() {
			continue
		}
		if other.rec.CreatedAt.Sub(nt.rec.CreatedAt) < 15*time.Second {
			continue
		}
		for _, dep := range other.rec.PendingDeps {
			if strings.TrimSpace(dep.TaskName) == nt.name {
				return true
			}
		}
		if nt.rec.TaskID != "" {
			for _, dep := range other.rec.PinnedDeps {
				if strings.TrimSpace(dep.TaskID) == nt.rec.TaskID {
					return true
				}
			}
		}
	}
	return false
}

func extractDAGReflexCases(
	sw loadedReplaySwarm,
	tasks []namedTaskPair,
	board []swarm.BoardEntry,
	escalatedMembers map[string]bool,
	boardDissents map[string][]boardDissentEvent,
	downstream map[string]int,
) []replayCase {
	_ = escalatedMembers
	type candidate struct {
		nt      namedTaskPair
		actual  string
		trigger string
		prio    int
	}
	var mutated, steady []candidate
	for _, nt := range tasks {
		t := nt.rec
		if t == nil {
			continue
		}
		st := strings.ToLower(strings.TrimSpace(t.Status))
		if st == "" || st == swarm.TaskStatusUnclaimed || st == swarm.TaskStatusWaitingDeps || st == swarm.TaskStatusWaitingGate {
			continue
		}
		isSplit := boardHasActionForTask(board, nt.name, "task_split") ||
			(st == swarm.TaskStatusSuperseded && len(t.SupersededBy) >= 2)
		isRewire := boardHasActionForTask(board, nt.name, "task_rewired") ||
			boardHasActionForTask(board, nt.name, "task_updated") ||
			boardHasActionForTask(board, nt.name, "spec_defect_routed") ||
			(st == swarm.TaskStatusSuperseded && len(t.SupersededBy) == 1) ||
			strings.Contains(strings.ToLower(t.ResolutionDisposition), "renegotiate")
		isPrune := st == swarm.TaskStatusSkipped || st == swarm.TaskStatusBypassed || st == swarm.TaskStatusCancelled
		isSprout := strings.TrimSpace(t.DelegatedChildSwarmID) != "" || len(t.ChildSwarmIDs) > 0
		isFollowup := !isSplit && !isRewire && !isPrune && !isSprout && hasLaterDependentTask(nt, tasks)

		switch {
		case isSprout:
			mutated = append(mutated, candidate{nt: nt, actual: "sprout_subswarm", trigger: "work_reported", prio: 5})
		case isSplit:
			mutated = append(mutated, candidate{nt: nt, actual: "split_task", trigger: "task_progress", prio: 5})
		case isRewire:
			trig := "task_progress"
			if boardHasActionForTask(board, nt.name, "spec_defect_routed") {
				trig = "spec_defect_reported"
			}
			mutated = append(mutated, candidate{nt: nt, actual: "rewire", trigger: trig, prio: 4})
		case isPrune:
			mutated = append(mutated, candidate{nt: nt, actual: "prune_branch", trigger: "task_progress", prio: 4})
		case isFollowup:
			mutated = append(mutated, candidate{nt: nt, actual: "add_followup", trigger: "work_reported", prio: 3})
		case st == swarm.TaskStatusAccepted || st == swarm.TaskStatusRejected || st == swarm.TaskStatusIncomplete:
			prio := 1
			trig := "work_reported"
			if hasTaskDissent(t, nt.name, boardDissents) || t.Generation > 1 {
				prio = 2
				trig = "witness_dissent"
			}
			steady = append(steady, candidate{nt: nt, actual: "none", trigger: trig, prio: prio})
		}
	}

	slices.SortStableFunc(mutated, func(a, b candidate) int { return cmp.Compare(b.prio, a.prio) })
	slices.SortStableFunc(steady, func(a, b candidate) int { return cmp.Compare(b.prio, a.prio) })

	// Balance real topology edits with unmutated tasks (up to maxReplayCasesPerHookPerSwarm)
	// so replay evaluates both recall on edits and false-positive rate on steady tasks.
	var picked []candidate
	maxMut := max(1, (maxReplayCasesPerHookPerSwarm*2)/3)
	for i := 0; i < len(mutated) && len(picked) < maxMut; i++ {
		picked = append(picked, mutated[i])
	}
	for i := 0; i < len(steady) && len(picked) < maxReplayCasesPerHookPerSwarm; i++ {
		picked = append(picked, steady[i])
	}
	for i := maxMut; i < len(mutated) && len(picked) < maxReplayCasesPerHookPerSwarm; i++ {
		picked = append(picked, mutated[i])
	}

	var siblingNames []string
	for _, nt := range tasks {
		if len(siblingNames) >= 12 {
			break
		}
		siblingNames = append(siblingNames, nt.name)
	}
	siblings := strings.Join(siblingNames, ", ")

	out := make([]replayCase, 0, len(picked))
	for _, c := range picked {
		nt := c.nt
		t := nt.rec
		baseline := "none"
		if boardHasActionForTask(board, nt.name, "spec_defect_routed") {
			baseline = "rewire"
		}

		detail := ""
		if len(boardDissents[nt.name]) > 0 {
			detail = boardDissents[nt.name][0].Assessment
		}
		if detail == "" {
			for _, r := range t.Reviews {
				if r.Dissent && strings.TrimSpace(r.Assessment) != "" {
					detail = r.Assessment
					break
				}
			}
		}
		if detail == "" && len(t.OwnedPaths) > 0 {
			detail = fmt.Sprintf("owned_paths=%s", strings.Join(t.OwnedPaths, ", "))
		}
		if detail == "" {
			detail = fmt.Sprintf("gen=%d deps=%d", max(1, t.Generation), len(t.PendingDeps)+len(t.PinnedDeps))
		}

		modelLabel := ""
		if mem := sw.snap.Members[t.Assignee]; mem != nil {
			modelLabel = cmp.Or(mem.ModelLabel, mem.InitialModel)
		}
		spec := decisions.BuildDAGReflexPrompt(decisions.DAGReflexInput{
			RunID:           sw.snap.SwarmID,
			TriggerEvent:    c.trigger,
			SwarmGoal:       sw.snap.GoalPurpose,
			NodeID:          cmp.Or(t.TaskID, nt.name),
			NodeName:        nt.name,
			Agent:           t.RequiredAgent,
			Model:           modelLabel,
			OnFailure:       t.DissentPolicy,
			TaskSummary:     t.Purpose,
			SiblingSummary:  siblings,
			ErrorMessage:    detail,
			PartialOutput:   t.ReportSummary,
			Attempt:         int(max(1, t.Generation)),
			MaxRetries:      max(1, sw.snap.MaxAutoRework),
			DownstreamCount: downstream[nt.name],
			TotalNodes:      max(sw.topo.InitialNodes, len(tasks)),
			DAGDepth:        sw.topo.DAGDepth,
		})
		st := strings.ToLower(strings.TrimSpace(t.Status))
		succ := sw.snap.Status == swarm.SwarmStatusCompleted &&
			(st == swarm.TaskStatusAccepted || st == swarm.TaskStatusSkipped || st == swarm.TaskStatusBypassed || st == swarm.TaskStatusSuperseded)
		out = append(out, replayCase{
			Hook:           decisions.HookDAGReflex,
			SwarmID:        sw.snap.SwarmID,
			TaskName:       nt.name,
			NodeID:         cmp.Or(t.TaskID, nt.name),
			Spec:           spec,
			BaselineLabel:  baseline,
			ActualLabel:    c.actual,
			OutcomeSuccess: &succ,
			Notes:          fmt.Sprintf("source=replay; stratum=%s; status=%s; gen=%d; downstream=%d", sw.stratum, t.Status, t.Generation, downstream[nt.name]),
		})
	}
	return out
}

func extractPlanLintCase(
	sw loadedReplaySwarm,
	tasks []namedTaskPair,
	overlaps map[string]int,
	boardDissents map[string][]boardDissentEvent,
) replayCase {
	missingCriteria := 0
	unverifiedMutating := 0
	totalReworks := 0
	failedTasks := 0
	overlapTasks := 0
	for _, nt := range tasks {
		t := nt.rec
		if strings.TrimSpace(t.AcceptanceCriteria) == "" {
			missingCriteria++
		}
		if !t.ReadOnly && len(t.RequiredWitnesses) == 0 && len(t.OwnedPaths) > 0 {
			unverifiedMutating++
		}
		if t.Generation > 1 || len(boardDissents[nt.name]) > 0 {
			totalReworks++
		}
		if t.Status == swarm.TaskStatusRejected || t.Status == swarm.TaskStatusIncomplete {
			failedTasks++
		}
		if overlaps[nt.name] > 0 {
			overlapTasks++
		}
	}

	var warnings []string
	if sw.topo.HasCycle {
		warnings = append(warnings, "cycle detected in task dependency graph")
	}
	if missingCriteria > 0 {
		warnings = append(warnings, fmt.Sprintf("%d tasks missing acceptance_criteria", missingCriteria))
	}
	if unverifiedMutating > 0 {
		warnings = append(warnings, fmt.Sprintf("%d mutating tasks without required_witnesses", unverifiedMutating))
	}
	if overlapTasks > 0 {
		warnings = append(warnings, fmt.Sprintf("%d tasks overlap blackboard/sibling owned_paths", overlapTasks))
	}

	summary := fmt.Sprintf("initial_nodes=%d final_nodes=%d dag_depth=%d max_width=%d dag_edges=%d gate_edges=%d",
		sw.topo.InitialNodes, sw.topo.FinalNodes, sw.topo.DAGDepth, sw.topo.MaxWidth, sw.topo.DAGEdges, sw.topo.GateDepEdges)
	spec := decisions.BuildPlanLintPrompt(decisions.PlanLintInput{
		PipelineName:       cmp.Or(sw.snap.Title, sw.snap.SwarmID),
		Description:        strings.TrimSpace(sw.snap.GoalPurpose + "\n" + sw.snap.Constraints),
		CoordinatorEnabled: sw.snap.CoordinatorConvID != "",
		PermissionPolicy:   sw.snap.PermissionPolicy,
		NodeCount:          max(sw.topo.InitialNodes, len(tasks)),
		GateCount:          len(sw.snap.Accords),
		Warnings:           strings.Join(warnings, "; "),
		Summary:            summary,
	})

	baseSound := !sw.topo.HasCycle && len(tasks) > 0 && missingCriteria == 0
	actualSound := sw.snap.Status == swarm.SwarmStatusCompleted &&
		!sw.topo.HasCycle &&
		sw.topo.NodesAddedMidFlight == 0 &&
		sw.topo.TotalSurgeryActions == 0 &&
		sw.topo.NodesRemovedMidFlight == 0 &&
		totalReworks == 0 &&
		failedTasks == 0

	return replayCase{
		Hook:           decisions.HookPlanLint,
		SwarmID:        sw.snap.SwarmID,
		NodeID:         sw.snap.SwarmID,
		Spec:           spec,
		BaselineLabel:  strconv.FormatBool(baseSound),
		BaselineBool:   cloneBoolPtr(&baseSound),
		ActualLabel:    strconv.FormatBool(actualSound),
		ActualBool:     cloneBoolPtr(&actualSound),
		OutcomeSuccess: cloneBoolPtr(&actualSound),
		Notes: fmt.Sprintf("source=replay; stratum=%s; surgery=%d; added=%d; removed=%d; reworks=%d",
			sw.stratum, sw.topo.TotalSurgeryActions, sw.topo.NodesAddedMidFlight, sw.topo.NodesRemovedMidFlight, totalReworks),
	}
}

func isUrgentBoardEntry(e swarm.BoardEntry) bool {
	act := strings.ToLower(strings.TrimSpace(e.Action))
	if act == "task_rejected" || act == "spec_defect_routed" || act == "member_stalled" || act == "swarm_paused" {
		return true
	}
	if act == "witness_reviewed" {
		if e.Meta != nil && strings.EqualFold(strings.TrimSpace(e.Meta["dissent"]), "true") {
			return true
		}
		if strings.Contains(strings.ToUpper(e.Text), "DISSENT") {
			return true
		}
	}
	return false
}

func extractWakeRouterCases(sw loadedReplaySwarm, board []swarm.BoardEntry) []replayCase {
	if len(board) == 0 {
		return nil
	}
	type scoredEntry struct {
		idx      int
		priority int
		siblings int
	}
	var candidates []scoredEntry
	for i, e := range board {
		act := strings.ToLower(strings.TrimSpace(e.Action))
		kind := strings.ToLower(strings.TrimSpace(e.Kind))
		if act == "" && kind == "" {
			continue
		}
		siblings := countSiblingBoardBurst(board, i)
		prio := 1
		switch {
		case isUrgentBoardEntry(e):
			prio = 5
		case act == "work_reported" && siblings >= 2:
			prio = 4
		case act == "work_reported" || act == "task_claimed" || act == "task_finalized":
			prio = 3
		case kind == swarm.BoardKindChat && e.Intent == swarm.BoardIntentFYI && len(e.Mentions) == 0:
			prio = 2
		case kind == swarm.BoardKindSystem:
			prio = 0
		}
		if prio == 0 {
			continue
		}
		candidates = append(candidates, scoredEntry{idx: i, priority: prio, siblings: siblings})
	}
	slices.SortStableFunc(candidates, func(a, b scoredEntry) int {
		if c := cmp.Compare(b.priority, a.priority); c != 0 {
			return c
		}
		return cmp.Compare(a.idx, b.idx)
	})
	if len(candidates) > maxReplayCasesPerHookPerSwarm {
		candidates = candidates[:maxReplayCasesPerHookPerSwarm]
	}

	out := make([]replayCase, 0, len(candidates))
	for _, cand := range candidates {
		i := cand.idx
		e := board[i]
		siblings := cand.siblings
		hasCommitment := e.Kind == swarm.BoardKindCommitment || e.TaskName != "" || e.AccordGateID != ""

		baseline := "normal"
		switch {
		case e.Kind == swarm.BoardKindChat && e.Intent == swarm.BoardIntentFYI && len(e.Mentions) == 0:
			baseline = "defer_silent"
		case siblings >= 2 && strings.EqualFold(e.Action, "work_reported"):
			baseline = "fan_in"
		case isUrgentBoardEntry(e):
			baseline = "urgent"
		}

		actual := "normal"
		hasImmediateIntervention := false
		for j := i + 1; j < len(board) && j <= i+3; j++ {
			nextAct := strings.ToLower(strings.TrimSpace(board[j].Action))
			if nextAct == "task_rejected" || nextAct == "task_split" || nextAct == "task_skipped" ||
				nextAct == "swarm_paused" || nextAct == "model_cascaded" || nextAct == "spec_defect_routed" {
				hasImmediateIntervention = true
				break
			}
		}
		switch {
		case isUrgentBoardEntry(e) || hasImmediateIntervention:
			actual = "urgent"
		case siblings >= 2 && (strings.EqualFold(e.Action, "work_reported") || strings.EqualFold(e.Action, "witness_reviewed")):
			actual = "fan_in"
		case e.Kind == swarm.BoardKindChat && e.Intent == swarm.BoardIntentFYI && len(e.Mentions) == 0:
			actual = "defer_silent"
		}

		targetMember := swarm.RoleCoordinator
		if len(e.Mentions) > 0 && strings.TrimSpace(e.Mentions[0]) != "" {
			targetMember = strings.TrimSpace(e.Mentions[0])
		} else if strings.EqualFold(e.Action, "task_claimed") || strings.EqualFold(e.Action, "task_finalized") {
			targetMember = cmp.Or(strings.TrimSpace(e.Author), swarm.RoleCoordinator)
		}

		spec := decisions.BuildWakeRouterPrompt(decisions.WakeRouterInput{
			SwarmID:       sw.snap.SwarmID,
			MemberName:    targetMember,
			Reason:        cmp.Or(e.Action, e.Kind),
			ActionPrompt:  e.Text,
			Context:       fmt.Sprintf("intent=%s task=%s status=%s", e.Intent, e.TaskName, sw.snap.Status),
			PendingSeq:    e.Seq,
			SiblingCount:  siblings,
			HasCommitment: hasCommitment,
		})
		succ := sw.snap.Status == swarm.SwarmStatusCompleted
		out = append(out, replayCase{
			Hook:           decisions.HookWakeRouter,
			SwarmID:        sw.snap.SwarmID,
			TaskName:       e.TaskName,
			NodeID:         fmt.Sprintf("seq-%d", e.Seq),
			Spec:           spec,
			BaselineLabel:  baseline,
			ActualLabel:    actual,
			OutcomeSuccess: &succ,
			Notes:          fmt.Sprintf("source=replay; stratum=%s; seq=%d; siblings=%d", sw.stratum, e.Seq, siblings),
		})
	}
	return out
}

func countSiblingBoardBurst(board []swarm.BoardEntry, idx int) int {
	cur := board[idx]
	count := 0
	for j := max(0, idx-4); j <= min(len(board)-1, idx+4); j++ {
		if j == idx {
			continue
		}
		other := board[j]
		if !strings.EqualFold(strings.TrimSpace(other.Action), strings.TrimSpace(cur.Action)) {
			continue
		}
		if !cur.Timestamp.IsZero() && !other.Timestamp.IsZero() {
			diff := cur.Timestamp.Sub(other.Timestamp)
			if diff < 0 {
				diff = -diff
			}
			if diff > 10*time.Second {
				continue
			}
		}
		count++
	}
	return count
}

func cloneBoolPtr(b *bool) *bool {
	if b == nil {
		return nil
	}
	v := *b
	return &v
}
