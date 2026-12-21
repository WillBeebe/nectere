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
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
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
	decisions.HookBranchPrune,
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
	TaskName     string
	Witness      string
	Severity     string
	Assessment   string
	Seq          uint64
	FromReviews  bool
	IsSpecDefect bool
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
// stress-test strata, evaluates cost_router, dissent_triage, dag_reflex, plan_lint, and branch_prune
// against historical ground truth, persists source='replay' observations and outcomes in
// jev_shadow.db (unless DryRun is true), backfills missing outcome labels for prior replay
// observations whose swarm/task has ground truth, and returns the Scorecard report.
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
		casesForSwarm := extractSwarmReplayCases(sw, wantHooks)
		if wantHooks[decisions.HookBranchPrune] {
			casesForSwarm = append(casesForSwarm, extractBranchPruneReplayCases(sw)...)
		}
		perSwarmCases[i] = casesForSwarm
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
		if err := backfillReplayOutcomes(ctx, runner.Store(), loaded); err != nil {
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

func cloneBoolPtr(b *bool) *bool {
	if b == nil {
		return nil
	}
	v := *b
	return &v
}

func extractBranchPruneReplayCases(sw loadedReplaySwarm) []replayCase {
	if sw.snap == nil {
		return nil
	}
	tasks := orderedTasksForReplay(sw.snap)
	tasksTotal := len(tasks)
	tasksDone := 0
	specWinners := make(map[string]bool)
	for _, nt := range tasks {
		t := nt.rec
		if t == nil {
			continue
		}
		if t.SpeculativeGroup != "" && t.SpeculativeWinner {
			specWinners[t.SpeculativeGroup] = true
		}
		switch strings.ToLower(strings.TrimSpace(t.Status)) {
		case swarm.TaskStatusAccepted, swarm.TaskStatusSkipped, swarm.TaskStatusBypassed,
			swarm.TaskStatusSuperseded, swarm.TaskStatusRejected, swarm.TaskStatusIncomplete, swarm.TaskStatusCancelled:
			tasksDone++
		}
	}

	sortedBoard := sortBoardEntriesCopy(sw.board)
	childPruned := make(map[string]string)
	for _, e := range sortedBoard {
		act := strings.ToLower(strings.TrimSpace(e.Action))
		if act != "swarm_pruned" && act != "child_swarm_pruned" {
			continue
		}
		cid := sw.snap.SwarmID
		if act == "child_swarm_pruned" && e.Meta != nil && strings.TrimSpace(e.Meta["child_swarm_id"]) != "" {
			cid = strings.TrimSpace(e.Meta["child_swarm_id"])
		}
		childPruned[cid] = classifyReplayPruneDisposition(e.Meta, e.Text)
	}

	var elapsedSec int64
	if !sw.snap.CreatedAt.IsZero() && !sw.snap.UpdatedAt.IsZero() {
		elapsedSec = max(int64(0), int64(sw.snap.UpdatedAt.Sub(sw.snap.CreatedAt).Seconds()))
	}

	var out []replayCase
	isChildSwarm := sw.snap.Lineage != nil && sw.snap.Lineage.Depth > 0 && strings.TrimSpace(sw.snap.Lineage.ParentSwarmID) != ""
	if isChildSwarm {
		actual := childPruned[sw.snap.SwarmID]
		if actual == "" {
			actual = normalizeReplayPruneDisposition(sw.snap.PruneDisposition)
		}
		if actual == "" {
			switch strings.ToLower(strings.TrimSpace(sw.snap.Status)) {
			case swarm.SwarmStatusCompleted:
				actual = "keep"
			case swarm.SwarmStatusCancelled, swarm.SwarmStatusPruned:
				if sw.snap.PrunedAt != nil || strings.TrimSpace(sw.snap.PruneReason) != "" {
					actual = classifyReplayPruneDisposition(map[string]string{"reason": sw.snap.PruneReason}, "")
				} else {
					actual = "prune_stalled"
				}
			default:
				if sw.snap.PrunedAt != nil || strings.TrimSpace(sw.snap.PruneReason) != "" {
					actual = classifyReplayPruneDisposition(map[string]string{"reason": sw.snap.PruneReason}, "")
				}
			}
		}
		if actual != "" {
			succ := actual == "keep" || actual == "prune_lost" || actual == "escalate"
			hyp := cmp.Or(strings.TrimSpace(sw.snap.GoalPurpose), sw.snap.Title, sw.snap.SwarmID)
			summary := fmt.Sprintf("swarm=%s status=%s tasks=%d/%d prune_reason=%s",
				sw.snap.SwarmID, sw.snap.Status, tasksDone, tasksTotal, strings.TrimSpace(sw.snap.PruneReason))
			spec := decisions.BuildBranchPrunePrompt(decisions.BranchPruneInput{
				ParentSwarmID:  sw.snap.Lineage.ParentSwarmID,
				ChildSwarmID:   sw.snap.SwarmID,
				Hypothesis:     hyp,
				LatestSummary:  summary,
				Depth:          sw.snap.Lineage.Depth,
				ElapsedSeconds: elapsedSec,
				TasksDone:      tasksDone,
				TasksTotal:     tasksTotal,
			})
			out = append(out, replayCase{
				Hook:           decisions.HookBranchPrune,
				SwarmID:        sw.snap.SwarmID,
				TaskName:       sw.snap.Lineage.ParentTaskName,
				NodeID:         sw.snap.SwarmID,
				Spec:           spec,
				BaselineLabel:  "keep",
				ActualLabel:    actual,
				OutcomeSuccess: &succ,
				Notes:          fmt.Sprintf("source=replay; stratum=%s; kind=child_swarm; status=%s", sw.stratum, sw.snap.Status),
			})
		}
	}

	parentID := sw.snap.SwarmID
	depth := 0
	if sw.snap.Lineage != nil {
		if strings.TrimSpace(sw.snap.Lineage.ParentSwarmID) != "" {
			parentID = sw.snap.Lineage.ParentSwarmID
		}
		depth = sw.snap.Lineage.Depth
	}
	for _, nt := range tasks {
		if len(out) >= maxReplayCasesPerHookPerSwarm {
			break
		}
		t := nt.rec
		if t == nil {
			continue
		}
		hasSignal := strings.TrimSpace(t.SpeculativeGroup) != "" ||
			t.StreamingChunks > 0 ||
			strings.TrimSpace(t.DelegatedChildSwarmID) != "" ||
			len(t.ChildSwarmIDs) > 0
		if !hasSignal {
			continue
		}

		childID := strings.TrimSpace(t.DelegatedChildSwarmID)
		if childID == "" && len(t.ChildSwarmIDs) > 0 {
			childID = strings.TrimSpace(t.ChildSwarmIDs[0])
		}
		if childID == "" {
			childID = nt.name
		}

		var actual string
		var succ bool
		disp := childPruned[childID]
		if disp == "" && isChildSwarm {
			disp = childPruned[sw.snap.SwarmID]
		}
		if disp != "" {
			actual = disp
			succ = disp == "keep" || disp == "escalate" || disp == "prune_lost"
		} else {
			switch strings.ToLower(strings.TrimSpace(t.Status)) {
			case swarm.TaskStatusAccepted:
				actual = "keep"
				succ = true
			case swarm.TaskStatusSuperseded, swarm.TaskStatusBypassed:
				actual = "prune_lost"
				succ = true
			case swarm.TaskStatusSkipped:
				actual = "escalate"
				succ = true
			case swarm.TaskStatusRejected, swarm.TaskStatusIncomplete, swarm.TaskStatusCancelled:
				actual = "prune_stalled"
				succ = false
			}
		}
		if actual == "" {
			continue
		}

		siblingWinner := t.SpeculativeGroup != "" && specWinners[t.SpeculativeGroup] && !t.SpeculativeWinner
		baseline := "keep"
		switch {
		case t.SpeculativeWinner:
			baseline = "keep"
		case siblingWinner:
			baseline = "prune_lost"
		case t.ReportOutcome == nex.WorkFailedSafely || t.ReportOutcome == nex.WorkSpecDefect:
			baseline = "prune_stalled"
		}

		hyp := cmp.Or(strings.TrimSpace(t.Purpose), strings.TrimSpace(sw.snap.GoalPurpose), nt.name)
		summary := fmt.Sprintf("task=%s gen=%d outcome=%s stream_chunks=%d spec_group=%s spec_attempt=%s: %s",
			nt.name, t.Generation, t.ReportOutcome, t.StreamingChunks, t.SpeculativeGroup, t.SpeculativeAttemptID, t.ReportSummary)
		spec := decisions.BuildBranchPrunePrompt(decisions.BranchPruneInput{
			ParentSwarmID:      parentID,
			ChildSwarmID:       childID,
			Hypothesis:         hyp,
			LatestSummary:      summary,
			Depth:              depth,
			ElapsedSeconds:     elapsedSec,
			TasksDone:          tasksDone,
			TasksTotal:         tasksTotal,
			SiblingWinnerFound: siblingWinner,
		})
		out = append(out, replayCase{
			Hook:           decisions.HookBranchPrune,
			SwarmID:        sw.snap.SwarmID,
			TaskName:       nt.name,
			NodeID:         childID,
			Spec:           spec,
			BaselineLabel:  baseline,
			ActualLabel:    actual,
			OutcomeSuccess: &succ,
			Notes:          fmt.Sprintf("source=replay; stratum=%s; status=%s; gen=%d", sw.stratum, t.Status, t.Generation),
		})
	}
	return out
}

func normalizeReplayPruneDisposition(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "keep", "prune_lost", "prune_stalled", "escalate":
		return strings.ToLower(strings.TrimSpace(raw))
	case "keep_partial", "partial":
		return "escalate"
	case swarm.PruneDispositionTournamentEliminated:
		return "prune_lost"
	default:
		return ""
	}
}

func classifyReplayPruneDisposition(meta map[string]string, text string) string {
	var parts []string
	if meta != nil {
		if strings.EqualFold(strings.TrimSpace(meta["keep_partial"]), "true") {
			return "escalate"
		}
		if d := normalizeReplayPruneDisposition(meta["disposition"]); d != "" {
			return d
		}
		if d := strings.ToLower(strings.TrimSpace(meta["disposition"])); d != "" {
			parts = append(parts, d)
		}
		if r := strings.ToLower(strings.TrimSpace(meta["reason"])); r != "" {
			parts = append(parts, r)
		}
	}
	if lowText := strings.ToLower(strings.TrimSpace(text)); lowText != "" {
		// Live swarm_pruned text embeds "keep_partial=false"; strip it so it does not trip "keep_partial"/"partial".
		lowText = strings.ReplaceAll(lowText, "keep_partial=false", "")
		if strings.TrimSpace(lowText) != "" {
			parts = append(parts, lowText)
		}
	}
	joined := strings.Join(parts, " ")
	switch {
	case containsAnyFold(joined, "keep_partial", "escalate", "partial"):
		return "escalate"
	case containsAnyFold(joined, "lost", "loser", "winner", "supersed", "competing", "parent_swarm_completed", swarm.PruneDispositionTournamentEliminated):
		return "prune_lost"
	default:
		return "prune_stalled"
	}
}

func backfillReplayOutcomes(ctx context.Context, store *decisions.Store, loaded []loadedReplaySwarm) error {
	if store == nil || len(loaded) == 0 {
		return nil
	}
	evals, err := store.ListJoinedEvaluations(ctx, decisions.ScorecardFilter{})
	if err != nil {
		return err
	}

	var missing []decisions.JoinedEvaluation
	neededSwarms := make(map[string]bool)
	for _, ev := range evals {
		if !isReplayEvaluation(ev) {
			continue
		}
		hasActual := ev.Outcome != nil && (strings.TrimSpace(ev.Outcome.ActualLabel) != "" || ev.Outcome.ActualBool != nil)
		if hasActual {
			continue
		}
		swID := strings.TrimSpace(ev.Observation.SwarmID)
		if swID == "" {
			continue
		}
		missing = append(missing, ev)
		neededSwarms[swID] = true
	}
	if len(missing) == 0 {
		return nil
	}

	allWant := make(map[string]bool, len(DefaultReplayHooks))
	for _, h := range DefaultReplayHooks {
		allWant[h] = true
	}

	byExact := make(map[string]replayCase)
	byTask := make(map[string]replayCase)
	byNode := make(map[string]replayCase)
	bySwarm := make(map[string]replayCase)

	for _, sw := range loaded {
		if sw.snap == nil || !neededSwarms[sw.snap.SwarmID] {
			continue
		}
		cases := extractSwarmReplayCases(sw, allWant)
		cases = append(cases, extractBranchPruneReplayCases(sw)...)
		for _, rc := range cases {
			if strings.TrimSpace(rc.ActualLabel) == "" && rc.ActualBool == nil {
				continue
			}
			h := strings.TrimSpace(rc.Hook)
			swID := strings.TrimSpace(rc.SwarmID)
			tn := strings.TrimSpace(rc.TaskName)
			nid := strings.TrimSpace(rc.NodeID)

			exactKey := h + "|" + swID + "|" + tn + "|" + nid
			if _, ok := byExact[exactKey]; !ok {
				byExact[exactKey] = rc
			}
			if tn != "" {
				taskKey := h + "|" + swID + "|" + tn
				if _, ok := byTask[taskKey]; !ok {
					byTask[taskKey] = rc
				}
			}
			if nid != "" {
				nodeKey := h + "|" + swID + "|" + nid
				if _, ok := byNode[nodeKey]; !ok {
					byNode[nodeKey] = rc
				}
			}
			if h == decisions.HookPlanLint || (h == decisions.HookBranchPrune && tn == "" && nid == swID) {
				swarmKey := h + "|" + swID
				if _, ok := bySwarm[swarmKey]; !ok {
					bySwarm[swarmKey] = rc
				}
			}
		}
	}

	for _, ev := range missing {
		if err := ctx.Err(); err != nil {
			return err
		}
		obs := ev.Observation
		h := strings.TrimSpace(obs.Hook)
		swID := strings.TrimSpace(obs.SwarmID)
		tn := strings.TrimSpace(obs.TaskName)
		nid := strings.TrimSpace(obs.NodeID)

		var (
			rc    replayCase
			found bool
		)
		if rc, found = byExact[h+"|"+swID+"|"+tn+"|"+nid]; !found && tn != "" {
			rc, found = byTask[h+"|"+swID+"|"+tn]
		}
		if !found && nid != "" {
			if cand, ok := byNode[h+"|"+swID+"|"+nid]; ok &&
				(tn == "" || strings.TrimSpace(cand.TaskName) == "" || tn == strings.TrimSpace(cand.TaskName)) {
				rc, found = cand, true
			}
		}
		if !found && (h == decisions.HookPlanLint || (tn == "" && (nid == "" || nid == swID))) {
			rc, found = bySwarm[h+"|"+swID]
		}
		if !found {
			continue
		}

		baseLbl := rc.BaselineLabel
		baseBool := cloneBoolPtr(rc.BaselineBool)
		notes := rc.Notes
		if ev.Outcome != nil {
			if strings.TrimSpace(ev.Outcome.BaselineLabel) != "" {
				baseLbl = ""
			}
			if ev.Outcome.BaselineBool != nil {
				baseBool = nil
			}
			if strings.Contains(strings.ToLower(ev.Outcome.Notes), "source=replay") {
				notes = ev.Outcome.Notes
			}
		}
		createdAt := obs.CreatedAt
		if createdAt.IsZero() {
			createdAt = time.Now().UTC()
		}
		if err := store.RecordOutcome(ctx, decisions.Outcome{
			DecisionID:     obs.DecisionID,
			Hook:           obs.Hook,
			BaselineLabel:  baseLbl,
			BaselineBool:   baseBool,
			ActualLabel:    rc.ActualLabel,
			ActualBool:     cloneBoolPtr(rc.ActualBool),
			OutcomeSuccess: cloneBoolPtr(rc.OutcomeSuccess),
			Notes:          notes,
			CreatedAt:      createdAt,
		}); err != nil {
			return err
		}
	}
	return nil
}
