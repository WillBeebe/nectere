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

// DefaultReplayHooks lists the 4 decision surfaces evaluated during historical swarm replay.
var DefaultReplayHooks = []string{
	decisions.HookCostRouter,
	decisions.HookDissentTriage,
	decisions.HookDAGReflex,
	decisions.HookPlanLint,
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
// stress-test strata, evaluates cost_router, dissent_triage, dag_reflex, and plan_lint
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

func cloneBoolPtr(b *bool) *bool {
	if b == nil {
		return nil
	}
	v := *b
	return &v
}
