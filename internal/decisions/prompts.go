package decisions

import (
	"fmt"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/decisions/internal/promptsf5"
)

type promptField struct {
	Key   string
	Value string
	Limit int
}

func buildCompactInput(hook string, maxTotal int, fields []promptField) (string, string) {
	if maxTotal <= 0 {
		maxTotal = DefaultCompactInputBytes
	}
	var b strings.Builder
	fmt.Fprintf(&b, "hook: %s\n", hook)
	for _, f := range fields {
		v := strings.TrimSpace(f.Value)
		if v == "" {
			continue
		}
		lim := f.Limit
		if lim <= 0 {
			lim = 512
		}
		redacted := RedactAndCompact(v, lim)
		if redacted == "" {
			continue
		}
		fmt.Fprintf(&b, "%s: %s\n", f.Key, redacted)
	}
	compact := RedactAndCompact(b.String(), maxTotal)
	return compact, digestText(hook, compact)
}

func materializePromptTemplate(tpl promptsf5.PromptTemplate, rawTexts []string) PromptSpec {
	fields := make([]promptField, 0, len(tpl.Fields))
	for _, slot := range tpl.Fields {
		val := slot.ComputedValue
		if slot.SourceIdx >= 0 && int(slot.SourceIdx) < len(rawTexts) {
			raw := rawTexts[slot.SourceIdx]
			if slot.Prefix != "" {
				val = slot.Prefix + strings.TrimSpace(raw)
			} else {
				val = raw
			}
		}
		fields = append(fields, promptField{Key: slot.Key, Value: val, Limit: int(slot.Limit)})
	}
	compact, digest := buildCompactInput(tpl.Hook, int(tpl.MaxInputBytes), fields)

	questions := make(map[string]Question, len(tpl.Questions))
	order := make([]string, 0, len(tpl.Questions))
	for _, qd := range tpl.Questions {
		order = append(order, qd.Qid)
		q := Question{Instructions: []Content{NewTextContent(qd.Instruction)}}
		switch qd.Kind {
		case "noul":
			q.Noul = &NoulQuestion{
				Criteria: &NoulCriteria{
					TrueDescription:  qd.TrueDesc,
					FalseDescription: qd.FalseDesc,
				},
			}
		case "choice":
			crit := make(map[string]string, len(qd.ChoiceCriteria))
			cOrder := make([]string, 0, len(qd.ChoiceCriteria))
			for _, c := range qd.ChoiceCriteria {
				crit[c.Id] = c.Description
				cOrder = append(cOrder, c.Id)
			}
			q.Choice = &ChoiceQuestion{
				Criteria:           crit,
				OrderedIDs:         cOrder,
				IncludeNoneOfAbove: qd.IncludeNone,
			}
		case "score":
			levels := make([]string, len(qd.ScoreLevels))
			for i, lv := range qd.ScoreLevels {
				levels[i] = lv.Text
			}
			q.Score = &ScoreQuestion{Criteria: levels}
		}
		questions[qd.Qid] = q
	}
	return PromptSpec{
		Hook:              tpl.Hook,
		PrimaryQuestionID: tpl.PrimaryQid,
		InputDigest:       digest,
		Request: CreateDecisionRequest{
			Model:         DefaultModel,
			Input:         []Content{NewTextContent(compact)},
			Questions:     questions,
			QuestionOrder: order,
		},
	}
}

func mustPromptTemplate(tpl promptsf5.PromptTemplate, err error, rawTexts []string) PromptSpec {
	if err != nil {
		panic(fmt.Sprintf("decisions: promptsf5 template invariant violation: %v", err))
	}
	return materializePromptTemplate(tpl, rawTexts)
}

// DAGReflexInput summarizes a live swarm/DAG task event for organic graph-edit scoring.
// Existing failure fields remain supported alongside optional topology-context fields.
type DAGReflexInput struct {
	RunID                string
	NodeID               string
	NodeName             string
	Agent                string
	Model                string
	OnFailure            string
	ErrorMessage         string
	PartialOutput        string
	SwarmGoal            string
	TriggerEvent         string
	TaskSummary          string
	SiblingSummary       string
	BudgetRemainingPct   float64
	Attempt              int
	MaxRetries           int
	DownstreamCount      int
	ActiveNodes          int
	TotalNodes           int
	DAGDepth             int
	KahnDepth            int
	GraphDifficultyPrior int
	AvailableCompute     int
	TargetParallelism    int
	MaxInputBytes        int
}

// BuildDAGReflexPrompt builds the contrastive dag_reflex decision request for
// mid-flight organic DAG topology edits.
func BuildDAGReflexPrompt(in DAGReflexInput) PromptSpec {
	tpl, err := promptsf5.TryBuildDagReflexTemplate(promptsf5.DAGReflexMeta{
		BudgetRemainingPct:   in.BudgetRemainingPct,
		Attempt:              int64(in.Attempt),
		MaxRetries:           int64(in.MaxRetries),
		DownstreamCount:      int64(in.DownstreamCount),
		ActiveNodes:          int64(in.ActiveNodes),
		TotalNodes:           int64(in.TotalNodes),
		DagDepth:             int64(in.DAGDepth),
		KahnDepth:            int64(in.KahnDepth),
		GraphDifficultyPrior: int64(in.GraphDifficultyPrior),
		AvailableCompute:     int64(in.AvailableCompute),
		TargetParallelism:    int64(in.TargetParallelism),
		MaxInputBytes:        int64(in.MaxInputBytes),
	})
	return mustPromptTemplate(tpl, err, []string{
		in.RunID, in.TriggerEvent, in.SwarmGoal, in.NodeID, in.NodeName,
		in.Agent, in.Model, in.OnFailure, in.SiblingSummary, in.TaskSummary,
		in.ErrorMessage, in.PartialOutput,
	})
}

// PlanLintInput summarizes a DAG or swarm execution plan before launch.
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type PlanLintInput struct {
	PipelineName       string
	Description        string
	PermissionPolicy   string
	Warnings           string
	Summary            string
	WidthTopology      string
	SplitAdvisories    string
	NodeCount          int
	GateCount          int
	AvailableCompute   int
	TargetParallelism  int
	MaxInputBytes      int
	CoordinatorEnabled bool
}

// BuildPlanLintPrompt builds the contrastive plan_lint decision request.
// Omitted optional metadata (e.g. timeouts, retry/budget caps, failure policies,
// optional Accord gates with gate_count=0, per-task acceptance text, or default
// permission/witness config) relies on runtime defaults and is explicitly NOT a defect.
func BuildPlanLintPrompt(in PlanLintInput) PromptSpec {
	perm := strings.TrimSpace(in.PermissionPolicy)
	warns := strings.TrimSpace(in.Warnings)
	tpl, err := promptsf5.TryBuildPlanLintTemplate(promptsf5.PlanLintMeta{
		NodeCount:           int64(in.NodeCount),
		GateCount:           int64(in.GateCount),
		AvailableCompute:    int64(in.AvailableCompute),
		TargetParallelism:   int64(in.TargetParallelism),
		MaxInputBytes:       int64(in.MaxInputBytes),
		CoordinatorEnabled:  in.CoordinatorEnabled,
		HasPermissionPolicy: perm != "",
		HasWarnings:         warns != "",
	})
	return mustPromptTemplate(tpl, err, []string{
		in.PipelineName, in.Description, perm, warns, in.WidthTopology, in.SplitAdvisories, in.Summary,
	})
}

// CostRouterInput summarizes a task or node for model cost-tier classification.
type CostRouterInput struct {
	TaskName           string
	Purpose            string
	AcceptanceCriteria string
	Agent              string
	CurrentTier        string
	ContextSummary     string
	OwnedPaths         []string
	CapabilityTags     []string
	BudgetRemainingPct float64
	QuotaRemainingPct  float64
	DependsOnCount     int
	QuotaRecent429s    int
	MaxInputBytes      int
	ReadOnly           bool
	HasDirGlob         bool
	BudgetConfigured   bool
	QuotaConfigured    bool
	QuotaCongested     bool
}

// BuildCostRouterPrompt builds the contrastive cost_router decision request.
func BuildCostRouterPrompt(in CostRouterInput) PromptSpec {
	tpl, err := promptsf5.TryBuildCostRouterTemplate(promptsf5.CostRouterMeta{
		ReadOnly:      in.ReadOnly,
		MaxInputBytes: int64(in.MaxInputBytes),
	})
	return mustPromptTemplate(tpl, err, []string{
		in.TaskName, in.Agent, in.CurrentTier, strings.Join(in.OwnedPaths, ", "),
		in.Purpose, in.AcceptanceCriteria, in.ContextSummary,
	})
}

// DissentTriageInput summarizes a witness dissent event for triage.
type DissentTriageInput struct {
	SwarmID             string
	TaskName            string
	DissentPolicy       string
	Witness             string
	Worker              string
	ReviewSeverity      string
	Assessment          string
	ChallengeAssessment string
	ReportSummary       string
	Generation          uint64
	MaxInputBytes       int
}

// BuildDissentTriagePrompt builds the contrastive dissent_triage decision request.
func BuildDissentTriagePrompt(in DissentTriageInput) PromptSpec {
	tpl, err := promptsf5.TryBuildDissentTriageTemplate(promptsf5.DissentTriageMeta{
		Generation:    in.Generation,
		MaxInputBytes: int64(in.MaxInputBytes),
	})
	return mustPromptTemplate(tpl, err, []string{
		in.SwarmID, in.TaskName, in.DissentPolicy, in.Witness, in.Worker,
		in.ReviewSeverity, in.ReportSummary, in.Assessment, in.ChallengeAssessment,
	})
}

// BranchPruneInput summarizes a child swarm / speculative branch for prune evaluation.
type BranchPruneInput struct {
	ParentSwarmID      string
	ChildSwarmID       string
	Hypothesis         string
	LatestSummary      string
	Depth              int
	ElapsedSeconds     int64
	TokensSpent        int64
	TasksDone          int
	TasksTotal         int
	SiblingWinnerFound bool
	MaxInputBytes      int
}

// BuildBranchPrunePrompt builds the contrastive branch_prune decision request.
func BuildBranchPrunePrompt(in BranchPruneInput) PromptSpec {
	tpl, err := promptsf5.TryBuildBranchPruneTemplate(promptsf5.BranchPruneMeta{
		Depth:              int64(in.Depth),
		ElapsedSeconds:     in.ElapsedSeconds,
		TokensSpent:        in.TokensSpent,
		TasksDone:          int64(in.TasksDone),
		TasksTotal:         int64(in.TasksTotal),
		SiblingWinnerFound: in.SiblingWinnerFound,
		MaxInputBytes:      int64(in.MaxInputBytes),
	})
	return mustPromptTemplate(tpl, err, []string{
		in.ParentSwarmID, in.ChildSwarmID, in.Hypothesis, in.LatestSummary,
	})
}
