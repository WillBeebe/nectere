package swarm

import (
	"context"
	"fmt"
	"log"
	"maps"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/v2/cogitamus/forgetting"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nexum/v3/nex"
)

const maxCriticAdvisoryCacheEntries = 512

type criticAdvisoryEntry struct {
	swarmID  string
	taskName string
	gen      uint64
	result   critic.Result
}

type managerCriticAdvisoryStore struct {
	mu         sync.Mutex
	entries    map[string]criticAdvisoryEntry
	order      []string
	onRecorded func(swarmID, taskName string, gen uint64, res critic.Result)
}

var (
	managerCriticMu     sync.Mutex
	managerCriticStores = make(map[weak.Pointer[Manager]]*managerCriticAdvisoryStore)
)

func cleanupManagerCriticStore(key weak.Pointer[Manager]) {
	managerCriticMu.Lock()
	delete(managerCriticStores, key)
	managerCriticMu.Unlock()
}

func (m *Manager) criticAdvisoryStore(create bool) *managerCriticAdvisoryStore {
	if m == nil {
		return nil
	}
	key := weak.Make(m)
	managerCriticMu.Lock()
	st := managerCriticStores[key]
	if st == nil && create {
		st = &managerCriticAdvisoryStore{
			entries: make(map[string]criticAdvisoryEntry),
		}
		managerCriticStores[key] = st
		runtime.AddCleanup(m, cleanupManagerCriticStore, key)
	}
	managerCriticMu.Unlock()
	return st
}

func cloneCriticResult(in critic.Result) critic.Result {
	out := in
	out.Clauses = slices.Clone(in.Clauses)
	out.MissingClauses = slices.Clone(in.MissingClauses)
	out.RecommendedChecks = slices.Clone(in.RecommendedChecks)
	out.ReaderVotes = slices.Clone(in.ReaderVotes)
	return out
}

func criticAdvisoryCacheKey(swarmID, taskName string, gen uint64) string {
	return fmt.Sprintf("%s\x00%s\x00%d", strings.TrimSpace(swarmID), sanitizeName(taskName), gen)
}

func (m *Manager) setEvidenceCriticRecordedObserverForTest(fn func(swarmID, taskName string, gen uint64, res critic.Result)) {
	st := m.criticAdvisoryStore(true)
	if st == nil {
		return
	}
	st.mu.Lock()
	st.onRecorded = fn
	st.mu.Unlock()
}

func (m *Manager) recordEvidenceCriticAdvisory(swarmID, taskName string, gen uint64, res critic.Result) {
	st := m.criticAdvisoryStore(true)
	if st == nil {
		return
	}
	sid := strings.TrimSpace(swarmID)
	tn := sanitizeName(taskName)
	snap := cloneCriticResult(res)
	key := criticAdvisoryCacheKey(sid, tn, gen)
	st.mu.Lock()
	if _, exists := st.entries[key]; !exists {
		if len(st.order) >= maxCriticAdvisoryCacheEntries {
			evict := st.order[0]
			st.order = st.order[1:]
			delete(st.entries, evict)
		}
		st.order = append(st.order, key)
	}
	st.entries[key] = criticAdvisoryEntry{
		swarmID:  sid,
		taskName: tn,
		gen:      gen,
		result:   snap,
	}
	obs := st.onRecorded
	st.mu.Unlock()
	if obs != nil {
		obs(sid, tn, gen, cloneCriticResult(snap))
	}
}

// LastEvidenceCriticAdvisory returns the latest strictly advisory Evidence
// Critic result recorded for (swarmID, taskName, gen) — or the highest generation
// for (swarmID, taskName) when gen == 0 — without mutating task or lease state.
func (m *Manager) LastEvidenceCriticAdvisory(swarmID, taskName string, gen uint64) (critic.Result, bool) {
	st := m.criticAdvisoryStore(false)
	if st == nil {
		return critic.Result{}, false
	}
	sid := strings.TrimSpace(swarmID)
	tn := sanitizeName(taskName)
	st.mu.Lock()
	defer st.mu.Unlock()
	if gen > 0 {
		if entry, ok := st.entries[criticAdvisoryCacheKey(sid, tn, gen)]; ok {
			return cloneCriticResult(entry.result), true
		}
		return critic.Result{}, false
	}
	var best criticAdvisoryEntry
	found := false
	for _, entry := range st.entries {
		if entry.swarmID != sid || entry.taskName != tn {
			continue
		}
		if !found || entry.gen >= best.gen {
			best = entry
			found = true
		}
	}
	if !found {
		return critic.Result{}, false
	}
	return cloneCriticResult(best.result), true
}

type criticArtifactReader interface {
	GetByDigest(digest string) ([]byte, error)
}

// PreSubmissionAdvisoryRequest captures strictly read-only inputs for the
// Pillar 3 Evidence Critic pre-submission / pre-review advisory hook.
// Pointer-containing fields precede scalar fields.
type PreSubmissionAdvisoryRequest struct {
	SwarmID             string
	TaskName            string
	ArtifactBody        string
	Summary             string
	Outcome             string
	Stage               critic.ReviewStage
	ArtifactHeadings    []string
	EvidenceRefs        []critic.EvidenceRef
	Receipts            []critic.ReceiptSummary
	HasHeldOutReference bool
}

// Only called after the existing first-claim, tier, host, policy and
// population checks. Both arms log the same prospective decision.
func (m *Manager) adaptiveRepairLocked(ls *liveSwarm, t *TaskRecord, current string, flag bool, meta map[string]string) string {
	return m.adaptiveRepairWithGuideLocked(ls, t, nil, current, flag, meta, nil)
}

func (m *Manager) adaptiveRepairWithGuideLocked(ls *liveSwarm, t *TaskRecord, member *MemberRecord, current string, flag bool, meta map[string]string, guideAllowed func(enum, label, alias string) bool) string {
	lane := "ordinary"
	if flag {
		lane = "guarded"
	}
	grades, err := m.memory.store.RepairGrades(memoryRoot(ls), lane)
	if err != nil {
		log.Printf("cogitamus: repair history unavailable, keeping baseline: %v", err)
		return current
	}
	g := forgetting.Predict(grades)
	prior := t.GraphDifficultyPrior
	delta := memoryPrior(m.taskForecastLocked(ls, t), true, true, prior) - prior
	mode := rework.Pace(flag, g, delta < 0)
	meta["adaptive_mode"] = mode
	meta["adaptive_lane"] = lane
	meta["adaptive_n"] = strconv.Itoa(g.Checks)
	meta["adaptive_risk_ppm"] = strconv.Itoa(g.RiskPPM)
	meta["adaptive_four_bps"] = strconv.Itoa(g.FourBPS)
	meta["adaptive_hazard_bps"] = strconv.Itoa(g.AdaptiveBPS)

	// Record strictly pre-claim generalized Rework v2 advisory alongside v1 adaptive trial telemetry.
	m.annotateReworkV2AdvisoryLocked(ls, t, meta)

	if ls.memoryArm != experience.AssistArm {
		return current
	}
	meta["adaptive_focus"] = "true"
	switch mode {
	case "guard", "review":
		meta["rework_check"] = "true"
		if mode == "guard" {
			delta = 1
		} else {
			delta = max(0, delta)
		}
	case "steady":
		delta = max(0, delta)
	}
	if guideAllowed == nil {
		if member == nil && ls != nil && ls.aggregate.Hydrated() && t != nil && t.Assignee != "" {
			member = ls.aggregate.Member(t.Assignee)
		}
		guideAllowed = memoryEligibilityPredicateLocked(ls, t, member)
	}
	next := memoryEffortWithGuide(m.recoveryModelsSnapshotFiltered(guideAllowed), current, t.CostTier, delta, guideAllowed)
	if next != current {
		meta["duration_effort_requested"] = "true"
		if delta < 0 {
			meta["duration_prior_lowered"] = "true"
		} else {
			meta["rework_effort_requested"] = "true"
		}
	}
	return next
}

// EvaluateTaskReworkV2 evaluates the Pillar 3 generalized pre-claim Rework
// Predictor v2 (with optional verified Starter Memoria rework_risk prior) on
// ANY task in swarmID without mutating swarm state or inflating local evidence.
func (m *Manager) EvaluateTaskReworkV2(swarmID, taskName string, canRaiseEffort bool) (rework.ResultV2, error) {
	if m == nil {
		return rework.ResultV2{}, fmt.Errorf("nil manager")
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return rework.ResultV2{}, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return rework.ResultV2{}, err
	}
	defer ls.mu.Unlock()

	tk := ls.aggregate.Task(sanitizeName(taskName))
	if tk == nil {
		return rework.ResultV2{}, fmt.Errorf("task %q not found", taskName)
	}
	return m.evaluateReworkV2Locked(ls, tk, canRaiseEffort), nil
}

func (m *Manager) evaluateReworkV2WithModeLocked(ls *liveSwarm, t *TaskRecord, canRaiseEffort bool) (res rework.ResultV2, rawAction string, mode taperpolicy.ModelMode) {
	cfg, cat, cfgErr := activeCogitoOverlay()
	mode = cfg.ReworkV2Mode
	useOverlayModel := cat != nil && cfgErr == nil && cat.Status().UsingOverlay && cat.Status().HasReworkV2
	rwModel := rework.DefaultModelV2()
	modelVer := rework.VersionV2()
	if useOverlayModel {
		rwModel = cat.ReworkV2()
		modelVer = ""
	}
	checklistBPS := uint64(cfg.ReworkV2ChecklistBps)
	effortBPS := uint64(cfg.ReworkV2EffortBps)

	if t == nil {
		return rework.PredictV2WithModel(rwModel, modelVer, rework.TaskBriefFeatures{Abstain: true}), rework.ActionNormal, mode
	}
	if mode == taperpolicy.ModelModeOff {
		if modelVer == "" {
			if dig, err := rework.ModelV2Digest(rwModel); err == nil && dig != "" {
				modelVer = dig
			}
		}
		return rework.ResultV2{
			Action:         rework.ActionNormal,
			Basis:          "disabled_off",
			ModelVersion:   modelVer,
			PolicySHA256:   rework.PolicySHA256V2(),
			ChecklistBPS:   checklistBPS,
			EffortBPS:      effortBPS,
			StarterContext: -1,
			Abstained:      true,
		}, rework.ActionNormal, mode
	}

	downstream := 0
	if ls != nil && ls.aggregate.Hydrated() {
		for _, tn := range ls.aggregate.TaskOrder() {
			other := ls.aggregate.Task(tn)
			if other == nil || other.Name == t.Name {
				continue
			}
			for _, dep := range other.PendingDeps {
				if dep.TaskName == t.Name {
					downstream++
					break
				}
			}
		}
	}
	dagDepth := 0
	if ls != nil {
		dagDepth = ls.depth
	}
	feats := rework.TaskBriefFeatures{
		Purpose:              t.Purpose,
		AcceptanceCriteria:   t.AcceptanceCriteria,
		CostTier:             t.CostTier,
		RequiredAgent:        t.RequiredAgent,
		CapabilityTags:       slices.Clone(t.CapabilityTags),
		GraphDifficultyPrior: float64(t.GraphDifficultyPrior),
		ChecklistBPS:         checklistBPS,
		EffortBPS:            effortBPS,
		OwnedPathCount:       len(t.OwnedPaths),
		ReadPathCount:        len(t.ReadPaths),
		UpstreamDeps:         len(t.PendingDeps),
		DownstreamDeps:       downstream,
		DAGDepth:             dagDepth,
		ContextRefCount:      len(t.ContextRefs),
		PriorReworkCount:     t.CodeReworkCount,
		ReadOnly:             t.ReadOnly,
		CanRaiseEffort:       canRaiseEffort,
		HasGraphPrior:        t.GraphDifficultyPrior != 0,
	}
	var (
		starterBundle *startermemoria.StarterBundle
		blendCfg      = startermemoria.DefaultBlendConfig()
	)
	if !isBenchmarkJevEnv() {
		starterMode, liveBundle, liveOpts := starterOptionsForOverlay(cfg, cat)
		if starterMode == taperpolicy.ModelModeActive && liveBundle != nil && !liveOpts.DisableStarter {
			starterBundle = liveBundle
			blendCfg = liveOpts.Blend
		}
	}
	res = rework.PredictV2WithModelAndStarter(
		rwModel,
		modelVer,
		feats,
		starterBundle,
		nil,
		startermemoria.DefaultCompatEnv(),
		time.Now().UTC().Unix(),
		blendCfg,
	)
	rawAction = res.Action
	if mode == taperpolicy.ModelModeShadow {
		res.Action = rework.ActionNormal
		res.ChecklistRecommended = false
		res.EffortRecommended = false
		if res.Basis != "" {
			res.Basis = "shadow:" + res.Basis
		} else {
			res.Basis = "shadow"
		}
	}
	return res, rawAction, mode
}

func (m *Manager) evaluateReworkV2Locked(ls *liveSwarm, t *TaskRecord, canRaiseEffort bool) rework.ResultV2 {
	res, _, _ := m.evaluateReworkV2WithModeLocked(ls, t, canRaiseEffort)
	return res
}

func (m *Manager) annotateReworkV2AdvisoryLocked(ls *liveSwarm, t *TaskRecord, meta map[string]string) {
	if m == nil || t == nil || meta == nil {
		return
	}
	if isBenchmarkJevEnv() || (ls != nil && ls.aggregate.Hydrated() &&
		(isBenchmarkSoakTitle(ls.aggregate.Title()) || m.classifySwarmDecisionTrafficLocked(ls) != DecisionTrafficSourceLive)) {
		return
	}
	res, rawAction, mode := m.evaluateReworkV2WithModeLocked(ls, t, true)
	meta["rework_v2_config_mode"] = string(mode)
	if mode == taperpolicy.ModelModeOff {
		return
	}
	if mode == taperpolicy.ModelModeShadow && rawAction != "" {
		meta["rework_v2_shadow_action"] = rawAction
	}
	meta["rework_v2_action"] = res.Action
	meta["rework_v2_risk_bps"] = strconv.FormatUint(res.RiskBPS, 10)
	meta["rework_v2_model"] = res.ModelVersion
	meta["rework_v2_policy_sha256"] = res.PolicySHA256
	meta["rework_v2_starter_ctx"] = strconv.Itoa(res.StarterContext)
	meta["rework_v2_prior_applied"] = strconv.FormatBool(res.PriorApplied)
	meta["rework_v2_prior_abstained"] = strconv.FormatBool(res.PriorAbstained)
	meta["rework_v2_checklist_recommended"] = strconv.FormatBool(res.ChecklistRecommended)
	meta["rework_v2_effort_recommended"] = strconv.FormatBool(res.EffortRecommended)
}

// EvaluateEvidenceCriticAdvisory runs the Pillar 3 strictly read-only, zero-LLM
// conditional 2-of-3 Evidence Critic panel against a task's acceptance criteria
// and candidate report/receipts. It NEVER accepts tasks, mutates leases, or
// replaces independent witness review.
func (m *Manager) EvaluateEvidenceCriticAdvisory(ctx context.Context, req PreSubmissionAdvisoryRequest) (critic.Result, error) {
	if m == nil {
		return critic.Result{}, fmt.Errorf("nil manager")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ls, err := m.getLive(req.SwarmID)
	if err != nil {
		return critic.Result{}, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return critic.Result{}, err
	}
	tk := cloneTask(ls.aggregate.Task(sanitizeName(req.TaskName)))
	arts := ls.artifacts
	ls.mu.Unlock()
	if tk == nil {
		return critic.Result{}, fmt.Errorf("task %q not found", req.TaskName)
	}

	stage := req.Stage
	if stage == "" {
		stage = critic.StagePreSubmission
	}
	outcome := strings.TrimSpace(req.Outcome)
	if outcome == "" {
		outcome = string(nex.WorkCompleted)
	}
	body := req.ArtifactBody
	if len(body) > critic.MaxBodyBytes {
		body = body[:critic.MaxBodyBytes]
	}
	headings := slices.Clone(req.ArtifactHeadings)
	if len(headings) == 0 && body != "" {
		headings = critic.ExtractMarkdownHeadings(body)
	}
	refs := slices.Clone(req.EvidenceRefs)
	receipts := slices.Clone(req.Receipts)
	if len(tk.Artifacts) > 0 || tk.ReportHash != "" {
		artRefs, artReceipts, readBody := collectCriticEvidenceAndReceipts(
			tk.Name,
			arts,
			"",
			tk.ReportHash,
			tk.Artifacts,
			nil,
			body == "",
		)
		if body == "" && readBody != "" {
			body = readBody
			if len(headings) == 0 {
				headings = critic.ExtractMarkdownHeadings(body)
			}
		}
		if len(refs) == 0 {
			refs = artRefs
		}
		if len(receipts) == 0 {
			receipts = artReceipts
		}
	}
	in := critic.SubmissionInput{
		TaskName:            tk.Name,
		Purpose:             tk.Purpose,
		AcceptanceCriteria:  tk.AcceptanceCriteria,
		ArtifactBody:        body,
		Summary:             req.Summary,
		CostTier:            tk.CostTier,
		Stage:               stage,
		Outcome:             outcome,
		ArtifactHeadings:    headings,
		EvidenceRefs:        refs,
		Receipts:            receipts,
		OwnedPaths:          slices.Clone(tk.OwnedPaths),
		Generation:          max(uint64(1), tk.Generation),
		PriorReworkCount:    tk.CodeReworkCount,
		ReadOnly:            tk.ReadOnly,
		HasHeldOutReference: req.HasHeldOutReference,
	}
	res, _, _, evalErr := evaluateCriticPanelWithConfig(ctx, in)
	return res, evalErr
}

func resolveCriticStageLocal(stage critic.ReviewStage) critic.ReviewStage {
	if stage == "" {
		return critic.StagePreSubmission
	}
	return stage
}

func evaluateCriticPanelWithConfig(ctx context.Context, in critic.SubmissionInput) (res critic.Result, rawVerdict critic.Verdict, mode taperpolicy.ModelMode, err error) {
	cfg, cat, cfgErr := activeCogitoOverlay()
	mode = cfg.EvidenceCriticMode
	if in.CheckThresholdBPS == 0 && cfg.CriticCheckBps > 0 {
		in.CheckThresholdBPS = uint64(cfg.CriticCheckBps)
	}
	if mode == taperpolicy.ModelModeOff {
		return critic.Result{
			TaskName:          in.TaskName,
			Stage:             resolveCriticStageLocal(in.Stage),
			Verdict:           critic.VerdictAbstain,
			Basis:             "disabled_off",
			PolicySHA256:      critic.PolicySHA256(),
			CheckThresholdBPS: in.CheckThresholdBPS,
			Abstained:         true,
			CanAcceptTask:     false,
			CanReplaceWitness: false,
			UsedLLM:           false,
		}, critic.VerdictAbstain, mode, nil
	}

	panel := critic.DefaultPanel()
	if cat != nil && cfgErr == nil && cat.Status().UsingOverlay && cat.Status().HasEvidenceCritic {
		if custom, pErr := critic.NewPanelWithWeights(cat.EvidenceCritic(), "", false); pErr == nil {
			panel = custom
		}
	}
	res, err = panel.Evaluate(ctx, in)
	if err != nil {
		return res, res.Verdict, mode, err
	}
	rawVerdict = res.Verdict
	if mode == taperpolicy.ModelModeShadow {
		res.RecommendedChecks = nil
		res.Verdict = critic.VerdictAbstain
		res.Abstained = true
		if res.Basis != "" {
			res.Basis = "shadow:" + res.Basis
		} else {
			res.Basis = "shadow"
		}
	}
	return res, rawVerdict, mode, nil
}

// evaluatePreSubmissionReportCritic runs the live Pillar 3 Evidence Critic
// pre-submission hook inside ReportWork using candidate body/summary,
// candidate artifacts/evidence refs, and verified BuildBroker execution receipts
// strictly BEFORE CommitReport transitions the task out of active state. It is
// strictly advisory and NEVER blocks submission, accepts tasks, or replaces witnesses.
func (m *Manager) evaluatePreSubmissionReportCritic(
	ctx context.Context,
	swarmID string,
	task *TaskRecord,
	slot, body, summary string,
	outcome nex.WorkOutcome,
	primaryRef nex.ArtifactRef,
	artifacts map[string]nex.ArtifactRef,
	verifyReceipt *ReportVerifyReceipt,
	arts criticArtifactReader,
) (critic.Result, bool) {
	if m == nil || task == nil || strings.TrimSpace(task.AcceptanceCriteria) == "" {
		return critic.Result{}, false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if len(body) > critic.MaxBodyBytes {
		body = body[:critic.MaxBodyBytes]
	}
	refs, receipts, _ := collectCriticEvidenceAndReceipts(
		task.Name,
		arts,
		slot,
		primaryRef.Digest,
		artifacts,
		verifyReceipt,
		false,
	)
	headings := critic.ExtractMarkdownHeadings(body)
	gen := max(uint64(1), task.Generation)
	res, rawVerdict, mode, err := evaluateCriticPanelWithConfig(ctx, critic.SubmissionInput{
		TaskName:           task.Name,
		Purpose:            task.Purpose,
		AcceptanceCriteria: task.AcceptanceCriteria,
		ArtifactBody:       body,
		Summary:            summary,
		CostTier:           task.CostTier,
		Stage:              critic.StagePreSubmission,
		Outcome:            string(outcome),
		ArtifactHeadings:   headings,
		EvidenceRefs:       refs,
		Receipts:           receipts,
		OwnedPaths:         slices.Clone(task.OwnedPaths),
		Generation:         gen,
		PriorReworkCount:   task.CodeReworkCount,
		ReadOnly:           task.ReadOnly,
	})
	if err != nil || mode == taperpolicy.ModelModeOff {
		return critic.Result{}, false
	}
	if mode == taperpolicy.ModelModeShadow && rawVerdict != "" {
		res.DisagreementReason = string(rawVerdict)
	}
	m.recordEvidenceCriticAdvisory(swarmID, task.Name, gen, res)
	return res, true
}

// evaluateWorkReportCriticAdvisory runs read-only pre-review Evidence Critic
// assessment for a reported task without holding ls.mu or altering acceptance,
// reusing the live pre-submission result if already evaluated for (task, gen) or
// inspecting all task.Artifacts and verified BuildBroker receipts otherwise.
func (m *Manager) evaluateWorkReportCriticAdvisory(ctx context.Context, swarmID string, task *TaskRecord, outcome nex.WorkOutcome) (critic.Result, bool) {
	if m == nil || task == nil || strings.TrimSpace(task.AcceptanceCriteria) == "" {
		return critic.Result{}, false
	}
	gen := max(uint64(1), task.Generation)
	if existing, ok := m.LastEvidenceCriticAdvisory(swarmID, task.Name, gen); ok {
		return existing, true
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var arts criticArtifactReader
	if ls, err := m.getLiveShallow(swarmID); err == nil && ls != nil && ls.artifacts != nil {
		arts = ls.artifacts
	}
	refs, receipts, artifactBody := collectCriticEvidenceAndReceipts(
		task.Name,
		arts,
		"",
		task.ReportHash,
		task.Artifacts,
		nil,
		true,
	)
	headings := critic.ExtractMarkdownHeadings(artifactBody)
	res, rawVerdict, mode, err := evaluateCriticPanelWithConfig(ctx, critic.SubmissionInput{
		TaskName:           task.Name,
		Purpose:            task.Purpose,
		AcceptanceCriteria: task.AcceptanceCriteria,
		ArtifactBody:       artifactBody,
		Summary:            task.ReportSummary,
		CostTier:           task.CostTier,
		Stage:              critic.StagePreReview,
		Outcome:            string(outcome),
		ArtifactHeadings:   headings,
		EvidenceRefs:       refs,
		Receipts:           receipts,
		OwnedPaths:         slices.Clone(task.OwnedPaths),
		Generation:         gen,
		PriorReworkCount:   task.CodeReworkCount,
		ReadOnly:           task.ReadOnly,
	})
	if err != nil || mode == taperpolicy.ModelModeOff {
		return critic.Result{}, false
	}
	if mode == taperpolicy.ModelModeShadow && rawVerdict != "" {
		res.DisagreementReason = string(rawVerdict)
	}
	m.recordEvidenceCriticAdvisory(swarmID, task.Name, gen, res)
	return res, true
}

func collectCriticEvidenceAndReceipts(
	taskName string,
	arts criticArtifactReader,
	primarySlot string,
	primaryDigest string,
	artifactSlots map[string]nex.ArtifactRef,
	verifyReceipt *ReportVerifyReceipt,
	readPrimaryBody bool,
) ([]critic.EvidenceRef, []critic.ReceiptSummary, string) {
	var (
		refs        []critic.EvidenceRef
		receipts    []critic.ReceiptSummary
		primaryBody string
	)
	primDig := strings.ToLower(strings.TrimSpace(primaryDigest))
	if primDig != "" {
		refs = append(refs, critic.EvidenceRef{
			Kind:   "work_report",
			RefID:  sanitizeTurnLoopToken(taskName, 32),
			Digest: primDig,
			Slot:   primarySlot,
		})
		if readPrimaryBody && arts != nil {
			if raw, rErr := arts.GetByDigest(primDig); rErr == nil {
				if len(raw) > critic.MaxBodyBytes {
					raw = raw[:critic.MaxBodyBytes]
				}
				primaryBody = string(raw)
			}
		}
	}

	var parsedVerifyFromStore bool
	if verifyReceipt != nil {
		receipts = append(receipts, receiptSummaryFromVerifyReceipt(*verifyReceipt))
		parsedVerifyFromStore = true
	}

	if len(artifactSlots) > 0 {
		slotNames := slices.Collect(maps.Keys(artifactSlots))
		sort.Strings(slotNames)
		for _, slotName := range slotNames {
			ref := artifactSlots[slotName]
			dig := strings.ToLower(strings.TrimSpace(ref.Digest))
			if dig == "" {
				continue
			}
			kind := "artifact_slot"
			switch {
			case slotName == VerifyReceiptSlotName:
				kind = VerifyReceiptSlotName
			case slotName == "streaming_report":
				kind = "streaming_report"
			case strings.HasPrefix(slotName, "child_rollup:"):
				kind = "child_rollup"
			}
			refs = append(refs, critic.EvidenceRef{
				Kind:   kind,
				RefID:  sanitizeTurnLoopToken(slotName, 48),
				Digest: dig,
				Slot:   slotName,
			})
			if slotName == VerifyReceiptSlotName && !parsedVerifyFromStore && arts != nil {
				if rawVR, gErr := arts.GetByDigest(dig); gErr == nil {
					if vr, pErr := ParseReportVerifyReceipt(rawVR); pErr == nil {
						receipts = append(receipts, receiptSummaryFromVerifyReceipt(vr))
						parsedVerifyFromStore = true
					}
				}
			}
		}
	}
	return refs, receipts, primaryBody
}

func receiptSummaryFromVerifyReceipt(vr ReportVerifyReceipt) critic.ReceiptSummary {
	sigOK := VerifyReportReceipt(vr) == nil
	id := nonEmpty(strings.TrimSpace(vr.ReceiptDigest), nonEmpty(strings.TrimSpace(vr.Receipt.CacheKey), "verify_receipt"))
	return critic.ReceiptSummary{
		ReceiptID:         id,
		Scope:             vr.Receipt.Scope,
		TreeSHA256:        vr.Receipt.TreeSHA256,
		StdoutSHA256:      vr.Receipt.StdoutSHA256,
		StdoutTail:        vr.Receipt.StdoutTail,
		CommandArgv:       slices.Clone(vr.Receipt.CommandArgv),
		ExitCode:          vr.ExitCode,
		SignatureVerified: sigOK,
		StdoutTruncated:   vr.Receipt.StdoutTruncated,
		Cached:            vr.CacheHit,
	}
}

func annotateEvidenceCriticMeta(meta map[string]string, res critic.Result) {
	if meta == nil {
		return
	}
	mode := decisions.CogitoEvidenceCriticMode()
	meta["evidence_critic_config_mode"] = string(mode)
	if mode == taperpolicy.ModelModeShadow && res.DisagreementReason != "" {
		meta["evidence_critic_shadow_verdict"] = res.DisagreementReason
	}
	meta["evidence_critic_stage"] = string(res.Stage)
	meta["evidence_critic_verdict"] = string(res.Verdict)
	meta["evidence_critic_basis"] = res.Basis
	meta["evidence_critic_model"] = res.ModelVersion
	meta["evidence_critic_policy_sha256"] = res.PolicySHA256
	meta["evidence_critic_risk_bps"] = strconv.FormatUint(res.RiskBPS, 10)
	meta["evidence_critic_coverage_bps"] = strconv.FormatUint(res.CoverageBPS, 10)
	meta["evidence_critic_missing"] = strconv.Itoa(res.MissingCount)
	meta["evidence_critic_reader_calls"] = strconv.Itoa(res.ReaderCalls)
	meta["evidence_critic_third_reader"] = strconv.FormatBool(res.ThirdReaderInvoked)
	meta["evidence_critic_can_accept"] = strconv.FormatBool(res.CanAcceptTask)
	meta["evidence_critic_can_replace_witness"] = strconv.FormatBool(res.CanReplaceWitness)
}
