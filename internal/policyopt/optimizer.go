package policyopt

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/codevents"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	guidepolicy "github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

const (
	DefaultMinTaperSamples      = modeltaper.MinimumSamples
	DefaultMinKVSamples         = modeltaper.MinimumKVSamples
	DefaultMinGuideSamples      = modelguide.MinimumSamples
	DefaultMinLLMTriggerEvents  = 5
	DefaultApplyCooldown        = 5 * time.Minute
	DefaultLLMCooldown          = 15 * time.Minute
	DefaultRegressionMinSamples = 10
	DefaultRegressionDropPP     = 0.08
	pendingEvalMaxAge           = 24 * time.Hour
	optimizerStateFileName      = "state.json"
)

// Config configures the in-process policy optimizer.
type Config struct {
	DataDir             string
	SwarmsDir           string
	TaperOverlayPath    string
	GuideOverlayPath    string
	TrustedAuthors      []string
	Events              *codevents.Store
	Decisions           *decisions.Store
	Trigger             LLMTrigger
	Now                 func() time.Time
	ApplyCooldown       time.Duration
	LLMCooldown         time.Duration
	Interval            time.Duration
	RegressionDropPP    float64
	MinTaperSamples     int
	MinKVSamples        int
	MinGuideSamples     int
	MinLLMTriggerEvents int
	RegressionMinSample int
	AutoApply           bool
	ActivateLive        bool
}

// ConfigFromEnv populates Config from NECTERE_POLICY_OPT_* environment variables.
// AutoApply defaults to true (with hash-chained rollback snapshots and safety
// bounds); set NECTERE_POLICY_OPT_AUTO_APPLY=0 for propose-only mode.
func ConfigFromEnv(dataDir string) Config {
	cfg := Config{
		DataDir:             dataDir,
		SwarmsDir:           filepath.Join(dataDir, "swarms"),
		TaperOverlayPath:    modeltaper.DefaultPath(),
		GuideOverlayPath:    modelguide.DefaultPath(),
		ApplyCooldown:       DefaultApplyCooldown,
		LLMCooldown:         DefaultLLMCooldown,
		Interval:            30 * time.Minute,
		RegressionDropPP:    DefaultRegressionDropPP,
		MinTaperSamples:     DefaultMinTaperSamples,
		MinKVSamples:        DefaultMinKVSamples,
		MinGuideSamples:     DefaultMinGuideSamples,
		MinLLMTriggerEvents: DefaultMinLLMTriggerEvents,
		RegressionMinSample: DefaultRegressionMinSamples,
		AutoApply:           true,
		ActivateLive:        true,
	}
	if cfg.TaperOverlayPath == "builtin" {
		cfg.TaperOverlayPath = filepath.Join(dataDir, "model-tapers", "bundle.json")
	}
	if cfg.GuideOverlayPath == "builtin" {
		cfg.GuideOverlayPath = filepath.Join(dataDir, "model-guides", "bundle.json")
	}
	if raw := strings.ToLower(strings.TrimSpace(os.Getenv("NECTERE_POLICY_OPT_AUTO_APPLY"))); raw != "" {
		cfg.AutoApply = raw != "0" && raw != "false" && raw != "no" && raw != "off"
	}
	if raw := strings.TrimSpace(os.Getenv("NECTERE_POLICY_OPT_INTERVAL")); raw != "" {
		if raw == "0" || strings.EqualFold(raw, "off") {
			cfg.Interval = 0
		} else if d, err := time.ParseDuration(raw); err == nil && d >= 0 {
			cfg.Interval = d
		}
	}
	if raw := strings.TrimSpace(os.Getenv("NECTERE_POLICY_OPT_MIN_LLM_EVENTS")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			cfg.MinLLMTriggerEvents = n
		}
	}
	if raw := strings.TrimSpace(os.Getenv("NECTERE_OPTIMIZER_TRUSTED_PEERS")); raw != "" {
		for _, part := range strings.Split(raw, ",") {
			if p := strings.TrimSpace(part); p != "" {
				cfg.TrustedAuthors = append(cfg.TrustedAuthors, p)
			}
		}
	}
	return cfg
}

// profileApplyWatermark tracks the newest settled evidence applied for a single
// profile so stale evidence or unrelated profile updates never re-trigger applies.
type profileApplyWatermark struct {
	EvidenceSHA256   string `json:"evidence_sha256,omitempty"`
	AppliedSeq       uint64 `json:"applied_seq,omitempty"`
	MaxOutcomeUnixMs int64  `json:"max_outcome_unix_ms,omitempty"`
}

// persistedState tracks cooldown timestamps, canonical evidence fingerprints,
// per-profile fresh-outcome watermarks, and pre-apply baselines for automated
// post-apply regression rollbacks. Pointer-containing fields precede scalar fields.
type persistedState struct {
	ProfileWatermarks       map[string]profileApplyWatermark `json:"profile_watermarks,omitempty"`
	ResolvedPendingProfiles map[string]bool                  `json:"resolved_pending_profiles,omitempty"`
	PendingHeads            []string                         `json:"pending_heads,omitempty"`
	LastTaperEvidenceSHA256 string                           `json:"last_taper_evidence_sha256,omitempty"`
	LastGuideEvidenceSHA256 string                           `json:"last_guide_evidence_sha256,omitempty"`
	LastRunSummary          string                           `json:"last_run_summary,omitempty"`
	LastApplyUnixMs         int64                            `json:"last_apply_unix_ms,omitempty"`
	LastLLMUnixMs           int64                            `json:"last_llm_unix_ms,omitempty"`
	LastTaperApplySeq       uint64                           `json:"last_taper_apply_seq,omitempty"`
	LastTaperApplyUnixMs    int64                            `json:"last_taper_apply_unix_ms,omitempty"`
	LastTaperApplyUnixNs    int64                            `json:"last_taper_apply_unix_ns,omitempty"`
	LastTaperBaselineGen1   float64                          `json:"last_taper_baseline_gen1,omitempty"`
	LastRunUnixMs           int64                            `json:"last_run_unix_ms,omitempty"`
}

// RunResult summarizes one RunOnce execution.
type RunResult struct {
	TaperChanged            []string `json:"taper_changed,omitempty"`
	GuideChanged            []string `json:"guide_changed,omitempty"`
	BanditHighlights        []string `json:"bandit_highlights,omitempty"`
	FariCandidates          []string `json:"fari_candidates,omitempty"`
	PendingEvalHoldProfiles []string `json:"pending_eval_hold_profiles,omitempty"`
	Reason                  string   `json:"reason"`
	EventsFariPath          string   `json:"events_fari_path,omitempty"`
	EventsFariSHA256        string   `json:"events_fari_sha256,omitempty"`
	CandidatesDir           string   `json:"candidates_dir,omitempty"`
	TriggerSummary          string   `json:"trigger_summary,omitempty"`
	TaperEvidenceSHA256     string   `json:"taper_evidence_sha256,omitempty"`
	TaperSnapshotSeq        uint64   `json:"taper_snapshot_seq,omitempty"`
	GuideSnapshotSeq        uint64   `json:"guide_snapshot_seq,omitempty"`
	RollbackSeq             uint64   `json:"rollback_seq,omitempty"`
	TaperObservations       int      `json:"taper_observations"`
	TaperTaskOutcomes       int      `json:"taper_task_outcomes,omitempty"`
	TaperSwitchObservations int      `json:"taper_switch_observations,omitempty"`
	GuideObservations       int      `json:"guide_observations"`
	ActionableEvents        int      `json:"actionable_events"`
	RunAtUnixMs             int64    `json:"run_at_unix_ms"`
	TaperApplied            bool     `json:"taper_applied"`
	GuideApplied            bool     `json:"guide_applied"`
	RolledBack              bool     `json:"rolled_back"`
	LLMTriggered            bool     `json:"llm_triggered"`
	PendingEvalHold         bool     `json:"pending_eval_hold,omitempty"`
	NoopSkipped             bool     `json:"noop_skipped,omitempty"`
}

// Status reports current optimizer configuration and last run metadata.
type Status struct {
	LastResult       *RunResult `json:"last_result,omitempty"`
	TaperOverlayPath string     `json:"taper_overlay_path"`
	GuideOverlayPath string     `json:"guide_overlay_path"`
	TriggerName      string     `json:"trigger_name"`
	LastApplyUnixMs  int64      `json:"last_apply_unix_ms,omitempty"`
	LastLLMUnixMs    int64      `json:"last_llm_unix_ms,omitempty"`
	AutoApply        bool       `json:"auto_apply"`
}

// Optimizer coordinates periodic and on-demand Fari policy optimization.
type Optimizer struct {
	cfg      Config
	mu       sync.Mutex
	state    persistedState
	lastRes  *RunResult
	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// New constructs an Optimizer, loading persisted state if present.
func New(cfg Config) *Optimizer {
	if cfg.MinTaperSamples <= 0 {
		cfg.MinTaperSamples = DefaultMinTaperSamples
	}
	if cfg.MinKVSamples <= 0 {
		cfg.MinKVSamples = DefaultMinKVSamples
	}
	if cfg.MinGuideSamples <= 0 {
		cfg.MinGuideSamples = DefaultMinGuideSamples
	}
	if cfg.MinLLMTriggerEvents <= 0 {
		cfg.MinLLMTriggerEvents = DefaultMinLLMTriggerEvents
	}
	if cfg.RegressionMinSample <= 0 {
		cfg.RegressionMinSample = DefaultRegressionMinSamples
	}
	if cfg.RegressionDropPP <= 0 {
		cfg.RegressionDropPP = DefaultRegressionDropPP
	}
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return time.Now().UTC() }
	}
	o := &Optimizer{cfg: cfg, stopCh: make(chan struct{})}
	o.loadStateLocked()
	return o
}

// SetTrigger updates the pluggable LLM trigger (e.g. after the swarm manager starts).
func (o *Optimizer) SetTrigger(tr LLMTrigger) {
	if o == nil {
		return
	}
	o.mu.Lock()
	o.cfg.Trigger = tr
	o.mu.Unlock()
}

// SetDecisions updates the decisions.Store pointer (e.g. after Jev wiring).
func (o *Optimizer) SetDecisions(st *decisions.Store) {
	if o == nil {
		return
	}
	o.mu.Lock()
	o.cfg.Decisions = st
	o.mu.Unlock()
}

// Start launches the optional background ticker loop when Interval > 0.
func (o *Optimizer) Start(ctx context.Context) {
	if o == nil || o.cfg.Interval <= 0 {
		return
	}
	o.wg.Add(1)
	go func() {
		defer o.wg.Done()
		tk := time.NewTicker(o.cfg.Interval)
		defer tk.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-o.stopCh:
				return
			case <-tk.C:
				_, _ = o.RunOnce(ctx, "periodic_tick")
			}
		}
	}()
}

// Stop terminates the background ticker loop cleanly.
func (o *Optimizer) Stop() {
	if o == nil {
		return
	}
	o.stopOnce.Do(func() { close(o.stopCh) })
	o.wg.Wait()
}

// Status returns a snapshot of the optimizer's current status.
func (o *Optimizer) Status() Status {
	if o == nil {
		return Status{}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	name := "nop"
	if o.cfg.Trigger != nil {
		name = o.cfg.Trigger.Name()
	}
	var last *RunResult
	if o.lastRes != nil {
		cp := *o.lastRes
		last = &cp
	}
	return Status{
		LastResult:       last,
		TaperOverlayPath: o.cfg.TaperOverlayPath,
		GuideOverlayPath: o.cfg.GuideOverlayPath,
		TriggerName:      name,
		LastApplyUnixMs:  o.state.LastApplyUnixMs,
		LastLLMUnixMs:    o.state.LastLLMUnixMs,
		AutoApply:        o.cfg.AutoApply,
	}
}

func (o *Optimizer) stateDir() string {
	return filepath.Join(o.cfg.DataDir, "optimizer")
}

func (o *Optimizer) loadStateLocked() {
	if o.cfg.DataDir == "" {
		return
	}
	raw, err := os.ReadFile(filepath.Join(o.stateDir(), optimizerStateFileName))
	if err != nil {
		return
	}
	_ = json.Unmarshal(raw, &o.state)
}

func (o *Optimizer) saveStateLocked() {
	if o.cfg.DataDir == "" {
		return
	}
	dir := o.stateDir()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return
	}
	raw, err := json.MarshalIndent(o.state, "", "  ")
	if err != nil {
		return
	}
	tmp, err := os.CreateTemp(dir, ".state-*")
	if err != nil {
		return
	}
	defer os.Remove(tmp.Name())
	_, _ = tmp.Write(append(raw, '\n'))
	_ = tmp.Chmod(0o600)
	if tmp.Close() == nil {
		_ = os.Rename(tmp.Name(), filepath.Join(dir, optimizerStateFileName))
	}
}

// RunOnce executes one serialized optimization pass across taper observations,
// guide observations, codifiable events, bandit snapshots, and the optional
// pluggable LLM trigger.
func (o *Optimizer) RunOnce(ctx context.Context, reason string) (RunResult, error) {
	if o == nil {
		return RunResult{}, nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()

	now := o.cfg.Now()
	nowMs := now.UnixMilli()
	if strings.TrimSpace(reason) == "" {
		reason = "manual"
	}
	res := RunResult{Reason: reason, RunAtUnixMs: nowMs}

	// 1. Collect codifiable events (local + explicitly trusted remote authors only).
	var allEnvs []codevents.Envelope
	var trustedEnvs []codevents.Envelope
	signalCounts := make(map[string]int64)
	if o.cfg.Events != nil {
		if envs, err := o.cfg.Events.List(codevents.Filter{Limit: 1000, IncludeRemote: true}); err == nil {
			allEnvs = envs
			localID := o.cfg.Events.Public().ID()
			for _, env := range envs {
				aid := env.Author.ID()
				if aid == localID || slices.Contains(o.cfg.TrustedAuthors, aid) {
					trustedEnvs = append(trustedEnvs, env)
				}
				c := env.Record.Count
				if c <= 0 {
					c = 1
				}
				key := env.Record.Component + ":" + env.Record.Action
				if env.Record.Outcome != "" {
					key += ":" + env.Record.Outcome
				}
				signalCounts[key] += c
			}
			if path, sha, err := codevents.WriteFariSnapshot(o.cfg.Events.Dir(), allEnvs); err == nil {
				res.EventsFariPath = path
				res.EventsFariSHA256 = sha
			}
		}
	}
	res.ActionableEvents = len(trustedEnvs)

	// 2. Load current catalogs from disk (falling back to builtin) so we never
	// race or mutate an unvalidated overlay.
	taperCat, existingTaperOv, err := loadTaperCatalog(o.cfg.TaperOverlayPath)
	if err != nil {
		return res, fmt.Errorf("policyopt: load taper catalog: %w", err)
	}
	guideCat, existingGuideOv, err := loadGuideCatalog(o.cfg.GuideOverlayPath)
	if err != nil {
		return res, fmt.Errorf("policyopt: load guide catalog: %w", err)
	}

	// 3. Collect signed taper & guide observations + SQLite taper trials + trusted KV events.
	taperObs, taskCount, switchCount, evMeta := collectTaperEvidence(ctx, o.cfg.SwarmsDir, taperCat, o.cfg.Decisions, trustedEnvs, now)
	res.TaperObservations = len(taperObs)
	res.TaperTaskOutcomes = taskCount
	res.TaperSwitchObservations = switchCount

	var guideRows []modelguide.Replay
	if o.cfg.SwarmsDir != "" {
		if _, statErr := os.Stat(o.cfg.SwarmsDir); statErr == nil {
			if rows, rErr := guideCat.Replay(o.cfg.SwarmsDir, ""); rErr == nil {
				guideRows = rows
				for _, r := range rows {
					res.GuideObservations += r.Accepted + r.Rejected
				}
			}
		}
	}

	// 4. Automated post-apply regression guard on the latest taper overlay.
	// Runs ahead of fingerprint/pending-eval publish gates so rollback is never suppressed.
	if o.cfg.AutoApply && o.state.LastTaperApplySeq > 0 && o.state.LastTaperBaselineGen1 > 0 && o.cfg.Decisions != nil {
		if rolled, seq := o.checkAndRollbackRegressionLocked(ctx, now, &res); rolled {
			res.RolledBack = true
			res.RollbackSeq = seq
			// Gather bandit/Fari candidates before computing post-rollback fingerprint so stale
			// pre-rollback evidence is not immediately re-applied before fresh outcomes arrive.
			var cands []string
			if cList, cErr := o.cfg.Decisions.ListFariCandidates(ctx, decisions.FariCandidateFilter{MinScore: 60, Limit: 10}); cErr == nil {
				for _, c := range cList {
					cands = append(cands, fmt.Sprintf("%s:%s(%d)", c.FilePath, c.FuncName, c.Score))
				}
			}
			fp := computeTaperEvidenceFingerprint(taperObs, trustedEnvs, cands, evMeta.settledJoinedHeads)
			res.TaperEvidenceSHA256 = fp
			o.state.LastTaperApplySeq = 0
			o.state.LastTaperApplyUnixMs = 0
			o.state.LastTaperApplyUnixNs = 0
			o.state.LastTaperBaselineGen1 = 0
			o.state.LastTaperEvidenceSHA256 = fp
			o.updateProfileWatermarksLocked(seq, evMeta, nil)
			o.state.PendingHeads = slices.Clone(evMeta.pendingHeads)
			o.state.ResolvedPendingProfiles = nil
			o.state.LastRunUnixMs = nowMs
			o.state.LastRunSummary = fmt.Sprintf("auto-rolled back taper overlay to seq %d", seq)
			cp := res
			o.lastRes = &cp
			o.saveStateLocked()
			return res, nil
		}
	}

	// 5. Gather bandit highlights and Fari AST migration candidates from SQLite.
	if o.cfg.Decisions != nil {
		if bm, _, bErr := o.cfg.Decisions.LoadLatestBanditSnapshot(ctx); bErr == nil && bm != nil {
			res.BanditHighlights = summarizeBandit(bm)
		}
		if cands, cErr := o.cfg.Decisions.ListFariCandidates(ctx, decisions.FariCandidateFilter{MinScore: 60, Limit: 10}); cErr == nil {
			for _, c := range cands {
				res.FariCandidates = append(res.FariCandidates, fmt.Sprintf("%s:%s(%d)", c.FilePath, c.FuncName, c.Score))
			}
		}
	}

	taperEvidenceFP := computeTaperEvidenceFingerprint(taperObs, trustedEnvs, res.FariCandidates, evMeta.settledJoinedHeads)
	res.TaperEvidenceSHA256 = taperEvidenceFP
	evidenceUnchanged := taperEvidenceFP != "" && taperEvidenceFP == o.state.LastTaperEvidenceSHA256 && len(o.state.ResolvedPendingProfiles) == 0
	if len(evMeta.pendingProfiles) > 0 {
		res.PendingEvalHold = true
		for p := range evMeta.pendingProfiles {
			res.PendingEvalHoldProfiles = append(res.PendingEvalHoldProfiles, p)
		}
		sort.Strings(res.PendingEvalHoldProfiles)
	}

	// 6. Compute bounded deterministic proposals across audited per-profile live params.
	var taperPS ProposalBundle
	if !evidenceUnchanged {
		taperPS = ProposeBundle(taperCat, taperObs, o.cfg.MinTaperSamples, o.cfg.MinKVSamples)
	} else {
		res.NoopSkipped = true
	}
	canApply := o.cfg.ApplyCooldown <= 0 || o.state.LastApplyUnixMs == 0 ||
		now.Sub(time.UnixMilli(o.state.LastApplyUnixMs)) >= o.cfg.ApplyCooldown

	// 7. Invoke pluggable LLM trigger when actionable unresolved signals exceed threshold
	// and evidence has changed without an active global pending-eval hold.
	unresolved := countUnresolvedSignals(trustedEnvs, res.FariCandidates)
	canLLM := !evidenceUnchanged && !evMeta.pendingProfiles["*"] && o.cfg.Trigger != nil &&
		(o.cfg.LLMCooldown <= 0 || o.state.LastLLMUnixMs == 0 || now.Sub(time.UnixMilli(o.state.LastLLMUnixMs)) >= o.cfg.LLMCooldown)
	if canLLM && (unresolved >= o.cfg.MinLLMTriggerEvents || len(res.FariCandidates) >= o.cfg.MinLLMTriggerEvents) {
		excerpt := ""
		if res.EventsFariPath != "" {
			if raw, rErr := os.ReadFile(res.EventsFariPath); rErr == nil {
				if len(raw) > maxBriefFariBytes {
					raw = raw[:maxBriefFariBytes]
				}
				excerpt = string(raw)
			}
		}
		brief := Brief{
			BanditHighlights:  res.BanditHighlights,
			FariCandidates:    res.FariCandidates,
			SignalCounts:      signalCounts,
			Reason:            reason,
			EventsFariSHA256:  res.EventsFariSHA256,
			EventsFariExcerpt: excerpt,
			ActionableCount:   res.ActionableEvents,
			TaperSamples:      res.TaperObservations,
			GuideSamples:      res.GuideObservations,
			UnresolvedCount:   unresolved,
			GeneratedAtUnixMs: nowMs,
		}
		sug, tErr := o.cfg.Trigger.Trigger(ctx, brief)
		o.state.LastLLMUnixMs = nowMs
		if tErr == nil {
			res.LLMTriggered = true
			res.TriggerSummary = sug.Summary
			mergeValidatedSuggestion(taperCat, &taperPS, sug)
			o.emitEvent("llm_triggered", "ok", "", map[string]string{"trigger": o.cfg.Trigger.Name()}, map[string]int64{
				"unresolved": int64(unresolved),
				"patches":    int64(len(sug.Params) + len(sug.Rules) + len(sug.Pairs)),
			})
		} else {
			res.TriggerSummary = "error:" + tErr.Error()
			o.emitEvent("llm_triggered", "error", "", map[string]string{"trigger": o.cfg.Trigger.Name()}, nil)
		}
	}

	// Filter proposals through per-profile fresh-outcome watermarks and pending-eval holds.
	eligibleProfiles, heldByPending := o.filterProposalsByWatermarkAndHold(&taperPS, evMeta)
	if heldByPending {
		res.PendingEvalHold = true
	}

	// 8. Export candidate `.fari` files and auto-apply when bounds, watermarks & cooldown permit.
	candDir := filepath.Join(o.stateDir(), "candidates", "latest")
	taperActionableChanges := false
	var taperBuildErr error
	var appliedTaperProfiles map[string]bool
	if taperPS.HasChanges() && !evidenceUnchanged {
		ov, changed, bErr := BuildBundleOverlay(taperCat, existingTaperOv, taperPS)
		taperBuildErr = bErr
		if bErr == nil && len(changed) > 0 && bundleOverlayHasEffectiveDiff(existingTaperOv, ov, changed) {
			taperActionableChanges = true
			_ = modeltaper.ExportFariDir(filepath.Join(candDir, "tapers"), ov)
			res.CandidatesDir = candDir
			res.TaperChanged = changed
			if o.cfg.AutoApply && canApply && o.cfg.TaperOverlayPath != "" {
				entry, merged, aErr := modeltaper.ApplyOverlay(o.cfg.TaperOverlayPath, ov, changed, "policyopt", reason)
				if aErr == nil {
					if o.cfg.ActivateLive {
						modeltaper.SetActive(merged)
					}
					res.TaperApplied = true
					res.TaperSnapshotSeq = entry.Seq
					appliedTaperProfiles = make(map[string]bool, len(changed))
					for _, p := range changed {
						appliedTaperProfiles[p] = true
					}
					applyAt := o.cfg.Now()
					applyMs := applyAt.UnixMilli()
					o.state.LastApplyUnixMs = applyMs
					o.state.LastTaperApplySeq = entry.Seq
					o.state.LastTaperApplyUnixMs = applyMs
					o.state.LastTaperApplyUnixNs = applyAt.UnixNano()
					o.state.LastTaperBaselineGen1 = baselineGen1Rate(taperObs)
					o.updateProfileWatermarksLocked(entry.Seq, evMeta, changed)
					o.emitEvent("taper_overlay_applied", "ok", entry.BundleSHA256,
						map[string]string{"changed": strings.Join(changed, ",")},
						map[string]int64{"seq": int64(entry.Seq), "changed_count": int64(len(changed))})
				}
			}
		}
	}
	o.reconcileResolvedPendingLocked(evMeta, o.cfg.AutoApply && canApply, taperBuildErr == nil, taperActionableChanges, res.TaperApplied, appliedTaperProfiles)
	if res.TaperApplied {
		if len(evMeta.pendingProfiles) == 0 && len(o.state.ResolvedPendingProfiles) == 0 {
			o.state.LastTaperEvidenceSHA256 = taperEvidenceFP
		}
	} else if o.cfg.AutoApply && canApply && taperBuildErr == nil && !taperActionableChanges && !evidenceUnchanged && !res.PendingEvalHold && len(o.state.ResolvedPendingProfiles) == 0 &&
		((len(eligibleProfiles) == 0 && len(taperObs) > 0) || taperEvidenceFP != "") {
		// Evidence produced no overlay diff and no pending hold; record fingerprint to avoid redundant recomputes.
		o.state.LastTaperEvidenceSHA256 = taperEvidenceFP
	}

	guideEvidenceFP := computeGuideEvidenceFingerprint(guideRows)
	guideUnchanged := guideEvidenceFP != "" && guideEvidenceFP == o.state.LastGuideEvidenceSHA256
	if len(guideRows) > 0 && !guideUnchanged {
		gOv, gChanged, gErr := guideCat.BuildScoreOverlay(existingGuideOv, guideRows)
		if gErr == nil && len(gChanged) > 0 && guideOverlayHasEffectiveDiff(existingGuideOv, gOv, gChanged) {
			_ = modelguide.ExportFariDir(filepath.Join(candDir, "guides"), gOv)
			res.CandidatesDir = candDir
			res.GuideChanged = gChanged
			if o.cfg.AutoApply && canApply && o.cfg.GuideOverlayPath != "" {
				entry, merged, aErr := modelguide.ApplyOverlay(o.cfg.GuideOverlayPath, gOv, gChanged, "policyopt", reason)
				if aErr == nil {
					if o.cfg.ActivateLive {
						modelguide.SetActive(merged)
					}
					res.GuideApplied = true
					res.GuideSnapshotSeq = entry.Seq
					o.state.LastApplyUnixMs = nowMs
					o.state.LastGuideEvidenceSHA256 = guideEvidenceFP
					o.emitEvent("guide_overlay_applied", "ok", entry.BundleSHA256,
						map[string]string{"changed": strings.Join(gChanged, ",")},
						map[string]int64{"seq": int64(entry.Seq), "changed_count": int64(len(gChanged))})
				}
			}
		} else if o.cfg.AutoApply && canApply {
			o.state.LastGuideEvidenceSHA256 = guideEvidenceFP
		}
	}

	o.state.PendingHeads = slices.Clone(evMeta.pendingHeads)
	o.state.LastRunUnixMs = nowMs
	o.state.LastRunSummary = fmt.Sprintf("taper_obs=%d task_outcomes=%d switches=%d guide_obs=%d taper_applied=%t guide_applied=%t llm=%t hold=%t noop=%t",
		res.TaperObservations, res.TaperTaskOutcomes, res.TaperSwitchObservations, res.GuideObservations,
		res.TaperApplied, res.GuideApplied, res.LLMTriggered, res.PendingEvalHold, res.NoopSkipped)
	cp := res
	o.lastRes = &cp
	o.saveStateLocked()
	return res, nil
}

func (o *Optimizer) checkAndRollbackRegressionLocked(ctx context.Context, now time.Time, _ *RunResult) (bool, uint64) {
	if o.cfg.Decisions == nil || o.cfg.TaperOverlayPath == "" || (o.state.LastTaperApplyUnixMs <= 0 && o.state.LastTaperApplyUnixNs <= 0) {
		return false, 0
	}
	applyNs := o.state.LastTaperApplyUnixNs
	if applyNs <= 0 {
		// Legacy ms-only state: treat the entire apply millisecond as pre-apply so
		// same-millisecond pre-apply trials cannot trigger a false rollback.
		applyNs = (o.state.LastTaperApplyUnixMs+1)*int64(time.Millisecond) - 1
	}
	trials, err := o.cfg.Decisions.ListTaperTrials(ctx, decisions.TaperExperimentFilter{})
	if err != nil {
		return false, 0
	}
	var total, gen1 int
	for _, tr := range trials {
		status := strings.ToLower(strings.TrimSpace(tr.OutcomeStatus))
		if status == "incomplete" || status == "pending" ||
			status == "skip" || status == "skipped" ||
			status == "cancel" || status == "cancelled" ||
			status == "supersede" || status == "superseded" {
			continue
		}
		if status == "" && !tr.Accepted && !tr.Gen1Accepted && tr.CompletedAt.IsZero() && tr.DurationMs == 0 && tr.TotalModelCalls == 0 {
			continue
		}
		if !trialExposedAfterApply(tr, applyNs) {
			continue
		}
		total++
		if tr.Gen1Accepted {
			gen1++
		}
	}
	if total < o.cfg.RegressionMinSample {
		return false, 0
	}
	curRate := float64(gen1) / float64(total)
	if o.state.LastTaperBaselineGen1-curRate < o.cfg.RegressionDropPP {
		return false, 0
	}
	reason := fmt.Sprintf("auto-rollback: gen1 acceptance dropped %.1fpp (%.1f%% -> %.1f%%, n=%d)",
		(o.state.LastTaperBaselineGen1-curRate)*100, o.state.LastTaperBaselineGen1*100, curRate*100, total)
	entry, merged, err := modeltaper.RollbackOverlay(o.cfg.TaperOverlayPath, 0, "policyopt", reason)
	if err != nil {
		return false, 0
	}
	if o.cfg.ActivateLive {
		modeltaper.SetActive(merged)
	}
	o.state.LastApplyUnixMs = now.UnixMilli()
	o.emitEvent("optimizer_rollback", "rollback", entry.BundleSHA256,
		map[string]string{"surface": "model_taper"},
		map[string]int64{"seq": int64(entry.Seq), "samples": int64(total)})
	return true, entry.Seq
}

// trialExposedAfterApply reports whether tr has verifiable exposure strictly after
// applyNs. Late-completing trials that started or were created before applyNs are
// retained for learning but excluded from the post-apply regression rollback cohort.
func trialExposedAfterApply(tr decisions.TaperTrial, applyNs int64) bool {
	if applyNs <= 0 || (tr.StartedAt.IsZero() && tr.CreatedAt.IsZero()) {
		return false
	}
	if !tr.StartedAt.IsZero() && tr.StartedAt.UnixNano() <= applyNs {
		return false
	}
	if !tr.CreatedAt.IsZero() && tr.CreatedAt.UnixNano() <= applyNs {
		return false
	}
	if !tr.CompletedAt.IsZero() {
		if tr.CompletedAt.UnixNano() <= applyNs {
			return false
		}
		// Production flush paths can stamp CreatedAt at or just after CompletedAt; when StartedAt
		// is omitted, reconstruct start time from DurationMs so pre-apply spans cannot leak in.
		if tr.StartedAt.IsZero() && tr.DurationMs > 0 && !tr.CreatedAt.Before(tr.CompletedAt) {
			if tr.CompletedAt.UnixNano()-tr.DurationMs*int64(time.Millisecond) <= applyNs {
				return false
			}
		}
	}
	for _, sw := range tr.Switches {
		if !sw.At.IsZero() && sw.At.UnixNano() <= applyNs {
			return false
		}
	}
	return true
}

func (o *Optimizer) emitEvent(action, outcome, policyDigest string, attrs map[string]string, metrics map[string]int64) {
	if o.cfg.Events == nil {
		return
	}
	_, _ = o.cfg.Events.Append(codevents.Record{
		Attrs:            attrs,
		Metrics:          metrics,
		Component:        "optimizer",
		Kind:             "policy",
		Action:           action,
		Outcome:          outcome,
		CodifyTarget:     codevents.TargetOptimizer,
		PolicyDigest:     policyDigest,
		Origin:           "local",
		ObservedAtUnixMs: o.cfg.Now().UnixMilli(),
		Count:            1,
	})
}

func loadTaperCatalog(overlayPath string) (*modeltaper.Catalog, *policy.Bundle, error) {
	base, err := modeltaper.BuiltinCatalog()
	if err != nil {
		return nil, nil, err
	}
	ov, exists, err := modeltaper.LoadOverlayBundle(overlayPath)
	if err != nil {
		return nil, nil, err
	}
	if !exists || ov == nil {
		return base, nil, nil
	}
	merged, err := base.WithOverlayBundle(*ov)
	if err != nil {
		return nil, nil, err
	}
	return merged, ov, nil
}

func loadGuideCatalog(overlayPath string) (*modelguide.Catalog, *guidepolicy.Bundle, error) {
	base, err := modelguide.BuiltinCatalog()
	if err != nil {
		return nil, nil, err
	}
	ov, exists, err := modelguide.LoadOverlayBundle(overlayPath)
	if err != nil {
		return nil, nil, err
	}
	if !exists || ov == nil {
		return base, nil, nil
	}
	raw, err := os.ReadFile(overlayPath)
	if err != nil {
		return nil, nil, err
	}
	merged, err := base.WithOverlay(raw)
	if err != nil {
		return nil, nil, err
	}
	return merged, ov, nil
}

type evidenceMeta struct {
	pendingProfiles    map[string]bool
	pendingHeads       []string
	maxOutcomeUnixMs   map[string]int64
	profileFPs         map[string]string
	settledJoinedHeads []string
	joinedByProfile    map[string][]string
}

func collectTaperObservations(ctx context.Context, swarmsDir string, cat *modeltaper.Catalog, decStore *decisions.Store, trustedEnvs []codevents.Envelope) []modeltaper.Observation {
	obs, _, _, _ := collectTaperEvidence(ctx, swarmsDir, cat, decStore, trustedEnvs, time.Now().UTC())
	return obs
}

func collectTaperEvidence(
	ctx context.Context,
	swarmsDir string,
	cat *modeltaper.Catalog,
	decStore *decisions.Store,
	trustedEnvs []codevents.Envelope,
	now time.Time,
) ([]modeltaper.Observation, int, int, evidenceMeta) {
	var (
		out         []modeltaper.Observation
		taskCount   int
		switchCount int
	)
	meta := evidenceMeta{
		pendingProfiles:  make(map[string]bool),
		maxOutcomeUnixMs: make(map[string]int64),
		profileFPs:       make(map[string]string),
		joinedByProfile:  make(map[string][]string),
	}
	recordMaxTs := func(prof string, tsMs int64) {
		if prof != "" && tsMs > meta.maxOutcomeUnixMs[prof] {
			meta.maxOutcomeUnixMs[prof] = tsMs
		}
	}

	if swarmsDir != "" {
		_ = modeltaper.WalkEvidence(swarmsDir, "", func(o modeltaper.Observation) error {
			out = append(out, o)
			switch {
			case o.ObservationKind == modeltaper.ObservationKindSwitch:
				switchCount++
			case o.ObservationKind != modeltaper.ObservationKindKV && o.Outcome != modeltaper.ObservationKindKV:
				taskCount++
			}
			recordMaxTs(o.Profile, o.ObservedAtUnixMs)
			return nil
		})
	}
	for _, env := range trustedEnvs {
		r := env.Record
		if r.Action != "kv_cache_observed" && r.Action != "kv_observed" {
			continue
		}
		pair := strings.TrimSpace(r.Attrs["pair"])
		if !policy.ValidPair(pair) {
			continue
		}
		if r.Attrs["cache_cold"] == "true" {
			continue
		}
		var preserved bool
		switch r.Outcome {
		case "preserve", "preserved", "hit":
			preserved = true
		case "bust", "busted", "miss":
			preserved = false
		default:
			continue
		}
		from, _, _ := strings.Cut(pair, "->")
		prof := matchTrialProfile(cat, from, "", "")
		if p := r.Attrs["profile"]; p != "" && policy.ValidID(p) {
			prof = p
		}
		catName := r.Attrs["category"]
		if catName != "thinking_effort" && catName != "model_tier" {
			catName = "model_tier"
		}
		aid := env.Author.ID()
		if len(aid) > 12 {
			aid = aid[:12]
		}
		out = append(out, modeltaper.Observation{
			CachePreserved:   &preserved,
			Head:             fmt.Sprintf("ev-%s-%d", aid, r.Seq),
			Profile:          prof,
			ObservationKind:  modeltaper.ObservationKindKV,
			Action:           "kv_probe",
			Pair:             pair,
			Outcome:          modeltaper.ObservationKindKV,
			ObservedAtUnixMs: r.ObservedAtUnixMs,
			State: policy.State{
				Direction:    "down",
				Category:     catName,
				ContextBin:   "medium",
				CacheState:   "warm",
				RemainingBin: "medium",
			},
			Completed: true,
		})
		recordMaxTs(prof, r.ObservedAtUnixMs)
	}

	trialProfileBySwarmTask := make(map[string]string)
	if decStore != nil {
		if trials, err := decStore.ListTaperTrials(ctx, decisions.TaperExperimentFilter{}); err == nil {
			for idx, tr := range trials {
				prof := matchTrialProfile(cat, tr.InitialModel, tr.CheckpointGroup, tr.FinalModel)
				if tr.SwarmID != "" && tr.TaskName != "" && prof != "default" {
					trialProfileBySwarmTask[tr.SwarmID+":"+tr.TaskName] = prof
				}
				if prof == "default" {
					continue
				}
				if strings.EqualFold(strings.TrimSpace(tr.OutcomeStatus), "pending") {
					meta.pendingProfiles[prof] = true
					meta.pendingHeads = append(meta.pendingHeads, prof+"|trial:"+tr.TrialID)
					continue
				}
				catName := tr.Category
				if catName != "thinking_effort" && catName != "model_tier" {
					catName = "model_tier"
				}
				trialKey := tr.TrialID
				if trialKey == "" {
					trialKey = fmt.Sprintf("%s:%s:%d", tr.SwarmID, tr.TaskName, idx)
				}
				completed, outcome, accepted := normalizeTrialOutcome(tr)
				trialTs := trialTimestampMs(tr)
				recordMaxTs(prof, trialTs)

				costValid := isTrialCostValid(tr)
				costUSD := 0.0
				if costValid {
					costUSD = tr.CostEstimateUSD
				}

				hasDownSwitch := false
				hasUpSwitch := false
				hasSingleJump := false
				firstDownCold := false
				firstUpCold := false
				var taskCtxTokens int64
				if tr.TotalModelCalls > 0 && tr.InputTokens > 0 {
					taskCtxTokens = tr.InputTokens / int64(tr.TotalModelCalls)
				}

				for swIdx, sw := range tr.Switches {
					dir, switchKind, swAction := deriveSwitchDirectionAndKind(cat, sw, catName, tr.CheckpointGroup)
					if swIdx == 0 && sw.ContextTokens > 0 {
						taskCtxTokens = sw.ContextTokens
					}
					switch dir {
					case "down":
						if !hasDownSwitch {
							firstDownCold = sw.CacheColdBefore
						}
						hasDownSwitch = true
						if swAction == policy.ActionSingleJump {
							hasSingleJump = true
						}
					case "up":
						if !hasUpSwitch {
							firstUpCold = sw.CacheColdBefore
						}
						hasUpSwitch = true
					}
					swProf := matchTrialProfile(cat, sw.FromModel, tr.CheckpointGroup, tr.InitialModel)
					if swProf == "default" {
						swProf = prof
					}
					swTs := trialTs
					if !sw.At.IsZero() {
						swTs = sw.At.UnixMilli()
					}
					out = append(out, modeltaper.Observation{
						CachePreserved:   sw.CachePreserved,
						Head:             fmt.Sprintf("trial-switch-%s-%d", trialKey, swIdx),
						Profile:          swProf,
						ObservationKind:  modeltaper.ObservationKindSwitch,
						SwitchKind:       switchKind,
						Action:           swAction,
						Pair:             policy.NormalizePair(sw.FromModel, sw.ToModel),
						Outcome:          outcome,
						ObservedAtUnixMs: swTs,
						State: policy.State{
							Direction:    dir,
							Category:     catName,
							ContextBin:   policy.BinContext(sw.ContextTokens),
							CacheState:   policy.BinCacheState(sw.CacheColdBefore),
							RemainingBin: policy.BinRemaining(max(1, tr.TotalModelCalls-sw.ModelCalls)),
						},
						ContextTokens: sw.ContextTokens,
						Generation:    uint64(max(1, tr.Generation)),
						Accepted:      accepted,
						Gen1Accepted:  tr.Gen1Accepted,
						Completed:     completed,
					})
					switchCount++
				}

				taskDir := "down"
				taskAction := policy.ActionKeep
				taskCacheState := "cold"
				switch {
				case len(tr.Switches) == 0:
					taskDir = "down"
					taskAction = policy.ActionKeep
					taskCacheState = "cold"
				case hasDownSwitch:
					taskDir = "down"
					if hasSingleJump {
						taskAction = policy.ActionSingleJump
					} else {
						taskAction = policy.ActionStep
					}
					taskCacheState = policy.BinCacheState(firstDownCold)
				case hasUpSwitch:
					taskDir = "up"
					taskAction = policy.ActionEscalate
					taskCacheState = policy.BinCacheState(firstUpCold)
				default:
					taskDir = "down"
					taskAction = policy.ActionKeep
					taskCacheState = "cold"
				}

				out = append(out, modeltaper.Observation{
					Head:             "trial-task-" + trialKey,
					Profile:          prof,
					ObservationKind:  modeltaper.ObservationKindTaskOutcome,
					Action:           taskAction,
					Outcome:          outcome,
					ObservedAtUnixMs: trialTs,
					State: policy.State{
						Direction:    taskDir,
						Category:     catName,
						ContextBin:   policy.BinContext(taskCtxTokens),
						CacheState:   taskCacheState,
						RemainingBin: policy.BinRemaining(max(1, tr.TotalModelCalls)),
					},
					CostUSD:         costUSD,
					ContextTokens:   taskCtxTokens,
					Generation:      uint64(max(1, tr.Generation)),
					EscalationCount: tr.EscalationCount,
					DissentCount:    tr.DissentCount,
					Accepted:        accepted,
					Gen1Accepted:    tr.Gen1Accepted,
					Completed:       completed,
					CostValid:       costValid,
					SavingsValid:    false,
				})
				taskCount++
			}
		}

		if evals, err := decStore.ListJoinedEvaluations(ctx, decisions.ScorecardFilter{}); err == nil {
			for _, je := range evals {
				if je.Observation.Hook != decisions.HookModelTaper && je.Observation.Hook != decisions.HookTaskStartRouter {
					continue
				}
				if je.Observation.Blocked || strings.TrimSpace(je.Observation.ErrorText) != "" {
					continue
				}
				prof := resolveEvalProfile(cat, je.Observation, trialProfileBySwarmTask)
				isPending := je.Outcome == nil || (je.Outcome.ActualLabel == "" && je.Outcome.OutcomeSuccess == nil)
				if isPending {
					if je.Observation.CreatedAt.IsZero() || now.Sub(je.Observation.CreatedAt) <= pendingEvalMaxAge {
						if prof == "" {
							prof = "*"
						}
						meta.pendingProfiles[prof] = true
						meta.pendingHeads = append(meta.pendingHeads, prof+"|eval:"+je.Observation.DecisionID)
					}
					continue
				}
				outTs := je.Outcome.CreatedAt.UnixMilli()
				if prof != "" && prof != "default" {
					recordMaxTs(prof, outTs)
					entry := fmt.Sprintf("%s:%s:%s:%d", je.Observation.DecisionID, je.Outcome.ActualLabel, formatOptBool(je.Outcome.OutcomeSuccess), outTs)
					meta.joinedByProfile[prof] = append(meta.joinedByProfile[prof], entry)
					meta.settledJoinedHeads = append(meta.settledJoinedHeads, prof+":"+entry)
				} else {
					entry := fmt.Sprintf("%s:%s:%s:%d", je.Observation.DecisionID, je.Outcome.ActualLabel, formatOptBool(je.Outcome.OutcomeSuccess), outTs)
					meta.settledJoinedHeads = append(meta.settledJoinedHeads, entry)
				}
			}
		}
	}

	sort.Strings(meta.pendingHeads)
	sort.Strings(meta.settledJoinedHeads)
	byProfObs := make(map[string][]modeltaper.Observation)
	for _, o := range out {
		if o.Profile != "" && o.Profile != "default" {
			byProfObs[o.Profile] = append(byProfObs[o.Profile], o)
		}
	}
	for prof, pObs := range byProfObs {
		joined := meta.joinedByProfile[prof]
		sort.Strings(joined)
		meta.profileFPs[prof] = computeTaperEvidenceFingerprint(pObs, nil, nil, joined)
	}
	return out, taskCount, switchCount, meta
}

func summarizeBandit(bm *decisions.BanditModel) []string {
	if bm == nil {
		return nil
	}
	raw, err := json.Marshal(bm)
	if err != nil {
		return nil
	}
	var view struct {
		Experiments map[string]*decisions.BanditExperimentState `json:"experiments"`
	}
	if err := json.Unmarshal(raw, &view); err != nil {
		return nil
	}
	ids := make([]string, 0, len(view.Experiments))
	for id := range view.Experiments {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var out []string
	for _, id := range ids {
		exp := view.Experiments[id]
		if exp == nil || exp.Control.Count+exp.Treatment.Count == 0 {
			continue
		}
		out = append(out, fmt.Sprintf("%s:ctrl=%d(%.3f) treat=%d(%.3f)",
			id, exp.Control.Count, exp.Control.MeanReward, exp.Treatment.Count, exp.Treatment.MeanReward))
	}
	return out
}

func countUnresolvedSignals(envs []codevents.Envelope, fariCands []string) int {
	n := len(fariCands)
	for _, env := range envs {
		r := env.Record
		if r.Component == "quota" && strings.Contains(r.Action, "overshoot") {
			n++
		} else if r.Outcome == "error" || r.Outcome == "reject" || r.Outcome == "dissent" || r.Outcome == "bust" {
			n++
		}
	}
	return n
}

func baselineGen1Rate(obs []modeltaper.Observation) float64 {
	var total, gen1 int
	for _, o := range obs {
		if !o.Completed || o.Outcome == modeltaper.ObservationKindKV ||
			o.ObservationKind == modeltaper.ObservationKindKV ||
			o.ObservationKind == modeltaper.ObservationKindSwitch {
			continue
		}
		total++
		if o.Gen1Accepted {
			gen1++
		}
	}
	if total == 0 {
		return 0.90
	}
	return float64(gen1) / float64(total)
}

func mergeValidatedSuggestion(cat *modeltaper.Catalog, ps *ProposalBundle, sug Suggestion) {
	for _, pm := range sug.Params {
		if !AllowsLiveProfileMutation(pm.Profile, pm.Key) {
			continue
		}
		t, ok := cat.Get(pm.Profile)
		if !ok {
			continue
		}
		curRaw, ok := t.Params.Get(pm.Key)
		if !ok {
			continue
		}
		targetRaw := strings.TrimSpace(pm.RawValue)
		if targetRaw == "" {
			if _, isInt := intParamBounds(t.Params, pm.Key); isInt {
				targetRaw = strconv.Itoa(pm.Value)
			} else if curRaw == "true" || curRaw == "false" {
				targetRaw = strconv.FormatBool(pm.Value != 0)
			} else {
				continue
			}
		}
		updated, changed, err := applyBoundedParamChange(t.Params, pm.Key, targetRaw)
		if err != nil || !changed {
			continue
		}
		newRaw, _ := updated.Get(pm.Key)
		ps.Params = append(ps.Params, ParamProposal{
			Profile:  pm.Profile,
			Key:      pm.Key,
			OldValue: curRaw,
			NewValue: newRaw,
			Reason:   pm.Reason,
		})
	}
	for _, rl := range sug.Rules {
		if rl.Profile == "default" || !policy.ValidID(rl.Profile) || !rl.State.Valid() || rl.State.Direction != "down" {
			continue
		}
		if _, ok := cat.Get(rl.Profile); !ok {
			continue
		}
		act := rl.Action
		ps.Rules = append(ps.Rules, modeltaper.Replay{
			Profile:         rl.Profile,
			State:           rl.State,
			SuggestedAction: &act,
			SuggestedReason: rl.Reason,
		})
	}
	for _, pr := range sug.Pairs {
		if pr.Profile == "default" || !policy.ValidID(pr.Profile) || !policy.ValidPair(pr.Pair) {
			continue
		}
		if _, ok := cat.Get(pr.Profile); !ok {
			continue
		}
		st := pr.Status
		if st != policy.KVPreserve && st != policy.KVBust {
			continue
		}
		ps.Pairs = append(ps.Pairs, modeltaper.PairReplay{
			Profile:         pr.Profile,
			Pair:            pr.Pair,
			SuggestedStatus: &st,
			SuggestedReason: pr.Reason,
		})
	}
}

func normalizeTrialOutcome(tr decisions.TaperTrial) (completed bool, outcome string, accepted bool) {
	status := strings.ToLower(strings.TrimSpace(tr.OutcomeStatus))
	accepted = tr.Accepted || tr.Gen1Accepted
	switch status {
	case "incomplete", "skip", "skipped", "cancel", "cancelled", "supersede", "superseded":
		return false, "incomplete", false
	case "accept", "accepted":
		return true, "accept", true
	case "reject", "rejected":
		return true, "reject", false
	default:
		if accepted {
			return true, "accept", true
		}
		return true, "reject", false
	}
}

func trialTimestampMs(tr decisions.TaperTrial) int64 {
	var best int64
	if !tr.CompletedAt.IsZero() {
		best = max(best, tr.CompletedAt.UnixMilli())
	}
	if !tr.CreatedAt.IsZero() {
		best = max(best, tr.CreatedAt.UnixMilli())
	}
	for _, sw := range tr.Switches {
		if !sw.At.IsZero() {
			best = max(best, sw.At.UnixMilli())
		}
	}
	return best
}

func resolveEvalProfile(cat *modeltaper.Catalog, obs decisions.Observation, trialProfiles map[string]string) string {
	if obs.SwarmID != "" && obs.TaskName != "" {
		if p := trialProfiles[obs.SwarmID+":"+obs.TaskName]; p != "" {
			return p
		}
	}
	var cands []string
	if m := strings.TrimSpace(obs.Model); m != "" && !strings.HasPrefix(strings.ToLower(m), "cogitamus") {
		cands = append(cands, m)
	}
	if n := strings.TrimSpace(obs.NodeID); n != "" {
		cands = append(cands, n)
	}
	if p := strings.TrimSpace(obs.PredictedLabel); p != "" {
		cands = append(cands, p)
	}
	if len(cands) > 0 {
		if prof := matchTrialProfile(cat, cands...); prof != "default" {
			return prof
		}
	}
	return ""
}

func formatOptBool(b *bool) string {
	if b == nil {
		return "nil"
	}
	if *b {
		return "1"
	}
	return "0"
}

func computeTaperEvidenceFingerprint(obs []modeltaper.Observation, trustedEnvs []codevents.Envelope, fariCandidates, joinedHeads []string) string {
	h := sha256.New()
	h.Write([]byte("nectere.policyopt.taper.evidence.v1\x00"))

	obsLines := make([]string, 0, len(obs))
	for _, o := range obs {
		obsLines = append(obsLines, fmt.Sprintf(
			"%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%t|%t|%t|%t|%t|%.8f|%.8f|%d|%d|%d|%d|%d|%d",
			o.Head, o.Profile, o.ObservationKind, o.SwitchKind, o.Action, o.Pair, o.Outcome,
			o.State.Key(), o.Revision, formatOptBool(o.CachePreserved),
			o.Accepted, o.Gen1Accepted, o.Completed, o.CostValid, o.SavingsValid,
			o.CostUSD, o.SavedUSD, o.EscalationCount, o.DissentCount,
			o.ContextTokens, o.Generation, o.ObservedAtUnixMs, o.RemainingCalls,
		))
	}
	sort.Strings(obsLines)
	for _, l := range obsLines {
		h.Write([]byte("O:"))
		h.Write([]byte(l))
		h.Write([]byte{'\n'})
	}

	envLines := make([]string, 0, len(trustedEnvs))
	for _, env := range trustedEnvs {
		r := env.Record
		var attrPairs []string
		for k, v := range r.Attrs {
			attrPairs = append(attrPairs, k+"="+v)
		}
		sort.Strings(attrPairs)
		var metricPairs []string
		for k, v := range r.Metrics {
			metricPairs = append(metricPairs, fmt.Sprintf("%s=%d", k, v))
		}
		sort.Strings(metricPairs)
		envLines = append(envLines, fmt.Sprintf("%s|%d|%s|%s|%s|%s|%d|%d|%s|%s",
			env.Author.ID(), r.Seq, r.Component, r.Kind, r.Action, r.Outcome,
			r.Count, r.ObservedAtUnixMs, strings.Join(attrPairs, ","), strings.Join(metricPairs, ",")))
	}
	sort.Strings(envLines)
	for _, l := range envLines {
		h.Write([]byte("E:"))
		h.Write([]byte(l))
		h.Write([]byte{'\n'})
	}

	sortedCands := slices.Clone(fariCandidates)
	sort.Strings(sortedCands)
	for _, c := range sortedCands {
		h.Write([]byte("C:"))
		h.Write([]byte(c))
		h.Write([]byte{'\n'})
	}

	sortedJoined := slices.Clone(joinedHeads)
	sort.Strings(sortedJoined)
	for _, j := range sortedJoined {
		h.Write([]byte("J:"))
		h.Write([]byte(j))
		h.Write([]byte{'\n'})
	}

	return hex.EncodeToString(h.Sum(nil))
}

func computeGuideEvidenceFingerprint(rows []modelguide.Replay) string {
	if len(rows) == 0 {
		return ""
	}
	lines := make([]string, 0, len(rows))
	for _, r := range rows {
		sug := "nil"
		if r.SuggestedScore != nil {
			sug = strconv.Itoa(*r.SuggestedScore)
		}
		lines = append(lines, fmt.Sprintf("%s|%s|%s|%d|%d|%d|%d|%d|%d|%s",
			r.Guide, r.Revision, r.Work.Key(), r.OriginalScore, r.Accepted, r.Rejected, r.Excluded, r.Approvals, r.Dissents, sug))
	}
	sort.Strings(lines)
	h := sha256.New()
	h.Write([]byte("nectere.policyopt.guide.evidence.v1\x00"))
	for _, l := range lines {
		h.Write([]byte(l))
		h.Write([]byte{'\n'})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func computeNewlyResolvedPending(prevPendingHeads, curPendingHeads []string) (map[string]bool, bool) {
	if len(prevPendingHeads) == 0 {
		return nil, false
	}
	pendingNow := make(map[string]bool, len(curPendingHeads))
	for _, h := range curPendingHeads {
		pendingNow[h] = true
	}
	var byProf map[string]bool
	wildcard := false
	for _, prev := range prevPendingHeads {
		if pendingNow[prev] {
			continue
		}
		if prof, _, ok := strings.Cut(prev, "|"); ok && prof != "" && prof != "*" {
			if byProf == nil {
				byProf = make(map[string]bool)
			}
			byProf[prof] = true
		} else {
			wildcard = true
		}
	}
	return byProf, wildcard
}

func (o *Optimizer) reconcileResolvedPendingLocked(meta evidenceMeta, applyPermitted, buildOK, actionable, applied bool, appliedProfiles map[string]bool) {
	if newlyProf, newlyWildcard := computeNewlyResolvedPending(o.state.PendingHeads, meta.pendingHeads); len(newlyProf) > 0 || newlyWildcard {
		if o.state.ResolvedPendingProfiles == nil {
			o.state.ResolvedPendingProfiles = make(map[string]bool)
		}
		for p := range newlyProf {
			o.state.ResolvedPendingProfiles[p] = true
		}
		if newlyWildcard {
			o.state.ResolvedPendingProfiles["*"] = true
		}
	}
	if applyPermitted && buildOK && (!actionable || applied) {
		for p := range o.state.ResolvedPendingProfiles {
			if appliedProfiles[p] {
				delete(o.state.ResolvedPendingProfiles, p)
				continue
			}
			if p == "*" {
				if len(meta.pendingProfiles) == 0 {
					delete(o.state.ResolvedPendingProfiles, p)
				}
				continue
			}
			if !meta.pendingProfiles["*"] && !meta.pendingProfiles[p] {
				delete(o.state.ResolvedPendingProfiles, p)
			}
		}
		if len(o.state.ResolvedPendingProfiles) == 0 {
			o.state.ResolvedPendingProfiles = nil
		}
	}
}

func (o *Optimizer) filterProposalsByWatermarkAndHold(ps *ProposalBundle, meta evidenceMeta) (eligible map[string]bool, heldByPending bool) {
	eligible = make(map[string]bool)
	if ps == nil {
		return eligible, false
	}

	// Detect per-profile pending heads that transitioned to settled (either in this pass
	// or previously during cooldown/unapplied runs) without leaking across unrelated profiles.
	resolvedPendingByProf, resolvedPendingWildcard := computeNewlyResolvedPending(o.state.PendingHeads, meta.pendingHeads)
	if resolvedPendingByProf == nil {
		resolvedPendingByProf = make(map[string]bool)
	}
	for prof, ok := range o.state.ResolvedPendingProfiles {
		if !ok || prof == "" {
			continue
		}
		if prof == "*" {
			resolvedPendingWildcard = true
		} else {
			resolvedPendingByProf[prof] = true
		}
	}

	checkProfile := func(prof string) bool {
		if prof == "" || prof == "default" {
			return false
		}
		if meta.pendingProfiles["*"] || meta.pendingProfiles[prof] {
			heldByPending = true
			return false
		}
		if wm, hasWM := o.state.ProfileWatermarks[prof]; hasWM {
			curFP := meta.profileFPs[prof]
			if curFP != "" && curFP == wm.EvidenceSHA256 {
				return false
			}
			curMax := meta.maxOutcomeUnixMs[prof]
			resolvedForProf := resolvedPendingByProf[prof] || (resolvedPendingWildcard && curFP != wm.EvidenceSHA256)
			if wm.MaxOutcomeUnixMs > 0 && curMax <= wm.MaxOutcomeUnixMs && !resolvedForProf {
				return false
			}
		}
		eligible[prof] = true
		return true
	}

	rules := make([]modeltaper.Replay, 0, len(ps.Rules))
	for _, r := range ps.Rules {
		if checkProfile(r.Profile) {
			rules = append(rules, r)
		}
	}
	ps.Rules = rules

	pairs := make([]modeltaper.PairReplay, 0, len(ps.Pairs))
	for _, p := range ps.Pairs {
		if checkProfile(p.Profile) {
			pairs = append(pairs, p)
		}
	}
	ps.Pairs = pairs

	params := make([]ParamProposal, 0, len(ps.Params))
	for _, pm := range ps.Params {
		if AllowsLiveProfileMutation(pm.Profile, pm.Key) && checkProfile(pm.Profile) {
			params = append(params, pm)
		}
	}
	ps.Params = params
	return eligible, heldByPending
}

func (o *Optimizer) updateProfileWatermarksLocked(seq uint64, meta evidenceMeta, profiles []string) {
	if o.state.ProfileWatermarks == nil {
		o.state.ProfileWatermarks = make(map[string]profileApplyWatermark)
	}
	targets := profiles
	if len(targets) == 0 {
		for p := range meta.profileFPs {
			targets = append(targets, p)
		}
	}
	for _, prof := range targets {
		if prof == "" || prof == "default" {
			continue
		}
		o.state.ProfileWatermarks[prof] = profileApplyWatermark{
			AppliedSeq:       seq,
			MaxOutcomeUnixMs: meta.maxOutcomeUnixMs[prof],
			EvidenceSHA256:   meta.profileFPs[prof],
		}
	}
}

func bundleOverlayHasEffectiveDiff(existing *policy.Bundle, next policy.Bundle, changed []string) bool {
	if existing == nil {
		return len(changed) > 0
	}
	for _, id := range changed {
		nt, okNext := next.Tapers[id]
		if !okNext {
			continue
		}
		et, okExisting := existing.Tapers[id]
		if !okExisting || et.Digest != nt.Digest || et.Source != nt.Source {
			return true
		}
	}
	return false
}

func guideOverlayHasEffectiveDiff(existing *guidepolicy.Bundle, next guidepolicy.Bundle, changed []string) bool {
	if existing == nil {
		return len(changed) > 0
	}
	for _, id := range changed {
		ng, okNext := next.Guides[id]
		if !okNext {
			continue
		}
		eg, okExisting := existing.Guides[id]
		if !okExisting || eg.Digest != ng.Digest || eg.Source != ng.Source {
			return true
		}
	}
	return false
}
