package policyopt

import (
	"context"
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

// persistedState tracks cooldown timestamps and pre-apply baselines for
// automated post-apply regression rollbacks.
type persistedState struct {
	LastApplyUnixMs       int64   `json:"last_apply_unix_ms,omitempty"`
	LastLLMUnixMs         int64   `json:"last_llm_unix_ms,omitempty"`
	LastTaperApplySeq     uint64  `json:"last_taper_apply_seq,omitempty"`
	LastTaperApplyUnixMs  int64   `json:"last_taper_apply_unix_ms,omitempty"`
	LastTaperBaselineGen1 float64 `json:"last_taper_baseline_gen1,omitempty"`
	LastRunSummary        string  `json:"last_run_summary,omitempty"`
	LastRunUnixMs         int64   `json:"last_run_unix_ms,omitempty"`
}

// RunResult summarizes one RunOnce execution.
type RunResult struct {
	TaperChanged      []string `json:"taper_changed,omitempty"`
	GuideChanged      []string `json:"guide_changed,omitempty"`
	BanditHighlights  []string `json:"bandit_highlights,omitempty"`
	FariCandidates    []string `json:"fari_candidates,omitempty"`
	Reason            string   `json:"reason"`
	EventsFariPath    string   `json:"events_fari_path,omitempty"`
	EventsFariSHA256  string   `json:"events_fari_sha256,omitempty"`
	CandidatesDir     string   `json:"candidates_dir,omitempty"`
	TriggerSummary    string   `json:"trigger_summary,omitempty"`
	TaperSnapshotSeq  uint64   `json:"taper_snapshot_seq,omitempty"`
	GuideSnapshotSeq  uint64   `json:"guide_snapshot_seq,omitempty"`
	RollbackSeq       uint64   `json:"rollback_seq,omitempty"`
	TaperObservations int      `json:"taper_observations"`
	GuideObservations int      `json:"guide_observations"`
	ActionableEvents  int      `json:"actionable_events"`
	RunAtUnixMs       int64    `json:"run_at_unix_ms"`
	TaperApplied      bool     `json:"taper_applied"`
	GuideApplied      bool     `json:"guide_applied"`
	RolledBack        bool     `json:"rolled_back"`
	LLMTriggered      bool     `json:"llm_triggered"`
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
	taperObs := collectTaperObservations(ctx, o.cfg.SwarmsDir, taperCat, o.cfg.Decisions, trustedEnvs)
	res.TaperObservations = len(taperObs)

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
	if o.cfg.AutoApply && o.state.LastTaperApplySeq > 0 && o.state.LastTaperBaselineGen1 > 0 && o.cfg.Decisions != nil {
		if rolled, seq := o.checkAndRollbackRegressionLocked(ctx, now, &res); rolled {
			res.RolledBack = true
			res.RollbackSeq = seq
			o.state.LastTaperApplySeq = 0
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

	// 6. Compute bounded deterministic proposals across all 21 taper params.
	taperPS := ProposeBundle(taperCat, taperObs, o.cfg.MinTaperSamples, o.cfg.MinKVSamples)
	canApply := o.cfg.ApplyCooldown <= 0 || o.state.LastApplyUnixMs == 0 ||
		now.Sub(time.UnixMilli(o.state.LastApplyUnixMs)) >= o.cfg.ApplyCooldown

	// 7. Invoke pluggable LLM trigger when actionable unresolved signals exceed threshold.
	unresolved := countUnresolvedSignals(trustedEnvs, res.FariCandidates)
	canLLM := o.cfg.Trigger != nil && (o.cfg.LLMCooldown <= 0 || o.state.LastLLMUnixMs == 0 ||
		now.Sub(time.UnixMilli(o.state.LastLLMUnixMs)) >= o.cfg.LLMCooldown)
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

	// 8. Export candidate `.fari` files and auto-apply when bounds & cooldown permit.
	candDir := filepath.Join(o.stateDir(), "candidates", "latest")
	if taperPS.HasChanges() {
		ov, changed, bErr := BuildBundleOverlay(taperCat, existingTaperOv, taperPS)
		if bErr == nil && len(changed) > 0 {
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
					o.state.LastApplyUnixMs = nowMs
					o.state.LastTaperApplySeq = entry.Seq
					o.state.LastTaperApplyUnixMs = nowMs
					o.state.LastTaperBaselineGen1 = baselineGen1Rate(taperObs)
					o.emitEvent("taper_overlay_applied", "ok", entry.BundleSHA256,
						map[string]string{"changed": strings.Join(changed, ",")},
						map[string]int64{"seq": int64(entry.Seq), "changed_count": int64(len(changed))})
				}
			}
		}
	}

	if len(guideRows) > 0 {
		gOv, gChanged, gErr := guideCat.BuildScoreOverlay(existingGuideOv, guideRows)
		if gErr == nil && len(gChanged) > 0 {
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
					o.emitEvent("guide_overlay_applied", "ok", entry.BundleSHA256,
						map[string]string{"changed": strings.Join(gChanged, ",")},
						map[string]int64{"seq": int64(entry.Seq), "changed_count": int64(len(gChanged))})
				}
			}
		}
	}

	o.state.LastRunUnixMs = nowMs
	o.state.LastRunSummary = fmt.Sprintf("taper_obs=%d guide_obs=%d taper_applied=%t guide_applied=%t llm=%t",
		res.TaperObservations, res.GuideObservations, res.TaperApplied, res.GuideApplied, res.LLMTriggered)
	cp := res
	o.lastRes = &cp
	o.saveStateLocked()
	return res, nil
}

func (o *Optimizer) checkAndRollbackRegressionLocked(ctx context.Context, now time.Time, _ *RunResult) (bool, uint64) {
	if o.cfg.Decisions == nil || o.cfg.TaperOverlayPath == "" || o.state.LastTaperApplyUnixMs <= 0 {
		return false, 0
	}
	since := time.UnixMilli(o.state.LastTaperApplyUnixMs).UTC()
	trials, err := o.cfg.Decisions.ListTaperTrials(ctx, decisions.TaperExperimentFilter{Since: since, Limit: 500})
	if err != nil || len(trials) < o.cfg.RegressionMinSample {
		return false, 0
	}
	var total, gen1 int
	for _, tr := range trials {
		if tr.OutcomeStatus == "" || tr.OutcomeStatus == "incomplete" {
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

func collectTaperObservations(ctx context.Context, swarmsDir string, cat *modeltaper.Catalog, decStore *decisions.Store, trustedEnvs []codevents.Envelope) []modeltaper.Observation {
	var out []modeltaper.Observation
	if swarmsDir != "" {
		_ = modeltaper.WalkEvidence(swarmsDir, "", func(o modeltaper.Observation) error {
			out = append(out, o)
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
		prof := cat.Match(from)
		if p := r.Attrs["profile"]; p != "" && policy.ValidID(p) {
			prof = p
		}
		catName := r.Attrs["category"]
		if catName != "thinking_effort" && catName != "model_tier" {
			catName = "model_tier"
		}
		out = append(out, modeltaper.Observation{
			CachePreserved: &preserved,
			Head:           fmt.Sprintf("ev-%s-%d", env.Author.ID()[:12], r.Seq),
			Profile:        prof,
			Action:         "kv_probe",
			Pair:           pair,
			Outcome:        "kv_observed",
			State: policy.State{
				Direction:    "down",
				Category:     catName,
				ContextBin:   "medium",
				CacheState:   "warm",
				RemainingBin: "medium",
			},
			Completed: true,
		})
	}
	if decStore != nil {
		if trials, err := decStore.ListTaperTrials(ctx, decisions.TaperExperimentFilter{Limit: 1000}); err == nil {
			for _, tr := range trials {
				prof := cat.Match(tr.InitialModel, tr.CheckpointGroup)
				if prof == "default" {
					continue
				}
				catName := tr.Category
				if catName != "thinking_effort" && catName != "model_tier" {
					catName = "model_tier"
				}
				for idx, sw := range tr.Switches {
					dir := "down"
					if sw.Action == "escalate" {
						dir = "up"
					}
					act := policy.ActionStep
					if sw.IsSingleJump {
						act = policy.ActionSingleJump
					} else if sw.Action == "escalate" {
						act = policy.ActionEscalate
					}
					outcome := "accept"
					if !tr.Accepted {
						outcome = "reject"
					}
					out = append(out, modeltaper.Observation{
						CachePreserved: sw.CachePreserved,
						Head:           fmt.Sprintf("trial-%s-%d", tr.TrialID, idx),
						Profile:        prof,
						Action:         act,
						Pair:           policy.NormalizePair(sw.FromModel, sw.ToModel),
						Outcome:        outcome,
						State: policy.State{
							Direction:    dir,
							Category:     catName,
							ContextBin:   policy.BinContext(sw.ContextTokens),
							CacheState:   policy.BinCacheState(sw.CacheColdBefore),
							RemainingBin: policy.BinRemaining(max(1, tr.TotalModelCalls-sw.ModelCalls)),
						},
						ContextTokens:   sw.ContextTokens,
						Generation:      uint64(max(1, tr.Generation)),
						EscalationCount: tr.EscalationCount,
						DissentCount:    tr.DissentCount,
						Accepted:        tr.Accepted,
						Gen1Accepted:    tr.Gen1Accepted,
						Completed:       true,
						CostValid:       tr.CostValid != nil && *tr.CostValid,
						CostUSD:         tr.CostEstimateUSD,
					})
				}
			}
		}
	}
	return out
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
		if !o.Completed || o.Outcome == "kv_observed" {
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
		if pm.Profile == "default" || !policy.ValidID(pm.Profile) {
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
