package decisions

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// SyncDecisionResult returns the full synchronous evaluation payload from
// ShadowRunner.EvaluateSync, including both the primary summarized Observation
// and the raw CreateDecisionResponse carrying all primary and secondary answers.
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type SyncDecisionResult struct {
	Observation  Observation            `json:"observation"`
	Response     CreateDecisionResponse `json:"response"`
	DecisionID   string                 `json:"decision_id"`
	UsedModel    string                 `json:"used_model"`
	LatencyMs    int64                  `json:"latency_ms"`
	FallbackUsed bool                   `json:"fallback_used"`
	Blocked      bool                   `json:"blocked"`
}

// ChoiceAnswer extracts a named Choice answer from Response.Answers.
func (r SyncDecisionResult) ChoiceAnswer(qid string) (choice string, confidence float64, ok bool) {
	ans, exists := r.Response.Answers[qid]
	if !exists || ans.Choice == nil {
		return "", 0, false
	}
	conf := ans.Confidence
	if conf == 0 {
		if p, pOK := ans.Choice.Probabilities[ans.Choice.Choice]; pOK {
			conf = p
		}
	}
	return ans.Choice.Choice, conf, true
}

// NoulAnswer extracts a named Noul answer from Response.Answers.
func (r SyncDecisionResult) NoulAnswer(qid string) (value bool, prob float64, confidence float64, ok bool) {
	ans, exists := r.Response.Answers[qid]
	if !exists || ans.Noul == nil {
		return false, 0, 0, false
	}
	p := ans.Noul.Noul
	if p == 0 && ans.Noul.TrueProbability > 0 {
		p = ans.Noul.TrueProbability
	}
	conf := ans.Confidence
	if conf == 0 && p > 0 {
		conf = max(p, 1.0-p)
	}
	return ans.Noul.Value, p, conf, true
}

// ScoreAnswer extracts a named Score answer from Response.Answers.
func (r SyncDecisionResult) ScoreAnswer(qid string) (score float64, mostLikely int, confidence float64, ok bool) {
	ans, exists := r.Response.Answers[qid]
	if !exists || ans.Score == nil {
		return 0, 0, 0, false
	}
	conf := ans.Confidence
	if conf == 0 {
		if p, pOK := ans.Score.Probabilities[ans.Score.MostLikelyLevel]; pOK {
			conf = p
		}
	}
	return ans.Score.Score, ans.Score.MostLikelyLevel, conf, true
}

type syncPersistJob struct {
	obs         Observation
	baseline    Outcome
	hasBaseline bool
}

type syncPersistWorker struct {
	ch      chan syncPersistJob
	once    sync.Once
	started atomic.Bool
}

// syncPersisters tracks lazy per-ShadowRunner background persistence workers so
// EvaluateSync never blocks callers on SQLite I/O and never races ShadowRunner.Close().
var syncPersisters sync.Map // map[*ShadowRunner]*syncPersistWorker

func (r *ShadowRunner) getOrStartSyncPersister() *syncPersistWorker {
	if r == nil || r.store == nil || r.closed.Load() {
		return nil
	}
	if existing, ok := syncPersisters.Load(r); ok {
		w := existing.(*syncPersistWorker)
		if w.started.Load() {
			return w
		}
	}
	capSz := r.queueCap
	if capSz < 64 {
		capSz = 64
	}
	cand := &syncPersistWorker{
		ch: make(chan syncPersistJob, capSz),
	}
	actual, _ := syncPersisters.LoadOrStore(r, cand)
	w := actual.(*syncPersistWorker)
	w.once.Do(func() {
		if r.closed.Load() || r.baseCtx.Err() != nil {
			syncPersisters.Delete(r)
			return
		}
		w.started.Store(true)
		go w.loop(r)
	})
	if !w.started.Load() {
		return nil
	}
	return w
}

func (w *syncPersistWorker) loop(r *ShadowRunner) {
	defer syncPersisters.Delete(r)
	for {
		select {
		case <-r.stopCh:
			for {
				select {
				case <-w.ch:
					r.pendingWork.Add(-1)
					r.signalIdleCheck()
				default:
					return
				}
			}
		case job := <-w.ch:
			r.inFlight.Add(1)
			if r.store != nil && r.baseCtx.Err() == nil {
				dbCtx, dbCancel := context.WithTimeout(r.baseCtx, 3*time.Second)
				_ = r.store.RecordObservation(dbCtx, job.obs)
				if job.hasBaseline {
					_ = r.store.RecordOutcome(dbCtx, job.baseline)
				}
				dbCancel()
			}
			r.inFlight.Add(-1)
			r.pendingWork.Add(-1)
			r.signalIdleCheck()
		}
	}
}

func (r *ShadowRunner) enqueueSyncPersist(obs Observation, meta ShadowMeta) {
	if r == nil || r.store == nil || r.closed.Load() || r.baseCtx.Err() != nil {
		return
	}
	w := r.getOrStartSyncPersister()
	if w == nil {
		return
	}
	hasBaseline := strings.TrimSpace(meta.BaselineLabel) != "" || meta.BaselineBool != nil
	job := syncPersistJob{
		obs:         obs,
		hasBaseline: hasBaseline,
	}
	if hasBaseline {
		job.baseline = Outcome{
			DecisionID:    obs.DecisionID,
			Hook:          obs.Hook,
			BaselineLabel: meta.BaselineLabel,
			BaselineBool:  meta.BaselineBool,
			CreatedAt:     obs.CreatedAt,
		}
	}

	r.pendingWork.Add(1)
	select {
	case <-r.stopCh:
		r.pendingWork.Add(-1)
		r.signalIdleCheck()
		return
	default:
	}
	select {
	case <-r.stopCh:
		r.pendingWork.Add(-1)
		r.signalIdleCheck()
	case w.ch <- job:
	default:
		// Bounded drop-newest fail-open: never block synchronous callers on DB queue pressure.
		r.pendingWork.Add(-1)
		r.signalIdleCheck()
	}
}

// EvaluateSync executes a bounded synchronous Beyond Decisions call reusing the
// runner's Transport, QPS rate limiter, A/B sampling, and fallback model.
// It persists the resulting Observation (and optional baseline Outcome)
// asynchronously without blocking the caller, and returns the full
// SyncDecisionResult including primary and secondary answers.
func (r *ShadowRunner) EvaluateSync(ctx context.Context, spec PromptSpec, meta ShadowMeta) (SyncDecisionResult, error) {
	if r == nil {
		return SyncDecisionResult{}, errors.New("decisions: nil shadow runner")
	}
	if r.closed.Load() {
		return SyncDecisionResult{}, errors.New("decisions: shadow runner closed")
	}
	if r.transport == nil {
		return SyncDecisionResult{}, errors.New("decisions: nil transport")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return SyncDecisionResult{}, err
	}

	if strings.TrimSpace(meta.DecisionID) == "" {
		meta.DecisionID = r.nextDecisionID(spec.Hook)
	}
	item := ShadowRequest{Spec: spec, Meta: meta}

	callCtx, cancel := context.WithTimeout(ctx, r.callTimeout)
	stopBase := context.AfterFunc(r.baseCtx, cancel)
	defer func() {
		stopBase()
		cancel()
	}()
	if r.closed.Load() || r.baseCtx.Err() != nil {
		return SyncDecisionResult{DecisionID: item.Meta.DecisionID}, errors.New("decisions: shadow runner closed")
	}

	r.inFlight.Add(1)
	defer r.inFlight.Add(-1)

	chosenModel, abGroup := r.selectModelForItem(item)
	req := item.Spec.Request
	req.Model = chosenModel

	start := time.Now()
	if err := r.limiter.wait(callCtx); err != nil {
		latencyMs := time.Since(start).Milliseconds()
		if ctx.Err() == nil && (r.closed.Load() || r.baseCtx.Err() != nil) {
			return SyncDecisionResult{
				DecisionID: item.Meta.DecisionID,
				UsedModel:  chosenModel,
				LatencyMs:  latencyMs,
			}, errors.New("decisions: shadow runner closed")
		}
		r.errors.Add(1)
		obs := buildObservation(item, CreateDecisionResponse{}, latencyMs, chosenModel, abGroup, false, err, time.Now().UTC())
		r.enqueueSyncPersist(obs, item.Meta)
		return SyncDecisionResult{
			Observation: obs,
			DecisionID:  obs.DecisionID,
			UsedModel:   chosenModel,
			LatencyMs:   latencyMs,
		}, err
	}

	callStart := time.Now()
	resp, err := r.transport.CreateDecision(callCtx, req)
	usedModel := chosenModel
	fallbackUsed := false

	if err != nil && callCtx.Err() == nil && r.baseCtx.Err() == nil && r.fallbackModel != "" && !strings.EqualFold(chosenModel, r.fallbackModel) {
		if limErr := r.limiter.wait(callCtx); limErr == nil {
			fbReq := req
			fbReq.Model = r.fallbackModel
			fbResp, fbErr := r.transport.CreateDecision(callCtx, fbReq)
			if fbErr == nil {
				resp = fbResp
				err = nil
				usedModel = r.fallbackModel
				fallbackUsed = true
				r.fallbacks.Add(1)
			} else {
				err = fmt.Errorf("primary (%s): %v; fallback (%s): %w", chosenModel, err, r.fallbackModel, fbErr)
			}
		}
	}

	latencyMs := time.Since(callStart).Milliseconds()
	if err != nil {
		if ctx.Err() == nil && (r.closed.Load() || r.baseCtx.Err() != nil) {
			return SyncDecisionResult{
				DecisionID: item.Meta.DecisionID,
				UsedModel:  usedModel,
				LatencyMs:  latencyMs,
			}, errors.New("decisions: shadow runner closed")
		}
		r.errors.Add(1)
	} else {
		r.completed.Add(1)
	}

	obs := buildObservation(item, resp, latencyMs, usedModel, abGroup, fallbackUsed, err, time.Now().UTC())
	r.enqueueSyncPersist(obs, item.Meta)

	return SyncDecisionResult{
		Observation:  obs,
		Response:     resp,
		DecisionID:   obs.DecisionID,
		UsedModel:    usedModel,
		LatencyMs:    latencyMs,
		FallbackUsed: fallbackUsed,
		Blocked:      obs.Blocked,
	}, err
}
