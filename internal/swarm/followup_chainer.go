package swarm

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

const (
	FollowUpChainOutcomeChained        = "chained"
	FollowUpChainOutcomeAlreadyChained = "already_chained"
	FollowUpChainOutcomeParked         = "parked"
	FollowUpChainOutcomeTerminal       = "terminal"
	FollowUpChainOutcomeBlockedInvalid = "blocked_invalid"

	followUpReservationStateReserved = "reserved"
	followUpReservationStateSpawned  = "spawned"
	followUpLockStaleAfter           = 2 * time.Minute
	defaultFollowUpLockWait          = 20 * time.Second
)

var (
	ErrFollowUpNotFound             = errors.New("handoff follow-up not found")
	ErrFollowUpChainBusy            = errors.New("handoff follow-up chain lock timed out")
	ErrFollowUpAmbiguousReservation = errors.New("handoff follow-up durable reservation is corrupt or ambiguous")
)

// FollowUpChainOptions configures successor swarm creation when chaining a handoff follow-up.
type FollowUpChainOptions struct {
	CoordinatorConvID  string            `json:"coordinator_conversation_id,omitempty"`
	WorkspaceURIs      []string          `json:"workspace_uris,omitempty"`
	Planner            string            `json:"planner,omitempty"`
	AutoSettle         *bool             `json:"auto_settle,omitempty"`
	WaitForSwarmIDs    []string          `json:"wait_for_swarm_ids,omitempty"`
	CreateFollowUpTask bool              `json:"create_follow_up_task,omitempty"`
	TaskName           string            `json:"task_name,omitempty"`
	ReadOnlyTask       bool              `json:"read_only_task,omitempty"`
	MergeTargets       []RepoMergeTarget `json:"merge_targets,omitempty"`
	AllowedRepoRoots   []string          `json:"allowed_repo_roots,omitempty"`
}

// FollowUpChainResult reports the outcome of evaluating or chaining one handoff follow-up.
type FollowUpChainResult struct {
	SourceSwarmID        string                   `json:"source_swarm_id"`
	FollowUpID           string                   `json:"follow_up_id"`
	Outcome              string                   `json:"outcome"`
	Classification       string                   `json:"classification"`
	ClassificationReason string                   `json:"classification_reason,omitempty"`
	ChainedSwarmID       string                   `json:"chained_swarm_id,omitempty"`
	BlockedByQuestions   []string                 `json:"blocked_by_questions,omitempty"`
	MergeResult          *RepoMergePipelineResult `json:"merge_result,omitempty"`
	RecordRevision       uint64                   `json:"record_revision,omitempty"`
	Deduplicated         bool                     `json:"deduplicated,omitempty"`
	Recovered            bool                     `json:"recovered,omitempty"`
}

type followUpChainLockRecord struct {
	HolderID   string    `json:"holder_id"`
	PID        int       `json:"pid"`
	AcquiredAt time.Time `json:"acquired_at"`
}

type followUpChainReservation struct {
	SourceSwarmID     string                   `json:"source_swarm_id"`
	FollowUpID        string                   `json:"follow_up_id"`
	RecordRevision    uint64                   `json:"record_revision"`
	ReservationToken  string                   `json:"reservation_token,omitempty"`
	CoordinatorConvID string                   `json:"coordinator_conversation_id"`
	State             string                   `json:"state"`
	SpawnedSwarmID    string                   `json:"spawned_swarm_id,omitempty"`
	MergeCompleted    bool                     `json:"merge_completed,omitempty"`
	MergeResult       *RepoMergePipelineResult `json:"merge_result,omitempty"`
	HolderID          string                   `json:"holder_id"`
	UpdatedAt         time.Time                `json:"updated_at"`
}

type swarmFollowUpChainer struct {
	autoOnClose              atomic.Bool
	mu                       sync.Mutex
	keyLocks                 map[string]*sync.Mutex
	initFn                   func(context.Context, InitSwarmRequest) (*SwarmSnapshot, error)
	preSpawnedPersistCrashFn func(context.Context, *SwarmSnapshot, followUpChainReservation) error
	postSpawnCrashFn         func(context.Context, *SwarmSnapshot, followUpChainReservation) error
}

func newSwarmFollowUpChainer() *swarmFollowUpChainer {
	return &swarmFollowUpChainer{
		keyLocks: make(map[string]*sync.Mutex),
	}
}

func (c *swarmFollowUpChainer) lockForFollowUp(swarmID, followUpID string) *sync.Mutex {
	key := swarmID + "\x00" + followUpID
	c.mu.Lock()
	mu := c.keyLocks[key]
	if mu == nil {
		mu = &sync.Mutex{}
		c.keyLocks[key] = mu
	}
	c.mu.Unlock()
	return mu
}

// EnableAutoFollowUpChaining toggles automatic closeout chaining of ready Fari-5 follow-ups.
func (m *Manager) EnableAutoFollowUpChaining(enabled bool) {
	if m == nil || m.chainer == nil {
		return
	}
	m.chainer.autoOnClose.Store(enabled)
}

// AutoFollowUpChainingEnabled reports whether closeout auto-chaining is enabled.
func (m *Manager) AutoFollowUpChainingEnabled() bool {
	if m == nil || m.chainer == nil {
		return false
	}
	return m.chainer.autoOnClose.Load()
}

// ChainFollowUp evaluates one follow-up from sourceSwarmID's durable SwarmHandoffRecord via the
// compiled Fari-5 classifier. Before spawning a successor swarm, it acquires a durable
// cross-manager reservation so concurrent Managers on shared dataDir never both call InitSwarm,
// and interrupted spawns recover idempotently via the persisted reservation before CAS commit.
func (m *Manager) ChainFollowUp(ctx context.Context, sourceSwarmID, followUpID string, opts FollowUpChainOptions) (*FollowUpChainResult, error) {
	if m == nil || m.chainer == nil {
		return nil, errors.New("swarm manager not initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sid := strings.TrimSpace(sourceSwarmID)
	fuID := strings.TrimSpace(followUpID)
	if sid == "" || fuID == "" {
		return nil, fmt.Errorf("%w: source_swarm_id and follow_up_id are required", ErrFollowUpNotFound)
	}

	kmu := m.chainer.lockForFollowUp(sid, fuID)
	kmu.Lock()
	defer kmu.Unlock()

	holderID := fmt.Sprintf("pid%d-%s", os.Getpid(), randomChainHex())
	lockPath, resPath := followUpReservationPaths(m.dataDir, sid, fuID)
	unlockDurable, err := acquireFollowUpDurableLock(ctx, lockPath, holderID)
	if err != nil {
		return nil, err
	}
	defer unlockDurable()

	rec, err := m.SwarmHandoff(sid)
	if err != nil {
		return nil, err
	}
	rawFU, found := findFollowUpByID(rec.FollowUps, fuID)
	if !found {
		return nil, fmt.Errorf("%w: swarm=%s follow_up=%s", ErrFollowUpNotFound, sid, fuID)
	}

	fu := ClassifyFollowUpWithFari5(rawFU, rec.AllQuestions(), rec.RepoReceipts)
	switch fu.Status {
	case memoria.HandoffFollowUpStatusChained:
		m.cancelAndClearUnchosenReservation(resPath, fu.ChainedSwarmID)
		return &FollowUpChainResult{
			SourceSwarmID:        sid,
			FollowUpID:           fu.FollowUpID,
			Outcome:              FollowUpChainOutcomeAlreadyChained,
			Classification:       fu.Classification,
			ClassificationReason: fu.ClassificationReason,
			ChainedSwarmID:       fu.ChainedSwarmID,
			RecordRevision:       rec.Revision,
			Deduplicated:         true,
		}, nil
	case memoria.HandoffFollowUpStatusCompleted, memoria.HandoffFollowUpStatusCancelled:
		m.cancelAndClearUnchosenReservation(resPath, fu.ChainedSwarmID)
		return &FollowUpChainResult{
			SourceSwarmID:        sid,
			FollowUpID:           fu.FollowUpID,
			Outcome:              FollowUpChainOutcomeTerminal,
			Classification:       fu.Classification,
			ClassificationReason: fu.ClassificationReason,
			ChainedSwarmID:       fu.ChainedSwarmID,
			RecordRevision:       rec.Revision,
		}, nil
	}

	if fu.Classification == memoria.HandoffFollowUpClassBlockedInvalid {
		return &FollowUpChainResult{
			SourceSwarmID:        sid,
			FollowUpID:           fu.FollowUpID,
			Outcome:              FollowUpChainOutcomeBlockedInvalid,
			Classification:       fu.Classification,
			ClassificationReason: fu.ClassificationReason,
			BlockedByQuestions:   slices.Clone(fu.DependsOnQuestions),
			RecordRevision:       rec.Revision,
		}, nil
	}
	if fu.Classification != memoria.HandoffFollowUpClassImmediateChain || fu.Status != memoria.HandoffFollowUpStatusReadyToChain {
		return &FollowUpChainResult{
			SourceSwarmID:        sid,
			FollowUpID:           fu.FollowUpID,
			Outcome:              FollowUpChainOutcomeParked,
			Classification:       fu.Classification,
			ClassificationReason: fu.ClassificationReason,
			BlockedByQuestions:   slices.Clone(fu.DependsOnQuestions),
			RecordRevision:       rec.Revision,
		}, nil
	}

	// Recover an interrupted prior reservation BEFORE running RunVerifiedRepoMergePipeline so
	// post-spawn retries never repeat already-committed git merges.
	snap, recoveredRes, recovered, resErr := m.recoverFollowUpReservation(resPath, sid, fu.FollowUpID)
	if resErr != nil {
		return nil, fmt.Errorf("chain follow-up %s/%s: %w", sid, fu.FollowUpID, resErr)
	}

	var mergeResult *RepoMergePipelineResult
	if snap != nil && recoveredRes != nil {
		mergeResult = recoveredRes.MergeResult
	} else if len(opts.MergeTargets) > 0 {
		allowedRepos := opts.AllowedRepoRoots
		if len(allowedRepos) == 0 {
			allowedRepos = absRepoPaths(fu.TargetRepos)
		}
		mr, mErr := m.RunVerifiedRepoMergePipeline(ctx, RepoMergePipelineRequest{
			SwarmID:            sid,
			FollowUpID:         fu.FollowUpID,
			DependsOnQuestions: slices.Clone(fu.DependsOnQuestions),
			AllowedRepoRoots:   allowedRepos,
			Targets:            opts.MergeTargets,
		})
		if mErr != nil {
			return nil, mErr
		}
		mergeResult = mr
	}

	if snap == nil {
		resToken := "chres-" + randomChainHex()
		initReq := buildFollowUpInitRequest(sid, fu, opts, resToken)
		res := followUpChainReservation{
			SourceSwarmID:     sid,
			FollowUpID:        fu.FollowUpID,
			RecordRevision:    rec.Revision,
			ReservationToken:  resToken,
			CoordinatorConvID: initReq.CoordinatorConvID,
			State:             followUpReservationStateReserved,
			MergeCompleted:    mergeResult != nil,
			MergeResult:       mergeResult,
			HolderID:          holderID,
			UpdatedAt:         m.nowForLineage().UTC(),
		}
		if resPath != "" {
			if wErr := writeFollowUpReservationAtomic(resPath, res); wErr != nil {
				return nil, fmt.Errorf("chain follow-up %s/%s: write durable reservation: %w", sid, fu.FollowUpID, wErr)
			}
		}

		initFn := m.chainer.initFn
		if initFn == nil {
			initFn = m.InitSwarm
		}
		spawnedSnap, initErr := initFn(ctx, initReq)
		if initErr != nil {
			// Check whether initFn failed after persisting a partial swarm for resToken before clearing.
			partial, pErr := m.findSwarmsByReservationTokenStrict(resToken)
			if pErr == nil && len(partial) == 0 {
				removeFollowUpReservation(resPath)
			} else if pErr == nil && len(partial) == 1 && m.cancelOrphanChainedSwarm(partial[0]) {
				removeFollowUpReservation(resPath)
			}
			return nil, fmt.Errorf("chain follow-up %s/%s: init successor swarm: %w", sid, fu.FollowUpID, initErr)
		}
		m.FlushDirty()
		snap = spawnedSnap

		if m.chainer.preSpawnedPersistCrashFn != nil {
			if crashErr := m.chainer.preSpawnedPersistCrashFn(ctx, snap, res); crashErr != nil {
				// Simulate crash AFTER FlushDirty while durable reservation still reads "reserved":
				// recovery locates snap via its pre-recorded ReservationToken in snap.Constraints.
				return nil, crashErr
			}
		}

		res.State = followUpReservationStateSpawned
		res.SpawnedSwarmID = snap.SwarmID
		res.UpdatedAt = m.nowForLineage().UTC()
		if resPath != "" {
			if wErr := writeFollowUpReservationAtomic(resPath, res); wErr != nil {
				// Keep the durable "reserved" token marker intact if orphan cancellation fails
				// so recovery still finds snap instead of spawning a duplicate.
				if m.cancelOrphanChainedSwarm(snap) {
					removeFollowUpReservation(resPath)
				}
				return nil, fmt.Errorf("chain follow-up %s/%s: persist spawned reservation: %w", sid, fu.FollowUpID, wErr)
			}
		}
		if m.chainer.postSpawnCrashFn != nil {
			if crashErr := m.chainer.postSpawnCrashFn(ctx, snap, res); crashErr != nil {
				// Simulate hard process crash right after persisting "spawned" reservation before CAS:
				// leave durable reservation & spawned swarm intact so recovery reclaims it idempotently.
				return nil, crashErr
			}
		}
	}

	if len(opts.WaitForSwarmIDs) > 0 {
		if _, wErr := m.RegisterWaitForSwarms(snap.SwarmID, snap.CoordinatorConvID, opts.WaitForSwarmIDs); wErr != nil {
			if !recovered && m.cancelOrphanChainedSwarm(snap) {
				removeFollowUpReservation(resPath)
			}
			return nil, fmt.Errorf("chain follow-up %s/%s: register wait_for_swarm_ids: %w", sid, fu.FollowUpID, wErr)
		}
	}

	if opts.CreateFollowUpTask {
		taskName := sanitizeName(opts.TaskName)
		if taskName == "" {
			taskName = sanitizeName("followup_" + fu.FollowUpID)
		}
		if taskName == "" {
			taskName = "followup_task"
		}
		if _, exists := snap.Tasks[taskName]; !exists {
			if tErr := m.createFollowUpInitialTask(snap, fu, opts); tErr != nil {
				if !recovered && m.cancelOrphanChainedSwarm(snap) {
					removeFollowUpReservation(resPath)
				}
				return nil, fmt.Errorf("chain follow-up %s/%s: create initial task: %w", sid, fu.FollowUpID, tErr)
			}
		}
	}

	updated, casErr := m.MarkHandoffFollowUpChained(memoria.MarkFollowUpChainedRequest{
		SwarmID:                sid,
		FollowUpID:             fu.FollowUpID,
		ExpectedRecordRevision: rec.Revision,
		ExpectedFollowUpStatus: memoria.HandoffFollowUpStatusReadyToChain,
		ChainedSwarmID:         snap.SwarmID,
		RequestID:              fmt.Sprintf("chain:%s:%s:%s", sid, fu.FollowUpID, snap.SwarmID),
	})
	if casErr != nil {
		if latest, lErr := m.SwarmHandoff(sid); lErr == nil && latest != nil {
			if latestFU, ok := findFollowUpByID(latest.FollowUps, fu.FollowUpID); ok {
				switch {
				case latestFU.Status == memoria.HandoffFollowUpStatusChained && latestFU.ChainedSwarmID != "":
					if latestFU.ChainedSwarmID != snap.SwarmID {
						_ = m.cancelOrphanChainedSwarm(snap)
					}
					removeFollowUpReservation(resPath)
					return &FollowUpChainResult{
						SourceSwarmID:        sid,
						FollowUpID:           latestFU.FollowUpID,
						Outcome:              FollowUpChainOutcomeAlreadyChained,
						Classification:       latestFU.Classification,
						ClassificationReason: latestFU.ClassificationReason,
						ChainedSwarmID:       latestFU.ChainedSwarmID,
						RecordRevision:       latest.Revision,
						Deduplicated:         true,
					}, nil
				case latestFU.Status == memoria.HandoffFollowUpStatusCompleted || latestFU.Status == memoria.HandoffFollowUpStatusCancelled:
					allCancelled := true
					if snap.SwarmID != "" && latestFU.ChainedSwarmID != snap.SwarmID {
						allCancelled = m.cancelOrphanChainedSwarm(snap)
					}
					if allCancelled {
						removeFollowUpReservation(resPath)
					}
					return &FollowUpChainResult{
						SourceSwarmID:        sid,
						FollowUpID:           latestFU.FollowUpID,
						Outcome:              FollowUpChainOutcomeTerminal,
						Classification:       latestFU.Classification,
						ClassificationReason: latestFU.ClassificationReason,
						ChainedSwarmID:       latestFU.ChainedSwarmID,
						RecordRevision:       latest.Revision,
					}, nil
				}
			}
		}
		if !recovered && !errors.Is(casErr, memoria.ErrHandoffRevisionConflict) {
			if m.cancelOrphanChainedSwarm(snap) {
				removeFollowUpReservation(resPath)
			}
		}
		return nil, casErr
	}

	removeFollowUpReservation(resPath)
	return &FollowUpChainResult{
		SourceSwarmID:        sid,
		FollowUpID:           fu.FollowUpID,
		Outcome:              FollowUpChainOutcomeChained,
		Classification:       memoria.HandoffFollowUpClassImmediateChain,
		ClassificationReason: fu.ClassificationReason,
		ChainedSwarmID:       snap.SwarmID,
		MergeResult:          mergeResult,
		RecordRevision:       updated.Revision,
		Recovered:            recovered,
	}, nil
}

// ChainReadyFollowUps chains all Fari-5 ready follow-ups (for sourceSwarmID when set, or across
// all durable SwarmHandoffRecords when empty) while leaving question-blocked follow-ups parked.
func (m *Manager) ChainReadyFollowUps(ctx context.Context, sourceSwarmID string, opts FollowUpChainOptions) ([]FollowUpChainResult, error) {
	if m == nil || m.chainer == nil {
		return nil, errors.New("swarm manager not initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	type targetPair struct {
		swarmID    string
		followUpID string
		priority   int
	}
	var queue []targetPair
	sid := strings.TrimSpace(sourceSwarmID)
	if sid != "" {
		rec, err := m.SwarmHandoff(sid)
		if err != nil {
			return nil, err
		}
		for _, fu := range rec.FollowUps {
			queue = append(queue, targetPair{swarmID: sid, followUpID: fu.FollowUpID, priority: fu.Priority})
		}
	} else {
		views, err := m.ListImmediateFollowUps()
		if err != nil {
			return nil, err
		}
		for _, v := range views {
			queue = append(queue, targetPair{swarmID: v.SwarmID, followUpID: v.FollowUp.FollowUpID, priority: v.FollowUp.Priority})
		}
	}

	slices.SortFunc(queue, func(a, b targetPair) int {
		if c := cmp.Compare(b.priority, a.priority); c != 0 {
			return c
		}
		if c := cmp.Compare(a.swarmID, b.swarmID); c != 0 {
			return c
		}
		return cmp.Compare(a.followUpID, b.followUpID)
	})

	results := make([]FollowUpChainResult, 0, len(queue))
	var errs []error
	for _, item := range queue {
		perOpts := opts
		res, err := m.ChainFollowUp(ctx, item.swarmID, item.followUpID, perOpts)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if res != nil {
			results = append(results, *res)
		}
	}
	if len(errs) > 0 {
		return results, errors.Join(errs...)
	}
	return results, nil
}

func (m *Manager) maybeAutoChainOnClose(snap *SwarmSnapshot) {
	if m == nil || m.chainer == nil || snap == nil || snap.Status != SwarmStatusCompleted || !m.chainer.autoOnClose.Load() {
		return
	}
	rec, err := m.SwarmHandoff(snap.SwarmID)
	if err != nil || rec == nil || len(rec.FollowUps) == 0 {
		return
	}
	_, _ = m.ChainReadyFollowUps(context.Background(), snap.SwarmID, FollowUpChainOptions{})
}

func (m *Manager) cancelOrphanChainedSwarm(snap *SwarmSnapshot) bool {
	if m == nil || snap == nil || snap.SwarmID == "" {
		return false
	}
	_, err := m.FinishSwarmWithForce(context.Background(), snap.SwarmID, snap.CoordinatorConvID, SwarmStatusCancelled, true, true, true)
	return err == nil
}

func (m *Manager) createFollowUpInitialTask(snap *SwarmSnapshot, fu memoria.HandoffFollowUp, opts FollowUpChainOptions) error {
	taskName := sanitizeName(opts.TaskName)
	if taskName == "" {
		taskName = sanitizeName("followup_" + fu.FollowUpID)
	}
	if taskName == "" {
		taskName = "followup_task"
	}
	cleanOwned, _ := SanitizePathList(fu.OwnedPaths)
	readOnly := opts.ReadOnlyTask || len(cleanOwned) == 0
	var readPaths []string
	if readOnly && len(cleanOwned) > 0 {
		readPaths = cleanOwned
		cleanOwned = nil
	}
	_, err := m.CreateTask(CreateTaskRequest{
		SwarmID:       snap.SwarmID,
		CallerConvID:  snap.CoordinatorConvID,
		Name:          taskName,
		Purpose:       fu.GoalPurpose,
		OwnedPaths:    cleanOwned,
		ReadPaths:     readPaths,
		ReadOnly:      readOnly,
		CostTier:      CostTierStandard,
		DissentPolicy: "record",
	})
	return err
}

func buildFollowUpInitRequest(sourceSwarmID string, fu memoria.HandoffFollowUp, opts FollowUpChainOptions, reservationToken string) InitSwarmRequest {
	coordConv := strings.TrimSpace(opts.CoordinatorConvID)
	if coordConv == "" {
		coordConv = fmt.Sprintf("coord-chain-%s-%s-%s", sanitizeSlug(sourceSwarmID), sanitizeSlug(fu.FollowUpID), randomChainHex())
	}
	title := strings.TrimSpace(fu.Title)
	if title == "" {
		title = "Follow-up: " + fu.FollowUpID
	}
	autoSettle := true
	if opts.AutoSettle != nil {
		autoSettle = *opts.AutoSettle
	}
	wsURIs := slices.Clone(opts.WorkspaceURIs)
	if len(wsURIs) == 0 {
		wsURIs = absRepoPaths(fu.TargetRepos)
	}
	constraints := strings.TrimSpace(fu.Constraints)
	metaParts := make([]string, 0, 3)
	if sourceSwarmID != "" {
		metaParts = append(metaParts, "chained_from_swarm="+sourceSwarmID, "follow_up_id="+fu.FollowUpID)
	}
	if reservationToken != "" {
		metaParts = append(metaParts, "chain_reservation="+reservationToken)
	}
	if len(metaParts) > 0 {
		metaLine := strings.Join(metaParts, "; ")
		if constraints == "" {
			constraints = metaLine
		} else {
			constraints = constraints + "\n" + metaLine
		}
	}
	var pathEnv []string
	if len(fu.OwnedPaths) > 0 {
		if clean, err := SanitizePathList(fu.OwnedPaths); err == nil {
			pathEnv = clean
		}
	}
	return InitSwarmRequest{
		Title:             title,
		GoalPurpose:       fu.GoalPurpose,
		Planner:           strings.TrimSpace(opts.Planner),
		Constraints:       constraints,
		AutoSettle:        autoSettle,
		WorkspaceURIs:     wsURIs,
		CoordinatorConvID: coordConv,
		PathEnvelope:      pathEnv,
	}
}

func followUpReservationPaths(dataDir, sid, fuID string) (lockPath, resPath string) {
	trimmed := strings.TrimSpace(dataDir)
	if trimmed == "" {
		return "", ""
	}
	dir := filepath.Join(trimmed, "followup-chain-reservations")
	sum := sha256.Sum256([]byte(sid + "\x00" + fuID))
	key := hex.EncodeToString(sum[:16])
	return filepath.Join(dir, key+".lock"), filepath.Join(dir, key+".json")
}

func acquireFollowUpDurableLock(ctx context.Context, lockPath, holderID string) (func(), error) {
	if lockPath == "" {
		return func() {}, nil
	}
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o755); err != nil {
		return nil, fmt.Errorf("create follow-up lock dir: %w", err)
	}
	waitCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, defaultFollowUpLockWait)
		defer cancel()
	}

	payload, _ := json.Marshal(followUpChainLockRecord{
		HolderID:   holderID,
		PID:        os.Getpid(),
		AcquiredAt: time.Now().UTC(),
	})

	for {
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err == nil {
			_, _ = f.Write(payload)
			_ = f.Sync()
			_ = f.Close()
			return func() {
				if raw, rErr := os.ReadFile(lockPath); rErr == nil {
					var rec followUpChainLockRecord
					if json.Unmarshal(raw, &rec) == nil && rec.HolderID == holderID {
						_ = os.Remove(lockPath)
					}
				}
			}, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, fmt.Errorf("acquire follow-up lock: %w", err)
		}
		if isFollowUpLockStale(lockPath) {
			_ = os.Remove(lockPath)
			continue
		}
		select {
		case <-waitCtx.Done():
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("%w: %s", ErrFollowUpChainBusy, waitCtx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func isFollowUpLockStale(lockPath string) bool {
	info, err := os.Stat(lockPath)
	if err != nil {
		return false
	}
	if time.Since(info.ModTime()) > followUpLockStaleAfter {
		return true
	}
	raw, err := os.ReadFile(lockPath)
	if err != nil {
		return false
	}
	var rec followUpChainLockRecord
	if json.Unmarshal(raw, &rec) != nil || rec.AcquiredAt.IsZero() {
		return time.Since(info.ModTime()) > 5*time.Second
	}
	return time.Since(rec.AcquiredAt) > followUpLockStaleAfter
}

func loadFollowUpReservationStrict(resPath string) (followUpChainReservation, bool, error) {
	if resPath == "" {
		return followUpChainReservation{}, false, nil
	}
	raw, err := os.ReadFile(resPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return followUpChainReservation{}, false, nil
		}
		return followUpChainReservation{}, false, fmt.Errorf("%w: read reservation %s: %w", ErrFollowUpAmbiguousReservation, resPath, err)
	}
	var res followUpChainReservation
	if err := json.Unmarshal(raw, &res); err != nil {
		return followUpChainReservation{}, false, fmt.Errorf("%w: corrupt reservation %s: %w", ErrFollowUpAmbiguousReservation, resPath, err)
	}
	if strings.TrimSpace(res.SourceSwarmID) == "" || strings.TrimSpace(res.FollowUpID) == "" {
		return followUpChainReservation{}, false, fmt.Errorf("%w: missing source/follow_up identity in %s", ErrFollowUpAmbiguousReservation, resPath)
	}
	return res, true, nil
}

func constraintsTokenValue(constraints, key string) string {
	prefix := key + "="
	for _, field := range strings.FieldsFunc(constraints, func(r rune) bool {
		return r == ';' || r == '\n' || r == '\r' || r == ' ' || r == '\t'
	}) {
		if strings.HasPrefix(field, prefix) {
			return strings.TrimPrefix(field, prefix)
		}
	}
	return ""
}

func (m *Manager) cancelAndClearUnchosenReservation(resPath, chosenSwarmID string) {
	if resPath == "" {
		return
	}
	res, ok, err := loadFollowUpReservationStrict(resPath)
	if err != nil || !ok {
		removeFollowUpReservation(resPath)
		return
	}
	canRemove := true
	if spawnedID := strings.TrimSpace(res.SpawnedSwarmID); spawnedID != "" && spawnedID != chosenSwarmID {
		if orphanSnap, exists, lErr := m.lookupReservedSwarmSnapshotStrict(spawnedID); lErr != nil {
			canRemove = false
		} else if exists && orphanSnap != nil && orphanSnap.Status != SwarmStatusCancelled && orphanSnap.Status != SwarmStatusPruned {
			if !m.cancelOrphanChainedSwarm(orphanSnap) {
				canRemove = false
			}
		}
	} else if tok := strings.TrimSpace(res.ReservationToken); tok != "" {
		matches, mErr := m.findSwarmsByReservationTokenStrict(tok)
		if mErr != nil {
			canRemove = false
		} else {
			for _, ms := range matches {
				if ms != nil && ms.SwarmID != chosenSwarmID && ms.Status != SwarmStatusCancelled && ms.Status != SwarmStatusPruned {
					if !m.cancelOrphanChainedSwarm(ms) {
						canRemove = false
					}
				}
			}
		}
	}
	if canRemove {
		removeFollowUpReservation(resPath)
	}
}

func (m *Manager) recoverFollowUpReservation(resPath, sid, fuID string) (*SwarmSnapshot, *followUpChainReservation, bool, error) {
	existingRes, ok, err := loadFollowUpReservationStrict(resPath)
	if err != nil {
		return nil, nil, false, err
	}
	if !ok {
		return nil, nil, false, nil
	}
	if existingRes.SourceSwarmID != sid || existingRes.FollowUpID != fuID {
		return nil, nil, false, fmt.Errorf("%w: reservation identity mismatch (%s/%s != %s/%s)",
			ErrFollowUpAmbiguousReservation, existingRes.SourceSwarmID, existingRes.FollowUpID, sid, fuID)
	}

	switch existingRes.State {
	case followUpReservationStateSpawned:
		spawnedID := strings.TrimSpace(existingRes.SpawnedSwarmID)
		if spawnedID == "" {
			return nil, nil, false, fmt.Errorf("%w: spawned reservation missing spawned_swarm_id", ErrFollowUpAmbiguousReservation)
		}
		existingSnap, exists, lErr := m.lookupReservedSwarmSnapshotStrict(spawnedID)
		if lErr != nil {
			return nil, nil, false, fmt.Errorf("%w: load spawned swarm %s: %w", ErrFollowUpAmbiguousReservation, spawnedID, lErr)
		}
		if !exists || existingSnap == nil {
			return nil, nil, false, fmt.Errorf("%w: spawned swarm %s missing from durable storage", ErrFollowUpAmbiguousReservation, spawnedID)
		}
		if existingSnap.Status == SwarmStatusCancelled || existingSnap.Status == SwarmStatusPruned {
			removeFollowUpReservation(resPath)
			return nil, nil, false, nil
		}
		if existingRes.ReservationToken != "" {
			if tok := constraintsTokenValue(existingSnap.Constraints, "chain_reservation"); tok != "" && tok != existingRes.ReservationToken {
				return nil, nil, false, fmt.Errorf("%w: spawned swarm %s reservation token mismatch", ErrFollowUpAmbiguousReservation, spawnedID)
			}
		}
		cp := existingRes
		return existingSnap, &cp, true, nil

	case followUpReservationStateReserved:
		if strings.TrimSpace(existingRes.SpawnedSwarmID) != "" {
			return nil, nil, false, fmt.Errorf("%w: reserved marker unexpectedly carries spawned_swarm_id %s",
				ErrFollowUpAmbiguousReservation, existingRes.SpawnedSwarmID)
		}
		token := strings.TrimSpace(existingRes.ReservationToken)
		if token == "" {
			return nil, nil, false, fmt.Errorf("%w: pre-spawn reservation missing reservation_token", ErrFollowUpAmbiguousReservation)
		}
		matches, sErr := m.findSwarmsByReservationTokenStrict(token)
		if sErr != nil {
			return nil, nil, false, fmt.Errorf("%w: scan swarms for reservation %s: %w", ErrFollowUpAmbiguousReservation, token, sErr)
		}
		if len(matches) > 1 {
			return nil, nil, false, fmt.Errorf("%w: multiple swarms (%d) match reservation %s", ErrFollowUpAmbiguousReservation, len(matches), token)
		}
		if len(matches) == 0 {
			removeFollowUpReservation(resPath)
			return nil, nil, false, nil
		}
		snap := matches[0]
		if snap.Status == SwarmStatusCancelled || snap.Status == SwarmStatusPruned {
			removeFollowUpReservation(resPath)
			return nil, nil, false, nil
		}
		existingRes.State = followUpReservationStateSpawned
		existingRes.SpawnedSwarmID = snap.SwarmID
		existingRes.UpdatedAt = m.nowForLineage().UTC()
		if wErr := writeFollowUpReservationAtomic(resPath, existingRes); wErr != nil {
			return nil, nil, false, fmt.Errorf("upgrade recovered reservation %s: %w", token, wErr)
		}
		cp := existingRes
		return snap, &cp, true, nil

	default:
		return nil, nil, false, fmt.Errorf("%w: unknown reservation state %q", ErrFollowUpAmbiguousReservation, existingRes.State)
	}
}

func (m *Manager) findSwarmsByReservationTokenStrict(token string) ([]*SwarmSnapshot, error) {
	if token == "" {
		return nil, fmt.Errorf("%w: empty reservation token", ErrFollowUpAmbiguousReservation)
	}
	seen := make(map[string]bool)
	var matches []*SwarmSnapshot
	// Crash recovery of a pre-spawn chain_reservation genuinely needs non-active history
	// (including already-completed swarms whose SwarmSummary omits Constraints) to prevent
	// double-spawning an interrupted follow-up swarm.
	for _, snap := range m.ListSwarms() {
		if snap == nil || snap.SwarmID == "" {
			continue
		}
		seen[snap.SwarmID] = true
		if constraintsTokenValue(snap.Constraints, "chain_reservation") == token {
			matches = append(matches, snap)
		}
	}
	if strings.TrimSpace(m.dataDir) == "" {
		return matches, nil
	}
	swarmsRoot := filepath.Join(m.dataDir, "swarms")
	entries, err := os.ReadDir(swarmsRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return matches, nil
		}
		return nil, err
	}
	for _, e := range entries {
		if !e.IsDir() || e.Name() == "archive" || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		swarmID := e.Name()
		if seen[swarmID] {
			continue
		}
		seen[swarmID] = true
		st, exists, lErr := m.lookupReservedSwarmSnapshotStrict(swarmID)
		if lErr != nil {
			return nil, lErr
		}
		if exists && st != nil && constraintsTokenValue(st.Constraints, "chain_reservation") == token {
			matches = append(matches, st)
		}
	}
	return matches, nil
}

func (m *Manager) lookupReservedSwarmSnapshotStrict(swarmID string) (*SwarmSnapshot, bool, error) {
	if snap, ok := m.GetSwarm(swarmID); ok && snap != nil {
		return snap, true, nil
	}
	if strings.TrimSpace(m.dataDir) == "" || strings.TrimSpace(swarmID) == "" {
		return nil, false, nil
	}
	dir := filepath.Join(m.dataDir, "swarms", swarmID)
	if _, err := os.Stat(dir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	stateStore, sErr := NewSwarmStateStore(dir, swarmID, 0, m.backend)
	if sErr != nil {
		return nil, false, sErr
	}
	st, loadErr := stateStore.LoadSnapshot()
	if loadErr != nil && errors.Is(loadErr, os.ErrNotExist) && stateStore.BackendMode() == StoreBackendSQLite {
		ff := newFlatFileStateStore(dir)
		ffSnap, ffErr := ff.LoadSnapshot()
		if ffErr == nil && ffSnap != nil && ffSnap.SwarmID != "" {
			st = ffSnap
			loadErr = nil
		} else if ffErr != nil && !errors.Is(ffErr, os.ErrNotExist) {
			_ = closeBackendSwarmDB(m.backend, swarmID)
			return nil, false, ffErr
		}
	}
	_ = closeBackendSwarmDB(m.backend, swarmID)
	if loadErr != nil {
		if errors.Is(loadErr, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, loadErr
	}
	if st == nil || st.SwarmID == "" {
		return nil, false, nil
	}
	return st, true, nil
}

func writeFollowUpReservationAtomic(resPath string, res followUpChainReservation) error {
	if err := os.MkdirAll(filepath.Dir(resPath), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(resPath), ".res-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, resPath); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

func removeFollowUpReservation(resPath string) {
	if resPath != "" {
		_ = os.Remove(resPath)
	}
}

func findFollowUpByID(items []memoria.HandoffFollowUp, id string) (memoria.HandoffFollowUp, bool) {
	for _, fu := range items {
		if fu.FollowUpID == id {
			return fu, true
		}
	}
	return memoria.HandoffFollowUp{}, false
}

func absRepoPaths(repos []string) []string {
	var out []string
	seen := make(map[string]bool, len(repos))
	for _, r := range repos {
		trimmed := strings.TrimSpace(r)
		if trimmed == "" || hasTraversalSegment(trimmed) || !filepath.IsAbs(trimmed) {
			continue
		}
		cleaned := filepath.Clean(trimmed)
		if !seen[cleaned] {
			seen[cleaned] = true
			out = append(out, cleaned)
		}
	}
	return out
}

func sanitizeSlug(raw string) string {
	s := sanitizeName(raw)
	if len(s) > 24 {
		return s[:24]
	}
	if s == "" {
		return "item"
	}
	return s
}

func randomChainHex() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
