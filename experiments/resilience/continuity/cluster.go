package continuity

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/comlink/forum"
	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/bridge"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/modeldir"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ClusterConfig configures an in-process generational continuity cluster
// integrating experiments/resilience/{fari,modeldir,bridge} and cogitamus/memread.
type ClusterConfig struct {
	ClusterID       string
	Scope           string
	Clock           Clock
	ClockChanged    func() <-chan struct{}
	ManualClock     *ManualClock
	InitialWorkers  int
	InitialReplicas int
	WorkerRooms     map[string][]string
	DrainTimeout    time.Duration
	BindingTTL      time.Duration
	SeedFacts       []SeedFact

	ModelID            string
	CardDigest         string
	ModelInvoker       modeldir.ModelInvoker
	DisableModelAssist bool

	// BeforeCommitHook runs outside Cluster locks after a write is admitted
	// and before it commits, enabling deterministic bounded-drain & race drills.
	BeforeCommitHook func(ctx context.Context, op, factID string)

	// BeforeHandoffCutoverHook runs while writes are suspended and drain is
	// complete (prior to resuming writes), enabling deterministic suspension drills.
	BeforeHandoffCutoverHook func(ctx context.Context, targetTier Tier)
}

// Cluster orchestrates rolling generational replacement across workers, Nectere
// coordinators, Memoria coordinators, and replicas with tamper-evident ledgering,
// controlled write suspension, stale-owner fencing, rollback, and cold-reader proofs.
type Cluster struct {
	clusterID    string
	scope        string
	cfg          ClusterConfig
	clock        Clock
	clockChanged func() <-chan struct{}
	authority    nex.Identity
	authorityPub nex.Public
	ledger       *GenerationLedger
	store        *FactStore
	fence        *fari.GenerationFence
	metrics      *metricsTracker

	baseTime   time.Time
	modelID    string
	cardDigest string
	card       *modeldir.ModelCard

	recallMu sync.Mutex
	mu       sync.Mutex
	closed   bool

	currentGen   uint64
	currentEpoch uint64
	fencedEpochs map[uint64]bool
	retiredIDs   map[string]bool

	writesSuspended bool
	inFlightCount   uint64
	nextInFlightID  uint64
	inFlightEpochs  map[uint64]uint64
	drainedInWindow uint64
	drainNotify     chan struct{}
	windowSeq       uint64
	linkSeq         uint64
	instSeq         uint64
	coldSeq         uint64

	activeNC *NectereCoordinatorHandle
	activeMC *MemoriaCoordinatorHandle
	workers  map[string]*WorkerHandle
	replicas map[string]*ReplicaHandle

	allNCs      []*NectereCoordinatorHandle
	allMCs      []*MemoriaCoordinatorHandle
	allWorkers  []*WorkerHandle
	allReplicas []*ReplicaHandle

	ctrlLink   *coordCtrlLink
	recallLink *coordRecallLink
}

// NewCluster initializes a Gen-1 continuity cluster across all four tiers.
func NewCluster(cfg ClusterConfig) (*Cluster, error) {
	if cfg.ManualClock != nil {
		if cfg.Clock == nil {
			cfg.Clock = cfg.ManualClock.Now
		}
		if cfg.ClockChanged == nil {
			cfg.ClockChanged = cfg.ManualClock.Changed
		}
	}
	if cfg.Clock == nil {
		cfg.Clock = func() time.Time { return time.Now().UTC() }
	}
	if strings.TrimSpace(cfg.ClusterID) == "" {
		cfg.ClusterID = "continuity-cluster"
	}
	if strings.TrimSpace(cfg.Scope) == "" {
		cfg.Scope = "org/resilience/continuity"
	}
	if !memread.ValidScope(cfg.Scope) {
		return nil, fmt.Errorf("%w: invalid scope %q", ErrInvalidConfig, cfg.Scope)
	}
	if cfg.InitialWorkers <= 0 {
		cfg.InitialWorkers = 2
	}
	if cfg.InitialReplicas <= 0 {
		cfg.InitialReplicas = 2
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = 5 * time.Second
	}
	if cfg.BindingTTL <= 0 {
		cfg.BindingTTL = 24 * time.Hour
	}

	authID, err := nex.NewIdentity()
	if err != nil {
		return nil, err
	}
	authPub, err := authID.Public()
	if err != nil {
		return nil, err
	}
	ledger, err := NewGenerationLedger(authID)
	if err != nil {
		return nil, err
	}

	startTime := cfg.Clock().UTC()
	modelID := strings.TrimSpace(cfg.ModelID)
	if modelID == "" {
		modelID = "continuity-deterministic-v1"
	}

	var cardPtr *modeldir.ModelCard
	cardDig := strings.TrimSpace(cfg.CardDigest)
	if !cfg.DisableModelAssist {
		card := modeldir.ModelCard{
			Schema: modeldir.ModelCardSchemaV1,
			Identity: modeldir.ModelIdentity{
				ModelID: modelID,
				Domain: modeldir.FailureDomain{
					Provider:        "continuity-local",
					ServiceEndpoint: "inproc://continuity",
					ModelFamily:     "deterministic",
					HostCluster:     cfg.ClusterID,
				},
			},
			IssuerID:       "continuity-issuer",
			Revision:       1,
			IssuedAt:       startTime.Add(-1 * time.Minute),
			ExpiresAt:      startTime.Add(cfg.BindingTTL),
			Capabilities:   []modeldir.Capability{modeldir.CapChat, modeldir.CapDeterministic},
			CostUnit:       "microusd",
			Availability:   forum.AvailabilityAvailable,
			AvailableSlots: 8,
		}.Normalize()
		if err := card.Validate(); err != nil {
			return nil, err
		}
		cardPtr = &card
		if cardDig == "" {
			cardDig = modeldir.CardDigest(card)
		}
	}

	c := &Cluster{
		clusterID:      cfg.ClusterID,
		scope:          cfg.Scope,
		cfg:            cfg,
		clock:          cfg.Clock,
		clockChanged:   cfg.ClockChanged,
		authority:      authID,
		authorityPub:   authPub,
		ledger:         ledger,
		store:          NewFactStore(),
		fence:          fari.NewGenerationFence(),
		metrics:        newMetricsTracker(startTime),
		baseTime:       startTime,
		modelID:        modelID,
		cardDigest:     cardDig,
		card:           cardPtr,
		currentGen:     1,
		currentEpoch:   1,
		fencedEpochs:   make(map[uint64]bool),
		retiredIDs:     make(map[string]bool),
		inFlightEpochs: make(map[uint64]uint64),
		workers:        make(map[string]*WorkerHandle),
		replicas:       make(map[string]*ReplicaHandle),
	}

	nc, err := c.createNectereCoordinator(1, 1, "")
	if err != nil {
		return nil, err
	}
	mc, err := c.createMemoriaCoordinator(1, 1, "")
	if err != nil {
		return nil, err
	}
	c.activeNC = nc
	c.activeMC = mc
	c.allNCs = append(c.allNCs, nc)
	c.allMCs = append(c.allMCs, mc)

	for _, reg := range []struct {
		tier Tier
		id   string
		desc string
	}{
		{TierNectereCoordinator, nc.id, "bootstrap gen-1 nectere coordinator"},
		{TierMemoriaCoordinator, mc.id, "bootstrap gen-1 memoria coordinator"},
	} {
		if _, err := c.ledger.Append(LedgerEntry{
			Timestamp:  startTime,
			Generation: 1,
			Epoch:      1,
			EventKind:  EventInstanceRegistered,
			Tier:       reg.tier,
			InstanceID: reg.id,
			NewState:   StateActive,
			Details:    reg.desc,
		}); err != nil {
			return nil, err
		}
	}

	for _, sf := range cfg.SeedFacts {
		rec, err := c.store.Commit(sf.ID, sf.Room, sf.Text, mc.id, nc.id, 1, 1, startTime, startTime)
		if err != nil {
			return nil, err
		}
		if _, err := c.ledger.Append(LedgerEntry{
			Timestamp:  startTime,
			Generation: 1,
			Epoch:      1,
			EventKind:  EventFactCommitted,
			Tier:       TierMemoriaCoordinator,
			InstanceID: mc.id,
			TargetSeq:  rec.LogSeq,
			FactID:     sf.ID,
			Details:    "seed room=" + sf.Room,
		}); err != nil {
			return nil, err
		}
	}

	snap := c.store.Snapshot()
	for i := 0; i < cfg.InitialReplicas; i++ {
		rep, err := c.createReplica(1, 1, "", snap)
		if err != nil {
			return nil, err
		}
		c.replicas[rep.id] = rep
		c.allReplicas = append(c.allReplicas, rep)
		if _, err := c.ledger.Append(LedgerEntry{
			Timestamp:  startTime,
			Generation: 1,
			Epoch:      1,
			EventKind:  EventInstanceRegistered,
			Tier:       TierReplica,
			InstanceID: rep.id,
			NewState:   StateActive,
			Details:    "bootstrap gen-1 replica",
		}); err != nil {
			return nil, err
		}
	}

	for i := 0; i < cfg.InitialWorkers; i++ {
		slot := fmt.Sprintf("worker-%d", i+1)
		w, err := c.createWorker(1, 1, "", cfg.WorkerRooms[slot])
		if err != nil {
			return nil, err
		}
		c.workers[w.id] = w
		c.allWorkers = append(c.allWorkers, w)
		if _, err := c.ledger.Append(LedgerEntry{
			Timestamp:  startTime,
			Generation: 1,
			Epoch:      1,
			EventKind:  EventInstanceRegistered,
			Tier:       TierWorker,
			InstanceID: w.id,
			NewState:   StateActive,
			Details:    "bootstrap gen-1 worker",
		}); err != nil {
			return nil, err
		}
	}

	ctx := context.Background()
	ctrlLink, err := c.openCtrlLink(ctx, nc, mc, 1)
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	c.ctrlLink = ctrlLink
	mc.mu.Lock()
	mc.lastCtrlSess = ctrlLink.peerSess
	mc.mu.Unlock()

	if err := c.refreshRecallLink(ctx); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

func (c *Cluster) now() time.Time { return c.clock().UTC() }

func (c *Cluster) modelCfg(gen uint64) continuityModelCfg {
	_ = gen
	return continuityModelCfg{
		enabled:    !c.cfg.DisableModelAssist,
		modelID:    c.modelID,
		cardDigest: c.cardDigest,
		card:       c.card,
		clock:      c.clock,
		custom:     c.cfg.ModelInvoker,
	}
}

func (c *Cluster) newPeerModel(mCfg continuityModelCfg) (modeldir.ModelInvoker, error) {
	return mCfg.peerInvoker()
}

func newDeterministicInvoker(mCfg continuityModelCfg) (*modeldir.DeterministicAdapter, error) {
	return modeldir.NewDeterministicAdapter(modeldir.DeterministicConfig{
		ModelID:    mCfg.modelID,
		Provider:   "continuity-local",
		CardDigest: mCfg.cardDigest,
		Clock:      mCfg.clock,
		FallbackRule: &modeldir.ScriptedRule{
			Name:         "continuity-assist",
			ModelID:      mCfg.modelID,
			ReplyText:    "attested-continuity-recall",
			FinishReason: "stop",
			Usage:        &modeldir.TokenUsage{InputTokens: 16, OutputTokens: 8, TotalTokens: 24},
		},
	})
}

func (c *Cluster) createNectereCoordinator(gen, epoch uint64, replaces string) (*NectereCoordinatorHandle, error) {
	c.instSeq++
	id := fmt.Sprintf("nectere-coord-g%d-%d", gen, c.instSeq)
	priv, err := nex.NewIdentity()
	if err != nil {
		return nil, err
	}
	pub, err := priv.Public()
	if err != nil {
		return nil, err
	}
	host, err := bridge.NewHost(id, c.clock, nil)
	if err != nil {
		return nil, err
	}
	var auditor *modeldir.AuditedInvoker
	mCfg := c.modelCfg(gen)
	if mCfg.enabled {
		inner, err := c.newPeerModel(mCfg)
		if err != nil {
			return nil, err
		}
		auditor, err = modeldir.NewAuditedInvoker(inner, mCfg.card, modeldir.AuditPolicy{
			RequiredCapabilities: []modeldir.Capability{modeldir.CapChat},
		}, modeldir.WithAuditClock(c.clock))
		if err != nil {
			return nil, err
		}
	}
	return &NectereCoordinatorHandle{
		cluster:  c,
		id:       id,
		gen:      gen,
		identity: priv,
		pub:      pub,
		host:     host,
		auditor:  auditor,
		cardDig:  mCfg.cardDigest,
		epoch:    epoch,
		state:    StateActive,
		replaces: replaces,
	}, nil
}

func (c *Cluster) createMemoriaCoordinator(gen, epoch uint64, replaces string) (*MemoriaCoordinatorHandle, error) {
	c.instSeq++
	id := fmt.Sprintf("memoria-coord-g%d-%d", gen, c.instSeq)
	priv, err := nex.NewIdentity()
	if err != nil {
		return nil, err
	}
	pub, err := priv.Public()
	if err != nil {
		return nil, err
	}
	return &MemoriaCoordinatorHandle{
		cluster:  c,
		id:       id,
		gen:      gen,
		identity: priv,
		pub:      pub,
		epoch:    epoch,
		state:    StateActive,
		replaces: replaces,
	}, nil
}

func (c *Cluster) createReplica(gen, epoch uint64, replaces string, snap StoreSnapshot) (*ReplicaHandle, error) {
	c.instSeq++
	id := fmt.Sprintf("replica-g%d-%d", gen, c.instSeq)
	priv, err := nex.NewIdentity()
	if err != nil {
		return nil, err
	}
	pub, err := priv.Public()
	if err != nil {
		return nil, err
	}
	rep := &ReplicaHandle{
		cluster:  c,
		id:       id,
		gen:      gen,
		identity: priv,
		pub:      pub,
		epoch:    epoch,
		state:    StateActive,
		replaces: replaces,
	}
	if err := rep.SyncFrom(snap, epoch); err != nil {
		return nil, err
	}
	return rep, nil
}

func (c *Cluster) createWorker(gen, epoch uint64, replaces string, allowedRooms []string) (*WorkerHandle, error) {
	c.instSeq++
	id := fmt.Sprintf("worker-g%d-%d", gen, c.instSeq)
	priv, err := nex.NewIdentity()
	if err != nil {
		return nil, err
	}
	pub, err := priv.Public()
	if err != nil {
		return nil, err
	}
	allRooms := len(allowedRooms) == 0
	rooms := slices.Clone(allowedRooms)
	slices.Sort(rooms)
	grantBind := fari.ControlBinding{
		Protocol:      fari.Protocol,
		Principal:     id,
		PeerPrincipal: c.clusterID,
		SessionID:     "worker-grant-" + id,
		Generation:    gen,
		Parent: fari.ParentRef{
			ParentSwarmID:   c.clusterID,
			ParentTaskName:  "worker-lease",
			ParentSessionID: fmt.Sprintf("epoch-%d", epoch),
		},
		Expiry: c.now().Add(c.cfg.BindingTTL),
		Limits: fari.Limits{
			MaxCalls:      10000,
			MaxFrames:     100000,
			MaxBytes:      64 << 20,
			MaxTokens:     10_000_000,
			AllowedScopes: []string{c.scope},
		},
	}
	grant, err := fari.MintGrant(c.authority, grantBind, pub)
	if err != nil {
		return nil, err
	}
	return &WorkerHandle{
		cluster:      c,
		id:           id,
		gen:          gen,
		identity:     priv,
		pub:          pub,
		allowedRooms: rooms,
		allRooms:     allRooms,
		epoch:        epoch,
		state:        StateActive,
		replaces:     replaces,
		grant:        grant,
	}, nil
}

// Close cleanly shuts down all active Fari sessions and background goroutines.
func (c *Cluster) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	ctrl := c.ctrlLink
	rec := c.recallLink
	c.ctrlLink = nil
	c.recallLink = nil
	c.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	closeRecallLink(ctx, rec)
	closeCtrlLink(ctx, ctrl)
	return nil
}

// Ledger returns the tamper-evident GenerationLedger.
func (c *Cluster) Ledger() *GenerationLedger { return c.ledger }

// Store returns the authoritative FactStore.
func (c *Cluster) Store() *FactStore { return c.store }

// GenerationFence returns the shared fari.GenerationFence enforcing monotonic generations.
func (c *Cluster) GenerationFence() *fari.GenerationFence { return c.fence }

// CurrentGeneration returns the highest active generation across the cluster.
func (c *Cluster) CurrentGeneration() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.currentGen
}

// CurrentEpoch returns the current linearizable ownership epoch.
func (c *Cluster) CurrentEpoch() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.currentEpoch
}

// Metrics returns an exact UnavailabilitySnapshot calculated from the injected clock.
func (c *Cluster) Metrics() UnavailabilitySnapshot {
	return c.metrics.snapshot(c.now())
}

// ActiveNectereCoordinator returns the active Nectere coordinator handle.
func (c *Cluster) ActiveNectereCoordinator() *NectereCoordinatorHandle {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.activeNC
}

// ActiveMemoriaCoordinator returns the active Memoria coordinator handle.
func (c *Cluster) ActiveMemoriaCoordinator() *MemoriaCoordinatorHandle {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.activeMC
}

// ActiveWorkers returns all currently active worker handles sorted by ID.
func (c *Cluster) ActiveWorkers() []*WorkerHandle {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*WorkerHandle, 0, len(c.workers))
	for _, w := range c.workers {
		if w.State() == StateActive {
			out = append(out, w)
		}
	}
	slices.SortFunc(out, func(a, b *WorkerHandle) int { return strings.Compare(a.id, b.id) })
	return out
}

// ActiveReplicas returns all currently active replica handles sorted by ID.
func (c *Cluster) ActiveReplicas() []*ReplicaHandle {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*ReplicaHandle, 0, len(c.replicas))
	for _, r := range c.replicas {
		if r.State() == StateActive {
			out = append(out, r)
		}
	}
	slices.SortFunc(out, func(a, b *ReplicaHandle) int { return strings.Compare(a.id, b.id) })
	return out
}

// AllInstances returns immutable records of every instance across all tiers and generations.
func (c *Cluster) AllInstances() []InstanceRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]InstanceRecord, 0, len(c.allNCs)+len(c.allMCs)+len(c.allWorkers)+len(c.allReplicas))
	for _, nc := range c.allNCs {
		out = append(out, nc.record())
	}
	for _, mc := range c.allMCs {
		out = append(out, mc.record())
	}
	for _, w := range c.allWorkers {
		out = append(out, w.record())
	}
	for _, r := range c.allReplicas {
		out = append(out, r.record())
	}
	return out
}

// Population returns the exact active/draining/retired counts per (Generation, Tier).
func (c *Cluster) Population() []TierGenCount { return c.ledger.Population() }

// RemainingInGeneration returns the count of non-retired (active + draining)
// instances across all four tiers belonging to generation gen.
func (c *Cluster) RemainingInGeneration(gen uint64) uint64 {
	var rem uint64
	for _, p := range c.ledger.Population() {
		if p.Generation == gen {
			rem += p.Active + p.Draining
		}
	}
	return rem
}

// RemainingBelow returns the count of non-retired instances across all tiers with Generation < targetGen.
func (c *Cluster) RemainingBelow(targetGen uint64) uint64 {
	var rem uint64
	for _, p := range c.ledger.Population() {
		if p.Generation < targetGen {
			rem += p.Active + p.Draining
		}
	}
	return rem
}

// Gen1Remaining returns the total active + draining Gen-1 instances across all tiers.
func (c *Cluster) Gen1Remaining() uint64 { return c.RemainingInGeneration(1) }

// NewColdReader constructs a brand-new post-replacement ColdReader with zero cached state.
func (c *Cluster) NewColdReader(ctx context.Context, cfg ColdReaderConfig) (*ColdReader, error) {
	return c.newColdReader(ctx, cfg)
}

func (c *Cluster) selectReplicaLocked(replicaID string) (*ReplicaHandle, error) {
	if replicaID != "" {
		if rep, ok := c.replicas[replicaID]; ok {
			return rep, nil
		}
		for _, candidate := range c.allReplicas {
			if candidate.id == replicaID {
				return candidate, nil
			}
		}
		return nil, ErrNoActiveReplica
	}
	var ids []string
	for id, r := range c.replicas {
		if r.State() == StateActive {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil, ErrNoActiveReplica
	}
	slices.Sort(ids)
	return c.replicas[ids[0]], nil
}

// ReplaceWorker performs rolling replacement of oldWorkerID onto the next generation.
func (c *Cluster) ReplaceWorker(ctx context.Context, oldWorkerID string) (*WorkerHandle, error) {
	return c.replaceWorkerToGen(ctx, oldWorkerID, 0)
}

// ReplaceAllWorkers replaces every active worker with Generation < targetGen.
func (c *Cluster) ReplaceAllWorkers(ctx context.Context, targetGen uint64) ([]*WorkerHandle, error) {
	if targetGen < 2 {
		return nil, fmt.Errorf("%w: targetGen must be >= 2", ErrInvalidConfig)
	}
	c.mu.Lock()
	var toReplace []string
	for id, w := range c.workers {
		if w.State() == StateActive && w.gen < targetGen {
			toReplace = append(toReplace, id)
		}
	}
	slices.Sort(toReplace)
	c.mu.Unlock()

	created := make([]*WorkerHandle, 0, len(toReplace))
	for _, oldID := range toReplace {
		w, err := c.replaceWorkerToGen(ctx, oldID, targetGen)
		if err != nil {
			return created, err
		}
		created = append(created, w)
	}
	return created, nil
}

func (c *Cluster) replaceWorkerToGen(ctx context.Context, oldWorkerID string, targetGen uint64) (*WorkerHandle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.recallMu.Lock()
	defer c.recallMu.Unlock()

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClusterClosed
	}
	oldW, ok := c.workers[oldWorkerID]
	if !ok || oldW.State() != StateActive {
		c.mu.Unlock()
		return nil, fmt.Errorf("%w: worker %s not active", ErrStaleOwner, oldWorkerID)
	}
	if targetGen == 0 {
		targetGen = maxU64(oldW.gen+1, c.currentGen)
	}
	if targetGen <= oldW.gen {
		c.mu.Unlock()
		return nil, fmt.Errorf("%w: targetGen %d <= worker gen %d", ErrInvalidConfig, targetGen, oldW.gen)
	}

	newW, err := c.createWorker(targetGen, c.currentEpoch, oldW.id, oldW.allowedRooms)
	if err != nil {
		c.mu.Unlock()
		return nil, err
	}
	newW.allRooms = oldW.allRooms
	c.mu.Unlock()

	if err := c.refreshRecallLinkWithSwapUnlocked(ctx, oldW, newW); err != nil {
		return nil, err
	}
	return newW, nil
}

func (c *Cluster) commitWorkerSwapLocked(oldW, newW *WorkerHandle) error {
	curOld, ok := c.workers[oldW.id]
	if !ok || curOld != oldW || oldW.State() != StateActive {
		return fmt.Errorf("%w: worker %s not active", ErrStaleOwner, oldW.id)
	}
	newW.mu.Lock()
	newW.epoch = c.currentEpoch
	newW.mu.Unlock()

	c.workers[newW.id] = newW
	c.allWorkers = append(c.allWorkers, newW)

	now := c.now()
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  now,
		Generation: newW.gen,
		Epoch:      c.currentEpoch,
		EventKind:  EventInstanceRegistered,
		Tier:       TierWorker,
		InstanceID: newW.id,
		NewState:   StateActive,
		ReplacedID: oldW.id,
		Details:    "rolling worker replacement",
	})

	oldW.mu.Lock()
	oldW.state = StateDraining
	oldW.mu.Unlock()
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  now,
		Generation: oldW.gen,
		Epoch:      c.currentEpoch,
		EventKind:  EventInstanceDraining,
		Tier:       TierWorker,
		InstanceID: oldW.id,
		PrevState:  StateActive,
		NewState:   StateDraining,
	})

	oldW.mu.Lock()
	oldW.state = StateRetired
	oldW.replacedBy = newW.id
	oldW.reader = nil
	oldW.mu.Unlock()
	delete(c.workers, oldW.id)
	c.retiredIDs[oldW.id] = true
	if newW.gen > c.currentGen {
		c.currentGen = newW.gen
	}
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  now,
		Generation: oldW.gen,
		Epoch:      c.currentEpoch,
		EventKind:  EventInstanceRetired,
		Tier:       TierWorker,
		InstanceID: oldW.id,
		PrevState:  StateDraining,
		NewState:   StateRetired,
		Details:    "replaced_by=" + newW.id,
	})
	c.metrics.recordHandoff()
	return nil
}

// ReplaceReplica performs rolling replacement of oldReplicaID with controlled
// write suspension, bounded drain, snapshot parity verification, and retirement.
func (c *Cluster) ReplaceReplica(ctx context.Context, oldReplicaID string, targetGen uint64) (*ReplicaHandle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClusterClosed
	}
	oldRep, ok := c.replicas[oldReplicaID]
	if !ok || oldRep.State() != StateActive {
		c.mu.Unlock()
		return nil, fmt.Errorf("%w: replica %s not active", ErrStaleOwner, oldReplicaID)
	}
	if targetGen == 0 {
		targetGen = maxU64(oldRep.gen+1, c.currentGen)
	}
	if targetGen <= oldRep.gen {
		c.mu.Unlock()
		return nil, fmt.Errorf("%w: targetGen %d <= replica gen %d", ErrInvalidConfig, targetGen, oldRep.gen)
	}
	oldGen := oldRep.gen
	preSnap := c.store.Snapshot()
	newRep, err := c.createReplica(targetGen, c.currentEpoch, oldRep.id, preSnap)
	if err != nil {
		c.mu.Unlock()
		return nil, err
	}
	c.replicas[newRep.id] = newRep
	c.allReplicas = append(c.allReplicas, newRep)
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  c.now(),
		Generation: newRep.gen,
		Epoch:      c.currentEpoch,
		EventKind:  EventInstanceRegistered,
		Tier:       TierReplica,
		InstanceID: newRep.id,
		NewState:   StateActive,
		ReplacedID: oldRep.id,
		Details:    "replica provisioned and pre-synced",
	})
	c.mu.Unlock()

	if err := c.suspendAndDrain(ctx, "replica-handoff:"+oldRep.id, TierReplica, oldGen, targetGen); err != nil {
		// Retire standby replica cleanly on drain abort so failed handoff does not leak extra replicas.
		c.mu.Lock()
		c.retireReplicaLocked(newRep, "", "aborted on drain timeout")
		c.mu.Unlock()
		return nil, err
	}
	if c.cfg.BeforeHandoffCutoverHook != nil {
		c.cfg.BeforeHandoffCutoverHook(ctx, TierReplica)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	oldEpoch := c.currentEpoch
	c.fencedEpochs[oldEpoch] = true
	c.currentEpoch++
	newEpoch := c.currentEpoch
	c.updateCoordinatorEpochsLocked(newEpoch)

	finalSnap := c.store.Snapshot()
	if err := newRep.SyncFrom(finalSnap, newEpoch); err != nil {
		return nil, err
	}
	if newRep.SyncedDigest() != finalSnap.StateDigest {
		return nil, ErrReplicaOutOfSync
	}

	c.retireReplicaLocked(oldRep, newRep.id, "replaced_by="+newRep.id)
	if targetGen > c.currentGen {
		c.currentGen = targetGen
	}
	c.metrics.recordHandoff()
	c.writesSuspended = false
	c.metrics.endSuspension(now, targetGen, newEpoch)
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  now,
		Generation: targetGen,
		Epoch:      newEpoch,
		EventKind:  EventWriteResumed,
		Tier:       TierReplica,
		InstanceID: newRep.id,
		Details:    "replica handoff complete",
	})
	return newRep, nil
}

func (c *Cluster) retireReplicaLocked(rep *ReplicaHandle, replacedBy, details string) {
	now := c.now()
	rep.mu.Lock()
	rep.state = StateDraining
	rep.mu.Unlock()
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  now,
		Generation: rep.gen,
		Epoch:      c.currentEpoch,
		EventKind:  EventInstanceDraining,
		Tier:       TierReplica,
		InstanceID: rep.id,
		PrevState:  StateActive,
		NewState:   StateDraining,
	})
	rep.mu.Lock()
	rep.state = StateRetired
	rep.replacedBy = replacedBy
	rep.mu.Unlock()
	delete(c.replicas, rep.id)
	c.retiredIDs[rep.id] = true
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  now,
		Generation: rep.gen,
		Epoch:      c.currentEpoch,
		EventKind:  EventInstanceRetired,
		Tier:       TierReplica,
		InstanceID: rep.id,
		PrevState:  StateDraining,
		NewState:   StateRetired,
		Details:    details,
	})
}

// ReplaceAllReplicas replaces every active replica with Generation < targetGen.
func (c *Cluster) ReplaceAllReplicas(ctx context.Context, targetGen uint64) ([]*ReplicaHandle, error) {
	if targetGen < 2 {
		return nil, fmt.Errorf("%w: targetGen must be >= 2", ErrInvalidConfig)
	}
	c.mu.Lock()
	var toReplace []string
	for id, r := range c.replicas {
		if r.State() == StateActive && r.gen < targetGen {
			toReplace = append(toReplace, id)
		}
	}
	slices.Sort(toReplace)
	c.mu.Unlock()

	created := make([]*ReplicaHandle, 0, len(toReplace))
	for _, oldID := range toReplace {
		rep, err := c.ReplaceReplica(ctx, oldID, targetGen)
		if err != nil {
			return created, err
		}
		created = append(created, rep)
	}
	return created, nil
}

// ReplaceMemoriaCoordinator performs controlled write suspension, bounded drain,
// Fari GenerationFence retirement, and cutover to a new-generation Memoria coordinator.
func (c *Cluster) ReplaceMemoriaCoordinator(ctx context.Context, targetGen uint64) (*MemoriaCoordinatorHandle, error) {
	if err := c.replaceCoordinator(ctx, TierMemoriaCoordinator, targetGen); err != nil {
		return nil, err
	}
	return c.ActiveMemoriaCoordinator(), nil
}

// ReplaceNectereCoordinator performs controlled write suspension, bounded drain,
// ownership & AuditedInvoker transfer, Fari GenerationFence retirement, and cutover
// to a new-generation Nectere coordinator.
func (c *Cluster) ReplaceNectereCoordinator(ctx context.Context, targetGen uint64) (*NectereCoordinatorHandle, error) {
	if err := c.replaceCoordinator(ctx, TierNectereCoordinator, targetGen); err != nil {
		return nil, err
	}
	return c.ActiveNectereCoordinator(), nil
}

func (c *Cluster) replaceCoordinator(ctx context.Context, tier Tier, targetGen uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrClusterClosed
	}
	nc := c.activeNC
	mc := c.activeMC
	if nc == nil || mc == nil {
		c.mu.Unlock()
		return ErrStaleOwner
	}
	var oldID string
	var oldGen uint64
	if tier == TierMemoriaCoordinator {
		oldID, oldGen = mc.id, mc.gen
	} else {
		oldID, oldGen = nc.id, nc.gen
	}
	if targetGen == 0 {
		targetGen = maxU64(oldGen+1, c.currentGen)
	}
	if targetGen <= oldGen {
		c.mu.Unlock()
		return fmt.Errorf("%w: targetGen %d <= %s gen %d", ErrInvalidConfig, targetGen, tier, oldGen)
	}
	c.mu.Unlock()

	reason := "memoria-coordinator-handoff"
	if tier == TierNectereCoordinator {
		reason = "nectere-coordinator-handoff"
	}
	if err := c.suspendAndDrain(ctx, reason, tier, oldGen, targetGen); err != nil {
		return err
	}
	if c.cfg.BeforeHandoffCutoverHook != nil {
		c.cfg.BeforeHandoffCutoverHook(ctx, tier)
	}

	c.recallMu.Lock()
	defer c.recallMu.Unlock()

	c.mu.Lock()
	oldCtrl := c.ctrlLink
	oldRecall := c.recallLink
	c.ctrlLink = nil
	c.recallLink = nil

	drainAt := c.now()
	if tier == TierMemoriaCoordinator {
		mc.mu.Lock()
		mc.state = StateDraining
		mc.mu.Unlock()
	} else {
		nc.mu.Lock()
		nc.state = StateDraining
		nc.mu.Unlock()
	}
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  drainAt,
		Generation: oldGen,
		Epoch:      c.currentEpoch,
		EventKind:  EventInstanceDraining,
		Tier:       tier,
		InstanceID: oldID,
		PrevState:  StateActive,
		NewState:   StateDraining,
	})
	c.mu.Unlock()

	closeRecallLink(ctx, oldRecall)
	closeCtrlLink(ctx, oldCtrl)

	c.mu.Lock()
	now := c.now()
	oldEpoch := c.currentEpoch
	c.fencedEpochs[oldEpoch] = true
	c.currentEpoch++
	newEpoch := c.currentEpoch
	if targetGen > c.currentGen {
		c.currentGen = targetGen
	}

	var newID string
	if tier == TierMemoriaCoordinator {
		newMC, err := c.createMemoriaCoordinator(targetGen, newEpoch, oldID)
		if err != nil {
			c.mu.Unlock()
			return err
		}
		c.allMCs = append(c.allMCs, newMC)
		c.activeMC = newMC
		mc.mu.Lock()
		mc.state = StateRetired
		mc.replacedBy = newMC.id
		mc.mu.Unlock()
		mc = newMC
		newID = newMC.id
	} else {
		newNC, err := c.createNectereCoordinator(targetGen, newEpoch, oldID)
		if err != nil {
			c.mu.Unlock()
			return err
		}
		c.allNCs = append(c.allNCs, newNC)
		c.activeNC = newNC
		nc.mu.Lock()
		nc.state = StateRetired
		nc.replacedBy = newNC.id
		nc.mu.Unlock()
		nc = newNC
		newID = newNC.id
	}
	c.retiredIDs[oldID] = true
	c.updateCoordinatorEpochsLocked(newEpoch)

	if err := c.syncActiveReplicasLocked(c.store.Snapshot(), newEpoch); err != nil {
		c.mu.Unlock()
		return err
	}

	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  now,
		Generation: targetGen,
		Epoch:      newEpoch,
		EventKind:  EventInstanceRegistered,
		Tier:       tier,
		InstanceID: newID,
		NewState:   StateActive,
		ReplacedID: oldID,
		Details:    reason + " cutover",
	})
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  now,
		Generation: oldGen,
		Epoch:      newEpoch,
		EventKind:  EventInstanceRetired,
		Tier:       tier,
		InstanceID: oldID,
		PrevState:  StateDraining,
		NewState:   StateRetired,
		Details:    "replaced_by=" + newID,
	})
	linkGen := maxU64(nc.gen, mc.gen)
	c.mu.Unlock()

	newCtrl, err := c.openCtrlLink(ctx, nc, mc, linkGen)
	if err != nil {
		return err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		closeCtrlLink(ctx, newCtrl)
		return ErrClusterClosed
	}
	c.ctrlLink = newCtrl
	mc.mu.Lock()
	mc.lastCtrlSess = newCtrl.peerSess
	mc.mu.Unlock()
	c.mu.Unlock()

	if err := c.refreshRecallLinkUnlocked(ctx); err != nil {
		return err
	}

	c.mu.Lock()
	resumeAt := c.now()
	c.writesSuspended = false
	c.metrics.recordHandoff()
	c.metrics.endSuspension(resumeAt, targetGen, newEpoch)
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  resumeAt,
		Generation: targetGen,
		Epoch:      newEpoch,
		EventKind:  EventWriteResumed,
		Tier:       tier,
		InstanceID: newID,
		Details:    reason + " complete",
	})
	c.mu.Unlock()
	return nil
}

func (c *Cluster) updateCoordinatorEpochsLocked(epoch uint64) {
	if c.activeNC != nil {
		c.activeNC.mu.Lock()
		c.activeNC.epoch = epoch
		c.activeNC.mu.Unlock()
	}
	if c.activeMC != nil {
		c.activeMC.mu.Lock()
		c.activeMC.epoch = epoch
		c.activeMC.mu.Unlock()
	}
}

// RolloutGeneration executes a complete 100% rolling generational replacement
// across replicas, Memoria coordinator, Nectere coordinator, and workers until
// zero instances below targetGen remain active or draining in any tier.
func (c *Cluster) RolloutGeneration(ctx context.Context, targetGen uint64) (RolloutReport, error) {
	if targetGen < 2 {
		return RolloutReport{}, fmt.Errorf("%w: targetGen must be >= 2", ErrInvalidConfig)
	}
	c.mu.Lock()
	fromGen := c.currentGen
	startEpoch := c.currentEpoch
	beforeRetired := make(map[string]bool, len(c.retiredIDs))
	for id := range c.retiredIDs {
		beforeRetired[id] = true
	}
	c.mu.Unlock()

	var newIDs []string
	reps, err := c.ReplaceAllReplicas(ctx, targetGen)
	if err != nil {
		return RolloutReport{}, err
	}
	for _, r := range reps {
		newIDs = append(newIDs, r.id)
	}

	if mc := c.ActiveMemoriaCoordinator(); mc != nil && mc.gen < targetGen {
		newMC, err := c.ReplaceMemoriaCoordinator(ctx, targetGen)
		if err != nil {
			return RolloutReport{}, err
		}
		newIDs = append(newIDs, newMC.id)
	}

	if nc := c.ActiveNectereCoordinator(); nc != nil && nc.gen < targetGen {
		newNC, err := c.ReplaceNectereCoordinator(ctx, targetGen)
		if err != nil {
			return RolloutReport{}, err
		}
		newIDs = append(newIDs, newNC.id)
	}

	ws, err := c.ReplaceAllWorkers(ctx, targetGen)
	if err != nil {
		return RolloutReport{}, err
	}
	for _, w := range ws {
		newIDs = append(newIDs, w.id)
	}

	if rem := c.RemainingBelow(targetGen); rem != 0 {
		return RolloutReport{}, fmt.Errorf("%w: %d instances remain below gen %d", ErrIncompleteReplacement, rem, targetGen)
	}
	if err := c.VerifyInvariants(); err != nil {
		return RolloutReport{}, err
	}

	c.mu.Lock()
	var retiredNow []string
	for id := range c.retiredIDs {
		if !beforeRetired[id] {
			retiredNow = append(retiredNow, id)
		}
	}
	slices.Sort(retiredNow)
	endEpoch := c.currentEpoch
	c.mu.Unlock()

	return RolloutReport{
		FromGen:       fromGen,
		ToGen:         targetGen,
		StartEpoch:    startEpoch,
		EndEpoch:      endEpoch,
		RetiredIDs:    retiredNow,
		NewIDs:        newIDs,
		Gen1Remaining: c.Gen1Remaining(),
		Population:    c.Population(),
		Metrics:       c.Metrics(),
	}, nil
}

// VerifyInvariants validates ledger integrity, linearizable zero-split-brain
// commit log, active replica sync parity, active model audit ledger, and
// generation coverage across all four tiers.
func (c *Cluster) VerifyInvariants() error {
	if err := c.ledger.Verify(c.authorityPub); err != nil {
		return err
	}
	if err := c.store.VerifyCommitLog(); err != nil {
		return err
	}
	commits := c.store.CommitLog()
	wins := c.Metrics().Windows
	for _, rec := range commits {
		for _, w := range wins {
			if rec.CommittedAt.After(w.DrainCompletedAt) && rec.CommittedAt.Before(w.ResumedAt) {
				return fmt.Errorf("%w: commit seq=%d committed at %s inside quiesced suspension window %d [%s, %s)",
					ErrSplitBrain, rec.LogSeq, rec.CommittedAt, w.WindowID, w.DrainCompletedAt, w.ResumedAt)
			}
		}
	}
	snap := c.store.Snapshot()
	for _, rep := range c.ActiveReplicas() {
		if rep.SyncedLogSeq() != snap.LogSeq || rep.SyncedDigest() != snap.StateDigest {
			return fmt.Errorf("%w: replica %s seq=%d/%d digest mismatch", ErrReplicaOutOfSync, rep.id, rep.SyncedLogSeq(), snap.LogSeq)
		}
	}
	nc := c.ActiveNectereCoordinator()
	if nc == nil || nc.State() != StateActive {
		return ErrStaleOwner
	}
	if nc.auditor != nil {
		if err := nc.auditor.VerifyLedger(); err != nil {
			return err
		}
	}
	mc := c.ActiveMemoriaCoordinator()
	if mc == nil || mc.State() != StateActive {
		return ErrStaleOwner
	}
	if len(c.ActiveWorkers()) == 0 || len(c.ActiveReplicas()) == 0 {
		return ErrIncompleteReplacement
	}
	return nil
}
