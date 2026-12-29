package swarm

import (
	"cmp"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/impact"
	"github.com/WillBeebe/nectere/v2/internal/memrouting"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
)

const memroutingDefaultRoom = "default"

var memroutingInitMu sync.Mutex

// memroutingStore holds per-Manager live and Design-B pinned SHA-256 Memoria
// routing advisors under <dataDir>/memoria/memrouting. Strictly advisory:
// never mutates Nexum leases, overrides strict_model_pin, or logs transcripts.
type memroutingStore struct {
	mu         sync.Mutex
	storeDir   string
	memoryOnly bool
	curVersion string
	epoch      uint64
	live       *memrouting.Advisor
	catalog    *modeltaper.Catalog
	swarmPins  map[string]*memrouting.Advisor
	recorded   map[string]struct{}
	dirtyObs   int
}

func resolveMemroutingCatalog() *modeltaper.Catalog {
	if cat := modeltaper.Active(); cat != nil {
		return cat
	}
	if cat, err := modeltaper.BuiltinCatalog(); err == nil {
		return cat
	}
	return nil
}

func newMemroutingStore(dataDir string) *memroutingStore {
	if isBenchmarkJevEnv() {
		return nil
	}
	cat := resolveMemroutingCatalog()
	cfg := memrouting.DefaultProbeConfig()
	trimmedDir := strings.TrimSpace(dataDir)
	if trimmedDir == "" {
		adv, err := memrouting.NewAdvisor(cat, cfg)
		if err != nil {
			return nil
		}
		return &memroutingStore{
			memoryOnly: true,
			live:       adv,
			catalog:    cat,
			swarmPins:  make(map[string]*memrouting.Advisor),
			recorded:   make(map[string]struct{}),
		}
	}

	storeDir := filepath.Join(trimmedDir, "memoria", "memrouting")
	var adv *memrouting.Advisor
	var curVer string
	var epoch uint64

	if recVer, rErr := memrouting.RecoverLock(storeDir, memroutingDefaultRoom); rErr != nil {
		log.Printf("memrouting: recover lock failed, falling back to in-memory advisor: %v", rErr)
	} else if recVer != "" {
		curVer = recVer
		if root, oErr := os.OpenRoot(storeDir); oErr == nil {
			loaded, pErr := memrouting.OpenPinnedAdvisor(root.FS(), memroutingDefaultRoom, recVer, cat, cfg)
			if snap, sErr := memrouting.OpenSnapshot(root.FS(), memroutingDefaultRoom, recVer); sErr == nil {
				epoch = snap.Epoch
			}
			_ = root.Close()
			if pErr == nil && loaded != nil && loaded.IsPinned() {
				adv = loaded
			} else if pErr != nil {
				// Preserve fail-safe abstaining advisor on tamper/corrupt snapshot.
				adv = loaded
				log.Printf("memrouting: pinned snapshot %s failed verification, abstaining: %v", recVer, pErr)
			}
		}
	}
	if adv == nil {
		var err error
		adv, err = memrouting.NewAdvisor(cat, cfg)
		if err != nil {
			return nil
		}
	}
	return &memroutingStore{
		storeDir:   storeDir,
		curVersion: curVer,
		epoch:      epoch,
		live:       adv,
		catalog:    cat,
		swarmPins:  make(map[string]*memrouting.Advisor),
		recorded:   make(map[string]struct{}),
	}
}

func (s *memroutingStore) Close() {
	if s == nil {
		return
	}
	s.sealIfDirty()
	s.mu.Lock()
	clear(s.swarmPins)
	s.mu.Unlock()
}

func (s *memroutingStore) sealIfDirty() {
	if s == nil || s.memoryOnly || s.storeDir == "" {
		return
	}
	s.mu.Lock()
	if s.dirtyObs == 0 || s.live == nil || !s.live.IsPinned() {
		s.mu.Unlock()
		return
	}
	prevVer := s.curVersion
	nextEpoch := s.epoch + 1
	adv := s.live
	storeDir := s.storeDir
	s.mu.Unlock()

	ver, err := adv.SealSnapshot(storeDir, memroutingDefaultRoom, prevVer, nextEpoch)
	if err != nil {
		return
	}
	s.mu.Lock()
	if s.curVersion == prevVer {
		s.curVersion = ver
		s.epoch = nextEpoch
		s.dirtyObs = 0
	}
	s.mu.Unlock()
}

// MemoriaBriefSummary returns a compact, read-only advisory status for WorkspaceBrief.
func (s *memroutingStore) MemoriaBriefSummary() *workspace.BriefMemoriaSummary {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	curVer := s.curVersion
	adv := s.live
	s.mu.Unlock()
	if adv == nil {
		return nil
	}
	recs := adv.Domains.ExportRecords()
	partners := adv.Partners.ExportPartners()
	var shifted []string
	for _, r := range recs {
		if ok, _ := adv.Domains.DetectShift(r.Domain, r.Model, memrouting.DefaultShiftMinRecent); ok {
			tag := r.Domain + ":" + r.Model
			if !slices.Contains(shifted, tag) {
				shifted = append(shifted, tag)
			}
		}
	}
	slices.Sort(shifted)
	if len(shifted) > 6 {
		shifted = shifted[:6]
	}
	return &workspace.BriefMemoriaSummary{
		Room:         memroutingDefaultRoom,
		VersionPin:   curVer,
		DomainCells:  len(recs),
		PartnerCells: len(partners),
		Shifted:      shifted,
	}
}

func memroutingTaskDomain(costTier string, readOnly bool) string {
	tier := strings.ToLower(strings.TrimSpace(costTier))
	switch tier {
	case "trivial", "low":
		tier = "trivial"
	case "standard", "medium":
		tier = "standard"
	case "complex", "high":
		tier = "complex"
	case "critical", "max":
		tier = "critical"
	default:
		tier = "auto"
	}
	mode := "rw"
	if readOnly {
		mode = "ro"
	}
	return "tier:" + tier + ":" + mode
}

func memroutingModelToken(mem *MemberRecord) string {
	if mem == nil {
		return ""
	}
	raw := cmp.Or(strings.TrimSpace(mem.ModelEnum), cmp.Or(strings.TrimSpace(mem.ModelRequested), strings.TrimSpace(mem.ModelLabel)))
	return sanitizeMemroutingToken(raw)
}

func sanitizeMemroutingToken(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(min(len(raw), 128))
	for i := 0; i < len(raw) && b.Len() < 128; i++ {
		c := raw[i]
		switch {
		case (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == ':' || c == '/' || c == '-':
			b.WriteByte(c)
		default:
			if b.Len() > 0 {
				b.WriteByte('_')
			}
		}
	}
	tok := strings.Trim(b.String(), "_.-:/")
	if len(tok) == 0 || !memrouting.ValidToken(tok) {
		return ""
	}
	return tok
}

func (s *memroutingStore) pinSwarm(swarmID, rootSwarmID string, isLiveTraffic bool) *memrouting.Advisor {
	if s == nil || swarmID == "" || !isLiveTraffic || isBenchmarkJevEnv() {
		return nil
	}
	s.mu.Lock()
	if existing := s.swarmPins[swarmID]; existing != nil {
		s.mu.Unlock()
		return existing
	}
	if rootSwarmID != "" && rootSwarmID != swarmID {
		if rootAdv := s.swarmPins[rootSwarmID]; rootAdv != nil {
			s.swarmPins[swarmID] = rootAdv
			s.mu.Unlock()
			return rootAdv
		}
	}
	curVer := s.curVersion
	storeDir := s.storeDir
	cat := s.catalog
	live := s.live
	s.mu.Unlock()

	var adv *memrouting.Advisor
	if curVer != "" && storeDir != "" {
		if root, err := os.OpenRoot(storeDir); err == nil {
			loaded, pErr := memrouting.OpenPinnedAdvisor(root.FS(), memroutingDefaultRoom, curVer, cat, memrouting.DefaultProbeConfig())
			_ = root.Close()
			if pErr != nil && loaded != nil {
				// Fail closed to abstention on tamper/corrupt snapshot.
				adv = loaded
			} else if pErr == nil && loaded != nil && loaded.IsPinned() {
				adv = loaded
			}
		}
	}
	if adv == nil {
		if created, err := memrouting.NewAdvisor(cat, memrouting.DefaultProbeConfig()); err == nil {
			if live != nil && live.IsPinned() {
				if recs := live.Domains.ExportRecords(); len(recs) > 0 {
					_ = created.Domains.LoadRecords(recs)
				}
				if ps := live.Partners.ExportPartners(); len(ps) > 0 {
					_ = created.Partners.LoadPartners(ps)
				}
			}
			adv = created
		} else {
			adv = live
		}
	}

	s.mu.Lock()
	if cur := s.swarmPins[swarmID]; cur != nil {
		s.mu.Unlock()
		return cur
	}
	s.swarmPins[swarmID] = adv
	s.mu.Unlock()
	return adv
}

func (s *memroutingStore) unpinSwarm(swarmID string) {
	if s == nil || swarmID == "" {
		return
	}
	s.mu.Lock()
	delete(s.swarmPins, swarmID)
	s.mu.Unlock()
}

func (s *memroutingStore) advisorForSwarm(swarmID string) *memrouting.Advisor {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	adv := s.swarmPins[swarmID]
	if adv == nil {
		adv = s.live
	}
	s.mu.Unlock()
	return adv
}

func (s *memroutingStore) observeOutcome(obsKey, domain, modelToken, peerID string, hit bool) {
	if s == nil || s.live == nil || !s.live.IsPinned() || domain == "" {
		return
	}
	s.mu.Lock()
	if obsKey != "" {
		if _, dup := s.recorded[obsKey]; dup {
			s.mu.Unlock()
			return
		}
		if len(s.recorded) >= 4096 {
			clear(s.recorded)
		}
		s.recorded[obsKey] = struct{}{}
	}
	adv := s.live
	s.dirtyObs++
	s.mu.Unlock()

	if modelToken != "" && memrouting.ValidToken(modelToken) {
		_ = adv.Domains.ObserveSingle(domain, modelToken, hit)
	}
	if peerID != "" {
		if peerTok := sanitizeMemroutingToken(peerID); peerTok != "" {
			_ = adv.Partners.ObservePartner(domain, peerTok, hit)
		}
	}
}

func (m *Manager) ensureMemroutingStore() *memroutingStore {
	if m == nil || isBenchmarkJevEnv() {
		return nil
	}
	coord := m.workspaceCoordinator()
	if coord == nil {
		return nil
	}
	if existing, ok := coord.GetMemoriaBriefProvider().(*memroutingStore); ok && existing != nil {
		return existing
	}
	memroutingInitMu.Lock()
	defer memroutingInitMu.Unlock()
	if existing, ok := coord.GetMemoriaBriefProvider().(*memroutingStore); ok && existing != nil {
		return existing
	}
	store := newMemroutingStore(m.dataDir)
	if store == nil {
		return nil
	}
	coord.SetMemoriaBriefProvider(store)
	coord.OnClose(store.Close)
	return store
}

func (m *Manager) pinSwarmMemrouting(swarmID, rootSwarmID, title, goal string) *memrouting.Advisor {
	store := m.ensureMemroutingStore()
	if store == nil || swarmID == "" || isBenchmarkSoakTitle(title) {
		return nil
	}
	isLive := ClassifyDecisionTrafficSource(DecisionTrafficContext{
		SwarmID:     swarmID,
		Title:       title,
		GoalPurpose: goal,
	}) == DecisionTrafficSourceLive
	return store.pinSwarm(swarmID, rootSwarmID, isLive)
}

func (m *Manager) memroutingAdvisorForSwarm(ls *liveSwarm) *memrouting.Advisor {
	if m == nil || ls == nil || !ls.aggregate.Hydrated() {
		return nil
	}
	if isBenchmarkSoakTitle(ls.aggregate.Title()) {
		return nil
	}
	if m.classifySwarmDecisionTrafficLocked(ls) != DecisionTrafficSourceLive {
		return nil
	}
	store := m.ensureMemroutingStore()
	if store == nil {
		return nil
	}
	rootID := ls.aggregate.SwarmID()
	if lin := ls.aggregate.Lineage(); lin != nil && lin.RootSwarmID != "" {
		rootID = lin.RootSwarmID
	}
	if adv := store.pinSwarm(ls.aggregate.SwarmID(), rootID, true); adv != nil {
		return adv
	}
	return store.advisorForSwarm(ls.aggregate.SwarmID())
}

func (m *Manager) memroutingDispatchScoresLocked(ls *liveSwarm, t *TaskRecord, workers []*dispatchWorker) map[string]int {
	scores, _ := m.memroutingDispatchScoresWithStatusLocked(ls, t, workers)
	return scores
}

func (m *Manager) memroutingDispatchScoresWithStatusLocked(ls *liveSwarm, t *TaskRecord, workers []*dispatchWorker) (map[string]int, impact.DispatchStatus) {
	if m == nil || ls == nil || t == nil || len(workers) < 2 || !ls.aggregate.Hydrated() {
		return nil, impact.DispatchStatus{
			Disposition: impact.DispositionSkipped,
			Reason:      impact.ReasonIneligible,
		}
	}
	if isBenchmarkJevEnv() || isBenchmarkSoakTitle(ls.aggregate.Title()) ||
		m.classifySwarmDecisionTrafficLocked(ls) != DecisionTrafficSourceLive {
		return nil, impact.DispatchStatus{
			Disposition: impact.DispositionSkipped,
			Reason:      impact.ReasonOff,
		}
	}
	adv := m.memroutingAdvisorForSwarm(ls)
	if adv == nil || !adv.IsPinned() {
		return nil, impact.DispatchStatus{
			Disposition: impact.DispositionAbstained,
			Reason:      impact.ReasonMissingPin,
		}
	}
	domain := memroutingTaskDomain(t.CostTier, t.ReadOnly)
	var specs []memrouting.CandidateSpec
	seenModel := make(map[string]bool, len(workers))
	for _, dw := range workers {
		if dw == nil || dw.mem == nil {
			continue
		}
		tok := memroutingModelToken(dw.mem)
		if tok == "" || seenModel[tok] {
			continue
		}
		seenModel[tok] = true
		specs = append(specs, memrouting.CandidateSpec{
			Model:   tok,
			Family:  inferModelFamily(dw.mem.ModelLabel, dw.mem.ModelEnum, dw.mem.ModelRequested),
			Healthy: true,
		})
	}
	if len(specs) < 2 {
		return nil, impact.DispatchStatus{
			Disposition: impact.DispositionSkipped,
			Reason:      impact.ReasonIneligible,
		}
	}
	ranking := adv.RankRoutes(domain, specs, "", modeltaper.State{
		Direction:    "down",
		Category:     "model_tier",
		ContextBin:   "medium",
		CacheState:   "cold",
		RemainingBin: "long",
	}, memrouting.CallerPolicy{})
	if ranking.Abstained {
		return nil, classifyRankingAbstention(ranking)
	}
	bonusByToken := make(map[string]int, len(ranking.Ranked))
	if ranking.PreferredModel != "" {
		bonusByToken[ranking.PreferredModel] = len(ranking.Ranked) + 2
	}
	for i, rc := range ranking.Ranked {
		if !rc.Eligible {
			continue
		}
		if _, exists := bonusByToken[rc.Model]; !exists {
			bonusByToken[rc.Model] = len(ranking.Ranked) - i
		}
	}
	if len(bonusByToken) == 0 {
		return nil, impact.DispatchStatus{
			Disposition: impact.DispositionAbstained,
			Reason:      impact.ReasonLowEvidence,
		}
	}
	return bonusByToken, impact.DispatchStatus{Scored: true}
}

func classifyRankingAbstention(ranking memrouting.AdvisoryRouteRanking) impact.DispatchStatus {
	if ranking.OverriddenByGuard {
		return impact.DispatchStatus{
			Disposition: impact.DispositionGuarded,
			Reason:      impact.ReasonGuard,
		}
	}
	switch ranking.Reason {
	case "unpinned_or_tampered_snapshot":
		return impact.DispatchStatus{
			Disposition: impact.DispositionAbstained,
			Reason:      impact.ReasonMissingPin,
		}
	case "invalid_request":
		return impact.DispatchStatus{
			Disposition: impact.DispositionAbstained,
			Reason:      impact.ReasonInvalid,
		}
	default:
		return impact.DispatchStatus{
			Disposition: impact.DispositionAbstained,
			Reason:      impact.ReasonLowEvidence,
		}
	}
}

func (m *Manager) memroutingTaperHint(swarmID, costTier string, readOnly bool, curModel, targetModel, witnessFamily string, strictPin bool) memrouting.AdvisoryTaperHint {
	store := m.ensureMemroutingStore()
	if store == nil {
		return memrouting.AdvisoryTaperHint{Abstained: true}
	}
	adv := store.advisorForSwarm(swarmID)
	if adv == nil || !adv.IsPinned() {
		return memrouting.AdvisoryTaperHint{Abstained: true}
	}
	curTok := sanitizeMemroutingToken(curModel)
	tgtTok := sanitizeMemroutingToken(targetModel)
	if curTok == "" || tgtTok == "" {
		return memrouting.AdvisoryTaperHint{Abstained: true}
	}
	return adv.BuildTaperHint(
		memroutingTaskDomain(costTier, readOnly),
		curTok,
		tgtTok,
		modeltaper.State{
			Direction:    "down",
			Category:     "model_tier",
			ContextBin:   "medium",
			CacheState:   "warm",
			RemainingBin: "long",
		},
		memrouting.CallerPolicy{
			PinnedModel:    curTok,
			StrictModelPin: strictPin,
			WitnessFamily:  strings.ToLower(strings.TrimSpace(witnessFamily)),
		},
	)
}

func (m *Manager) memroutingSelectPartner(swarmID, modelBucket string, heavy bool, rankedPeers []string) (string, bool) {
	peer, ok, _, _ := m.memroutingSelectPartnerWithStatus(swarmID, modelBucket, heavy, rankedPeers)
	return peer, ok
}

func (m *Manager) memroutingSelectPartnerWithStatus(swarmID, modelBucket string, heavy bool, rankedPeers []string) (string, bool, impact.Disposition, impact.Reason) {
	if len(rankedPeers) < 2 {
		return "", false, impact.DispositionSkipped, impact.ReasonIneligible
	}
	store := m.ensureMemroutingStore()
	if store == nil {
		return "", false, impact.DispositionAbstained, impact.ReasonMissingPin
	}
	adv := store.advisorForSwarm(swarmID)
	if adv == nil || !adv.IsPinned() || adv.Partners == nil {
		return "", false, impact.DispositionAbstained, impact.ReasonMissingPin
	}
	peers := make([]memrouting.PartnerPeer, 0, len(rankedPeers))
	tokToRaw := make(map[string]string, len(rankedPeers))
	for _, raw := range rankedPeers {
		tok := sanitizeMemroutingToken(raw)
		if tok == "" {
			continue
		}
		if _, dup := tokToRaw[tok]; dup {
			continue
		}
		tokToRaw[tok] = raw
		peers = append(peers, memrouting.PartnerPeer{
			PeerID:        tok,
			Online:        true,
			HelloVerified: true,
			FreeSlots:     1,
		})
	}
	if len(peers) == 0 {
		return "", false, impact.DispositionAbstained, impact.ReasonInvalid
	}
	if len(peers) < 2 {
		return "", false, impact.DispositionSkipped, impact.ReasonIneligible
	}
	tier := "standard"
	if heavy {
		tier = "complex"
	} else if b := strings.ToLower(strings.TrimSpace(modelBucket)); strings.Contains(b, "lite") {
		tier = "trivial"
	}
	dec := adv.Partners.SelectPartner(memroutingTaskDomain(tier, false), peers, sanitizeMemroutingToken(rankedPeers[0]), nil)
	if dec.OverriddenByGuard || dec.Vetoed {
		return "", false, impact.DispositionGuarded, impact.ReasonGuard
	}
	if dec.Abstained {
		return "", false, impact.DispositionAbstained, impact.ReasonIneligible
	}
	if dec.PeerID == "" {
		return "", false, impact.DispositionAbstained, impact.ReasonInvalid
	}
	if dec.Credit <= 0 || (dec.Action != "keep" && dec.Action != "recall") {
		return "", false, impact.DispositionAbstained, impact.ReasonLowEvidence
	}
	if raw, ok := tokToRaw[dec.PeerID]; ok {
		return raw, true, 0, 0
	}
	return "", false, impact.DispositionAbstained, impact.ReasonInvalid
}

func recordStartTaperHintImpact(rec *impact.Recorder, hint memrouting.AdvisoryTaperHint, shouldSwitch bool) {
	if rec == nil {
		return
	}
	if hint.Shifted || (hint.RecommendHold && shouldSwitch && !hint.Abstained && hint.Reason != "") {
		rec.Record(impact.SurfaceStartTaper, impact.DispositionAdviceOnly, impact.ReasonHint)
		return
	}
	if hint.OverriddenByGuard {
		rec.Record(impact.SurfaceStartTaper, impact.DispositionGuarded, impact.ReasonGuard)
		return
	}
	if hint.Abstained {
		switch hint.Reason {
		case "", "unpinned_or_tampered_snapshot":
			rec.Record(impact.SurfaceStartTaper, impact.DispositionAbstained, impact.ReasonMissingPin)
		case "invalid_taper_hint_input":
			rec.Record(impact.SurfaceStartTaper, impact.DispositionAbstained, impact.ReasonInvalid)
		default:
			rec.Record(impact.SurfaceStartTaper, impact.DispositionAbstained, impact.ReasonUnavailable)
		}
		return
	}
	rec.Record(impact.SurfaceStartTaper, impact.DispositionSame, impact.ReasonNoEffect)
}

func (m *Manager) applyMemroutingHostPartnerSelection(req RemoteHostProfileRequest, res RemoteHostProfileSelection) RemoteHostProfileSelection {
	if m == nil {
		return res
	}
	live := !isBenchmarkJevEnv() && m.resolveDecisionTrafficSource(DecisionTrafficContext{SwarmID: req.SwarmID}) == DecisionTrafficSourceLive
	record := func(d impact.Disposition, r impact.Reason) {
		if live {
			m.Impact().Record(impact.SurfacePartner, d, r)
		}
	}
	origPeer := res.Peer
	if res.FailClosedError != "" {
		record(impact.DispositionGuarded, impact.ReasonGuard)
		return res
	}
	if res.Local || res.RetainedSticky || strings.TrimSpace(req.StickyPeer) != "" {
		record(impact.DispositionSkipped, impact.ReasonIneligible)
		return res
	}
	if len(res.RankedPeers) == 0 {
		record(impact.DispositionAbstained, impact.ReasonIneligible)
		return res
	}
	if len(res.RankedPeers) == 1 {
		record(impact.DispositionSkipped, impact.ReasonIneligible)
		return res
	}
	prefPeer, ok, disp, reason := m.memroutingSelectPartnerWithStatus(req.SwarmID, req.ModelBucket, req.HeavyCompute, res.RankedPeers)
	if !ok {
		record(disp, reason)
		return res
	}
	if prefPeer != origPeer {
		res.Peer = prefPeer
		res.Reason = nonEmpty(strings.TrimSpace(res.Reason), "selector") + "+memrouting"
		record(impact.DispositionChanged, impact.ReasonDifferent)
		return res
	}
	record(impact.DispositionSame, impact.ReasonNoEffect)
	return res
}

func (m *Manager) observeTaskMemroutingOutcomeLocked(swarmID string, t *TaskRecord, mem *MemberRecord, hit bool) {
	store := m.ensureMemroutingStore()
	if store == nil || t == nil || swarmID == "" {
		return
	}
	peerID := ""
	if mem != nil {
		peerID = mem.ComlinkPeer
	}
	obsKey := fmt.Sprintf("%s|%s|%d|%t", swarmID, t.Name, t.Generation, hit)
	store.observeOutcome(obsKey, memroutingTaskDomain(t.CostTier, t.ReadOnly), memroutingModelToken(mem), peerID, hit)
}

func (m *Manager) finalizeSwarmMemrouting(swarmID string) {
	store := m.ensureMemroutingStore()
	if store == nil || swarmID == "" {
		return
	}
	if ls, err := m.getLiveShallow(swarmID); err == nil && ls != nil {
		ls.mu.RLock()
		if ls.aggregate.Hydrated() && m.classifySwarmDecisionTrafficLocked(ls) == DecisionTrafficSourceLive && !isBenchmarkSoakTitle(ls.aggregate.Title()) {
			snap := ls.aggregate.Snapshot()
			if snap != nil {
				for _, t := range snap.Tasks {
					if t == nil {
						continue
					}
					switch t.Status {
					case TaskStatusAccepted:
						m.observeTaskMemroutingOutcomeLocked(swarmID, t, snap.Members[t.Assignee], true)
					case TaskStatusRejected, TaskStatusIncomplete:
						m.observeTaskMemroutingOutcomeLocked(swarmID, t, snap.Members[t.Assignee], false)
					}
				}
			}
		}
		ls.mu.RUnlock()
	}
	store.sealIfDirty()
	store.unpinSwarm(swarmID)
}
