package swarm

import (
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (c v3SwarmInitConfig) clusterIDFor(swarmID string) string {
	return sanitizeName(swarmID + "-authority")
}

func normalizeV3SwarmInitConfig(req InitSwarmRequest) (v3SwarmInitConfig, error) {
	if req.ShardCount < 0 {
		return v3SwarmInitConfig{}, fmt.Errorf("shard_count %d must be non-negative", req.ShardCount)
	}
	if req.ThresholdT < 0 || req.ThresholdN < 0 {
		return v3SwarmInitConfig{}, errors.New("threshold_t and threshold_n must be non-negative")
	}
	if req.ThresholdT == 1 {
		return v3SwarmInitConfig{}, errors.New("threshold_t must be >= 2 when specified")
	}
	if req.ThresholdT > 0 && req.ThresholdN > 0 && req.ThresholdT > req.ThresholdN {
		return v3SwarmInitConfig{}, fmt.Errorf("threshold_t (%d) cannot exceed threshold_n (%d)", req.ThresholdT, req.ThresholdN)
	}

	protoVer := req.ProtocolVersion
	if protoVer != 0 && protoVer != ProtocolVersionV2 && protoVer != ProtocolVersionV3 {
		return v3SwarmInitConfig{}, fmt.Errorf("unsupported protocol_version %d (want 2 or 3)", protoVer)
	}

	rawGoalMode := strings.TrimSpace(req.GoalStoreMode)
	goalMode := ""
	if rawGoalMode != "" {
		norm, err := NormalizeGoalStoreMode(rawGoalMode)
		if err != nil {
			return v3SwarmInitConfig{}, err
		}
		if norm == GoalStoreDefault && req.ShardCount > 0 {
			return v3SwarmInitConfig{}, errors.New("shard_count cannot be > 0 when goal_store_mode=default")
		}
		goalMode = norm
	} else if req.ShardCount > 0 {
		goalMode = GoalStoreSharded
	} else {
		envMode, err := GoalStoreModeFromEnv()
		if err != nil {
			return v3SwarmInitConfig{}, err
		}
		if envMode == GoalStoreSharded {
			goalMode = GoalStoreSharded
		}
	}

	consMode, err := normalizeConsensusMode(req.ConsensusMode)
	if err != nil {
		return v3SwarmInitConfig{}, err
	}
	snapGoalMode := ""
	if rawGoalMode != "" || goalMode == GoalStoreSharded {
		snapGoalMode = goalMode
	}
	snapConsMode := ""
	if strings.TrimSpace(req.ConsensusMode) != "" {
		snapConsMode = consMode
	}

	var authMembers []string
	if len(req.AuthorityMembers) > 0 {
		seen := make(map[string]bool, len(req.AuthorityMembers))
		for _, raw := range req.AuthorityMembers {
			n := normalizeMemberName(raw)
			if n == "" || seen[n] {
				return v3SwarmInitConfig{}, fmt.Errorf("invalid or duplicate authority_members entry %q", raw)
			}
			seen[n] = true
			authMembers = append(authMembers, n)
		}
	} else if consMode == ConsensusModeMajority || consMode == ConsensusModeBFT {
		authMembers = []string{RoleCoordinator}
	}

	shOpts := ShardedGoalStoreOptions{
		Config: nex.ShardedGoalStoreConfig{ShardCount: req.ShardCount},
	}
	if goalMode != "" {
		shOpts.Mode = goalMode
	}
	return v3SwarmInitConfig{
		shardedOpts:           shOpts,
		snapshotGoalStoreMode: snapGoalMode,
		consensusMode:         consMode,
		snapshotConsensusMode: snapConsMode,
		protocolVersion:       protoVer,
		authorityMembers:      authMembers,
	}, nil
}

func normalizeConsensusMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", ConsensusModeSingle:
		return ConsensusModeSingle, nil
	case ConsensusModeMajority, "raft":
		return ConsensusModeMajority, nil
	case ConsensusModeBFT, "bft", "hotstuff":
		return ConsensusModeBFT, nil
	default:
		return "", fmt.Errorf("unsupported consensus_mode %q (want single, majority, or bft)", raw)
	}
}

func swarmStoreOpenOpts(st *SwarmSnapshot) ShardedGoalStoreOptions {
	if st == nil || strings.TrimSpace(st.GoalStoreMode) == "" {
		return ShardedGoalStoreOptions{}
	}
	return ShardedGoalStoreOptions{Mode: st.GoalStoreMode}
}

type v3AuthorityPersistConfig struct {
	ClusterID string   `json:"cluster_id"`
	Mode      string   `json:"mode"`
	Members   []string `json:"members"`
}

func persistAuthorityClusterConfig(swarmDir string, cfg v3AuthorityPersistConfig) error {
	if swarmDir == "" {
		return nil
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(swarmDir, "authority_config.json"), raw, 0o600)
}

func loadAuthorityClusterConfig(swarmDir string) (v3AuthorityPersistConfig, bool) {
	if swarmDir == "" {
		return v3AuthorityPersistConfig{}, false
	}
	raw, err := os.ReadFile(filepath.Join(swarmDir, "authority_config.json"))
	if err != nil {
		return v3AuthorityPersistConfig{}, false
	}
	var cfg v3AuthorityPersistConfig
	if json.Unmarshal(raw, &cfg) != nil || len(cfg.Members) == 0 {
		return v3AuthorityPersistConfig{}, false
	}
	return cfg, true
}

func (ls *liveSwarm) swarmClusterIDLocked() string {
	if ls.v3ClusterID != "" {
		return ls.v3ClusterID
	}
	return sanitizeName(ls.swarmID + "-authority")
}

// maybeInitSwarmAuthorityCluster initializes or reopens the swarm's persistent Raft/HotStuff
// AuthorityCluster once all configured authority members are enrolled in the swarm.
func (m *Manager) maybeInitSwarmAuthorityCluster(swarmID string) error {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return err
	}
	ls.mu.RLock()
	if !ls.aggregate.Hydrated() {
		ls.mu.RUnlock()
		return nil
	}
	mode := ls.aggregate.ConsensusMode()
	members := slices.Clone(ls.v3AuthorityMembers)
	clusterID := ls.swarmClusterIDLocked()
	dir := ls.dir
	if len(members) == 0 && (mode == ConsensusModeMajority || mode == ConsensusModeBFT) {
		if cfg, ok := loadAuthorityClusterConfig(dir); ok {
			clusterID = cfg.ClusterID
			members = cfg.Members
		} else {
			members = []string{RoleCoordinator}
		}
	}
	if mode != ConsensusModeMajority && mode != ConsensusModeBFT {
		ls.mu.RUnlock()
		return nil
	}
	for _, mn := range members {
		mem := ls.aggregate.Member(mn)
		if mem == nil || mem.State == MemberStateKilled {
			ls.mu.RUnlock()
			return nil
		}
	}
	ls.mu.RUnlock()

	if _, err := m.V3AuthorityLogs().Status(clusterID, false); err == nil {
		return nil
	}
	st, err := m.InitSwarmAuthorityCluster(swarmID, clusterID, nex.QuorumMode(mode), members)
	if err != nil {
		return err
	}
	if err := m.lockHydrated(ls); err != nil {
		return err
	}
	ls.v3ClusterID = st.ClusterID
	ls.v3AuthorityMembers = slices.Clone(members)
	ls.applyEpochStatusLocked(st)
	ls.dirtySet.MarkMeta()
	_ = ls.flushDirtyLocked()
	ls.mu.Unlock()
	return nil
}

func (ls *liveSwarm) applyEpochStatusLocked(st *V3AuthorityClusterStatus) {
	if ls == nil || !ls.aggregate.Hydrated() || st == nil {
		return
	}
	ls.aggregate.RecordEpoch(lifecycle.EpochStatusCommand{Height: st.Height, HeadHash: st.HeadHash, StateRoot: st.StateRoot})
}

// SwarmAuthorityClusterStatus returns the live consensus cluster status for swarmID,
// lazily restoring persistent logs on disk when configured.
func (m *Manager) SwarmAuthorityClusterStatus(swarmID string, includeHistory bool) (*V3AuthorityClusterStatus, error) {
	if err := m.maybeInitSwarmAuthorityCluster(swarmID); err != nil {
		return nil, err
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.rlockHydrated(ls); err != nil {
		return nil, err
	}
	clusterID := ls.swarmClusterIDLocked()
	ls.mu.RUnlock()
	return m.V3AuthorityLogs().Status(clusterID, includeHistory)
}

func (ls *liveSwarm) recordV3StreamingReport(taskName string, rep *nex.StreamingWorkReport) {
	if ls == nil || rep == nil || taskName == "" {
		return
	}
	ls.v3Mu.Lock()
	if ls.v3Streaming == nil {
		ls.v3Streaming = make(map[string]*nex.StreamingWorkReport)
	}
	ls.v3Streaming[taskName] = rep.Clone()
	ls.v3Mu.Unlock()
}

func (m *Manager) handleWorkReportStreaming(
	arts *ArtifactStore,
	workerID nex.Identity,
	workerPub nex.Public,
	taskID string,
	gen uint64,
	req ReportWorkRequest,
	purpose string,
) (SealedStreamingReport, error) {
	if arts == nil {
		return SealedStreamingReport{}, errors.New("ArtifactStore unavailable for streaming work report")
	}
	if req.StreamingReport != nil {
		if req.StreamingReport.TaskID != taskID || req.StreamingReport.Generation != gen {
			return SealedStreamingReport{}, fmt.Errorf("%w: streaming_report task_id/generation mismatch", nex.ErrStreamingReport)
		}
		if err := VerifyStreamingReportStrict(workerPub, req.StreamingReport); err != nil {
			return SealedStreamingReport{}, err
		}
		ref, err := arts.PutStreamingReport(workerPub, req.StreamingReport)
		if err != nil {
			return SealedStreamingReport{}, err
		}
		return SealedStreamingReport{
			TaskID:           taskID,
			Generation:       gen,
			WorkerID:         workerPub.ID(),
			ArtifactRef:      ref,
			SealedRootDigest: req.StreamingReport.SealedRootDigest,
			CheckpointCount:  uint64(len(req.StreamingReport.Checkpoints)),
			Report:           req.StreamingReport.Clone(),
		}, nil
	}

	sess, err := NewStreamingReportSession(arts, workerID, taskID, gen)
	if err != nil {
		return SealedStreamingReport{}, err
	}
	chunks := req.StreamingCheckpoints
	if len(chunks) == 0 {
		chunks = []ReportStreamingChunkInput{{
			Content: req.Content,
			Summary: nonEmpty(req.Summary, purpose),
		}}
	}
	for _, ch := range chunks {
		var ts time.Time
		if rawTS := strings.TrimSpace(ch.Timestamp); rawTS != "" {
			parsed, pErr := time.Parse(time.RFC3339Nano, rawTS)
			if pErr != nil {
				return SealedStreamingReport{}, fmt.Errorf("%w: invalid streaming checkpoint timestamp %q: %v", nex.ErrStreamingReport, rawTS, pErr)
			}
			ts = parsed.UTC()
		}
		if _, err := sess.AppendCheckpoint([]byte(ch.Content), ch.Summary, ts); err != nil {
			return SealedStreamingReport{}, err
		}
	}
	finalSummary := nonEmpty(req.StreamingFinalSummary, nonEmpty(req.Summary, purpose))
	return sess.SealSigned(finalSummary)
}

func (m *Manager) ensureV3CausalSoDMgr(ls *liveSwarm, swarmID string) (*V3CausalSoDManager, error) {
	ls.v3Mu.Lock()
	existing := ls.v3CausalSoD
	ls.v3Mu.Unlock()
	if existing != nil {
		ls.mu.RLock()
		snap := ls.snapshotLocked()
		vault := ls.vault
		poolVault := ls.verifierPoolVault
		ls.mu.RUnlock()
		if err := existing.SyncFromSwarm(snap, vault, poolVault); err != nil {
			return nil, err
		}
		return existing, nil
	}
	fresh, err := m.NewV3CausalSoDManager(swarmID)
	if err != nil {
		return nil, err
	}
	ls.v3Mu.Lock()
	if ls.v3CausalSoD == nil {
		ls.v3CausalSoD = fresh
	}
	out := ls.v3CausalSoD
	ls.v3Mu.Unlock()
	return out, nil
}

func (m *Manager) recordV3TaskReportCausal(ls *liveSwarm, swarmID, prevStageID, stageID string, gen int, workerPubID, artDigest string) error {
	sodMgr, err := m.ensureV3CausalSoDMgr(ls, swarmID)
	if err != nil {
		return err
	}
	var parentStages []string
	if gen > 1 && prevStageID != "" && prevStageID != stageID {
		hasPrev := sodMgr.HasStage(prevStageID)
		if hasPrev {
			parentStages = []string{prevStageID}
		}
	}
	ev := nex.StageArtifactEvent{
		StageID:           stageID,
		Generation:        gen,
		WorkerID:          workerPubID,
		ParentStageIDs:    parentStages,
		ArtifactLineageID: artDigest,
	}
	if err := sodMgr.EnsureStage(ev); err != nil {
		return err
	}
	return sodMgr.AdmitWorker(stageID, workerPubID)
}

type v3WitnessReviewParams struct {
	swarmID         string
	caller          string
	witVault        *KeyVault
	witPub          nex.Public
	witFamily       string
	workerPub       nex.Public
	workerPubID     string
	workerFamily    string
	coordPub        nex.Public
	witPubByName    map[string]nex.Public
	reqWitnesses    []string
	taskName        string
	taskPurpose     string
	protoID         string
	stageID         string
	generation      int
	reportHash      string
	reportSummary   string
	dissentPolicy   string
	dissent         bool
	severity        nex.ReviewSeverity
	score           float64
	assessment      string
	challengeDigest string
}

type v3WitnessReviewResult struct {
	review   nex.GradedReview
	blocking bool
}

func (m *Manager) prepareAndRecordV3WitnessReview(ls *liveSwarm, p v3WitnessReviewParams) (*v3WitnessReviewResult, error) {
	sodMgr, err := m.ensureV3CausalSoDMgr(ls, p.swarmID)
	if err != nil {
		return nil, err
	}
	if err := sodMgr.EnsureStage(nex.StageArtifactEvent{
		StageID:    p.stageID,
		Generation: max(p.generation, 1),
		WorkerID:   p.workerPubID,
	}); err != nil {
		return nil, err
	}
	if p.workerPubID != "" {
		if err := sodMgr.AdmitWorker(p.stageID, p.workerPubID); err != nil {
			return nil, err
		}
	}
	if err := sodMgr.AdmitReviewer(p.stageID, p.witPub.ID()); err != nil {
		return nil, err
	}

	witnessIDs := make([]string, 0, len(p.reqWitnesses)+1)
	partMap := make(map[string]nex.Public)
	addPart := func(pub nex.Public) {
		if pub.ID() != "" {
			partMap[pub.ID()] = pub
		}
	}
	addPart(p.witPub)
	addPart(p.workerPub)
	addPart(p.coordPub)
	for _, wn := range p.reqWitnesses {
		if wp, ok := p.witPubByName[wn]; ok && wp.ID() != "" {
			addPart(wp)
			witnessIDs = append(witnessIDs, wp.ID())
		}
	}
	if !slices.Contains(witnessIDs, p.witPub.ID()) {
		witnessIDs = append(witnessIDs, p.witPub.ID())
	}
	participants := make([]nex.Public, 0, len(partMap))
	for _, pub := range partMap {
		participants = append(participants, pub)
	}
	workers := []string{}
	if p.workerPubID != "" {
		workers = []string{p.workerPubID}
	}
	deciders := []string{}
	if p.coordPub.ID() != "" {
		deciders = []string{p.coordPub.ID()}
	}
	totalN := max(len(witnessIDs), 1)
	quorum := nex.WitnessQuorum{RequiredM: totalN, TotalN: totalN}
	policy := nex.GradedReviewPolicy{
		MaxAllowedMajor: 0,
		BlockOnCritical: true,
	}
	if strings.EqualFold(strings.TrimSpace(p.dissentPolicy), "record") && p.severity != nex.SeverityBlocking && p.severity != nex.SeverityCritical {
		policy.MaxAllowedMajor = totalN
		policy.BlockOnCritical = false
	}

	specKey := p.taskName + ":" + p.protoID
	ls.v3Mu.Lock()
	if ls.v3Specs == nil {
		ls.v3Specs = make(map[string]nex.ProtocolSpecV3)
	}
	if ls.v3Sessions == nil {
		ls.v3Sessions = make(map[string]*V3ProtocolSession)
	}
	spec, hasSpec := ls.v3Specs[specKey]
	sess := ls.v3Sessions[specKey]
	ls.v3Mu.Unlock()

	if !hasSpec || sess == nil {
		builtSpec, bErr := BuildV3SingleStageReviewSpec(
			p.protoID,
			sanitizeName(fmt.Sprintf("%s-g%d", p.taskName, max(p.generation, 1))),
			truncateText(nonEmpty(p.taskPurpose, p.taskName), 240),
			p.stageID,
			participants,
			workers,
			witnessIDs,
			deciders,
			quorum,
			policy,
			sodMgr,
		)
		if bErr != nil {
			return nil, bErr
		}
		builtSess, sErr := NewV3ProtocolSession(builtSpec, sodMgr)
		if sErr != nil {
			return nil, sErr
		}
		if p.workerPubID != "" && p.reportHash != "" {
			if wid, _, wOK, _ := ls.vault.Identity(ls.aggregate.Task(p.taskName).Assignee); wOK {
				_, _ = builtSess.SubmitStageReport(wid, p.stageID, p.reportHash, p.reportSummary, p.workerFamily, m.nowForLineage().UnixNano())
			}
		}
		ls.v3Mu.Lock()
		if existingSpec, ok := ls.v3Specs[specKey]; ok && ls.v3Sessions[specKey] != nil {
			spec = existingSpec
			sess = ls.v3Sessions[specKey]
		} else {
			spec = builtSpec
			sess = builtSess
			ls.v3Specs[specKey] = spec
			ls.v3Sessions[specKey] = sess
		}
		ls.v3Mu.Unlock()
	}

	severity := p.severity
	if severity == "" {
		if p.dissent {
			severity = nex.SeverityBlocking
		} else {
			severity = nex.SeverityAdvisory
		}
	}
	review, err := SignV3GradedReviewFromVault(spec, p.witVault, p.caller, V3GradedReviewInput{
		StageID:         p.stageID,
		TargetDigest:    p.reportHash,
		ModelFamily:     p.witFamily,
		Severity:        severity,
		Approve:         !p.dissent,
		Score:           p.score,
		Assessment:      p.assessment,
		ChallengeDigest: p.challengeDigest,
	})
	if err != nil {
		return nil, err
	}
	blocking, err := V3StageReviewIsBlocking(spec, p.stageID, review)
	if err != nil {
		return nil, err
	}
	if _, err := sess.SubmitGradedReview(review); err != nil {
		return nil, err
	}
	if err := sodMgr.RecordReviewOutcome(p.stageID, p.witPub.ID(), !p.dissent, severity, policy); err != nil {
		return nil, err
	}
	return &v3WitnessReviewResult{review: review, blocking: blocking}, nil
}

// BuildSwarmCausalSoD constructs and syncs a tree-aware V3CausalSoDManager from
// swarmID's live/persisted members, keys, SubLease edges, task stages, and reviews.
func (m *Manager) BuildSwarmCausalSoD(swarmID string) (*V3CausalSoDManager, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.ensureVaultAndArtifacts(ls); err != nil {
		return nil, err
	}
	sodMgr, err := m.NewV3CausalSoDManager(swarmID)
	if err != nil {
		return nil, err
	}
	ls.mu.RLock()
	snap := ls.snapshotLocked()
	ls.mu.RUnlock()

	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil {
			continue
		}
		workerID := ""
		if t.Assignee != "" {
			if am := snap.Members[t.Assignee]; am != nil {
				workerID = am.PublicID
			}
		}
		if workerID == "" && len(t.Reviews) == 0 && t.CausalStageID == "" {
			continue
		}
		stageID := nonEmpty(t.CausalStageID, t.Name)
		var parents []string
		for _, pd := range t.PendingDeps {
			if pt := snap.Tasks[pd.TaskName]; pt != nil {
				parents = append(parents, nonEmpty(pt.CausalStageID, pt.Name))
			}
		}
		artDigest := ""
		for _, ref := range t.Artifacts {
			artDigest = ref.Digest
			break
		}
		if err := sodMgr.EnsureStage(nex.StageArtifactEvent{
			StageID:           stageID,
			Generation:        max(int(t.Generation), 1),
			WorkerID:          workerID,
			ParentStageIDs:    parents,
			ArtifactLineageID: artDigest,
		}); err != nil {
			return nil, err
		}
		for _, rv := range t.Reviews {
			witRef := nonEmpty(rv.WitnessID, rv.Witness)
			if err := sodMgr.AdmitReviewer(stageID, witRef); err != nil {
				return nil, err
			}
			sev := rv.ReviewSeverity
			if sev == "" {
				if rv.Dissent {
					sev = nex.SeverityBlocking
				} else {
					sev = nex.SeverityAdvisory
				}
			}
			pol := nex.GradedReviewPolicy{MaxAllowedMajor: 0, BlockOnCritical: true}
			if t.DissentPolicy == "record" && sev != nex.SeverityBlocking {
				pol.BlockOnCritical = false
			}
			if err := sodMgr.RecordReviewOutcome(stageID, witRef, !rv.Dissent, sev, pol); err != nil {
				return nil, err
			}
		}
	}
	return sodMgr, nil
}

// FreezeSwarmAccordProposals closes the dynamic proposal window (including v3
// TwoPhaseSealed and Threshold Paillier FreezeProposals commitments) on gateID.
func (m *Manager) FreezeSwarmAccordProposals(req CloseProposalsRequest) (*AccordRecord, error) {
	return m.CloseAccordProposals(req)
}

func (m *Manager) resolveSwarmClusterForAnchor(swarmID, clusterID string) (*liveSwarm, string, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, "", err
	}
	if err := m.ensureVaultAndArtifacts(ls); err != nil {
		return nil, "", err
	}
	cid := strings.TrimSpace(clusterID)
	if cid == "" {
		if err := m.rlockHydrated(ls); err != nil {
			return nil, "", err
		}
		cid = ls.swarmClusterIDLocked()
		ls.mu.RUnlock()
	}
	return ls, cid, nil
}

// AnchorSwarmStreamingWorkReport strictly verifies taskName's sealed StreamingWorkReport
// and anchors its SealedRootDigest into swarmID's persistent AuthorityCluster log.
func (m *Manager) AnchorSwarmStreamingWorkReport(swarmID, clusterID, taskName string, signers map[string]ed25519.PrivateKey) (nex.CertifiedCheckpoint, error) {
	ls, cid, err := m.resolveSwarmClusterForAnchor(swarmID, clusterID)
	if err != nil {
		return nex.CertifiedCheckpoint{}, err
	}
	tn := sanitizeName(taskName)
	if err := m.rlockHydrated(ls); err != nil {
		return nex.CertifiedCheckpoint{}, err
	}
	t := ls.aggregate.Task(tn)
	if t == nil {
		ls.mu.RUnlock()
		return nex.CertifiedCheckpoint{}, fmt.Errorf("task %q not found", taskName)
	}
	expectedAnchor := taskAnchorObservation{Version: lifecycle.VersionOf(t), TaskID: t.TaskID, ProtocolID: t.ProtocolID}
	workerName := t.Assignee
	taskID := t.TaskID
	gen := t.Generation
	arts := ls.artifacts
	vault := ls.vault
	ls.mu.RUnlock()

	workerPub, ok, err := vault.PublicKey(workerName)
	if err != nil || !ok {
		return nex.CertifiedCheckpoint{}, fmt.Errorf("worker @%s public key missing", workerName)
	}
	sealed, err := LoadSealedStreamingReport(arts, taskID, gen, workerPub)
	if err != nil {
		return nex.CertifiedCheckpoint{}, err
	}
	cp, err := m.V3AuthorityLogs().AnchorStreamingWorkReport(cid, workerPub, sealed.Report, signers, m.nowForLineage().UTC())
	if err != nil {
		return nex.CertifiedCheckpoint{}, err
	}
	if st, sErr := m.V3AuthorityLogs().Status(cid, false); sErr == nil {
		ls.mu.Lock()
		if ls.applyTaskAnchorProjectionLocked(tn, expectedAnchor, st) {
			_ = ls.flushDirtyLocked()
		}
		ls.mu.Unlock()
	}
	return cp, nil
}

// AnchorSwarmProtocolV3Transcript verifies taskName's ProtocolV3Transcript against
// its ProtocolSpecV3 (including CausalSoD replay) and anchors it in clusterID.
func (m *Manager) AnchorSwarmProtocolV3Transcript(swarmID, clusterID, taskName string, signers map[string]ed25519.PrivateKey) (nex.CertifiedCheckpoint, error) {
	ls, cid, err := m.resolveSwarmClusterForAnchor(swarmID, clusterID)
	if err != nil {
		return nex.CertifiedCheckpoint{}, err
	}
	tn := sanitizeName(taskName)
	ls.mu.RLock()
	t := ls.aggregate.Task(tn)
	if t == nil {
		ls.mu.RUnlock()
		return nex.CertifiedCheckpoint{}, fmt.Errorf("task %q not found", taskName)
	}
	expectedAnchor := taskAnchorObservation{Version: lifecycle.VersionOf(t), TaskID: t.TaskID, ProtocolID: t.ProtocolID}
	specKey := tn + ":" + t.ProtocolID
	ls.mu.RUnlock()

	ls.v3Mu.Lock()
	spec, okSpec := ls.v3Specs[specKey]
	sess := ls.v3Sessions[specKey]
	ls.v3Mu.Unlock()
	if !okSpec || sess == nil {
		return nex.CertifiedCheckpoint{}, fmt.Errorf("no v3 protocol session recorded for task %q", taskName)
	}
	cp, err := m.V3AuthorityLogs().AnchorProtocolV3Transcript(cid, spec, sess.Transcript(), signers, m.nowForLineage().UTC())
	if err != nil {
		return nex.CertifiedCheckpoint{}, err
	}
	if st, sErr := m.V3AuthorityLogs().Status(cid, false); sErr == nil {
		ls.mu.Lock()
		if ls.applyTaskAnchorProjectionLocked(tn, expectedAnchor, st) {
			_ = ls.flushDirtyLocked()
		}
		ls.mu.Unlock()
	}
	return cp, nil
}

// AnchorSwarmTwoPhaseThresholdAccord offline-verifies gateID's resolved Threshold Paillier
// Accord bundle and anchors its TallyDigest + FreezeOptionsCommitment under an EpochCommit QC.
func (m *Manager) AnchorSwarmTwoPhaseThresholdAccord(swarmID, clusterID, gateID string, signers map[string]ed25519.PrivateKey) (nex.CertifiedCheckpoint, error) {
	ls, cid, err := m.resolveSwarmClusterForAnchor(swarmID, clusterID)
	if err != nil {
		return nex.CertifiedCheckpoint{}, err
	}
	gid := sanitizeName(gateID)
	bundle, err := m.V3Accords().ExportThresholdBundle(swarmID, gid)
	if err != nil {
		return nex.CertifiedCheckpoint{}, err
	}
	cp, err := m.V3AuthorityLogs().AnchorTwoPhaseThresholdAccord(cid, bundle, signers, m.nowForLineage().UTC())
	if err != nil {
		return nex.CertifiedCheckpoint{}, err
	}
	if st, sErr := m.V3AuthorityLogs().Status(cid, false); sErr == nil {
		ls.mu.Lock()
		ls.applyEpochStatusLocked(st)
		if ac := ls.aggregate.Accords().Record(gid); ac != nil && ac.GateResolution != nil {
			ls.dirtySet.MarkMeta()
		}
		_ = ls.flushDirtyLocked()
		ls.mu.Unlock()
	}
	return cp, nil
}

// VerifySwarmWithV3 runs offline cryptographic verification across all v2 ProofBundles
// and all Nexum v3 subsystems (ShardedGoalStore, StreamingWorkReport, CausalSoDGraph,
// ProtocolSpecV3 transcripts, TwoPhaseSealed/Threshold Accords, and Authority EpochChain).
func (m *Manager) VerifySwarmWithV3(swarmID string, includeRawJSON, recursive bool) (*SwarmProofReport, error) {
	var (
		rep *SwarmProofReport
		err error
	)
	if recursive {
		rep, err = m.VerifySwarmTree(swarmID, includeRawJSON)
	} else {
		rep, err = m.VerifySwarmProofs(swarmID, includeRawJSON)
	}
	if err != nil {
		return nil, err
	}
	if err := m.enrichProofReportWithV3(rep, swarmID, includeRawJSON); err != nil {
		return nil, err
	}
	return rep, nil
}

func (m *Manager) enrichProofReportWithV3(rep *SwarmProofReport, swarmID string, includeRawJSON bool) error {
	if rep == nil {
		return nil
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return err
	}
	if err := m.ensureVaultAndArtifacts(ls); err != nil {
		return err
	}
	if err := m.rlockHydrated(ls); err != nil {
		return err
	}
	snap := ls.snapshotLocked()
	arts := ls.artifacts
	vault := ls.vault
	clusterID := ls.swarmClusterIDLocked()
	ls.mu.RUnlock()

	if stats, sErr := m.SwarmStoreStats(swarmID); sErr == nil && stats != nil {
		rep.GoalStoreMode = nonEmpty(stats.GoalStoreMode, snap.GoalStoreMode)
		rep.ShardCount = stats.ShardCount
		rep.ConsensusMode = nonEmpty(stats.ConsensusMode, snap.ConsensusMode)
		rep.EpochHeight = stats.EpochHeight
		rep.EpochHead = stats.EpochHead
		rep.StateRoot = stats.StateRoot
	} else {
		rep.GoalStoreMode = snap.GoalStoreMode
		rep.ConsensusMode = snap.ConsensusMode
		rep.EpochHeight = snap.EpochHeight
		rep.EpochHead = snap.EpochHead
		rep.StateRoot = snap.StateRoot
	}

	hasStreaming := false
	hasV3Tasks := false
	hasV3Accords := false
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil {
			continue
		}
		if t.ProtocolVersion >= ProtocolVersionV3 {
			hasV3Tasks = true
		}
		if t.StreamingRootDigest != "" || t.Artifacts["streaming_report"].Digest != "" {
			hasStreaming = true
			if workerPub, ok, _ := vault.PublicKey(t.Assignee); ok && arts != nil {
				stItem := ProofVerificationItem{
					Kind:            "streaming_work_report",
					Name:            t.Name + ":streaming",
					ID:              t.TaskID,
					Head:            t.StreamingRootDigest,
					Outcome:         fmt.Sprintf("chunks=%d", t.StreamingChunks),
					ProtocolVersion: ProtocolVersionV3,
					EpochHeight:     t.EpochHeight,
				}
				if sealed, sErr := LoadSealedStreamingReport(arts, t.TaskID, t.Generation, workerPub); sErr != nil {
					stItem.Error = sErr.Error()
					rep.AllVerified = false
				} else {
					stItem.Verified = true
					stItem.Head = sealed.SealedRootDigest
					if includeRawJSON {
						if raw, mErr := json.Marshal(sealed.Report); mErr == nil {
							stItem.ExportJSON = string(raw)
						}
					}
				}
				rep.Items = append(rep.Items, stItem)
				rep.TotalChecked++
			}
		}
	}

	for i := range rep.Items {
		if rep.Items[i].Kind == "accord_bundle" {
			if ac := snap.Accords[rep.Items[i].Name]; ac != nil && IsV3AccordPrivacy(ac.Privacy) {
				hasV3Accords = true
				rep.Items[i].ProtocolVersion = ProtocolVersionV3
				if ac.Privacy == BallotPrivacyThresholdPaillier || ac.ThresholdT > 0 {
					rep.Items[i].Kind = "two_phase_threshold_accord"
				} else {
					rep.Items[i].Kind = "two_phase_sealed_accord"
				}
			}
		}
	}

	ls.v3Mu.Lock()
	var protoKeys []string
	for k := range ls.v3Specs {
		protoKeys = append(protoKeys, k)
	}
	sort.Strings(protoKeys)
	specsCopy := make([]nex.ProtocolSpecV3, 0, len(protoKeys))
	sessionsCopy := make([]*V3ProtocolSession, 0, len(protoKeys))
	for _, k := range protoKeys {
		if sess := ls.v3Sessions[k]; sess != nil {
			specsCopy = append(specsCopy, ls.v3Specs[k])
			sessionsCopy = append(sessionsCopy, sess)
		}
	}
	ls.v3Mu.Unlock()

	authStatus, authErr := m.SwarmAuthorityClusterStatus(swarmID, true)
	hasAuthority := authErr == nil && authStatus != nil

	v3Active := snap.ProtocolVersion >= ProtocolVersionV3 ||
		rep.GoalStoreMode == GoalStoreSharded ||
		(rep.ConsensusMode != "" && rep.ConsensusMode != ConsensusModeSingle) ||
		hasStreaming || hasV3Tasks || hasV3Accords || hasAuthority || len(sessionsCopy) > 0

	if v3Active {
		rep.ProtocolVersion = max(snap.ProtocolVersion, ProtocolVersionV3)
		if sodMgr, sErr := m.BuildSwarmCausalSoD(swarmID); sErr != nil {
			rep.AllVerified = false
			rep.Items = append(rep.Items, ProofVerificationItem{
				Kind:            "causal_sod",
				Name:            "causal_sod_graph",
				ID:              swarmID,
				Outcome:         "invalid",
				Verified:        false,
				ProtocolVersion: ProtocolVersionV3,
				Error:           sErr.Error(),
			})
			rep.TotalChecked++
		} else {
			bundleBytes, bundle, bErr := sodMgr.ExportAndVerifyProofBundleJSON()
			item := ProofVerificationItem{
				Kind:            "causal_sod",
				Name:            "causal_sod_graph",
				ID:              swarmID,
				Head:            nex.Hash(bundle),
				Outcome:         fmt.Sprintf("stages=%d", len(bundle.Stages)),
				Verified:        bErr == nil,
				ProtocolVersion: ProtocolVersionV3,
			}
			if bErr != nil {
				item.Error = bErr.Error()
				rep.AllVerified = false
			} else {
				rep.CausalSoDVerified = true
				if includeRawJSON {
					item.ExportJSON = string(bundleBytes)
				}
			}
			rep.Items = append(rep.Items, item)
			rep.TotalChecked++
		}

		for idx, sess := range sessionsCopy {
			tr := sess.Transcript()
			vErr := sess.VerifyTranscript()
			item := ProofVerificationItem{
				Kind:            "protocol_v3_transcript",
				Name:            fmt.Sprintf("protocol_v3:%s", specsCopy[idx].Nonce),
				ID:              specsCopy[idx].ProtocolID,
				Head:            nex.Hash(tr),
				Outcome:         fmt.Sprintf("stages=%d", len(specsCopy[idx].Stages)),
				Verified:        vErr == nil,
				ProtocolVersion: ProtocolVersionV3,
			}
			if vErr != nil {
				item.Error = vErr.Error()
				rep.AllVerified = false
			} else if includeRawJSON {
				if raw, mErr := json.Marshal(tr); mErr == nil {
					item.ExportJSON = string(raw)
				}
			}
			rep.Items = append(rep.Items, item)
			rep.TotalChecked++
		}

		if hasAuthority {
			cErr := m.V3AuthorityLogs().VerifyCluster(clusterID)
			rep.EpochHeight = authStatus.Height
			rep.EpochHead = authStatus.HeadHash
			rep.StateRoot = authStatus.StateRoot
			rep.EpochChainVerified = cErr == nil
			item := ProofVerificationItem{
				Kind:            "epoch_chain",
				Name:            clusterID,
				ID:              clusterID,
				Head:            authStatus.HeadHash,
				Outcome:         fmt.Sprintf("%s height=%d", authStatus.Mode, authStatus.Height),
				Verified:        cErr == nil,
				ProtocolVersion: ProtocolVersionV3,
				EpochHeight:     authStatus.Height,
				Anchored:        authStatus.CheckpointCount > 0,
			}
			if cErr != nil {
				item.Error = cErr.Error()
				rep.AllVerified = false
			} else if includeRawJSON {
				if raw, mErr := json.Marshal(authStatus); mErr == nil {
					item.ExportJSON = string(raw)
				}
			}
			rep.Items = append(rep.Items, item)
			rep.TotalChecked++
		}
	}

	for _, ch := range rep.Children {
		if ch != nil {
			if cErr := m.enrichProofReportWithV3(ch, ch.SwarmID, includeRawJSON); cErr != nil {
				return cErr
			}
			if !ch.AllVerified {
				rep.AllVerified = false
			}
		}
	}
	return nil
}

// V3ExportProofsRequest extends ExportProofsRequest with Nexum v3 proof toggles.
type V3ExportProofsRequest struct {
	ExportProofsRequest
	IncludeV3Proofs         bool `json:"include_v3_proofs,omitempty"`
	VerifyCausalSoD         bool `json:"verify_causal_sod,omitempty"`
	VerifyEpochChain        bool `json:"verify_epoch_chain,omitempty"`
	IncludeStreamingReports bool `json:"include_streaming_reports,omitempty"`
	IncludeProtocolV3       bool `json:"include_protocol_v3,omitempty"`
	IncludeThresholdAccords bool `json:"include_threshold_accords,omitempty"`
}

// V3ProofExportBundle extends ProofExportBundle with Nexum v3.0.0 sharded/streaming,
// CausalSoD, TwoPhaseSealed/Threshold Paillier, ProtocolV3Transcript, and EpochCommit proofs.
type V3ProofExportBundle struct {
	ProofExportBundle
	ProtocolVersion          int                                 `json:"protocol_version,omitempty"`
	GoalStoreMode            string                              `json:"goal_store_mode,omitempty"`
	ConsensusMode            string                              `json:"consensus_mode,omitempty"`
	ShardCount               int                                 `json:"shard_count,omitempty"`
	ShardedTasks             int                                 `json:"sharded_tasks,omitempty"`
	CausalSoDVerified        bool                                `json:"causal_sod_verified,omitempty"`
	CausalSoDBundle          *nex.CausalSoDProofBundle           `json:"causal_sod_bundle,omitempty"`
	EpochChainVerified       bool                                `json:"epoch_chain_verified,omitempty"`
	EpochHeight              uint64                              `json:"epoch_height,omitempty"`
	EpochHead                string                              `json:"epoch_head,omitempty"`
	StateRoot                string                              `json:"state_root,omitempty"`
	TwoPhaseSealedAccords    []nex.TwoPhaseSealedAccordBundle    `json:"two_phase_sealed_accords,omitempty"`
	TwoPhaseThresholdAccords []nex.TwoPhaseThresholdAccordBundle `json:"two_phase_threshold_accords,omitempty"`
	StreamingWorkReports     []nex.StreamingWorkReport           `json:"streaming_work_reports,omitempty"`
	ProtocolV3Transcripts    []nex.ProtocolV3Transcript          `json:"protocol_v3_transcripts,omitempty"`
	EpochCommits             []nex.EpochCommit                   `json:"epoch_commits,omitempty"`
	CertifiedCheckpoints     []nex.CertifiedCheckpoint           `json:"certified_checkpoints,omitempty"`
}

// HasV3Artifacts reports whether swarmID uses any Nexum v3 subsystem or artifact.
func (m *Manager) HasV3Artifacts(swarmID string) bool {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return false
	}
	if err := m.rlockHydrated(ls); err != nil {
		return false
	}
	st := ls.snapshotLocked()
	clusterID := ls.swarmClusterIDLocked()
	if st.ProtocolVersion >= ProtocolVersionV3 || st.GoalStoreMode == GoalStoreSharded ||
		(st.ConsensusMode != "" && st.ConsensusMode != ConsensusModeSingle) || st.EpochHeight > 0 {
		ls.mu.RUnlock()
		return true
	}
	for _, t := range st.Tasks {
		if t != nil && (t.ProtocolVersion >= ProtocolVersionV3 || t.StreamingRootDigest != "" || t.Artifacts["streaming_report"].Digest != "") {
			ls.mu.RUnlock()
			return true
		}
	}
	for _, ac := range st.Accords {
		if ac != nil && IsV3AccordPrivacy(ac.Privacy) {
			ls.mu.RUnlock()
			return true
		}
	}
	ls.mu.RUnlock()
	if _, aErr := m.SwarmAuthorityClusterStatus(swarmID, false); aErr == nil && clusterID != "" {
		return true
	}
	ls.v3Mu.Lock()
	hasSess := len(ls.v3Sessions) > 0 || len(ls.v3Streaming) > 0
	ls.v3Mu.Unlock()
	return hasSess
}

// ExportSwarmProofsWithV3 exports standard ProofExportBundle plus Nexum v3.0.0
// offline-verifiable proof artifacts (StreamingWorkReports, CausalSoDProofBundle,
// TwoPhaseSealed/Threshold Accord bundles, ProtocolV3Transcripts, and EpochCommits).
func (m *Manager) ExportSwarmProofsWithV3(req V3ExportProofsRequest) (*V3ProofExportBundle, error) {
	base, err := m.ExportSwarmProofs(req.ExportProofsRequest)
	if err != nil {
		return nil, err
	}
	out := &V3ProofExportBundle{
		ProofExportBundle: *base,
		ProtocolVersion:   ProtocolVersionV3,
	}
	ls, err := m.getLiveShallow(base.SwarmID)
	if err != nil {
		return nil, err
	}
	if err := m.ensureVaultAndArtifacts(ls); err != nil {
		return nil, err
	}
	if err := m.rlockHydrated(ls); err != nil {
		return nil, err
	}
	snap := ls.snapshotLocked()
	arts := ls.artifacts
	vault := ls.vault
	ls.mu.RUnlock()

	// Re-verify any v3 Accords (two_phase_sealed / threshold_paillier) via V3Accords()
	// since ExportSwarmProofs attempts legacy stores.Accords.Export first.
	verifiedV3Accords := make(map[string]bool, len(out.AccordBundles))
	for i := range out.AccordBundles {
		ab := &out.AccordBundles[i]
		ac := snap.Accords[ab.GateID]
		if ac == nil || !IsV3AccordPrivacy(ac.Privacy) {
			continue
		}
		ab.Sealed = true
		if ac.Phase == nex.AccordPhaseExpired {
			ab.Verified = true
			ab.Error = ""
		} else if vErr := m.V3Accords().VerifyAccord(base.SwarmID, ac.GateID); vErr != nil {
			ab.Verified = false
			ab.Error = vErr.Error()
		} else {
			ab.Verified = true
			ab.Error = ""
			ab.GuardStatuses = slices.Clone(ac.GuardStatuses)
			verifiedV3Accords[ac.GateID] = true
		}
	}
	recomputeBaseVerified := func(b *ProofExportBundle) bool {
		if b == nil {
			return false
		}
		for _, th := range b.TaskHandoffs {
			if !th.Verified {
				return false
			}
		}
		for _, ab := range b.AccordBundles {
			if !ab.Verified {
				return false
			}
		}
		for _, ep := range b.EvidenceProtocolBundles {
			if !ep.Verified {
				return false
			}
		}
		for _, cr := range b.ChildRollups {
			if !cr.Verified {
				return false
			}
			if cr.ChildProofs != nil && !cr.ChildProofs.AllVerified {
				return false
			}
		}
		return true
	}
	out.AllVerified = recomputeBaseVerified(&out.ProofExportBundle)

	if stats, sErr := m.SwarmStoreStats(base.SwarmID); sErr == nil && stats != nil {
		out.GoalStoreMode = nonEmpty(stats.GoalStoreMode, snap.GoalStoreMode)
		out.ConsensusMode = nonEmpty(stats.ConsensusMode, snap.ConsensusMode)
		out.ShardCount = stats.ShardCount
		out.ShardedTasks = stats.ShardedTasks
		out.EpochHeight = stats.EpochHeight
		out.EpochHead = stats.EpochHead
		out.StateRoot = stats.StateRoot
	} else {
		out.GoalStoreMode = snap.GoalStoreMode
		out.ConsensusMode = snap.ConsensusMode
	}

	includeAll := req.IncludeV3Proofs || (!req.VerifyCausalSoD && !req.VerifyEpochChain && !req.IncludeStreamingReports && !req.IncludeProtocolV3 && !req.IncludeThresholdAccords)

	if includeAll || req.VerifyCausalSoD {
		sodMgr, sErr := m.BuildSwarmCausalSoD(base.SwarmID)
		if sErr != nil {
			out.AllVerified = false
		} else if _, bundle, bErr := sodMgr.ExportAndVerifyProofBundleJSON(); bErr != nil {
			out.AllVerified = false
		} else {
			out.CausalSoDVerified = true
			out.CausalSoDBundle = &bundle
		}
	}

	if includeAll || req.IncludeStreamingReports {
		for _, tn := range snap.TaskOrder {
			t := snap.Tasks[tn]
			if t == nil || (t.StreamingRootDigest == "" && t.Artifacts["streaming_report"].Digest == "") {
				continue
			}
			workerPub, ok, _ := vault.PublicKey(t.Assignee)
			if !ok {
				out.AllVerified = false
				continue
			}
			sealed, sErr := LoadSealedStreamingReport(arts, t.TaskID, t.Generation, workerPub)
			if sErr != nil || sealed.Report == nil {
				out.AllVerified = false
				continue
			}
			out.StreamingWorkReports = append(out.StreamingWorkReports, *sealed.Report)
		}
	}

	if includeAll || req.IncludeThresholdAccords {
		for _, gid := range snap.AccordOrder {
			ac := snap.Accords[gid]
			if ac == nil || !IsV3AccordPrivacy(ac.Privacy) {
				continue
			}
			if ac.Privacy == BallotPrivacyThresholdPaillier || ac.ThresholdT > 0 {
				if tb, tErr := m.V3Accords().ExportThresholdBundle(base.SwarmID, ac.GateID); tErr == nil {
					if !verifiedV3Accords[ac.GateID] && VerifyTwoPhaseThresholdAccordCached(DefaultProofCache(), tb) != nil {
						out.AllVerified = false
					}
					out.TwoPhaseThresholdAccords = append(out.TwoPhaseThresholdAccords, tb)
				}
			} else if sb, sErr := m.V3Accords().ExportBundle(base.SwarmID, ac.GateID); sErr == nil {
				if !verifiedV3Accords[ac.GateID] && ac.Phase != nex.AccordPhaseOpen && VerifyTwoPhaseSealedAccordCached(DefaultProofCache(), sb) != nil {
					out.AllVerified = false
				}
				out.TwoPhaseSealedAccords = append(out.TwoPhaseSealedAccords, sb)
			}
		}
	}

	if includeAll || req.IncludeProtocolV3 {
		ls.v3Mu.Lock()
		var keys []string
		for k := range ls.v3Sessions {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if sess := ls.v3Sessions[k]; sess != nil {
				tr := sess.Transcript()
				if sess.VerifyTranscript() != nil {
					out.AllVerified = false
				}
				out.ProtocolV3Transcripts = append(out.ProtocolV3Transcripts, tr)
			}
		}
		ls.v3Mu.Unlock()
	}

	if includeAll || req.VerifyEpochChain {
		if st, aErr := m.SwarmAuthorityClusterStatus(base.SwarmID, true); aErr == nil && st != nil {
			out.EpochHeight = st.Height
			out.EpochHead = st.HeadHash
			out.StateRoot = st.StateRoot
			out.EpochCommits = slices.Clone(st.Commits)
			out.CertifiedCheckpoints = slices.Clone(st.Checkpoints)
			if m.V3AuthorityLogs().VerifyCluster(st.ClusterID) != nil {
				out.AllVerified = false
			} else {
				out.EpochChainVerified = true
			}
		}
	}
	return out, nil
}

type v3SwarmInitConfig struct {
	shardedOpts           ShardedGoalStoreOptions
	snapshotGoalStoreMode string
	consensusMode         string
	snapshotConsensusMode string
	protocolVersion       int
	authorityMembers      []string
}
