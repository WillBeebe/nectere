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

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/proof"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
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
	if protoVer != 0 && protoVer != ProtocolVersionV3 {
		return v3SwarmInitConfig{}, fmt.Errorf("unsupported protocol_version %d (want %d)", protoVer, ProtocolVersionV3)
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
	return proof.NormalizeConsensusMode(raw)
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
		if existing.HasMemberFamilyDrift(snap) {
			rebuilt, err := m.BuildSwarmCausalSoD(swarmID)
			if err != nil {
				return nil, err
			}
			ls.v3Mu.Lock()
			ls.v3CausalSoD = rebuilt
			ls.v3Specs = nil
			ls.v3Sessions = nil
			ls.v3Mu.Unlock()
			return rebuilt, nil
		}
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
	swarmID             string
	caller              string
	witVault            *KeyVault
	witPub              nex.Public
	witFamily           string
	workerName          string
	workerPub           nex.Public
	workerPubID         string
	workerFamily        string
	coordPub            nex.Public
	deciderPub          nex.Public
	witPubByName        map[string]nex.Public
	eligibleWitnessPubs []nex.Public
	reqWitnesses        []string
	taskName            string
	taskPurpose         string
	protoID             string
	stageID             string
	generation          int
	reportHash          string
	reportSummary       string
	dissentPolicy       string
	dissent             bool
	severity            nex.ReviewSeverity
	score               float64
	assessment          string
	challengeDigest     string
}

type v3WitnessReviewResult struct {
	review   nex.GradedReview
	blocking bool
}

func (m *Manager) prepareAndRecordV3WitnessReview(ls *liveSwarm, p v3WitnessReviewParams) (*v3WitnessReviewResult, error) {
	res, commit, err := m.prepareV3WitnessReview(ls, p)
	if err != nil {
		return nil, err
	}
	if err := commit(); err != nil {
		return nil, err
	}
	return res, nil
}

func (m *Manager) prepareV3WitnessReview(ls *liveSwarm, p v3WitnessReviewParams) (*v3WitnessReviewResult, func() error, error) {
	sodMgr, err := m.ensureV3CausalSoDMgr(ls, p.swarmID)
	if err != nil {
		return nil, nil, err
	}
	if len(p.deciderPub.Signing) > 0 && p.deciderPub.Validate() == nil {
		deciderName := subleaseDeciderVaultKey
		if p.deciderPub.ID() == p.coordPub.ID() {
			deciderName = ""
		}
		if _, err := sodMgr.RegisterActorWithPublic(deciderName, p.deciderPub, "", "", "", "", false); err != nil {
			return nil, nil, err
		}
	}
	if err := sodMgr.EnsureStage(nex.StageArtifactEvent{
		StageID:    p.stageID,
		Generation: max(p.generation, 1),
		WorkerID:   p.workerPubID,
	}); err != nil {
		return nil, nil, err
	}
	if p.workerPubID != "" {
		if err := sodMgr.AdmitWorker(p.stageID, p.workerPubID); err != nil {
			return nil, nil, err
		}
	}
	if err := sodMgr.AdmitReviewer(p.stageID, p.witPub.ID()); err != nil {
		return nil, nil, err
	}

	plan := proof.AssembleV3WitnessReviewSpecPlan(proof.V3WitnessReviewSpecInput{
		WitnessPub:    p.witPub,
		WorkerPub:     p.workerPub,
		WorkerPubID:   p.workerPubID,
		CoordPub:      p.coordPub,
		DeciderPub:    p.deciderPub,
		WitnessPubs:   p.witPubByName,
		ReqWitnesses:  p.reqWitnesses,
		DissentPolicy: p.dissentPolicy,
		Dissent:       p.dissent,
		Severity:      p.severity,
	})
	if len(p.eligibleWitnessPubs) > 0 {
		seenPart := make(map[string]bool, len(plan.Participants)+len(p.eligibleWitnessPubs))
		for _, part := range plan.Participants {
			seenPart[part.ID()] = true
		}
		seenWit := make(map[string]bool, len(plan.WitnessIDs)+len(p.eligibleWitnessPubs))
		for _, wid := range plan.WitnessIDs {
			seenWit[wid] = true
		}
		for _, ep := range p.eligibleWitnessPubs {
			if len(ep.Signing) == 0 {
				continue
			}
			id := ep.ID()
			if id == "" || id == p.workerPubID {
				continue
			}
			if !seenPart[id] {
				seenPart[id] = true
				plan.Participants = append(plan.Participants, ep)
			}
			if !seenWit[id] {
				seenWit[id] = true
				plan.WitnessIDs = append(plan.WitnessIDs, id)
			}
		}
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
			plan.Participants,
			plan.Workers,
			plan.WitnessIDs,
			plan.Deciders,
			plan.Quorum,
			plan.Policy,
			sodMgr,
		)
		if bErr != nil {
			return nil, nil, bErr
		}
		builtSess, sErr := NewV3ProtocolSession(builtSpec, sodMgr)
		if sErr != nil {
			return nil, nil, sErr
		}
		if p.workerPubID != "" && p.reportHash != "" {
			if wid, _, wOK, _ := ls.vault.Identity(p.workerName); wOK {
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

	review, err := SignV3GradedReviewFromVault(spec, p.witVault, p.caller, V3GradedReviewInput{
		StageID:         p.stageID,
		TargetDigest:    p.reportHash,
		ModelFamily:     p.witFamily,
		Severity:        plan.EffectiveSeverity,
		Approve:         !p.dissent,
		Score:           p.score,
		Assessment:      p.assessment,
		ChallengeDigest: p.challengeDigest,
	})
	if err != nil {
		return nil, nil, err
	}
	blocking, err := V3StageReviewIsBlocking(spec, p.stageID, review)
	if err != nil {
		return nil, nil, err
	}
	commit := func() error {
		if _, err := sess.SubmitGradedReview(review); err != nil {
			return err
		}
		return sodMgr.RecordReviewOutcome(p.stageID, p.witPub.ID(), !p.dissent, plan.EffectiveSeverity, plan.Policy)
	}
	return &v3WitnessReviewResult{review: review, blocking: blocking}, commit, nil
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
	vault := ls.vault
	poolVault := ls.verifierPoolVault
	ls.mu.RUnlock()

	if err := sodMgr.SyncFromSwarm(snap, vault, poolVault); err != nil {
		return nil, err
	}

	stages := proof.ExtractCausalSoDInputs(snap)
	// Pass 1: register all stages before admitting reviewers or recording outcomes
	// so any out-of-order parent references resolve during graph compilation.
	for _, stage := range stages {
		if err := sodMgr.EnsureStage(stage.Event); err != nil {
			return nil, err
		}
	}
	// Pass 2: admit reviewers and record review outcomes once every stage exists.
	for _, stage := range stages {
		for _, rv := range stage.Reviews {
			if err := sodMgr.AdmitReviewer(stage.Event.StageID, rv.WitnessRef); err != nil {
				return nil, err
			}
			if err := sodMgr.RecordReviewOutcome(stage.Event.StageID, rv.WitnessRef, rv.Approve, rv.Severity, rv.Policy); err != nil {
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

	stats, sErr := m.SwarmStoreStats(swarmID)
	if sErr != nil {
		stats = nil
	}
	proof.ApplyV3ReportStoreStats(rep, snap, stats)

	var streamingInputs []proof.StreamingReportProofInput
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil || (t.StreamingRootDigest == "" && t.Artifacts["streaming_report"].Digest == "") {
			continue
		}
		if workerPub, ok, _ := vault.PublicKey(t.Assignee); ok && arts != nil {
			sealed, loadErr := LoadSealedStreamingReport(arts, t.TaskID, t.Generation, workerPub)
			streamingInputs = append(streamingInputs, proof.StreamingReportProofInput{
				TaskName:            t.Name,
				TaskID:              t.TaskID,
				StreamingRootDigest: t.StreamingRootDigest,
				StreamingChunks:     t.StreamingChunks,
				EpochHeight:         t.EpochHeight,
				SealedRootDigest:    sealed.SealedRootDigest,
				Report:              sealed.Report,
				Err:                 loadErr,
			})
		}
	}
	hasStreaming, hasV3Tasks, hasV3Accords := proof.ApplyV3ReportStreamingAndAccords(rep, snap, streamingInputs, includeRawJSON)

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

	if proof.IsV3ReportActive(snap, rep, hasStreaming, hasV3Tasks, hasV3Accords, hasAuthority, len(sessionsCopy)) {
		causalIn := &proof.CausalSoDProofInput{}
		if sodMgr, sErr := m.BuildSwarmCausalSoD(swarmID); sErr != nil {
			causalIn.BuildErr = sErr
		} else {
			bundleBytes, bundle, bErr := sodMgr.ExportAndVerifyProofBundleJSON()
			causalIn.Bundle = bundle
			causalIn.BundleJSON = bundleBytes
			causalIn.VerifyErr = bErr
		}

		transcriptInputs := make([]proof.ProtocolV3TranscriptProofInput, 0, len(sessionsCopy))
		for idx, sess := range sessionsCopy {
			transcriptInputs = append(transcriptInputs, proof.ProtocolV3TranscriptProofInput{
				Nonce:      specsCopy[idx].Nonce,
				ProtocolID: specsCopy[idx].ProtocolID,
				StageCount: len(specsCopy[idx].Stages),
				Transcript: sess.Transcript(),
				VerifyErr:  sess.VerifyTranscript(),
			})
		}

		var epochIn *proof.EpochChainProofInput
		if hasAuthority {
			cErr := m.V3AuthorityLogs().VerifyCluster(clusterID)
			var statusJSON []byte
			if cErr == nil && includeRawJSON {
				statusJSON, _ = json.Marshal(authStatus)
			}
			epochIn = &proof.EpochChainProofInput{
				ClusterID:       clusterID,
				Mode:            authStatus.Mode,
				Height:          authStatus.Height,
				HeadHash:        authStatus.HeadHash,
				StateRoot:       authStatus.StateRoot,
				CheckpointCount: authStatus.CheckpointCount,
				StatusJSON:      statusJSON,
				VerifyErr:       cErr,
			}
		}

		proof.ApplyV3ActiveProofItems(rep, swarmID, snap, causalIn, transcriptInputs, epochIn, includeRawJSON)
	}

	for _, ch := range rep.Children {
		if ch != nil {
			if cErr := m.enrichProofReportWithV3(ch, ch.SwarmID, includeRawJSON); cErr != nil {
				return cErr
			}
		}
	}
	proof.PropagateChildReportVerification(rep)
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
	ls.mu.RUnlock()
	if proof.SnapshotHasV3Artifacts(st) {
		return true
	}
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

	// Re-verify any still-open v3 Accords (two_phase_sealed / threshold_paillier) via V3Accords()
	// since stores.Accords.ExportBundle persists terminal TwoPhase bundles at resolution.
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
	baseAllVerified := recomputeBaseVerified(&out.ProofExportBundle)
	stats, sErr := m.SwarmStoreStats(base.SwarmID)
	if sErr != nil {
		stats = nil
	}
	sel := proof.ResolveV3ExportSelection(proof.V3ExportFlags{
		IncludeV3Proofs:         req.IncludeV3Proofs,
		VerifyCausalSoD:         req.VerifyCausalSoD,
		VerifyEpochChain:        req.VerifyEpochChain,
		IncludeStreamingReports: req.IncludeStreamingReports,
		IncludeProtocolV3:       req.IncludeProtocolV3,
		IncludeThresholdAccords: req.IncludeThresholdAccords,
	})

	assemblyIn := proof.V3ExportAssemblyInput{
		BaseAllVerified: baseAllVerified,
		Snapshot:        snap,
		StoreStats:      stats,
		Selection:       sel,
	}

	if sel.CausalSoD {
		causalIn := &proof.CausalSoDProofInput{}
		if sodMgr, cErr := m.BuildSwarmCausalSoD(base.SwarmID); cErr != nil {
			causalIn.BuildErr = cErr
		} else {
			_, bundle, bErr := sodMgr.ExportAndVerifyProofBundleJSON()
			causalIn.Bundle = bundle
			causalIn.VerifyErr = bErr
		}
		assemblyIn.CausalSoD = causalIn
	}

	if sel.StreamingReports {
		for _, tn := range snap.TaskOrder {
			t := snap.Tasks[tn]
			if t == nil || (t.StreamingRootDigest == "" && t.Artifacts["streaming_report"].Digest == "") {
				continue
			}
			workerPub, ok, _ := vault.PublicKey(t.Assignee)
			if !ok {
				assemblyIn.StreamingReports = append(assemblyIn.StreamingReports, proof.StreamingExportInput{MissingWorkerPub: true})
				continue
			}
			sealed, loadErr := LoadSealedStreamingReport(arts, t.TaskID, t.Generation, workerPub)
			assemblyIn.StreamingReports = append(assemblyIn.StreamingReports, proof.StreamingExportInput{
				Report: sealed.Report,
				Err:    loadErr,
			})
		}
	}

	if sel.ThresholdAccords {
		for _, gid := range snap.AccordOrder {
			ac := snap.Accords[gid]
			if ac == nil || !IsV3AccordPrivacy(ac.Privacy) {
				continue
			}
			if ac.Privacy == BallotPrivacyThresholdPaillier || ac.ThresholdT > 0 {
				if tb, tErr := m.V3Accords().ExportThresholdBundle(base.SwarmID, ac.GateID); tErr == nil {
					assemblyIn.ThresholdAccords = append(assemblyIn.ThresholdAccords, proof.ThresholdAccordExportInput{
						GateID:          ac.GateID,
						AlreadyVerified: verifiedV3Accords[ac.GateID],
						Bundle:          tb,
					})
				}
			} else if sb, sErr := m.V3Accords().ExportBundle(base.SwarmID, ac.GateID); sErr == nil {
				assemblyIn.SealedAccords = append(assemblyIn.SealedAccords, proof.SealedAccordExportInput{
					GateID:          ac.GateID,
					Phase:           ac.Phase,
					AlreadyVerified: verifiedV3Accords[ac.GateID],
					Bundle:          sb,
				})
			}
		}
	}

	if sel.ProtocolV3 {
		ls.v3Mu.Lock()
		var keys []string
		for k := range ls.v3Sessions {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if sess := ls.v3Sessions[k]; sess != nil {
				assemblyIn.ProtocolTranscripts = append(assemblyIn.ProtocolTranscripts, proof.ProtocolV3TranscriptExportInput{
					Transcript: sess.Transcript(),
					VerifyErr:  sess.VerifyTranscript(),
				})
			}
		}
		ls.v3Mu.Unlock()
	}

	if sel.EpochChain {
		if st, aErr := m.SwarmAuthorityClusterStatus(base.SwarmID, true); aErr == nil && st != nil {
			assemblyIn.EpochChain = &proof.EpochChainExportInput{
				Height:      st.Height,
				HeadHash:    st.HeadHash,
				StateRoot:   st.StateRoot,
				Commits:     st.Commits,
				Checkpoints: st.Checkpoints,
				VerifyErr:   m.V3AuthorityLogs().VerifyCluster(st.ClusterID),
			}
		}
	}

	assembled := proof.AssembleV3ProofExport(DefaultProofCache(), assemblyIn)
	out.AllVerified = assembled.AllVerified
	out.GoalStoreMode = assembled.GoalStoreMode
	out.ConsensusMode = assembled.ConsensusMode
	out.ShardCount = assembled.ShardCount
	out.ShardedTasks = assembled.ShardedTasks
	out.CausalSoDVerified = assembled.CausalSoDVerified
	out.CausalSoDBundle = assembled.CausalSoDBundle
	out.EpochChainVerified = assembled.EpochChainVerified
	out.EpochHeight = assembled.EpochHeight
	out.EpochHead = assembled.EpochHead
	out.StateRoot = assembled.StateRoot
	out.TwoPhaseSealedAccords = assembled.TwoPhaseSealedAccords
	out.TwoPhaseThresholdAccords = assembled.TwoPhaseThresholdAccords
	out.StreamingWorkReports = assembled.StreamingWorkReports
	out.ProtocolV3Transcripts = assembled.ProtocolV3Transcripts
	out.EpochCommits = assembled.EpochCommits
	out.CertifiedCheckpoints = assembled.CertifiedCheckpoints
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
