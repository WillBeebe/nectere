package proof

import (
	"container/heap"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// BallotPrivacyTwoPhaseSealed matches v3.BallotPrivacyTwoPhaseSealed without
	// introducing a package import cycle between commitment/proof and commitment/v3.
	BallotPrivacyTwoPhaseSealed nex.BallotPrivacy = "two_phase_sealed"

	// BallotPrivacyThresholdPaillier matches v3.BallotPrivacyThresholdPaillier.
	BallotPrivacyThresholdPaillier nex.BallotPrivacy = "threshold_paillier"

	// GoalStoreModeSharded matches backend.GoalStoreSharded without pulling
	// storage/SQL dependencies into pure proof assembly.
	GoalStoreModeSharded = "sharded"
)

// IsV3AccordPrivacy reports whether p uses a Nexum v3 two-phase or threshold privacy mode.
func IsV3AccordPrivacy(p nex.BallotPrivacy) bool {
	if len(p) > 2048 {
		return false
	}
	res, err := DecideV3Privacy(DecideV3PrivacyInput{Privacy: string(p)})
	return err == nil && res.Supported
}

// NormalizeConsensusMode validates and canonicalizes a swarm consensus_mode setting.
func NormalizeConsensusMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", model.ConsensusModeSingle:
		return model.ConsensusModeSingle, nil
	case model.ConsensusModeMajority, "majority", "raft":
		return model.ConsensusModeMajority, nil
	case model.ConsensusModeBFT, "bft", "hotstuff":
		return model.ConsensusModeBFT, nil
	default:
		return "", fmt.Errorf("unsupported consensus_mode %q (want single, majority, or bft)", raw)
	}
}

// SnapshotHasV3Artifacts reports whether a detached SwarmSnapshot carries any
// Nexum v3 metadata, streaming work reports, or v3 Accord privacy modes.
func SnapshotHasV3Artifacts(snap *model.SwarmSnapshot) bool {
	if snap == nil {
		return false
	}
	if snap.ProtocolVersion >= model.ProtocolVersionV3 ||
		snap.GoalStoreMode == GoalStoreModeSharded ||
		(snap.ConsensusMode != "" && snap.ConsensusMode != model.ConsensusModeSingle) ||
		snap.EpochHeight > 0 {
		return true
	}
	for _, t := range snap.Tasks {
		if t != nil && (t.ProtocolVersion >= model.ProtocolVersionV3 || t.StreamingRootDigest != "" || t.Artifacts["streaming_report"].Digest != "") {
			return true
		}
	}
	for _, ac := range snap.Accords {
		if ac != nil && IsV3AccordPrivacy(ac.Privacy) {
			return true
		}
	}
	return false
}

// NormalizeReviewSeverity applies the default v3 severity when callers omit it.
func NormalizeReviewSeverity(severity nex.ReviewSeverity, dissent bool) nex.ReviewSeverity {
	res, err := DecideV3Severity(DecideV3SeverityInput{Provided: severity != "", Dissent: dissent})
	if err != nil {
		return severity
	}
	switch res.Severity {
	case "blocking":
		return nex.SeverityBlocking
	case "advisory":
		return nex.SeverityAdvisory
	default:
		return severity
	}
}

// CausalSoDReviewInput captures a detached review outcome to replay into CausalSoDGraph.
type CausalSoDReviewInput struct {
	WitnessRef string
	Approve    bool
	Severity   nex.ReviewSeverity
	Policy     nex.GradedReviewPolicy
}

// CausalSoDStageInput pairs a detached stage event with its ordered review outcomes.
type CausalSoDStageInput struct {
	Event   nex.StageArtifactEvent
	Reviews []CausalSoDReviewInput
}

type intMinHeap []int

func (h intMinHeap) Len() int           { return len(h) }
func (h intMinHeap) Less(i, j int) bool { return h[i] < h[j] }
func (h intMinHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *intMinHeap) Push(x any)        { *h = append(*h, x.(int)) }
func (h *intMinHeap) Pop() any {
	old := *h
	n := len(old)
	v := old[n-1]
	*h = old[:n-1]
	return v
}

// ExtractCausalSoDInputs deterministically derives stage artifact events and graded
// review outcomes from a detached SwarmSnapshot without touching live locks or stores.
// Skipped tasks (no resolved worker PublicID, no reviews, and no CausalStageID) are
// omitted and filtered out of downstream ParentStageIDs, and emitted stages are
// topologically ordered parents-before-children using TaskOrder index as tie-breaker.
func ExtractCausalSoDInputs(snap *model.SwarmSnapshot) []CausalSoDStageInput {
	if snap == nil || len(snap.TaskOrder) == 0 {
		return nil
	}

	type stageCandidate struct {
		input       CausalSoDStageInput
		pendingDeps []model.PendingTaskDep
	}

	candidates := make([]stageCandidate, 0, len(snap.TaskOrder))
	stageIDByTaskName := make(map[string]string, len(snap.TaskOrder))
	idxByStageID := make(map[string]int, len(snap.TaskOrder))
	seenTasks := make(map[string]bool, len(snap.TaskOrder))

	for _, tn := range snap.TaskOrder {
		if tn == "" || seenTasks[tn] {
			continue
		}
		seenTasks[tn] = true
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
		stageID := nonEmpty(t.CausalStageID, nonEmpty(t.Name, tn))
		if stageID == "" {
			continue
		}
		artDigest := firstArtifactDigestDeterministic(t.Artifacts)
		stage := CausalSoDStageInput{
			Event: nex.StageArtifactEvent{
				StageID:           stageID,
				Generation:        max(int(t.Generation), 1),
				WorkerID:          workerID,
				ArtifactLineageID: artDigest,
			},
			Reviews: make([]CausalSoDReviewInput, 0, len(t.Reviews)),
		}
		for _, rv := range t.Reviews {
			witRef := nonEmpty(rv.WitnessID, rv.Witness)
			sev := NormalizeReviewSeverity(rv.ReviewSeverity, rv.Dissent)
			pol := nex.GradedReviewPolicy{MaxAllowedMajor: 0, BlockOnCritical: true}
			if t.DissentPolicy == "record" && sev != nex.SeverityBlocking {
				pol.BlockOnCritical = false
			}
			stage.Reviews = append(stage.Reviews, CausalSoDReviewInput{
				WitnessRef: witRef,
				Approve:    !rv.Dissent,
				Severity:   sev,
				Policy:     pol,
			})
		}

		idx := len(candidates)
		candidates = append(candidates, stageCandidate{
			input:       stage,
			pendingDeps: t.PendingDeps,
		})
		stageIDByTaskName[tn] = stageID
		if t.Name != "" && t.Name != tn {
			stageIDByTaskName[t.Name] = stageID
		}
		if _, exists := idxByStageID[stageID]; !exists {
			idxByStageID[stageID] = idx
		}
	}

	n := len(candidates)
	if n == 0 {
		return nil
	}

	children := make([][]int, n)
	inDeg := make([]int, n)
	for i := range candidates {
		if len(candidates[i].pendingDeps) == 0 {
			continue
		}
		var parents []string
		for _, pd := range candidates[i].pendingDeps {
			pid, ok := stageIDByTaskName[pd.TaskName]
			if !ok || pid == "" || slices.Contains(parents, pid) {
				continue
			}
			parents = append(parents, pid)
			if pIdx, hasIdx := idxByStageID[pid]; hasIdx {
				children[pIdx] = append(children[pIdx], i)
				inDeg[i]++
			}
		}
		candidates[i].input.Event.ParentStageIDs = parents
	}

	ready := &intMinHeap{}
	heap.Init(ready)
	for i := 0; i < n; i++ {
		if inDeg[i] == 0 {
			heap.Push(ready, i)
		}
	}

	out := make([]CausalSoDStageInput, 0, n)
	emitted := make([]bool, n)
	for ready.Len() > 0 {
		u := heap.Pop(ready).(int)
		emitted[u] = true
		out = append(out, candidates[u].input)
		for _, v := range children[u] {
			inDeg[v]--
			if inDeg[v] == 0 {
				heap.Push(ready, v)
			}
		}
	}
	// Preserve any cyclic nodes deterministically so downstream VerifyCausalSoDProof
	// still detects and rejects the cycle rather than dropping stages silently.
	if len(out) < n {
		for i := 0; i < n; i++ {
			if !emitted[i] {
				out = append(out, candidates[i].input)
			}
		}
	}
	return out
}

func firstArtifactDigestDeterministic(arts map[string]nex.ArtifactRef) string {
	if len(arts) == 0 {
		return ""
	}
	if len(arts) == 1 {
		for _, ref := range arts {
			return ref.Digest
		}
	}
	keys := make([]string, 0, len(arts))
	for k := range arts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return arts[keys[0]].Digest
}

// V3WitnessReviewSpecInput carries detached identity and policy inputs for assembling
// a single-stage ProtocolSpecV3 review plan.
type V3WitnessReviewSpecInput struct {
	WitnessPub    nex.Public
	WorkerPub     nex.Public
	WorkerPubID   string
	CoordPub      nex.Public
	DeciderPub    nex.Public
	WitnessPubs   map[string]nex.Public
	ReqWitnesses  []string
	DissentPolicy string
	Dissent       bool
	Severity      nex.ReviewSeverity
}

// V3WitnessReviewSpecPlan is the pure assembled participant, quorum, and policy plan
// for a single-stage v3 witness review.
type V3WitnessReviewSpecPlan struct {
	Participants      []nex.Public
	Workers           []string
	WitnessIDs        []string
	Deciders          []string
	Quorum            nex.WitnessQuorum
	Policy            nex.GradedReviewPolicy
	EffectiveSeverity nex.ReviewSeverity
}

// AssembleV3WitnessReviewSpecPlan deterministically computes deduplicated participants,
// witness/worker/decider IDs, quorum, graded review policy, and effective severity.
func AssembleV3WitnessReviewSpecPlan(in V3WitnessReviewSpecInput) V3WitnessReviewSpecPlan {
	witnessIDs := make([]string, 0, len(in.ReqWitnesses)+1)
	partMap := make(map[string]nex.Public)
	addPart := func(pub nex.Public) {
		if len(pub.Signing) == 0 {
			return
		}
		if id := pub.ID(); id != "" {
			partMap[id] = pub
		}
	}
	addPart(in.WitnessPub)
	addPart(in.WorkerPub)
	addPart(in.CoordPub)
	addPart(in.DeciderPub)
	for _, wn := range in.ReqWitnesses {
		if wp, ok := in.WitnessPubs[wn]; ok && wp.ID() != "" {
			addPart(wp)
			witnessIDs = append(witnessIDs, wp.ID())
		}
	}
	if witID := in.WitnessPub.ID(); witID != "" && !slices.Contains(witnessIDs, witID) {
		witnessIDs = append(witnessIDs, witID)
	}
	partIDs := make([]string, 0, len(partMap))
	for id := range partMap {
		partIDs = append(partIDs, id)
	}
	sort.Strings(partIDs)
	participants := make([]nex.Public, 0, len(partIDs))
	for _, id := range partIDs {
		participants = append(participants, partMap[id])
	}

	workers := []string{}
	if in.WorkerPubID != "" {
		workers = []string{in.WorkerPubID}
	}
	deciders := []string{}
	if len(in.DeciderPub.Signing) > 0 {
		deciders = []string{in.DeciderPub.ID()}
	} else if len(in.CoordPub.Signing) > 0 {
		deciders = []string{in.CoordPub.ID()}
	}
	totalN := max(len(witnessIDs), 1)
	quorum := nex.WitnessQuorum{RequiredM: totalN, TotalN: totalN}
	policy := nex.GradedReviewPolicy{
		MaxAllowedMajor: 0,
		BlockOnCritical: true,
	}
	if strings.EqualFold(strings.TrimSpace(in.DissentPolicy), "record") &&
		in.Severity != nex.SeverityBlocking &&
		in.Severity != nex.SeverityCritical {
		policy.MaxAllowedMajor = totalN
		policy.BlockOnCritical = false
	}

	return V3WitnessReviewSpecPlan{
		Participants:      participants,
		Workers:           workers,
		WitnessIDs:        witnessIDs,
		Deciders:          deciders,
		Quorum:            quorum,
		Policy:            policy,
		EffectiveSeverity: NormalizeReviewSeverity(in.Severity, in.Dissent),
	}
}

// StreamingReportProofInput carries a pre-loaded streaming work report result for pure report assembly.
type StreamingReportProofInput struct {
	TaskName            string
	TaskID              string
	StreamingRootDigest string
	StreamingChunks     int
	EpochHeight         uint64
	SealedRootDigest    string
	Report              *nex.StreamingWorkReport
	Err                 error
}

// CausalSoDProofInput carries a pre-built and pre-verified CausalSoD proof bundle.
type CausalSoDProofInput struct {
	BuildErr   error
	VerifyErr  error
	Bundle     nex.CausalSoDProofBundle
	BundleJSON []byte
}

// ProtocolV3TranscriptProofInput carries a detached ProtocolSpecV3 transcript and verification result.
type ProtocolV3TranscriptProofInput struct {
	Nonce      string
	ProtocolID string
	StageCount int
	Transcript nex.ProtocolV3Transcript
	VerifyErr  error
}

// EpochChainProofInput carries detached AuthorityCluster status and verification result.
type EpochChainProofInput struct {
	ClusterID       string
	Mode            nex.QuorumMode
	Height          uint64
	HeadHash        string
	StateRoot       string
	CheckpointCount int
	StatusJSON      []byte
	VerifyErr       error
}

// V3ProofReportEnrichment bundles all detached v3 inputs for single-call report assembly.
type V3ProofReportEnrichment struct {
	SwarmID             string
	Snapshot            *model.SwarmSnapshot
	StoreStats          *model.SwarmStoreStats
	StreamingReports    []StreamingReportProofInput
	CausalSoD           *CausalSoDProofInput
	ProtocolTranscripts []ProtocolV3TranscriptProofInput
	EpochChain          *EpochChainProofInput
	IncludeRawJSON      bool
}

// ApplyV3ReportStoreStats populates v3 store and epoch summary fields on rep from
// live stats when available, falling back to detached snapshot metadata.
func ApplyV3ReportStoreStats(rep *model.SwarmProofReport, snap *model.SwarmSnapshot, stats *model.SwarmStoreStats) {
	if rep == nil || snap == nil {
		return
	}
	if stats != nil {
		rep.GoalStoreMode = nonEmpty(stats.GoalStoreMode, snap.GoalStoreMode)
		rep.ShardCount = stats.ShardCount
		rep.ConsensusMode = nonEmpty(stats.ConsensusMode, snap.ConsensusMode)
		rep.EpochHeight = stats.EpochHeight
		rep.EpochHead = stats.EpochHead
		rep.StateRoot = stats.StateRoot
		return
	}
	rep.GoalStoreMode = snap.GoalStoreMode
	rep.ConsensusMode = snap.ConsensusMode
	rep.EpochHeight = snap.EpochHeight
	rep.EpochHead = snap.EpochHead
	rep.StateRoot = snap.StateRoot
}

// ApplyV3ReportStreamingAndAccords appends detached streaming report items to rep,
// upgrades v3 Accord items to their v3 proof kinds, and returns v3 activity signals.
func ApplyV3ReportStreamingAndAccords(
	rep *model.SwarmProofReport,
	snap *model.SwarmSnapshot,
	streaming []StreamingReportProofInput,
	includeRawJSON bool,
) (hasStreaming, hasV3Tasks, hasV3Accords bool) {
	if rep == nil || snap == nil {
		return false, false, false
	}
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil {
			continue
		}
		if t.ProtocolVersion >= model.ProtocolVersionV3 {
			hasV3Tasks = true
		}
		if t.StreamingRootDigest != "" || t.Artifacts["streaming_report"].Digest != "" {
			hasStreaming = true
		}
	}
	for _, st := range streaming {
		hasStreaming = true
		stItem := model.ProofVerificationItem{
			Kind:            "streaming_work_report",
			Name:            st.TaskName + ":streaming",
			ID:              st.TaskID,
			Head:            st.StreamingRootDigest,
			Outcome:         fmt.Sprintf("chunks=%d", st.StreamingChunks),
			ProtocolVersion: model.ProtocolVersionV3,
			EpochHeight:     st.EpochHeight,
		}
		if st.Err != nil {
			stItem.Error = st.Err.Error()
			rep.AllVerified = false
		} else {
			stItem.Verified = true
			stItem.Head = st.SealedRootDigest
			if includeRawJSON && st.Report != nil {
				if raw, mErr := json.Marshal(st.Report); mErr == nil {
					stItem.ExportJSON = string(raw)
				}
			}
		}
		rep.Items = append(rep.Items, stItem)
		rep.TotalChecked++
	}
	for i := range rep.Items {
		if rep.Items[i].Kind == "accord_bundle" {
			if ac := snap.Accords[rep.Items[i].Name]; ac != nil && IsV3AccordPrivacy(ac.Privacy) {
				hasV3Accords = true
				rep.Items[i].ProtocolVersion = model.ProtocolVersionV3
				if ac.Privacy == BallotPrivacyThresholdPaillier || ac.ThresholdT > 0 {
					rep.Items[i].Kind = "two_phase_threshold_accord"
				} else {
					rep.Items[i].Kind = "two_phase_sealed_accord"
				}
			}
		}
	}
	return hasStreaming, hasV3Tasks, hasV3Accords
}

// IsV3ReportActive reports whether any v3 subsystem or artifact is active on the swarm.
func IsV3ReportActive(
	snap *model.SwarmSnapshot,
	rep *model.SwarmProofReport,
	hasStreaming, hasV3Tasks, hasV3Accords, hasAuthority bool,
	protocolSessionCount int,
) bool {
	if snap == nil || rep == nil {
		return false
	}
	return snap.ProtocolVersion >= model.ProtocolVersionV3 ||
		rep.GoalStoreMode == GoalStoreModeSharded ||
		(rep.ConsensusMode != "" && rep.ConsensusMode != model.ConsensusModeSingle) ||
		hasStreaming || hasV3Tasks || hasV3Accords || hasAuthority || protocolSessionCount > 0
}

// ApplyV3ActiveProofItems attaches CausalSoD, ProtocolSpecV3 transcript, and EpochChain
// verification items to rep when v3 proofs are active.
func ApplyV3ActiveProofItems(
	rep *model.SwarmProofReport,
	swarmID string,
	snap *model.SwarmSnapshot,
	causal *CausalSoDProofInput,
	transcripts []ProtocolV3TranscriptProofInput,
	epoch *EpochChainProofInput,
	includeRawJSON bool,
) {
	if rep == nil || snap == nil {
		return
	}
	rep.ProtocolVersion = max(snap.ProtocolVersion, model.ProtocolVersionV3)
	if causal != nil {
		if causal.BuildErr != nil {
			rep.AllVerified = false
			rep.Items = append(rep.Items, model.ProofVerificationItem{
				Kind:            "causal_sod",
				Name:            "causal_sod_graph",
				ID:              swarmID,
				Outcome:         "invalid",
				Verified:        false,
				ProtocolVersion: model.ProtocolVersionV3,
				Error:           causal.BuildErr.Error(),
			})
			rep.TotalChecked++
		} else {
			item := model.ProofVerificationItem{
				Kind:            "causal_sod",
				Name:            "causal_sod_graph",
				ID:              swarmID,
				Head:            nex.Hash(causal.Bundle),
				Outcome:         fmt.Sprintf("stages=%d", len(causal.Bundle.Stages)),
				Verified:        causal.VerifyErr == nil,
				ProtocolVersion: model.ProtocolVersionV3,
			}
			if causal.VerifyErr != nil {
				item.Error = causal.VerifyErr.Error()
				rep.AllVerified = false
			} else {
				rep.CausalSoDVerified = true
				if includeRawJSON && len(causal.BundleJSON) > 0 {
					item.ExportJSON = string(causal.BundleJSON)
				}
			}
			rep.Items = append(rep.Items, item)
			rep.TotalChecked++
		}
	}

	for _, tr := range transcripts {
		item := model.ProofVerificationItem{
			Kind:            "protocol_v3_transcript",
			Name:            fmt.Sprintf("protocol_v3:%s", tr.Nonce),
			ID:              tr.ProtocolID,
			Head:            nex.Hash(tr.Transcript),
			Outcome:         fmt.Sprintf("stages=%d", tr.StageCount),
			Verified:        tr.VerifyErr == nil,
			ProtocolVersion: model.ProtocolVersionV3,
		}
		if tr.VerifyErr != nil {
			item.Error = tr.VerifyErr.Error()
			rep.AllVerified = false
		} else if includeRawJSON {
			if raw, mErr := json.Marshal(tr.Transcript); mErr == nil {
				item.ExportJSON = string(raw)
			}
		}
		rep.Items = append(rep.Items, item)
		rep.TotalChecked++
	}

	if epoch != nil {
		rep.EpochHeight = epoch.Height
		rep.EpochHead = epoch.HeadHash
		rep.StateRoot = epoch.StateRoot
		rep.EpochChainVerified = epoch.VerifyErr == nil
		item := model.ProofVerificationItem{
			Kind:            "epoch_chain",
			Name:            epoch.ClusterID,
			ID:              epoch.ClusterID,
			Head:            epoch.HeadHash,
			Outcome:         fmt.Sprintf("%s height=%d", epoch.Mode, epoch.Height),
			Verified:        epoch.VerifyErr == nil,
			ProtocolVersion: model.ProtocolVersionV3,
			EpochHeight:     epoch.Height,
			Anchored:        epoch.CheckpointCount > 0,
		}
		if epoch.VerifyErr != nil {
			item.Error = epoch.VerifyErr.Error()
			rep.AllVerified = false
		} else if includeRawJSON && len(epoch.StatusJSON) > 0 {
			item.ExportJSON = string(epoch.StatusJSON)
		}
		rep.Items = append(rep.Items, item)
		rep.TotalChecked++
	}
}

// AssembleV3ProofReport runs the complete pure detached enrichment flow on rep.
func AssembleV3ProofReport(rep *model.SwarmProofReport, in V3ProofReportEnrichment) {
	if rep == nil || in.Snapshot == nil {
		return
	}
	ApplyV3ReportStoreStats(rep, in.Snapshot, in.StoreStats)
	hasStreaming, hasV3Tasks, hasV3Accords := ApplyV3ReportStreamingAndAccords(rep, in.Snapshot, in.StreamingReports, in.IncludeRawJSON)
	if IsV3ReportActive(in.Snapshot, rep, hasStreaming, hasV3Tasks, hasV3Accords, in.EpochChain != nil, len(in.ProtocolTranscripts)) {
		ApplyV3ActiveProofItems(rep, in.SwarmID, in.Snapshot, in.CausalSoD, in.ProtocolTranscripts, in.EpochChain, in.IncludeRawJSON)
	}
	PropagateChildReportVerification(rep)
}

// PropagateChildReportVerification folds any unverified child report into rep.AllVerified.
func PropagateChildReportVerification(rep *model.SwarmProofReport) {
	if rep == nil {
		return
	}
	for _, ch := range rep.Children {
		if ch != nil && !ch.AllVerified {
			rep.AllVerified = false
		}
	}
}

// V3ExportFlags mirrors V3ExportProofsRequest toggles for pure selection resolution.
type V3ExportFlags struct {
	IncludeV3Proofs         bool
	VerifyCausalSoD         bool
	VerifyEpochChain        bool
	IncludeStreamingReports bool
	IncludeProtocolV3       bool
	IncludeThresholdAccords bool
}

// V3ExportSelection specifies which Nexum v3 proof families to include in an export.
type V3ExportSelection struct {
	IncludeAll       bool
	CausalSoD        bool
	StreamingReports bool
	ThresholdAccords bool
	ProtocolV3       bool
	EpochChain       bool
}

// ResolveV3ExportSelection expands default-all export toggles into per-family booleans.
func ResolveV3ExportSelection(f V3ExportFlags) V3ExportSelection {
	includeAll := f.IncludeV3Proofs || (!f.VerifyCausalSoD && !f.VerifyEpochChain && !f.IncludeStreamingReports && !f.IncludeProtocolV3 && !f.IncludeThresholdAccords)
	return V3ExportSelection{
		IncludeAll:       includeAll,
		CausalSoD:        includeAll || f.VerifyCausalSoD,
		StreamingReports: includeAll || f.IncludeStreamingReports,
		ThresholdAccords: includeAll || f.IncludeThresholdAccords,
		ProtocolV3:       includeAll || f.IncludeProtocolV3,
		EpochChain:       includeAll || f.VerifyEpochChain,
	}
}

// StreamingExportInput holds a pre-loaded streaming work report (or error) for export assembly.
type StreamingExportInput struct {
	MissingWorkerPub bool
	Report           *nex.StreamingWorkReport
	Err              error
}

// ThresholdAccordExportInput holds a pre-exported threshold Accord bundle and cache status.
type ThresholdAccordExportInput struct {
	GateID          string
	AlreadyVerified bool
	Bundle          nex.TwoPhaseThresholdAccordBundle
}

// SealedAccordExportInput holds a pre-exported two-phase sealed Accord bundle and cache status.
type SealedAccordExportInput struct {
	GateID          string
	Phase           nex.AccordPhase
	AlreadyVerified bool
	Bundle          nex.TwoPhaseSealedAccordBundle
}

// ProtocolV3TranscriptExportInput holds a detached ProtocolV3Transcript and its verification status.
type ProtocolV3TranscriptExportInput struct {
	Transcript nex.ProtocolV3Transcript
	VerifyErr  error
}

// EpochChainExportInput holds detached authority epoch chain state and verification status.
type EpochChainExportInput struct {
	Height      uint64
	HeadHash    string
	StateRoot   string
	Commits     []nex.EpochCommit
	Checkpoints []nex.CertifiedCheckpoint
	VerifyErr   error
}

// V3ExportAssemblyInput bundles all detached pre-loaded inputs needed to assemble V3ProofExportBundle fields.
type V3ExportAssemblyInput struct {
	BaseAllVerified     bool
	Snapshot            *model.SwarmSnapshot
	StoreStats          *model.SwarmStoreStats
	Selection           V3ExportSelection
	CausalSoD           *CausalSoDProofInput
	StreamingReports    []StreamingExportInput
	ThresholdAccords    []ThresholdAccordExportInput
	SealedAccords       []SealedAccordExportInput
	ProtocolTranscripts []ProtocolV3TranscriptExportInput
	EpochChain          *EpochChainExportInput
}

// V3ExportAssemblyResult contains the pure assembled v3 proof export fields and verification rollup.
type V3ExportAssemblyResult struct {
	AllVerified              bool
	GoalStoreMode            string
	ConsensusMode            string
	ShardCount               int
	ShardedTasks             int
	CausalSoDVerified        bool
	CausalSoDBundle          *nex.CausalSoDProofBundle
	EpochChainVerified       bool
	EpochHeight              uint64
	EpochHead                string
	StateRoot                string
	TwoPhaseSealedAccords    []nex.TwoPhaseSealedAccordBundle
	TwoPhaseThresholdAccords []nex.TwoPhaseThresholdAccordBundle
	StreamingWorkReports     []nex.StreamingWorkReport
	ProtocolV3Transcripts    []nex.ProtocolV3Transcript
	EpochCommits             []nex.EpochCommit
	CertifiedCheckpoints     []nex.CertifiedCheckpoint
}

// AssembleV3ProofExport deterministically verifies and assembles all Nexum v3 proof export
// payloads from detached inputs without touching live locks, vaults, or authority logs.
func AssembleV3ProofExport(cache *VerifiedProofCache, in V3ExportAssemblyInput) V3ExportAssemblyResult {
	res := V3ExportAssemblyResult{
		AllVerified: in.BaseAllVerified,
	}
	if in.StoreStats != nil {
		snapGoalMode, snapConsMode := "", ""
		if in.Snapshot != nil {
			snapGoalMode = in.Snapshot.GoalStoreMode
			snapConsMode = in.Snapshot.ConsensusMode
		}
		res.GoalStoreMode = nonEmpty(in.StoreStats.GoalStoreMode, snapGoalMode)
		res.ConsensusMode = nonEmpty(in.StoreStats.ConsensusMode, snapConsMode)
		res.ShardCount = in.StoreStats.ShardCount
		res.ShardedTasks = in.StoreStats.ShardedTasks
		res.EpochHeight = in.StoreStats.EpochHeight
		res.EpochHead = in.StoreStats.EpochHead
		res.StateRoot = in.StoreStats.StateRoot
	} else if in.Snapshot != nil {
		res.GoalStoreMode = in.Snapshot.GoalStoreMode
		res.ConsensusMode = in.Snapshot.ConsensusMode
	}

	if in.Selection.CausalSoD && in.CausalSoD != nil {
		if in.CausalSoD.BuildErr != nil || in.CausalSoD.VerifyErr != nil {
			res.AllVerified = false
		} else {
			bundleCopy := in.CausalSoD.Bundle
			res.CausalSoDVerified = true
			res.CausalSoDBundle = &bundleCopy
		}
	}

	if in.Selection.StreamingReports {
		for _, st := range in.StreamingReports {
			if st.MissingWorkerPub || st.Err != nil || st.Report == nil {
				res.AllVerified = false
				continue
			}
			res.StreamingWorkReports = append(res.StreamingWorkReports, *st.Report)
		}
	}

	if in.Selection.ThresholdAccords {
		for _, tb := range in.ThresholdAccords {
			if !tb.AlreadyVerified && VerifyTwoPhaseThresholdAccordCached(cache, tb.Bundle) != nil {
				res.AllVerified = false
			}
			res.TwoPhaseThresholdAccords = append(res.TwoPhaseThresholdAccords, tb.Bundle)
		}
		for _, sb := range in.SealedAccords {
			if !sb.AlreadyVerified && sb.Phase != nex.AccordPhaseOpen && VerifyTwoPhaseSealedAccordCached(cache, sb.Bundle) != nil {
				res.AllVerified = false
			}
			res.TwoPhaseSealedAccords = append(res.TwoPhaseSealedAccords, sb.Bundle)
		}
	}

	if in.Selection.ProtocolV3 {
		for _, tr := range in.ProtocolTranscripts {
			if tr.VerifyErr != nil {
				res.AllVerified = false
			}
			res.ProtocolV3Transcripts = append(res.ProtocolV3Transcripts, tr.Transcript)
		}
	}

	if in.Selection.EpochChain && in.EpochChain != nil {
		res.EpochHeight = in.EpochChain.Height
		res.EpochHead = in.EpochChain.HeadHash
		res.StateRoot = in.EpochChain.StateRoot
		res.EpochCommits = slices.Clone(in.EpochChain.Commits)
		res.CertifiedCheckpoints = slices.Clone(in.EpochChain.Checkpoints)
		if in.EpochChain.VerifyErr != nil {
			res.AllVerified = false
		} else {
			res.EpochChainVerified = true
		}
	}

	return res
}
