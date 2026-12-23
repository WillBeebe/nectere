package contextelastic

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// ConsumerEdge links a working-set block (or producer task) to a consuming task
// generation, including nested child swarms, open reviews, dissents, parallel
// leases, and retry paths.
type ConsumerEdge struct {
	BlockID             string `json:"block_id"`
	TaskID              string `json:"task_id"`
	TaskGeneration      uint64 `json:"task_generation"`
	SwarmScopeID        string `json:"swarm_scope_id,omitempty"`
	Active              bool   `json:"active"`
	PendingReview       bool   `json:"pending_review,omitempty"`
	DissentActive       bool   `json:"dissent_active,omitempty"`
	ParallelLeaseActive bool   `json:"parallel_lease_active,omitempty"`
	RetryPending        bool   `json:"retry_pending,omitempty"`
	Finished            bool   `json:"finished,omitempty"`
}

func (e ConsumerEdge) key() string {
	return e.TaskID + ":" + strconv.FormatUint(e.TaskGeneration, 10)
}

func (e ConsumerEdge) keepsLive() bool {
	ok, err := TryF5EdgeKeepsLive(F5ConsumerEdgeIn{
		Active: e.Active, Finished: e.Finished, PendingReview: e.PendingReview,
		DissentActive: e.DissentActive, ParallelLeaseActive: e.ParallelLeaseActive, RetryPending: e.RetryPending,
	})
	return err == nil && ok
}

// Validate checks opaque identifiers and generation >= 1.
func (e ConsumerEdge) Validate() error {
	if err := ValidateOpaqueToken("edge.block_id", e.BlockID, true); err != nil {
		return err
	}
	if err := ValidateOpaqueToken("edge.task_id", e.TaskID, true); err != nil {
		return err
	}
	if e.TaskGeneration == 0 {
		return fmt.Errorf("%w: edge.task_generation must be >= 1", ErrInvalidRecord)
	}
	if e.SwarmScopeID != "" {
		if err := ValidateOpaqueToken("edge.swarm_scope_id", e.SwarmScopeID, true); err != nil {
			return err
		}
	}
	return nil
}

// SummaryNode tracks a derived summary or projection whose validity depends on
// specific source versions and tasks.
type SummaryNode struct {
	SummaryID         string     `json:"summary_id"`
	SourceKey         string     `json:"source_key"`
	SourceVersion     uint64     `json:"source_version"`
	DependentBlockIDs []string   `json:"dependent_block_ids,omitempty"`
	DependentTasks    []string   `json:"dependent_tasks,omitempty"`
	Valid             bool       `json:"valid"`
	InvalidReason     ReasonCode `json:"invalid_reason,omitempty"`
}

// Validate checks opaque IDs and optional invalidation reason.
func (s SummaryNode) Validate() error {
	if err := ValidateOpaqueToken("summary.summary_id", s.SummaryID, true); err != nil {
		return err
	}
	if err := ValidateOpaqueToken("summary.source_key", s.SourceKey, true); err != nil {
		return err
	}
	if s.SourceVersion == 0 {
		return fmt.Errorf("%w: summary.source_version must be >= 1", ErrInvalidRecord)
	}
	for i, id := range s.DependentBlockIDs {
		if err := ValidateOpaqueToken(fmt.Sprintf("summary.dependent_block_ids[%d]", i), id, true); err != nil {
			return err
		}
	}
	for i, t := range s.DependentTasks {
		if err := ValidateOpaqueToken(fmt.Sprintf("summary.dependent_tasks[%d]", i), t, true); err != nil {
			return err
		}
	}
	if s.InvalidReason != "" && !s.InvalidReason.Valid() {
		return fmt.Errorf("%w: invalid summary.invalid_reason %q", ErrInvalidRecord, s.InvalidReason)
	}
	return nil
}

// Clone returns a deep copy of s.
func (s SummaryNode) Clone() SummaryNode {
	out := s
	out.DependentBlockIDs = slices.Clone(s.DependentBlockIDs)
	out.DependentTasks = slices.Clone(s.DependentTasks)
	return out
}

// LivenessEntry captures incrementally maintained DAG liveness for one block.
type LivenessEntry struct {
	BlockID               string   `json:"block_id"`
	SourceKey             string   `json:"source_key"`
	SourceVersion         uint64   `json:"source_version"`
	ProducerTask          string   `json:"producer_task"`
	ProducerGen           uint64   `json:"producer_gen"`
	Pinned                bool     `json:"pinned"`
	RestoreAvailable      bool     `json:"restore_available"`
	Superseded            bool     `json:"superseded,omitempty"`
	Liveness              Liveness `json:"liveness"`
	LiveConsumerCount     int      `json:"live_consumer_count"`
	OutstandingChallenges int      `json:"outstanding_challenges"`
}

// LivenessIndex maintains bounded incremental DAG liveness over
// (source, version) -> producer -> consuming tasks/generations -> challenges,
// rescoring only affected blocks and edges on updates.
type LivenessIndex struct {
	coverageComplete bool
	gapReason        ReasonCode
	entries          map[string]*LivenessEntry
	edgesByBlock     map[string]map[string]ConsumerEdge
	blocksBySource   map[string]map[string]struct{}
	blocksByTask     map[string]map[string]struct{}
	summaries        map[string]*SummaryNode
	summariesBySrc   map[string]map[string]struct{}
	summariesByTask  map[string]map[string]struct{}
	summariesByBlock map[string]map[string]struct{}
	lastRescored     []string
}

// NewLivenessIndex creates an incremental DAG liveness index with complete coverage.
func NewLivenessIndex() *LivenessIndex {
	return &LivenessIndex{
		coverageComplete: true,
		entries:          make(map[string]*LivenessEntry),
		edgesByBlock:     make(map[string]map[string]ConsumerEdge),
		blocksBySource:   make(map[string]map[string]struct{}),
		blocksByTask:     make(map[string]map[string]struct{}),
		summaries:        make(map[string]*SummaryNode),
		summariesBySrc:   make(map[string]map[string]struct{}),
		summariesByTask:  make(map[string]map[string]struct{}),
		summariesByBlock: make(map[string]map[string]struct{}),
	}
}

// CoverageComplete reports whether inventory coverage is complete (no gaps).
func (idx *LivenessIndex) CoverageComplete() bool {
	return idx != nil && idx.coverageComplete
}

// LastRescoredBlocks returns the block IDs touched by the most recent incremental update.
func (idx *LivenessIndex) LastRescoredBlocks() []string {
	return slices.Clone(idx.lastRescored)
}

// UpsertBlock registers a block and its producer task/generation in the index.
func (idx *LivenessIndex) UpsertBlock(meta BlockMeta, sourceKey, producerTask string, producerGen uint64) error {
	if err := meta.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(sourceKey) == "" {
		sourceKey = meta.Scope.HandleID
	}
	if err := ValidateOpaqueToken("liveness.source_key", sourceKey, true); err != nil {
		return err
	}
	if err := ValidateOpaqueToken("liveness.producer_task", producerTask, true); err != nil {
		return err
	}
	if producerGen == 0 {
		return fmt.Errorf("%w: producer_gen must be >= 1", ErrInvalidRecord)
	}
	pinned := len(meta.PinReasons) > 0 || meta.Liveness == LivenessPinned
	entry := &LivenessEntry{
		BlockID:          meta.BlockID,
		SourceKey:        sourceKey,
		SourceVersion:    meta.SourceVersion,
		ProducerTask:     producerTask,
		ProducerGen:      producerGen,
		Pinned:           pinned,
		RestoreAvailable: meta.RestoreAvailable,
		Superseded:       meta.Liveness == LivenessSuperseded,
	}
	idx.entries[meta.BlockID] = entry
	addToSetMap(idx.blocksBySource, sourceKey, meta.BlockID)
	addToSetMap(idx.blocksByTask, producerTask, meta.BlockID)
	idx.rescoreBlocks([]string{meta.BlockID})
	return nil
}

// AddConsumerEdge adds or updates a consumer dependency edge and incrementally
// rescores only the target block.
func (idx *LivenessIndex) AddConsumerEdge(edge ConsumerEdge) error {
	if err := edge.Validate(); err != nil {
		return err
	}
	if _, ok := idx.entries[edge.BlockID]; !ok {
		return fmt.Errorf("%w: consumer edge references unknown block %s", ErrInvalidRecord, edge.BlockID)
	}
	if idx.edgesByBlock[edge.BlockID] == nil {
		idx.edgesByBlock[edge.BlockID] = make(map[string]ConsumerEdge)
	}
	idx.edgesByBlock[edge.BlockID][edge.key()] = edge
	addToSetMap(idx.blocksByTask, edge.TaskID, edge.BlockID)
	idx.rescoreBlocks([]string{edge.BlockID})
	return nil
}

// FinishConsumer marks one consuming task generation finished cleanly without
// assuming other parallel siblings or downstream join tasks are finished.
func (idx *LivenessIndex) FinishConsumer(taskID string, taskGen uint64) []string {
	key := taskID + ":" + strconv.FormatUint(taskGen, 10)
	affected := idx.blocksForTask(taskID)
	var updated []string
	for _, bid := range affected {
		edges := idx.edgesByBlock[bid]
		edge, ok := edges[key]
		if !ok {
			continue
		}
		edge.Active = false
		edge.Finished = true
		edge.ParallelLeaseActive = false
		edge.RetryPending = false
		edges[key] = edge
		updated = append(updated, bid)
	}
	idx.rescoreBlocks(updated)
	return updated
}

// RegisterSummary indexes a derived summary for invalidation on file/graph/dissent changes.
func (idx *LivenessIndex) RegisterSummary(node SummaryNode) error {
	if err := node.Validate(); err != nil {
		return err
	}
	copied := node.Clone()
	idx.summaries[copied.SummaryID] = &copied
	addToSetMap(idx.summariesBySrc, copied.SourceKey, copied.SummaryID)
	for _, task := range copied.DependentTasks {
		addToSetMap(idx.summariesByTask, task, copied.SummaryID)
	}
	for _, bid := range copied.DependentBlockIDs {
		addToSetMap(idx.summariesByBlock, bid, copied.SummaryID)
	}
	return nil
}

// OnFileUpdated marks older source versions superseded and invalidates dependent
// derived summaries without touching unrelated blocks.
func (idx *LivenessIndex) OnFileUpdated(sourceKey string, newVersion uint64) (supersededBlocks []string, invalidatedSummaries []string) {
	bids := sortedKeys(idx.blocksBySource[sourceKey])
	var rescored []string
	for _, bid := range bids {
		entry := idx.entries[bid]
		if entry == nil || entry.SourceVersion >= newVersion {
			continue
		}
		if !entry.Pinned {
			entry.Superseded = true
			supersededBlocks = append(supersededBlocks, bid)
		}
		rescored = append(rescored, bid)
	}
	idx.rescoreBlocks(rescored)

	for _, sid := range sortedKeys(idx.summariesBySrc[sourceKey]) {
		sum := idx.summaries[sid]
		if sum != nil && sum.SourceVersion < newVersion && sum.Valid {
			sum.Valid = false
			sum.InvalidReason = ReasonEvidenceInvalidated
			invalidatedSummaries = append(invalidatedSummaries, sid)
		}
	}
	return supersededBlocks, invalidatedSummaries
}

// OnGraphEdit invalidates summaries linked to edited tasks and rescores their blocks.
func (idx *LivenessIndex) OnGraphEdit(affectedTasks []string) (rescoredBlocks []string, invalidatedSummaries []string) {
	blockSet := make(map[string]struct{})
	sumSet := make(map[string]struct{})
	for _, t := range affectedTasks {
		for _, bid := range idx.blocksForTask(t) {
			blockSet[bid] = struct{}{}
			for _, sid := range sortedKeys(idx.summariesByBlock[bid]) {
				sumSet[sid] = struct{}{}
			}
		}
		for _, sid := range sortedKeys(idx.summariesByTask[t]) {
			sumSet[sid] = struct{}{}
		}
	}
	for _, sid := range sortedKeys(sumSet) {
		if sum := idx.summaries[sid]; sum != nil && sum.Valid {
			sum.Valid = false
			sum.InvalidReason = ReasonEvidenceInvalidated
			invalidatedSummaries = append(invalidatedSummaries, sid)
		}
	}
	rescoredBlocks = sortedKeys(blockSet)
	idx.rescoreBlocks(rescoredBlocks)
	return rescoredBlocks, invalidatedSummaries
}

// OnDissent marks dissent active for taskID:gen, reopens dormant/superseded
// linked evidence back to LivenessLive, and invalidates dependent summaries.
func (idx *LivenessIndex) OnDissent(taskID string, gen uint64) (reopenedBlocks []string, invalidatedSummaries []string) {
	return idx.reopenTaskEvidence(taskID, gen, true, false, ReasonDissentReopened)
}

// OnRework reopens dormant evidence from priorGen when taskID restarts in newGen,
// adding an active consumer edge for newGen and invalidating dependent summaries.
func (idx *LivenessIndex) OnRework(taskID string, priorGen, newGen uint64) (reopenedBlocks []string, invalidatedSummaries []string) {
	if priorGen > 0 {
		priorKey := taskID + ":" + strconv.FormatUint(priorGen, 10)
		for _, bid := range idx.blocksForTask(taskID) {
			if _, ok := idx.edgesByBlock[bid][priorKey]; ok || idx.entries[bid].ProducerTask == taskID {
				if idx.edgesByBlock[bid] == nil {
					idx.edgesByBlock[bid] = make(map[string]ConsumerEdge)
				}
				newEdge := ConsumerEdge{
					BlockID:        bid,
					TaskID:         taskID,
					TaskGeneration: newGen,
					Active:         true,
					RetryPending:   true,
				}
				idx.edgesByBlock[bid][newEdge.key()] = newEdge
			}
		}
	}
	return idx.reopenTaskEvidence(taskID, newGen, false, true, ReasonReworkDetected)
}

func (idx *LivenessIndex) reopenTaskEvidence(taskID string, gen uint64, dissent, retry bool, reason ReasonCode) (reopenedBlocks []string, invalidatedSummaries []string) {
	key := taskID + ":" + strconv.FormatUint(gen, 10)
	affected := idx.blocksForTask(taskID)
	for _, bid := range affected {
		entry := idx.entries[bid]
		if entry == nil {
			continue
		}
		if entry.Superseded && !entry.Pinned {
			entry.Superseded = false
		}
		if idx.edgesByBlock[bid] == nil {
			idx.edgesByBlock[bid] = make(map[string]ConsumerEdge)
		}
		edge := idx.edgesByBlock[bid][key]
		edge.BlockID = bid
		edge.TaskID = taskID
		edge.TaskGeneration = gen
		edge.Active = true
		edge.Finished = false
		if dissent {
			edge.DissentActive = true
		}
		if retry {
			edge.RetryPending = true
		}
		idx.edgesByBlock[bid][key] = edge
		reopenedBlocks = append(reopenedBlocks, bid)
	}
	idx.rescoreBlocks(reopenedBlocks)

	sumSet := make(map[string]struct{})
	for _, sid := range sortedKeys(idx.summariesByTask[taskID]) {
		sumSet[sid] = struct{}{}
	}
	for _, bid := range reopenedBlocks {
		for _, sid := range sortedKeys(idx.summariesByBlock[bid]) {
			sumSet[sid] = struct{}{}
		}
	}
	for _, sid := range sortedKeys(sumSet) {
		if sum := idx.summaries[sid]; sum != nil && sum.Valid {
			sum.Valid = false
			sum.InvalidReason = reason
			invalidatedSummaries = append(invalidatedSummaries, sid)
		}
	}
	return reopenedBlocks, invalidatedSummaries
}

// MarkCoverageGap records an observation/sequence gap, forcing non-pinned
// blocks to LivenessUnknown so demotion is blocked until Rebuild succeeds.
func (idx *LivenessIndex) MarkCoverageGap(reason ReasonCode) {
	if !reason.Valid() {
		reason = ReasonCoverageGap
	}
	idx.coverageComplete = false
	idx.gapReason = reason
	all := make([]string, 0, len(idx.entries))
	for bid := range idx.entries {
		all = append(all, bid)
	}
	sort.Strings(all)
	idx.rescoreBlocks(all)
}

// Rebuild restores authoritative DAG coverage and recomputes liveness cleanly.
func (idx *LivenessIndex) Rebuild(
	entries []LivenessEntry,
	edges []ConsumerEdge,
	summaries []SummaryNode,
) error {
	rebuilt := NewLivenessIndex()
	for _, e := range entries {
		if err := ValidateOpaqueToken("rebuild.block_id", e.BlockID, true); err != nil {
			return err
		}
		if err := ValidateOpaqueToken("rebuild.source_key", e.SourceKey, true); err != nil {
			return err
		}
		if err := ValidateOpaqueToken("rebuild.producer_task", e.ProducerTask, true); err != nil {
			return err
		}
		copyE := e
		rebuilt.entries[e.BlockID] = &copyE
		addToSetMap(rebuilt.blocksBySource, e.SourceKey, e.BlockID)
		addToSetMap(rebuilt.blocksByTask, e.ProducerTask, e.BlockID)
	}
	for _, edge := range edges {
		if err := rebuilt.AddConsumerEdge(edge); err != nil {
			return err
		}
	}
	for _, sum := range summaries {
		if err := rebuilt.RegisterSummary(sum); err != nil {
			return err
		}
	}
	all := make([]string, 0, len(rebuilt.entries))
	for bid := range rebuilt.entries {
		all = append(all, bid)
	}
	sort.Strings(all)
	rebuilt.rescoreBlocks(all)
	*idx = *rebuilt
	return nil
}

// Entry returns a defensive copy of the liveness entry for blockID.
func (idx *LivenessIndex) Entry(blockID string) (LivenessEntry, bool) {
	e, ok := idx.entries[blockID]
	if !ok || e == nil {
		return LivenessEntry{}, false
	}
	return *e, true
}

// SummaryStatus returns a defensive copy of summaryID.
func (idx *LivenessIndex) SummaryStatus(summaryID string) (SummaryNode, bool) {
	s, ok := idx.summaries[summaryID]
	if !ok || s == nil {
		return SummaryNode{}, false
	}
	return s.Clone(), true
}

// CanDemote reports whether blockID has complete coverage, dormant liveness,
// zero outstanding consumers/challenges, and an authorized restore route.
func (idx *LivenessIndex) CanDemote(blockID string) bool {
	if idx == nil {
		return false
	}
	e, ok := idx.entries[blockID]
	if !ok || e == nil {
		return false
	}
	res, err := TryF5CanDemoteBlock(idx.coverageComplete, true, e.Pinned, e.RestoreAvailable, fariUtf8(string(e.Liveness), 32))
	return err == nil && res
}

func (idx *LivenessIndex) rescoreBlocks(blockIDs []string) {
	seen := make(map[string]struct{}, len(blockIDs))
	rescored := make([]string, 0, len(blockIDs))
	for _, bid := range blockIDs {
		if _, dup := seen[bid]; dup {
			continue
		}
		seen[bid] = struct{}{}
		entry := idx.entries[bid]
		if entry == nil {
			continue
		}
		rescored = append(rescored, bid)
		edgeMap := idx.edgesByBlock[bid]
		in := make([]F5ConsumerEdgeIn, 0, len(edgeMap))
		for _, edge := range edgeMap {
			in = append(in, F5ConsumerEdgeIn{
				Active: edge.Active, Finished: edge.Finished, PendingReview: edge.PendingReview,
				DissentActive: edge.DissentActive, ParallelLeaseActive: edge.ParallelLeaseActive, RetryPending: edge.RetryPending,
			})
		}
		var out F5BlockLivenessOut
		for off := 0; off < len(in) || off == 0; off += 1024 {
			c, _ := TryF5ClassifyBlockLiveness(entry.Pinned, idx.coverageComplete, entry.Superseded, in[off:min(len(in), off+1024)])
			out.LiveConsumers += c.LiveConsumers
			out.OutstandingChallenges += c.OutstandingChallenges
			out.Liveness = c.Liveness
		}
		if len(in) > 1024 {
			var synth []F5ConsumerEdgeIn
			if out.LiveConsumers > 0 {
				synth = append(synth, F5ConsumerEdgeIn{Active: true})
			}
			if out.OutstandingChallenges > 0 {
				synth = append(synth, F5ConsumerEdgeIn{PendingReview: true})
			}
			final, _ := TryF5ClassifyBlockLiveness(entry.Pinned, idx.coverageComplete, entry.Superseded, synth)
			out.Liveness = final.Liveness
		}
		entry.LiveConsumerCount = int(out.LiveConsumers)
		entry.OutstandingChallenges = int(out.OutstandingChallenges)
		entry.Liveness = Liveness(out.Liveness)
	}
	sort.Strings(rescored)
	idx.lastRescored = rescored
}

func (idx *LivenessIndex) blocksForTask(taskID string) []string {
	return sortedKeys(idx.blocksByTask[taskID])
}

func addToSetMap(m map[string]map[string]struct{}, k, val string) {
	if m[k] == nil {
		m[k] = make(map[string]struct{})
	}
	m[k][val] = struct{}{}
}

func sortedKeys(set map[string]struct{}) []string {
	if len(set) == 0 {
		return nil
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// ensure maps import isn't flagged if unused; keep Clone helper clean.
var _ = maps.Clone[map[string]string]
