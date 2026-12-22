package server

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

const (
	contextIndexCacheTTL           = 2 * time.Second
	contextIndexBuildTimeout       = 750 * time.Millisecond
	contextIndexWorktreeTimeout    = 250 * time.Millisecond
	contextIndexPeerTimeout        = 150 * time.Millisecond
	contextIndexWorkspaceTimeout   = 200 * time.Millisecond
	contextDraftCacheMax           = 64
	contextDraftCacheTTL           = 15 * time.Minute
	contextIndexHydrateTopSwarms   = 4
	contextIndexBlackboardLimit    = 50
	contextPackageMaxSwarms        = 32
	contextArtifactResolveMaxBytes = 64 * 1024
)

var validContextSidecarHostRE = regexp.MustCompile(`^[a-z0-9._-]+$`)

// --- Shared Context Index Types ---

type ContextArtifactItem struct {
	Slot      string `json:"slot,omitempty"`
	Digest    string `json:"digest,omitempty"`
	SHA256    string `json:"sha256,omitempty"`
	MediaType string `json:"media_type,omitempty"`
	Path      string `json:"path,omitempty"`
	SizeBytes int64  `json:"size_bytes,omitempty"`
}

type ContextTaskReviewItem struct {
	Witness string `json:"witness,omitempty"`
	Dissent bool   `json:"dissent"`
}

type ContextTaskItem struct {
	Name               string                         `json:"name"`
	Purpose            string                         `json:"purpose"`
	AcceptanceCriteria string                         `json:"acceptance_criteria"`
	Scope              string                         `json:"scope"`
	Status             string                         `json:"status"`
	DissentPolicy      string                         `json:"dissent_policy,omitempty"`
	Outcome            string                         `json:"outcome,omitempty"`
	ReportHash         string                         `json:"report_hash,omitempty"`
	ReportOutcome      string                         `json:"report_outcome,omitempty"`
	ReportSummary      string                         `json:"report_summary,omitempty"`
	Assignee           string                         `json:"assignee,omitempty"`
	HoldReason         string                         `json:"hold_reason,omitempty"`
	CostTier           string                         `json:"cost_tier,omitempty"`
	PhaseEnteredAt     *time.Time                     `json:"phase_entered_at,omitempty"`
	ClaimedAt          *time.Time                     `json:"claimed_at,omitempty"`
	ReportedAt         *time.Time                     `json:"reported_at,omitempty"`
	Artifacts          map[string]ContextArtifactItem `json:"artifacts,omitempty"`
	Reviews            []ContextTaskReviewItem        `json:"reviews,omitempty"`
	UpdatedAt          time.Time                      `json:"updated_at,omitempty"`
}

type ContextAccordItem struct {
	GateID    string    `json:"gate_id"`
	AccordID  string    `json:"accord_id"`
	Purpose   string    `json:"purpose"`
	Domain    string    `json:"domain,omitempty"`
	Phase     string    `json:"phase"`
	Voters    []string  `json:"voters,omitempty"`
	UpdatedAt time.Time `json:"updated_at,omitempty"`
}

type ContextMemberItem struct {
	Name        string    `json:"name"`
	Role        string    `json:"role"`
	Agent       string    `json:"agent,omitempty"`
	ModelLabel  string    `json:"model_label,omitempty"`
	ModelEnum   string    `json:"model_enum,omitempty"`
	State       string    `json:"state"`
	HostKind    string    `json:"host_kind,omitempty"`
	ComlinkPeer string    `json:"comlink_peer,omitempty"`
	UpdatedAt   time.Time `json:"updated_at,omitempty"`
}

type ContextSwarmItem struct {
	swarmListSummary
	Constraints      string                       `json:"constraints,omitempty"`
	TaskOrder        []string                     `json:"task_order,omitempty"`
	AccordOrder      []string                     `json:"accord_order,omitempty"`
	Members          map[string]ContextMemberItem `json:"members,omitempty"`
	Tasks            map[string]ContextTaskItem   `json:"tasks,omitempty"`
	Accords          map[string]ContextAccordItem `json:"accords,omitempty"`
	Blackboard       []swarm.BlackboardEntry      `json:"blackboard,omitempty"`
	SeededBlackboard []swarm.BlackboardEntry      `json:"seeded_blackboard,omitempty"`
}

type ContextPipelineItem struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Source      string `json:"source"`
	ParseError  string `json:"parse_error,omitempty"`
}

type ContextRunItem struct {
	FinishedAt          *time.Time `json:"finished_at,omitempty"`
	RunID               string     `json:"run_id"`
	PipelineName        string     `json:"pipeline_name"`
	PipelineDescription string     `json:"pipeline_description,omitempty"`
	Status              string     `json:"status"`
	Error               string     `json:"error,omitempty"`
	NexumGoalID         string     `json:"nexum_goal_id,omitempty"`
	CreatedAt           time.Time  `json:"created_at"`
	UpdatedAt           time.Time  `json:"updated_at"`
}

type ContextIndexResponse struct {
	FederationConfigured *bool                          `json:"federation_configured,omitempty"`
	GeneratedAt          string                         `json:"generated_at"`
	HostLabel            string                         `json:"host_label,omitempty"`
	Swarms               []ContextSwarmItem             `json:"swarms"`
	Pipelines            []ContextPipelineItem          `json:"pipelines"`
	Runs                 []ContextRunItem               `json:"runs"`
	Workspaces           []*swarm.WorkspaceStatusReport `json:"workspaces"`
	Worktrees            []worktree.WorktreeEntry       `json:"worktrees"`
	Agents               []swarm.AgentDescriptor        `json:"agents"`
	Peers                []swarm.FederationPeerInfo     `json:"peers,omitempty"`
	ActiveSwarms         int                            `json:"active_swarms"`
	ActiveRuns           int                            `json:"active_runs"`
}

// --- Plan Draft & Context Package Types ---

type ContextPlanDraft struct {
	ID                string               `json:"id"`
	URI               string               `json:"uri"`
	Variant           string               `json:"variant"`
	Title             string               `json:"title"`
	Goal              string               `json:"goal"`
	Constraints       string               `json:"constraints,omitempty"`
	Tasks             []cogitamus.PlanTask `json:"tasks"`
	CreatedAt         time.Time            `json:"created_at"`
	GenerationMs      float64              `json:"generation_ms"`
	TaskCount         int                  `json:"task_count"`
	ParallelTracks    int                  `json:"parallel_tracks"`
	VerificationTasks int                  `json:"verification_tasks"`
}

type ContextPackageSummary struct {
	URI             string    `json:"uri"`
	SwarmID         string    `json:"swarm_id"`
	SwarmTitle      string    `json:"swarm_title"`
	Tier            string    `json:"tier"`
	Label           string    `json:"label"`
	Description     string    `json:"description"`
	Status          string    `json:"status"`
	UpdatedAt       time.Time `json:"updated_at"`
	BoardSeq        uint64    `json:"board_seq"`
	TokenBudget     int       `json:"token_budget"`
	EstimatedTokens int       `json:"estimated_tokens"`
	HasIssues       bool      `json:"has_issues"`
}

type ContextPackageDetail struct {
	ContextPackageSummary
	Content        string `json:"content"`
	LiveSeq        uint64 `json:"live_seq"`
	RequestedSeq   uint64 `json:"requested_seq,omitempty"`
	Truncated      bool   `json:"truncated"`
	SnapshotPinned bool   `json:"snapshot_pinned,omitempty"`
}

var contextTierSpecs = []struct {
	name        string
	tokenBudget int
	description string
}{
	{name: "brief", tokenBudget: 1000, description: "Compact overview & active blockers"},
	{name: "glance", tokenBudget: 250, description: "Ultra-brief status & health pulse"},
	{name: "handoff", tokenBudget: 4000, description: "Full handoff brief & blackboard state"},
	{name: "deep", tokenBudget: 16000, description: "Deep task outputs, accords & transcripts"},
}

// --- Context Index Cache ---

type contextIndexVersions struct {
	ctxGen      uint64
	bbVer       uint64
	pipelineGen uint64
}

type contextIndexCacheEntry struct {
	resp     ContextIndexResponse
	raw      []byte
	etag     string
	gzipOnce sync.Once
	gzipped  []byte
	builtAt  time.Time
	vers     contextIndexVersions
}

func (e *contextIndexCacheEntry) gzipBytes() []byte {
	e.gzipOnce.Do(func() { e.gzipped = gzipJSONBytes(e.raw) })
	return e.gzipped
}

type contextIndexCacheState struct {
	entry         *contextIndexCacheEntry
	listWorktrees func(context.Context, *worktree.Manager) ([]worktree.WorktreeEntry, error) // test seam
	mu            sync.Mutex
	buildCount    atomic.Int64
}

func (s *Server) listContextWorktrees(ctx context.Context, wm *worktree.Manager) ([]worktree.WorktreeEntry, error) {
	s.contextIndexCache.mu.Lock()
	hook := s.contextIndexCache.listWorktrees
	s.contextIndexCache.mu.Unlock()
	if hook != nil {
		return hook(ctx, wm)
	}
	return wm.ListWorktrees(ctx)
}

func (s *Server) currentContextIndexVersions() contextIndexVersions {
	var v contextIndexVersions
	if s == nil {
		return v
	}
	v.ctxGen = s.contextIndexGen.Load()
	v.bbVer = s.bbVersion.Load()
	s.pipelinesMu.RLock()
	v.pipelineGen = s.pipelinesGen
	s.pipelinesMu.RUnlock()
	return v
}

func (s *Server) invalidateContextIndexCache() {
	if s == nil {
		return
	}
	s.contextIndexGen.Add(1)
	s.contextIndexCache.mu.Lock()
	s.contextIndexCache.entry = nil
	s.contextIndexCache.mu.Unlock()
}

// --- Bounded 64-entry 15m LRU+TTL Draft Cache ---

type contextPlanDraftNode struct {
	draft ContextPlanDraft
	elem  *list.Element
}

type contextPlanQueryEntry struct {
	key       string
	draftIDs  []string
	createdAt time.Time
	elem      *list.Element
}

type contextPlanDraftCache struct {
	mu      sync.Mutex
	byID    map[string]*contextPlanDraftNode
	order   *list.List // front = MRU, back = LRU
	byQuery map[string]*contextPlanQueryEntry
	qOrder  *list.List
	maxSize int
	ttl     time.Duration
	nowFn   func() time.Time
}

func newContextPlanDraftCache() *contextPlanDraftCache {
	return &contextPlanDraftCache{
		byID:    make(map[string]*contextPlanDraftNode),
		order:   list.New(),
		byQuery: make(map[string]*contextPlanQueryEntry),
		qOrder:  list.New(),
		maxSize: contextDraftCacheMax,
		ttl:     contextDraftCacheTTL,
		nowFn:   func() time.Time { return time.Now().UTC() },
	}
}

func (c *contextPlanDraftCache) now() time.Time {
	if c != nil && c.nowFn != nil {
		return c.nowFn()
	}
	return time.Now().UTC()
}

func (c *contextPlanDraftCache) clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	clear(c.byID)
	c.order.Init()
	clear(c.byQuery)
	c.qOrder.Init()
	c.mu.Unlock()
}

func (c *contextPlanDraftCache) evictExpiredLocked(now time.Time) {
	for el := c.order.Back(); el != nil; {
		prev := el.Prev()
		id := el.Value.(string)
		node := c.byID[id]
		if node == nil || (!node.draft.CreatedAt.IsZero() && now.Sub(node.draft.CreatedAt) > c.ttl) {
			c.order.Remove(el)
			delete(c.byID, id)
		}
		el = prev
	}
	for el := c.qOrder.Back(); el != nil; {
		prev := el.Prev()
		qk := el.Value.(string)
		qe := c.byQuery[qk]
		if qe == nil || now.Sub(qe.createdAt) > c.ttl {
			c.qOrder.Remove(el)
			delete(c.byQuery, qk)
		}
		el = prev
	}
}

func (c *contextPlanDraftCache) putDraftLocked(draft ContextPlanDraft, now time.Time) {
	if strings.TrimSpace(draft.ID) == "" {
		return
	}
	if draft.CreatedAt.IsZero() {
		draft.CreatedAt = now
	}
	if node, exists := c.byID[draft.ID]; exists {
		node.draft = draft
		c.order.MoveToFront(node.elem)
		return
	}
	for len(c.byID) >= c.maxSize && c.order.Len() > 0 {
		back := c.order.Back()
		c.order.Remove(back)
		delete(c.byID, back.Value.(string))
	}
	el := c.order.PushFront(draft.ID)
	c.byID[draft.ID] = &contextPlanDraftNode{draft: draft, elem: el}
}

func (c *contextPlanDraftCache) putBatch(goal, constraints string, drafts []ContextPlanDraft) {
	if c == nil || len(drafts) == 0 {
		return
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.evictExpiredLocked(now)
	ids := make([]string, 0, len(drafts))
	for _, d := range drafts {
		c.putDraftLocked(d, now)
		if d.ID != "" {
			ids = append(ids, d.ID)
		}
	}
	if qk := draftQueryCacheKey(goal, constraints); qk != "" && len(ids) > 0 {
		if qe, exists := c.byQuery[qk]; exists {
			qe.draftIDs = ids
			qe.createdAt = now
			c.qOrder.MoveToFront(qe.elem)
			return
		}
		for len(c.byQuery) >= c.maxSize && c.qOrder.Len() > 0 {
			back := c.qOrder.Back()
			c.qOrder.Remove(back)
			delete(c.byQuery, back.Value.(string))
		}
		el := c.qOrder.PushFront(qk)
		c.byQuery[qk] = &contextPlanQueryEntry{
			key:       qk,
			draftIDs:  ids,
			createdAt: now,
			elem:      el,
		}
	}
}

func (c *contextPlanDraftCache) get(id string) (ContextPlanDraft, bool) {
	if c == nil || strings.TrimSpace(id) == "" {
		return ContextPlanDraft{}, false
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	node, ok := c.byID[id]
	if !ok || node == nil {
		return ContextPlanDraft{}, false
	}
	if !node.draft.CreatedAt.IsZero() && now.Sub(node.draft.CreatedAt) > c.ttl {
		c.order.Remove(node.elem)
		delete(c.byID, id)
		return ContextPlanDraft{}, false
	}
	c.order.MoveToFront(node.elem)
	return cloneContextPlanDraft(node.draft), true
}

func (c *contextPlanDraftCache) getQuery(goal, constraints string) ([]ContextPlanDraft, bool) {
	if c == nil {
		return nil, false
	}
	qk := draftQueryCacheKey(goal, constraints)
	if qk == "" {
		return nil, false
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	qe, ok := c.byQuery[qk]
	if !ok || qe == nil {
		return nil, false
	}
	if now.Sub(qe.createdAt) > c.ttl {
		c.qOrder.Remove(qe.elem)
		delete(c.byQuery, qk)
		return nil, false
	}
	out := make([]ContextPlanDraft, 0, len(qe.draftIDs))
	for _, id := range qe.draftIDs {
		node, exists := c.byID[id]
		if !exists || node == nil || (!node.draft.CreatedAt.IsZero() && now.Sub(node.draft.CreatedAt) > c.ttl) {
			c.qOrder.Remove(qe.elem)
			delete(c.byQuery, qk)
			return nil, false
		}
		c.order.MoveToFront(node.elem)
		out = append(out, cloneContextPlanDraft(node.draft))
	}
	c.qOrder.MoveToFront(qe.elem)
	return out, len(out) > 0
}

func (c *contextPlanDraftCache) listFresh() []ContextPlanDraft {
	if c == nil {
		return []ContextPlanDraft{}
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.evictExpiredLocked(now)
	out := make([]ContextPlanDraft, 0, c.order.Len())
	for el := c.order.Front(); el != nil; el = el.Next() {
		id := el.Value.(string)
		if node := c.byID[id]; node != nil {
			out = append(out, cloneContextPlanDraft(node.draft))
		}
	}
	return out
}

func cloneContextPlanDraft(d ContextPlanDraft) ContextPlanDraft {
	if len(d.Tasks) > 0 {
		tasks := make([]cogitamus.PlanTask, len(d.Tasks))
		for i, t := range d.Tasks {
			t.DependsOn = slices.Clone(t.DependsOn)
			tasks[i] = t
		}
		d.Tasks = tasks
	}
	return d
}

func draftQueryCacheKey(goal, constraints string) string {
	g := strings.TrimSpace(goal)
	if g == "" {
		return ""
	}
	return g + "\x00" + strings.TrimSpace(constraints)
}

func (s *Server) draftCache() *contextPlanDraftCache {
	if s.contextDraftCache != nil {
		return s.contextDraftCache
	}
	return nil
}

// --- Read-Only Index Endpoint: GET /api/context/index ---

func (s *Server) handleContextIndex(w http.ResponseWriter, r *http.Request) {
	if !s.isOperatorRequest(r) {
		buildCtx, cancel := context.WithTimeout(r.Context(), contextIndexBuildTimeout)
		defer cancel()
		resp, _ := s.buildContextIndex(buildCtx, false)
		if r.Context().Err() != nil {
			return
		}
		writeJSONCompressed(w, r, http.StatusOK, resp, true)
		return
	}

	now := time.Now()
	vers := s.currentContextIndexVersions()

	s.contextIndexCache.mu.Lock()
	entry := s.contextIndexCache.entry
	if entry != nil && now.Sub(entry.builtAt) < contextIndexCacheTTL && entry.vers == vers {
		s.contextIndexCache.mu.Unlock()
		serveCachedContextIndex(w, r, entry)
		return
	}
	s.contextIndexCache.mu.Unlock()

	if r.Context().Err() != nil {
		return
	}

	// Build under a detached context with its own bounded timeout so a cancelled
	// caller request never aborts subsystem fetches and poisons the shared cache.
	buildCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), contextIndexBuildTimeout)
	defer cancel()

	resp, complete := s.buildContextIndex(buildCtx, true)
	raw, err := json.Marshal(resp)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "failed to encode context index")
		return
	}
	newEntry := &contextIndexCacheEntry{
		resp:    resp,
		raw:     raw,
		etag:    computeETag(raw),
		builtAt: time.Now(),
		vers:    vers,
	}

	// Visibility invariant: only commit a complete build matching the captured
	// version tuple so degraded or truncated builds never poison the cache.
	if complete {
		s.contextIndexCache.mu.Lock()
		if s.currentContextIndexVersions() == vers {
			s.contextIndexCache.entry = newEntry
		}
		s.contextIndexCache.mu.Unlock()
	}

	if r.Context().Err() != nil {
		return
	}
	serveCachedContextIndex(w, r, newEntry)
}

func serveCachedContextIndex(w http.ResponseWriter, r *http.Request, entry *contextIndexCacheEntry) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "private, max-age=0, must-revalidate")
	w.Header().Set("ETag", entry.etag)
	w.Header().Set("Vary", "Accept-Encoding")
	if matchesETag(r, entry.etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	writeEncodedJSONBytes(w, r, http.StatusOK, entry.raw, entry.gzipBytes)
}

func (s *Server) buildContextIndex(ctx context.Context, operator bool) (ContextIndexResponse, bool) {
	s.contextIndexCache.buildCount.Add(1)
	complete := true
	resp := ContextIndexResponse{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		HostLabel:   s.localHostLabel(),
		Swarms:      []ContextSwarmItem{},
		Pipelines:   []ContextPipelineItem{},
		Runs:        []ContextRunItem{},
		Workspaces:  []*swarm.WorkspaceStatusReport{},
		Worktrees:   []worktree.WorktreeEntry{},
		Agents:      []swarm.AgentDescriptor{},
	}

	if s.cfg.ComlinkStatus != nil {
		st := s.cfg.ComlinkStatus()
		configured := st.Configured
		resp.FederationConfigured = &configured
	}

	if s.cfg.Swarms != nil {
		m := s.cfg.Swarms
		var summaries []swarmListSummary
		if operator {
			if sh := s.getSharedHistory(); sh != nil {
				summaries = s.buildLocalSwarmList(m, true)
				localIDs := make(map[string]struct{}, len(summaries))
				for _, it := range summaries {
					localIDs[it.SwarmID] = struct{}{}
				}
				if remoteRuns := sh.ListSummaries(); len(remoteRuns) > 0 {
					for _, run := range remoteRuns {
						if _, exists := localIDs[run.SwarmID]; exists {
							continue
						}
						localIDs[run.SwarmID] = struct{}{}
						summaries = append(summaries, remoteRunToListSummary(run))
					}
					sortSwarmListSummaries(summaries)
				}
			} else {
				summaries = s.buildLocalSwarmList(m, false)
			}
		} else {
			summaries = s.buildLocalSwarmList(m, false)
		}

		// Pick top N active local swarms by UpdatedAt descending for detail hydration.
		activeTop := make([]int, 0, len(summaries))
		for i, sum := range summaries {
			if sum.Status == swarm.SwarmStatusActive && !sum.Archived {
				resp.ActiveSwarms++
				if !sum.IsRemote {
					activeTop = append(activeTop, i)
				}
			}
		}
		sort.SliceStable(activeTop, func(a, b int) bool {
			sa, sb := summaries[activeTop[a]], summaries[activeTop[b]]
			if !sa.UpdatedAt.Equal(sb.UpdatedAt) {
				return sa.UpdatedAt.After(sb.UpdatedAt)
			}
			return sa.SwarmID < sb.SwarmID
		})
		hydrateSet := make(map[string]bool, contextIndexHydrateTopSwarms)
		for i := 0; i < len(activeTop) && i < contextIndexHydrateTopSwarms; i++ {
			hydrateSet[summaries[activeTop[i]].SwarmID] = true
		}

		swarmsOut := make([]ContextSwarmItem, 0, len(summaries))
		for _, sum := range summaries {
			item := ContextSwarmItem{swarmListSummary: sum}
			if hydrateSet[sum.SwarmID] {
				if snap, ok := m.GetSwarmReadOnly(sum.SwarmID); ok && snap != nil {
					hydrateContextSwarmItem(&item, m, snap)
				}
			}
			swarmsOut = append(swarmsOut, item)
		}
		resp.Swarms = swarmsOut

		wsCtx, wsCancel := context.WithTimeout(ctx, contextIndexWorkspaceTimeout)
		wsList, wsErr := m.ListActiveWorkspaces(wsCtx)
		wsCancel()
		if wsErr != nil {
			complete = false
		} else if wsList != nil {
			resp.Workspaces = wsList
		}

		if operator && (resp.FederationConfigured == nil || *resp.FederationConfigured) {
			peerCtx, cancel := context.WithTimeout(ctx, contextIndexPeerTimeout)
			peerSnap, peerErr := m.ListFederationPeers(peerCtx, swarm.FederationPeerQuery{IncludeOffline: true})
			cancel()
			if peerErr != nil {
				complete = false
			} else if peerSnap.Configured && len(peerSnap.Peers) > 0 {
				resp.Peers = peerSnap.Peers
			}
		}
	}

	if pipes := s.listPipelineSummariesReadOnly(); len(pipes) > 0 {
		out := make([]ContextPipelineItem, 0, len(pipes))
		for _, p := range pipes {
			out = append(out, ContextPipelineItem{
				ID:          p.ID,
				Name:        p.Name,
				Description: p.Description,
				Source:      p.Source,
				ParseError:  p.ParseError,
			})
		}
		resp.Pipelines = out
	}

	if s.cfg.Manager != nil {
		_, activeRuns := s.cfg.Manager.CountRuns()
		resp.ActiveRuns = activeRuns
		if runs := s.cfg.Manager.ListRuns(); len(runs) > 0 {
			out := make([]ContextRunItem, 0, len(runs))
			for _, r := range runs {
				if r == nil {
					continue
				}
				out = append(out, ContextRunItem{
					RunID:               r.RunID,
					PipelineName:        r.PipelineName,
					PipelineDescription: r.PipelineDescription,
					Status:              r.Status,
					Error:               r.Error,
					NexumGoalID:         r.NexumGoalID,
					CreatedAt:           r.CreatedAt,
					UpdatedAt:           r.UpdatedAt,
					FinishedAt:          r.FinishedAt,
				})
			}
			resp.Runs = out
		}
	}

	if wm, err := s.resolveWorktreeManager(); err == nil && wm != nil {
		wtCtx, wtCancel := context.WithTimeout(ctx, contextIndexWorktreeTimeout)
		wts, wErr := s.listContextWorktrees(wtCtx, wm)
		wtCancel()
		if wErr != nil {
			complete = false
		} else if wts != nil {
			resp.Worktrees = wts
		}
	}

	if ags := s.listAgentDescriptorsReadOnly(); len(ags) > 0 {
		resp.Agents = ags
	}

	if ctx.Err() != nil {
		complete = false
	}
	return resp, complete
}

func hydrateContextSwarmItem(dst *ContextSwarmItem, m *swarm.Manager, snap *swarm.SwarmSnapshot) {
	dst.Constraints = snap.Constraints
	dst.TaskOrder = slices.Clone(snap.TaskOrder)
	dst.AccordOrder = slices.Clone(snap.AccordOrder)
	if len(snap.SeededBlackboard) > 0 {
		dst.SeededBlackboard = slices.Clone(snap.SeededBlackboard)
	}
	if len(snap.Members) > 0 {
		members := make(map[string]ContextMemberItem, len(snap.Members))
		for k, mem := range snap.Members {
			if mem == nil {
				continue
			}
			updated := mem.LastActiveAt
			if updated.IsZero() {
				updated = mem.CreatedAt
			}
			members[k] = ContextMemberItem{
				Name:        mem.Name,
				Role:        mem.Role,
				Agent:       mem.Agent,
				ModelLabel:  mem.ModelLabel,
				ModelEnum:   mem.ModelEnum,
				State:       mem.State,
				HostKind:    mem.HostKind,
				ComlinkPeer: mem.ComlinkPeer,
				UpdatedAt:   updated,
			}
		}
		dst.Members = members
	}
	if len(snap.Tasks) > 0 {
		tasks := make(map[string]ContextTaskItem, len(snap.Tasks))
		for k, t := range snap.Tasks {
			if t == nil {
				continue
			}
			ct := ContextTaskItem{
				Name:               t.Name,
				Purpose:            t.Purpose,
				AcceptanceCriteria: t.AcceptanceCriteria,
				Scope:              t.Scope,
				Status:             t.Status,
				DissentPolicy:      t.DissentPolicy,
				Outcome:            string(t.Outcome),
				ReportHash:         t.ReportHash,
				ReportOutcome:      string(t.ReportOutcome),
				ReportSummary:      t.ReportSummary,
				Assignee:           t.Assignee,
				HoldReason:         t.HoldReason,
				CostTier:           t.CostTier,
				UpdatedAt:          t.UpdatedAt,
				PhaseEnteredAt:     t.PhaseEnteredAt,
				ClaimedAt:          t.ClaimedAt,
				ReportedAt:         t.ReportedAt,
			}
			if len(t.Artifacts) > 0 {
				arts := make(map[string]ContextArtifactItem, len(t.Artifacts))
				for slot, ref := range t.Artifacts {
					arts[slot] = ContextArtifactItem{
						Slot:      slot,
						Digest:    ref.Digest,
						SHA256:    ref.Digest,
						MediaType: ref.MediaType,
						SizeBytes: int64(ref.Size),
					}
				}
				ct.Artifacts = arts
			}
			if len(t.Reviews) > 0 {
				reviews := make([]ContextTaskReviewItem, 0, len(t.Reviews))
				for _, rev := range t.Reviews {
					reviews = append(reviews, ContextTaskReviewItem{
						Witness: rev.Witness,
						Dissent: rev.Dissent,
					})
				}
				ct.Reviews = reviews
			}
			tasks[k] = ct
		}
		dst.Tasks = tasks
	}
	if len(snap.Accords) > 0 {
		accords := make(map[string]ContextAccordItem, len(snap.Accords))
		for k, ac := range snap.Accords {
			if ac == nil {
				continue
			}
			accords[k] = ContextAccordItem{
				GateID:    ac.GateID,
				AccordID:  ac.AccordID,
				Purpose:   ac.Purpose,
				Domain:    ac.Domain,
				Phase:     string(ac.Phase),
				Voters:    slices.Clone(ac.Voters),
				UpdatedAt: ac.UpdatedAt,
			}
		}
		dst.Accords = accords
	}
	if m != nil {
		if entries, err := m.QueryBlackboard(swarm.QueryBlackboardRequest{
			SwarmID: snap.SwarmID,
		}); err == nil && len(entries) > 0 {
			if len(entries) > contextIndexBlackboardLimit {
				entries = entries[len(entries)-contextIndexBlackboardLimit:]
			}
			dst.Blackboard = entries
		}
	}
}

func (s *Server) listAgentDescriptorsReadOnly() []swarm.AgentDescriptor {
	if s == nil {
		return []swarm.AgentDescriptor{}
	}
	if list := s.registryAgents(); len(list) > 0 {
		return list
	}
	var agentsDir string
	if strings.TrimSpace(s.cfg.PluginRoot) != "" {
		agentsDir = filepath.Join(s.cfg.PluginRoot, "agents")
	}
	var modTime time.Time
	var hasMod bool
	if agentsDir != "" {
		if fi, err := os.Stat(agentsDir); err == nil && fi.IsDir() {
			modTime, hasMod = fi.ModTime(), true
		}
	}
	s.agentsMu.RLock()
	hit := s.agentsCacheLoaded && s.agentsCacheDir == agentsDir && s.agentsCacheHasMod == hasMod && (!hasMod || s.agentsCacheMod.Equal(modTime))
	cached := s.agentsCache
	s.agentsMu.RUnlock()
	if hit {
		return nonNilSlice(cached)
	}
	var agents []swarm.AgentDescriptor
	if agentsDir != "" {
		if reg, err := swarm.LoadAgentRegistry(agentsDir); err == nil {
			agents = reg.List()
		}
	}
	if len(agents) == 0 {
		agents = s.registryAgents()
	}
	agents = nonNilSlice(agents)
	s.agentsMu.Lock()
	s.agentsCacheDir, s.agentsCacheMod, s.agentsCacheHasMod, s.agentsCacheLoaded, s.agentsCache = agentsDir, modTime, hasMod, true, agents
	s.agentsMu.Unlock()
	return agents
}

// --- Read-Only Plan Draft Endpoints: GET /api/context/plan-draft[/{id}] ---

func (s *Server) handleContextPlanDrafts(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	goal := strings.TrimSpace(q.Get("q"))
	constraints := strings.TrimSpace(q.Get("constraints"))
	preview := queryBool(q, "preview")
	cache := s.draftCache()

	if goal == "" {
		drafts := []ContextPlanDraft{}
		if cache != nil {
			drafts = cache.listFresh()
		}
		if preview && len(drafts) > 0 {
			s.publishPlanPreviewSSE("", "", 0, true, drafts)
		}
		writeJSONCompressed(w, r, http.StatusOK, map[string]any{
			"drafts":        nonNilSlice(drafts),
			"generation_ms": 0.0,
			"cached":        true,
		}, false)
		return
	}

	if cache != nil {
		if cachedDrafts, ok := cache.getQuery(goal, constraints); ok {
			if preview {
				s.publishPlanPreviewSSE(goal, constraints, 0, true, cachedDrafts)
			}
			writeJSONCompressed(w, r, http.StatusOK, map[string]any{
				"drafts":        cachedDrafts,
				"generation_ms": 0.0,
				"cached":        true,
			}, false)
			return
		}
	}

	drafts, totalMs, err := generateServerCogitamusDrafts(goal, constraints)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if cache != nil {
		cache.putBatch(goal, constraints, drafts)
	}
	if preview && len(drafts) > 0 {
		s.publishPlanPreviewSSE(goal, constraints, totalMs, false, drafts)
	}
	writeJSONCompressed(w, r, http.StatusOK, map[string]any{
		"drafts":        nonNilSlice(drafts),
		"generation_ms": totalMs,
		"cached":        false,
	}, false)
}

func (s *Server) handleContextPlanDraftByID(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeErr(w, http.StatusBadRequest, "draft id is required")
		return
	}
	cache := s.draftCache()
	if cache == nil {
		writeErr(w, http.StatusNotFound, "plan draft not found")
		return
	}
	draft, ok := cache.get(id)
	if !ok {
		writeErr(w, http.StatusNotFound, "plan draft not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"draft": draft})
}

func (s *Server) publishPlanPreviewSSE(goal, constraints string, genMs float64, cached bool, drafts []ContextPlanDraft) {
	if s == nil || s.events == nil || s.events.ActiveCount() == 0 || len(drafts) == 0 {
		return
	}
	target := drafts[0].ID
	payload := map[string]any{
		"goal":          goal,
		"constraints":   constraints,
		"generation_ms": genMs,
		"cached":        cached,
		"drafts":        drafts,
	}
	s.events.publishJSON(ssePendingKey{event: "context_plan_preview", target: target}, "context_plan_preview", payload, target, 0, true)
}

func generateServerCogitamusDrafts(goal, constraints string) ([]ContextPlanDraft, float64, error) {
	variants := []struct {
		name string
		run  func() ([]cogitamus.PlanTask, error)
	}{
		{
			name: "balanced",
			run: func() ([]cogitamus.PlanTask, error) {
				return cogitamus.PlanWithComputeBudget(goal, constraints, 3)
			},
		},
		{
			name: "focused",
			run: func() ([]cogitamus.PlanTask, error) {
				return cogitamus.PlanWithConstraints(goal, joinContextConstraints(constraints, "minimal scope, smallest workable change"))
			},
		},
		{
			name: "parallel",
			run: func() ([]cogitamus.PlanTask, error) {
				return cogitamus.PlanWithComputeBudget(goal, joinContextConstraints(constraints, "parallel independent tracks with thorough verification"), 6)
			},
		},
	}

	out := make([]ContextPlanDraft, 0, len(variants))
	seenIDs := make(map[string]struct{}, len(variants))
	now := time.Now().UTC()
	var totalMs float64
	var firstErr error

	for _, v := range variants {
		start := time.Now()
		tasks, err := v.run()
		elapsedMs := float64(time.Since(start).Microseconds()) / 1000.0
		totalMs += elapsedMs
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if len(tasks) == 0 {
			continue
		}
		id := deterministicContextDraftID(goal, constraints, tasks)
		if _, dup := seenIDs[id]; dup {
			continue
		}
		seenIDs[id] = struct{}{}
		par, verif := countDraftTracksAndVerify(tasks)
		out = append(out, ContextPlanDraft{
			ID:                id,
			URI:               "nectere://draft/" + id,
			Variant:           v.name,
			Title:             truncateRunesContext(goal, 56),
			Goal:              goal,
			Constraints:       constraints,
			Tasks:             tasks,
			CreatedAt:         now,
			GenerationMs:      elapsedMs,
			TaskCount:         len(tasks),
			ParallelTracks:    par,
			VerificationTasks: verif,
		})
	}
	if len(out) == 0 && firstErr != nil {
		return nil, totalMs, firstErr
	}
	return out, totalMs, nil
}

func deterministicContextDraftID(goal, constraints string, tasks []cogitamus.PlanTask) string {
	payload := struct {
		Goal        string               `json:"goal"`
		Constraints string               `json:"constraints"`
		Tasks       []cogitamus.PlanTask `json:"tasks"`
	}{
		Goal:        strings.TrimSpace(goal),
		Constraints: strings.TrimSpace(constraints),
		Tasks:       tasks,
	}
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return "drf-" + hex.EncodeToString(sum[:6])
}

func countDraftTracksAndVerify(tasks []cogitamus.PlanTask) (parallelTracks, verificationTasks int) {
	if len(tasks) == 0 {
		return 0, 0
	}
	depth := make(map[string]int, len(tasks))
	layerWidth := make(map[int]int)
	for _, t := range tasks {
		d := 0
		for _, dep := range t.DependsOn {
			if dp, ok := depth[dep]; ok && dp+1 > d {
				d = dp + 1
			}
		}
		depth[t.Name] = d
		layerWidth[d]++
		if layerWidth[d] > parallelTracks {
			parallelTracks = layerWidth[d]
		}
		low := strings.ToLower(t.Name + " " + t.Purpose)
		if strings.Contains(low, "validat") || strings.Contains(low, "verif") || strings.Contains(low, "test") || strings.Contains(low, "measur") {
			verificationTasks++
		}
	}
	if parallelTracks == 0 {
		parallelTracks = 1
	}
	return parallelTracks, verificationTasks
}

func joinContextConstraints(base, extra string) string {
	base = strings.TrimSpace(base)
	extra = strings.TrimSpace(extra)
	switch {
	case base == "":
		return extra
	case extra == "":
		return base
	default:
		return base + "; " + extra
	}
}

// --- Read-Only Context Packages Endpoints: GET /api/context/packages[/{swarm_id}/{tier}] ---

func (s *Server) handleContextPackagesList(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSONCompressed(w, r, http.StatusOK, map[string]any{"packages": []ContextPackageSummary{}}, true)
		return
	}
	query := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	terms := strings.Fields(query)
	summaries := s.buildLocalSwarmList(s.cfg.Swarms, false)
	sortSwarmListForPackages(summaries)

	packages := make([]ContextPackageSummary, 0, min(len(summaries), contextPackageMaxSwarms)*len(contextTierSpecs))
	matchedSwarms := 0
	for _, sum := range summaries {
		title := firstNonEmpty(sum.Title, sum.SwarmID)
		hasIssues := sum.OpenAccords > 0 || sum.BlockedTasks > 0 || sum.FailedTasks > 0 || sum.IssueCount > 0 || sum.Paused
		estBase := 180 + sum.TaskCount*180 + sum.MemberCount*90 + int(sum.BoardSeq)*15
		swarmMatched := false
		for _, spec := range contextTierSpecs {
			if len(terms) > 0 && !matchesContextPackageQuery(terms, sum, title, spec.name, spec.description) {
				continue
			}
			swarmMatched = true
			packages = append(packages, ContextPackageSummary{
				URI:             fmt.Sprintf("nectere://context/%s/%s", sum.SwarmID, spec.name),
				SwarmID:         sum.SwarmID,
				SwarmTitle:      title,
				Tier:            spec.name,
				Label:           fmt.Sprintf("%s (%s)", title, spec.name),
				Description:     spec.description,
				TokenBudget:     spec.tokenBudget,
				EstimatedTokens: min(spec.tokenBudget, estBase),
				BoardSeq:        sum.BoardSeq,
				Status:          sum.Status,
				HasIssues:       hasIssues,
				UpdatedAt:       sum.UpdatedAt,
			})
		}
		if swarmMatched {
			matchedSwarms++
			if matchedSwarms >= contextPackageMaxSwarms {
				break
			}
		}
	}
	writeJSONCompressed(w, r, http.StatusOK, map[string]any{"packages": packages}, true)
}

func sortSwarmListForPackages(summaries []swarmListSummary) {
	sort.SliceStable(summaries, func(i, j int) bool {
		ai := summaries[i].Status == swarm.SwarmStatusActive && !summaries[i].Archived
		aj := summaries[j].Status == swarm.SwarmStatusActive && !summaries[j].Archived
		if ai != aj {
			return ai
		}
		if !summaries[i].UpdatedAt.Equal(summaries[j].UpdatedAt) {
			return summaries[i].UpdatedAt.After(summaries[j].UpdatedAt)
		}
		return summaries[i].SwarmID < summaries[j].SwarmID
	})
}

func matchesContextPackageQuery(terms []string, sum swarmListSummary, title, tier, desc string) bool {
	hay := strings.ToLower(strings.Join([]string{sum.SwarmID, title, sum.GoalPurpose, sum.Status, tier, desc}, " "))
	for _, t := range terms {
		if !strings.Contains(hay, t) {
			return false
		}
	}
	return true
}

func parseContextTierAndSeq(rawTier, querySeq string) (tier string, budget int, tierDesc string, seq uint64, hasSeq bool, err error) {
	tierPart, seqPart, hasAt := strings.Cut(strings.TrimSpace(rawTier), "@")
	tier = strings.ToLower(strings.TrimSpace(tierPart))
	if tier == "" {
		tier = "brief"
	}
	found := false
	for _, spec := range contextTierSpecs {
		if spec.name == tier {
			budget = spec.tokenBudget
			tierDesc = spec.description
			found = true
			break
		}
	}
	if !found {
		return "", 0, "", 0, false, fmt.Errorf("unknown context package tier %q (want glance, brief, handoff, or deep)", tierPart)
	}

	var atSeq uint64
	if hasAt {
		trimmed := strings.TrimSpace(seqPart)
		if trimmed == "" {
			return "", 0, "", 0, false, errors.New("missing sequence number after '@'")
		}
		n, pErr := strconv.ParseUint(trimmed, 10, 64)
		if pErr != nil {
			return "", 0, "", 0, false, fmt.Errorf("invalid sequence %q", seqPart)
		}
		atSeq = n
		seq = n
		hasSeq = true
	}

	if qRaw := strings.TrimSpace(querySeq); qRaw != "" {
		n, pErr := strconv.ParseUint(qRaw, 10, 64)
		if pErr != nil {
			return "", 0, "", 0, false, fmt.Errorf("invalid seq query %q", querySeq)
		}
		if hasAt && n != atSeq {
			return "", 0, "", 0, false, fmt.Errorf("conflicting sequence numbers %d and %d", atSeq, n)
		}
		seq = n
		hasSeq = true
	}

	return tier, budget, tierDesc, seq, hasSeq, nil
}

func (s *Server) handleContextPackageDetail(w http.ResponseWriter, r *http.Request) {
	m, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	swarmID := strings.TrimSpace(r.PathValue("swarm_id"))
	tier, budget, desc, reqSeq, hasSeq, err := parseContextTierAndSeq(r.PathValue("tier"), r.URL.Query().Get("seq"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	snap, found := m.GetSwarmReadOnly(swarmID)
	if !found || snap == nil {
		writeErr(w, http.StatusNotFound, "swarm not found")
		return
	}
	detail := assembleContextPackage(m, snap, tier, budget, desc, reqSeq, hasSeq)
	writeJSONCompressed(w, r, http.StatusOK, map[string]any{"package": detail}, true)
}

func readBoardEntriesUpToSeq(m *swarm.Manager, swarmID string, maxSeq uint64) ([]swarm.BoardEntry, time.Time) {
	if m == nil || maxSeq == 0 {
		return nil, time.Time{}
	}
	var out []swarm.BoardEntry
	var cutoffAt time.Time
	since := uint64(0)
	tailFalse := false
	unreadFalse := false
	for {
		res, err := m.ReadBoardWithOptions(swarm.ReadBoardOptions{
			SwarmID:          swarmID,
			SinceSeq:         since,
			SinceSeqExplicit: true,
			Tail:             &tailFalse,
			UnreadOnly:       &unreadFalse,
			Limit:            1000,
			Format:           "full",
		})
		if err != nil || res == nil || len(res.Entries) == 0 {
			break
		}
		var lastSeq uint64
		for _, e := range res.Entries {
			if e.Seq > maxSeq {
				return out, cutoffAt
			}
			out = append(out, e)
			if e.Timestamp.After(cutoffAt) {
				cutoffAt = e.Timestamp
			}
			lastSeq = e.Seq
		}
		if lastSeq == 0 || lastSeq >= maxSeq || !res.HasMore {
			break
		}
		since = lastSeq
	}
	return out, cutoffAt
}

func assembleContextPackage(m *swarm.Manager, snap *swarm.SwarmSnapshot, tier string, budget int, desc string, reqSeq uint64, hasSeq bool) ContextPackageDetail {
	title := firstNonEmpty(snap.Title, snap.SwarmID)
	liveSeq := snap.BoardSeq

	effectiveSeq := liveSeq
	snapshotPinned := false
	if hasSeq && reqSeq <= liveSeq {
		effectiveSeq = reqSeq
		snapshotPinned = true
	}

	uri := fmt.Sprintf("nectere://context/%s/%s", snap.SwarmID, tier)
	if hasSeq {
		uri = fmt.Sprintf("%s@%d", uri, reqSeq)
	}

	var boardEntries []swarm.BoardEntry
	var bbEntries []swarm.BlackboardEntry
	var cutoffAt time.Time

	if snapshotPinned && reqSeq < liveSeq {
		// Paginate forward from seq 0 so pins older than the latest 1000 board entries
		// still resolve exact board entries and cutoffAt for timeline/blackboard pinning.
		boardEntries, cutoffAt = readBoardEntriesUpToSeq(m, snap.SwarmID, reqSeq)
		if m != nil && tier != "glance" && reqSeq > 0 && !cutoffAt.IsZero() {
			if entries, err := m.QueryBlackboard(swarm.QueryBlackboardRequest{
				SwarmID: snap.SwarmID,
			}); err == nil {
				filteredBB := make([]swarm.BlackboardEntry, 0, len(entries))
				for _, bb := range entries {
					if !bb.CreatedAt.After(cutoffAt) {
						filteredBB = append(filteredBB, bb)
					}
				}
				bbEntries = filteredBB
			}
		}
	} else if m != nil && tier != "glance" {
		if res, err := m.ReadBoardWithOptions(swarm.ReadBoardOptions{
			SwarmID:  snap.SwarmID,
			SinceSeq: 0,
			Limit:    1000,
			Format:   "full",
		}); err == nil && res != nil {
			boardEntries = res.Entries
		}
		if entries, err := m.QueryBlackboard(swarm.QueryBlackboardRequest{
			SwarmID: snap.SwarmID,
		}); err == nil {
			if len(entries) > 200 {
				entries = entries[len(entries)-200:]
			}
			bbEntries = entries
		}
	}

	stats := swarm.ComputeEffectiveTaskStats(snap)
	hasIssues := stats.IssueCount > 0 || stats.Blocked > 0 || stats.Failed > 0 || snap.Paused

	var openAccords int
	for _, ac := range snap.Accords {
		if ac != nil && (ac.Phase == "open" || ac.Phase == "proposing" || ac.Phase == "voting" || ac.Phase == "sealed" || ac.Phase == "deadlocked") {
			openAccords++
		}
	}
	if openAccords > 0 {
		hasIssues = true
	}

	rawMD := renderContextPackageMarkdown(snap, stats, openAccords, tier, effectiveSeq, liveSeq, reqSeq, hasSeq, snapshotPinned, boardEntries, bbEntries)
	content, estTokens, truncated := truncateMarkdownToBudget(rawMD, budget)

	return ContextPackageDetail{
		ContextPackageSummary: ContextPackageSummary{
			URI:             uri,
			SwarmID:         snap.SwarmID,
			SwarmTitle:      title,
			Tier:            tier,
			Label:           fmt.Sprintf("%s (%s)", title, tier),
			Description:     desc,
			TokenBudget:     budget,
			EstimatedTokens: estTokens,
			BoardSeq:        effectiveSeq,
			Status:          snap.Status,
			HasIssues:       hasIssues,
			UpdatedAt:       snap.UpdatedAt,
		},
		Content:        content,
		LiveSeq:        liveSeq,
		RequestedSeq:   reqSeq,
		Truncated:      truncated,
		SnapshotPinned: snapshotPinned,
	}
}

func renderContextPackageMarkdown(
	snap *swarm.SwarmSnapshot,
	stats swarm.EffectiveTaskStats,
	openAccords int,
	tier string,
	effectiveSeq, liveSeq, reqSeq uint64,
	hasSeq, snapshotPinned bool,
	board []swarm.BoardEntry,
	bb []swarm.BlackboardEntry,
) string {
	var b strings.Builder
	title := firstNonEmpty(snap.Title, snap.SwarmID)
	fmt.Fprintf(&b, "# %s (%s)\n\n", title, tier)
	fmt.Fprintf(&b, "- **Swarm ID:** `%s`\n", snap.SwarmID)
	fmt.Fprintf(&b, "- **Status:** %s (paused=%v, archived=%v)\n", snap.Status, snap.Paused, snap.Archived)
	if hasSeq {
		if snapshotPinned {
			if effectiveSeq < liveSeq {
				fmt.Fprintf(&b, "- **Revision:** pinned `@%d`: the timeline and blackboard stop at #%d. Progress, tasks, accords and members are live as of `seq#%d`.\n", effectiveSeq, effectiveSeq, liveSeq)
			} else {
				fmt.Fprintf(&b, "- **Revision:** pinned `@%d` (live `seq#%d`)\n", effectiveSeq, liveSeq)
			}
		} else {
			fmt.Fprintf(&b, "- **Revision:** requested `@%d` (not yet reached; live `seq#%d`)\n", reqSeq, liveSeq)
		}
	} else {
		fmt.Fprintf(&b, "- **Board Seq:** %d\n", liveSeq)
	}
	fmt.Fprintf(&b, "- **Progress:** %d/%d accepted, %d active, %d pending, %d blocked, %d failed, %d open accords\n",
		stats.Accepted, stats.EffectiveTotal, stats.Active, stats.Pending, stats.Blocked, stats.Failed, openAccords)

	if tier == "glance" {
		if strings.TrimSpace(snap.GoalPurpose) != "" {
			fmt.Fprintf(&b, "- **Goal:** %s\n", truncateRunesContext(snap.GoalPurpose, 200))
		}
		return b.String()
	}

	b.WriteString("\n## Goal & Constraints\n")
	if strings.TrimSpace(snap.GoalPurpose) != "" {
		b.WriteString(strings.TrimSpace(snap.GoalPurpose) + "\n")
	}
	if strings.TrimSpace(snap.Constraints) != "" {
		fmt.Fprintf(&b, "\n**Constraints:** %s\n", strings.TrimSpace(snap.Constraints))
	}

	taskNames := orderedTaskNames(snap)
	if len(taskNames) > 0 {
		b.WriteString("\n## Tasks\n")
		for _, name := range taskNames {
			t := snap.Tasks[name]
			if t == nil {
				continue
			}
			line := fmt.Sprintf("- **%s** [`%s`]", t.Name, t.Status)
			if t.Assignee != "" {
				line += " (@" + strings.TrimPrefix(t.Assignee, "@") + ")"
			}
			if t.HoldReason != "" {
				line += " — hold: " + truncateRunesContext(t.HoldReason, 120)
			} else if t.ReportSummary != "" {
				line += " — " + truncateRunesContext(t.ReportSummary, 160)
			} else if t.Purpose != "" {
				line += " — " + truncateRunesContext(t.Purpose, 160)
			}
			b.WriteString(line + "\n")

			if tier == "deep" {
				if t.AcceptanceCriteria != "" {
					fmt.Fprintf(&b, "  - Acceptance: %s\n", truncateRunesContext(t.AcceptanceCriteria, 400))
				}
				if len(t.OwnedPaths) > 0 {
					fmt.Fprintf(&b, "  - Owned paths: `%s`\n", strings.Join(t.OwnedPaths, "`, `"))
				}
				if len(t.Artifacts) > 0 {
					slots := make([]string, 0, len(t.Artifacts))
					for slot := range t.Artifacts {
						slots = append(slots, slot)
					}
					slices.Sort(slots)
					for _, slot := range slots {
						ref := t.Artifacts[slot]
						fmt.Fprintf(&b, "  - Artifact `%s`: `%s` (%d bytes)\n", slot, ref.Digest, ref.Size)
					}
				}
				for _, rev := range t.Reviews {
					verdict := "approve"
					if rev.Dissent {
						verdict = "dissent"
					}
					fmt.Fprintf(&b, "  - Review by %s [%s]: %s\n", rev.Witness, verdict, truncateRunesContext(rev.Assessment, 240))
				}
			}
		}
	}

	if len(snap.Accords) > 0 {
		b.WriteString("\n## Accords\n")
		accordKeys := orderedAccordNames(snap)
		for _, gk := range accordKeys {
			ac := snap.Accords[gk]
			if ac == nil {
				continue
			}
			fmt.Fprintf(&b, "- **%s** (`%s`, domain=`%s`): %s\n", ac.GateID, ac.Phase, ac.Domain, truncateRunesContext(ac.Purpose, 180))
			if tier == "deep" && ac.Outcome != nil && ac.Outcome.WinningOptionID != "" {
				fmt.Fprintf(&b, "  - Winner: `%s` (participating=%d)\n", ac.Outcome.WinningOptionID, ac.Outcome.ParticipatingCount)
			}
		}
	}

	if (tier == "handoff" || tier == "deep") && len(snap.Members) > 0 {
		b.WriteString("\n## Members\n")
		memNames := make([]string, 0, len(snap.Members))
		for k := range snap.Members {
			memNames = append(memNames, k)
		}
		slices.Sort(memNames)
		for _, mn := range memNames {
			mem := snap.Members[mn]
			if mem == nil {
				continue
			}
			model := firstNonEmpty(mem.ModelLabel, mem.ModelEnum)
			fmt.Fprintf(&b, "- **%s** (%s, `%s`, %s)\n", mem.Name, mem.Role, mem.State, firstNonEmpty(model, "default"))
		}
	}

	if len(bb) > 0 {
		b.WriteString("\n## Blackboard\n")
		bbLimit := 8
		if tier == "handoff" {
			bbLimit = 25
		} else if tier == "deep" {
			bbLimit = len(bb)
		}
		bodyMax := 200
		if tier == "deep" {
			bodyMax = 1200
		}
		start := 0
		if len(bb) > bbLimit {
			start = len(bb) - bbLimit
		}
		for _, entry := range bb[start:] {
			fmt.Fprintf(&b, "### #%d [%s/%s] %s (%s)\n%s\n\n", entry.Seq, entry.Kind, entry.Domain, entry.Title, entry.Status, truncateRunesContext(entry.Body, bodyMax))
		}
	}

	if len(board) > 0 {
		b.WriteString("\n## Board Timeline\n")
		maxEntries := 8
		if tier == "handoff" {
			maxEntries = 25
		} else if tier == "deep" {
			maxEntries = 80
		}
		start := 0
		if len(board) > maxEntries {
			start = len(board) - maxEntries
		}
		for _, e := range board[start:] {
			fmt.Fprintf(&b, "- **#%d** [%s] %s: %s\n", e.Seq, e.Kind, e.Author, truncateRunesContext(e.Text, 280))
		}
	}

	return b.String()
}

func orderedTaskNames(snap *swarm.SwarmSnapshot) []string {
	if snap == nil || len(snap.Tasks) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(snap.Tasks))
	out := make([]string, 0, len(snap.Tasks))
	for _, n := range snap.TaskOrder {
		if _, ok := snap.Tasks[n]; ok && !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	var rest []string
	for n := range snap.Tasks {
		if !seen[n] {
			rest = append(rest, n)
		}
	}
	slices.Sort(rest)
	return append(out, rest...)
}

func orderedAccordNames(snap *swarm.SwarmSnapshot) []string {
	if snap == nil || len(snap.Accords) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(snap.Accords))
	out := make([]string, 0, len(snap.Accords))
	for _, n := range snap.AccordOrder {
		if _, ok := snap.Accords[n]; ok && !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	var rest []string
	for n := range snap.Accords {
		if !seen[n] {
			rest = append(rest, n)
		}
	}
	slices.Sort(rest)
	return append(out, rest...)
}

func truncateMarkdownToBudget(md string, tokenBudget int) (string, int, bool) {
	if tokenBudget <= 0 {
		return "", 0, md != ""
	}
	maxBytes := tokenBudget * 4
	if len(md) <= maxBytes {
		return md, (len(md) + 3) / 4, false
	}
	const suffix = "\n\n...[truncated to token budget]\n"
	limit := maxBytes - len(suffix)
	if limit <= 0 {
		trimmed := truncateUTF8ToBytes(md, maxBytes)
		return trimmed, (len(trimmed) + 3) / 4, true
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(md[cut]) {
		cut--
	}
	if nl := strings.LastIndexByte(md[:cut], '\n'); nl >= cut/2 {
		cut = nl
	}
	out := strings.TrimRight(md[:cut], " \t\r\n") + suffix
	if len(out) > maxBytes {
		out = truncateUTF8ToBytes(out, maxBytes)
	}
	return out, (len(out) + 3) / 4, true
}

func truncateUTF8ToBytes(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		if maxBytes <= 0 {
			return ""
		}
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// --- URI Resolution Bridge for MCP nex_artifact_read ---

func (s *Server) resolveContextURI(ctx context.Context, rawURI string) (content, title, mediaType string, meta map[string]any, err error) {
	if s == nil {
		return "", "", "", nil, errors.New("server unavailable")
	}
	trimmed := strings.TrimSpace(rawURI)
	if trimmed == "" {
		return "", "", "", nil, errors.New("uri is required")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", "", "", nil, fmt.Errorf("invalid uri %q: %w", trimmed, err)
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	switch scheme {
	case "sidecar":
		if !s.isAllowedContextSidecarHost(u.Host) || (u.Path != "/dag_runner" && !strings.HasPrefix(u.Path, "/dag_runner/")) {
			return "", "", "", nil, fmt.Errorf("unsupported sidecar URI %q", trimmed)
		}
		if swarmID := strings.TrimSpace(u.Query().Get("swarm")); swarmID != "" {
			return s.resolveContextSwarmURI(trimmed, swarmID)
		}
		return s.resolveContextSidecarSummary(ctx, trimmed)

	case "http":
		host := strings.ToLower(u.Hostname())
		if host != "127.0.0.1" && host != "localhost" {
			return "", "", "", nil, fmt.Errorf("unsupported http host %q in URI", host)
		}
		if swarmID := strings.TrimSpace(u.Query().Get("swarm")); swarmID != "" {
			return s.resolveContextSwarmURI(trimmed, swarmID)
		}
		return s.resolveContextSidecarSummary(ctx, trimmed)

	case "nectere":
		id := strings.TrimPrefix(u.Path, "/")
		if id == "" || strings.ContainsAny(id, " \t\r\n") {
			return "", "", "", nil, fmt.Errorf("invalid nectere URI path in %q", trimmed)
		}
		kind := strings.ToLower(strings.TrimSpace(u.Host))
		switch kind {
		case "swarm":
			return s.resolveContextSwarmURI(trimmed, id)
		case "context":
			return s.resolveContextPackageURI(trimmed, id, u.Query().Get("seq"))
		case "draft":
			return s.resolveContextDraftURI(trimmed, id)
		case "task":
			return s.resolveContextTaskURI(trimmed, id)
		case "accord":
			return s.resolveContextAccordURI(trimmed, id)
		case "member":
			return s.resolveContextMemberURI(trimmed, id)
		case "blackboard":
			return s.resolveContextBlackboardURI(trimmed, id)
		case "artifact":
			return s.resolveContextArtifactURI(trimmed, id)
		case "peer":
			return s.resolveContextPeerURI(ctx, trimmed, id)
		case "dag":
			return s.resolveContextDAGURI(trimmed, id)
		case "run":
			return s.resolveContextRunURI(trimmed, id)
		case "workspace":
			return s.resolveContextWorkspaceURI(ctx, trimmed, id)
		case "worktree":
			return s.resolveContextWorktreeURI(ctx, trimmed, id)
		case "agent":
			return s.resolveContextAgentURI(trimmed, id)
		default:
			return "", "", "", nil, fmt.Errorf("unsupported nectere URI kind %q", kind)
		}

	default:
		return "", "", "", nil, fmt.Errorf("unsupported URI scheme %q", u.Scheme)
	}
}

func (s *Server) isAllowedContextSidecarHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "" {
		return false
	}
	if h == "nectere" {
		return true
	}
	if sh := strings.ToLower(strings.TrimSpace(mcp.SidecarHost())); sh != "" && h == sh {
		return true
	}
	for _, root := range []string{s.cfg.PluginRoot, os.Getenv("PLUGIN_ROOT")} {
		if pr := strings.TrimSpace(root); pr != "" {
			base := strings.ToLower(filepath.Base(strings.TrimRight(pr, `/\`)))
			if validContextSidecarHostRE.MatchString(base) && h == base {
				return true
			}
		}
	}
	return false
}

func (s *Server) resolveContextSidecarSummary(ctx context.Context, rawURI string) (string, string, string, map[string]any, error) {
	idx, _ := s.buildContextIndex(ctx, true)
	var b strings.Builder
	b.WriteString("# Nectere Sidecar Overview\n\n")
	if idx.HostLabel != "" {
		fmt.Fprintf(&b, "- **Host:** %s\n", idx.HostLabel)
	}
	fmt.Fprintf(&b, "- **Active Swarms:** %d (total %d)\n", idx.ActiveSwarms, len(idx.Swarms))
	fmt.Fprintf(&b, "- **Active Runs:** %d (total %d)\n", idx.ActiveRuns, len(idx.Runs))
	fmt.Fprintf(&b, "- **Pipelines:** %d | **Workspaces:** %d | **Worktrees:** %d | **Agents:** %d\n",
		len(idx.Pipelines), len(idx.Workspaces), len(idx.Worktrees), len(idx.Agents))
	if len(idx.Swarms) > 0 {
		b.WriteString("\n## Swarms\n")
		for i, sw := range idx.Swarms {
			if i >= 8 {
				break
			}
			fmt.Fprintf(&b, "- `%s` **%s** (%s, %d/%d tasks)\n", sw.SwarmID, firstNonEmpty(sw.Title, sw.SwarmID), sw.Status, sw.AcceptedTasks, sw.TaskCount)
		}
	}
	return b.String(), "Nectere Sidecar Overview", "text/markdown", map[string]any{
		"uri":           rawURI,
		"kind":          "sidecar",
		"active_swarms": idx.ActiveSwarms,
		"active_runs":   idx.ActiveRuns,
	}, nil
}

func (s *Server) resolveContextSwarmURI(rawURI, swarmID string) (string, string, string, map[string]any, error) {
	if s.cfg.Swarms == nil {
		return "", "", "", nil, errors.New("swarm manager unavailable")
	}
	snap, ok := s.cfg.Swarms.GetSwarmReadOnly(swarmID)
	if !ok || snap == nil {
		return "", "", "", nil, fmt.Errorf("swarm %q not found", swarmID)
	}
	detail := assembleContextPackage(s.cfg.Swarms, snap, "brief", 1000, "Compact overview & active blockers", 0, false)
	return detail.Content, firstNonEmpty(snap.Title, snap.SwarmID), "text/markdown", map[string]any{
		"uri":       rawURI,
		"kind":      "swarm",
		"swarm_id":  snap.SwarmID,
		"status":    snap.Status,
		"board_seq": snap.BoardSeq,
	}, nil
}

func (s *Server) resolveContextPackageURI(rawURI, id, querySeq string) (string, string, string, map[string]any, error) {
	if s.cfg.Swarms == nil {
		return "", "", "", nil, errors.New("swarm manager unavailable")
	}
	clean := strings.Trim(id, "/")
	swarmID, tierSeg, hasTier := strings.Cut(clean, "/")
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" {
		return "", "", "", nil, fmt.Errorf("invalid context URI %q", rawURI)
	}
	if !hasTier || strings.TrimSpace(tierSeg) == "" {
		tierSeg = "brief"
	}
	tier, budget, desc, reqSeq, hasSeq, err := parseContextTierAndSeq(tierSeg, querySeq)
	if err != nil {
		return "", "", "", nil, err
	}
	snap, ok := s.cfg.Swarms.GetSwarmReadOnly(swarmID)
	if !ok || snap == nil {
		return "", "", "", nil, fmt.Errorf("swarm %q not found", swarmID)
	}
	detail := assembleContextPackage(s.cfg.Swarms, snap, tier, budget, desc, reqSeq, hasSeq)
	return detail.Content, detail.Label, "text/markdown", map[string]any{
		"uri":              detail.URI,
		"kind":             "context",
		"swarm_id":         detail.SwarmID,
		"tier":             detail.Tier,
		"token_budget":     detail.TokenBudget,
		"estimated_tokens": detail.EstimatedTokens,
		"board_seq":        detail.BoardSeq,
		"live_seq":         detail.LiveSeq,
		"requested_seq":    detail.RequestedSeq,
		"snapshot_pinned":  detail.SnapshotPinned,
		"truncated":        detail.Truncated,
	}, nil
}

func (s *Server) resolveContextDraftURI(rawURI, id string) (string, string, string, map[string]any, error) {
	cache := s.draftCache()
	if cache == nil {
		return "", "", "", nil, fmt.Errorf("draft %q not found", id)
	}
	draft, ok := cache.get(strings.Trim(id, "/"))
	if !ok {
		return "", "", "", nil, fmt.Errorf("draft %q not found or expired", id)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# [%s] %s\n\n", draft.Variant, draft.Title)
	fmt.Fprintf(&b, "- **Draft ID:** `%s`\n", draft.ID)
	fmt.Fprintf(&b, "- **Goal:** %s\n", draft.Goal)
	if draft.Constraints != "" {
		fmt.Fprintf(&b, "- **Constraints:** %s\n", draft.Constraints)
	}
	fmt.Fprintf(&b, "- **Tasks:** %d | **Parallel Tracks:** %d | **Verification Tasks:** %d\n\n## Task Graph\n",
		draft.TaskCount, draft.ParallelTracks, draft.VerificationTasks)
	for _, t := range draft.Tasks {
		deps := "none"
		if len(t.DependsOn) > 0 {
			deps = strings.Join(t.DependsOn, ", ")
		}
		fmt.Fprintf(&b, "- **%s** (deps: `%s`): %s\n  - Acceptance: %s\n", t.Name, deps, t.Purpose, t.Acceptance)
	}
	return b.String(), fmt.Sprintf("[%s] %s", draft.Variant, draft.Title), "text/markdown", map[string]any{
		"uri":                rawURI,
		"kind":               "draft",
		"draft_id":           draft.ID,
		"variant":            draft.Variant,
		"task_count":         draft.TaskCount,
		"parallel_tracks":    draft.ParallelTracks,
		"verification_tasks": draft.VerificationTasks,
	}, nil
}

func splitContextTwoSeg(id string) (string, string, bool) {
	a, b, ok := strings.Cut(strings.Trim(id, "/"), "/")
	a, b = strings.TrimSpace(a), strings.TrimSpace(b)
	return a, b, ok && a != "" && b != ""
}

func (s *Server) resolveContextTaskURI(rawURI, id string) (string, string, string, map[string]any, error) {
	if s.cfg.Swarms == nil {
		return "", "", "", nil, errors.New("swarm manager unavailable")
	}
	swarmID, taskName, ok := splitContextTwoSeg(id)
	if !ok {
		return "", "", "", nil, fmt.Errorf("invalid task URI %q", rawURI)
	}
	snap, found := s.cfg.Swarms.GetSwarmReadOnly(swarmID)
	if !found || snap == nil {
		return "", "", "", nil, fmt.Errorf("swarm %q not found", swarmID)
	}
	task := snap.Tasks[taskName]
	if task == nil {
		for _, cand := range snap.Tasks {
			if cand != nil && (strings.EqualFold(cand.Name, taskName) || strings.EqualFold(sanitizeContextURISegment(cand.Name), taskName)) {
				task = cand
				break
			}
		}
	}
	if task == nil {
		return "", "", "", nil, fmt.Errorf("task %q not found in swarm %q", taskName, swarmID)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# Task: %s\n\n", task.Name)
	fmt.Fprintf(&b, "- **Swarm:** `%s`\n- **Status:** `%s`\n", swarmID, task.Status)
	if task.CostTier != "" {
		fmt.Fprintf(&b, "- **Cost Tier:** %s\n", task.CostTier)
	}
	if task.Assignee != "" {
		fmt.Fprintf(&b, "- **Assignee:** %s\n", task.Assignee)
	}
	if task.Purpose != "" {
		fmt.Fprintf(&b, "\n## Purpose\n%s\n", task.Purpose)
	}
	if task.AcceptanceCriteria != "" {
		fmt.Fprintf(&b, "\n## Acceptance Criteria\n%s\n", task.AcceptanceCriteria)
	}
	if len(task.OwnedPaths) > 0 {
		fmt.Fprintf(&b, "\n## Owned Paths\n- `%s`\n", strings.Join(task.OwnedPaths, "`\n- `"))
	}
	if task.ReportSummary != "" {
		fmt.Fprintf(&b, "\n## Report Summary\n%s\n", task.ReportSummary)
	}
	return b.String(), fmt.Sprintf("%s (%s)", task.Name, swarmID), "text/markdown", map[string]any{
		"uri":       rawURI,
		"kind":      "task",
		"swarm_id":  swarmID,
		"task_name": task.Name,
		"status":    task.Status,
	}, nil
}

func (s *Server) resolveContextAccordURI(rawURI, id string) (string, string, string, map[string]any, error) {
	if s.cfg.Swarms == nil {
		return "", "", "", nil, errors.New("swarm manager unavailable")
	}
	swarmID, gateID, ok := splitContextTwoSeg(id)
	if !ok {
		return "", "", "", nil, fmt.Errorf("invalid accord URI %q", rawURI)
	}
	snap, found := s.cfg.Swarms.GetSwarmReadOnly(swarmID)
	if !found || snap == nil {
		return "", "", "", nil, fmt.Errorf("swarm %q not found", swarmID)
	}
	ac := snap.Accords[gateID]
	if ac == nil {
		for _, cand := range snap.Accords {
			if cand != nil && (strings.EqualFold(cand.GateID, gateID) || strings.EqualFold(cand.AccordID, gateID) || strings.EqualFold(sanitizeContextURISegment(cand.GateID), gateID)) {
				ac = cand
				break
			}
		}
	}
	if ac == nil {
		return "", "", "", nil, fmt.Errorf("accord %q not found in swarm %q", gateID, swarmID)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# Accord: %s\n\n", firstNonEmpty(ac.Purpose, ac.GateID))
	fmt.Fprintf(&b, "- **Swarm:** `%s`\n- **Gate ID:** `%s`\n- **Phase:** `%s`\n", swarmID, ac.GateID, ac.Phase)
	if ac.Domain != "" {
		fmt.Fprintf(&b, "- **Domain:** `%s`\n", ac.Domain)
	}
	if len(ac.Voters) > 0 {
		fmt.Fprintf(&b, "- **Voters:** %s\n", strings.Join(ac.Voters, ", "))
	}
	if len(ac.Options) > 0 {
		b.WriteString("\n## Options\n")
		for _, opt := range ac.Options {
			fmt.Fprintf(&b, "- `%s`: %s\n", opt.ID, opt.Title)
		}
	}
	if ac.Outcome != nil && ac.Outcome.WinningOptionID != "" {
		fmt.Fprintf(&b, "\n## Outcome\n- **Winner:** `%s`\n", ac.Outcome.WinningOptionID)
	}
	return b.String(), firstNonEmpty(ac.Purpose, ac.GateID), "text/markdown", map[string]any{
		"uri":      rawURI,
		"kind":     "accord",
		"swarm_id": swarmID,
		"gate_id":  ac.GateID,
		"phase":    string(ac.Phase),
	}, nil
}

func (s *Server) resolveContextMemberURI(rawURI, id string) (string, string, string, map[string]any, error) {
	if s.cfg.Swarms == nil {
		return "", "", "", nil, errors.New("swarm manager unavailable")
	}
	swarmID, memName, ok := splitContextTwoSeg(id)
	if !ok {
		return "", "", "", nil, fmt.Errorf("invalid member URI %q", rawURI)
	}
	snap, found := s.cfg.Swarms.GetSwarmReadOnly(swarmID)
	if !found || snap == nil {
		return "", "", "", nil, fmt.Errorf("swarm %q not found", swarmID)
	}
	cleanName := strings.TrimPrefix(memName, "@")
	var mem *swarm.MemberRecord
	for _, k := range []string{memName, cleanName, "@" + cleanName} {
		if m := snap.Members[k]; m != nil {
			mem = m
			break
		}
	}
	if mem == nil {
		for _, cand := range snap.Members {
			if cand != nil && strings.EqualFold(strings.TrimPrefix(cand.Name, "@"), cleanName) {
				mem = cand
				break
			}
		}
	}
	if mem == nil {
		return "", "", "", nil, fmt.Errorf("member %q not found in swarm %q", memName, swarmID)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# Member: %s\n\n", mem.Name)
	fmt.Fprintf(&b, "- **Swarm:** `%s`\n- **Role:** %s\n- **State:** `%s`\n", swarmID, mem.Role, mem.State)
	if model := firstNonEmpty(mem.ModelLabel, mem.ModelEnum); model != "" {
		fmt.Fprintf(&b, "- **Model:** %s\n", model)
	}
	if mem.Agent != "" {
		fmt.Fprintf(&b, "- **Agent:** %s\n", mem.Agent)
	}
	if mem.ComlinkPeer != "" {
		fmt.Fprintf(&b, "- **Comlink Peer:** %s\n", mem.ComlinkPeer)
	}
	fmt.Fprintf(&b, "- **Completed:** %d tasks, %d reviews\n", mem.TasksCompleted, mem.ReviewsCompleted)
	return b.String(), mem.Name, "text/markdown", map[string]any{
		"uri":      rawURI,
		"kind":     "member",
		"swarm_id": swarmID,
		"member":   mem.Name,
		"role":     mem.Role,
		"state":    mem.State,
	}, nil
}

func (s *Server) resolveContextBlackboardURI(rawURI, id string) (string, string, string, map[string]any, error) {
	if s.cfg.Swarms == nil {
		return "", "", "", nil, errors.New("swarm manager unavailable")
	}
	swarmID, entryID, ok := splitContextTwoSeg(id)
	if !ok {
		return "", "", "", nil, fmt.Errorf("invalid blackboard URI %q", rawURI)
	}
	entries, err := s.cfg.Swarms.QueryBlackboard(swarm.QueryBlackboardRequest{
		SwarmID: swarmID,
	})
	if err != nil {
		return "", "", "", nil, err
	}
	var matched *swarm.BlackboardEntry
	for i := range entries {
		e := &entries[i]
		if strings.EqualFold(e.ID, entryID) || strconv.FormatUint(e.Seq, 10) == entryID || strings.EqualFold(sanitizeContextURISegment(e.ID), entryID) {
			matched = e
			break
		}
	}
	if matched == nil {
		return "", "", "", nil, fmt.Errorf("blackboard entry %q not found in swarm %q", entryID, swarmID)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# %s\n\n", firstNonEmpty(matched.Title, matched.ID))
	fmt.Fprintf(&b, "- **Swarm:** `%s`\n- **Kind:** `%s` | **Domain:** `%s` | **Status:** `%s`\n- **Author:** %s | **Seq:** #%d\n",
		swarmID, matched.Kind, matched.Domain, matched.Status, matched.Author, matched.Seq)
	if len(matched.Files) > 0 {
		fmt.Fprintf(&b, "- **Files:** `%s`\n", strings.Join(matched.Files, "`, `"))
	}
	b.WriteString("\n" + matched.Body + "\n")
	return b.String(), firstNonEmpty(matched.Title, matched.ID), "text/markdown", map[string]any{
		"uri":      rawURI,
		"kind":     "blackboard",
		"swarm_id": swarmID,
		"entry_id": matched.ID,
		"seq":      matched.Seq,
		"bb_kind":  matched.Kind,
	}, nil
}

func (s *Server) resolveContextArtifactURI(rawURI, id string) (string, string, string, map[string]any, error) {
	if s.cfg.Swarms == nil {
		return "", "", "", nil, errors.New("swarm manager unavailable")
	}
	segs := strings.Split(strings.Trim(id, "/"), "/")
	if len(segs) == 0 || strings.TrimSpace(segs[0]) == "" {
		return "", "", "", nil, fmt.Errorf("invalid artifact URI %q", rawURI)
	}
	if len(segs) == 1 {
		dig := strings.TrimSpace(segs[0])
		for _, sum := range s.cfg.Swarms.ListSwarmSummaries() {
			res, err := s.cfg.Swarms.ReadArtifact(swarm.ReadArtifactRequest{
				SwarmID:  sum.SwarmID,
				Digest:   dig,
				MaxBytes: contextArtifactResolveMaxBytes,
			})
			if err == nil && res != nil {
				return res.Content, firstNonEmpty(res.TaskName, dig), "text/markdown", map[string]any{
					"uri":        rawURI,
					"kind":       "artifact",
					"swarm_id":   res.SwarmID,
					"digest":     res.Digest,
					"size":       res.Size,
					"total_size": res.TotalSize,
					"truncated":  res.Truncated,
				}, nil
			}
		}
		return "", "", "", nil, fmt.Errorf("artifact digest %q not found", dig)
	}
	swarmID := strings.TrimSpace(segs[0])
	taskName := strings.TrimSpace(segs[1])
	slot := "output"
	if len(segs) >= 3 && strings.TrimSpace(segs[2]) != "" {
		slot = strings.TrimSpace(segs[2])
	}
	res, err := s.cfg.Swarms.ReadArtifact(swarm.ReadArtifactRequest{
		SwarmID:  swarmID,
		TaskName: taskName,
		Slot:     slot,
		MaxBytes: contextArtifactResolveMaxBytes,
	})
	if err != nil {
		return "", "", "", nil, err
	}
	mediaType := "text/markdown"
	if snap, ok := s.cfg.Swarms.GetSwarmReadOnly(swarmID); ok && snap != nil {
		if t := snap.Tasks[taskName]; t != nil {
			if ref, exists := t.Artifacts[firstNonEmpty(res.Slot, slot)]; exists && ref.MediaType != "" {
				mediaType = ref.MediaType
			}
		}
	}
	return res.Content, fmt.Sprintf("%s (%s)", taskName, firstNonEmpty(res.Slot, slot)), mediaType, map[string]any{
		"uri":        rawURI,
		"kind":       "artifact",
		"swarm_id":   res.SwarmID,
		"task_name":  res.TaskName,
		"slot":       res.Slot,
		"digest":     res.Digest,
		"size":       res.Size,
		"total_size": res.TotalSize,
		"truncated":  res.Truncated,
	}, nil
}

func (s *Server) resolveContextPeerURI(ctx context.Context, rawURI, id string) (string, string, string, map[string]any, error) {
	if s.cfg.Swarms == nil {
		return "", "", "", nil, errors.New("swarm manager unavailable")
	}
	snap, err := s.cfg.Swarms.ListFederationPeers(ctx, swarm.FederationPeerQuery{IncludeOffline: true})
	if err != nil {
		return "", "", "", nil, err
	}
	for _, p := range snap.Peers {
		if peerMatchesID(p, id) {
			title := firstNonEmpty(p.HostLabel, p.ProfileName, p.PeerShortID, p.PeerNumber)
			var b strings.Builder
			fmt.Fprintf(&b, "# Peer: %s\n\n", title)
			fmt.Fprintf(&b, "- **Peer ID:** `%s`\n- **State:** `%s` (online=%v, eligible=%v)\n", firstNonEmpty(p.PeerShortID, p.PeerNumber), p.State, p.Online, p.Eligible)
			if p.RoleHint != "" {
				fmt.Fprintf(&b, "- **Role Hint:** %s\n", p.RoleHint)
			}
			fmt.Fprintf(&b, "- **Capacity:** %d/%d free slots (%d CPU cores, %dms RTT)\n", p.FreeSlots, p.MaxLocalWorkers, p.CPUCores, p.RTTMs)
			return b.String(), title, "text/markdown", map[string]any{
				"uri":           rawURI,
				"kind":          "peer",
				"peer_short_id": p.PeerShortID,
				"host_label":    p.HostLabel,
				"online":        p.Online,
			}, nil
		}
	}
	return "", "", "", nil, fmt.Errorf("peer %q not found", id)
}

func peerMatchesID(p swarm.FederationPeerInfo, id string) bool {
	for _, cand := range []string{p.PeerShortID, p.PeerNumber, p.HostLabel, p.ProfileName} {
		c := strings.TrimSpace(cand)
		if c != "" && (strings.EqualFold(c, id) || strings.EqualFold(sanitizeContextURISegment(c), id)) {
			return true
		}
	}
	return false
}

func (s *Server) resolveContextDAGURI(rawURI, id string) (string, string, string, map[string]any, error) {
	for _, p := range s.listPipelineSummariesReadOnly() {
		if strings.EqualFold(p.ID, id) || strings.EqualFold(p.Name, id) || strings.EqualFold(sanitizeContextURISegment(p.ID), id) {
			return p.YAML, firstNonEmpty(p.Name, p.ID), "text/yaml", map[string]any{
				"uri":         rawURI,
				"kind":        "dag",
				"pipeline_id": p.ID,
				"source":      p.Source,
			}, nil
		}
	}
	return "", "", "", nil, fmt.Errorf("pipeline %q not found", id)
}

func (s *Server) resolveContextRunURI(rawURI, id string) (string, string, string, map[string]any, error) {
	if s.cfg.Manager == nil {
		return "", "", "", nil, errors.New("engine manager unavailable")
	}
	run, ok := s.cfg.Manager.GetRun(id)
	if !ok || run == nil {
		for _, cand := range s.cfg.Manager.ListRuns() {
			if cand != nil && (strings.EqualFold(cand.RunID, id) || strings.EqualFold(sanitizeContextURISegment(cand.RunID), id)) {
				run = cand
				break
			}
		}
	}
	if run == nil {
		return "", "", "", nil, fmt.Errorf("run %q not found", id)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# Run: %s\n\n", firstNonEmpty(run.PipelineName, run.RunID))
	fmt.Fprintf(&b, "- **Run ID:** `%s`\n- **Status:** `%s`\n", run.RunID, run.Status)
	if run.Error != "" {
		fmt.Fprintf(&b, "- **Error:** %s\n", run.Error)
	}
	if len(run.Nodes) > 0 {
		b.WriteString("\n## Nodes\n")
		nodeIDs := make([]string, 0, len(run.Nodes))
		for k := range run.Nodes {
			nodeIDs = append(nodeIDs, k)
		}
		slices.Sort(nodeIDs)
		for _, nid := range nodeIDs {
			ns := run.Nodes[nid]
			if ns != nil {
				fmt.Fprintf(&b, "- `%s`: %s\n", nid, ns.Status)
			}
		}
	}
	return b.String(), firstNonEmpty(run.PipelineName, run.RunID), "text/markdown", map[string]any{
		"uri":    rawURI,
		"kind":   "run",
		"run_id": run.RunID,
		"status": run.Status,
	}, nil
}

func (s *Server) resolveContextWorkspaceURI(ctx context.Context, rawURI, id string) (string, string, string, map[string]any, error) {
	if s.cfg.Swarms == nil {
		return "", "", "", nil, errors.New("swarm manager unavailable")
	}
	list, err := s.cfg.Swarms.ListActiveWorkspaces(ctx)
	if err != nil {
		return "", "", "", nil, err
	}
	for _, ws := range list {
		if ws == nil {
			continue
		}
		base := filepath.Base(strings.TrimRight(strings.TrimSpace(ws.WSKey), `/\`))
		if strings.EqualFold(base, id) || strings.EqualFold(sanitizeContextURISegment(base), id) ||
			strings.EqualFold(ws.WSKey, id) || strings.EqualFold(ws.RepoFingerprint, id) {
			var b strings.Builder
			fmt.Fprintf(&b, "# Workspace: %s\n\n", firstNonEmpty(base, ws.WSKey))
			fmt.Fprintf(&b, "- **Key:** `%s`\n- **Branch:** `%s`\n- **Bus Seq:** %d\n- **Active Swarms:** %d | **Solos:** %d | **Dirty Files:** %d\n",
				ws.WSKey, ws.Branch, ws.BusSeq, len(ws.Swarms), len(ws.Solos), len(ws.DirtyFiles))
			return b.String(), firstNonEmpty(base, ws.WSKey), "text/markdown", map[string]any{
				"uri":    rawURI,
				"kind":   "workspace",
				"ws_key": ws.WSKey,
				"branch": ws.Branch,
			}, nil
		}
	}
	return "", "", "", nil, fmt.Errorf("workspace %q not found", id)
}

func (s *Server) resolveContextWorktreeURI(ctx context.Context, rawURI, id string) (string, string, string, map[string]any, error) {
	wm, err := s.resolveWorktreeManager()
	if err != nil {
		return "", "", "", nil, err
	}
	wts, err := wm.ListWorktrees(ctx)
	if err != nil {
		return "", "", "", nil, err
	}
	for _, wt := range wts {
		swID := strings.TrimSpace(wt.SwarmID)
		mem := strings.TrimPrefix(strings.TrimSpace(wt.MemberName), "@")
		pair := ""
		if swID != "" && mem != "" {
			pair = swID + "/" + mem
		}
		wtBase := filepath.Base(strings.TrimRight(strings.TrimSpace(wt.Info.Path), `/\`))
		if (pair != "" && strings.EqualFold(pair, id)) || strings.EqualFold(wt.Info.Branch, id) || (wtBase != "" && strings.EqualFold(wtBase, id)) {
			var b strings.Builder
			title := firstNonEmpty(wt.Info.Branch, pair, wtBase)
			fmt.Fprintf(&b, "# Worktree: %s\n\n", title)
			fmt.Fprintf(&b, "- **Path:** `%s`\n- **Branch:** `%s`\n- **Dirty:** %v | **Merged:** %v | **Orphan:** %v\n",
				wt.Info.Path, wt.Info.Branch, wt.Dirty, wt.Merged, wt.Orphan)
			return b.String(), title, "text/markdown", map[string]any{
				"uri":    rawURI,
				"kind":   "worktree",
				"branch": wt.Info.Branch,
				"path":   wt.Info.Path,
			}, nil
		}
	}
	return "", "", "", nil, fmt.Errorf("worktree %q not found", id)
}

func (s *Server) resolveContextAgentURI(rawURI, id string) (string, string, string, map[string]any, error) {
	for _, ag := range s.listAgentDescriptorsReadOnly() {
		if strings.EqualFold(ag.Name, id) || strings.EqualFold(sanitizeContextURISegment(ag.Name), id) {
			var b strings.Builder
			fmt.Fprintf(&b, "# Agent: %s\n\n", ag.Name)
			fmt.Fprintf(&b, "- **Style:** %s | **Role:** %s | **Model:** %s | **ReadOnly:** %v\n",
				ag.Style, ag.DefaultRole, ag.Model, ag.ReadOnly)
			if len(ag.CapabilityTags) > 0 {
				fmt.Fprintf(&b, "- **Tags:** %s\n", strings.Join(ag.CapabilityTags, ", "))
			}
			if ag.Description != "" {
				fmt.Fprintf(&b, "\n%s\n", ag.Description)
			}
			return b.String(), ag.Name, "text/markdown", map[string]any{
				"uri":   rawURI,
				"kind":  "agent",
				"agent": ag.Name,
				"style": ag.Style,
			}, nil
		}
	}
	return "", "", "", nil, fmt.Errorf("agent %q not found", id)
}

// --- Text Helpers ---

func truncateRunesContext(s string, maxRunes int) string {
	s = strings.Join(strings.Fields(strings.TrimSpace(s)), " ")
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	if maxRunes == 1 {
		return "…"
	}
	runes := []rune(s)
	cut := maxRunes - 1
	minBoundary := (cut * 2) / 3
	for i := cut; i >= minBoundary; i-- {
		if unicode.IsSpace(runes[i]) {
			cut = i
			break
		}
	}
	trimmed := strings.TrimRightFunc(string(runes[:cut]), func(r rune) bool {
		return unicode.IsSpace(r) || r == ',' || r == ';' || r == ':' || r == '-'
	})
	if trimmed == "" {
		trimmed = string(runes[:maxRunes-1])
	}
	return trimmed + "…"
}

func sanitizeContextURISegment(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	var b strings.Builder
	lastDash := false
	for _, r := range s {
		allowed := (r >= 'a' && r <= 'z') ||
			(r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') ||
			r == '.' || r == '_' || r == ':' || r == '/' || r == '-'
		if allowed {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash && b.Len() > 0 {
			b.WriteByte('-')
			lastDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}
