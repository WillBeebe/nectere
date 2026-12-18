package server

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
)

var (
	// ErrSharedHistoryNotFound indicates the requested swarm_id is not in shared run history.
	ErrSharedHistoryNotFound = errors.New("shared run history not found")
	// ErrSharedHistoryUnavailable indicates the run exists in shared history metadata,
	// but its full UI snapshot is neither cached locally nor reachable from any online peer.
	ErrSharedHistoryUnavailable = errors.New("shared run history snapshot unavailable")
)

// SharedHistoryRun is a lightweight synced summary of a swarm run hosted on another machine.
type SharedHistoryRun struct {
	SwarmID                 string
	OriginPeer              string
	OriginHost              string
	OriginHostKind          string
	ParentSwarmID           string
	Title                   string
	Status                  string
	Archived                bool
	Paused                  bool
	BoardSeq                uint64
	CreatedAt               time.Time
	UpdatedAt               time.Time
	SyncedAt                time.Time
	SummaryJSON             json.RawMessage
	SnapshotCached          bool
	RemoteSnapshotAvailable bool
	HistorySource           string
}

// SharedHistorySnapshot is a lazily fetched UI-projected detail payload for a remote swarm.
type SharedHistorySnapshot struct {
	SwarmID        string
	OriginPeer     string
	OriginHost     string
	OriginHostKind string
	BoardSeq       uint64
	UpdatedAt      time.Time
	SyncedAt       time.Time
	SHA256         string
	PayloadJSON    json.RawMessage
	Source         string
}

// SharedHistoryStatus reports connectivity and sync metadata for shared run history.
type SharedHistoryStatus struct {
	Configured     bool      `json:"configured"`
	Role           string    `json:"role,omitempty"`
	Syncing        bool      `json:"syncing"`
	SyncedAt       time.Time `json:"synced_at,omitempty"`
	RegistryOnline bool      `json:"registry_online"`
	RegistryHost   string    `json:"registry_host,omitempty"`
	OnlinePeers    int       `json:"online_peers"`
	RemoteCount    int       `json:"remote_count"`
	LastError      string    `json:"last_error,omitempty"`
}

// SharedHistoryProvider abstracts cross-machine run history replication so
// internal/server stays decoupled from internal/comlinkbridge.
type SharedHistoryProvider interface {
	ListSummaries() []SharedHistoryRun
	HasRun(swarmID string) (SharedHistoryRun, bool)
	RefreshIndex(ctx context.Context, force bool) SharedHistoryStatus
	GetSnapshot(ctx context.Context, swarmID string, wantFresh bool) (SharedHistorySnapshot, error)
	GetCachedSnapshot(swarmID string) (SharedHistorySnapshot, bool)
	Status() SharedHistoryStatus
	NotifyLocalChange(swarmID string)
}

type sharedHistoryHolder struct {
	provider SharedHistoryProvider
}

// SetSharedHistory wires or replaces the optional cross-machine run history provider.
func (s *Server) SetSharedHistory(p SharedHistoryProvider) {
	if s == nil {
		return
	}
	if p == nil {
		s.sharedHistory.Store(nil)
	} else {
		s.sharedHistory.Store(&sharedHistoryHolder{provider: p})
	}
	s.clearSwarmSnapshotCache()
}

func (s *Server) getSharedHistory() SharedHistoryProvider {
	if s == nil {
		return nil
	}
	if h := s.sharedHistory.Load(); h != nil {
		return h.provider
	}
	return nil
}

// NotifySharedHistoryChanged invalidates the cached swarm list and notifies SSE
// subscribers that remote run history summaries or state changed.
func (s *Server) NotifySharedHistoryChanged(swarmID string) {
	if s == nil {
		return
	}
	s.invalidateSwarmListCache()
	if s.events == nil || s.events.ActiveCount() == 0 {
		return
	}
	target := strings.TrimSpace(swarmID)
	if target == "" {
		target = "_history"
	}
	s.events.PublishSwarm(target, 0)
	if target != "_history" {
		s.events.PublishSwarm("_history", 0)
	}
}

func (s *Server) localHostLabel() string {
	if s == nil {
		return ""
	}
	return strings.TrimSpace(s.cfg.HostLabel)
}

func (s *Server) localHostKind() string {
	if s == nil {
		return ""
	}
	return strings.TrimSpace(s.cfg.HostKind)
}

func (s *Server) annotateLocalSwarmSummary(item *swarmListSummary, hasHistory bool) {
	host := s.localHostLabel()
	if host == "" && !hasHistory {
		return
	}
	item.IsLocal = true
	item.OriginHost = host
	item.OriginHostKind = s.localHostKind()
}

func (s *Server) annotateLocalSwarmDetail(response map[string]any) {
	if response == nil {
		return
	}
	host := s.localHostLabel()
	hasHistory := s.getSharedHistory() != nil
	if host == "" && !hasHistory {
		return
	}
	kind := s.localHostKind()
	response["is_local"] = true
	if host != "" {
		response["origin_host"] = host
	}
	if kind != "" {
		response["origin_host_kind"] = kind
	}
	if proj, ok := response["swarm"].(*uiSwarmSnapshot); ok && proj != nil {
		proj.IsLocal = true
		proj.OriginHost = host
		proj.OriginHostKind = kind
	}
}

// BuildSharedSwarmSummaryJSON encodes a local SwarmSummary for cross-machine
// replication, stripping local conversation handles.
func BuildSharedSwarmSummaryJSON(sum swarm.SwarmSummary, bbCount int) ([]byte, error) {
	sum.CoordinatorConvID = ""
	item := swarmListSummary{
		SwarmSummary:       sum,
		EffectiveTaskCount: sum.EffectiveTaskCount,
		SkippedTasks:       sum.SkippedTasks,
		ActiveTasks:        sum.ActiveTasks,
		BlockedTasks:       sum.BlockedTasks,
		FailedTasks:        sum.FailedTasks,
		IssueCount:         sum.IssueCount,
		BlackboardCount:    bbCount,
		Archived:           sum.Archived,
		Paused:             sum.Paused,
		TaskBuckets:        sum.TaskBuckets,
	}
	return json.Marshal(item)
}

// BuildSharedSwarmUISnapshotJSON encodes a compact ?view=ui detail payload for
// cross-machine lazy loading, stripping local conversation IDs so remote viewers
// never receive local harness handles.
func BuildSharedSwarmUISnapshotJSON(m *swarm.Manager, snap *swarm.SwarmSnapshot, bbCount int) ([]byte, error) {
	if m == nil || snap == nil {
		return nil, errors.New("swarm snapshot unavailable")
	}
	resp := buildSwarmDetailResponse(m, snap, nil, swarmViewUI, bbCount)
	if proj, ok := resp["swarm"].(*uiSwarmSnapshot); ok && proj != nil {
		proj.CoordinatorConvID = ""
		proj.SupervisorConvID = ""
		for _, mem := range proj.Members {
			if mem != nil {
				mem.ConversationID = ""
			}
		}
	}
	return json.Marshal(resp)
}

func remoteRunToListSummary(run SharedHistoryRun) swarmListSummary {
	var item swarmListSummary
	if len(run.SummaryJSON) > 0 {
		_ = json.Unmarshal(run.SummaryJSON, &item)
	}
	if item.SwarmID == "" {
		item.SwarmID = run.SwarmID
	}
	if item.Title == "" {
		item.Title = run.Title
	}
	if item.Status == "" {
		item.Status = run.Status
	}
	if item.ParentSwarmID == "" {
		item.ParentSwarmID = run.ParentSwarmID
	}
	if item.BoardSeq < run.BoardSeq {
		item.BoardSeq = run.BoardSeq
	}
	if item.CreatedAt.IsZero() {
		item.CreatedAt = run.CreatedAt
	}
	if run.UpdatedAt.After(item.UpdatedAt) {
		item.UpdatedAt = run.UpdatedAt
	}
	item.Archived = run.Archived
	item.Paused = run.Paused
	item.CoordinatorConvID = ""
	item.IsRemote = true
	item.IsLocal = false
	item.OriginHost = strings.TrimSpace(run.OriginHost)
	item.OriginPeer = strings.TrimSpace(run.OriginPeer)
	item.OriginHostKind = strings.TrimSpace(run.OriginHostKind)
	item.HistorySource = strings.TrimSpace(run.HistorySource)
	if !run.SyncedAt.IsZero() {
		item.SyncedAt = run.SyncedAt.UTC().Format(time.RFC3339)
	}
	item.SnapshotCached = run.SnapshotCached
	item.RemoteSnapshotAvailable = run.RemoteSnapshotAvailable || run.SnapshotCached
	if item.EffectiveTaskCount == 0 && item.TaskCount > 0 {
		item.EffectiveTaskCount = item.TaskCount
	}
	return item
}

func sortSwarmListSummaries(items []swarmListSummary) {
	slices.SortStableFunc(items, func(a, b swarmListSummary) int {
		if !a.UpdatedAt.Equal(b.UpdatedAt) {
			if a.UpdatedAt.After(b.UpdatedAt) {
				return -1
			}
			return 1
		}
		return cmp.Compare(b.SwarmID, a.SwarmID)
	})
}

func annotateRemoteDetailMap(resp map[string]any, snap SharedHistorySnapshot) map[string]any {
	if resp == nil {
		resp = make(map[string]any)
	}
	syncedAt := ""
	if !snap.SyncedAt.IsZero() {
		syncedAt = snap.SyncedAt.UTC().Format(time.RFC3339)
	}
	apply := func(m map[string]any) {
		m["is_remote"] = true
		m["is_local"] = false
		m["read_only"] = true
		if snap.OriginHost != "" {
			m["origin_host"] = snap.OriginHost
		}
		if snap.OriginPeer != "" {
			m["origin_peer"] = snap.OriginPeer
		}
		if snap.OriginHostKind != "" {
			m["origin_host_kind"] = snap.OriginHostKind
		}
		if snap.Source != "" {
			m["history_source"] = snap.Source
		}
		if syncedAt != "" {
			m["synced_at"] = syncedAt
		}
		m["snapshot_cached"] = true
	}
	apply(resp)
	resp["view"] = swarmViewUI
	if sw, ok := resp["swarm"].(map[string]any); ok && sw != nil {
		apply(sw)
		sw["coordinator_conversation_id"] = ""
		sw["supervisor_conversation_id"] = ""
		if members, ok := sw["members"].(map[string]any); ok {
			for _, rawMem := range members {
				if mem, ok := rawMem.(map[string]any); ok && mem != nil {
					mem["conversation_id"] = ""
				}
			}
		}
	}
	return resp
}

func (s *Server) isOperatorRequest(r *http.Request) bool {
	_, scoped := execContextFromRequest(r)
	return !scoped
}

func (s *Server) rejectIfRemoteSwarm(w http.ResponseWriter, r *http.Request, id string) bool {
	if !s.isOperatorRequest(r) || strings.TrimSpace(id) == "" {
		return false
	}
	sh := s.getSharedHistory()
	if sh == nil {
		return false
	}
	run, ok := sh.HasRun(id)
	if !ok {
		return false
	}
	host := strings.TrimSpace(run.OriginHost)
	if host == "" {
		host = "another machine"
	}
	writeErr(w, http.StatusForbidden, fmt.Sprintf("This run lives on %s and is read-only here.", host))
	return true
}

func (s *Server) triggerSharedHistoryRefresh(sh SharedHistoryProvider, force bool, wait time.Duration) SharedHistoryStatus {
	done := make(chan SharedHistoryStatus, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		st := sh.RefreshIndex(ctx, force)
		s.invalidateSwarmListCache()
		done <- st
	}()
	if wait <= 0 {
		return sh.Status()
	}
	select {
	case st := <-done:
		return st
	case <-time.After(wait):
		st := sh.Status()
		st.Syncing = true
		return st
	}
}

func (s *Server) loadRemoteSwarmDetail(ctx context.Context, sh SharedHistoryProvider, id string, wantFresh bool) (map[string]any, SharedHistorySnapshot, int, string) {
	snap, err := sh.GetSnapshot(ctx, id, wantFresh)
	if err != nil {
		if errors.Is(err, ErrSharedHistoryUnavailable) {
			return nil, SharedHistorySnapshot{}, http.StatusServiceUnavailable, err.Error()
		}
		if errors.Is(err, ErrSharedHistoryNotFound) {
			return nil, SharedHistorySnapshot{}, http.StatusNotFound, "swarm not found"
		}
		return nil, SharedHistorySnapshot{}, http.StatusBadGateway, err.Error()
	}
	var resp map[string]any
	if err := json.Unmarshal(snap.PayloadJSON, &resp); err != nil || resp == nil {
		return nil, SharedHistorySnapshot{}, http.StatusBadGateway, "corrupt remote swarm snapshot"
	}
	return annotateRemoteDetailMap(resp, snap), snap, http.StatusOK, ""
}

func (s *Server) tryServeRemoteSwarm(w http.ResponseWriter, r *http.Request, id string) bool {
	if !s.isOperatorRequest(r) {
		return false
	}
	sh := s.getSharedHistory()
	if sh == nil {
		return false
	}
	wantFresh := queryBool(r.URL.Query(), "refresh")
	if _, hasRun := sh.HasRun(id); !hasRun {
		if _, cached := sh.GetCachedSnapshot(id); !cached {
			return false
		}
	}
	resp, _, status, msg := s.loadRemoteSwarmDetail(r.Context(), sh, id, wantFresh)
	if status != http.StatusOK {
		writeErr(w, status, msg)
		return true
	}
	writeJSONCompressed(w, r, http.StatusOK, resp, true)
	return true
}

func (s *Server) tryServeRemoteSwarmSubitem(w http.ResponseWriter, r *http.Request, id, mapKey, itemKey, respKey, notFoundMsg string) bool {
	if !s.isOperatorRequest(r) {
		return false
	}
	sh := s.getSharedHistory()
	if sh == nil {
		return false
	}
	if _, hasRun := sh.HasRun(id); !hasRun {
		if _, cached := sh.GetCachedSnapshot(id); !cached {
			return false
		}
	}
	resp, _, status, msg := s.loadRemoteSwarmDetail(r.Context(), sh, id, false)
	if status != http.StatusOK {
		writeErr(w, status, msg)
		return true
	}
	sw, _ := resp["swarm"].(map[string]any)
	coll, _ := sw[mapKey].(map[string]any)
	val, ok := coll[itemKey]
	if !ok {
		val, ok = coll[strings.TrimSpace(itemKey)]
	}
	if !ok || val == nil {
		writeErr(w, http.StatusNotFound, notFoundMsg)
		return true
	}
	writeJSONCompressed(w, r, http.StatusOK, map[string]any{respKey: val, "is_remote": true}, true)
	return true
}

func (s *Server) tryServeRemoteSwarmDetails(w http.ResponseWriter, r *http.Request, id string) bool {
	if !s.isOperatorRequest(r) {
		return false
	}
	sh := s.getSharedHistory()
	if sh == nil {
		return false
	}
	if _, hasRun := sh.HasRun(id); !hasRun {
		return false
	}
	var l0Hash string
	if snap, ok := sh.GetCachedSnapshot(id); ok {
		var resp map[string]any
		if json.Unmarshal(snap.PayloadJSON, &resp) == nil {
			if sw, ok := resp["swarm"].(map[string]any); ok {
				l0Hash, _ = sw["constitutional_l0_hash"].(string)
			}
		}
	}
	writeJSONCompressed(w, r, http.StatusOK, map[string]any{
		"swarm_id":               id,
		"seeded_blackboard":      []any{},
		"constitutional_l0":      "",
		"constitutional_l0_hash": l0Hash,
		"steering_directives":    []any{},
		"is_remote":              true,
	}, true)
	return true
}

func (s *Server) buildRemoteSwarmTree(sh SharedHistoryProvider, id string) (*swarm.SwarmTreeNode, bool) {
	byID := make(map[string]swarm.SwarmSummary)
	if s.cfg.Swarms != nil {
		for _, sum := range s.cfg.Swarms.ListSwarmSummaries() {
			byID[sum.SwarmID] = sum
		}
	}
	for _, run := range sh.ListSummaries() {
		if _, exists := byID[run.SwarmID]; exists {
			continue
		}
		byID[run.SwarmID] = remoteRunToListSummary(run).SwarmSummary
	}
	if _, exists := byID[id]; !exists {
		return nil, false
	}
	childrenByParent := make(map[string][]string)
	for sid, sum := range byID {
		if p := strings.TrimSpace(sum.ParentSwarmID); p != "" {
			childrenByParent[p] = append(childrenByParent[p], sid)
		}
	}
	for p := range childrenByParent {
		slices.Sort(childrenByParent[p])
	}
	visited := make(map[string]bool)
	var build func(curID string) *swarm.SwarmTreeNode
	build = func(curID string) *swarm.SwarmTreeNode {
		if visited[curID] {
			return nil
		}
		visited[curID] = true
		sum, ok := byID[curID]
		if !ok {
			return nil
		}
		node := &swarm.SwarmTreeNode{
			Summary: sum,
			Lineage: &swarm.SwarmLineage{
				ParentSwarmID:  sum.ParentSwarmID,
				ParentTaskName: sum.ParentTaskName,
				Depth:          sum.Depth,
				ChildSwarmIDs:  childrenByParent[curID],
			},
		}
		for _, cid := range childrenByParent[curID] {
			if ch := build(cid); ch != nil {
				node.Children = append(node.Children, ch)
			}
		}
		return node
	}
	return build(id), true
}

func (s *Server) handleGetSwarmTree(w http.ResponseWriter, r *http.Request) {
	swarms, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	id := r.PathValue("id")
	if tree, err := swarms.BuildSwarmTreeSummary(id); err == nil {
		writeJSON(w, http.StatusOK, tree)
		return
	} else if s.isOperatorRequest(r) {
		if sh := s.getSharedHistory(); sh != nil {
			if tree, found := s.buildRemoteSwarmTree(sh, id); found {
				writeJSON(w, http.StatusOK, tree)
				return
			}
		}
		logIfDiskError("swarm_tree", err)
		writeErr(w, statusForSwarmErr(err, http.StatusNotFound), err.Error())
		return
	} else {
		logIfDiskError("swarm_tree", err)
		writeErr(w, statusForSwarmErr(err, http.StatusNotFound), err.Error())
	}
}

func (s *Server) hasRemoteSwarmRun(r *http.Request, id string) (SharedHistoryRun, bool) {
	if !s.isOperatorRequest(r) {
		return SharedHistoryRun{}, false
	}
	sh := s.getSharedHistory()
	if sh == nil {
		return SharedHistoryRun{}, false
	}
	return sh.HasRun(id)
}
