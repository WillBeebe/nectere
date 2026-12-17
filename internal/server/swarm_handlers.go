package server

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
)

func (s *Server) handleOutcomePatch(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if _, restricted := execContextFromRequest(r); restricted {
		writeErr(w, http.StatusForbidden, "patch inspection requires operator access")
		return
	}
	m, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	q := r.URL.Query()
	gen, gerr := strconv.ParseUint(q.Get("generation"), 10, 64)
	offset, oerr := strconv.ParseUint(firstNonEmpty(q.Get("offset"), "0"), 10, 64)
	if gerr != nil || gen == 0 || oerr != nil || q.Get("task") == "" || len(q.Get("ref")) != 64 || len(q.Get("report_ref")) != 64 {
		writeErr(w, http.StatusBadRequest, "provide task, generation, report_ref, ref and an optional byte offset")
		return
	}
	page, err := m.OutcomePatch(r.PathValue("id"), q.Get("task"), gen, q.Get("report_ref"), q.Get("ref"), offset)
	switch {
	case errors.Is(err, swarm.ErrOutcomePatchText):
		writeErr(w, http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, swarm.ErrOutcomePatchOffset):
		writeErr(w, http.StatusRequestedRangeNotSatisfiable, err.Error())
	case err != nil:
		writeErr(w, http.StatusConflict, "patch is unavailable for the current handoff, refresh the outcome")
	default:
		writeJSON(w, http.StatusOK, page)
	}
}

type swarmListSummary struct {
	swarm.SwarmSummary
	EffectiveTaskCount int      `json:"effective_task_count"`
	SkippedTasks       int      `json:"skipped_tasks"`
	ActiveTasks        int      `json:"active_tasks"`
	BlockedTasks       int      `json:"blocked_tasks"`
	FailedTasks        int      `json:"failed_tasks"`
	IssueCount         int      `json:"issue_count"`
	BlackboardCount    int      `json:"blackboard_count"`
	Archived           bool     `json:"archived"`
	Paused             bool     `json:"paused"`
	TaskBuckets        []string `json:"task_buckets,omitempty"`
}

func (s *Server) swarmBlackboardCount(m *swarm.Manager, swarmID string) int {
	if m == nil || strings.TrimSpace(swarmID) == "" {
		return 0
	}
	entries, err := m.QueryBlackboard(swarm.QueryBlackboardRequest{SwarmID: swarmID})
	if err != nil {
		logIfDiskError("swarm_blackboard_count", err)
		return 0
	}
	return len(entries)
}

func extractBlackboardEntry(sc any) (*swarm.BlackboardEntry, bool) {
	switch v := sc.(type) {
	case *swarm.BlackboardEntry:
		if v != nil {
			return v, true
		}
	case swarm.BlackboardEntry:
		cp := v
		return &cp, true
	case map[string]any:
		if raw, ok := v["entry"]; ok {
			return extractBlackboardEntry(raw)
		}
	}
	return nil, false
}

func (s *Server) broadcastSwarmImmediate(swarmID string, snap *swarm.SwarmSnapshot, action string) {
	if s == nil || s.events == nil || swarmID == "" || s.events.ActiveCount() == 0 {
		return
	}
	var boardSeq uint64
	if snap != nil {
		boardSeq = snap.BoardSeq
	}
	s.events.publish(ssePendingKey{event: "swarm", target: swarmID, action: action}, sseEvent{
		Event:     "swarm",
		Target:    swarmID,
		Action:    action,
		BoardSeq:  boardSeq,
		Immediate: true,
	})
}

// Keep detail, follow-chat and mutation responses on the exact same detached
// snapshot. Scoped member credentials never receive operator-only metadata.
func swarmOutcomeResponse(m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request) map[string]any {
	return swarmOutcomeResponseWithStats(m, snap, swarm.ComputeEffectiveTaskStats(snap), r)
}

func swarmOutcomeResponseWithStats(m *swarm.Manager, snap *swarm.SwarmSnapshot, stats swarm.EffectiveTaskStats, r *http.Request) map[string]any {
	operator := ""
	if _, scoped := execContextFromRequest(r); !scoped && r != nil && snap != nil {
		if conv := r.PathValue("convId"); conv == "" || conv == snap.CoordinatorConvID {
			operator = snap.CoordinatorConvID
		}
	}
	response := map[string]any{
		"swarm":           snap,
		"effective_stats": stats,
		"outcome":         m.OutcomeForCaller(snap, stats, operator),
	}
	if operator != "" {
		if routing := swarm.RoutingSummary(m, snap); routing != nil {
			response["routing"] = routing
		}
	}
	return response
}

func (s *Server) finishTaskSurgeryResponse(m *swarm.Manager, swarmID string, task *swarm.TaskRecord, action string, r *http.Request) map[string]any {
	updated, _ := m.GetSwarm(swarmID)
	ready, _ := m.ReadyTasks(swarmID)
	s.broadcastSwarmImmediate(swarmID, updated, action)
	response := swarmOutcomeResponse(m, updated, r)
	response["task"] = task
	response["ready_tasks"] = ready
	response["orphan_hints"] = nonNilSlice(swarm.DetectOrphanTaskHints(updated))
	return response
}

func (s *Server) requireSwarmReadOnly(w http.ResponseWriter, id string) (*swarm.Manager, *swarm.SwarmSnapshot, bool) {
	swarms, ok := s.requireSwarms(w)
	if !ok {
		return nil, nil, false
	}
	snap, ok := swarms.GetSwarmReadOnly(id)
	if !ok || snap == nil {
		writeErr(w, http.StatusNotFound, "swarm not found")
		return nil, nil, false
	}
	return swarms, snap, true
}

func (s *Server) invalidateSwarmSnapshotCache(swarmID string) {
	if s != nil && s.snapshotCache != nil {
		s.snapshotCache.invalidate(swarmID)
	}
}

func (s *Server) clearSwarmSnapshotCache() {
	if s != nil && s.snapshotCache != nil {
		s.snapshotCache.clear()
	}
}

func (s *Server) handleGetSwarm(w http.ResponseWriter, r *http.Request) {
	m, snap, ok := s.requireSwarmReadOnly(w, r.PathValue("id"))
	if !ok {
		return
	}
	view := parseSwarmView(r.URL.Query().Get("view"))
	_, scoped := execContextFromRequest(r)
	operator := !scoped
	bbCount := s.swarmBlackboardCount(m, snap.SwarmID)

	cache := s.snapshotCache
	var invEpoch uint64
	if cache != nil {
		invEpoch = cache.epochFor(snap.SwarmID)
	}
	key := makeSwarmSnapshotCacheKey(snap, view, operator, bbCount, invEpoch)
	etag := key.etag()

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("ETag", etag)
	w.Header().Set("Vary", "Accept-Encoding")
	if matchesETag(r, etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}

	var entry *cachedSwarmPayload
	if cache != nil {
		entry = cache.get(key)
	}
	if entry == nil {
		response := buildSwarmDetailResponse(m, snap, r, view, bbCount)
		raw, err := json.Marshal(response)
		if err != nil {
			log.Printf("[nectere/error] marshal_swarm swarm=%s view=%q err=%v", snap.SwarmID, view, err)
			w.Header().Del("ETag")
			w.Header().Del("Vary")
			writeErr(w, http.StatusInternalServerError, "failed to encode swarm")
			return
		}
		entry = &cachedSwarmPayload{raw: raw, etag: etag}
		if cache != nil {
			entry = cache.put(key, entry)
		}
	}
	writeEncodedJSONBytes(w, r, http.StatusOK, entry.raw, entry.gzipBytes)
}

func (s *Server) handleGetSwarmTask(w http.ResponseWriter, r *http.Request) {
	_, snap, ok := s.requireSwarmReadOnly(w, r.PathValue("id"))
	if !ok {
		return
	}
	task, exists := snap.Tasks[r.PathValue("task")]
	if !exists || task == nil {
		writeErr(w, http.StatusNotFound, "task not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"task": task})
}

func (s *Server) requireSwarmMember(w http.ResponseWriter, r *http.Request) *swarm.MemberRecord {
	_, snap, ok := s.requireSwarmReadOnly(w, r.PathValue("id"))
	if !ok {
		return nil
	}
	member := snap.Members[r.PathValue("name")]
	if member == nil {
		writeErr(w, http.StatusNotFound, "member not found")
	}
	return member
}

func (s *Server) handleGetSwarmMember(w http.ResponseWriter, r *http.Request) {
	if member := s.requireSwarmMember(w, r); member != nil {
		writeJSON(w, http.StatusOK, map[string]any{"member": member})
	}
}

func (s *Server) handleGetSwarmMemberPinReplay(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if member := s.requireSwarmMember(w, r); member != nil {
		writeJSON(w, http.StatusOK, map[string]string{
			"public_id": member.PublicID,
			"status":    swarm.ReplayMemberPinDecision(member.PinDecision),
		})
	}
}

func (s *Server) handleGetSwarmBoard(w http.ResponseWriter, r *http.Request) {
	swarms, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	res, err := s.querySwarmBoard(swarms, nil, r)
	if err != nil {
		writeErr(w, statusForSwarmErr(err, http.StatusBadRequest), err.Error())
		return
	}
	writeJSONCompressed(w, r, http.StatusOK, res, false)
}

func (s *Server) handleListSwarms(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSONCompressed(w, r, http.StatusOK, map[string]any{"swarms": []swarmListSummary{}}, true)
		return
	}
	if queryBool(r.URL.Query(), "full") {
		writeJSONCompressed(w, r, http.StatusOK, map[string]any{"swarms": s.cfg.Swarms.ListSwarms()}, true)
		return
	}
	raw := s.cfg.Swarms.ListSwarmSummaries()
	out := make([]swarmListSummary, 0, len(raw))
	for _, sum := range raw {
		item := swarmListSummary{
			SwarmSummary:       sum,
			EffectiveTaskCount: sum.EffectiveTaskCount,
			SkippedTasks:       sum.SkippedTasks,
			ActiveTasks:        sum.ActiveTasks,
			BlockedTasks:       sum.BlockedTasks,
			FailedTasks:        sum.FailedTasks,
			IssueCount:         sum.IssueCount,
			Archived:           sum.Archived,
			Paused:             sum.Paused,
			TaskBuckets:        sum.TaskBuckets,
		}
		if sum.Status == swarm.SwarmStatusActive && !item.Archived {
			item.BlackboardCount = s.swarmBlackboardCount(s.cfg.Swarms, sum.SwarmID)
		}
		out = append(out, item)
	}
	writeJSONCompressed(w, r, http.StatusOK, map[string]any{"swarms": out}, true)
}

func (s *Server) handleSwarmStats(w http.ResponseWriter, r *http.Request) {
	swarms, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	id := r.PathValue("id")
	stats, err := swarms.SwarmStoreStats(id)
	if err != nil {
		logIfDiskError("swarm_store_stats", err)
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	resp := map[string]any{"swarm_id": id, "store_stats": stats}
	if disc, discErr := swarms.DiscoverSwarmGoal(id); discErr == nil {
		resp["discovery"] = disc
	} else {
		logIfDiskError("discover_swarm_goal", discErr)
		resp["discovery_error"] = discErr.Error()
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleSwarmByConversation(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeErr(w, http.StatusNotFound, "swarm manager unavailable")
		return
	}
	convID := r.PathValue("convId")
	snap, member, ok := s.cfg.Swarms.ResolveByConversation(convID)
	if !ok {
		writeErr(w, http.StatusNotFound, "no swarm linked to conversation")
		return
	}
	ready, _ := s.cfg.Swarms.ReadyTasks(snap.SwarmID)
	memberships := s.cfg.Swarms.MembershipsForConversation(convID)
	if len(memberships) == 0 {
		memberships = s.cfg.Swarms.AllMembershipsForConversation(convID)
	}
	response := swarmOutcomeResponse(s.cfg.Swarms, snap, r)
	response["member"] = member
	response["ready_tasks"] = ready
	response["memberships"] = memberships
	response["orphan_hints"] = nonNilSlice(swarm.DetectOrphanTaskHints(snap))
	response["blackboard_count"] = s.swarmBlackboardCount(s.cfg.Swarms, snap.SwarmID)
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) querySwarmBoard(m *swarm.Manager, _ *swarm.SwarmSnapshot, r *http.Request) (any, error) {
	q := r.URL.Query()
	since, _ := strconv.ParseUint(strings.TrimSpace(q.Get("since")), 10, 64)
	limit := 200
	if n, ok := parseOptPosInt(q.Get("limit")); ok {
		limit = n
	}
	tail, unreadFalse := queryBool(q, "tail"), false
	var kinds []string
	if k := strings.TrimSpace(q.Get("kind")); k != "" {
		kinds = []string{k}
	}
	return m.ReadBoardWithOptions(swarm.ReadBoardOptions{
		SwarmID: r.PathValue("id"), SinceSeq: since, SinceSeqExplicit: true,
		UnreadOnly: &unreadFalse, Tail: &tail,
		Author: q.Get("author"), TaskName: q.Get("task"), AccordGateID: q.Get("accord"),
		Channel: q.Get("channel"), ThreadID: q.Get("thread_id"), Intent: q.Get("intent"),
		Kinds: kinds, Format: "full", Limit: limit,
	})
}

func (s *Server) querySwarmBlackboard(m *swarm.Manager, _ *swarm.SwarmSnapshot, r *http.Request) (any, error) {
	id, q := r.PathValue("id"), r.URL.Query()
	req := swarm.QueryBlackboardRequest{SwarmID: id, Kind: q.Get("kind"), Domain: q.Get("domain"), Status: q.Get("status"), FilePrefix: queryFirst(q, "file", "file_prefix")}
	req.SinceSeq, _ = strconv.ParseUint(strings.TrimSpace(q.Get("since_seq")), 10, 64)
	if n, ok := parseOptPosInt(q.Get("limit")); ok {
		req.Limit = n
	}
	if strings.TrimSpace(q.Get("include_ancestors")) != "" {
		b := queryBool(q, "include_ancestors")
		req.IncludeAncestors = &b
	}
	entries, err := m.QueryBlackboard(req)
	if err != nil {
		return nil, err
	}
	return map[string]any{"swarm_id": id, "entries": nonNilSlice(entries)}, nil
}

func (s *Server) handleMCPCall(w http.ResponseWriter, r *http.Request) {
	if s.cfg.MCP == nil {
		writeErr(w, http.StatusServiceUnavailable, "MCP executor unavailable")
		return
	}
	var req struct {
		Name      string         `json:"name"`
		Arguments map[string]any `json:"arguments"`
	}
	if !s.decodeBody(w, r, &req, "") {
		return
	}
	if ec, ok := execContextFromRequest(r); ok && ec.Claims.Role == swarm.FariTaskRole && mcp.NormalizeToolName(req.Name) != "nex_fari" {
		writeErr(w, http.StatusForbidden, "remote task permits only nex_fari")
		return
	}
	if req.Name == mcp.DashboardLinkTool {
		writeJSON(w, http.StatusOK, s.dashboardLink(r, req.Arguments))
		return
	}
	boundArgs, bindErr := bindExecTokenToMCPArgs(r, req.Arguments)
	if bindErr != "" {
		writeErr(w, http.StatusForbidden, bindErr)
		return
	}
	start := time.Now()
	execCtx := r.Context()
	if s.isSidecarHeaderAuth(r) {
		execCtx = mcp.WithSidecarTokenAuth(execCtx)
		execCtx = mcp.WithBridgeSession(execCtx, r.Header.Get(mcp.HeaderBridgeSession))
	}
	res := s.cfg.MCP.Execute(execCtx, req.Name, boundArgs)
	dur := time.Since(start)
	if res.IsError {
		errMsg, kind := firstMCPText(res), "mcp_error"
		if isHMACRejectionText(errMsg) {
			kind = "hmac_rejected"
		} else if isDiskErrorText(errMsg) {
			kind = "disk_error"
		}
		log.Printf("[nectere/error] %s tool=%s duration_ms=%d error=%q", kind, req.Name, dur.Milliseconds(), errMsg)
	}
	if dur > slowRPCLatencyThreshold {
		log.Printf("[nectere/rpc] slow_mcp tool=%s is_error=%v duration_ms=%d", req.Name, res.IsError, dur.Milliseconds())
	}
	if !res.IsError {
		normTool := mcp.NormalizeToolName(req.Name)
		if normTool == "nex_blackboard_put" || normTool == "nex_external_effect" || normTool == "nex_proof_export" {
			sid, _ := boundArgs["swarm_id"].(string)
			sid = strings.TrimSpace(sid)
			if sid == "" && normTool == "nex_blackboard_put" {
				if entry, hasEntry := extractBlackboardEntry(res.StructuredContent); hasEntry {
					sid = strings.TrimSpace(entry.SwarmID)
				}
			}
			if normTool == "nex_proof_export" && (sid == "" || boundArgs["recursive"] == true) {
				s.clearSwarmSnapshotCache()
			} else if sid != "" {
				s.invalidateSwarmSnapshotCache(sid)
			}
		}
		if s.events.ActiveCount() > 0 {
			if boundArgs["set_ui_prefs"] != nil {
				prefs := s.currentUIPrefs()
				if p, ok := res.Meta["ui_prefs"].(mcp.UIPrefs); ok {
					prefs = p
				} else if p, ok := res.Meta["ui_prefs"].(*mcp.UIPrefs); ok && p != nil {
					prefs = *p
				}
				s.events.PublishPrefs(prefs)
			}
			if normTool == "nex_blackboard_put" {
				entry, hasEntry := extractBlackboardEntry(res.StructuredContent)
				swarmID := ""
				if hasEntry {
					swarmID = strings.TrimSpace(entry.SwarmID)
				}
				if swarmID == "" {
					swarmID, _ = boundArgs["swarm_id"].(string)
					swarmID = strings.TrimSpace(swarmID)
				}
				if swarmID != "" {
					var evEntry any
					if hasEntry {
						evEntry = entry
					}
					s.events.PublishBlackboard(swarmID, s.swarmBlackboardCount(s.cfg.Swarms, swarmID), evEntry)
				}
			}
		}
	}
	writeJSON(w, http.StatusOK, res)
}
