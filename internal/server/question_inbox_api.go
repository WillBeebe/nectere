package server

import (
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
)

const (
	defaultMeshTurn1Fanout = 16
	maxMeshTurn1Fanout     = 64
	maxInboxRequestIDLen   = 160
	maxInboxListLimit      = 1000
)

type answerInboxQuestionBody struct {
	swarm.AnswerQuestionAndWeaveRequest
	Revision string `json:"revision,omitempty"`
}

type registerWaitForSwarmsBody struct {
	WaitForSwarmIDs []string `json:"wait_for_swarm_ids"`
}

func isValidInboxMutationOrigin(r *http.Request) bool {
	if r == nil {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")), "cross-site") {
		return false
	}
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return true
	}
	if !isLoopbackOrigin(origin) {
		return false
	}
	if host := strings.TrimSpace(r.Host); host != "" {
		scheme := "http://"
		if r.TLS != nil {
			scheme = "https://"
		}
		if !strings.EqualFold(origin, scheme+host) {
			return false
		}
	}
	return true
}

func (s *Server) authenticateInboxMutation(w http.ResponseWriter, r *http.Request) (string, bool) {
	if _, scoped := execContextFromRequest(r); scoped {
		writeErr(w, http.StatusForbidden, "human authorization required")
		return "", false
	}
	if strings.TrimSpace(r.Header.Get(execauth.HeaderExecToken)) != "" {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return "", false
	}
	if !isValidInboxMutationOrigin(r) {
		writeErr(w, http.StatusForbidden, "cross-origin request forbidden")
		return "", false
	}
	if vc, ok := mcpConvFromRequest(r); ok && strings.TrimSpace(vc.ConvID) != "" {
		return strings.TrimSpace(vc.ConvID), true
	}
	hConv := strings.TrimSpace(r.Header.Get(HeaderConvID))
	hConvSig := strings.TrimSpace(r.Header.Get(HeaderConvSig))
	hasConvHeaders := hConv != "" || hConvSig != "" ||
		len(r.Header.Values(HeaderConvID)) > 0 ||
		len(r.Header.Values(HeaderConvSig)) > 0
	hasMemberHeaders := strings.TrimSpace(r.Header.Get("X-Nectere-Swarm-ID")) != "" ||
		strings.TrimSpace(r.Header.Get("X-Nectere-Member")) != "" ||
		strings.TrimSpace(r.Header.Get("X-Nectere-Member-Sig")) != "" ||
		len(r.Header.Values("X-Nectere-Swarm-ID")) > 0 ||
		len(r.Header.Values("X-Nectere-Member")) > 0 ||
		len(r.Header.Values("X-Nectere-Member-Sig")) > 0
	if hasMemberHeaders {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return "", false
	}
	if !hasConvHeaders {
		return "", true
	}
	if !s.isSidecarHeaderAuth(r) || hConv == "" || hConvSig == "" ||
		len(r.Header.Values(HeaderConvID)) != 1 || len(r.Header.Values(HeaderConvSig)) != 1 ||
		strings.ContainsAny(hConv, "\r\n\x00") || !s.verifyMCPConvHeaderSig(hConv, hConvSig) {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return "", false
	}
	return hConv, true
}

func normalizeInboxStatusFilter(raw string) (status string, includeResolved bool, ok bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return "", false, true
	case swarm.UnifiedQuestionStatusUnresolved:
		return swarm.UnifiedQuestionStatusUnresolved, false, true
	case swarm.UnifiedQuestionStatusAnswered:
		return swarm.UnifiedQuestionStatusAnswered, true, true
	case swarm.UnifiedQuestionStatusDismissed:
		return swarm.UnifiedQuestionStatusDismissed, true, true
	case swarm.UnifiedQuestionStatusSuperseded:
		return swarm.UnifiedQuestionStatusSuperseded, true, true
	case "all":
		return "", true, true
	default:
		return "", false, false
	}
}

func isAuthorizedInboxCaller(m *swarm.Manager, swarmID, rootSwarmID, callerConvID string) bool {
	callerConvID = strings.TrimSpace(callerConvID)
	if m == nil || callerConvID == "" {
		return false
	}
	checkSnap := func(sid string) (found, allowed bool) {
		sid = strings.TrimSpace(sid)
		if sid == "" {
			return false, false
		}
		snap, ok := m.GetSwarm(sid)
		if !ok || snap == nil {
			return false, false
		}
		if strings.TrimSpace(snap.CoordinatorConvID) == callerConvID {
			return true, true
		}
		for _, mem := range snap.Members {
			if mem != nil && strings.TrimSpace(mem.ConversationID) == callerConvID {
				return true, lifecycle.CanPerformDagSurgery(mem)
			}
		}
		return true, false
	}
	if found, allowed := checkSnap(swarmID); found {
		return allowed
	}
	if rootSwarmID != "" && rootSwarmID != swarmID {
		if found, allowed := checkSnap(rootSwarmID); found {
			return allowed
		}
	}
	if rec, err := m.SwarmHandoff(strings.TrimSpace(swarmID)); err == nil && rec != nil {
		if found, allowed := checkSnap(rec.RootSwarmID); found {
			return allowed
		}
		if found, allowed := checkSnap(rec.ParentSwarmID); found {
			return allowed
		}
	}
	return false
}

func (s *Server) invalidateSwarmCaches(swarmIDs ...string) {
	s.invalidateSwarmListCache()
	seen := make(map[string]struct{}, len(swarmIDs))
	for _, sid := range swarmIDs {
		sid = strings.TrimSpace(sid)
		if sid == "" {
			continue
		}
		if _, dup := seen[sid]; dup {
			continue
		}
		seen[sid] = struct{}{}
		s.invalidateSwarmSnapshotCache(sid)
	}
}

func (s *Server) handleListInboxQuestions(w http.ResponseWriter, r *http.Request) {
	m, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	q := r.URL.Query()
	statusFilter, statusIncludesResolved, validStatus := normalizeInboxStatusFilter(q.Get("status"))
	if !validStatus {
		writeErr(w, http.StatusBadRequest, fmt.Sprintf("invalid status %q (expected unresolved, answered, dismissed, superseded, or all)", strings.TrimSpace(q.Get("status"))))
		return
	}
	includeAnswered := queryBool(q, "include_answered", "include_resolved") || statusIncludesResolved
	limit := 0
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, "limit must be a non-negative integer")
			return
		}
		if n > maxInboxListLimit {
			n = maxInboxListLimit
		}
		limit = n
	}
	queryLimit := limit
	if statusFilter != "" {
		queryLimit = 0
	}
	items, err := m.ListUnifiedQuestionInbox(swarm.UnifiedQuestionInboxFilter{
		SwarmID:         queryFirst(q, "swarm_id"),
		DedupKey:        queryFirst(q, "dedup_key"),
		IncludeResolved: includeAnswered,
		Limit:           queryLimit,
	})
	if err != nil {
		logIfDiskError("list_inbox_questions", err)
		writeErr(w, statusForSwarmErr(err, http.StatusInternalServerError), err.Error())
		return
	}
	if statusFilter != "" {
		filtered := make([]swarm.UnifiedQuestion, 0, len(items))
		for _, item := range items {
			if item.Status == statusFilter {
				filtered = append(filtered, item)
			}
		}
		items = filtered
	}
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	items = nonNilSlice(items)
	writeJSON(w, http.StatusOK, map[string]any{
		"questions": items,
		"count":     len(items),
	})
}

func (s *Server) handleGetInboxQuestion(w http.ResponseWriter, r *http.Request) {
	m, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeErr(w, http.StatusBadRequest, "question id is required")
		return
	}
	swarmID := queryFirst(r.URL.Query(), "swarm_id")
	item, err := m.GetUnifiedQuestion(swarmID, id)
	if err != nil {
		switch {
		case errors.Is(err, swarm.ErrQuestionNotFound), errors.Is(err, memoria.ErrHandoffNotFound):
			writeErr(w, http.StatusNotFound, err.Error())
		case errors.Is(err, swarm.ErrQuestionRevisionConflict):
			writeErr(w, http.StatusConflict, err.Error())
		default:
			logIfDiskError("get_inbox_question", err)
			writeErr(w, statusForSwarmErr(err, http.StatusInternalServerError), err.Error())
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"question": item})
}

func (s *Server) handleAnswerInboxQuestion(w http.ResponseWriter, r *http.Request) {
	verifiedConv, authOK := s.authenticateInboxMutation(w, r)
	if !authOK {
		return
	}
	m, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	pathID := strings.TrimSpace(r.PathValue("id"))
	if pathID == "" {
		writeErr(w, http.StatusBadRequest, "question id is required")
		return
	}
	var body answerInboxQuestionBody
	if !s.decodeBody(w, r, &body, "") {
		return
	}
	req := body.AnswerQuestionAndWeaveRequest
	req.TrustedBypassRevision = false

	bodyQID := strings.TrimSpace(req.QuestionID)
	if bodyQID != "" && bodyQID != pathID {
		writeErr(w, http.StatusBadRequest, "question_id in body does not match path")
		return
	}
	req.QuestionID = pathID

	querySwarmID := queryFirst(r.URL.Query(), "swarm_id")
	bodySwarmID := strings.TrimSpace(req.SwarmID)
	if querySwarmID != "" && bodySwarmID != "" && querySwarmID != bodySwarmID {
		writeErr(w, http.StatusBadRequest, "swarm_id in body does not match query")
		return
	}
	req.SwarmID = firstNonEmpty(bodySwarmID, querySwarmID)
	req.DedupKey = strings.TrimSpace(req.DedupKey)

	expRev := strings.TrimSpace(req.ExpectedRevision)
	aliasRev := strings.TrimSpace(body.Revision)
	if expRev != "" && aliasRev != "" && expRev != aliasRev {
		writeErr(w, http.StatusBadRequest, "conflicting expected_revision and revision")
		return
	}
	req.ExpectedRevision = firstNonEmpty(expRev, aliasRev)
	if req.ExpectedRevision == "" {
		writeErr(w, http.StatusBadRequest, "expected_revision is required")
		return
	}

	targetStatus := strings.ToLower(strings.TrimSpace(req.Status))
	if targetStatus == "" {
		targetStatus = swarm.UnifiedQuestionStatusAnswered
	}
	if targetStatus != swarm.UnifiedQuestionStatusAnswered && targetStatus != swarm.UnifiedQuestionStatusDismissed {
		writeErr(w, http.StatusBadRequest, fmt.Sprintf("unsupported status %q (expected answered or dismissed)", targetStatus))
		return
	}
	req.Status = targetStatus
	if targetStatus == swarm.UnifiedQuestionStatusAnswered && strings.TrimSpace(req.Answer) == "" && len(req.Answers) == 0 {
		writeErr(w, http.StatusBadRequest, "answer or answers is required")
		return
	}
	if targetStatus == swarm.UnifiedQuestionStatusDismissed && len(req.Answers) > 0 {
		writeErr(w, http.StatusBadRequest, "structured answers are not allowed when dismissing")
		return
	}
	if req.MatchAllByDedupKey && req.DedupKey == "" {
		writeErr(w, http.StatusBadRequest, "match_all_by_dedup_key requires dedup_key")
		return
	}

	req.RequestID = strings.TrimSpace(req.RequestID)
	if len(req.RequestID) > maxInboxRequestIDLen {
		writeErr(w, http.StatusBadRequest, fmt.Sprintf("request_id exceeds %d characters", maxInboxRequestIDLen))
		return
	}
	if req.RequestID == "" {
		req.RequestID = "http:" + rand.Text()
	}

	if verifiedConv != "" {
		if req.MatchAllByDedupKey {
			// Cross-swarm dedup fanout bypasses per-sibling revision checks inside
			// AnswerQuestionAndWeave; restrict it to unscoped sidecar-token operators
			// (matching MCP nex_inbox) to prevent cross-swarm auth bypass and TOCTOU.
			writeErr(w, http.StatusForbidden, "match_all_by_dedup_key requires unscoped operator credentials")
			return
		}
		cur, err := m.GetUnifiedQuestion(req.SwarmID, req.QuestionID)
		if err != nil {
			switch {
			case errors.Is(err, swarm.ErrQuestionNotFound), errors.Is(err, memoria.ErrHandoffNotFound):
				writeErr(w, http.StatusNotFound, err.Error())
			case errors.Is(err, swarm.ErrQuestionRevisionConflict):
				writeErr(w, http.StatusConflict, err.Error())
			default:
				writeErr(w, statusForSwarmErr(err, http.StatusInternalServerError), err.Error())
			}
			return
		}
		if strings.TrimSpace(cur.SwarmID) == "" || !isAuthorizedInboxCaller(m, cur.SwarmID, cur.RootSwarmID, verifiedConv) {
			writeErr(w, http.StatusForbidden, "only coordinator or planner may answer swarm questions")
			return
		}
		// Pin resolved target identifiers so AnswerQuestionAndWeave cannot drift
		// to another swarm or sibling between authorization and ws.mu acquisition.
		req.SwarmID = cur.SwarmID
		if cur.QuestionID != "" {
			req.QuestionID = cur.QuestionID
		}
		req.AnsweredBy = verifiedConv
		req.CoordinatorConvID = verifiedConv
	} else {
		req.AnsweredBy = firstNonEmpty(strings.TrimSpace(req.AnsweredBy), "operator")
		req.CoordinatorConvID = ""
	}

	res, err := m.AnswerQuestionAndWeave(r.Context(), req)
	if err != nil {
		logIfDiskError("answer_inbox_question", err)
		switch {
		case errors.Is(err, swarm.ErrQuestionRevisionConflict),
			errors.Is(err, swarm.ErrQuestionAlreadyAnswered),
			errors.Is(err, memoria.ErrHandoffRevisionConflict):
			payload := map[string]any{
				"error":            err.Error(),
				"conflict":         true,
				"already_answered": errors.Is(err, swarm.ErrQuestionAlreadyAnswered),
			}
			if cur, gErr := m.GetUnifiedQuestion(req.SwarmID, firstNonEmpty(req.QuestionID, req.DedupKey)); gErr == nil && cur != nil {
				payload["current"] = cur
				payload["current_revision"] = cur.Revision
				payload["current_status"] = cur.Status
			}
			writeJSON(w, http.StatusConflict, payload)
		case errors.Is(err, swarm.ErrQuestionNotFound), errors.Is(err, memoria.ErrHandoffNotFound):
			writeErr(w, http.StatusNotFound, err.Error())
		case errors.Is(err, memoria.ErrHandoffInvalid):
			writeErr(w, http.StatusBadRequest, err.Error())
		default:
			writeErr(w, statusForSwarmErr(err, http.StatusBadRequest), err.Error())
		}
		return
	}

	var affected []string
	if res != nil {
		affected = append(affected, res.Question.SwarmID)
		for _, qItem := range res.Questions {
			affected = append(affected, qItem.SwarmID)
		}
		affected = append(affected, res.WovenSwarmIDs...)
		affected = append(affected, res.ContinuationSwarmIDs...)
	}
	s.invalidateSwarmCaches(affected...)
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleListContinuityHandoffs(w http.ResponseWriter, r *http.Request) {
	m, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	swarmID := queryFirst(r.URL.Query(), "swarm_id")
	handoffs, err := m.ListSwarmHandoffs()
	if err != nil {
		logIfDiskError("list_swarm_handoffs", err)
		writeErr(w, statusForSwarmErr(err, http.StatusInternalServerError), err.Error())
		return
	}
	immediate, err := m.ListImmediateFollowUps()
	if err != nil {
		logIfDiskError("list_immediate_followups", err)
		writeErr(w, statusForSwarmErr(err, http.StatusInternalServerError), err.Error())
		return
	}
	weaving, err := m.ListWeavingFollowUps()
	if err != nil {
		logIfDiskError("list_weaving_followups", err)
		writeErr(w, statusForSwarmErr(err, http.StatusInternalServerError), err.Error())
		return
	}
	waiting := m.ListWaitingSwarms()
	if swarmID != "" {
		fHandoffs := make([]*memoria.SwarmHandoffRecord, 0, len(handoffs))
		for _, h := range handoffs {
			if h != nil && h.SwarmID == swarmID {
				fHandoffs = append(fHandoffs, h)
			}
		}
		handoffs = fHandoffs
		fImmediate := make([]memoria.SwarmFollowUpView, 0, len(immediate))
		for _, v := range immediate {
			if v.SwarmID == swarmID {
				fImmediate = append(fImmediate, v)
			}
		}
		immediate = fImmediate
		fWeaving := make([]memoria.SwarmFollowUpView, 0, len(weaving))
		for _, v := range weaving {
			if v.SwarmID == swarmID {
				fWeaving = append(fWeaving, v)
			}
		}
		weaving = fWeaving
		fWaiting := make([]*swarm.WaitForSwarmState, 0, len(waiting))
		for _, ws := range waiting {
			if ws != nil && ws.SwarmID == swarmID {
				fWaiting = append(fWaiting, ws)
			}
		}
		waiting = fWaiting
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"handoffs":             nonNilSlice(handoffs),
		"waiting_swarms":       nonNilSlice(waiting),
		"immediate_follow_ups": nonNilSlice(immediate),
		"weaving_follow_ups":   nonNilSlice(weaving),
	})
}

func validateWaitForSwarmIDs(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, errors.New("wait_for_swarm_ids must contain at least one swarm id")
	}
	cleaned := make([]string, 0, len(raw))
	for _, entry := range raw {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			return nil, errors.New("wait_for_swarm_ids cannot contain empty entries")
		}
		if strings.IndexFunc(trimmed, func(r rune) bool { return unicode.IsSpace(r) || r < 0x20 || r == 0x7f }) >= 0 {
			return nil, fmt.Errorf("wait_for_swarm_ids entry %q contains invalid whitespace or control characters", trimmed)
		}
		cleaned = append(cleaned, trimmed)
	}
	return cleaned, nil
}

func (s *Server) handleRegisterWaitForSwarms(w http.ResponseWriter, r *http.Request) {
	verifiedConv, authOK := s.authenticateInboxMutation(w, r)
	if !authOK {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeErr(w, http.StatusBadRequest, "swarm id is required")
		return
	}
	if s.cfg.Swarms != nil {
		if _, exists := s.cfg.Swarms.GetSwarmReadOnly(id); !exists && s.rejectIfRemoteSwarm(w, r, id) {
			return
		}
	}
	m, snap, ok := s.requireSwarm(w, id)
	if !ok {
		return
	}
	var body registerWaitForSwarmsBody
	if !s.decodeBody(w, r, &body, "") {
		return
	}
	waitIDs, err := validateWaitForSwarmIDs(body.WaitForSwarmIDs)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	// Derive caller identity strictly from the verified conv header when present,
	// falling back to the swarm's coordinator conversation id for sidecar-token
	// human operators (matching server.go swarm mutations). Never trust body fields.
	callerConv := firstNonEmpty(verifiedConv, strings.TrimSpace(snap.CoordinatorConvID))
	if callerConv == "" {
		writeErr(w, http.StatusConflict, "downstream swarm has no coordinator conversation id")
		return
	}
	state, err := m.RegisterWaitForSwarms(snap.SwarmID, callerConv, waitIDs)
	if err != nil {
		logIfDiskError("register_wait_for_swarms", err)
		switch {
		case errors.Is(err, swarm.ErrWaitSelfDependency):
			writeErr(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, swarm.ErrWaitCycleDetected),
			errors.Is(err, swarm.ErrWaitUpstreamFailed),
			containsAnyFold(err.Error(), "not active", "conflict"):
			writeErr(w, http.StatusConflict, err.Error())
		case containsAnyFold(err.Error(), "only coordinator or planner", "not an enrolled member"):
			writeErr(w, http.StatusForbidden, err.Error())
		case containsAnyFold(err.Error(), "not found", "unknown swarm"):
			writeErr(w, http.StatusNotFound, err.Error())
		default:
			writeErr(w, http.StatusBadRequest, err.Error())
		}
		return
	}
	s.invalidateSwarmCaches(snap.SwarmID)
	writeJSON(w, http.StatusOK, state)
}

func (s *Server) handleMeshSaturation(w http.ResponseWriter, r *http.Request) {
	m, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	nodes, nodeErr := m.CollectMeshNodes(r.Context())
	if nodeErr != nil && len(nodes) == 0 {
		writeErr(w, http.StatusInternalServerError, nodeErr.Error())
		return
	}
	nodes = nonNilSlice(nodes)
	var totalMax, totalActive, totalFree, healthyNodes int
	for _, nd := range nodes {
		totalMax += nd.MaxWorkers
		totalActive += nd.ActiveWorkers
		totalFree += nd.State.FreeSlots
		if nd.State.Healthy {
			healthyNodes++
		}
	}
	resp := map[string]any{
		"read_only":            true,
		"nodes":                nodes,
		"total_nodes":          len(nodes),
		"healthy_nodes":        healthyNodes,
		"total_max_workers":    totalMax,
		"total_active_workers": totalActive,
		"total_free_slots":     totalFree,
		"saturated":            totalFree == 0,
		"waiting_swarms":       nonNilSlice(m.ListWaitingSwarms()),
		"runtime":              swarm.ActiveMeshRuntimeStatus(),
	}
	if nodeErr != nil {
		resp["peer_error"] = nodeErr.Error()
	}
	q := r.URL.Query()
	if swarmID := queryFirst(q, "swarm_id"); swarmID != "" {
		fanout := defaultMeshTurn1Fanout
		if rawFanout := strings.TrimSpace(q.Get("max_turn1_fanout")); rawFanout != "" {
			n, err := strconv.Atoi(rawFanout)
			if err != nil || n <= 0 {
				writeErr(w, http.StatusBadRequest, "max_turn1_fanout must be a positive integer")
				return
			}
			if n > maxMeshTurn1Fanout {
				n = maxMeshTurn1Fanout
			}
			fanout = n
		}
		// PreviewMultiSwarmTurn1 uses a private live-envelope snapshot and copied
		// pending reservations without mutating swarm or scheduler state.
		plan, err := m.PreviewMultiSwarmTurn1(r.Context(), swarmID, fanout)
		if err != nil {
			writeErr(w, statusForSwarmErr(err, http.StatusBadRequest), err.Error())
			return
		}
		resp["max_turn1_fanout"] = fanout
		resp["turn1_plan"] = plan
	}
	writeJSON(w, http.StatusOK, resp)
}
