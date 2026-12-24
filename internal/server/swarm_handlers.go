package server

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

const (
	defaultBlackboardLimit  = 200
	maxBlackboardLimit      = 1000
	swarmListBBCheckTTL     = 500 * time.Millisecond
	swarmListCoalesceWindow = 200 * time.Millisecond
)

type cachedSwarmList struct {
	mu           sync.Mutex
	gen          uint64
	coalesceSeq  uint64
	valid        bool
	dirty        bool
	dirtySwarms  map[string]struct{}
	builtAt      time.Time
	bbCheckedAt  time.Time
	bbVersion    uint64
	items        []swarmListSummary
	payload      *cachedSwarmPayload
	beforeCommit func() // test-only hook invoked unlocked immediately before committing a rebuilt list
}

type verifySwarmReq struct {
	Raw       bool   `json:"raw"`
	Recursive bool   `json:"recursive"`
	ItemIndex *int   `json:"item_index,omitempty"`
	ItemKey   string `json:"item_key,omitempty"`
}

type jsonBufferRecorder struct {
	header http.Header
	buf    bytes.Buffer
	status int
}

func (r *jsonBufferRecorder) Header() http.Header { return r.header }
func (r *jsonBufferRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
}
func (r *jsonBufferRecorder) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.buf.Write(p)
}

func (s *Server) compressMutationJSON(next http.HandlerFunc) http.HandlerFunc {
	return s.compressJSONResponse(next, false, true)
}

func (s *Server) compressJSONResponse(next http.HandlerFunc, withETag, invalidateOnOK bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		rec := &jsonBufferRecorder{header: make(http.Header)}
		next(rec, r)
		status := rec.status
		if status == 0 {
			status = http.StatusOK
		}
		if invalidateOnOK && status >= 200 && status < 300 {
			if sid := r.PathValue("id"); sid != "" {
				s.invalidateSwarmSnapshotCache(sid)
			} else {
				s.invalidateSwarmListCache()
			}
		}
		for k, vals := range rec.header {
			if strings.EqualFold(k, "Content-Length") || strings.EqualFold(k, "Content-Encoding") {
				continue
			}
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		raw := rec.buf.Bytes()
		if strings.Contains(strings.ToLower(w.Header().Get("Content-Type")), "application/json") {
			w.Header().Set("Vary", "Accept-Encoding")
			if withETag && status == http.StatusOK {
				etag := computeETag(raw)
				w.Header().Set("ETag", etag)
				if cc := w.Header().Get("Cache-Control"); cc == "" || cc == "no-store" {
					w.Header().Set("Cache-Control", "private, max-age=0, must-revalidate")
				}
				if matchesETag(r, etag) {
					w.WriteHeader(http.StatusNotModified)
					return
				}
			}
			writeEncodedJSONBytes(w, r, status, raw, func() []byte { return gzipJSONBytes(raw) })
			return
		}
		w.WriteHeader(status)
		_, _ = w.Write(raw)
	}
}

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
	EffectiveTaskCount      int      `json:"effective_task_count"`
	SkippedTasks            int      `json:"skipped_tasks"`
	ActiveTasks             int      `json:"active_tasks"`
	BlockedTasks            int      `json:"blocked_tasks"`
	FailedTasks             int      `json:"failed_tasks"`
	IssueCount              int      `json:"issue_count"`
	BlackboardCount         int      `json:"blackboard_count"`
	Archived                bool     `json:"archived"`
	Paused                  bool     `json:"paused"`
	TaskBuckets             []string `json:"task_buckets,omitempty"`
	OriginHost              string   `json:"origin_host,omitempty"`
	OriginPeer              string   `json:"origin_peer,omitempty"`
	OriginHostKind          string   `json:"origin_host_kind,omitempty"`
	IsLocal                 bool     `json:"is_local,omitempty"`
	IsRemote                bool     `json:"is_remote,omitempty"`
	HistorySource           string   `json:"history_source,omitempty"`
	SyncedAt                string   `json:"synced_at,omitempty"`
	SnapshotCached          bool     `json:"snapshot_cached,omitempty"`
	RemoteSnapshotAvailable bool     `json:"remote_snapshot_available,omitempty"`
}

func (s *Server) swarmBlackboardCount(m *swarm.Manager, swarmID string) int {
	if m == nil || strings.TrimSpace(swarmID) == "" {
		return 0
	}
	return m.CountBlackboard(swarmID, true)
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
	s.invalidateSwarmListCache()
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
	resp := swarmOutcomeResponseWithStats(m, snap, swarm.ComputeEffectiveTaskStats(snap), r)
	if r != nil && snap != nil && parseSwarmView(r.URL.Query().Get("view")) == swarmViewUI {
		resp["swarm"] = projectSwarmForUI(snap)
		resp["view"] = swarmViewUI
	}
	return resp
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
	s.invalidateSwarmSnapshotCache(swarmID)
	updated, _ := m.GetSwarmReadOnly(swarmID)
	var ready []string
	switch {
	case updated != nil && updated.Paused:
		ready = []string{}
	case hasNonTerminalOrUnheldTask(updated):
		ready, _ = m.ReadyTasks(swarmID)
	}
	s.broadcastSwarmImmediate(swarmID, updated, action)
	response := swarmOutcomeResponse(m, updated, r)
	response["task"] = task
	response["ready_tasks"] = ready
	if mayHaveOrphanTaskHints(updated) {
		response["orphan_hints"] = nonNilSlice(swarm.DetectOrphanTaskHints(updated))
	} else {
		response["orphan_hints"] = []swarm.OrphanTaskHint{}
	}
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

func (s *Server) invalidateSwarmListCacheLocked() {
	s.swarmListCache.gen++
	s.swarmListCache.valid = false
	s.swarmListCache.dirty = false
	clear(s.swarmListCache.dirtySwarms)
	s.swarmListCache.items = nil
	s.swarmListCache.payload = nil
}

func (s *Server) invalidateSwarmListCache() {
	if s == nil {
		return
	}
	s.swarmListCache.mu.Lock()
	s.invalidateSwarmListCacheLocked()
	s.swarmListCache.mu.Unlock()
}

// invalidateSwarmListCacheCoalesced drops the cached swarm list immediately
// when a new swarm appears (or boardSeq <= 1), while coalescing rapid ticks on
// already-cached swarms into swarmListCoalesceWindow. Never calls back into
// s.cfg.Swarms because SetChangeListener may run while Manager.mu is held;
// getCachedSwarmList verifies dirty swarms' structural fields outside Manager.mu.
func (s *Server) invalidateSwarmListCacheCoalesced(swarmID string, boardSeq uint64) {
	if s == nil {
		return
	}
	s.swarmListCache.mu.Lock()
	defer s.swarmListCache.mu.Unlock()
	if !s.swarmListCache.valid || swarmID == "" || boardSeq <= 1 {
		s.invalidateSwarmListCacheLocked()
		return
	}
	found := false
	for i := range s.swarmListCache.items {
		if !s.swarmListCache.items[i].IsRemote && s.swarmListCache.items[i].SwarmID == swarmID {
			found = true
			break
		}
	}
	if !found {
		s.invalidateSwarmListCacheLocked()
		return
	}
	s.swarmListCache.dirty = true
	s.swarmListCache.coalesceSeq++
	if s.swarmListCache.dirtySwarms == nil {
		s.swarmListCache.dirtySwarms = make(map[string]struct{}, 4)
	}
	s.swarmListCache.dirtySwarms[swarmID] = struct{}{}
}

func (s *Server) invalidateSwarmSnapshotCache(swarmID string) {
	if s == nil {
		return
	}
	s.bbVersion.Add(1)
	if s.snapshotCache != nil {
		s.snapshotCache.invalidate(swarmID)
	}
	s.invalidateSwarmListCache()
}

func (s *Server) clearSwarmSnapshotCache() {
	if s == nil {
		return
	}
	s.bbVersion.Add(1)
	if s.snapshotCache != nil {
		s.snapshotCache.clear()
	}
	s.invalidateSwarmListCache()
	if s.events != nil {
		s.events.invalidateKnownSwarms()
	}
}

func parseSinceSeq(q url.Values) (uint64, bool) {
	raw := strings.TrimSpace(q.Get("since_seq"))
	if raw == "" {
		return 0, false
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || v == 0 {
		return 0, false
	}
	return v, true
}

func parseOptNonNegInt(raw string) (int, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, false
	}
	n, err := strconv.Atoi(trimmed)
	return n, err == nil && n >= 0
}

func (s *Server) serveSwarmUIDelta(w http.ResponseWriter, r *http.Request, m *swarm.Manager, snap *swarm.SwarmSnapshot, cache *swarmSnapshotCache, baseKey swarmSnapshotCacheKey, sinceSeq uint64, operator bool, bbCount int) bool {
	if cache == nil || snap == nil || sinceSeq == 0 {
		return false
	}
	deltaKey := baseKey
	deltaKey.sinceSeq = sinceSeq
	deltaETag := deltaKey.etag()
	if matchesETag(r, deltaETag) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "private, max-age=0, must-revalidate")
		w.Header().Set("ETag", deltaETag)
		w.Header().Set("Vary", "Accept-Encoding")
		w.WriteHeader(http.StatusNotModified)
		return true
	}
	invEpoch := baseKey.invalidationEpoch
	entry, err := cache.getOrBuild(deltaKey, func() (*cachedSwarmPayload, error) {
		prev := cache.getUIBaselineEntry(snap.SwarmID, sinceSeq, invEpoch)
		if prev == nil {
			return nil, errDeltaBaselineMissing
		}
		delta, cur, curMeta, ok := buildSwarmUIDeltaEnvelopeWithAnnotate(m, snap, prev, r, operator, bbCount, s.annotateUISwarmStepActivity)
		if !ok || delta == nil {
			return nil, errDeltaBaselineMissing
		}
		cache.putUIBaselineWithMeta(cur, curMeta, invEpoch, 0)
		raw, mErr := json.Marshal(delta)
		if mErr != nil {
			return nil, mErr
		}
		return &cachedSwarmPayload{raw: raw, etag: deltaETag}, nil
	})
	if err != nil || entry == nil {
		return false
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "private, max-age=0, must-revalidate")
	w.Header().Set("ETag", deltaETag)
	w.Header().Set("Vary", "Accept-Encoding")
	writeEncodedJSONBytes(w, r, http.StatusOK, entry.raw, entry.gzipBytes)
	return true
}

func (s *Server) handleGetSwarm(w http.ResponseWriter, r *http.Request) {
	m, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	id := r.PathValue("id")
	snap, found := m.GetSwarmReadOnly(id)
	if !found || snap == nil {
		if s.tryServeRemoteSwarm(w, r, id) {
			return
		}
		writeErr(w, http.StatusNotFound, "swarm not found")
		return
	}
	q := r.URL.Query()
	view := parseSwarmView(q.Get("view"))
	_, scoped := execContextFromRequest(r)
	operator := !scoped
	bbCount := s.swarmBlackboardCount(m, snap.SwarmID)

	cache := s.snapshotCache
	var invEpoch uint64
	if cache != nil {
		invEpoch = cache.epochFor(snap.SwarmID)
	}
	key := makeSwarmSnapshotCacheKey(snap, view, operator, bbCount, invEpoch)
	if view == swarmViewUI && s.stepActivity != nil {
		key.activityRev = s.stepActivity.revForSwarm(snap.SwarmID)
	}
	etag := key.etag()

	if matchesETag(r, etag) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "private, max-age=0, must-revalidate")
		w.Header().Set("ETag", etag)
		w.Header().Set("Vary", "Accept-Encoding")
		w.WriteHeader(http.StatusNotModified)
		return
	}
	if view == swarmViewUI {
		if sinceSeq, hasSince := parseSinceSeq(q); hasSince {
			if s.serveSwarmUIDelta(w, r, m, snap, cache, key, sinceSeq, operator, bbCount) {
				return
			}
		}
	}

	build := func() (*cachedSwarmPayload, error) {
		response := buildSwarmDetailResponse(m, snap, r, view, bbCount)
		s.annotateLocalSwarmDetail(response)
		if proj, ok := response["swarm"].(*uiSwarmSnapshot); ok {
			s.annotateUISwarmStepActivity(proj)
		}
		raw, err := json.Marshal(response)
		if err != nil {
			return nil, err
		}
		if cache != nil && view == swarmViewUI {
			cacheUIBaselineFromResponse(cache, response, operator, invEpoch, int64(len(raw)))
		}
		return &cachedSwarmPayload{raw: raw, etag: etag}, nil
	}

	var (
		entry *cachedSwarmPayload
		err   error
	)
	if cache != nil {
		entry, err = cache.getOrBuild(key, build)
	} else {
		entry, err = build()
	}
	if err != nil {
		log.Printf("[nectere/error] marshal_swarm swarm=%s view=%q err=%v", snap.SwarmID, view, err)
		writeErr(w, http.StatusInternalServerError, "failed to encode swarm")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "private, max-age=0, must-revalidate")
	w.Header().Set("ETag", etag)
	w.Header().Set("Vary", "Accept-Encoding")
	writeEncodedJSONBytes(w, r, http.StatusOK, entry.raw, entry.gzipBytes)
}

func (s *Server) handleGetSwarmAccord(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	gate := r.PathValue("gate")
	m, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	snap, found := m.GetSwarmReadOnly(id)
	if !found || snap == nil {
		if s.tryServeRemoteSwarmSubitem(w, r, id, "accords", gate, "accord", "accord not found") {
			return
		}
		writeErr(w, http.StatusNotFound, "swarm not found")
		return
	}
	ac := snap.Accords[gate]
	if ac == nil {
		ac = snap.Accords[strings.TrimSpace(gate)]
	}
	if ac == nil {
		writeErr(w, http.StatusNotFound, "accord not found")
		return
	}
	writeJSONCompressed(w, r, http.StatusOK, map[string]any{"accord": ac}, true)
}

func (s *Server) handleGetSwarmDetails(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	m, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	snap, found := m.GetSwarmReadOnly(id)
	if !found || snap == nil {
		if s.tryServeRemoteSwarmDetails(w, r, id) {
			return
		}
		writeErr(w, http.StatusNotFound, "swarm not found")
		return
	}
	writeJSONCompressed(w, r, http.StatusOK, map[string]any{
		"swarm_id":               snap.SwarmID,
		"seeded_blackboard":      nonNilSlice(snap.SeededBlackboard),
		"constitutional_l0":      snap.ConstitutionalL0,
		"constitutional_l0_hash": snap.ConstitutionalL0Hash,
		"steering_directives":    nonNilSlice(snap.SteeringDirectives),
	}, true)
}

func findProofVerificationItem(rep *swarm.SwarmProofReport, itemIndex *int, itemKey string) (swarm.ProofVerificationItem, int, bool) {
	if rep == nil {
		return swarm.ProofVerificationItem{}, -1, false
	}
	matchesKey := func(it swarm.ProofVerificationItem) bool {
		if itemKey == "" {
			return true
		}
		return it.ID == itemKey || it.Name == itemKey
	}
	if itemIndex != nil {
		idx := *itemIndex
		if idx >= 0 && idx < len(rep.Items) && matchesKey(rep.Items[idx]) {
			return rep.Items[idx], idx, true
		}
	}
	if itemKey != "" {
		for i, it := range rep.Items {
			if matchesKey(it) {
				return it, i, true
			}
		}
		var searchChildren func(children []*swarm.SwarmProofReport) (swarm.ProofVerificationItem, int, bool)
		searchChildren = func(children []*swarm.SwarmProofReport) (swarm.ProofVerificationItem, int, bool) {
			for _, ch := range children {
				if ch == nil {
					continue
				}
				for i, it := range ch.Items {
					if matchesKey(it) {
						return it, i, true
					}
				}
				if found, idx, ok := searchChildren(ch.Children); ok {
					return found, idx, true
				}
			}
			return swarm.ProofVerificationItem{}, -1, false
		}
		if found, idx, ok := searchChildren(rep.Children); ok {
			return found, idx, true
		}
	}
	if itemIndex != nil {
		idx := *itemIndex
		if idx >= 0 && idx < len(rep.Items) {
			return rep.Items[idx], idx, true
		}
	}
	return swarm.ProofVerificationItem{}, -1, false
}

func (s *Server) handleVerifySwarm(w http.ResponseWriter, r *http.Request) {
	m, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	var req verifySwarmReq
	_ = decodeJSON(r, &req)
	sid := r.PathValue("id")
	if _, exists := m.GetSwarmReadOnly(sid); !exists && s.rejectIfRemoteSwarm(w, r, sid) {
		return
	}
	res, err := m.VerifySwarmWithV3(sid, req.Raw, req.Recursive)
	if req.Recursive {
		s.clearSwarmSnapshotCache()
	} else {
		s.invalidateSwarmSnapshotCache(sid)
	}
	if err != nil {
		writeErr(w, statusForSwarmErr(err, http.StatusBadRequest), err.Error())
		return
	}
	itemKey := strings.TrimSpace(req.ItemKey)
	if req.Raw && (req.ItemIndex != nil || itemKey != "") {
		item, idx, found := findProofVerificationItem(res, req.ItemIndex, itemKey)
		if !found {
			writeErr(w, http.StatusNotFound, "proof item not found")
			return
		}
		writeJSONCompressed(w, r, http.StatusOK, map[string]any{
			"swarm_id":    res.SwarmID,
			"index":       idx,
			"item":        item,
			"export_json": item.ExportJSON,
			"items":       []swarm.ProofVerificationItem{item},
		}, false)
		return
	}
	writeJSONCompressed(w, r, http.StatusOK, res, false)
}

func (s *Server) handleGetSwarmTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	taskName := r.PathValue("task")
	m, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	snap, found := m.GetSwarmReadOnly(id)
	if !found || snap == nil {
		if s.tryServeRemoteSwarmSubitem(w, r, id, "tasks", taskName, "task", "task not found") {
			return
		}
		writeErr(w, http.StatusNotFound, "swarm not found")
		return
	}
	task, exists := snap.Tasks[taskName]
	if !exists || task == nil {
		writeErr(w, http.StatusNotFound, "task not found")
		return
	}
	writeJSONCompressed(w, r, http.StatusOK, map[string]any{"task": task}, true)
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
	id := r.PathValue("id")
	name := r.PathValue("name")
	m, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	snap, found := m.GetSwarmReadOnly(id)
	if !found || snap == nil {
		if s.tryServeRemoteSwarmSubitem(w, r, id, "members", name, "member", "member not found") {
			return
		}
		writeErr(w, http.StatusNotFound, "swarm not found")
		return
	}
	member := snap.Members[name]
	if member == nil {
		writeErr(w, http.StatusNotFound, "member not found")
		return
	}
	writeJSONCompressed(w, r, http.StatusOK, map[string]any{"member": member}, true)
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
	id := r.PathValue("id")
	if _, exists := swarms.GetSwarmReadOnly(id); !exists {
		if run, isRemote := s.hasRemoteSwarmRun(r, id); isRemote {
			writeJSONCompressed(w, r, http.StatusOK, map[string]any{
				"swarm_id":           id,
				"entries":            []any{},
				"head_seq":           run.BoardSeq,
				"has_more":           false,
				"is_remote":          true,
				"remote_unavailable": true,
			}, true)
			return
		}
	}
	res, err := s.querySwarmBoard(swarms, nil, r)
	if err != nil {
		writeErr(w, statusForSwarmErr(err, http.StatusBadRequest), err.Error())
		return
	}
	writeJSONCompressed(w, r, http.StatusOK, res, true)
}

func (s *Server) handleGetSwarmBlackboard(w http.ResponseWriter, r *http.Request) {
	swarms, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	id := r.PathValue("id")
	if _, exists := swarms.GetSwarmReadOnly(id); !exists {
		if _, isRemote := s.hasRemoteSwarmRun(r, id); isRemote {
			writeJSONCompressed(w, r, http.StatusOK, map[string]any{
				"swarm_id":           id,
				"entries":            []any{},
				"is_remote":          true,
				"remote_unavailable": true,
			}, true)
			return
		}
	}
	res, err := s.querySwarmBlackboard(swarms, nil, r)
	if err != nil {
		logIfDiskError("swarm_blackboard", err)
		writeErr(w, statusForSwarmErr(err, http.StatusBadRequest), err.Error())
		return
	}
	writeJSONCompressed(w, r, http.StatusOK, res, true)
}

func (s *Server) buildLocalSwarmList(m *swarm.Manager, hasHistory bool) []swarmListSummary {
	raw := m.ListSwarmSummaries()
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
			item.BlackboardCount = s.swarmBlackboardCount(m, sum.SwarmID)
		}
		s.annotateLocalSwarmSummary(&item, hasHistory)
		out = append(out, item)
	}
	return out
}

func (s *Server) getCachedSwarmList(m *swarm.Manager) ([]swarmListSummary, *cachedSwarmPayload, error) {
	sh := s.getSharedHistory()
	now := time.Now()
	curBBVer := s.bbVersion.Load()
	s.swarmListCache.mu.Lock()
	startGen := s.swarmListCache.gen
	startCoalesceSeq := s.swarmListCache.coalesceSeq
	beforeCommit := s.swarmListCache.beforeCommit
	valid := s.swarmListCache.valid && s.swarmListCache.payload != nil
	var dirtyIDs []string
	if valid && s.swarmListCache.dirty {
		if now.Sub(s.swarmListCache.builtAt) >= swarmListCoalesceWindow {
			valid = false
		} else if len(s.swarmListCache.dirtySwarms) > 0 {
			dirtyIDs = make([]string, 0, len(s.swarmListCache.dirtySwarms))
			for id := range s.swarmListCache.dirtySwarms {
				dirtyIDs = append(dirtyIDs, id)
			}
		}
	}
	cachedBBVer := s.swarmListCache.bbVersion
	bbCheckedAt := s.swarmListCache.bbCheckedAt
	items := s.swarmListCache.items
	payload := s.swarmListCache.payload
	s.swarmListCache.mu.Unlock()
	if valid && len(dirtyIDs) > 0 {
		for _, id := range dirtyIDs {
			snap, ok := m.GetSwarmReadOnly(id)
			if !ok || snap == nil {
				valid = false
				break
			}
			for i := range items {
				if items[i].SwarmID == id {
					if items[i].IsRemote || snap.Status != items[i].Status || snap.Archived != items[i].Archived ||
						snap.Paused != items[i].Paused || len(snap.Members) != items[i].MemberCount ||
						len(snap.Tasks) != items[i].TaskCount {
						valid = false
					}
					break
				}
			}
			if !valid {
				break
			}
		}
	}
	if valid {
		if curBBVer == cachedBBVer && now.Sub(bbCheckedAt) < swarmListBBCheckTTL {
			return items, payload, nil
		}
		stale := curBBVer != cachedBBVer
		if !stale {
			for i := range items {
				if !items[i].IsRemote && items[i].Status == swarm.SwarmStatusActive && !items[i].Archived {
					if s.swarmBlackboardCount(m, items[i].SwarmID) != items[i].BlackboardCount {
						stale = true
						break
					}
				}
			}
		}
		if !stale {
			s.swarmListCache.mu.Lock()
			if s.swarmListCache.gen == startGen && s.swarmListCache.coalesceSeq == startCoalesceSeq && s.swarmListCache.valid {
				s.swarmListCache.bbCheckedAt = now
			}
			s.swarmListCache.mu.Unlock()
			return items, payload, nil
		}
	}

	buildBBVer := s.bbVersion.Load()
	out := s.buildLocalSwarmList(m, sh != nil)
	resp := map[string]any{"swarms": out}
	if host := s.localHostLabel(); host != "" {
		resp["host_label"] = host
	}
	if sh != nil {
		localIDs := make(map[string]struct{}, len(out))
		for _, it := range out {
			localIDs[it.SwarmID] = struct{}{}
		}
		remoteRuns := sh.ListSummaries()
		if len(remoteRuns) > 0 {
			for _, run := range remoteRuns {
				if _, exists := localIDs[run.SwarmID]; exists {
					continue
				}
				localIDs[run.SwarmID] = struct{}{}
				out = append(out, remoteRunToListSummary(run))
			}
			sortSwarmListSummaries(out)
		}
		resp["swarms"] = out
		resp["history"] = sh.Status()
	}
	rawBytes, err := json.Marshal(resp)
	if err != nil {
		return nil, nil, err
	}
	payload = &cachedSwarmPayload{raw: rawBytes, etag: computeETag(rawBytes)}

	if beforeCommit != nil {
		beforeCommit()
	}
	builtAt := time.Now()
	s.swarmListCache.mu.Lock()
	if s.swarmListCache.gen == startGen && s.swarmListCache.coalesceSeq == startCoalesceSeq {
		s.swarmListCache.gen++
		s.swarmListCache.valid = true
		s.swarmListCache.dirty = false
		clear(s.swarmListCache.dirtySwarms)
		s.swarmListCache.builtAt = builtAt
		s.swarmListCache.bbCheckedAt = builtAt
		s.swarmListCache.bbVersion = buildBBVer
		s.swarmListCache.items = out
		s.swarmListCache.payload = payload
	}
	s.swarmListCache.mu.Unlock()
	return out, payload, nil
}

func (s *Server) handleListSwarms(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSONCompressed(w, r, http.StatusOK, map[string]any{"swarms": []swarmListSummary{}}, true)
		return
	}
	q := r.URL.Query()
	if queryBool(q, "full") {
		writeJSONCompressed(w, r, http.StatusOK, map[string]any{"swarms": s.cfg.Swarms.ListSwarms()}, true)
		return
	}
	// Scoped worker credentials only see local swarms (no cross-machine shared history).
	if !s.isOperatorRequest(r) {
		items := s.buildLocalSwarmList(s.cfg.Swarms, false)
		writeJSONCompressed(w, r, http.StatusOK, map[string]any{"swarms": items}, true)
		return
	}
	sh := s.getSharedHistory()
	var refreshStatus *SharedHistoryStatus
	if sh != nil && queryBool(q, "refresh_history") {
		st := s.triggerSharedHistoryRefresh(sh, queryBool(q, "force"), 450*time.Millisecond)
		refreshStatus = &st
		s.invalidateSwarmListCache()
	}
	items, payload, err := s.getCachedSwarmList(s.cfg.Swarms)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "failed to encode swarm list")
		return
	}
	limit, hasLimit := parseOptPosInt(q.Get("limit"))
	offset, hasOffset := parseOptNonNegInt(q.Get("offset"))
	if hasLimit || hasOffset || (refreshStatus != nil && refreshStatus.Syncing) {
		start := offset
		if start > len(items) {
			start = len(items)
		}
		end := len(items)
		if hasLimit && start+limit < end {
			end = start + limit
		}
		page := items[start:end]
		if page == nil {
			page = []swarmListSummary{}
		}
		resp := map[string]any{
			"swarms": page,
		}
		if hasLimit || hasOffset {
			resp["total"] = len(items)
			resp["offset"] = start
			if hasLimit {
				resp["limit"] = limit
			}
		}
		if host := s.localHostLabel(); host != "" {
			resp["host_label"] = host
		}
		if refreshStatus != nil {
			resp["history"] = *refreshStatus
		} else if sh != nil {
			resp["history"] = sh.Status()
		}
		withETag := refreshStatus == nil || !refreshStatus.Syncing
		writeJSONCompressed(w, r, http.StatusOK, resp, withETag)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "private, max-age=0, must-revalidate")
	w.Header().Set("ETag", payload.etag)
	w.Header().Set("Vary", "Accept-Encoding")
	if matchesETag(r, payload.etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	writeEncodedJSONBytes(w, r, http.StatusOK, payload.raw, payload.gzipBytes)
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

func convMembershipsViewKey(view, convID, member string, memberships []swarm.ConvMembership) string {
	var sb strings.Builder
	sb.WriteString("conv:")
	sb.WriteString(view)
	sb.WriteByte(':')
	sb.WriteString(convID)
	sb.WriteByte(':')
	sb.WriteString(member)
	for _, cm := range memberships {
		sb.WriteByte('|')
		sb.WriteString(cm.SwarmID)
		sb.WriteByte(':')
		sb.WriteString(cm.MemberName)
		sb.WriteByte(':')
		sb.WriteString(cm.Role)
		sb.WriteByte(':')
		sb.WriteString(strconv.Itoa(cm.Depth))
	}
	return sb.String()
}

func (s *Server) handleSwarmByConversation(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeErr(w, http.StatusNotFound, "swarm manager unavailable")
		return
	}
	m := s.cfg.Swarms
	convID := r.PathValue("convId")
	q := r.URL.Query()
	view := parseSwarmView(q.Get("view"))

	var (
		snap   *swarm.SwarmSnapshot
		member string
	)
	if sid, ok := m.SwarmIDForConversation(convID); ok {
		if ro, roOK := m.GetSwarmReadOnly(sid); roOK && ro != nil {
			snap = ro
			for _, mem := range snap.Members {
				if mem != nil && mem.ConversationID == convID {
					member = mem.Name
					break
				}
			}
		}
	}
	if snap == nil {
		var resolved bool
		snap, member, resolved = m.ResolveByConversation(convID)
		if !resolved || snap == nil {
			writeErr(w, http.StatusNotFound, "no swarm linked to conversation")
			return
		}
	}

	memberships := m.MembershipsForConversation(convID)
	if len(memberships) == 0 {
		memberships = m.AllMembershipsForConversation(convID)
	}
	_, scoped := execContextFromRequest(r)
	operator := !scoped && convID == snap.CoordinatorConvID
	bbCount := s.swarmBlackboardCount(m, snap.SwarmID)

	cache := s.snapshotCache
	var invEpoch uint64
	if cache != nil {
		invEpoch = cache.epochFor(snap.SwarmID)
	}
	key := makeSwarmSnapshotCacheKey(snap, convMembershipsViewKey(view, convID, member, memberships), operator, bbCount, invEpoch)
	if view == swarmViewUI && s.stepActivity != nil {
		key.activityRev = s.stepActivity.revForSwarm(snap.SwarmID)
	}
	etag := key.etag()

	if matchesETag(r, etag) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "private, max-age=0, must-revalidate")
		w.Header().Set("ETag", etag)
		w.Header().Set("Vary", "Accept-Encoding")
		w.WriteHeader(http.StatusNotModified)
		return
	}
	if view == swarmViewUI {
		if sinceSeq, hasSince := parseSinceSeq(q); hasSince {
			deltaBase := key
			deltaBase.view = swarmViewUI
			deltaBase.operator = operator
			if s.serveSwarmUIDelta(w, r, m, snap, cache, deltaBase, sinceSeq, operator, bbCount) {
				return
			}
		}
	}

	build := func() (*cachedSwarmPayload, error) {
		response := buildSwarmDetailResponse(m, snap, r, view, bbCount)
		s.annotateLocalSwarmDetail(response)
		if proj, ok := response["swarm"].(*uiSwarmSnapshot); ok {
			s.annotateUISwarmStepActivity(proj)
		}
		response["member"] = member
		response["memberships"] = nonNilSlice(memberships)
		raw, err := json.Marshal(response)
		if err != nil {
			return nil, err
		}
		if cache != nil && view == swarmViewUI {
			cacheUIBaselineFromResponse(cache, response, operator, invEpoch, int64(len(raw)))
		}
		return &cachedSwarmPayload{raw: raw, etag: etag}, nil
	}

	var (
		entry *cachedSwarmPayload
		err   error
	)
	if cache != nil {
		entry, err = cache.getOrBuild(key, build)
	} else {
		entry, err = build()
	}
	if err != nil {
		log.Printf("[nectere/error] marshal_conv_swarm conv=%s swarm=%s view=%q err=%v", convID, snap.SwarmID, view, err)
		writeErr(w, http.StatusInternalServerError, "failed to encode swarm")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "private, max-age=0, must-revalidate")
	w.Header().Set("ETag", etag)
	w.Header().Set("Vary", "Accept-Encoding")
	writeEncodedJSONBytes(w, r, http.StatusOK, entry.raw, entry.gzipBytes)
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
	format := strings.ToLower(strings.TrimSpace(q.Get("format")))
	switch format {
	case "compact", "full":
	case "":
		if parseSwarmView(q.Get("view")) == swarmViewUI {
			format = "compact"
		} else {
			format = "full"
		}
	default:
		format = "full"
	}
	return m.ReadBoardWithOptions(swarm.ReadBoardOptions{
		SwarmID: r.PathValue("id"), SinceSeq: since, SinceSeqExplicit: true,
		UnreadOnly: &unreadFalse, Tail: &tail,
		Author: q.Get("author"), TaskName: q.Get("task"), AccordGateID: q.Get("accord"),
		Channel: q.Get("channel"), ThreadID: q.Get("thread_id"), Intent: q.Get("intent"),
		Kinds: kinds, Format: format, Limit: limit,
	})
}

func (s *Server) querySwarmBlackboard(m *swarm.Manager, _ *swarm.SwarmSnapshot, r *http.Request) (any, error) {
	id, q := r.PathValue("id"), r.URL.Query()
	req := swarm.QueryBlackboardRequest{
		SwarmID:    id,
		Kind:       q.Get("kind"),
		Domain:     q.Get("domain"),
		Status:     q.Get("status"),
		FilePrefix: queryFirst(q, "file", "file_prefix"),
		Limit:      defaultBlackboardLimit,
	}
	req.SinceSeq, _ = strconv.ParseUint(strings.TrimSpace(q.Get("since_seq")), 10, 64)
	if n, ok := parseOptPosInt(q.Get("limit")); ok {
		if n > maxBlackboardLimit {
			n = maxBlackboardLimit
		}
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

func (s *Server) onMCPToolSuccess(name string, boundArgs map[string]any, res mcp.CallResult) {
	normTool := mcp.NormalizeToolName(name)
	var bbEntry *swarm.BlackboardEntry
	var hasBBEntry bool
	if normTool == "nex_blackboard_put" {
		s.bbVersion.Add(1)
		bbEntry, hasBBEntry = extractBlackboardEntry(res.StructuredContent)
	}
	if normTool == "nex_blackboard_put" || normTool == "nex_external_effect" || normTool == "nex_proof_export" {
		sid, _ := boundArgs["swarm_id"].(string)
		sid = strings.TrimSpace(sid)
		if sid == "" && hasBBEntry {
			sid = strings.TrimSpace(bbEntry.SwarmID)
		}
		if normTool == "nex_proof_export" && (sid == "" || boundArgs["recursive"] == true) {
			s.clearSwarmSnapshotCache()
		} else if sid != "" {
			s.invalidateSwarmSnapshotCache(sid)
		} else {
			s.invalidateSwarmListCache()
		}
	}
	if s.events != nil && s.events.ActiveCount() > 0 {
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
			swarmID := ""
			if hasBBEntry {
				swarmID = strings.TrimSpace(bbEntry.SwarmID)
			}
			if swarmID == "" {
				swarmID, _ = boundArgs["swarm_id"].(string)
				swarmID = strings.TrimSpace(swarmID)
			}
			if swarmID != "" {
				var evEntry any
				if hasBBEntry {
					evEntry = bbEntry
				}
				s.events.PublishBlackboard(swarmID, s.swarmBlackboardCount(s.cfg.Swarms, swarmID), evEntry)
			}
		}
	}
}

func parseRawMCPArgsObject(raw json.RawMessage) (map[string]json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return nil, errors.New("mcp arguments must be a JSON object")
	}
	out := make(map[string]json.RawMessage)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, errors.New("mcp argument key must be a string")
		}
		if _, dup := out[key]; dup {
			return nil, fmt.Errorf("duplicate mcp argument key %q", key)
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, err
		}
		out[key] = val
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if endTok != json.Delim('}') {
		return nil, errors.New("expected closing brace for mcp arguments")
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("unexpected trailing data in mcp arguments")
	}
	return out, nil
}

func bindExecTokenToMCPRawArgs(r *http.Request, args map[string]json.RawMessage) (map[string]json.RawMessage, string) {
	ec, ok := execContextFromRequest(r)
	if !ok {
		return args, ""
	}
	if args == nil {
		args = make(map[string]json.RawMessage, 1)
	}
	for k := range args {
		if k != activeconv.CallerExecTokenField && strings.EqualFold(k, activeconv.CallerExecTokenField) {
			return nil, "exec token mismatch between HTTP header and MCP arguments"
		}
	}
	if rawTok, exists := args[activeconv.CallerExecTokenField]; exists {
		var bodyTok string
		trimmed := bytes.TrimSpace(rawTok)
		if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
			if err := json.Unmarshal(trimmed, &bodyTok); err != nil {
				return nil, "exec token mismatch between HTTP header and MCP arguments"
			}
		}
		bodyTok = strings.TrimSpace(bodyTok)
		if subtle.ConstantTimeCompare([]byte(bodyTok), []byte(ec.Token)) != 1 {
			return nil, "exec token mismatch between HTTP header and MCP arguments"
		}
		return args, ""
	}
	encoded, err := json.Marshal(ec.Token)
	if err != nil {
		return nil, "exec token encoding failed"
	}
	args[activeconv.CallerExecTokenField] = json.RawMessage(encoded)
	return args, ""
}

func rawArgsToMetaMap(raw map[string]json.RawMessage) map[string]any {
	if len(raw) == 0 {
		return nil
	}
	out := make(map[string]any, len(raw))
	for k, v := range raw {
		trimmed := bytes.TrimSpace(v)
		if len(trimmed) == 0 {
			continue
		}
		var val any
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		if err := dec.Decode(&val); err == nil {
			out[k] = val
		}
	}
	return out
}

func (s *Server) handleMCPCall(w http.ResponseWriter, r *http.Request) {
	if s.cfg.MCP == nil {
		writeErr(w, http.StatusServiceUnavailable, "MCP executor unavailable")
		return
	}
	var rawBody json.RawMessage
	if !s.decodeBody(w, r, &rawBody, "") {
		return
	}
	topFields, err := parseRawMCPArgsObject(rawBody)
	if err != nil {
		writeDecodeErr(w, err, "")
		return
	}
	var reqName string
	if rawName, ok := topFields["name"]; ok && len(bytes.TrimSpace(rawName)) > 0 && !bytes.Equal(bytes.TrimSpace(rawName), []byte("null")) {
		if err := json.Unmarshal(rawName, &reqName); err != nil {
			writeDecodeErr(w, err, "")
			return
		}
	}
	rawArgs, err := parseRawMCPArgsObject(topFields["arguments"])
	if err != nil {
		writeDecodeErr(w, err, "")
		return
	}
	if ec, ok := execContextFromRequest(r); ok && ec.Claims.Role == swarm.FariTaskRole && mcp.NormalizeToolName(reqName) != "nex_fari" {
		writeErr(w, http.StatusForbidden, "remote task permits only nex_fari")
		return
	}
	if reqName == mcp.DashboardLinkTool {
		writeJSON(w, http.StatusOK, s.dashboardLink(r, rawArgsToMetaMap(rawArgs)))
		return
	}
	boundRawArgs, bindErr := bindExecTokenToMCPRawArgs(r, rawArgs)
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
	res := s.cfg.MCP.ExecuteRaw(execCtx, reqName, boundRawArgs)
	dur := time.Since(start)
	if res.IsError {
		errMsg, kind := firstMCPText(res), "mcp_error"
		if isHMACRejectionText(errMsg) {
			kind = "hmac_rejected"
		} else if isDiskErrorText(errMsg) {
			kind = "disk_error"
		}
		log.Printf("[nectere/error] %s tool=%s duration_ms=%d error=%q", kind, reqName, dur.Milliseconds(), errMsg)
	}
	if dur > slowRPCLatencyThreshold {
		log.Printf("[nectere/rpc] slow_mcp tool=%s is_error=%v duration_ms=%d", reqName, res.IsError, dur.Milliseconds())
	}
	if !res.IsError {
		s.onMCPToolSuccess(reqName, rawArgsToMetaMap(boundRawArgs), res)
	}
	writeJSON(w, http.StatusOK, res)
}
