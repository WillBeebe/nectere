package server

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

const defaultBanditSnapshotsAPILimit = 20

type scheduledWakeCreateReq struct {
	ScheduleID        string `json:"schedule_id,omitempty"`
	MemberName        string `json:"member_name,omitempty"`
	TriggerKind       string `json:"trigger_kind"`
	TriggerExpr       string `json:"trigger_expr,omitempty"`
	BucketID          string `json:"bucket_id,omitempty"`
	ActionKind        string `json:"action_kind,omitempty"`
	Prompt            string `json:"prompt,omitempty"`
	NextFireAtNs      int64  `json:"next_fire_at_ns,omitempty"`
	MinFariCandidates int    `json:"min_fari_candidates,omitempty"`
	AlwaysWake        bool   `json:"always_wake,omitempty"`
	ApplyEval         bool   `json:"apply_eval,omitempty"`
}

type banditRetrainReq struct {
	Reason string `json:"reason"`
}

func (s *Server) liveSwarmDecisionsStore() *decisions.Store {
	if s == nil || s.cfg.Swarms == nil {
		return nil
	}
	r := s.cfg.Swarms.JevRunner()
	if r == nil {
		return nil
	}
	return r.Store()
}

func writeScheduledWakeErr(w http.ResponseWriter, op string, err error) {
	switch {
	case errors.Is(err, decisions.ErrInvalidScheduledWake),
		errors.Is(err, decisions.ErrInvalidBanditAlgorithm):
		writeErr(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, decisions.ErrScheduledWakeNotFound):
		writeErr(w, http.StatusNotFound, err.Error())
	case errors.Is(err, swarm.ErrDecisionsStoreUnavailable):
		writeErr(w, http.StatusServiceUnavailable, err.Error())
	case errors.Is(err, decisions.ErrBanditSnapshotTampered):
		writeErr(w, http.StatusInternalServerError, err.Error())
	default:
		logIfDiskError(op, err)
		writeErr(w, http.StatusInternalServerError, err.Error())
	}
}

func parseSchedulesEnabledOnly(r *http.Request) (enabledOnly bool, errMsg string) {
	q := r.URL.Query()
	enabledOnly = true
	if rawAll := strings.TrimSpace(q.Get("all")); rawAll != "" {
		v, err := strconv.ParseBool(rawAll)
		if err != nil {
			return false, fmt.Sprintf("invalid all query parameter %q", rawAll)
		}
		enabledOnly = !v
	}
	if rawEnabled := strings.TrimSpace(q.Get("enabled_only")); rawEnabled != "" {
		v, err := strconv.ParseBool(rawEnabled)
		if err != nil {
			return false, fmt.Sprintf("invalid enabled_only query parameter %q", rawEnabled)
		}
		enabledOnly = v
	}
	return enabledOnly, ""
}

func (s *Server) handleSwarmSchedulesList(w http.ResponseWriter, r *http.Request) {
	swarmID := strings.TrimSpace(r.PathValue("id"))
	if swarmID == "" {
		writeErr(w, http.StatusBadRequest, "swarm id is required")
		return
	}
	enabledOnly, errMsg := parseSchedulesEnabledOnly(r)
	if errMsg != "" {
		writeErr(w, http.StatusBadRequest, errMsg)
		return
	}
	ctx := r.Context()
	if s.liveSwarmDecisionsStore() != nil {
		schedules, err := s.cfg.Swarms.ListScheduledWakes(ctx, swarmID, enabledOnly)
		if err != nil {
			writeScheduledWakeErr(w, "swarm_schedules_list", err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"schedules": nonNilSlice(schedules),
		})
		return
	}
	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeScheduledWakeErr(w, "swarm_schedules_list_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"schedules": []decisions.ScheduledWake{},
		})
		return
	}
	schedules, err := st.ListScheduledWakes(ctx, swarmID, enabledOnly)
	if err != nil {
		writeScheduledWakeErr(w, "swarm_schedules_list", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"schedules": nonNilSlice(schedules),
	})
}

func (s *Server) handleSwarmSchedulesCreate(w http.ResponseWriter, r *http.Request) {
	swarmID := strings.TrimSpace(r.PathValue("id"))
	if swarmID == "" {
		writeErr(w, http.StatusBadRequest, "swarm id is required")
		return
	}
	var req scheduledWakeCreateReq
	if err := decodeExperimentJSONBody(r, &req, false); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	wake := decisions.ScheduledWake{
		ScheduleID:        req.ScheduleID,
		SwarmID:           swarmID,
		MemberName:        req.MemberName,
		TriggerKind:       req.TriggerKind,
		TriggerExpr:       req.TriggerExpr,
		BucketID:          req.BucketID,
		ActionKind:        req.ActionKind,
		Prompt:            req.Prompt,
		NextFireAtNs:      req.NextFireAtNs,
		MinFariCandidates: req.MinFariCandidates,
		AlwaysWake:        req.AlwaysWake,
		ApplyEval:         req.ApplyEval,
	}
	ctx := r.Context()
	if s.liveSwarmDecisionsStore() != nil {
		created, err := s.cfg.Swarms.ScheduleWake(ctx, wake)
		if err != nil {
			writeScheduledWakeErr(w, "swarm_schedules_create", err)
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{
			"schedule": created,
		})
		return
	}
	st, owned, err := s.resolveExperimentStore(true)
	if err != nil {
		writeScheduledWakeErr(w, "swarm_schedules_create_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeErr(w, http.StatusServiceUnavailable, swarm.ErrDecisionsStoreUnavailable.Error())
		return
	}
	created, err := st.CreateScheduledWake(ctx, wake)
	if err != nil {
		writeScheduledWakeErr(w, "swarm_schedules_create", err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"schedule": created,
	})
}

func (s *Server) handleSwarmSchedulesDelete(w http.ResponseWriter, r *http.Request) {
	swarmID := strings.TrimSpace(r.PathValue("id"))
	schedID := strings.TrimSpace(r.PathValue("sched_id"))
	if swarmID == "" || schedID == "" {
		writeErr(w, http.StatusBadRequest, "swarm id and schedule id are required")
		return
	}
	ctx := r.Context()
	if st := s.liveSwarmDecisionsStore(); st != nil {
		existing, err := st.GetScheduledWake(ctx, schedID)
		if err != nil {
			writeScheduledWakeErr(w, "swarm_schedules_delete_get", err)
			return
		}
		if existing.SwarmID != swarmID {
			writeErr(w, http.StatusNotFound, fmt.Sprintf("scheduled wake %q not found for swarm %q", schedID, swarmID))
			return
		}
		if err := s.cfg.Swarms.DeleteScheduledWake(ctx, schedID); err != nil {
			writeScheduledWakeErr(w, "swarm_schedules_delete", err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
		return
	}
	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeScheduledWakeErr(w, "swarm_schedules_delete_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeErr(w, http.StatusNotFound, decisions.ErrScheduledWakeNotFound.Error())
		return
	}
	existing, err := st.GetScheduledWake(ctx, schedID)
	if err != nil {
		writeScheduledWakeErr(w, "swarm_schedules_delete_get", err)
		return
	}
	if existing.SwarmID != swarmID {
		writeErr(w, http.StatusNotFound, fmt.Sprintf("scheduled wake %q not found for swarm %q", schedID, swarmID))
		return
	}
	if err := st.DeleteScheduledWake(ctx, schedID); err != nil {
		writeScheduledWakeErr(w, "swarm_schedules_delete", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

func (s *Server) handleSwarmSchedulesFire(w http.ResponseWriter, r *http.Request) {
	swarmID := strings.TrimSpace(r.PathValue("id"))
	schedID := strings.TrimSpace(r.PathValue("sched_id"))
	if swarmID == "" || schedID == "" {
		writeErr(w, http.StatusBadRequest, "swarm id and schedule id are required")
		return
	}
	var emptyReq struct{}
	if err := decodeExperimentJSONBody(r, &emptyReq, true); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	ctx := r.Context()
	if st := s.liveSwarmDecisionsStore(); st != nil {
		existing, err := st.GetScheduledWake(ctx, schedID)
		if err != nil {
			writeScheduledWakeErr(w, "swarm_schedules_fire_get", err)
			return
		}
		if existing.SwarmID != swarmID {
			writeErr(w, http.StatusNotFound, fmt.Sprintf("scheduled wake %q not found for swarm %q", schedID, swarmID))
			return
		}
		status, err := s.cfg.Swarms.FireScheduledWakeNow(ctx, schedID)
		if err != nil {
			writeScheduledWakeErr(w, "swarm_schedules_fire", err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": status})
		return
	}
	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeScheduledWakeErr(w, "swarm_schedules_fire_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeErr(w, http.StatusNotFound, decisions.ErrScheduledWakeNotFound.Error())
		return
	}
	existing, err := st.GetScheduledWake(ctx, schedID)
	if err != nil {
		writeScheduledWakeErr(w, "swarm_schedules_fire_get", err)
		return
	}
	if existing.SwarmID != swarmID {
		writeErr(w, http.StatusNotFound, fmt.Sprintf("scheduled wake %q not found for swarm %q", schedID, swarmID))
		return
	}
	writeErr(w, http.StatusServiceUnavailable, "scheduled wake runtime requires an attached swarm runner")
}

func (s *Server) handleTelemetryExperimentsBanditGet(w http.ResponseWriter, r *http.Request) {
	_, limit, errMsg := parseTelemetryQueryWindow(r.URL.Query(), defaultBanditSnapshotsAPILimit)
	if errMsg != "" {
		writeErr(w, http.StatusBadRequest, errMsg)
		return
	}
	ctx := r.Context()
	if st := s.liveSwarmDecisionsStore(); st != nil {
		view, err := s.cfg.Swarms.BanditStatus(ctx)
		if err != nil {
			writeScheduledWakeErr(w, "experiments_bandit_status", err)
			return
		}
		snaps := view.Snapshots
		if rawLim := strings.TrimSpace(r.URL.Query().Get("limit")); rawLim != "" {
			customSnaps, lErr := st.ListBanditSnapshots(ctx, limit)
			if lErr != nil {
				writeScheduledWakeErr(w, "experiments_bandit_list", lErr)
				return
			}
			snaps = customSnaps
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"model":     view.Model,
			"snapshot":  view.Snapshot,
			"snapshots": nonNilSlice(snaps),
			"loaded":    view.Loaded,
		})
		return
	}
	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeScheduledWakeErr(w, "experiments_bandit_status_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"model":     nil,
			"snapshot":  nil,
			"snapshots": []decisions.BanditSnapshotMeta{},
			"loaded":    false,
		})
		return
	}
	snaps, err := st.ListBanditSnapshots(ctx, limit)
	if err != nil {
		writeScheduledWakeErr(w, "experiments_bandit_list", err)
		return
	}
	var (
		model    *decisions.BanditModel
		snapMeta *decisions.BanditSnapshotMeta
	)
	if len(snaps) > 0 {
		loaded, meta, loadErr := st.LoadLatestBanditSnapshot(ctx)
		if loadErr != nil {
			writeScheduledWakeErr(w, "experiments_bandit_load", loadErr)
			return
		}
		model = loaded
		snapMeta = meta
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"model":     model,
		"snapshot":  snapMeta,
		"snapshots": nonNilSlice(snaps),
		"loaded":    model != nil,
	})
}

func (s *Server) handleTelemetryExperimentsBanditRetrain(w http.ResponseWriter, r *http.Request) {
	var req banditRetrainReq
	if err := decodeExperimentJSONBody(r, &req, true); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = "api_retrain"
	}
	ctx := r.Context()
	if s.liveSwarmDecisionsStore() != nil {
		view, err := s.cfg.Swarms.RetrainBandit(ctx, reason)
		if err != nil {
			writeScheduledWakeErr(w, "experiments_bandit_retrain", err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"model":     view.Model,
			"snapshot":  view.Snapshot,
			"snapshots": nonNilSlice(view.Snapshots),
			"loaded":    view.Loaded,
		})
		return
	}
	st, owned, err := s.resolveExperimentStore(true)
	if err != nil {
		writeScheduledWakeErr(w, "experiments_bandit_retrain_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeErr(w, http.StatusServiceUnavailable, swarm.ErrDecisionsStoreUnavailable.Error())
		return
	}
	model, meta, err := st.RetrainBanditFromStore(ctx, time.Now().UTC(), reason)
	if err != nil {
		writeScheduledWakeErr(w, "experiments_bandit_retrain", err)
		return
	}
	snaps, listErr := st.ListBanditSnapshots(ctx, defaultBanditSnapshotsAPILimit)
	if listErr != nil {
		writeScheduledWakeErr(w, "experiments_bandit_list", listErr)
		return
	}
	metaCopy := meta
	writeJSON(w, http.StatusOK, map[string]any{
		"model":     model,
		"snapshot":  &metaCopy,
		"snapshots": nonNilSlice(snaps),
		"loaded":    model != nil,
	})
}
