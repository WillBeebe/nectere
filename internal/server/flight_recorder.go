package server

import (
	"net/http"
	"regexp"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// Bounded, operator-only playback. Keep this projection independent of the
// shared history wire format. Never include raw board text or trial notes.
const flightLimit = 1000

type flightEvent struct {
	Action string `json:"action"`
	Task   string `json:"task,omitempty"`
	Seq    uint64 `json:"seq"`
	At     int64  `json:"at"`
}

type flightTrial struct {
	Task       string  `json:"task"`
	Experiment string  `json:"experiment"`
	Arm        string  `json:"arm"`
	Model      string  `json:"model,omitempty"`
	Schedule   string  `json:"schedule,omitempty"`
	Started    int64   `json:"started"`
	Finished   int64   `json:"finished"`
	Duration   int64   `json:"duration"`
	Stage      int64   `json:"stage"`
	Pct        int     `json:"pct"`
	Quota      float64 `json:"quota"`
	Worker     float64 `json:"worker"`
	Verifier   float64 `json:"verifier"`
	CostUSD    float64 `json:"cost_usd"`
	CostKnown  bool    `json:"cost_known"`
	RateLimits int     `json:"rate_limits"`
	UsageKnown bool    `json:"usage_known"`
	Accepted   bool    `json:"accepted"`
	Dissents   int     `json:"dissents"`
	Reworks    int     `json:"reworks"`
}

type flightRoute struct {
	Task      string `json:"task,omitempty"`
	Role      string `json:"role,omitempty"`
	Requested string `json:"requested,omitempty"`
	Model     string `json:"model,omitempty"`
	Reason    string `json:"reason,omitempty"`
	At        int64  `json:"at"`
}

type flightRecord struct {
	ID       string        `json:"swarm_id"`
	BoardSeq uint64        `json:"board_seq"`
	Partial  bool          `json:"partial"`
	Events   []flightEvent `json:"events"`
	Trials   []flightTrial `json:"trials"`
	Routes   []flightRoute `json:"routes"`
}

var flightActions = []string{"swarm_stalled", "swarm_stalled_recovered", "swarm_completed", "swarm_cancelled", "swarm_pruned",
	"task_claimed", "work_reported", "witness_reviewed", "task_finalized"}

var flightReasonCode = regexp.MustCompile("^[a-zA-Z0-9_.-]{1,80}$")

func (f *flightRecord) addBoard(b *swarm.BoardWindowResult) {
	if b == nil {
		f.Partial = true
		return
	}
	f.BoardSeq = b.HeadSeq
	f.Partial = b.Truncated || b.HasMore || b.OmittedCount > 0
	for _, e := range b.Entries {
		if !slices.Contains(flightActions, e.Action) {
			continue
		}
		if e.Timestamp.IsZero() || e.Seq == 0 {
			f.Partial = true
			continue
		}
		f.Events = append(f.Events, flightEvent{Action: e.Action, Task: e.TaskName, Seq: e.Seq, At: e.Timestamp.UnixMilli()})
	}
}

func (f *flightRecord) addTrials(trials []decisions.ExperimentTrial) {
	for _, t := range trials {
		if t.SwarmID != f.ID {
			continue
		}
		if len(f.Trials) == flightLimit {
			f.Partial = true
			break
		}
		stage := t.StageAtNs
		if stage > 0 {
			stage /= int64(time.Millisecond)
		}
		f.Trials = append(f.Trials, flightTrial{
			Task: t.TaskName, Experiment: t.ExperimentID, Arm: t.Arm, Model: t.ModelID,
			Schedule: t.FariScheduleSHA256, Stage: stage, Pct: t.TreatmentPct,
			Started: t.StartedAtNs / int64(time.Millisecond), Finished: t.CompletedAtNs / int64(time.Millisecond), Duration: t.DurationMs,
			CostUSD: t.CostUSD, CostKnown: t.CostValid, RateLimits: t.Bucket429Count,
			Worker: t.WorkerWTU, Verifier: t.VerifierWTU, UsageKnown: t.WTUValid && t.WTUVersion > 0,
			Accepted: t.Accepted, Quota: t.QuotaPctAtClaim, Dissents: t.DissentCount, Reworks: t.ReworkCount,
		})
	}
}

func (f *flightRecord) addRoutes(routes []decisions.RoutingEvent) {
	for _, r := range routes {
		if r.SwarmID != f.ID {
			continue
		}
		if len(f.Routes) == flightLimit {
			f.Partial = true
			break
		}
		code := r.Reason
		if !flightReasonCode.MatchString(code) {
			code = ""
		}
		f.Routes = append(f.Routes, flightRoute{Task: r.TaskName, Role: r.Role,
			Requested: r.RequestedModel, Model: r.ChosenModel, Reason: code, At: r.CreatedAtNs / int64(time.Millisecond)})
	}
}

func (s *Server) handleFlightRecorder(w http.ResponseWriter, r *http.Request) {
	if !s.isOperatorRequest(r) {
		writeErr(w, http.StatusForbidden, "operator view only")
		return
	}
	m := s.cfg.Swarms
	if m == nil {
		writeErr(w, http.StatusServiceUnavailable, "swarm manager unavailable")
		return
	}
	id := r.PathValue("id")
	if _, ok := m.GetSwarmReadOnly(id); !ok {
		writeErr(w, http.StatusNotFound, "local swarm not found")
		return
	}
	f := flightRecord{ID: id, Events: []flightEvent{}, Trials: []flightTrial{}, Routes: []flightRoute{}}
	tail, unread := true, false
	b, err := m.ReadBoardWithOptions(swarm.ReadBoardOptions{
		SwarmID: id, Tail: &tail, UnreadOnly: &unread, SinceSeqExplicit: true, Limit: flightLimit,
		Format: "compact", Kinds: []string{swarm.BoardKindSystem, swarm.BoardKindCommitment}, Actions: flightActions,
	})
	f.addBoard(b)
	if err != nil {
		f.Partial = true
	}
	store, owned, err := s.resolveExperimentStore(false)
	if owned != nil {
		defer owned.Close()
	}
	if err != nil {
		f.Partial = true
	}
	if store != nil {
		trials, err := store.ListExperimentTrials(r.Context(), decisions.ExperimentTrialFilter{SwarmID: id, Limit: flightLimit + 1})
		if err != nil {
			f.Partial = true
		}
		f.addTrials(trials)
		routes, err := store.ListRoutingEvents(r.Context(), decisions.RoutingEventFilter{SwarmID: id, Limit: flightLimit + 1})
		if err != nil {
			f.Partial = true
		}
		f.addRoutes(routes)
	}
	w.Header().Set("Cache-Control", "private, no-store")
	writeJSONCompressed(w, r, http.StatusOK, f, true)
}
