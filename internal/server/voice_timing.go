package server

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/WillBeebe/fari/wire/fari4/media"
	"github.com/WillBeebe/nectere/v2/internal/conversation/answered"
	"github.com/WillBeebe/nectere/v2/internal/conversation/timing"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph/timingapi"
)

// Reserve capacity before dialing. A continuation is single-use, never
// names another swarm and cannot extend the original window deadline.
const maxTimingCalls = 8

type timingRegistry struct {
	mu     sync.Mutex
	active map[string]*timingCall
	closed bool
}

type timingCall struct {
	mu       sync.Mutex
	pair     *timing.Pair
	binding  timing.Binding
	auth     *timing.Authorization
	deadline time.Time
	timer    *time.Timer
	next     string
}

// acquire returns a locked call. Never wait on an individual call under
// the registry lock, including while another request is committing.
func (r *timingRegistry) acquire(id string, open bool) (*timingCall, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, http.StatusServiceUnavailable
	}
	c := r.active[id]
	if open {
		if c != nil {
			return nil, http.StatusConflict
		}
		if len(r.active) >= maxTimingCalls {
			return nil, http.StatusTooManyRequests
		}
		if r.active == nil {
			r.active = make(map[string]*timingCall)
		}
		c = &timingCall{}
		r.active[id] = c
	}
	if c == nil || !c.mu.TryLock() {
		return nil, http.StatusConflict
	}
	return c, http.StatusOK
}

// drop is idempotent. The timer may fire while the final step is in flight.
// Caller holds c.mu.
func (r *timingRegistry) drop(id string, c *timingCall) {
	if c.timer != nil {
		c.timer.Stop()
	}
	if c.pair != nil {
		c.pair.Close()
		c.pair, c.auth = nil, nil
	}
	c.next = ""
	r.mu.Lock()
	if r.active[id] == c {
		delete(r.active, id)
	}
	r.mu.Unlock()
}

func (r *timingRegistry) close() {
	r.mu.Lock()
	r.closed = true
	active := r.active
	r.active = nil
	r.mu.Unlock()
	for id, c := range active {
		c.mu.Lock()
		r.drop(id, c)
		c.mu.Unlock()
	}
}

func (s *Server) handleVoiceTiming(w http.ResponseWriter, r *http.Request) {
	if !s.isOperatorRequest(r) {
		writeErr(w, http.StatusForbidden, "voice timing requires operator access")
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, timingapi.MaxStepBytes))
	if err != nil {
		writeDecodeErr(w, err, "invalid voice timing request")
		return
	}
	step, err := timingapi.Parse(raw, false)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	var coordinator string
	if step.Kind == "open" {
		m, snap, ok := s.swarmTarget(w, r, true)
		if !ok {
			return
		}
		if m.TurnLoopService() == nil {
			writeErr(w, http.StatusServiceUnavailable, "voice timing requires TurnLoop")
			return
		}
		if snap.CoordinatorConvID == "" || snap.Tasks[step.HoldIfYes] == nil {
			writeErr(w, http.StatusConflict, "voice timing hold unavailable")
			return
		}
		coordinator = snap.CoordinatorConvID
	}
	reply, status := s.timingStep(r.Context(), r.PathValue("id"), coordinator, step)
	if status != http.StatusOK {
		writeErr(w, status, "voice timing step unavailable")
		return
	}
	writeJSON(w, status, reply)
}

func (s *Server) timingStep(ctx context.Context, id, coordinator string, step timingapi.Step) (timingapi.Reply, int) {
	open := step.Kind == "open"
	c, code := s.timingCalls.acquire(id, open)
	if c == nil {
		return timingapi.Reply{}, code
	}
	defer c.mu.Unlock()
	if !open && subtle.ConstantTimeCompare([]byte(c.next), []byte(step.Continuation)) != 1 {
		return timingapi.Reply{}, http.StatusConflict
	}
	keep := false
	defer func() {
		if !keep {
			s.timingCalls.drop(id, c)
		}
	}()
	if ctx.Err() != nil {
		return timingapi.Reply{}, http.StatusConflict
	}
	var out timingapi.Reply
	if open {
		if !s.openTimingCall(c, id, coordinator, step.HoldIfYes) {
			return out, http.StatusConflict
		}
		out.Status = "open"
	} else {
		if !time.Now().Before(c.deadline) {
			return out, http.StatusConflict
		}
		e, err := c.observe(step)
		if err != nil {
			return out, http.StatusConflict
		}
		reply := e.Reply()
		out = timingapi.Reply{
			Status: reply.Status, Verdict: reply.Verdict, Revision: reply.Revision,
			Receipt: reply.Receipt, PeakBytes: reply.PeakBytes, Gaps: reply.Gaps, Dropped: reply.Dropped,
		}
		if step.Kind == "finish" && e.FinalYes() {
			applyCtx, cancel := context.WithDeadline(ctx, c.deadline)
			defer cancel()
			applied, err := c.auth.Apply(applyCtx, e)
			if !applied {
				return timingapi.Reply{}, http.StatusConflict
			}
			out.Applied, out.Checkpoint = true, err == nil
			if err != nil {
				out.Error = "hold committed, checkpoint failed"
			}
			s.invalidateSwarmSnapshotCache(id)
			snap, _ := s.cfg.Swarms.GetSwarmReadOnly(id)
			s.broadcastSwarmImmediate(id, snap, "task_held")
		}
		if step.Kind == "cancel" || step.Kind == "finish" {
			return out, http.StatusOK
		}
		if out.Status == "" {
			out.Status = "waiting"
		}
		if out.Status != "waiting" && out.Status != "preview" {
			return timingapi.Reply{}, http.StatusConflict
		}
	}
	if ctx.Err() != nil || !time.Now().Before(c.deadline) {
		return timingapi.Reply{}, http.StatusConflict
	}
	c.next = rand.Text()
	out.Continuation = c.next
	keep = true
	return out, http.StatusOK
}

func (s *Server) openTimingCall(c *timingCall, id, coordinator, task string) bool {
	voice, err := s.ensureVoiceHub().GetOrCreate(id)
	if err != nil {
		return false
	}
	c.deadline = time.Now().Add(time.Duration(timing.Contract().DeadlineMS) * time.Millisecond)
	c.pair, err = timing.NewPair()
	if err != nil {
		return false
	}
	c.binding = c.pair.Binding()
	c.auth, err = timing.Prepare(s.cfg.Swarms, voice, c.pair, swarm.HoldTaskRequest{
		SwarmID: id, CallerConvID: coordinator, TaskName: task,
		Reason: "Operator approved timing check",
	}, c.deadline)
	if err != nil {
		return false
	}
	c.timer = time.AfterFunc(time.Until(c.deadline), func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		s.timingCalls.drop(id, c)
	})
	return true
}

func (c *timingCall) observe(step timingapi.Step) (timing.Evidence, error) {
	switch step.Kind {
	case "still":
		return c.pair.Still(c.binding, step.Data)
	case "video":
		start := int64(*step.Slot) * answered.DurationMS
		return c.pair.Video(c.binding, media.Interval{Start: start, End: start + answered.DurationMS}, step.Data)
	case "audio":
		return c.pair.Audio(c.binding, uint64(*step.Slot), step.Data)
	case "caption":
		return c.pair.Caption(c.binding, step.Revision, step.Text, step.Partial)
	case "finish":
		return c.pair.Finish()
	case "cancel":
		return c.pair.Cancel()
	default:
		return timing.Evidence{}, media.ErrInvalid
	}
}
