package comlinkbridge

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/nectere/internal/telemetry"
)

// EventRing is a mutex-guarded 2-tier event ring separating non-droppable
// control/commitment events from droppable telemetry events.
type EventRing struct {
	mu               sync.Mutex
	notify           chan struct{}
	closed           bool
	cap              int
	highWater        int
	control          []Event
	controlHead      int
	telemetry        []Event
	telemetryHead    int
	droppedTelemetry atomic.Uint64
}

// NewEventRing constructs a 2-tier ring with capacity capSize (default DefaultEventRingCap = 4096).
func NewEventRing(capSize int) *EventRing {
	if capSize <= 0 {
		capSize = EventRingCapFromEnv()
	}
	hw := capSize * 3 / 4
	if hw < 1 {
		hw = 1
	}
	return &EventRing{
		notify:    make(chan struct{}, 1),
		cap:       capSize,
		highWater: hw,
		control:   make([]Event, 0, min(capSize, 256)),
		telemetry: make([]Event, 0, min(capSize, 256)),
	}
}

func isTelemetryOp(op string) bool {
	switch op {
	case OpHostHeartbeat, OpHostCapacity, OpBoardDelta, OpWorkspaceAnnounce, OpWorkspaceLeaseDelta, OpWorkspaceDigest:
		return true
	default:
		return false
	}
}

// isTelemetryEvent classifies inbound Comlink events into droppable telemetry
// (host_heartbeat, host_capacity, board_delta, workspace_announce, workspace_lease_delta)
// vs non-droppable control/commitment (including workspace_message and workspace_blackboard).
func isTelemetryEvent(ev Event) bool {
	if ev.Type != "say" || ev.Text == "" {
		return false
	}
	if ev.parsedOp != nil {
		return isTelemetryOp(ev.parsedOp.NectereOp)
	}
	// Fast substring prefilter avoids JSON decoding on ~55 KiB artifact_chunk frames
	// for synthetic Event structs pushed directly to EventRing in tests.
	if !strings.Contains(ev.Text, OpHostHeartbeat) &&
		!strings.Contains(ev.Text, OpHostCapacity) &&
		!strings.Contains(ev.Text, OpBoardDelta) &&
		!strings.Contains(ev.Text, OpWorkspaceAnnounce) &&
		!strings.Contains(ev.Text, OpWorkspaceLeaseDelta) &&
		!strings.Contains(ev.Text, OpWorkspaceDigest) {
		return false
	}
	var hdr struct {
		NectereOp string `json:"nectere_op"`
	}
	if json.Unmarshal([]byte(ev.Text), &hdr) != nil {
		return false
	}
	return isTelemetryOp(hdr.NectereOp)
}

// Push enqueues ev into either the non-droppable control tier or the droppable
// telemetry tier. Never blocks and never drops control/commitment frames.
func (r *EventRing) Push(ev Event) (dropped bool, underPressure bool, depth int) {
	isTel := isTelemetryEvent(ev)
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return false, false, 0
	}
	ctrlLen := len(r.control) - r.controlHead
	telLen := len(r.telemetry) - r.telemetryHead
	total := ctrlLen + telLen

	if isTel {
		if total >= r.cap {
			// Drop oldest telemetry when available to keep latest state fresh, or drop incoming.
			if telLen > 0 {
				r.telemetry[r.telemetryHead] = Event{}
				r.telemetryHead++
				r.telemetry = append(r.telemetry, ev)
				r.compactTelemetryLocked()
			}
			r.droppedTelemetry.Add(1)
			dropped = true
			underPressure = true
		} else {
			r.telemetry = append(r.telemetry, ev)
			telLen++
			total++
			if total >= r.highWater {
				underPressure = true
			}
		}
	} else {
		// Control/commitment tier: NEVER drop. Evict oldest telemetry if at capacity.
		if total >= r.cap && telLen > 0 {
			r.telemetry[r.telemetryHead] = Event{}
			r.telemetryHead++
			telLen--
			total--
			r.compactTelemetryLocked()
			r.droppedTelemetry.Add(1)
			dropped = true
			underPressure = true
		}
		r.control = append(r.control, ev)
		ctrlLen++
		total++
		if total >= r.highWater {
			underPressure = true
		}
	}
	depth = ctrlLen + telLen
	r.mu.Unlock()

	if dropped {
		telemetry.Default().Comlink.ObserveRingDrop("telemetry", 1)
	}
	if underPressure {
		telemetry.Default().Comlink.ObserveBackpressure()
	}

	select {
	case r.notify <- struct{}{}:
	default:
	}
	return dropped, underPressure, depth
}

// Pop blocks until an event is available (strictly prioritizing control/commitment
// events ahead of telemetry), the ring is closed and drained, or ctx is canceled.
func (r *EventRing) Pop(ctx context.Context) (Event, bool) {
	for {
		r.mu.Lock()
		if r.controlHead < len(r.control) {
			ev := r.control[r.controlHead]
			r.control[r.controlHead] = Event{}
			r.controlHead++
			r.compactControlLocked()
			r.mu.Unlock()
			return ev, true
		}
		if r.telemetryHead < len(r.telemetry) {
			ev := r.telemetry[r.telemetryHead]
			r.telemetry[r.telemetryHead] = Event{}
			r.telemetryHead++
			r.compactTelemetryLocked()
			r.mu.Unlock()
			return ev, true
		}
		if r.closed {
			r.mu.Unlock()
			return Event{}, false
		}
		r.mu.Unlock()

		select {
		case <-r.notify:
		case <-ctx.Done():
			return Event{}, false
		}
	}
}

// TryPop attempts a non-blocking pop prioritizing control over telemetry.
func (r *EventRing) TryPop() (Event, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.controlHead < len(r.control) {
		ev := r.control[r.controlHead]
		r.control[r.controlHead] = Event{}
		r.controlHead++
		r.compactControlLocked()
		return ev, true
	}
	if r.telemetryHead < len(r.telemetry) {
		ev := r.telemetry[r.telemetryHead]
		r.telemetry[r.telemetryHead] = Event{}
		r.telemetryHead++
		r.compactTelemetryLocked()
		return ev, true
	}
	return Event{}, false
}

// Close marks the ring closed and wakes any blocked Pop callers.
func (r *EventRing) Close() {
	r.mu.Lock()
	if !r.closed {
		r.closed = true
	}
	r.mu.Unlock()
	select {
	case r.notify <- struct{}{}:
	default:
	}
}

// Stats returns current (controlLen, telemetryLen, droppedTelemetry).
func (r *EventRing) Stats() (controlLen, telemetryLen int, dropped uint64) {
	r.mu.Lock()
	controlLen = len(r.control) - r.controlHead
	telemetryLen = len(r.telemetry) - r.telemetryHead
	r.mu.Unlock()
	return controlLen, telemetryLen, r.droppedTelemetry.Load()
}

// Cap returns the configured soft capacity of the 2-tier ring.
func (r *EventRing) Cap() int {
	return r.cap
}

func (r *EventRing) compactControlLocked() {
	live := len(r.control) - r.controlHead
	if live == 0 {
		if cap(r.control) > r.cap*2 {
			r.control = make([]Event, 0, min(r.cap, 256))
		} else {
			r.control = r.control[:0]
		}
		r.controlHead = 0
		return
	}
	if r.controlHead >= 64 && r.controlHead*2 >= len(r.control) {
		if cap(r.control) > max(live*4, 512) {
			next := make([]Event, live, max(live*2, 256))
			copy(next, r.control[r.controlHead:])
			r.control = next
		} else {
			copy(r.control, r.control[r.controlHead:])
			clear(r.control[live:])
			r.control = r.control[:live]
		}
		r.controlHead = 0
	}
}

func (r *EventRing) compactTelemetryLocked() {
	live := len(r.telemetry) - r.telemetryHead
	if live == 0 {
		if cap(r.telemetry) > r.cap*2 {
			r.telemetry = make([]Event, 0, min(r.cap, 256))
		} else {
			r.telemetry = r.telemetry[:0]
		}
		r.telemetryHead = 0
		return
	}
	if r.telemetryHead >= 64 && r.telemetryHead*2 >= len(r.telemetry) {
		if cap(r.telemetry) > max(live*4, 512) {
			next := make([]Event, live, max(live*2, 256))
			copy(next, r.telemetry[r.telemetryHead:])
			r.telemetry = next
		} else {
			copy(r.telemetry, r.telemetry[r.telemetryHead:])
			clear(r.telemetry[live:])
			r.telemetry = r.telemetry[:live]
		}
		r.telemetryHead = 0
	}
}
