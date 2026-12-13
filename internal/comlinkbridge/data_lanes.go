package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// EnvComlinkDataLanes configures the number of striped Comlink data calls
	// opened per online verified v2 peer (0 disables; clamped to [0, 8]).
	EnvComlinkDataLanes = "NECTERE_COMLINK_DATA_LANES"
	// EnvComlinkTaskBatchMs configures the micro-batch coalescing window in
	// milliseconds for OpTaskDispatchBatch (0 disables; default 12ms in Start).
	EnvComlinkTaskBatchMs = "NECTERE_COMLINK_TASK_BATCH_MS"

	DefaultComlinkDataLanes = 4
	MaxComlinkDataLanes     = 8

	DefaultTaskBatchWindow   = 12 * time.Millisecond
	DefaultTaskBatchMaxOps   = 16
	DefaultTaskBatchMaxBytes = 48 * 1024 // strictly below FrameChunkTriggerBytes (56000)

	// Wire capability tags advertised in OpHostHello / HostCapacity.Capabilities.
	ComlinkCapDataLanes = "data_lanes_v1"
	ComlinkCapTaskBatch = "task_dispatch_batch_v1"

	// Wire ops for striped data-lane binding and micro-batched task dispatch.
	OpLaneBind          = "lane_bind"
	OpTaskDispatchBatch = "task_dispatch_batch"

	dataLaneDialCooldown = 5 * time.Second
)

type dataLane struct {
	callID    string
	inbound   bool
	answered  bool
	confirmed bool
	inFlight  atomic.Int64
	answerCh  chan struct{}
}

func closeDataLaneAnswerChLocked(l *dataLane) {
	if l == nil || l.answerCh == nil {
		return
	}
	close(l.answerCh)
	l.answerCh = nil
}

// DataLanesFromEnv returns the configured per-peer striped data-lane count
// (NECTERE_COMLINK_DATA_LANES, defaulting to DefaultComlinkDataLanes=4 in prod,
// clamped to [0, MaxComlinkDataLanes]).
func DataLanesFromEnv() int {
	raw := strings.TrimSpace(os.Getenv(EnvComlinkDataLanes))
	if raw == "" {
		return DefaultComlinkDataLanes
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return DefaultComlinkDataLanes
	}
	if n < 0 {
		return 0
	}
	if n > MaxComlinkDataLanes {
		return MaxComlinkDataLanes
	}
	return n
}

// TaskBatchWindowFromEnv returns the micro-batch coalescing window for
// OpTaskDispatchBatch (NECTERE_COMLINK_TASK_BATCH_MS, defaulting to 12ms,
// 0 disables, clamped to [0, 250ms]).
func TaskBatchWindowFromEnv() time.Duration {
	raw := strings.TrimSpace(os.Getenv(EnvComlinkTaskBatchMs))
	if raw == "" {
		return DefaultTaskBatchWindow
	}
	ms, err := strconv.Atoi(raw)
	if err != nil {
		return DefaultTaskBatchWindow
	}
	if ms <= 0 {
		return 0
	}
	if ms > 250 {
		ms = 250
	}
	return time.Duration(ms) * time.Millisecond
}

// isDataLaneOp reports whether op should be striped across secondary data lanes
// to isolate control/heartbeat frames on c.callID from bursty worker/review RPCs.
func isDataLaneOp(op string) bool {
	switch op {
	case OpTaskDispatch,
		OpTaskDispatchBatch,
		OpReviewRequest,
		OpWorkReport,
		OpWitnessReview,
		OpAccordVoteRequest,
		OpAccordVoteSubmit,
		OpBoardDelta,
		OpBlackboardPromote,
		OpChildSwarmDispatch,
		OpChildSwarmPrune,
		OpChildRollupReturn,
		OpPacketManifest,
		OpPacketData,
		OpPacketHave,
		OpPacketWant,
		OpPacketAck,
		OpPacketSeal:
		return true
	default:
		return false
	}
}

func (f *PeerSessions) desiredDataLaneCountLocked() int {
	if f == nil {
		return 0
	}
	if f.dataLaneCount > 0 {
		if f.dataLaneCount > MaxComlinkDataLanes {
			return MaxComlinkDataLanes
		}
		return f.dataLaneCount
	}
	if raw := strings.TrimSpace(os.Getenv(EnvComlinkDataLanes)); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			if n > MaxComlinkDataLanes {
				return MaxComlinkDataLanes
			}
			return n
		}
	}
	return 0
}

func (f *PeerSessions) effectiveTaskBatchWindow() time.Duration {
	if f == nil {
		return 0
	}
	if f.taskBatchWindow > 0 {
		return f.taskBatchWindow
	}
	if raw := strings.TrimSpace(os.Getenv(EnvComlinkTaskBatchMs)); raw != "" {
		if ms, err := strconv.Atoi(raw); err == nil && ms > 0 {
			if ms > 250 {
				ms = 250
			}
			return time.Duration(ms) * time.Millisecond
		}
	}
	return 0
}

func (f *PeerSessions) canAcceptInboundPendingLaneLocked(c *hostCircuit, inboundCallID string) bool {
	if c == nil || c.state != CircuitOnline || c.protoVersion != ComlinkProtoV2 || !c.helloVerified {
		return false
	}
	if c.callID == "" || c.callID == inboundCallID {
		return false
	}
	if !capabilitySliceContains(c.peerCapabilities, ComlinkCapDataLanes) {
		return false
	}
	if c.bulkCallID == "" {
		// Let canAcceptInboundBulkLaneLocked handle the first secondary ring when DualLane is on,
		// then promote to data lane in handleSay if OpLaneBind{LaneKind:"data"} arrives.
		if f.isDualLaneEnabledLocked() {
			return false
		}
	}
	if len(c.dataLanes)+len(c.pendingInboundLanes) >= MaxComlinkDataLanes*2 {
		return false
	}
	return true
}

func (f *PeerSessions) registerDataLaneLocked(c *hostCircuit, peerNum, callID string, inbound, answered, confirmed bool) *dataLane {
	if c == nil || callID == "" || callID == c.callID {
		return nil
	}
	if c.dataLaneByCall == nil {
		c.dataLaneByCall = make(map[string]*dataLane)
	}
	if existing, ok := c.dataLaneByCall[callID]; ok && existing != nil {
		if answered {
			existing.answered = true
			closeDataLaneAnswerChLocked(existing)
		}
		if confirmed {
			existing.confirmed = true
		}
		return existing
	}
	lane := &dataLane{
		callID:    callID,
		inbound:   inbound,
		answered:  answered,
		confirmed: confirmed,
	}
	if !answered {
		lane.answerCh = make(chan struct{})
	}
	c.dataLanes = append(c.dataLanes, lane)
	c.dataLaneByCall[callID] = lane
	f.callToPeer[callID] = peerNum
	if c.pendingInboundLanes != nil {
		delete(c.pendingInboundLanes, callID)
	}
	return lane
}

func (f *PeerSessions) removeDataLaneLocked(c *hostCircuit, callID string) bool {
	if c == nil || callID == "" {
		return false
	}
	removed := false
	if c.pendingInboundLanes != nil {
		if _, ok := c.pendingInboundLanes[callID]; ok {
			delete(c.pendingInboundLanes, callID)
			removed = true
		}
	}
	if c.dataLaneByCall != nil {
		if lane, ok := c.dataLaneByCall[callID]; ok {
			delete(c.dataLaneByCall, callID)
			closeDataLaneAnswerChLocked(lane)
			for i, cur := range c.dataLanes {
				if cur == lane {
					c.dataLanes = append(c.dataLanes[:i], c.dataLanes[i+1:]...)
					break
				}
			}
			removed = true
		}
	}
	if removed {
		delete(f.callToPeer, callID)
		c.dataDropAt = time.Now()
	}
	return removed
}

func (f *PeerSessions) clearAllDataLanesLocked(c *hostCircuit) []string {
	if c == nil {
		return nil
	}
	var callIDs []string
	for _, lane := range c.dataLanes {
		if lane == nil || lane.callID == "" {
			continue
		}
		callIDs = append(callIDs, lane.callID)
		delete(f.callToPeer, lane.callID)
		closeDataLaneAnswerChLocked(lane)
	}
	c.dataLanes = nil
	c.dataLaneByCall = nil
	for cid := range c.pendingInboundLanes {
		callIDs = append(callIDs, cid)
		delete(f.callToPeer, cid)
	}
	c.pendingInboundLanes = nil
	c.dataDialing = false
	return callIDs
}

// promotePendingLaneToBulkLocked promotes a pending inbound call into c.bulkCallID
// if bulk transfer traffic arrives on it before an earlier unconfirmed bulk candidate
// was reclassified as a data lane.
func (f *PeerSessions) promotePendingLaneToBulkLocked(c *hostCircuit, peerNum, callID string) bool {
	if c == nil || callID == "" || callID == c.callID {
		return false
	}
	if c.pendingInboundLanes == nil {
		return false
	}
	if _, ok := c.pendingInboundLanes[callID]; !ok {
		return false
	}
	delete(c.pendingInboundLanes, callID)
	if c.bulkCallID != "" && c.bulkCallID != callID && !c.bulkConfirmed {
		c.pendingInboundLanes[c.bulkCallID] = time.Now()
		closeBulkAnswerChLocked(c)
	}
	c.bulkCallID = callID
	c.bulkInbound = true
	c.bulkAnswered = true
	c.bulkConfirmed = true
	closeBulkAnswerChLocked(c)
	f.callToPeer[callID] = peerNum
	return true
}

// promoteDataLaneFromOpLocked binds an inbound secondary call (either tentatively
// placed in c.bulkCallID before bulk confirmation, or held in c.pendingInboundLanes)
// as a confirmed striped data lane when OpLaneBind{LaneKind: "data"} arrives.
func (f *PeerSessions) promoteDataLaneFromOpLocked(c *hostCircuit, peerNum, callID string) bool {
	if c == nil || callID == "" || callID == c.callID {
		return false
	}
	if c.bulkCallID == callID && !c.bulkConfirmed {
		c.bulkCallID = ""
		c.bulkInbound = false
		c.bulkAnswered = false
		c.bulkConfirmed = false
		closeBulkAnswerChLocked(c)
	}
	f.registerDataLaneLocked(c, peerNum, callID, true, true, true)
	return true
}

// acquireDataLaneCall selects the least-loaded answered+confirmed striped data lane
// for peerNum (failing open to fallbackCallID if none are ready yet).
func (f *PeerSessions) acquireDataLaneCall(peerNum, fallbackCallID string) (string, func()) {
	if f == nil || peerNum == "" {
		return fallbackCallID, nil
	}
	f.mu.lockInternal()
	c := f.circuits[peerNum]
	if c == nil || len(c.dataLanes) == 0 {
		f.mu.unlockInternal()
		return fallbackCallID, nil
	}
	n := len(c.dataLanes)
	start := int(f.dataLaneRR.Add(1)-1) % n
	var best *dataLane
	var bestLoad int64 = 1<<62 - 1
	for i := 0; i < n; i++ {
		lane := c.dataLanes[(start+i)%n]
		if lane == nil || !lane.answered || !lane.confirmed || lane.callID == "" {
			continue
		}
		load := lane.inFlight.Load()
		if load < bestLoad {
			best = lane
			bestLoad = load
			if load == 0 {
				break
			}
		}
	}
	if best == nil {
		f.mu.unlockInternal()
		return fallbackCallID, nil
	}
	callID := best.callID
	best.inFlight.Add(1)
	f.mu.unlockInternal()
	return callID, func() { best.inFlight.Add(-1) }
}

// ensureDataLanesAsync lazily dials up to desiredDataLaneCountLocked() parallel
// Comlink calls for peerNum in the background without ever blocking the caller.
func (f *PeerSessions) ensureDataLanesAsync(peerNum string) {
	if f == nil || peerNum == "" {
		return
	}
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return
	}
	target := f.desiredDataLaneCountLocked()
	if target <= 0 {
		f.mu.Unlock()
		return
	}
	c := f.circuits[peerNum]
	if c == nil || c.state != CircuitOnline || c.protoVersion != ComlinkProtoV2 || !c.helloVerified || c.callID == "" {
		f.mu.Unlock()
		return
	}
	if !capabilitySliceContains(c.peerCapabilities, ComlinkCapDataLanes) {
		f.mu.Unlock()
		return
	}
	if c.dataDialing || len(c.dataLanes) >= target {
		f.mu.Unlock()
		return
	}
	if !c.dataDropAt.IsZero() && time.Since(c.dataDropAt) < dataLaneDialCooldown {
		f.mu.Unlock()
		return
	}
	client := f.client
	if client == nil {
		f.mu.Unlock()
		return
	}
	needed := target - len(c.dataLanes)
	ctrlCallID := c.callID
	c.dataDialing = true
	f.mu.Unlock()

	go f.dialDataLanesBG(peerNum, ctrlCallID, client, needed)
}

func (f *PeerSessions) dialDataLanesBG(peerNum, ctrlCallID string, client *Client, needed int) {
	defer func() {
		f.mu.Lock()
		if c := f.circuits[peerNum]; c != nil {
			c.dataDialing = false
		}
		f.mu.Unlock()
	}()
	if needed <= 0 || client == nil {
		return
	}
	var wg sync.WaitGroup
	for i := 0; i < needed; i++ {
		laneIdx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			dialCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			laneCallID, err := client.Dial(dialCtx, peerNum)
			laneCallID = strings.TrimSpace(laneCallID)
			if err != nil || laneCallID == "" {
				f.mu.Lock()
				if cur := f.circuits[peerNum]; cur != nil {
					cur.dataDropAt = time.Now()
				}
				f.mu.Unlock()
				return
			}
			f.mu.Lock()
			cur := f.circuits[peerNum]
			valid := !f.closed && cur != nil && cur.state == CircuitOnline &&
				cur.callID == ctrlCallID && cur.protoVersion == ComlinkProtoV2 && cur.helloVerified
			if !valid {
				_, owned := f.callToPeer[laneCallID]
				f.mu.Unlock()
				if !owned {
					huCtx, huCancel := context.WithTimeout(context.Background(), 3*time.Second)
					_ = client.Hangup(huCtx, laneCallID)
					huCancel()
				}
				return
			}
			// Check if an early "answer" arrived while Dial() was returning.
			earlyAnswered := false
			if cur.earlyDataAnswers != nil {
				if cur.earlyDataAnswers[laneCallID] {
					earlyAnswered = true
					delete(cur.earlyDataAnswers, laneCallID)
				}
			}
			lane := f.registerDataLaneLocked(cur, peerNum, laneCallID, false, earlyAnswered, false)
			var waitCh chan struct{}
			if lane != nil && !lane.answered {
				waitCh = lane.answerCh
			}
			f.mu.Unlock()

			if waitCh != nil {
				t := time.NewTimer(5 * time.Second)
				select {
				case <-waitCh:
					t.Stop()
				case <-t.C:
					// Peer did not answer in time; clean up orphan data lane.
					f.mu.Lock()
					if cur2 := f.circuits[peerNum]; cur2 != nil {
						f.removeDataLaneLocked(cur2, laneCallID)
					}
					f.mu.Unlock()
					huCtx, huCancel := context.WithTimeout(context.Background(), 3*time.Second)
					_ = client.Hangup(huCtx, laneCallID)
					huCancel()
					return
				}
			}
			f.mu.lockInternal()
			closed := f.closed
			f.mu.unlockInternal()
			if closed {
				return
			}
			f.sendLaneBindFrame(peerNum, laneCallID, client, laneIdx)
		}()
	}
	wg.Wait()
}

func (f *PeerSessions) sendLaneBindFrame(peerNum, laneCallID string, client *Client, laneIdx int) {
	if client == nil || laneCallID == "" {
		return
	}
	bindMsg := remoteOpMessage{
		NectereOp:    OpLaneBind,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        newMsgID(),
		LaneKind:     "data",
		LaneIndex:    laneIdx,
	}
	raw, err := json.Marshal(bindMsg)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.SayFrame(ctx, laneCallID, string(raw)); err != nil {
		log.Printf("[comlinkbridge/federation] lane_bind send failed on %s (peer %.16s): %v", laneCallID, peerNum, err)
		f.mu.Lock()
		if cur := f.circuits[peerNum]; cur != nil {
			f.removeDataLaneLocked(cur, laneCallID)
		}
		f.mu.Unlock()
		return
	}
	f.mu.Lock()
	if cur := f.circuits[peerNum]; cur != nil {
		if lane := cur.dataLaneByCall[laneCallID]; lane != nil {
			lane.answered = true
			lane.confirmed = true
		}
		f.publishPeerDirSnapshotLocked()
	}
	f.mu.Unlock()
}

// ActiveDataLaneCount returns the count of answered+confirmed striped data lanes
// for peerNumber (used by tests and diagnostics).
func (f *PeerSessions) ActiveDataLaneCount(peerNumber string) int {
	if f == nil {
		return 0
	}
	f.mu.lockInternal()
	defer f.mu.unlockInternal()
	c := f.circuits[peerNumber]
	if c == nil {
		return 0
	}
	n := 0
	for _, lane := range c.dataLanes {
		if lane != nil && lane.answered && lane.confirmed {
			n++
		}
	}
	return n
}

// --- Micro-batched OpTaskDispatchBatch coalescing ---

type taskBatchWaiter struct {
	op       remoteOpMessage
	rawBytes int
	errCh    chan error
}

type peerTaskBatch struct {
	peerNum    string
	callID     string
	items      []taskBatchWaiter
	totalBytes int
	timer      *time.Timer
}

// enqueueTaskDispatchBatch coalesces bursty OpTaskDispatch frames destined for
// the same peer into a single OpTaskDispatchBatch frame (<=16 ops, <=48 KiB)
// flushed immediately on capacity or after f.effectiveTaskBatchWindow() (default 12ms).
func (f *PeerSessions) enqueueTaskDispatchBatch(ctx context.Context, peerNum, callID string, op remoteOpMessage, raw []byte) error {
	window := f.effectiveTaskBatchWindow()
	if window <= 0 || len(raw) > DefaultTaskBatchMaxBytes/2 {
		return f.sendFrameOrQueue(ctx, peerNum, callID, op, raw)
	}
	waiter := taskBatchWaiter{
		op:       op,
		rawBytes: len(raw),
		errCh:    make(chan error, 1),
	}

	var flushNow *peerTaskBatch
	f.taskBatchMu.Lock()
	if f.taskBatches == nil {
		f.taskBatches = make(map[string]*peerTaskBatch)
	}
	b := f.taskBatches[peerNum]
	if b != nil && (len(b.items) >= DefaultTaskBatchMaxOps || b.totalBytes+len(raw)+4 > DefaultTaskBatchMaxBytes) {
		// Flush existing full batch first, then start a new batch for this waiter.
		if b.timer != nil {
			b.timer.Stop()
			b.timer = nil
		}
		flushNow = b
		delete(f.taskBatches, peerNum)
		b = nil
	}
	if b == nil {
		b = &peerTaskBatch{
			peerNum: peerNum,
			callID:  callID,
		}
		f.taskBatches[peerNum] = b
		captured := b
		b.timer = time.AfterFunc(window, func() {
			f.flushPeerTaskBatchIfCurrent(peerNum, captured)
		})
	}
	b.items = append(b.items, waiter)
	b.totalBytes += len(raw) + 4
	if len(b.items) >= DefaultTaskBatchMaxOps || b.totalBytes >= DefaultTaskBatchMaxBytes {
		if b.timer != nil {
			b.timer.Stop()
			b.timer = nil
		}
		if flushNow != nil {
			// Flush both batches concurrently.
			first := flushNow
			go f.executeTaskBatchFlush(first)
		}
		flushNow = b
		delete(f.taskBatches, peerNum)
	}
	f.taskBatchMu.Unlock()

	if flushNow != nil {
		go f.executeTaskBatchFlush(flushNow)
	}

	select {
	case err := <-waiter.errCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *PeerSessions) flushPeerTaskBatchIfCurrent(peerNum string, expected *peerTaskBatch) {
	f.taskBatchMu.Lock()
	if f.taskBatches[peerNum] != expected {
		f.taskBatchMu.Unlock()
		return
	}
	delete(f.taskBatches, peerNum)
	if expected.timer != nil {
		expected.timer.Stop()
		expected.timer = nil
	}
	f.taskBatchMu.Unlock()
	f.executeTaskBatchFlush(expected)
}

func (f *PeerSessions) closeTaskBatches() {
	if f == nil {
		return
	}
	f.taskBatchMu.Lock()
	batches := f.taskBatches
	f.taskBatches = nil
	f.taskBatchMu.Unlock()
	closeErr := errors.New("federation bridge closed")
	for _, b := range batches {
		if b == nil {
			continue
		}
		if b.timer != nil {
			b.timer.Stop()
			b.timer = nil
		}
		for _, it := range b.items {
			it.errCh <- closeErr
		}
	}
}

func (f *PeerSessions) executeTaskBatchFlush(b *peerTaskBatch) {
	if b == nil || len(b.items) == 0 {
		return
	}
	sendCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	callID := b.callID
	f.mu.lockInternal()
	if f.closed {
		f.mu.unlockInternal()
		closeErr := errors.New("federation bridge closed")
		for _, it := range b.items {
			it.errCh <- closeErr
		}
		return
	}
	if c := f.circuits[b.peerNum]; c != nil && c.callID != "" {
		callID = c.callID
	}
	f.mu.unlockInternal()

	if len(b.items) == 1 {
		op := b.items[0].op
		raw, err := json.Marshal(op)
		if err == nil {
			err = f.sendFrameOrQueue(sendCtx, b.peerNum, callID, op, raw)
		}
		b.items[0].errCh <- err
		return
	}

	ops := make([]remoteOpMessage, len(b.items))
	for i, it := range b.items {
		ops[i] = it.op
	}
	batchMsg := remoteOpMessage{
		NectereOp:    OpTaskDispatchBatch,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        newMsgID(),
		BatchOps:     ops,
	}
	raw, err := json.Marshal(batchMsg)
	if err == nil && len(raw) > MaxEventTextBytes {
		err = ErrFrameTooLarge
	}
	if err != nil {
		// Fall back to individual sends if marshaled batch unexpectedly exceeds frame cap.
		for _, it := range b.items {
			sRaw, mErr := json.Marshal(it.op)
			if mErr != nil {
				it.errCh <- mErr
				continue
			}
			it.errCh <- f.sendFrameOrQueue(sendCtx, b.peerNum, callID, it.op, sRaw)
		}
		return
	}
	sendErr := f.sendFrameOrQueue(sendCtx, b.peerNum, callID, batchMsg, raw)
	for _, it := range b.items {
		it.errCh <- sendErr
	}
}

// dispatchAgreementAsync runs best-effort openProtocolAgreement off the critical
// task-dispatch path (and onto a striped data lane when available) so 70+ parallel
// spawns never serialize on c.callID.
func (f *PeerSessions) dispatchAgreementAsync(peerNum, fallbackCallID, taskName string, agreeArgs map[string]any) {
	if f == nil || len(agreeArgs) == 0 {
		return
	}
	f.mu.lockInternal()
	client := f.client
	closed := f.closed
	f.mu.unlockInternal()
	if closed || client == nil {
		return
	}
	// Copy args so caller cannot race.
	cp := make(map[string]any, len(agreeArgs))
	for k, v := range agreeArgs {
		cp[k] = v
	}
	go func() {
		targetCall, release := f.acquireDataLaneCall(peerNum, fallbackCallID)
		if release != nil {
			defer release()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		f.openProtocolAgreement(ctx, client, peerNum, targetCall, taskName, cp)
	}()
}

// sendFrameViaDataLaneOrControl sends raw over a least-loaded striped data lane
// when op is a data-plane verb and lanes are available, failing open to callID
// and retrying once on callID if a data lane drops mid-send (except when the
// durable remote journal marked the attempt outcome unknown).
func (f *PeerSessions) sendFrameViaDataLaneOrControl(ctx context.Context, client *Client, peerNum, callID string, op remoteOpMessage, raw []byte) error {
	targetCall := callID
	var release func()
	if isDataLaneOp(op.NectereOp) {
		f.ensureDataLanesAsync(peerNum)
		targetCall, release = f.acquireDataLaneCall(peerNum, callID)
		if release != nil {
			defer release()
		}
	}
	err := f.sendDurableFrame(ctx, client, targetCall, op, raw)
	if err != nil && targetCall != callID && !errors.Is(err, ErrFrameTooLarge) && !errors.Is(err, ErrRemoteOutcomeUnknown) {
		// Data lane failed mid-flight; retry once on primary control lane before queuing.
		return f.sendDurableFrame(ctx, client, callID, op, raw)
	}
	return err
}
