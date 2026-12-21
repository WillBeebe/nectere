package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/scriptum"
	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
	"github.com/WillBeebe/nexum/v3/nex"
)

// A direct conversation is scoped to two enrolled identities and optionally
// to one Scriptum draft and decision. The board never stores its plaintext.
type FariRequest struct {
	Action      string   `json:"action"`
	Peer        string   `json:"peer"`
	TaskName    string   `json:"task_name"`
	Decision    string   `json:"decision"`
	Kind        string   `json:"kind"`
	Tokens      []uint16 `json:"tokens"`
	Text        string   `json:"text"`
	ReplyTo     string   `json:"reply_to"`
	AfterSeq    int      `json:"after_seq"`
	Limit       int      `json:"limit"`
	UnreadOnly  bool     `json:"unread_only,omitempty"`
	WaitSeconds int      `json:"wait_seconds,omitempty"`
}

// FariUnreadThread reports metadata-only unread counts for one private Fari
// thread. It never includes message plaintext, raw tokens, or frame IDs.
type FariUnreadThread struct {
	Peer        string `json:"peer"`
	TaskName    string `json:"task_name,omitempty"`
	Decision    string `json:"decision,omitempty"`
	Count       int    `json:"count"`
	Acked       int    `json:"acked"`
	UnreadCount int    `json:"unread_count"`
}

type FariFrame struct {
	fari.Frame
	Text string `json:"text,omitempty"`
}

type FariThread struct {
	Peer     string `json:"peer,omitempty"`
	TaskName string `json:"task_name,omitempty"`
	Decision string `json:"decision,omitempty"`
	Root     string `json:"root,omitempty"`
	Count    int    `json:"count"`
	Acked    int    `json:"acked,omitempty"` // inbox only: frames the caller confirmed with after_seq
}

type FariResponse struct {
	FariThread
	Frames       []FariFrame  `json:"frames,omitempty"`
	Threads      []FariThread `json:"threads,omitempty"`
	NextAfterSeq int          `json:"next_after_seq,omitempty"`
}

type fariScope = scriptum.FariScope

var errFariClosed = errors.New("fari: delivery failed, conversation closed")

type conversation struct {
	id          uint64
	names       [2]string
	grants      [2]string
	stream      [2]*fari.Stream
	wire        *link.Mesh
	log         *fariThreadLog // set only for a durable thread
	ids         []string
	root        string
	lastPeerSeq [2]int
	inFlight    int
	mu          sync.Mutex      // leaf lock; drop before acquiring ls.mu to publish
	acked       [2]atomic.Int64 // per side, the highest after_seq that member has read from
	closed      atomic.Bool
}

var (
	fariWaitMu     sync.Mutex
	fariSwarmChans = make(map[*liveSwarm]map[fariScope]chan struct{})
)

func fariWaitChanLocked(ls *liveSwarm, scope fariScope) chan struct{} {
	fariWaitMu.Lock()
	defer fariWaitMu.Unlock()
	m := fariSwarmChans[ls]
	if m == nil {
		m = make(map[fariScope]chan struct{})
		fariSwarmChans[ls] = m
	}
	ch := m[scope]
	if ch == nil {
		ch = make(chan struct{})
		m[scope] = ch
	}
	return ch
}

func notifyFariScope(ls *liveSwarm, scope fariScope) {
	fariWaitMu.Lock()
	var ch chan struct{}
	if m := fariSwarmChans[ls]; m != nil {
		ch = m[scope]
		delete(m, scope)
		if len(m) == 0 {
			delete(fariSwarmChans, ls)
		}
	}
	fariWaitMu.Unlock()
	if ch != nil {
		close(ch)
	}
}

func notifyFariDraftOrSwarm(ls *liveSwarm, draft string) {
	fariWaitMu.Lock()
	var toClose []chan struct{}
	if m := fariSwarmChans[ls]; m != nil {
		for scope, ch := range m {
			if draft == "" || scope.Draft == draft {
				toClose = append(toClose, ch)
				delete(m, scope)
			}
		}
		if len(m) == 0 {
			delete(fariSwarmChans, ls)
		}
	}
	fariWaitMu.Unlock()
	for _, ch := range toClose {
		close(ch)
	}
}

func advanceAckedAtomic(acked *[2]atomic.Int64, side int, seq int64) bool {
	for {
		prev := acked[side].Load()
		if seq <= prev {
			return false
		}
		if acked[side].CompareAndSwap(prev, seq) {
			return true
		}
	}
}

func (c *conversation) close() {
	c.closed.Store(true)
	c.mu.Lock()
	wire, stored := c.wire, c.log
	c.wire, c.log = nil, nil
	c.mu.Unlock()
	if wire != nil {
		wire.Close()
	}
	if stored != nil {
		stored.release()
	}
}

// forgetLog keeps the conversation in memory and stops storing its turns.
func (c *conversation) forgetLog() {
	c.mu.Lock()
	stored := c.log
	c.log = nil
	c.mu.Unlock()
	if stored != nil {
		stored.retire()
	}
}

const (
	// MaxFariThreads limits concurrent private Fari threads per swarm (16x v0).
	MaxFariThreads = 2048
	// MaxFariFrames limits total Fari frames across all pairs in one swarm (16x v0).
	MaxFariFrames = 65536
	// DefaultFariReadLimit is the default page size for Fari read actions (16x v0).
	DefaultFariReadLimit = 256
	// MaxFariReadLimit is the maximum page size for Fari read actions (16x v0).
	MaxFariReadLimit = 1024
	// MaxFariReadBytes bounds the encoded page. MCP includes it as structured
	// content and as escaped text (at most 2x more), under a 16 MiB reply cap.
	MaxFariReadBytes = 4 << 20
	// MaxFariWaitSeconds bounds long-poll read waits on a Fari thread.
	MaxFariWaitSeconds = 30
	fariPoolWorkers    = 8
	fariPoolQueue      = min(MaxFariFrames, fari.MaxPoolQueue)
)

func (m *Manager) getFariPool() (*fari.Pool, error) {
	m.fariPoolMu.Lock()
	defer m.fariPoolMu.Unlock()
	if m.fariPoolClosed || m.closing.Load() {
		return nil, fari.ErrPoolClosed
	}
	if m.fariPool == nil {
		p, err := fari.NewPool(context.Background(), fariPoolWorkers, fariPoolQueue)
		if err != nil {
			return nil, err
		}
		m.fariPool = p
	}
	return m.fariPool, nil
}

func (m *Manager) closeFariPool() {
	m.fariPoolMu.Lock()
	m.fariPoolClosed = true
	p := m.fariPool
	m.fariPool = nil
	m.fariPoolMu.Unlock()
	if p != nil {
		p.Close()
	}
}

// In this vocabulary each token 0xfd00..0xfdff represents one UTF-8 byte.
// All other sequences stay literal tokens. Multipart text composes directly.
func fariTokens(req FariRequest) ([]uint16, error) {
	if req.Text == "" {
		if len(req.Tokens) > fari.MaxTokensV1 {
			return nil, fmt.Errorf("fari: frame exceeds %d tokens", fari.MaxTokensV1)
		}
		// A canceled caller may reuse its input while the worker winds down.
		return slices.Clone(req.Tokens), nil
	}
	if req.Tokens != nil || len(req.Text) > fari.MaxTokensV1 || !utf8.ValidString(req.Text) {
		return nil, fmt.Errorf("fari: send tokens or up to %d UTF-8 bytes of text", fari.MaxTokensV1)
	}
	tokens := make([]uint16, len(req.Text))
	for i, b := range []byte(req.Text) {
		tokens[i] = 0xfd00 + uint16(b)
	}
	return tokens, nil
}

func describeFrame(f fari.Frame) FariFrame {
	view := FariFrame{Frame: f}
	raw := make([]byte, len(f.Tokens))
	for i, t := range f.Tokens {
		if t>>8 != 0xfd {
			return view
		}
		raw[i] = byte(t)
	}
	if utf8.Valid(raw) {
		view.Text = string(raw)
	}
	return view
}

// readPage works from a snapshot of the published IDs, root and count. Reading
// detached frames and measuring their JSON should not hold the swarm lock.
func (r *FariResponse) readPage(ctx context.Context, stream *fari.Stream, ids []string) (*FariResponse, error) {
	if len(ids) == 0 {
		return r, nil
	}
	// Reserve room for the longest possible cursor and the frames array.
	r.NextAfterSeq = r.Count
	header, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	size := len(header) + len(`,"frames":[]`)
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		frame, ok := stream.Read(id)
		if !ok {
			return nil, errors.New("fari: missing verified frame")
		}
		view := describeFrame(frame)
		raw, err := json.Marshal(view)
		if err != nil {
			return nil, err
		}
		size += len(raw) + 1 // allow a comma between successive frames
		if size > MaxFariReadBytes {
			if len(r.Frames) == 0 {
				return nil, errors.New("fari: frame exceeds read page budget")
			}
			break
		}
		r.Frames = append(r.Frames, view)
		r.NextAfterSeq = frame.Seq
	}
	if r.NextAfterSeq == r.Count {
		r.NextAfterSeq = 0
	}
	return r, nil
}

func (ls *liveSwarm) closeFariLocked(draft string) {
	for scope, thread := range ls.fari {
		if draft == "" || scope.Draft == draft {
			delete(ls.fari, scope)
			thread.close()
		}
	}
	notifyFariDraftOrSwarm(ls, draft)
	if draft == "" {
		ls.closeLatentKVLocked()
	}
	// An ended swarm keeps nothing, including threads this run never loaded.
	// A daemon that is only stopping leaves an active swarm's threads in place.
	if draft == "" && !ls.active.Load() && ls.dir != "" {
		_ = removeFariThreads(ls.swarmID, filepath.Join(ls.dir, fariThreadDir), "swarm ended")
	}
}

func (ls *liveSwarm) fariInboxLocked(caller *MemberRecord, session RemoteFariSession, bridge fariSessionBridge) *FariResponse {
	res := &FariResponse{}
	for scope, c := range ls.fari {
		if len(c.ids) == 0 {
			continue
		}
		i := slices.Index(scope.Writers[:], caller.PublicID)
		if i < 0 || c.names[i] != caller.Name || c.grants[i] != session.SessionID {
			continue
		}
		peer := ls.aggregate.Member(c.names[1-i])
		if other, ok := ls.fariParticipantLocked(bridge, peer); !ok || peer.PublicID != scope.Writers[1-i] || c.grants[1-i] != other.SessionID {
			continue
		}
		t := FariThread{Peer: peer.Name, Decision: scope.Decision, Root: c.root, Count: len(c.ids), Acked: int(c.acked[i].Load())}
		if scope.Draft != "" {
			if ls.scriptum == nil || ls.scriptum.draftID != scope.Draft {
				continue
			}
			t.TaskName = ls.scriptum.task
		}
		res.Threads = append(res.Threads, t)
	}
	slices.SortFunc(res.Threads, func(a, b FariThread) int {
		if a.Peer != b.Peer {
			return strings.Compare(a.Peer, b.Peer)
		}
		if a.TaskName != b.TaskName {
			return strings.Compare(a.TaskName, b.TaskName)
		}
		return strings.Compare(a.Decision, b.Decision)
	})
	return res
}

// fariUnreadThreadsLocked returns metadata-only unread thread summaries for
// caller without touching message plaintext, tokens, or frame IDs.
func (ls *liveSwarm) fariUnreadThreadsLocked(caller *MemberRecord, session RemoteFariSession, bridge fariSessionBridge) []FariUnreadThread {
	var out []FariUnreadThread
	for scope, c := range ls.fari {
		if len(c.ids) == 0 {
			continue
		}
		i := slices.Index(scope.Writers[:], caller.PublicID)
		if i < 0 || c.names[i] != caller.Name || c.grants[i] != session.SessionID {
			continue
		}
		peer := ls.aggregate.Member(c.names[1-i])
		if other, ok := ls.fariParticipantLocked(bridge, peer); !ok || peer.PublicID != scope.Writers[1-i] || c.grants[1-i] != other.SessionID {
			continue
		}
		acked := int(c.acked[i].Load())
		if c.lastPeerSeq[i] <= acked || len(c.ids) <= acked {
			continue
		}
		item := FariUnreadThread{
			Peer:        peer.Name,
			Decision:    scope.Decision,
			Count:       len(c.ids),
			Acked:       acked,
			UnreadCount: len(c.ids) - acked,
		}
		if scope.Draft != "" {
			if ls.scriptum == nil || ls.scriptum.draftID != scope.Draft {
				continue
			}
			item.TaskName = ls.scriptum.task
		}
		out = append(out, item)
	}
	slices.SortFunc(out, func(a, b FariUnreadThread) int {
		if a.Peer != b.Peer {
			return strings.Compare(a.Peer, b.Peer)
		}
		if a.TaskName != b.TaskName {
			return strings.Compare(a.TaskName, b.TaskName)
		}
		return strings.Compare(a.Decision, b.Decision)
	})
	return out
}

// FariUnreadThreads returns metadata-only unread Fari thread summaries for a
// local swarm member. Never exposes plaintext, tokens, or frame IDs.
func (m *Manager) FariUnreadThreads(swarmID, callerConvID string) []FariUnreadThread {
	if m == nil || strings.TrimSpace(callerConvID) == "" {
		return nil
	}
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil || ls == nil {
		return nil
	}
	_ = m.syncFariThreads(ls)
	bridge := m.fariSessionBridge()
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if m.closing.Load() || !ls.active.Load() {
		return nil
	}
	me := ls.aggregate.Member(caller)
	current, allowed := ls.fariParticipantLocked(bridge, me)
	if !allowed || current.SessionID != "" || me.ConversationID != callerConvID {
		return nil
	}
	return ls.fariUnreadThreadsLocked(me, RemoteFariSession{}, bridge)
}

// Fari dispatches signed turns for independent conversations concurrently on
// the Manager's bounded fari.Pool while keeping each conversation strictly FIFO
// in its own keyed lane. This entry point accepts local identities only.
// Authenticated remote members enter through RemoteFari.
func (m *Manager) Fari(ctx context.Context, swarmID, callerConvID string, req FariRequest) (*FariResponse, error) {
	return m.fari(ctx, swarmID, callerConvID, req, RemoteFariSession{})
}

func (m *Manager) fari(ctx context.Context, swarmID, callerConvID string, req FariRequest, session RemoteFariSession) (*FariResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	if err := m.syncFariThreads(ls); err != nil {
		return nil, err
	}
	if req.TaskName != "" || req.Decision != "" {
		if err := m.syncScriptumSession(ls); err != nil {
			return nil, err
		}
	}
	bridge := m.fariSessionBridge()
	ls.mu.Lock()
	me := ls.aggregate.Member(caller)
	current, allowed := ls.fariParticipantLocked(bridge, me)
	if m.closing.Load() || !ls.active.Load() || !allowed || current != session || me.ConversationID != callerConvID {
		ls.mu.Unlock()
		return nil, errors.New("fari: active verified membership required")
	}
	if req.Action == "inbox" {
		out := ls.fariInboxLocked(me, session, bridge)
		ls.mu.Unlock()
		return out, nil
	}
	if req.Action != "send" && req.Action != "read" {
		ls.mu.Unlock()
		return nil, errors.New("fari: expected send, read or inbox")
	}
	peer := ls.aggregate.Member(req.Peer)
	recipient, allowed := ls.fariParticipantLocked(bridge, peer)
	if !allowed || peer.Name == caller || peer.PublicID == me.PublicID {
		ls.mu.Unlock()
		return nil, errors.New("fari: choose another active verified peer")
	}
	scope := fariScope{Writers: [2]string{me.PublicID, peer.PublicID}, Decision: req.Decision}
	names := [2]string{caller, peer.Name}
	side := 0
	if me.PublicID > peer.PublicID {
		side = 1
		slices.Reverse(scope.Writers[:])
		slices.Reverse(names[:])
	}
	if req.TaskName != "" || req.Decision != "" {
		s := ls.scriptum
		t := ls.aggregate.Task(req.TaskName)
		if s == nil || s.busy || s.task != req.TaskName || t == nil || t.TaskID != s.taskID || t.Generation != s.generation ||
			s.writers[me.PublicID] != caller || s.writers[peer.PublicID] != peer.Name {
			ls.mu.Unlock()
			return nil, errors.New("fari: both peers must be writers in the open Scriptum draft")
		}
		scope.Draft = s.draftID
		if req.Decision != "" {
			for _, id := range scope.Writers {
				if !s.registry.Knows(id, req.Decision, false) {
					ls.mu.Unlock()
					return nil, errors.New("fari: decision unavailable to both peers, sync first")
				}
			}
		}
	}
	var grants [2]string
	grants[side], grants[1-side] = session.SessionID, recipient.SessionID
	c := ls.fari[scope]
	if c != nil && c.names != names {
		ls.mu.Unlock()
		return nil, errors.New("fari: enrollment changed")
	}
	// A fresh attachment cannot inherit the previous session's private turns.
	if c != nil && c.grants != grants {
		delete(ls.fari, scope)
		c.close()
		c = nil
	}
	res := &FariResponse{FariThread: FariThread{Peer: peer.Name, TaskName: req.TaskName, Decision: req.Decision}}
	if req.Action == "read" {
		if req.AfterSeq < 0 || req.Limit < 0 || req.Limit > MaxFariReadLimit || req.WaitSeconds < 0 || req.WaitSeconds > MaxFariWaitSeconds {
			ls.mu.Unlock()
			return nil, fmt.Errorf("fari: expected nonnegative after_seq, limit up to %d, and wait_seconds up to %d", MaxFariReadLimit, MaxFariWaitSeconds)
		}
		var deadline time.Time
		if req.WaitSeconds > 0 {
			deadline = time.Now().Add(time.Duration(req.WaitSeconds) * time.Second)
		}
		for {
			start := 0
			if c != nil {
				if req.UnreadOnly {
					start = min(max(req.AfterSeq, int(c.acked[side].Load())), len(c.ids))
				} else {
					start = min(req.AfterSeq, len(c.ids))
				}
			}
			var cursor *fariThreadLog
			if c != nil && advanceAckedAtomic(&c.acked, side, int64(start)) {
				cursor = c.log
			}
			hasFrames := c != nil && start < len(c.ids)
			if hasFrames {
				res.Root, res.Count = c.root, len(c.ids)
				limit := req.Limit
				if limit == 0 {
					limit = DefaultFariReadLimit
				}
				ids := slices.Clone(c.ids[start:min(start+limit, len(c.ids))])
				stream := c.stream[side]
				unreadLog := c.log
				ls.mu.Unlock()
				if cursor != nil {
					cursor.saveAcked(&c.acked)
				}
				page, err := res.readPage(ctx, stream, ids)
				if err != nil {
					return page, err
				}
				if session.SessionID != "" || recipient.SessionID != "" {
					// A large read can outlive its grant. Check both enrollments again
					// after assembling the page and before releasing any private tokens.
					ls.mu.Lock()
					from, fromOK := ls.fariParticipantLocked(bridge, ls.aggregate.Member(caller))
					to, toOK := ls.fariParticipantLocked(bridge, ls.aggregate.Member(peer.Name))
					valid := !m.closing.Load() && ls.active.Load() && ls.fari[scope] == c && !c.closed.Load() &&
						fromOK && toOK && from == session && to == recipient
					ls.mu.Unlock()
					if !valid {
						return nil, errFariClosed
					}
				}
				if req.UnreadOnly && len(page.Frames) > 0 {
					lastSeq := int64(page.Frames[len(page.Frames)-1].Seq)
					if advanceAckedAtomic(&c.acked, side, lastSeq) && unreadLog != nil {
						unreadLog.saveAcked(&c.acked)
					}
				}
				return page, nil
			}
			if req.WaitSeconds == 0 || !time.Now().Before(deadline) {
				if c != nil && len(c.ids) > 0 {
					res.Root, res.Count = c.root, len(c.ids)
				}
				ls.mu.Unlock()
				if cursor != nil {
					cursor.saveAcked(&c.acked)
				}
				return res, nil
			}
			waitCh := fariWaitChanLocked(ls, scope)
			ls.mu.Unlock()
			if cursor != nil {
				cursor.saveAcked(&c.acked)
			}
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return res, nil
			}
			timer := time.NewTimer(remaining)
			select {
			case <-waitCh:
				timer.Stop()
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			}
			ls.mu.Lock()
			me = ls.aggregate.Member(caller)
			current, allowed = ls.fariParticipantLocked(bridge, me)
			if m.closing.Load() || !ls.active.Load() || !allowed || current != session || me.ConversationID != callerConvID {
				ls.mu.Unlock()
				return nil, errFariClosed
			}
			peer = ls.aggregate.Member(req.Peer)
			recipient, allowed = ls.fariParticipantLocked(bridge, peer)
			if !allowed || peer.Name == caller || peer.PublicID == me.PublicID {
				ls.mu.Unlock()
				return nil, errFariClosed
			}
			grants[side], grants[1-side] = session.SessionID, recipient.SessionID
			c = ls.fari[scope]
			if c != nil && (c.names != names || c.grants != grants || c.closed.Load()) {
				ls.mu.Unlock()
				return nil, errFariClosed
			}
		}
	}

	tokens, err := fariTokens(req)
	if err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	latentMeta, err := checkFariLatentLocked(ls, me, peer, req, tokens, session, recipient)
	if err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	total := ls.fariReserved
	for _, th := range ls.fari {
		total += len(th.ids)
	}
	if total >= MaxFariFrames {
		ls.mu.Unlock()
		return nil, fmt.Errorf("fari: swarm conversation frame limit (%d)", MaxFariFrames)
	}
	if c == nil && len(ls.fari) >= MaxFariThreads {
		ls.mu.Unlock()
		return nil, fmt.Errorf("fari: swarm conversation thread limit (%d)", MaxFariThreads)
	}
	key, pub, ok, err := ls.memberVaultLocked(caller).Identity(caller)
	if err != nil || !ok || pub.ID() != me.PublicID {
		ls.mu.Unlock()
		return nil, errors.New("fari: missing sender key")
	}
	other, ok, err := ls.memberVaultLocked(peer.Name).PublicKey(peer.Name)
	if err != nil || !ok || other.ID() != peer.PublicID {
		ls.mu.Unlock()
		return nil, errors.New("fari: missing peer key")
	}
	pool, err := m.getFariPool()
	if err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	if c == nil {
		ls.fariSeq++
		c = &conversation{id: ls.fariSeq, names: names, grants: grants}
		// Only a thread between two local members is stored. A remote grant
		// and a Scriptum draft both end with the daemon that issued them.
		if ls.fariAEAD != nil && grants == [2]string{} && scope.Draft == "" {
			c.log = m.newFariThreadLog(ls, ls.fariAEAD, scope, names)
		}
		if ls.fari == nil {
			ls.fari = make(map[fariScope]*conversation)
		}
		ls.fari[scope] = c
	}
	ls.fariReserved++
	c.inFlight++
	bundle := scope.Bundle(ls.swarmID)
	var pubs [2]nex.Public
	pubs[side], pubs[1-side] = pub, other
	laneKey := fmt.Sprintf("%s/%d", ls.swarmID, c.id)
	senderPubID, peerPubID := me.PublicID, peer.PublicID
	peerName, peerConvID, peerModelEnum := peer.Name, peer.ConversationID, peer.ModelEnum
	req.Tokens, req.Text = tokens, ""
	recorder := m.fariRecorder.Load()
	var recording uint64
	if recorder != nil && session.SessionID == "" && recipient.SessionID == "" {
		recording = recorder.Session(ls.swarmID, true)
	}

	// Submit while holding ls.mu so reservation and lane order agree. Await
	// may return before a running task exits or skip a queued task entirely.
	// Exactly one of the worker and withdrawing caller owns the reservation.
	var claimed atomic.Bool
	future, err := pool.SubmitKey(laneKey, func(taskCtx context.Context) error {
		// The caller may have been canceled while waiting for ls.mu and
		// not yet entered Await to propagate that cancellation to taskCtx.
		if err := ctx.Err(); err != nil {
			return err
		}
		if !claimed.CompareAndSwap(false, true) {
			return context.Canceled
		}
		frame, err := c.deliver(taskCtx, bundle, pubs, side, key, req)

		// Keep publication inside the lane. A later turn must never be
		// acknowledged or wake its recipient ahead of an unpublished prefix.
		ls.mu.Lock()
		if err == nil && (session.SessionID != "" || recipient.SessionID != "") {
			currentBridge := m.fariSessionBridge()
			from, fromOK := ls.fariParticipantLocked(currentBridge, ls.aggregate.Member(caller))
			to, toOK := ls.fariParticipantLocked(currentBridge, ls.aggregate.Member(peerName))
			if !fromOK || !toOK || from != session || to != recipient {
				c.closed.Store(true)
				err = errFariClosed
			}
		}
		if err == nil && (m.closing.Load() || !ls.active.Load() || c.closed.Load() ||
			ls.fari[scope] != c || frame.Seq != len(c.ids)+1) {
			c.closed.Store(true)
			err = errFariClosed
		}
		if err == nil {
			c.ids = append(c.ids, frame.ID)
			c.root = frame.Root
			c.lastPeerSeq[1-side] = frame.Seq
			notifyFariScope(ls, scope)
			if latentMeta != nil {
				ls.recordLatentTaintLocked(senderPubID, peerPubID, latentMeta, frame.ID)
			}
			if recording != 0 {
				recordLocalTurn(recorder, recording, ls.swarmID, caller, req, frame)
			}
		}
		ls.releaseFariLocked(scope, c)
		wake := err == nil && (recipient.SessionID != "" || m.waker != nil) && frame.Kind != "part" && frame.Kind != "cancel" &&
			m.allowPeerWakeLocked(ls, caller, peerName, time.Now())
		ls.mu.Unlock()
		if err != nil {
			return err
		}
		res.Root, res.Count, res.Frames = frame.Root, frame.Seq, []FariFrame{describeFrame(frame)}
		if wake && recipient.SessionID != "" {
			m.wakeFariPeer(recipient)
		} else if wake {
			m.waker.ScheduleEvent(wakeRequest{swarmID: ls.swarmID, memberName: peerName, convID: peerConvID, modelEnum: peerModelEnum,
				reason: fmt.Sprintf("New Fari message from @%s", caller), actionPrompt: "Use nex_fari with action=inbox, then read the conversation."})
		}
		return nil
	})
	if err != nil {
		// The pool rejected the task before either replica could change.
		ls.releaseFariLocked(scope, c)
		ls.mu.Unlock()
		return nil, err
	}
	ls.mu.Unlock()
	if err := future.Await(ctx); err != nil {
		if claimed.CompareAndSwap(false, true) {
			ls.mu.Lock()
			ls.releaseFariLocked(scope, c)
			ls.mu.Unlock()
		}
		return nil, err
	}
	return res, nil
}

// Record only newly published turns between local members. The signed input
// was detached by fariTokens before submission. On "end", frame.Tokens would
// include earlier parts, potentially sent before recording was enabled.
func recordLocalTurn(r *farirecord.Recorder, recording uint64, swarmID, from string, req FariRequest, frame fari.Frame) {
	tokens := req.Tokens
	if tokens == nil {
		tokens = []uint16{}
	}
	payload, _ := json.Marshal(struct {
		Kind     string `json:"kind"`
		Seq      int    `json:"seq"`
		Text     string `json:"text,omitempty"`
		ReplyTo  string `json:"reply_to,omitempty"`
		Decision string `json:"decision,omitempty"`
	}{frame.Kind, frame.Seq, describeFrame(fari.Frame{Tokens: tokens}).Text, frame.ReplyTo, req.Decision})
	r.Capture(swarmID, farirecord.Frame{
		Session: recording, At: time.Now().UnixMilli(), From: from, To: req.Peer, Task: req.TaskName,
		Op: "nex_fari", Kind: frame.Kind, ID: frame.ID, Root: frame.Root,
		Tokens: tokens, Payload: string(payload),
	})
}

func (ls *liveSwarm) releaseFariLocked(scope fariScope, c *conversation) {
	ls.fariReserved--
	c.inFlight--
	if ls.fari[scope] == c && (c.closed.Load() || (len(c.ids) == 0 && c.inFlight == 0)) {
		delete(ls.fari, scope)
		c.close()
		notifyFariScope(ls, scope)
	}
}

// deliver never takes the swarm lock. A rejected signature leaves the stream
// unchanged. After signing, uncertain delivery requires a fresh call.
func (c *conversation) deliver(ctx context.Context, bundle string, pubs [2]nex.Public, side int, key nex.Identity, req FariRequest) (frame fari.Frame, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer func() {
		if recover() != nil {
			// Leave reservation cleanup to the lane even on a transport panic.
			c.closed.Store(true)
			err = fari.ErrTaskPanicked
		}
	}()
	if c.closed.Load() {
		return fari.Frame{}, errFariClosed
	}
	if c.wire == nil {
		wire, call, err := link.NewPair(fari.PrefixV1)
		if err != nil {
			c.closed.Store(true)
			return fari.Frame{}, err
		}
		// A restored conversation already has its replicas. They stay pinned
		// to the stored call and only need a fresh handset to carry packets.
		if c.stream[0] == nil {
			var streams [2]*fari.Stream
			for i := range streams {
				streams[i], err = fari.NewV1(call, bundle, pubs[0], pubs[1])
				if err != nil {
					wire.Close()
					c.closed.Store(true)
					return fari.Frame{}, err
				}
			}
			if c.log != nil {
				if err := c.log.begin(call, bundle); err != nil {
					wire.Close()
					c.closed.Store(true)
					return fari.Frame{}, err
				}
			}
			c.stream = streams
		}
		c.wire = wire
	}
	if err := ctx.Err(); err != nil {
		return fari.Frame{}, err
	}
	raw, err := c.stream[side].Sign(key, req.Kind, req.Tokens, req.ReplyTo)
	if err != nil {
		return fari.Frame{}, err
	}
	wire, err := c.wire.Send(ctx, side, 1-side, raw)
	if err == nil {
		frame, err = c.stream[1-side].Open(pubs[side].ID(), wire)
	}
	if err == nil && c.log != nil && frame.Root == c.stream[side].Root() {
		// The turn is published only after its packet is on disk. A failed
		// write is as uncertain as a failed delivery.
		if err = c.log.append(pubs[side].ID(), wire); err != nil {
			log.Printf("[swarm] fari: store thread turn: %v", err)
		}
	}
	if err != nil || frame.Root != c.stream[side].Root() {
		c.closed.Store(true)
		return fari.Frame{}, errFariClosed
	}
	return frame, nil
}

// Only a verified, complete turn belonging to the caller may be cited. The
// signed reason records a reference, never the peer's private utterance.
func (ls *liveSwarm) citeFariLocked(s *scriptumSession, author string, req *ScriptumRequest, resolving bool) (*scriptum.Citation, error) {
	for scope, c := range ls.fari {
		i := slices.Index(scope.Writers[:], author)
		if scope.Draft != s.draftID || i < 0 || !slices.Contains(c.ids, req.FariID) {
			continue
		}
		frame, ok := c.stream[i].Read(req.FariID)
		if !ok || frame.Kind == "part" || frame.Kind == "cancel" {
			continue
		}
		if resolving {
			if !s.registry.Knows(author, scope.Decision, true) {
				continue
			}
		}
		if strings.TrimSpace(req.Reason) == "" {
			return nil, errors.New("fari: edit requires an explicit reason")
		}
		req.Reason += "\nFari frame " + frame.ID + " at root " + frame.Root
		if scope.Decision != "" {
			req.Reason += " about decision " + scope.Decision
		}
		node, ok := c.stream[i].Decision(frame.ID)
		if !ok {
			continue
		}
		return &scriptum.Citation{Protocol: c.stream[i].Protocol(), Scope: scope, Swarm: ls.swarmID, Call: c.stream[i].CallID(), Node: node}, nil
	}
	return nil, errors.New("fari: expected a verified frame for this draft and decision")
}
