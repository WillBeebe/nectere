package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/fari"
	"github.com/WillBeebe/nectere/internal/scriptum"
	"github.com/WillBeebe/nectere/internal/scriptum/link"
	"github.com/WillBeebe/nexum/v3/nex"
)

// A direct conversation is scoped to two enrolled identities and optionally
// to one Scriptum draft and decision. The board never stores its plaintext.
type FariRequest struct {
	Action   string   `json:"action"`
	Peer     string   `json:"peer"`
	TaskName string   `json:"task_name"`
	Decision string   `json:"decision"`
	Kind     string   `json:"kind"`
	Tokens   []uint16 `json:"tokens"`
	Text     string   `json:"text"`
	ReplyTo  string   `json:"reply_to"`
	AfterSeq int      `json:"after_seq"`
	Limit    int      `json:"limit"`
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
}

type FariResponse struct {
	FariThread
	Frames  []FariFrame  `json:"frames,omitempty"`
	Threads []FariThread `json:"threads,omitempty"`
}

type fariScope = scriptum.FariScope

type conversation struct {
	names  [2]string
	stream [2]*fari.Stream
	wire   *link.Mesh
	ids    []string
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
)

func newConversation(swarmID string, scope fariScope, names [2]string, pubs [2]nex.Public) (*conversation, error) {
	wire, call, err := link.NewPair(fari.PrefixV1)
	if err != nil {
		return nil, err
	}
	c := &conversation{names: names, wire: wire}
	bundle := scope.Bundle(swarmID)
	for i := range c.stream {
		c.stream[i], err = fari.NewV1(call, bundle, pubs[0], pubs[1])
		if err != nil {
			wire.Close()
			return nil, err
		}
	}
	return c, nil
}

// In this vocabulary each token 0xfd00..0xfdff represents one UTF-8 byte.
// All other sequences stay literal tokens. Multipart text composes directly.
func fariTokens(req FariRequest) ([]uint16, error) {
	if req.Text == "" {
		if len(req.Tokens) > fari.MaxTokensV1 {
			return nil, fmt.Errorf("fari: frame exceeds %d tokens", fari.MaxTokensV1)
		}
		return req.Tokens, nil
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

func (ls *liveSwarm) closeFariLocked(draft string) {
	for scope, thread := range ls.fari {
		if draft == "" || scope.Draft == draft {
			thread.wire.Close()
			delete(ls.fari, scope)
		}
	}
}

func (ls *liveSwarm) fariInboxLocked(caller *MemberRecord) *FariResponse {
	res := &FariResponse{}
	for scope, c := range ls.fari {
		i := slices.Index(scope.Writers[:], caller.PublicID)
		if i < 0 || c.names[i] != caller.Name {
			continue
		}
		peer := ls.aggregate.Member(c.names[1-i])
		if peer == nil || peer.State == MemberStateKilled || peer.PublicID != scope.Writers[1-i] {
			continue
		}
		t := FariThread{Peer: peer.Name, Decision: scope.Decision, Root: c.stream[i].Root(), Count: len(c.ids)}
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

// Fari serializes signed turns under the live swarm lock. All three actions
// are local to this daemon. Even the coordinator cannot inspect another pair.
func (m *Manager) Fari(ctx context.Context, swarmID, callerConvID string, req FariRequest) (*FariResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	var wake *wakeRequest
	ls.mu.Lock()
	defer func() {
		ls.mu.Unlock()
		if wake != nil {
			m.waker.ScheduleEvent(*wake)
		}
	}()
	me := ls.aggregate.Member(caller)
	if m.closing.Load() || !ls.active.Load() || me == nil || me.ConversationID != callerConvID || me.State == MemberStateKilled || me.Transport == TransportComlink {
		return nil, errors.New("fari: active local membership required")
	}
	if req.Action == "inbox" {
		return ls.fariInboxLocked(me), nil
	}
	if req.Action != "send" && req.Action != "read" {
		return nil, errors.New("fari: expected send, read or inbox")
	}
	peer := ls.aggregate.Member(req.Peer)
	if peer == nil || peer.Name == caller || peer.State == MemberStateKilled || peer.Transport == TransportComlink || peer.PublicID == me.PublicID {
		return nil, errors.New("fari: choose another active local peer")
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
			return nil, errors.New("fari: both peers must be writers in the open Scriptum draft")
		}
		scope.Draft = s.draftID
		if req.Decision != "" {
			for _, id := range scope.Writers {
				if !s.registry.Knows(id, req.Decision, false) {
					return nil, errors.New("fari: decision unavailable to both peers, sync first")
				}
			}
		}
	}
	c := ls.fari[scope]
	if c != nil && c.names != names {
		return nil, errors.New("fari: enrollment changed")
	}
	res := &FariResponse{FariThread: FariThread{Peer: peer.Name, TaskName: req.TaskName, Decision: req.Decision}}
	if req.Action == "read" {
		if req.AfterSeq < 0 || req.Limit < 0 || req.Limit > MaxFariReadLimit {
			return nil, fmt.Errorf("fari: expected nonnegative after_seq and limit up to %d", MaxFariReadLimit)
		}
		if c == nil {
			return res, nil
		}
		res.Root, res.Count = c.stream[side].Root(), len(c.ids)
		start, limit := min(req.AfterSeq, len(c.ids)), req.Limit
		if limit == 0 {
			limit = DefaultFariReadLimit
		}
		for _, id := range c.ids[start:min(start+limit, len(c.ids))] {
			f, ok := c.stream[side].Read(id)
			if !ok {
				return nil, errors.New("fari: missing verified frame")
			}
			res.Frames = append(res.Frames, describeFrame(f))
		}
		return res, nil
	}

	tokens, err := fariTokens(req)
	if err != nil {
		return nil, err
	}
	total := 0
	for _, th := range ls.fari {
		total += len(th.ids)
	}
	if total >= MaxFariFrames {
		return nil, fmt.Errorf("fari: swarm conversation frame limit (%d)", MaxFariFrames)
	}
	if c == nil && len(ls.fari) >= MaxFariThreads {
		return nil, fmt.Errorf("fari: swarm conversation thread limit (%d)", MaxFariThreads)
	}
	key, pub, ok, err := ls.vault.Identity(caller)
	if err != nil || !ok || pub.ID() != me.PublicID {
		return nil, errors.New("fari: missing sender key")
	}
	other, ok, err := ls.vault.PublicKey(peer.Name)
	if err != nil || !ok || other.ID() != peer.PublicID {
		return nil, errors.New("fari: missing peer key")
	}
	if c == nil {
		var pubs [2]nex.Public
		pubs[side], pubs[1-side] = pub, other
		c, err = newConversation(ls.swarmID, scope, names, pubs)
		if err != nil {
			return nil, err
		}
	}
	raw, err := c.stream[side].Sign(key, req.Kind, tokens, req.ReplyTo)
	if err != nil {
		if len(c.ids) == 0 {
			c.wire.Close()
		}
		return nil, err
	}
	// An uncertain delivery after signing ends the call. Never continue
	// signing on a prefix that only one endpoint has seen.
	wire, err := c.wire.Send(ctx, side, 1-side, raw)
	var frame fari.Frame
	if err == nil {
		frame, err = c.stream[1-side].Open(me.PublicID, wire)
	}
	if err != nil || frame.Root != c.stream[side].Root() {
		c.wire.Close()
		delete(ls.fari, scope)
		return nil, errors.New("fari: delivery failed, conversation closed")
	}
	if ls.fari == nil {
		ls.fari = make(map[fariScope]*conversation)
	}
	ls.fari[scope] = c
	c.ids = append(c.ids, frame.ID)
	res.Root, res.Count, res.Frames = frame.Root, frame.Seq, []FariFrame{describeFrame(frame)}
	if m.waker != nil && frame.Kind != "part" && frame.Kind != "cancel" && m.allowPeerWakeLocked(ls, caller, peer.Name, time.Now()) {
		wake = &wakeRequest{swarmID: ls.swarmID, memberName: peer.Name, convID: peer.ConversationID, modelEnum: peer.ModelEnum,
			reason: fmt.Sprintf("New Fari message from @%s", caller), actionPrompt: "Use nex_fari with action=inbox, then read the conversation."}
	}
	return res, nil
}

// Only a verified, complete turn belonging to the caller may be cited. The
// signed reason records a reference, never the peer's private utterance.
func (ls *liveSwarm) citeFariLocked(s *scriptumSession, author string, req *ScriptumRequest, resolving bool) (*scriptum.Citation, error) {
	for scope, c := range ls.fari {
		i := slices.Index(scope.Writers[:], author)
		if scope.Draft != s.draftID || i < 0 {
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
