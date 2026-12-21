//go:build !google3

package swarm

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/coordination"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
)

func recordedTurns(t *testing.T, r *farirecord.Recorder, id string, key []byte) []farirecord.Frame {
	t.Helper()
	var all []farirecord.Frame
	for {
		page, more, err := r.Read(id, key, len(all))
		noErr(t, err, "read recording")
		all = append(all, page...)
		if !more {
			return all
		}
	}
}

func TestFariRecordVerifiedDispatch(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord", "record", "record verified deliveries")
	worker := f.spawn("worker", RoleWorker, "flash-lite", parked)
	r := farirecord.New(h.dir)
	f.mgr.SetFariRecorder(r)
	f.task("scope", "inspect the request", roTask) // before opt-in
	key := make([]byte, 32)
	noErr(t, r.Start(f.id, key, make([]byte, 16)), "start recording")
	tap, call, _ := tapLocalCoordination(t, f)
	claim := ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "scope", Assignee: worker.Name, Witness: RoleCoordinator}
	tap.alter = corruptLocalPacket
	if _, err := f.mgr.ClaimTask(claim); err == nil {
		t.Fatal("corrupted dispatch succeeded")
	}
	tap.alter = nil
	_, err := f.mgr.ClaimTask(claim)
	noErr(t, err, "dispatch")
	from, _, err := f.live().vault.PublicKey(RoleCoordinator)
	noErr(t, err, "sender")
	to, _, err := f.live().vault.PublicKey(worker.Name)
	noErr(t, err, "recipient")
	body, verified, err := coordination.OpenWithReceipt(call, from, to, tap.last)
	noErr(t, err, "open tapped dispatch")
	_, err = f.mgr.Fari(t.Context(), f.id, f.coordConv, FariRequest{Action: "send", Peer: worker.Name, Kind: "say", Text: "private"})
	noErr(t, err, "private turn")
	f.finish(SwarmStatusCancelled, false)
	if r.Enabled(f.id) {
		t.Fatal("finished swarm left recording active")
	}
	frames := recordedTurns(t, r, f.id, key)
	if len(frames) != 1 {
		t.Fatalf("expected only the authenticated dispatch, got %d turns", len(frames))
	}
	got := frames[0]
	if got.Op != "task_dispatch" || got.Task != "scope" || got.From != RoleCoordinator || got.To != worker.Name ||
		got.At == 0 || got.ID != verified.ID || got.Root != verified.Root || got.Kind != verified.Kind ||
		got.Payload != string(body) || !slices.Equal(got.Tokens, verified.Tokens) {
		t.Fatal("recording differs from the command verified at the receiver")
	}
}

func TestFariRecordMultiplePackets(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	r := farirecord.New(h.dir)
	h.mgr.SetFariRecorder(r)
	f := h.initSwarm("coord", "record", "record each part")
	key := make([]byte, 32)
	noErr(t, r.Start(f.id, key, make([]byte, 16)), "start recording")
	tap, call, to := tapLocalCoordination(t, f)
	from, _, err := f.live().vault.PublicKey(RoleCoordinator)
	noErr(t, err, "sender")
	var packets [][]byte
	tap.alter = func(b []byte) []byte { packets = append(packets, slices.Clone(b)); return b }
	_, err = f.mgr.PostBoard(PostBoardRequest{SwarmID: f.id, CallerConvID: f.coordConv, Text: strings.Repeat("a", coordination.MaxPayloadBytes+1)})
	noErr(t, err, "send segmented command")
	r.Stop(f.id)
	all := recordedTurns(t, r, f.id, key)
	if len(packets) < 2 || len(all) != len(packets) {
		t.Fatalf("recorded %d turns for %d packets", len(all), len(packets))
	}
	for i, b := range packets {
		body, verified, err := coordination.OpenWithReceipt(call, from, to, b)
		noErr(t, err, "open part")
		if all[i].ID != verified.ID || !slices.Equal(all[i].Tokens, verified.Tokens) || all[i].Payload != string(body) {
			t.Fatalf("recorded part %d differs from its verified packet", i)
		}
	}
}

func TestFariRecordPrivateLocalTurns(t *testing.T) {
	m, id, convs := setupFariTestSwarm(t, "one", "two")
	send := func(kind, text, reply string, tokens []uint16) FariFrame {
		t.Helper()
		res, err := m.Fari(t.Context(), id, convs["one"], FariRequest{
			Action: "send", Peer: "two", Kind: kind, Text: text, ReplyTo: reply, Tokens: tokens,
		})
		noErr(t, err, "send private turn")
		return res.Frames[0]
	}
	first := send("part", "prior private text ", "", nil)
	r := farirecord.New(m.dataDir)
	r.SetPolicy(func(sid string, private bool) bool { return sid == id })
	m.SetFariRecorder(r)
	key := make([]byte, 32)
	noErr(t, r.Start(id, key, make([]byte, 16)), "start private recording")
	before, _ := m.GetSwarm(id)
	end := send("end", "new Δ", first.ID, nil)
	literal := []uint16{1, 65535, 0}
	part := send("part", "", "", literal)
	literal[0] = 7
	cancel := send("cancel", "", part.ID, nil)
	if _, err := m.Fari(t.Context(), id, convs["two"], FariRequest{Action: "read", Peer: "one"}); err != nil {
		t.Fatal(err)
	}
	after, _ := m.GetSwarm(id)
	if after.BoardSeq != before.BoardSeq {
		t.Fatal("private turns appeared on the board")
	}
	r.Stop(id)
	all := recordedTurns(t, r, id, key)
	if len(all) != 3 || all[0].Op != "nex_fari" || all[0].From != "one" || all[0].To != "two" ||
		all[0].ID != end.ID || all[0].Root != end.Root || all[0].Kind != "end" ||
		all[1].ID != part.ID || !slices.Equal(all[1].Tokens, part.Tokens) ||
		all[2].ID != cancel.ID || all[2].Tokens == nil || len(all[2].Tokens) != 0 {
		t.Fatal("expected exactly the three newly published private turns")
	}
	var view struct{ Text string }
	noErr(t, json.Unmarshal([]byte(all[0].Payload), &view), "private text")
	if view.Text != "new Δ" || !slices.Equal(all[0].Tokens, end.Tokens[len(first.Tokens):]) {
		t.Fatal("end repeated a private prefix from before recording")
	}
}

type recordingDispatcher struct {
	cl1BaseFed
	recorder *farirecord.Recorder
}

func (d *recordingDispatcher) SetFariRecorder(r *farirecord.Recorder) { d.recorder = r }

func TestFariRecordFederationBinding(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	first, second := &recordingDispatcher{}, &recordingDispatcher{}
	r := farirecord.New(h.dir)
	h.mgr.SetFederationDispatcher(first)
	h.mgr.SetFariRecorder(r)
	if first.recorder != r {
		t.Fatal("existing bridge did not receive recorder")
	}
	h.mgr.SetFederationDispatcher(second)
	if first.recorder != nil || second.recorder != r {
		t.Fatal("recorder did not follow bridge replacement")
	}
	h.mgr.SetFariRecorder(nil)
	if second.recorder != nil {
		t.Fatal("recorder still attached")
	}
}

func TestFariRecordStateChanges(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("sensitive-coordinator-id", "record", "sensitive goal")
	member := f.spawn("worker", RoleWorker, "flash-lite", parked)
	f.task("one", "sensitive purpose", roTask)
	f.task("two", "unrelated task", roTask)
	before := f.state()
	r := farirecord.New(h.dir)
	h.mgr.SetFariRecorder(r)
	key := make([]byte, 32)
	noErr(t, r.Start(f.id, key, make([]byte, 16)), "start state recording")
	h.mgr.CaptureFariState(f.id)
	f.claim("one", member.Name, func(req *ClaimTaskRequest) { req.Witness = RoleCoordinator })
	policy := h.mgr.DynamicModelPolicy()
	policy.Mode = TaperModeOff
	h.mgr.SetDynamicModelPolicy(policy)
	policy.Mode = TaperModeShadow
	h.mgr.SetDynamicModelPolicy(policy)
	f.finish(SwarmStatusCancelled, false)
	var states []fariStateDelta
	for _, frame := range recordedTurns(t, r, f.id, key) {
		if frame.Op != "recording_state" {
			continue
		}
		if len(frame.Tokens) != 0 || strings.Contains(frame.State, "sensitive") || strings.Contains(frame.State, member.ConversationID) {
			t.Fatal("checkpoint contained content or invented notes")
		}
		var d fariStateDelta
		noErr(t, json.Unmarshal([]byte(frame.State), &d), "decode checkpoint")
		states = append(states, d)
	}
	if len(states) < 4 || !states[0].Full || len(states[0].Tasks) != 2 || states[0].BoardSeq != before.BoardSeq ||
		states[0].Status != SwarmStatusActive || states[0].Config == nil || states[0].Members[member.Name].Model != member.ModelEnum {
		t.Fatal("missing baseline state")
	}
	claimed, switched := false, false
	for _, d := range states[1:] {
		if d.Full {
			t.Fatal("duplicate full checkpoint")
		}
		if row := d.Tasks["one"]; row.Status == TaskStatusActive && row.Generation == 1 && row.Assignee == member.Name {
			if len(d.Tasks) != 1 || d.BoardSeq <= before.BoardSeq {
				t.Fatal("expected one changed task after dispatch")
			}
			claimed = true
		}
		if d.Config != nil && d.Config.Taper.Mode == TaperModeShadow {
			switched = true
		}
	}
	if !claimed || !switched || states[len(states)-1].Status != SwarmStatusCancelled {
		t.Fatal("missing task, taper or terminal state change")
	}
}

func TestFariRecordPrivateOnlyState(t *testing.T) {
	m, id, _ := setupFariTestSwarm(t, "one", "two")
	r := farirecord.New(m.dataDir)
	r.SetPolicy(func(_ string, private bool) bool { return private })
	m.SetFariRecorder(r)
	key := make([]byte, 32)
	noErr(t, r.Start(id, key, make([]byte, 16)), "start private recording")
	m.CaptureFariState(id)
	r.Stop(id)
	all := recordedTurns(t, r, id, key)
	if len(all) != 1 || all[0].Op != "recording_state" {
		t.Fatal("missing private-only baseline")
	}
	var d fariStateDelta
	noErr(t, json.Unmarshal([]byte(all[0].State), &d), "decode private-only checkpoint")
	if d.Status != SwarmStatusActive || d.Members != nil || d.Tasks != nil || d.Config != nil {
		t.Fatal("private-only checkpoint disclosed instruction state")
	}
}
