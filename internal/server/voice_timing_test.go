package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/sidecarapi"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph/timingapi"
)

const timingPath = "/voice-timing"

type timingTest struct {
	*serverTestHarness
	id, path, next string
}

func newTimingTest(t *testing.T, enable bool) *timingTest {
	t.Helper()
	h := newServerTestHarness(t, true)
	dispatch := false
	snap, err := h.Swarms.InitSwarm(t.Context(), swarm.InitSwarmRequest{
		Title: "Timing", GoalPurpose: "Verify one media window", CoordinatorConvID: "operator",
		WorkspaceURIs: []string{h.DataDir}, AutoDispatch: &dispatch,
	})
	srvMust(t, err)
	_, err = h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "operator", Name: "review", Purpose: "Review alignment", CostTier: "trivial",
	})
	srvMust(t, err)
	if enable {
		loop, err := h.Swarms.EnableTurnLoop(t.Context(), swarm.TurnLoopConfig{
			DBPath: filepath.Join(h.DataDir, "timing.sqlite"), HostRuntime: contract.RuntimeExec,
		})
		srvMust(t, err)
		loop.SetSwarmScope(snap.SwarmID, false)
	}
	return &timingTest{serverTestHarness: h, id: snap.SwarmID, path: "/api/swarms/" + snap.SwarmID + timingPath}
}

func (h *timingTest) send(t *testing.T, step timingapi.Step) timingapi.Reply {
	t.Helper()
	step.Continuation = h.next
	rec := h.doRec(http.MethodPost, h.path, step)
	if rec.Code != 200 || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("%s returned %d %s", step.Kind, rec.Code, rec.Body.String())
	}
	if step.Text != "" && strings.Contains(rec.Body.String(), step.Text) || strings.Contains(rec.Body.String(), "data") {
		t.Fatal("media appeared in timing response")
	}
	var reply timingapi.Reply
	srvMust(t, json.Unmarshal(rec.Body.Bytes(), &reply))
	if step.Kind == "finish" || step.Kind == "cancel" {
		if reply.Continuation != "" {
			t.Fatal("terminal response carried a continuation")
		}
	} else if reply.Continuation == "" || reply.Continuation == h.next || reply.Applied || reply.Checkpoint {
		t.Fatal("nonterminal response applied an edit or reused a continuation")
	}
	h.next = reply.Continuation
	return reply
}

func (h *timingTest) media(t *testing.T) {
	t.Helper()
	zero, one := 0, 1
	white := bytes.Repeat([]byte{255}, 64*36)
	for _, step := range []timingapi.Step{
		{Kind: "open", HoldIfYes: "review"},
		{Kind: "still", Data: white},
		{Kind: "video", Slot: &zero, Data: make([]byte, 64*36)},
		{Kind: "video", Slot: &one, Data: white},
		{Kind: "audio", Slot: &zero, Data: make([]byte, 640)},
		{Kind: "audio", Slot: &one, Data: bytes.Repeat([]byte{0, 1, 0, 255}, 160)},
	} {
		h.send(t, step)
	}
	preview := h.send(t, timingapi.Step{Kind: "caption", Revision: 1, Partial: true, Text: "apart"})
	if preview.Status != "preview" || preview.Verdict != "no" {
		t.Fatalf("preview %s/%s", preview.Status, preview.Verdict)
	}
	corrected := h.send(t, timingapi.Step{Kind: "caption", Revision: 2, Text: "together"})
	if corrected.Status != "preview" || corrected.Verdict != "yes" || corrected.Revision <= preview.Revision {
		t.Fatalf("correction %s/%s", corrected.Status, corrected.Verdict)
	}
	h.verify(t, 0)
}

func (h *timingTest) verify(t *testing.T, want int) {
	t.Helper()
	snap, ok := h.Swarms.GetSwarmReadOnly(h.id)
	if !ok || snap.Tasks["review"] == nil || (snap.Tasks["review"].Status == swarm.TaskStatusWaitingHold) != (want == 1) {
		t.Fatalf("unexpected task state, want %d holds", want)
	}
	rows, _, err := h.Swarms.ReadBoard(h.id, "operator", 0, "", "review", "", 100)
	srvMust(t, err)
	held := 0
	for _, row := range rows {
		if row.Action == "task_held" && row.TaskName == "review" {
			held++
		}
	}
	events, err := h.Swarms.TurnLoopService().Outbox().LoadAllTurnObservations(t.Context())
	srvMust(t, err)
	if held != want || len(events) != want {
		t.Fatalf("got %d holds and %d checkpoints, want %d", held, len(events), want)
	}
	for _, row := range events {
		ev := row.Event
		if ev.SwarmID != h.id || ev.TaskName != "review" || ev.Progress.VerifiedCheckpoints != 1 ||
			len(ev.EvidenceRefs) != 1 || ev.EvidenceRefs[0].Kind != "fari5" || len(ev.EvidenceRefs[0].Digest) != 64 {
			t.Fatalf("unexpected checkpoint %+v", ev)
		}
		raw, err := json.Marshal(row)
		srvMust(t, err)
		if bytes.Contains(raw, []byte("together")) || bytes.Contains(raw, []byte("apart")) {
			t.Fatal("caption leaked into checkpoint")
		}
	}
}

func TestFari5TimingCommitsOnlyVerifiedFinal(t *testing.T) {
	h := newTimingTest(t, true)
	h.media(t)
	token := h.next
	reply := h.send(t, timingapi.Step{Kind: "finish"})
	if reply.Status != "final" || reply.Verdict != "yes" || !reply.Applied || !reply.Checkpoint ||
		reply.Receipt == 0 || reply.PeakBytes > 16384 || reply.Gaps != 0 || reply.Dropped != 0 {
		t.Fatalf("unexpected final %+v", reply)
	}
	replay := h.doRec(http.MethodPost, h.path, timingapi.Step{Kind: "finish", Continuation: token})
	if replay.Code != http.StatusConflict {
		t.Fatalf("replay status %d", replay.Code)
	}
	h.verify(t, 1)
}

func TestFari5TimingRequiresOperatorGrantAndTurnLoop(t *testing.T) {
	h := newTimingTest(t, false)
	start := timingapi.Step{Kind: "open", HoldIfYes: "review"}
	for _, tc := range []struct {
		body  any
		token string
		want  int
	}{
		{start, "", http.StatusUnauthorized},
		{start, h.Token, http.StatusServiceUnavailable},
		{strings.Repeat("x", timingapi.MaxStepBytes+1), h.Token, http.StatusRequestEntityTooLarge},
		{`{"kind":"open"}`, h.Token, http.StatusBadRequest},
		{`{"kind":"open","hold_if_yes":"review","caller_conv_id":"other"}`, h.Token, http.StatusBadRequest},
		{`{"kind":"cancel","kind":"finish","continuation":"fake"}`, h.Token, http.StatusBadRequest},
		{`{"kind":"audio","slot":0,"data":"AAAA","continuation":"fake"}`, h.Token, http.StatusBadRequest},
	} {
		r := h.doRec(http.MethodPost, h.path, tc.body, tc.token)
		if r.Code != tc.want {
			t.Fatalf("status %d, want %d: %s", r.Code, tc.want, r.Body.String())
		}
	}
	req, err := h.buildReq(http.MethodPost, h.path, start)
	srvMust(t, err)
	req = sidecarapi.WithExecContext(req, verifiedExecContext{})
	rec := httptest.NewRecorder()
	h.Srv.handleVoiceTiming(rec, req)
	if rec.Code != http.StatusForbidden || h.Swarms.TurnLoopService() != nil {
		t.Fatal("scoped caller accepted or TurnLoop enabled implicitly")
	}
}

func TestFari5TimingRefusesExpiredAndStaleContinuations(t *testing.T) {
	h := newTimingTest(t, true)
	start := timingapi.Step{Kind: "open", HoldIfYes: "review"}
	h.send(t, start)
	token := h.next
	h.send(t, timingapi.Step{Kind: "audio", Slot: new(int), Data: make([]byte, 640)})
	finish := timingapi.Step{Kind: "finish", Continuation: token}
	for _, tc := range []struct {
		path string
		step timingapi.Step
	}{
		{h.path, start}, {h.path, finish}, {"/api/swarms/other" + timingPath, timingapi.Step{Kind: "finish", Continuation: h.next}},
	} {
		if got := h.doRec("POST", tc.path, tc.step); got.Code != http.StatusConflict {
			t.Fatalf("unexpected status %d", got.Code)
		}
	}
	cancel := h.send(t, timingapi.Step{Kind: "cancel"})
	if cancel.Status != "cancelled" || cancel.Applied {
		t.Fatalf("cancel %+v", cancel)
	}
	h.send(t, start)
	gap := h.send(t, timingapi.Step{Kind: "finish"})
	if gap.Applied || gap.Gaps == 0 || gap.Verdict != "abstain" {
		t.Fatalf("gap %+v", gap)
	}
	h.send(t, start)
	// Wait for the real deadline without sending another request. An
	// abandoned window must release its capacity on its own.
	reg := &h.Srv.timingCalls
	for deadline := time.Now().Add(4 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		reg.mu.Lock()
		empty := len(reg.active) == 0
		reg.mu.Unlock()
		if empty {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("abandoned window still live")
		}
	}
	finish.Continuation = h.next
	if got := h.doRec("POST", h.path, finish); got.Code != http.StatusConflict {
		t.Fatalf("expired window returned %d", got.Code)
	}
	h.verify(t, 0)
}

func TestFari5TimingInterveningVoiceTurnInvalidatesGrant(t *testing.T) {
	h := newTimingTest(t, true)
	h.media(t)
	voice, err := h.Srv.ensureVoiceHub().GetOrCreate(h.id)
	srvMust(t, err)
	_, err = voice.Submit("part", voicegraph.GraphEdit{Op: "hold", Task: "review", Reason: "another operator"})
	srvMust(t, err)
	rec := h.doRec("POST", h.path, timingapi.Step{Kind: "finish", Continuation: h.next})
	if rec.Code != http.StatusConflict {
		t.Fatalf("stale voice position returned %d", rec.Code)
	}
	h.verify(t, 0)
}

func TestFari5TimingRegistryBoundAndShutdown(t *testing.T) {
	var reg timingRegistry
	for i := range maxTimingCalls {
		id := string(rune('a' + i))
		c, code := reg.acquire(id, true)
		if code != http.StatusOK || c == nil {
			t.Fatalf("open %s returned %d", id, code)
		}
		if _, code := reg.acquire(id, false); code != http.StatusConflict {
			t.Fatal("overlapping step was admitted")
		}
		c.mu.Unlock()
	}
	if _, code := reg.acquire("overflow", true); code != http.StatusTooManyRequests {
		t.Fatal("registry exceeded limit")
	}
	reg.close()
	if _, code := reg.acquire("after", true); code != http.StatusServiceUnavailable || len(reg.active) != 0 {
		t.Fatal("registry did not close")
	}
}

func TestFari5TimingRejectedMediaRetiresGrant(t *testing.T) {
	h := newTimingTest(t, true)
	h.send(t, timingapi.Step{Kind: "open", HoldIfYes: "review"})
	video := timingapi.Step{Kind: "video", Slot: new(int), Data: make([]byte, 64*36)}
	h.send(t, video)
	for _, step := range []timingapi.Step{video, {Kind: "finish"}} {
		step.Continuation = h.next
		if rec := h.doRec("POST", h.path, step); rec.Code != http.StatusConflict {
			t.Fatalf("%s returned %d", step.Kind, rec.Code)
		}
	}
	h.verify(t, 0)
}
