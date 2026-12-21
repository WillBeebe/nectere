package swarm

import (
	"fmt"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

func TestQuietBroadcastPolicy(t *testing.T) {
	ev := WorkspaceEvent{Kind: WorkspaceEventMessage, Intent: "fyi", ToSession: "all", Body: "snapshot ready", Wake: boolPtr(false)}
	m := &MemberRecord{WakeMode: WakeModeEvents}
	if !quietWorkspaceBroadcast(ev, m) {
		t.Fatal("explicit informational broadcast should be quiet")
	}
	for name, change := range map[string]func(*WorkspaceEvent, *MemberRecord){
		"legacy":   func(e *WorkspaceEvent, _ *MemberRecord) { e.Wake = nil },
		"explicit": func(e *WorkspaceEvent, _ *MemberRecord) { e.Wake = boolPtr(true) },
		"direct":   func(e *WorkspaceEvent, _ *MemberRecord) { e.ToSession = "other" },
		"member":   func(e *WorkspaceEvent, _ *MemberRecord) { e.ToMember = "owner" },
		"mention":  func(e *WorkspaceEvent, _ *MemberRecord) { e.Body = "please review @owner" },
		"opt-in":   func(_ *WorkspaceEvent, m *MemberRecord) { m.WakeMode = WakeModeAny },
		"hazard":   func(e *WorkspaceEvent, _ *MemberRecord) { e.Intent = "hazard" },
		"overlap":  func(e *WorkspaceEvent, _ *MemberRecord) { e.Kind = WorkspaceEventOverlapNotice },
		"unknown":  func(e *WorkspaceEvent, _ *MemberRecord) { e.Kind = "new_kind" },
		"handoff":  func(e *WorkspaceEvent, _ *MemberRecord) { e.Intent = "handoff" },
		"lease":    func(e *WorkspaceEvent, _ *MemberRecord) { e.Intent = "lease_request" },
	} {
		e, mem := ev, *m
		change(&e, &mem)
		if quietWorkspaceBroadcast(e, &mem) {
			t.Errorf("%s was suppressed", name)
		}
	}
}

func TestQuietWorkspaceBurstAndDirectRequest(t *testing.T) {
	for _, remote := range []bool{false, true} {
		t.Run(fmt.Sprintf("remote_%t", remote), func(t *testing.T) {
			t.Setenv("NECTERE_WORKSPACE_WAKE_POLICY", "quiet")
			dir := initTestGitRepo(t)
			h := newTestHarness(t, withStoppedPromptSupervisor(), withClock(time.Now().UTC()), withTiming(5*time.Millisecond, 5*time.Millisecond))
			h.mgr.SetPeerWakeRateLimitForTests(1, time.Minute)
			f := initWSSwarm(h, "conv-quiet", "Quiet board", "Test activity", "file://"+dir)
			status, err := h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WSKey: dir, IncludeDirty: boolPtr(false)})
			noErr(t, err, "status")
			send := func(to, intent, body string) {
				if remote {
					noErr(t, h.mgr.IngestRemoteWorkspaceMessage("peer-a", "pub-a", WorkspaceEvent{
						Kind: WorkspaceEventMessage, Intent: intent, Wake: boolPtr(false), RepoFingerprint: status.RepoFingerprint,
						ToSession: to, FromSession: "peer-source", OriginMsgID: body, Body: body, TTLHops: 2,
					}), "ingest")
				} else {
					_, err := h.mgr.WorkspaceMessage(WorkspaceMessageRequest{WSKey: dir, CallerConvID: "conv-sender", To: to, Intent: intent, Text: body})
					noErr(t, err, "send")
				}
			}
			for i := 0; i < 100; i++ {
				send("all", "fyi", fmt.Sprintf("build %d", i))
			}
			board, _, err := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 200)
			noErr(t, err, "board")
			count := 0
			for _, entry := range board {
				if entry.Action == "workspace_peer_message" {
					count++
					if entry.Meta["silent"] != "true" {
						t.Fatalf("board entry %d not quiet", entry.Seq)
					}
				}
			}
			wantEq(t, count, 100, "retained broadcasts")
			wantEq(t, len(h.ls.sentFor(f.coordConv)), 0, "FYI turns")
			_, err = h.mgr.MarkWait(f.id, f.coordConv, "")
			noErr(t, err, "park after informational traffic")
			send(f.id, "request_reply", "need a decision")
			h.ls.waitSentContains(t, f.coordConv, "need a decision", 2*time.Second)
			wantEq(t, len(h.ls.sentFor(f.coordConv)), 1, "direct request should have quota")
			mgr := h.reopen()
			res, err := mgr.WorkspaceRead(WorkspaceReadRequest{WSKey: dir, Limit: 200, Kind: "fyi"})
			noErr(t, err, "reopen")
			wantEq(t, len(res.Events), 100, "FYI after restart")
			if res.Events[0].Wake == nil || *res.Events[0].Wake {
				t.Fatal("lost wake intent on restart")
			}
		})
	}
}

func TestWorkspaceShadowRoutesAndObserves(t *testing.T) {
	t.Setenv("NECTERE_WORKSPACE_WAKE_POLICY", "shadow")
	h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(5*time.Millisecond, 5*time.Millisecond))
	dir := initTestGitRepo(t)
	f := initWSSwarm(h, "conv-shadow", "Shadow board", "Observe only", "file://"+dir)
	count := func() uint64 {
		return telemetry.Default().Wake.Snapshot().WorkspaceDecisions["shadow.broadcast_fyi.routed"]
	}
	before := count()
	_, err := h.mgr.WorkspaceMessage(WorkspaceMessageRequest{WSKey: dir, CallerConvID: "sender", Intent: "fyi", Text: "shadow activity"})
	noErr(t, err, "send")
	h.ls.waitSentContains(t, f.coordConv, "shadow activity", 2*time.Second)
	wantEq(t, count(), before+1, "shadow route")
}
