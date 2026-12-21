//go:build !google3

package swarm

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/coordination"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Intercept only after a real handset transfer. The receiver still has to
// authenticate the resulting bytes with the independently pinned identities.
type tappedLocalWire struct {
	localWire
	last  []byte
	count int
	alter func([]byte) []byte
}

func (w *tappedLocalWire) Send(ctx context.Context, from, to int, b []byte) ([]byte, error) {
	packet, err := w.localWire.Send(ctx, from, to, b)
	if err != nil {
		return nil, err
	}
	w.count++
	w.last = slices.Clone(packet)
	if w.alter != nil {
		packet = w.alter(packet)
	}
	return packet, nil
}

func tapLocalCoordination(t *testing.T, f *swarmFixture) (*tappedLocalWire, string, nex.Public) {
	t.Helper()
	c := &f.live().localCoord
	wire, call, controller, err := c.pair()
	noErr(t, err, "local Comlink call")
	tap := &tappedLocalWire{localWire: wire}
	c.mu.Lock()
	c.wire = tap
	c.mu.Unlock()
	return tap, call, controller
}

func corruptLocalPacket(packet []byte) []byte {
	packet[len(packet)-1] ^= 1
	return packet
}

func TestLocalCoordinationBoard(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord", "local board", "authenticate posts before routing")
	worker := f.spawn("worker", RoleWorker, "flash-lite", parked)
	tap, call, controller := tapLocalCoordination(t, f)
	ls := f.live()
	req := PostBoardRequest{SwarmID: f.id, CallerConvID: f.coordConv, Text: "@worker inspect decisions", ThreadID: "scope"}
	rejected := func(want string) {
		t.Helper()
		before := f.state()
		post, err := f.mgr.PostBoard(req)
		if post != nil || err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("expected rejection containing %q, got post=%v err=%v", want, post, err)
		}
		after := f.state()
		if before.BoardSeq != after.BoardSeq || before.Members[RoleCoordinator].PostCount != after.Members[RoleCoordinator].PostCount || before.Members[worker.Name].PendingWakeSeq != after.Members[worker.Name].PendingWakeSeq {
			t.Fatal("rejected packet changed board, sender count, or recipient wake")
		}
	}
	tap.alter = corruptLocalPacket
	rejected("local coordination")
	tap.alter = nil
	post, err := f.mgr.PostBoard(req)
	noErr(t, err, "valid board post")
	pub, _, err := ls.vault.PublicKey(RoleCoordinator)
	noErr(t, err, "coordinator key")
	body, frame, err := coordination.OpenWithReceipt(call, pub, controller, tap.last)
	noErr(t, err, "verify coordinator-to-controller envelope")
	var cmd struct {
		Op      string           `json:"nectere_op"`
		Swarm   string           `json:"swarm_id"`
		From    string           `json:"from"`
		Request PostBoardRequest `json:"request"`
	}
	noErr(t, json.Unmarshal(body, &cmd), "board command")
	if cmd.Op != "board_post" || cmd.Swarm != f.id || cmd.From != RoleCoordinator || cmd.Request.Text != req.Text || cmd.Request.ThreadID != req.ThreadID || frame.Sender != pub.ID() ||
		post.Meta["fari_root"] != frame.Root || post.Author != RoleCoordinator || post.Action != "post" {
		t.Fatalf("wrong command or board receipt: %+v %+v", cmd, post.Meta)
	}
	prior := tap.last
	tap.alter = func([]byte) []byte { return prior }
	rejected("receipt mismatch")
	// A member can be re-enrolled with identical name, public identity and
	// conversation while an off-lock delivery is in progress.
	tap.alter = func(packet []byte) []byte {
		ls.mu.Lock()
		editMemberFixtureLocked(ls, RoleCoordinator, func(m *MemberRecord) { m.CreatedAt = m.CreatedAt.Add(time.Second) })
		ls.mu.Unlock()
		return packet
	}
	rejected("enrollment changed")
	ls.mu.Lock()
	editMemberFixtureLocked(ls, RoleCoordinator, func(m *MemberRecord) { m.PublicID = worker.PublicID })
	ls.mu.Unlock()
	tap.alter = nil
	count := tap.count
	rejected("missing sender key")
	wantEq(t, tap.count, count, "identity mismatch must not sign")
}

func TestLocalCoordinationTaskDelivery(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord", "local tasks", "verify every operation before applying")
	worker := f.spawn("worker", RoleWorker, "flash-lite", parked)
	f.task("task", "write result", roTask)
	tap, call, controller := tapLocalCoordination(t, f)
	ls := f.live()
	coordKey, _, err := ls.vault.PublicKey(RoleCoordinator)
	noErr(t, err, "coordinator public key")
	workerKey, _, err := ls.vault.PublicKey(worker.Name)
	noErr(t, err, "worker public key")
	check := func(action, op string, sender, recipient nex.Public) {
		t.Helper()
		entries := boardEntriesWithAction(t, f, action)
		if len(entries) != 1 {
			t.Fatalf("%s board entries = %d", action, len(entries))
		}
		payload, frame, err := coordination.OpenWithReceipt(call, sender, recipient, tap.last)
		noErr(t, err, "verify transmitted "+op)
		var cmd localCommand
		noErr(t, json.Unmarshal(payload, &cmd), "decode authorized "+op)
		meta := entries[0].Meta
		if frame.ID != meta["fari_id"] || frame.Root != meta["fari_root"] || frame.Sender != sender.ID() || meta["fari_sender"] != sender.ID() || meta["fari_op"] != op || cmd.Op != op || cmd.Generation != 1 || cmd.SwarmID != f.id || cmd.TaskID != f.state().Tasks["task"].TaskID {
			t.Fatalf("wrong %s operation or receipt: %+v %+v", action, cmd, meta)
		}
	}
	rejected := func(action string, submit func() error) {
		t.Helper()
		before := f.state()
		tap.alter = corruptLocalPacket
		err := submit()
		tap.alter = nil
		if err == nil || !strings.Contains(err.Error(), "local coordination") {
			t.Fatalf("%s corrupt delivery should fail: %v", action, err)
		}
		after := f.state()
		a, b := before.Tasks["task"], after.Tasks["task"]
		if before.BoardSeq != after.BoardSeq || a.Status != b.Status || a.Generation != b.Generation || a.ProtocolHead != b.ProtocolHead || a.ReportHash != b.ReportHash || len(a.Reviews) != len(b.Reviews) {
			t.Fatalf("%s mutated task or board before verification", action)
		}
	}
	claim := ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "task", Assignee: worker.Name, Witness: RoleCoordinator}
	rejected("claim", func() error { _, err := f.mgr.ClaimTask(claim); return err })
	_, err = f.mgr.ClaimTask(claim)
	noErr(t, err, "retry claim")
	check("task_claimed", "task_dispatch", coordKey, workerKey)
	if _, err := coordination.Open(call, coordKey, controller, tap.last); err == nil {
		t.Fatal("dispatch addressed to assignee verified under controller identity")
	}
	report := ReportWorkRequest{SwarmID: f.id, CallerConvID: worker.ConversationID, TaskName: "task", Content: "actual work"}
	rejected("report", func() error { _, err := f.mgr.ReportWork(report); return err })
	result, err := f.mgr.ReportWork(report)
	noErr(t, err, "retry report")
	check("work_reported", "work_report", workerKey, controller)
	review := WitnessReviewRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "task", Assessment: "checked", ExpectedReportHash: result.ReportHash}
	rejected("review", func() error { _, err := f.mgr.WitnessReview(review); return err })
	_, err = f.mgr.WitnessReview(review)
	noErr(t, err, "retry review")
	check("witness_reviewed", "witness_review", coordKey, controller)
}

func TestLocalCoordinationOversize(t *testing.T) {
	f := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker()).initSwarm("coord", "local large", "multi-stream delivery")
	tap, _, _ := tapLocalCoordination(t, f)
	req := PostBoardRequest{SwarmID: f.id, CallerConvID: f.coordConv, Text: strings.Repeat("a", coordination.MaxPayloadBytes+1)}
	before := f.state().BoardSeq
	tap.alter = func(packet []byte) []byte {
		if tap.count == 3 {
			return corruptLocalPacket(packet)
		}
		return packet
	}
	if _, err := f.mgr.PostBoard(req); err == nil || tap.count != 3 {
		t.Fatalf("corrupt final part: err=%v transfers=%d", err, tap.count)
	}
	wantEq(t, f.state().BoardSeq, before, "partial command was published")
	tap.alter = nil
	entry, err := f.mgr.PostBoard(req)
	noErr(t, err, "retry oversized command")
	if entry.Text != req.Text || entry.Meta["fari_root"] == "" || tap.count != 6 {
		t.Fatal("oversized post was not authenticated intact")
	}
}

func TestLocalCoordinationSkipsRemoteEnvelope(t *testing.T) {
	f := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker()).initSwarm("coord", "remote", "avoid double signing")
	f.mgr.SetFederationDispatcher(&cl1BaseFed{pickerPeer: "peer-1", pickerSlots: 4, pickerOK: true})
	f.spawn("remote", RoleWorker, "pro", func(r *SpawnMemberRequest) { r.Transport, r.ComlinkPeer = TransportComlink, "peer-1" })
	f.task("task", "remote task", roTask)
	tap, _, _ := tapLocalCoordination(t, f)
	tap.alter = corruptLocalPacket
	claimed := f.claim("task", "remote", func(r *ClaimTaskRequest) { r.Witness = RoleCoordinator })
	_, err := f.mgr.SubmitRemoteWorkReportForGeneration(f.id, "remote", "task", "complete", "result", "", "", nil, claimed.Generation)
	noErr(t, err, "authenticated remote report")
	wantEq(t, tap.count, 0, "remote operation passed through local Fari")
}

func TestLocalCoordinationSelfClaimAndStage(t *testing.T) {
	f := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker()).initSwarm("coord", "self claim", "verify staged delivery")
	worker := f.spawn("worker", RoleWorker, "flash-lite", parked)
	f.task("task", "write output", roTask, func(r *CreateTaskRequest) {
		r.Outputs = []string{"output", "diff"}
		r.Witnesses = []string{RoleCoordinator}
	})
	tap, call, controller := tapLocalCoordination(t, f)
	f.selfClaim("task", worker.Name)
	workerKey, _, err := f.live().vault.PublicKey(worker.Name)
	noErr(t, err, "worker public key")
	_, frame, err := coordination.OpenWithReceipt(call, workerKey, controller, tap.last)
	noErr(t, err, "open worker self-claim")
	claims := boardEntriesWithAction(t, f, "task_claimed")
	if len(claims) != 1 || claims[0].Meta["fari_op"] != "task_claim" || claims[0].Meta["fari_root"] != frame.Root {
		t.Fatalf("self claim missing verified receipt: %+v", claims)
	}
	req := ReportWorkRequest{SwarmID: f.id, CallerConvID: worker.ConversationID, TaskName: "task", Content: "staged diff", Slot: "diff"}
	tap.alter = corruptLocalPacket
	_, err = f.mgr.ReportWork(req)
	if err == nil || !strings.Contains(err.Error(), "local coordination") || len(f.state().Tasks["task"].Artifacts) != 0 || len(boardEntriesWithAction(t, f, "slot_contributed")) != 0 {
		t.Fatalf("unverified contribution escaped: %v", err)
	}
	tap.alter = nil
	_, err = f.mgr.ReportWork(req)
	noErr(t, err, "retry staged contribution")
	slots := boardEntriesWithAction(t, f, "slot_contributed")
	if len(slots) != 1 || slots[0].Meta["fari_sender"] != worker.PublicID || slots[0].Meta["fari_op"] != "work_report" {
		t.Fatalf("staged contribution missing receipt: %+v", slots)
	}
}
