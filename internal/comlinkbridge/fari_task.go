package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// A dispatch is a single-use offer, not a general remote-control token.
// The host keeps the assignment, the executing peer keeps the local cascade.
// Both disappear with the verified handshake that carried the assignment.
type taskEnrollment struct {
	peer, publicID string
}

type taskDispatchGrant struct {
	enrollment taskEnrollment
	taskID     string
	streamKey
	task       string
	generation uint64
	review     bool
}

type taskConversation struct {
	run     context.Context
	session swarm.RemoteFariSession
	wake    func(context.Context) error
}

func (l *coordinationLink) removeTaskMember(k streamKey) {
	delete(l.tasks, k)
	for id, g := range l.grants {
		if g.streamKey == k {
			delete(l.grants, id)
		}
	}
}

func (f *PeerSessions) registerDispatch(l *coordinationLink, op remoteOpMessage) {
	switch op.NectereOp {
	case OpTaskDispatchBatch:
		for _, sub := range op.BatchOps {
			sub.NectereOp = OpTaskDispatch
			f.registerDispatch(l, sub)
		}
		return
	case OpTaskDispatch, OpReviewRequest, OpTaskCancel:
	default:
		return
	}
	k := streamKey{SwarmID: op.SwarmID, MemberName: normalizeMember(op.MemberName)}
	f.mu.lockInternal()
	defer f.mu.unlockInternal()
	peer := f.memberToPeer[memberKey(k.SwarmID, k.MemberName)]
	if _, ok := f.authorizedStreams[peer][k]; !ok || activeFariLink(f.circuits[peer]) != l {
		return
	}
	if s, ok := l.tasks[k]; ok && s.TaskName == op.TaskName {
		if s.Generation > op.Generation || s.SessionID == op.MsgID {
			return
		}
		if op.NectereOp == OpTaskCancel || s.Generation < op.Generation {
			delete(l.tasks, k)
		}
	}
	for id, g := range l.grants {
		if g.streamKey == k && g.task == op.TaskName && g.generation <= op.Generation {
			delete(l.grants, id)
		}
	}
	if op.NectereOp == OpTaskCancel || op.MsgID == "" || len(l.grants) >= 4096 {
		return
	}
	if l.grants == nil {
		l.grants = make(map[string]taskDispatchGrant)
	}
	enrollment, ok := f.circuits[peer].fariMembers[k]
	if !ok || enrollment.publicID == "" || enrollment.peer == "" || op.TaskID == "" {
		return
	}
	l.grants[op.MsgID] = taskDispatchGrant{
		streamKey: k, task: op.TaskName, taskID: op.TaskID, generation: op.Generation,
		review: op.NectereOp == OpReviewRequest, enrollment: enrollment,
	}
}

type taskFariAPI interface {
	remoteFariAPI
	AuthorizeFariTask(swarm.RemoteFariSession) (swarm.RemoteFariSession, error)
}

func (a *daemonRemoteControlAPI) AuthorizeFariTask(s swarm.RemoteFariSession) (swarm.RemoteFariSession, error) {
	if a == nil || a.h == nil || a.h.swarms == nil {
		return swarm.RemoteFariSession{}, errFariInactive
	}
	return a.h.swarms.AuthorizeFariTask(s)
}

func (f *PeerSessions) handleTaskConversation(ctx context.Context, peer, call string, op remoteOpMessage) {
	f.mu.lockInternal()
	l := activeFariLink(f.circuits[peer])
	f.mu.unlockInternal()
	if l == nil || l.primary != call || l.inbound != op.fariBinding || op.MsgID == "" || op.OperationID == "" {
		return
	}
	switch op.NectereOp {
	case OpFariResponse:
		_ = f.deliverPendingCall(op.OperationID, peer, op)
	case OpFariWake:
		f.mu.lockInternal()
		w := l.workers[op.ConvID]
		f.mu.unlockInternal()
		if w == nil || w.session.SessionID != op.OperationID || w.session.SwarmID != op.SwarmID || w.session.MemberName != op.MemberName || !f.IsAllowedParent(peer, l.public.ID()) {
			return
		}
		f.dispatchInboundControlAsync(ctx, op.NectereOp, 5*time.Second, func(ctx context.Context) {
			if w.run.Err() != nil || !f.fariActive(peer, call) {
				return
			}
			ctx, cancel := context.WithCancel(ctx)
			stop := context.AfterFunc(w.run, cancel)
			defer stop()
			defer cancel()
			_ = w.wake(ctx)
		})
	case OpFariRequest:
		f.dispatchInboundControlAsync(ctx, op.NectereOp, f.resolvedRPCTimeout(), func(ctx context.Context) {
			resp := remoteOpMessage{NectereOp: OpFariResponse, MsgID: newMsgID(), OperationID: op.MsgID}
			data, err := f.performTaskFari(ctx, peer, l, op)
			if err != nil {
				resp.Reason = err.Error()
			} else {
				resp.Payload = data
			}
			_ = f.sendTaskFari(ctx, peer, l, resp)
		})
	}
}

func (f *PeerSessions) performTaskFari(ctx context.Context, peer string, l *coordinationLink, op remoteOpMessage) (json.RawMessage, error) {
	if op.ConvID == "" || len(op.ConvID) > 512 || op.OperationID == "" {
		return nil, errFariInactive
	}
	k := streamKey{SwarmID: op.SwarmID, MemberName: op.MemberName}
	api, ok := f.resolvedSwarmAPI().(taskFariAPI)
	if !ok {
		return nil, errFariInactive
	}
	f.mu.lockInternal()
	if _, ok := f.authorizedStreams[peer][k]; !ok || f.memberToPeer[memberKey(k.SwarmID, k.MemberName)] != peer || activeFariLink(f.circuits[peer]) != l {
		f.mu.unlockInternal()
		return nil, errFariInactive
	}
	if op.Slot == "open" {
		g, ok := l.grants[op.OperationID]
		f.mu.unlockInternal()
		if !ok || g.streamKey != k || g.task != op.TaskName || g.generation != op.Generation {
			return nil, errFariInactive
		}
		s, err := api.AuthorizeFariTask(swarm.RemoteFariSession{
			TaskWorker: true, SwarmID: k.SwarmID, MemberName: k.MemberName, Peer: peer,
			ConvID: op.ConvID, SessionID: op.OperationID, TaskName: g.task, TaskID: g.taskID,
			Generation: g.generation, Review: g.review,
			EnrolledPeer: g.enrollment.peer, PublicID: g.enrollment.publicID,
		})
		if err != nil {
			return nil, errFariInactive
		}
		f.mu.lockInternal()
		defer f.mu.unlockInternal()
		if activeFariLink(f.circuits[peer]) != l || l.grants[op.OperationID] != g {
			return nil, errFariInactive
		}
		delete(l.grants, op.OperationID)
		if l.tasks == nil {
			l.tasks = make(map[streamKey]swarm.RemoteFariSession)
		}
		l.tasks[k] = s
		return nil, nil
	}
	s, ok := l.tasks[k]
	if !ok || s.ConvID != op.ConvID || s.SessionID != op.OperationID || s.TaskName != op.TaskName || s.Generation != op.Generation {
		f.mu.unlockInternal()
		return nil, errFariInactive
	}
	if op.Slot == "close" {
		delete(l.tasks, k)
		f.mu.unlockInternal()
		return nil, nil
	}
	f.mu.unlockInternal()
	if op.Slot != "call" {
		return nil, errFariInactive
	}
	req, err := decodeAttachedFari(op.Payload)
	if err != nil {
		return nil, err
	}
	res, err := api.RemoteFari(ctx, s, req)
	if err != nil {
		return nil, err
	}
	return json.Marshal(res)
}

func (f *PeerSessions) sendTaskFari(ctx context.Context, peer string, l *coordinationLink, op remoteOpMessage) error {
	f.mu.lockInternal()
	client := f.client
	valid := activeFariLink(f.circuits[peer]) == l && f.callToPeer[l.primary] == peer
	f.mu.unlockInternal()
	if client == nil || !valid {
		return errFariInactive
	}
	op.ProtoVersion = ComlinkProtoV2
	raw, err := json.Marshal(op)
	if err != nil {
		return err
	}
	return f.sendOperation(ctx, client, l.primary, op, raw)
}

func (f *PeerSessions) taskFariRPC(ctx context.Context, l *coordinationLink, s swarm.RemoteFariSession, slot string, data json.RawMessage) (json.RawMessage, error) {
	ctx, cancel := context.WithTimeout(ctx, f.resolvedRPCTimeout())
	defer cancel()
	op := remoteOpMessage{NectereOp: OpFariRequest, MsgID: newMsgID(), OperationID: s.SessionID, Slot: slot, SwarmID: s.SwarmID, TaskName: s.TaskName, Generation: s.Generation, MemberName: s.MemberName, ConvID: s.ConvID, Payload: data}
	ch, remove := f.registerPendingCall(op.MsgID, s.Peer, OpFariResponse)
	defer remove()
	if err := f.sendTaskFari(ctx, s.Peer, l, op); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case reply := <-ch:
		if reply.fariBinding != l.inbound || !f.fariActive(s.Peer, l.primary) {
			return nil, errFariInactive
		}
		if reply.Reason != "" {
			return nil, errors.New(reply.Reason)
		}
		return reply.Payload, nil
	}
}

// TaskFari resolves only the locally authenticated cascade for an active
// worker or reviewer. A caller cannot name the remote identity to assume.
func (f *PeerSessions) TaskFari(ctx context.Context, swarmID, caller string, req swarm.FariRequest) (*swarm.FariResponse, bool, error) {
	dispatch := swarm.FariTaskDispatchID(ctx)
	if dispatch == "" {
		return nil, false, nil
	}
	f.mu.lockInternal()
	var l *coordinationLink
	var w *taskConversation
	for _, c := range f.circuits {
		if link := activeFariLink(c); link != nil && link.workers[caller] != nil {
			candidate := link.workers[caller]
			if candidate.session.SessionID != dispatch {
				continue
			}
			if w != nil {
				f.mu.unlockInternal()
				return nil, true, errFariInactive
			}
			l, w = link, candidate
		}
	}
	f.mu.unlockInternal()
	if w == nil {
		return nil, false, nil
	}
	if w.session.SwarmID != swarmID || w.run.Err() != nil || !f.IsAllowedParent(w.session.Peer, l.public.ID()) {
		return nil, true, errFariInactive
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(w.run, cancel)
	defer stop()
	data, err := json.Marshal(req)
	if err != nil {
		return nil, true, err
	}
	reply, err := f.taskFariRPC(ctx, l, w.session, "call", data)
	if err != nil {
		return nil, true, err
	}
	var out *swarm.FariResponse
	if json.Unmarshal(reply, &out) != nil || out == nil {
		return nil, true, ErrRemoteControlCorrupt
	}
	return out, true, nil
}

func (h *InboundDaemonHandler) attachTaskFari(run context.Context, meta InboundMessageContext, op remoteOpMessage, cascade, model string, prompt *string) func() {
	noOp := func() {}
	if h.fed == nil || op.fariBinding == "" || op.fariDispatchID == "" || !h.fed.IsAllowedParent(meta.PeerNumber, meta.PeerPubID) {
		return noOp
	}
	f := h.fed.PeerSessions
	f.mu.lockInternal()
	l := activeFariLink(f.circuits[meta.PeerNumber])
	f.mu.unlockInternal()
	if l == nil || l.inbound != op.fariBinding {
		return noOp
	}
	s := swarm.RemoteFariSession{SwarmID: op.SwarmID, Peer: meta.PeerNumber, MemberName: normalizeMember(op.MemberName), ConvID: cascade, SessionID: op.fariDispatchID, TaskName: op.TaskName, Generation: op.Generation, TaskWorker: true, Review: op.NectereOp == OpReviewRequest}
	ctx, cancel := context.WithTimeout(run, 5*time.Second)
	defer cancel()
	if _, err := f.taskFariRPC(ctx, l, s, "open", nil); err != nil {
		return noOp
	}
	life, end := context.WithCancel(run)
	w := &taskConversation{run: life, session: s, wake: func(ctx context.Context) error {
		return h.opts.LS.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cascade, PlanModel: model, ClientMessageID: newMsgID(), Prompt: "New private Fari message. Use nex_fari with action=inbox and the assigned swarm_id, then read the conversation."})
	}}
	f.mu.lockInternal()
	if l.workers == nil {
		l.workers = make(map[string]*taskConversation)
	}
	l.workers[cascade] = w
	f.mu.unlockInternal()
	*prompt += fmt.Sprintf("\nPrivate Comlink conversation enabled. You may call nex_fari with swarm_id=%q and action=inbox, read or send. Use peer=\"coordinator\" for questions. Return your deliverable in your final message.\n", op.SwarmID)
	return func() {
		end()
		f.mu.lockInternal()
		if l.workers[cascade] == w {
			delete(l.workers, cascade)
		}
		f.mu.unlockInternal()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = f.taskFariRPC(ctx, l, s, "close", nil)
	}
}
