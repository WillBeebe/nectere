package swarm

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/coordination"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

// The in-memory Comlink call carries independent, signed Fari operations.
// The caller and recipient of each operation come from the swarm vaults.
// The controller is a receive-only service distinct from every member,
// including @coordinator. It never signs on a member's behalf.
type localCoordination struct {
	recorder   *atomic.Pointer[farirecord.Recorder]
	mu         sync.Mutex
	wire       localWire
	call       string
	controller nex.Public
	closed     bool
}

type localWire interface {
	Send(context.Context, int, int, []byte) ([]byte, error)
	Close() error
}

func (c *localCoordination) pair() (localWire, string, nex.Public, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, "", nex.Public{}, errors.New("local coordination closed")
	}
	if c.wire == nil {
		key, err := nex.NewIdentity()
		if err != nil {
			return nil, "", nex.Public{}, err
		}
		defer clear(key.Signing)
		defer clear(key.Encryption)
		pub, err := key.Public()
		if err != nil {
			return nil, "", nex.Public{}, err
		}
		wire, call, err := link.NewPair(coordination.Prefix)
		if err != nil {
			return nil, "", nex.Public{}, err
		}
		c.wire, c.call, c.controller = wire, call, pub
	}
	return c.wire, c.call, c.controller, nil
}

func (c *localCoordination) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	if c.wire != nil {
		_ = c.wire.Close()
		c.wire = nil
	}
}

type localReceipt struct {
	op, id, root, sender string
}

func (r localReceipt) meta(meta map[string]string) map[string]string {
	if r.id != "" {
		if meta == nil {
			meta = make(map[string]string)
		}
		meta["fari_op"], meta["fari_id"], meta["fari_root"], meta["fari_sender"] = r.op, r.id, r.root, r.sender
	}
	return meta
}

type localCommand struct {
	Op           string `json:"nectere_op"`
	Action       string `json:"action,omitempty"`
	SwarmID      string `json:"swarm_id"`
	From         string `json:"from"`
	To           string `json:"to"`
	TaskName     string `json:"task_name,omitempty"`
	TaskID       string `json:"task_id,omitempty"`
	SpecRevision int    `json:"spec_revision,omitempty"`
	Generation   uint64 `json:"generation,omitempty"`
	ProtocolID   string `json:"protocol_id,omitempty"`
	ReportHash   string `json:"report_hash,omitempty"`
	Request      any    `json:"request"`
}

// coordinateLocked must succeed before the caller applies a command. Comlink
// peers already have an authenticated remote envelope. google3 has no handset.
// For posts, reports and blackboard writes drop the supplied lock around the
// transfer, and fence the result to the same enrollment and task version.
// For task transactions, retain the critical section across the pure
// in-memory exchange. No external transport or application handler runs here.
func (ls *liveSwarm) coordinateLocked(lock sync.Locker, cmd localCommand, conv string, task *TaskRecord) (localReceipt, error) {
	if !link.Available {
		return localReceipt{}, nil
	}
	member := ls.aggregate.Member(cmd.From)
	if member == nil || member.State == MemberStateKilled || conv != "" && member.ConversationID != conv {
		return localReceipt{}, fmt.Errorf("local coordination: inactive sender @%s", cmd.From)
	}
	if member.Transport == TransportComlink {
		return localReceipt{}, nil
	}
	cmd.SwarmID = ls.swarmID
	var target nex.Public
	if cmd.To == "" {
		cmd.To = "$controller"
	} else {
		peer := ls.aggregate.Member(cmd.To)
		if peer == nil || peer.State == MemberStateKilled {
			return localReceipt{}, fmt.Errorf("local coordination: inactive recipient @%s", cmd.To)
		}
		if peer.Transport == TransportComlink {
			return localReceipt{}, nil
		}
		pub, ok, err := ls.memberVaultLocked(peer.Name).PublicKey(peer.Name)
		if err != nil || !ok || pub.ID() != peer.PublicID {
			return localReceipt{}, fmt.Errorf("local coordination: missing recipient key for @%s", peer.Name)
		}
		target = pub
	}
	vault := ls.memberVaultLocked(member.Name)
	if vault == nil {
		return localReceipt{}, errors.New("local coordination: missing sender vault")
	}
	key, sender, ok, err := vault.Identity(member.Name)
	defer clear(key.Signing)
	defer clear(key.Encryption)
	if err != nil || !ok || sender.ID() != member.PublicID {
		return localReceipt{}, fmt.Errorf("local coordination: missing sender key for @%s", cmd.From)
	}
	taskName := cmd.TaskName
	if task != nil {
		taskName = task.Name
	}
	if lock != nil {
		lock.Unlock()
	}
	receipt, err := ls.localCoord.send(cmd, taskName, key, sender, target)
	if lock != nil {
		lock.Lock()
		cur := ls.aggregate.Member(cmd.From)
		if !ls.active.Load() || !lifecycle.ObserveEnrollment(member).Matches(cur) || cur.State == MemberStateKilled || cur.Transport != member.Transport {
			return localReceipt{}, errors.New("local coordination: sender enrollment changed")
		}
		if task != nil {
			current := ls.aggregate.Task(task.Name)
			if !lifecycle.VersionOf(task).Matches(current) || current.TaskID != task.TaskID || current.ProtocolID != task.ProtocolID || current.Assignee != task.Assignee {
				return localReceipt{}, fmt.Errorf("local coordination: task %q changed during delivery", task.Name)
			}
		}
	}
	if err != nil {
		return localReceipt{}, fmt.Errorf("local coordination %s: %w", cmd.Op, err)
	}
	return receipt, nil
}

func (c *localCoordination) send(cmd localCommand, taskName string, key nex.Identity, sender, target nex.Public) (localReceipt, error) {
	wire, call, controller, err := c.pair()
	if err != nil {
		return localReceipt{}, err
	}
	if cmd.To == "$controller" {
		target = controller
	}
	var recorder *farirecord.Recorder
	var session uint64
	if c.recorder != nil {
		if recorder = c.recorder.Load(); recorder != nil {
			session = recorder.Session(cmd.SwarmID, false)
		}
	}
	transfer := func(payload []byte) (localReceipt, error) {
		packet, sent, err := coordination.SealWithReceipt(call, key, target, payload)
		if err != nil {
			return localReceipt{}, err
		}
		packet, err = wire.Send(context.Background(), 0, 1, packet)
		if err != nil {
			return localReceipt{}, err
		}
		body, got, err := coordination.OpenWithReceipt(call, sender, target, packet)
		if err != nil {
			return localReceipt{}, err
		}
		// Require exactly this invocation, including its fresh signed salt.
		// A valid packet replayed on the same circuit cannot authorize a retry.
		if got.ID != sent.ID || got.Root != sent.Root || !bytes.Equal(body, payload) {
			return localReceipt{}, errors.New("verified command or receipt mismatch")
		}
		// OpenWithReceipt returns the exact assembled tokens on the receiver.
		// This records delivery of each signed part, not a later state change.
		if session != 0 {
			recorder.Capture(cmd.SwarmID, farirecord.Frame{
				Session: session, At: time.Now().UnixMilli(), From: cmd.From, To: cmd.To, Task: taskName,
				Op: cmd.Op, Kind: got.Kind, ID: got.ID, Root: got.Root,
				Tokens: got.Tokens, Payload: string(body),
			})
		}
		return localReceipt{op: cmd.Op, id: got.ID, root: got.Root, sender: got.Sender}, nil
	}
	payload, err := json.Marshal(cmd)
	if err != nil {
		return localReceipt{}, err
	}
	if len(payload) <= coordination.MaxPayloadBytes {
		return transfer(payload)
	}
	// A work report or board post can exceed a single Fari stream. Each
	// signed part binds its index and the complete command digest, so the
	// final receipt commits to every byte. Publish only after all parts pass.
	const size = coordination.MaxPayloadBytes / 2
	digest := fmt.Sprintf("%x", sha256.Sum256(payload))
	total := (len(payload) + size - 1) / size
	var receipt localReceipt
	for i := range total {
		cmd.Request = struct {
			Part   int    `json:"part"`
			Count  int    `json:"count"`
			Digest string `json:"sha256"`
			Data   []byte `json:"data"`
		}{i + 1, total, digest, payload[i*size : min((i+1)*size, len(payload))]}
		part, err := json.Marshal(cmd)
		if err != nil {
			return localReceipt{}, err
		}
		receipt, err = transfer(part)
		if err != nil {
			return localReceipt{}, err
		}
	}
	return receipt, nil
}

// Bind resolved choices, including automatic dispatch and NextReady, to the
// same task and witness set that Nexum will commit.
func (ls *liveSwarm) coordinateClaimLocked(caller, assignee string, task *TaskRecord, req ClaimTaskRequest, witnesses []string, notes string) (localReceipt, error) {
	req.SwarmID, req.TaskName, req.Assignee = ls.swarmID, task.Name, assignee
	req.Witness, req.Witnesses = "", witnesses
	cmd := localCommand{
		Op: "task_dispatch", From: caller, To: assignee, TaskID: task.TaskID, Generation: task.Generation + 1,
		Request: struct {
			ClaimTaskRequest
			Purpose            string   `json:"purpose"`
			AcceptanceCriteria string   `json:"acceptance_criteria"`
			Outputs            []string `json:"outputs"`
			OwnedPaths         []string `json:"owned_paths,omitempty"`
			ReadPaths          []string `json:"read_paths,omitempty"`
			Notes              string   `json:"notes,omitempty"`
		}{req, task.Purpose, task.AcceptanceCriteria, task.Outputs, task.OwnedPaths, task.ReadPaths, notes},
	}
	if caller == assignee {
		cmd.Op, cmd.To = "task_claim", ""
	}
	return ls.coordinateLocked(nil, cmd, req.CallerConvID, task)
}

// A batch (including a split) has one authenticated caller. Nested declarations
// cannot choose another swarm or request a signature as a different member.
func (ls *liveSwarm) localDeclarations(conv string, tasks []CreateTaskRequest) []CreateTaskRequest {
	if !link.Available {
		return nil
	}
	out := slices.Clone(tasks)
	for i := range out {
		out[i].SwarmID, out[i].CallerConvID = ls.swarmID, conv
	}
	return out
}

// Task changes are authorized by the caller's existing role and lifecycle
// checks. Bind the signed command to the observed task revision and attempt
// before starting a journal, signing a lifecycle receipt or changing the DAG.
func (ls *liveSwarm) coordinateTaskChangeLocked(caller, conv, action string, task *TaskRecord, request any, dryRun bool) (localReceipt, error) {
	if dryRun || !link.Available {
		return localReceipt{}, nil
	}
	op := "task_mutate"
	switch req := request.(type) {
	case ResolveTaskRequest:
		op = "task_resolve"
		request = struct {
			ResolveTaskRequest
			Auto bool `json:"auto_settled,omitempty"`
		}{req, req.AutoSettled}
	case CancelTaskRequest:
		op = "task_cancel"
	case SplitTaskRequest:
		req.Subtasks = ls.localDeclarations(conv, req.Subtasks)
		request = req
	case UpdateTaskRequest:
		// Absent slices keep the current values. An explicit [] clears them.
		request = struct {
			UpdateTaskRequest
			OwnedPaths []string `json:"owned_paths"`
			ReadPaths  []string `json:"read_paths"`
			Witnesses  []string `json:"required_witnesses"`
		}{req, req.OwnedPaths, req.ReadPaths, req.Witnesses}
	case RewireTaskRequest:
		req.ReplaceDependsOn = req.ReplaceDependsOn || req.DependsOn != nil
		req.ReplaceGateDeps = req.ReplaceGateDeps || req.GateDependencies != nil
		request = req
	case SkipTaskRequest, HoldTaskRequest:
		// Their action distinguishes skip/supersede and hold/resume.
	default:
		return localReceipt{}, errors.New("local coordination: unknown task change")
	}
	return ls.coordinateLocked(nil, localCommand{
		Op: op, Action: action, From: caller, TaskName: task.Name, TaskID: task.TaskID,
		SpecRevision: task.SpecRevision, Generation: task.Generation, ProtocolID: task.ProtocolID,
		ReportHash: task.ReportHash, Request: request,
	}, conv, task)
}
