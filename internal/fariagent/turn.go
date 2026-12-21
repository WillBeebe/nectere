//go:build !google3

// Package fariagent runs a single private Fari conversation between two
// enrolled Nectere members. Neither member has an IDE or command executor.
package fariagent

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"slices"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// TurnResult identifies the signed member conversation inside a Comlink call.
// RequestID is the complete say or end frame cited by ReplyID.
type TurnResult struct {
	SwarmID, Member, MemberID, RequestID, ReplyID, Root string
	Tokens                                              []uint16
}

// Turn creates a fresh swarm for exactly one exchange. The worker's answer
// function receives only its verified message and has no swarm credentials.
func Turn(ctx context.Context, name string, tokens []uint16, answer func(context.Context, []uint16) ([]uint16, error)) (result TurnResult, err error) {
	return TurnObserved(ctx, name, tokens, answer, nil)
}

// Observer receives a detached copy of each verified read. An end frame
// carries only its newly delivered suffix, never earlier provisional parts.
type Observer func(swarmID, from, to string, frame fari.Frame)

// TurnObserved observes this one isolated conversation in delivery order.
// The observer gets no manager, credentials or ability to alter inference.
func TurnObserved(ctx context.Context, name string, tokens []uint16, answer func(context.Context, []uint16) ([]uint16, error), observe Observer) (result TurnResult, err error) {
	if err := ctx.Err(); err != nil {
		return TurnResult{}, err
	}
	if name == "" || name == "gateway" || name == swarm.RoleCoordinator || name == "all" || model.NormalizeMemberName(name) != name {
		return TurnResult{}, errors.New("fari agent: invalid worker name")
	}
	if answer == nil || len(tokens) == 0 || len(tokens) > fari.MaxStreamTokensV1 {
		return TurnResult{}, errors.New("fari agent: invalid turn")
	}

	dir, err := os.MkdirTemp("", "nectere-fari-")
	if err != nil {
		return TurnResult{}, err
	}
	defer func() {
		if cleanupErr := os.RemoveAll(dir); cleanupErr != nil {
			result, err = TurnResult{}, errors.Join(err, cleanupErr)
		}
	}()
	// Never inherit a configured database or an existing conversation. Close
	// the manager (including all background writers) before removing the vault.
	var key [32]byte
	rand.Read(key[:])
	store := swarm.NewLocalEncryptedBackend(filepath.Join(dir, "swarms"), key[:])
	mgr, err := swarm.NewManager(nil, dir, dir, store)
	if err != nil {
		return TurnResult{}, err
	}
	defer mgr.Close()
	const coordinator = "fari-turn"
	snap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title: "Ada Fari turn", GoalPurpose: "Answer one verified Fari message",
		CoordinatorConvID: coordinator, PermissionPolicy: schema.PermissionPolicyStrict,
		PlacementPolicy: swarm.PlacementPolicyLocalOnly, ReadOnly: true,
	})
	if err != nil {
		return TurnResult{}, err
	}
	enroll := func(member, brief string) (*swarm.MemberRecord, error) {
		return mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordinator, Name: member, Brief: brief,
			Role: swarm.RoleWorker, Transport: swarm.TransportLocal, StartParked: true,
		})
	}
	gateway, err := enroll("gateway", "Deliver one message and read its signed answer")
	if err != nil {
		return TurnResult{}, err
	}
	worker, err := enroll(name, "Answer the gateway's complete message in Fari")
	if err != nil {
		return TurnResult{}, err
	}
	thread := conversation{manager: mgr, swarmID: snap.SwarmID, observe: observe}
	var request fari.Frame
	for rest := tokens; len(rest) > 0; {
		n := min(len(rest), fari.MaxTokensV1)
		kind, want := "say", rest[:n]
		if n < len(rest) {
			kind = "part"
		} else if request.ID != "" {
			// The receiver's end frame must contain the entire utterance.
			kind, want = "end", tokens
		}
		request, err = thread.exchange(ctx, gateway, worker, request, kind, rest[:n], want)
		if err != nil {
			return TurnResult{}, err
		}
		rest = rest[n:]
	}
	if err := ctx.Err(); err != nil {
		return TurnResult{}, err
	}
	response, err := answer(ctx, request.Tokens)
	if err != nil {
		return TurnResult{}, err
	}
	if len(response) == 0 || len(response) > fari.MaxTokensV1 {
		return TurnResult{}, errors.New("fari agent: invalid answer length")
	}
	reply, err := thread.exchange(ctx, worker, gateway, request, "refer", response, response)
	if err != nil {
		return TurnResult{}, err
	}
	return TurnResult{
		SwarmID: snap.SwarmID, Member: worker.Name, MemberID: worker.PublicID,
		RequestID: request.ID, ReplyID: reply.ID, Root: reply.Root, Tokens: reply.Tokens,
	}, nil
}

type conversation struct {
	manager *swarm.Manager
	swarmID string
	observe Observer
}

// Read from the other member's authenticated replica. A send receipt alone
// cannot stand in for the worker's request or the gateway's received answer.
func (c conversation) exchange(ctx context.Context, from, to *swarm.MemberRecord, prev fari.Frame, kind string, chunk, want []uint16) (fari.Frame, error) {
	sent, err := c.manager.Fari(ctx, c.swarmID, from.ConversationID, swarm.FariRequest{
		Action: "send", Peer: to.Name, Kind: kind, Tokens: chunk, ReplyTo: prev.ID,
	})
	if err != nil {
		return fari.Frame{}, err
	}
	read, err := c.manager.Fari(ctx, c.swarmID, to.ConversationID, swarm.FariRequest{
		Action: "read", Peer: from.Name, AfterSeq: prev.Seq, Limit: 1,
	})
	if err != nil {
		return fari.Frame{}, err
	}
	if len(sent.Frames) != 1 || len(read.Frames) != 1 || read.Count != prev.Seq+1 || sent.Count != read.Count {
		return fari.Frame{}, errors.New("fari agent: incomplete conversation")
	}
	f := read.Frames[0].Frame
	if f.ID == "" || f.ID != sent.Frames[0].ID || f.Root == "" || f.Root != sent.Root || f.Root != read.Root ||
		f.Seq != read.Count || f.Sender != from.PublicID || f.Kind != kind || f.ReplyTo != prev.ID || !slices.Equal(f.Tokens, want) {
		return fari.Frame{}, errors.New("fari agent: mismatched frame")
	}
	if c.observe != nil {
		delivery := f
		delivery.Tokens = slices.Clone(f.Tokens[len(f.Tokens)-len(chunk):])
		c.observe(c.swarmID, from.Name, to.Name, delivery)
	}
	return f, nil
}
