package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/modeldir"
)

// SearchFunc ranks note IDs within a single validated memread.Request.
type SearchFunc func(ctx context.Context, req memread.Request) ([]memread.Hit, error)

// PeerConfig configures a separate MemoriaPeer adapter serving a bounded
// memread.Grant over a fari.Session.
type PeerConfig struct {
	Scope    string
	Grant    memread.Grant
	Search   SearchFunc
	Model    modeldir.ModelInvoker
	ModelPin ModelPin
}

// MemoriaPeer serves bounded Memoria recall over experiments/resilience/fari
// (nectere/resilience/ctrl/v1), enforcing memread.Router room/note-ID allowlists
// and strict ModelID + CardDigest pinning.
type MemoriaPeer struct {
	scope  string
	router *memread.Router
	search SearchFunc
	model  modeldir.ModelInvoker
	pin    ModelPin
}

// NewMemoriaPeer validates cfg and constructs a MemoriaPeer pinned to cfg.Scope
// and cfg.Grant via cogitamus/memread.New.
func NewMemoriaPeer(cfg PeerConfig) (*MemoriaPeer, error) {
	if cfg.Search == nil {
		return nil, ErrDenied
	}
	router, err := memread.New(cfg.Scope, cfg.Grant)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrScopeMismatch, err)
	}
	return &MemoriaPeer{
		scope:  cfg.Scope,
		router: router,
		search: cfg.Search,
		model:  cfg.Model,
		pin:    cfg.ModelPin,
	}, nil
}

// Rooms returns the peer's sorted permitted room names.
func (p *MemoriaPeer) Rooms() []string {
	if p == nil || p.router == nil {
		return nil
	}
	return p.router.Rooms()
}

// HandleQuery validates req against the peer's memread.Router, runs Search,
// optionally invokes the configured modeldir.ModelInvoker with strict ModelPin
// enforcement, and returns a canonical RecallResponse.
func (p *MemoriaPeer) HandleQuery(ctx context.Context, req RecallRequest) (RecallResponse, error) {
	if p == nil || p.router == nil {
		return RecallResponse{}, ErrDenied
	}
	if req.Schema != WireSchemaV1 || req.Scope != p.scope {
		return RecallResponse{}, ErrScopeMismatch
	}
	if req.Query.Flat {
		return RecallResponse{}, ErrDenied
	}

	res, err := p.router.Recall(req.Query, func(mreq memread.Request) ([]memread.Hit, error) {
		return p.search(ctx, mreq)
	})
	if err != nil {
		return RecallResponse{}, fmt.Errorf("%w: %v", ErrScopeMismatch, err)
	}

	var mr *modeldir.AttestedReply
	if p.model != nil {
		inv := BuildModelInvocation(p.scope, req.Query, res.Hits, p.pin.ModelID)
		reply, err := p.model.Invoke(ctx, inv)
		if err != nil {
			return RecallResponse{}, err
		}
		if err := p.pin.VerifyReply(&reply); err != nil {
			return RecallResponse{}, err
		}
		if err := modeldir.VerifyReplyDigests(inv, reply); err != nil {
			return RecallResponse{}, fmt.Errorf("%w: %v", ErrModelPinMismatch, err)
		}
		mr = &reply
	} else if p.pin.Active() {
		return RecallResponse{}, fmt.Errorf("%w: model pin active without model invoker", ErrModelPinMismatch)
	}

	tokens := ResponseTokenCost(req.Query, res, mr)
	reqDig := CanonicalRequestDigest(p.scope, req.Agent, req.Query)
	recDig := ComputeResponseReceipt(p.scope, reqDig, res, mr, tokens, "")
	return RecallResponse{
		Schema:        WireSchemaV1,
		Scope:         p.scope,
		Result:        res,
		ModelReply:    mr,
		TokensCharged: tokens,
		ReceiptDigest: recDig,
	}, nil
}

// Serve processes incoming Fari control messages on sess until OpFinish is
// acknowledged with OpFinished, the context is cancelled, or an error occurs.
func (p *MemoriaPeer) Serve(ctx context.Context, sess *fari.Session) error {
	if p == nil || sess == nil {
		return ErrDenied
	}
	for {
		msg, err := sess.Receive(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, fari.ErrSessionClosed) {
				return err
			}
			return err
		}
		switch msg.Op {
		case fari.OpQuery:
			var req RecallRequest
			if err := json.Unmarshal(msg.Payload, &req); err != nil {
				return fmt.Errorf("%w: decode query: %v", ErrDenied, err)
			}
			resp, err := p.HandleQuery(ctx, req)
			if err != nil {
				// Return a structured fail-closed error reply so the initiator
				// receives an explicit rejection rather than hanging.
				errResp := RecallResponse{
					Schema:    WireSchemaV1,
					Scope:     p.scope,
					ErrorCode: err.Error(),
				}
				payload, _ := json.Marshal(errResp)
				if repErr := sess.ReplyAndWaitAck(ctx, msg, payload); repErr != nil {
					return repErr
				}
				continue
			}
			payload, err := json.Marshal(resp)
			if err != nil {
				return err
			}
			if err := sess.ReplyAndWaitAck(ctx, msg, payload); err != nil {
				return err
			}
		case fari.OpHeartbeat:
			if _, err := sess.Ack(ctx, msg); err != nil {
				return err
			}
		case fari.OpFinish:
			return sess.RespondFinished(ctx, msg)
		default:
			return fmt.Errorf("%w: unexpected opcode %v", ErrDenied, msg.Op)
		}
	}
}
