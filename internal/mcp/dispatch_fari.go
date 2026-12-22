package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// A single-task credential never enters generic MCP dispatch, local
// membership resolution or the persistent remote attachment fallback.
func (e *Executor) executeFariTask(ctx context.Context, name string, claims execauth.Claims, args map[string]any) CallResult {
	if name != "nex_fari" || strArg(args, "swarm_id") != claims.SwarmID {
		return errResult(errors.New("remote task credential permits only nex_fari for the assigned swarm"))
	}
	if _, err := normalizeToolArgs(name, args); err != nil {
		return errResult(err)
	}
	ctx, convID, ok := e.Swarms.FariTaskContext(ctx, claims)
	if !ok || convID == "" || strArg(args, "swarm_id") != claims.SwarmID {
		return errResult(errors.New("inactive remote Fari task"))
	}
	reply, text, err := e.dispatchFari(ctx, claims.SwarmID, convID, args, true)
	if err != nil {
		return errResult(err)
	}
	return CallResult{Content: []ContentBlock{{Type: "text", Text: text}}, StructuredContent: reply}
}

func (e *Executor) dispatchFari(ctx context.Context, swarmID, callerConvID string, args map[string]any, taskOnly bool) (any, string, error) {
	// Reject invalid UTF-8 before encoding/json can replace it, and null tokens
	// before they can silently decode as vocabulary token zero.
	if text, ok := args["text"]; ok {
		s, ok := text.(string)
		if !ok || !utf8.ValidString(s) {
			return nil, "", errors.New("nex_fari requires UTF-8 text")
		}
		if _, present := args["tokens"]; present {
			return nil, "", errors.New("nex_fari accepts either text or tokens")
		}
		if len(s) > fari.MaxTokensV1 {
			return nil, "", fmt.Errorf("nex_fari accepts at most %d UTF-8 bytes of text", fari.MaxTokensV1)
		}
	}
	// Bound decoded JSON arrays before remarshal allocates one pointer per ID.
	if ids, ok := args["tokens"].([]any); ok && len(ids) > fari.MaxTokensV1 {
		return nil, "", fmt.Errorf("nex_fari accepts at most %d tokens", fari.MaxTokensV1)
	}
	var input struct {
		swarm.FariRequest
		Tokens []*uint16 `json:"tokens"`
	}
	if err := remarshal(args, &input); err != nil {
		return nil, "", errors.New("invalid nex_fari arguments: check field types and integer tokens in 0..65535")
	}
	if _, present := args["tokens"]; present {
		if input.Tokens == nil || len(input.Tokens) > fari.MaxTokensV1 {
			return nil, "", fmt.Errorf("nex_fari tokens must be an array of up to %d integers", fari.MaxTokensV1)
		}
		input.FariRequest.Tokens = make([]uint16, len(input.Tokens))
		for i, token := range input.Tokens {
			if token == nil {
				return nil, "", errors.New("nex_fari tokens cannot contain null")
			}
			input.FariRequest.Tokens[i] = *token
		}
	}
	reply, err := e.routeFari(ctx, swarmID, callerConvID, input.FariRequest, taskOnly)
	if err != nil {
		return nil, "", err
	}
	raw, err := json.Marshal(reply)
	return reply, string(raw), err
}

// Never pass the MCP argument map to generic RPC. Local-only verification
// runs before dispatch. Then route the validated, typed request using only
// the caller's own explicit attachment, with local swarms taking precedence.
func (e *Executor) routeFari(ctx context.Context, swarmID, callerConvID string, req swarm.FariRequest, taskOnly bool) (*swarm.FariResponse, error) {
	if callerConvID == "" || swarmID == "" {
		return nil, errors.New("nex_fari requires a verified caller and explicit swarm_id")
	}
	if !taskOnly {
		if _, local := e.Swarms.GetSwarmReadOnly(swarmID); local {
			resolved, err := e.Swarms.ResolveTargetSwarm(callerConvID, swarmID, "nex_fari", req.Action, req.TaskName, "")
			if err != nil {
				return nil, err
			}
			return e.Swarms.Fari(ctx, resolved, callerConvID, req)
		}
	}
	bridge := e.remoteControlBridge()
	if taskOnly {
		if task, ok := bridge.(interface {
			TaskFari(context.Context, string, string, swarm.FariRequest) (*swarm.FariResponse, bool, error)
		}); ok {
			if res, handled, err := task.TaskFari(ctx, swarmID, callerConvID, req); handled || err != nil {
				return res, err
			}
		}
		return nil, errors.New("no active remote Fari task route")
	}
	store, err := e.Swarms.RemoteAttachmentStore()
	if err != nil {
		return nil, err
	}
	att, ok := store.Get(callerConvID, swarmID)
	if !ok || att.LocalConvID != callerConvID || att.SwarmID != swarmID || att.SessionToken == "" {
		return nil, errors.New("nex_fari: not authorized for this swarm")
	}
	remote, ok := bridge.(interface {
		AttachedFari(context.Context, swarm.RemoteAttachment, swarm.FariRequest) (*swarm.FariResponse, error)
	})
	if !ok {
		return nil, swarm.ErrRemoteControlUnavailable
	}
	return remote.AttachedFari(ctx, att, req)
}
