package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/fari"
	"github.com/WillBeebe/nectere/internal/swarm"
)

func (e *Executor) dispatchFari(ctx context.Context, swarmID, callerConvID string, args map[string]any) (any, string, error) {
	// Reject invalid UTF-8 before encoding/json can replace it, and null tokens
	// before they can silently decode as vocabulary token zero.
	if text, ok := args["text"]; ok {
		if s, ok := text.(string); !ok || !utf8.ValidString(s) {
			return nil, "", errors.New("nex_fari requires UTF-8 text")
		}
		if _, present := args["tokens"]; present {
			return nil, "", errors.New("nex_fari accepts either text or tokens")
		}
	}
	// Bound decoded JSON arrays before remarshal allocates one pointer per ID.
	if ids, ok := args["tokens"].([]any); ok && len(ids) > fari.MaxTokens {
		return nil, "", errors.New("nex_fari accepts at most 256 tokens")
	}
	var input struct {
		swarm.FariRequest
		Tokens []*uint16 `json:"tokens"`
	}
	if err := remarshal(args, &input); err != nil {
		return nil, "", errors.New("invalid nex_fari arguments: check field types and integer tokens in 0..65535")
	}
	if _, present := args["tokens"]; present {
		if input.Tokens == nil || len(input.Tokens) > fari.MaxTokens {
			return nil, "", errors.New("nex_fari tokens must be an array of up to 256 integers")
		}
		input.FariRequest.Tokens = make([]uint16, len(input.Tokens))
		for i, token := range input.Tokens {
			if token == nil {
				return nil, "", errors.New("nex_fari tokens cannot contain null")
			}
			input.FariRequest.Tokens[i] = *token
		}
	}
	reply, err := e.Swarms.Fari(ctx, swarmID, callerConvID, input.FariRequest)
	if err != nil {
		return nil, "", err
	}
	raw, err := json.Marshal(reply)
	return reply, string(raw), err
}
