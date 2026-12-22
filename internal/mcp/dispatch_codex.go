package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func (e *Executor) dispatchCodex(ctx context.Context, swarmID, callerConvID string, args map[string]any) (any, string, error) {
	// Validate before JSON encoding can replace malformed bytes. Never coerce a
	// value into text or echo record contents in an error or tool summary.
	if value, present := args["value"]; present || strArg(args, "action") == "put" {
		s, ok := value.(string)
		if !ok || !utf8.ValidString(s) || len(s) == 0 || len(s) > swarm.MaxCodexValueBytes {
			return nil, "", errors.New("nex_codex requires a value of 1–8192 UTF-8 bytes")
		}
	}
	var req swarm.CodexRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", errors.New("invalid nex_codex arguments: check field types")
	}
	for _, writer := range req.Writers {
		if writer == "" {
			return nil, "", errors.New("nex_codex writers must be non-empty member names")
		}
	}
	reply, err := e.Swarms.Codex(ctx, swarmID, callerConvID, req)
	if err != nil {
		return nil, "", err
	}
	if req.Action != "get" {
		reply.Value = ""
	}
	raw, err := json.Marshal(reply)
	return reply, string(raw), err
}
