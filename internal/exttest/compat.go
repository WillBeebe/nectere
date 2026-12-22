package exttest

import (
	"context"

	"github.com/WillBeebe/nectere-extensions/helpers"
	legacy "github.com/WillBeebe/nectere/exthelper"
	"github.com/WillBeebe/nectere/v2/exthelper"
)

// The signed helpers still import v1. Their NDJSON protocol is unchanged,
// but in-process tests need to bridge the two modules' distinct Go types.
func NewPacerEngine() exthelper.Engine       { return v1Engine{helpers.NewPacerEngine()} }
func NewGateWitnessEngine() exthelper.Engine { return v1Engine{helpers.NewGateWitnessEngine()} }

type v1Engine struct{ legacy.Engine }

func (e v1Engine) HandleTurn(ctx context.Context, client exthelper.SidecarClient, auth exthelper.ExecAuthEnvelope, req exthelper.TurnRequest) (exthelper.TurnResponse, error) {
	var sidecar legacy.SidecarClient
	if client != nil {
		sidecar = v1Sidecar{client}
	}
	result, err := e.Engine.HandleTurn(ctx, sidecar, legacy.ExecAuthEnvelope(auth), legacy.TurnRequest(req))
	return exthelper.TurnResponse(result), err
}

type v1Sidecar struct{ exthelper.SidecarClient }

func (c v1Sidecar) CallMCP(ctx context.Context, name string, args map[string]any) (*legacy.MCPCallResult, error) {
	result, err := c.SidecarClient.CallMCP(ctx, name, args)
	if result == nil {
		return nil, err
	}
	// An MCP error can carry a result with diagnostic content.
	out := &legacy.MCPCallResult{StructuredContent: result.StructuredContent, IsError: result.IsError}
	if result.Content != nil {
		out.Content = make([]legacy.MCPContentBlock, len(result.Content))
		for i, block := range result.Content {
			out.Content[i] = legacy.MCPContentBlock(block)
		}
	}
	return out, err
}
