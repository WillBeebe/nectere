package cursor

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

type fakeACPConn struct {
	mu      sync.Mutex
	handler func(method string, params map[string]any) (any, *acpWireError)
	inCh    chan []byte
	closed  bool
	methods []string
}

func newFakeACPConn(handler func(method string, params map[string]any) (any, *acpWireError)) *fakeACPConn {
	return &fakeACPConn{
		handler: handler,
		inCh:    make(chan []byte, 32),
	}
}

func (c *fakeACPConn) Send(_ context.Context, payload []byte) error {
	var msg struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
		Params map[string]any  `json:"params"`
	}
	if err := json.Unmarshal(payload, &msg); err != nil {
		return err
	}
	c.mu.Lock()
	c.methods = append(c.methods, msg.Method)
	h := c.handler
	c.mu.Unlock()
	if len(msg.ID) == 0 {
		return nil
	}
	res, rpcErr := h(msg.Method, msg.Params)
	resp := map[string]any{
		"jsonrpc": "2.0",
		"id":      msg.ID,
	}
	if rpcErr != nil {
		resp["error"] = rpcErr
	} else {
		resp["result"] = res
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		return err
	}
	c.inCh <- raw
	return nil
}

func (c *fakeACPConn) Receive(ctx context.Context) ([]byte, error) {
	select {
	case b, ok := <-c.inCh:
		if !ok {
			return nil, errors.New("eof")
		}
		return b, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *fakeACPConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.closed = true
		close(c.inCh)
	}
	return nil
}

func TestForkCascade_FallbackLineageReadOnlyAndTurnRollback(t *testing.T) {
	ctx := context.Background()
	tr := &mockTransport{}
	drv := New(tr, WithConfig(harness.Config{
		DataDir:      t.TempDir(),
		WorkspaceDir: t.TempDir(),
		MCPURL:       "http://127.0.0.1:44199/mcp",
	}))
	defer func() { _ = drv.Close() }()

	if !drv.DriverMeta().Capabilities.SupportsThreadFork {
		t.Fatal("expected SupportsThreadFork=true")
	}

	// Empty ForkFromID rejected cleanly.
	if _, err := drv.ForkCascade(ctx, lsclient.StartCascadeParams{}); err == nil {
		t.Fatal("expected error for missing ForkFromID")
	}

	// Start a read-write parent and run one turn so it has transcript history.
	parentID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		AgentName:      "nexum-worker",
		RequestedModel: "claude-4.6-sonnet",
	})
	if err != nil {
		t.Fatalf("StartCascade(parent) err = %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: parentID,
		Prompt:    "Analyze auth module",
	}); err != nil {
		t.Fatalf("parent SendUserCascadeMessage err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, parentID, true); err != nil {
		t.Fatalf("parent WaitForConversationFullyIdle err = %v", err)
	}

	// StartCascade with ForkFromID delegates to ForkCascade and inherits model/lineage.
	childID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		ForkFromID: parentID,
		AgentName:  "nexum-verifier",
		Tags:       []string{"role:verifier"},
	})
	if err != nil {
		t.Fatalf("StartCascade(fork) err = %v", err)
	}
	if childID == parentID {
		t.Fatalf("fork childID == parentID (%q)", childID)
	}

	// Grandchild forked from read-only child must remain read-only even if requesting a writer agent.
	grandchildID, err := drv.ForkCascade(ctx, lsclient.StartCascadeParams{
		ForkFromID: childID,
		AgentName:  "nexum-worker",
	})
	if err != nil {
		t.Fatalf("ForkCascade(grandchild) err = %v", err)
	}

	trajs, err := drv.GetAllCascadeTrajectories(ctx)
	if err != nil {
		t.Fatalf("GetAllCascadeTrajectories err = %v", err)
	}
	if trajs[childID].ParentConversationID != parentID || trajs[childID].RootConversationID != parentID {
		t.Fatalf("child lineage = %+v, want parent=%q root=%q", trajs[childID], parentID, parentID)
	}
	if trajs[grandchildID].ParentConversationID != childID || trajs[grandchildID].RootConversationID != parentID {
		t.Fatalf("grandchild lineage = %+v, want parent=%q root=%q", trajs[grandchildID], childID, parentID)
	}

	// Simulate StartTurn failure on child Turn 1 -> forkContextSent must stay false so retry still gets context!
	failOnce := true
	tr.mu.Lock()
	tr.turnHandler = func(req TurnRequest) (TurnStream, error) {
		if req.SessionID == childID && failOnce {
			failOnce = false
			return nil, errors.New("transient transport failure")
		}
		return newMockTurnStream(TurnEvent{Type: "result", Text: "child-ok"}), nil
	}
	tr.mu.Unlock()

	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: childID,
		Prompt:    "Verify findings",
	}); err == nil {
		t.Fatal("expected first child turn to fail")
	}

	// Retry Turn 1 succeeds and MUST include <forked_context> + ReadOnly=true + inherited model.
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: childID,
		Prompt:    "Verify findings",
	}); err != nil {
		t.Fatalf("child retry Turn 1 err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, childID, true); err != nil {
		t.Fatalf("child WaitForConversationFullyIdle err = %v", err)
	}

	// Turn 2 on child MUST NOT re-inject <forked_context>.
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: childID,
		Prompt:    "Follow up check",
	}); err != nil {
		t.Fatalf("child Turn 2 err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, childID, true); err != nil {
		t.Fatalf("child Turn 2 idle err = %v", err)
	}

	// Grandchild turn MUST enforce ReadOnly=true (inherited from read-only child).
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: grandchildID,
		Prompt:    "Attempt edit",
	}); err != nil {
		t.Fatalf("grandchild Turn 1 err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, grandchildID, true); err != nil {
		t.Fatalf("grandchild idle err = %v", err)
	}

	tr.mu.Lock()
	reqs := append([]TurnRequest(nil), tr.turnReqs...)
	tr.mu.Unlock()
	// reqs[0]=parent, reqs[1]=child failed, reqs[2]=child retry, reqs[3]=child turn 2, reqs[4]=grandchild
	if len(reqs) != 5 {
		t.Fatalf("expected 5 turn requests, got %d", len(reqs))
	}
	if !reqs[2].ReadOnly || reqs[2].Model != "claude-4.6-sonnet" || !strings.Contains(reqs[2].Prompt, "<forked_context") || !strings.Contains(reqs[2].Prompt, "Analyze auth module") {
		t.Fatalf("child retry Turn 1 req unexpected: %+v", reqs[2])
	}
	if strings.Contains(reqs[3].Prompt, "<forked_context") {
		t.Fatalf("child Turn 2 should not re-inject forked_context: %q", reqs[3].Prompt)
	}
	if !reqs[4].ReadOnly {
		t.Fatalf("grandchild lost read-only monotonicity: %+v", reqs[4])
	}
}

func TestForkCascade_ACPNativeAndMethodNotFoundFallback(t *testing.T) {
	ctx := context.Background()

	t.Run("native_session_fork", func(t *testing.T) {
		var sawForkParent string
		conn := newFakeACPConn(func(method string, params map[string]any) (any, *acpWireError) {
			switch method {
			case "initialize":
				return map[string]any{"protocolVersion": 1}, nil
			case "session/new":
				return map[string]any{"sessionId": "acp-parent-1"}, nil
			case "session/fork":
				sawForkParent, _ = params["sessionId"].(string)
				return map[string]any{"sessionId": "acp-child-native"}, nil
			case "session/set_model", "session/set_mode":
				return map[string]any{}, nil
			case "session/prompt":
				return map[string]any{"stopReason": "end_turn"}, nil
			default:
				return map[string]any{}, nil
			}
		})
		tr := NewACPTransport(conn, ACPConfig{WorkDir: t.TempDir()})
		drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}))
		defer func() { _ = drv.Close() }()
		if err := tr.Initialize(ctx); err != nil {
			t.Fatalf("Initialize err = %v", err)
		}
		parentID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{})
		if err != nil {
			t.Fatalf("StartCascade err = %v", err)
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: parentID, Prompt: "parent-msg"}); err != nil {
			t.Fatalf("parent send err = %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, parentID, true); err != nil {
			t.Fatalf("parent idle err = %v", err)
		}

		childID, err := drv.ForkCascade(ctx, lsclient.StartCascadeParams{ForkFromID: parentID})
		if err != nil {
			t.Fatalf("ACP native ForkCascade err = %v", err)
		}
		if childID != "acp-child-native" || sawForkParent != parentID {
			t.Fatalf("childID=%q sawForkParent=%q, want acp-child-native / %q", childID, sawForkParent, parentID)
		}
		// Native fork should NOT inject duplicate <forked_context> preamble.
		drv.mu.Lock()
		st := drv.sessions[childID]
		forkCtx := st.forkContext
		drv.mu.Unlock()
		if forkCtx != "" {
			t.Fatalf("native ACP fork should not set fallback forkContext, got %q", forkCtx)
		}
	})

	t.Run("acp_method_not_found_falls_back_to_session_new", func(t *testing.T) {
		newCalls := 0
		conn := newFakeACPConn(func(method string, _ map[string]any) (any, *acpWireError) {
			switch method {
			case "initialize":
				return map[string]any{"protocolVersion": 1}, nil
			case "session/new":
				newCalls++
				if newCalls == 1 {
					return map[string]any{"sessionId": "acp-parent-2"}, nil
				}
				return map[string]any{"sessionId": "acp-child-fallback"}, nil
			case "session/fork":
				return nil, &acpWireError{Code: -32601, Message: "method not found"}
			case "session/set_model", "session/set_mode":
				return map[string]any{}, nil
			case "session/prompt":
				return map[string]any{"stopReason": "end_turn"}, nil
			default:
				return map[string]any{}, nil
			}
		})
		tr := NewACPTransport(conn, ACPConfig{WorkDir: t.TempDir()})
		drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}))
		defer func() { _ = drv.Close() }()
		if err := tr.Initialize(ctx); err != nil {
			t.Fatalf("Initialize err = %v", err)
		}
		parentID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{})
		if err != nil {
			t.Fatalf("StartCascade err = %v", err)
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: parentID, Prompt: "prior-context"}); err != nil {
			t.Fatalf("parent send err = %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, parentID, true); err != nil {
			t.Fatalf("parent idle err = %v", err)
		}

		childID, err := drv.ForkCascade(ctx, lsclient.StartCascadeParams{ForkFromID: parentID})
		if err != nil {
			t.Fatalf("ACP fallback ForkCascade err = %v", err)
		}
		if childID != "acp-child-fallback" {
			t.Fatalf("childID = %q, want acp-child-fallback", childID)
		}
		drv.mu.Lock()
		forkCtx := drv.sessions[childID].forkContext
		drv.mu.Unlock()
		if !strings.Contains(forkCtx, "prior-context") {
			t.Fatalf("fallback ACP fork missing parent context preamble: %q", forkCtx)
		}
	})
}
