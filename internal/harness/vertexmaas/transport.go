package vertexmaas

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

// --- OpenAI-Compatible Vertex MaaS HTTP Transport ---

type chatToolFunction struct {
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	Parameters  map[string]any `json:"parameters,omitempty"`
}

type chatTool struct {
	Type     string           `json:"type"`
	Function chatToolFunction `json:"function"`
}

type chatToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type chatMessage struct {
	Role             string         `json:"role"`
	Content          any            `json:"content,omitempty"`
	ReasoningContent string         `json:"reasoning_content,omitempty"`
	Name             string         `json:"name,omitempty"`
	ToolCalls        []chatToolCall `json:"tool_calls,omitempty"`
	ToolCallID       string         `json:"tool_call_id,omitempty"`
}

type chatCompletionReq struct {
	Model      string        `json:"model"`
	Messages   []chatMessage `json:"messages"`
	Tools      []chatTool    `json:"tools,omitempty"`
	ToolChoice any           `json:"tool_choice,omitempty"`
}

type chatCompletionResp struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Choices []struct {
		Index        int         `json:"index"`
		FinishReason string      `json:"finish_reason"`
		Message      chatMessage `json:"message"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens        int64 `json:"prompt_tokens"`
		CompletionTokens    int64 `json:"completion_tokens"`
		PromptTokensDetails *struct {
			CachedTokens int64 `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
		CompletionTokensDetails *struct {
			ReasoningTokens int64 `json:"reasoning_tokens"`
		} `json:"completion_tokens_details"`
	} `json:"usage"`
	Error *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Code    any    `json:"code"`
	} `json:"error"`
}

func chatCompletionsURL(base string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(base), "/")
	if strings.HasSuffix(trimmed, "/chat/completions") {
		return trimmed
	}
	return trimmed + "/chat/completions"
}

func modelsEndpointURL(base string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(base), "/")
	if strings.HasSuffix(trimmed, "/chat/completions") {
		return strings.TrimSuffix(trimmed, "/chat/completions") + "/models"
	}
	if strings.HasSuffix(trimmed, "/models") {
		return trimmed
	}
	return trimmed + "/models"
}

func (d *Driver) callChatCompletions(ctx context.Context, model string, messages []chatMessage, tools []chatTool) (*chatCompletionResp, error) {
	reqBody := chatCompletionReq{
		Model:    model,
		Messages: messages,
	}
	if len(tools) > 0 {
		reqBody.Tools = tools
		reqBody.ToolChoice = "auto"
	}
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("vertexmaas: marshal chat completion request: %w", err)
	}

	targetURL := chatCompletionsURL(d.endpoint)
	body, status, err := d.doVertexRequest(ctx, http.MethodPost, targetURL, payload)
	if err != nil {
		return nil, err
	}
	if status == http.StatusTooManyRequests {
		d.notifyRateLimit("chat/completions")
		return nil, fmt.Errorf("vertexmaas: chat/completions HTTP 429: %s", strings.TrimSpace(string(body)))
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("vertexmaas: chat/completions HTTP %d: %s", status, strings.TrimSpace(string(body)))
	}
	var resp chatCompletionResp
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("vertexmaas: decode chat completion response: %w", err)
	}
	if resp.Error != nil && strings.TrimSpace(resp.Error.Message) != "" {
		return nil, fmt.Errorf("vertexmaas: api error (%s): %s", resp.Error.Type, resp.Error.Message)
	}
	return &resp, nil
}

func (d *Driver) doVertexGET(ctx context.Context, targetURL string) ([]byte, int, error) {
	return d.doVertexRequest(ctx, http.MethodGet, targetURL, nil)
}

func (d *Driver) doVertexRequest(ctx context.Context, method, targetURL string, payload []byte) ([]byte, int, error) {
	for attempt := 0; attempt < 2; attempt++ {
		tok, err := d.tokenSource.Token(ctx)
		if err != nil {
			return nil, 0, err
		}
		var bodyReader io.Reader
		if len(payload) > 0 {
			bodyReader = bytes.NewReader(payload)
		}
		req, err := http.NewRequestWithContext(ctx, method, targetURL, bodyReader)
		if err != nil {
			return nil, 0, err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		if len(payload) > 0 {
			req.Header.Set("Content-Type", "application/json")
		}
		if d.quotaProject != "" {
			req.Header.Set("X-Goog-User-Project", d.quotaProject)
		}

		resp, err := d.httpClient.Do(req)
		if err != nil {
			return nil, 0, fmt.Errorf("vertexmaas: HTTP %s %s: %w", method, sanitizeEndpointURL(targetURL), err)
		}
		respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, maxHTTPResponseBytes))
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, resp.StatusCode, readErr
		}

		if resp.StatusCode == http.StatusUnauthorized && attempt == 0 {
			if inv, ok := d.tokenSource.(InvalidatableTokenSource); ok {
				inv.Invalidate()
				continue
			}
		}
		return respBody, resp.StatusCode, nil
	}
	return nil, http.StatusUnauthorized, errors.New("vertexmaas: unauthorized after token refresh")
}

func extractMessageText(content any) string {
	switch v := content.(type) {
	case nil:
		return ""
	case string:
		return v
	case []any:
		var parts []string
		for _, el := range v {
			m, ok := el.(map[string]any)
			if !ok {
				continue
			}
			if t, ok := m["text"].(string); ok && t != "" {
				parts = append(parts, t)
			}
		}
		return strings.Join(parts, "\n")
	default:
		return ""
	}
}

// --- Streamable HTTP /mcp ExecAuth Client ---

type mcpHTTPSession struct {
	driver     *Driver
	url        string
	sessionID  string
	execToken  string
	authToken  string
	hmacKey    string
	swarmID    string
	memberName string
	nextID     atomic.Int64
}

func (d *Driver) resolveExecToken(convID string) string {
	if d.cfg.ExecTokenResolver != nil {
		if tok := strings.TrimSpace(d.cfg.ExecTokenResolver(convID)); tok != "" {
			return tok
		}
	}
	if d.cfg.Options != nil {
		if m, ok := d.cfg.Options["exec_tokens"].(map[string]string); ok {
			if tok := strings.TrimSpace(m[convID]); tok != "" {
				return tok
			}
		}
		if tok := optionStr(d.cfg.Options, "exec_token"); tok != "" {
			return tok
		}
	}
	return envVal(d.cfg, "NECTERE_EXEC_TOKEN")
}

func (d *Driver) openMCPSession(ctx context.Context, mcpURL, execToken, swarmID, memberName string) (*mcpHTTPSession, []chatTool, error) {
	sess := &mcpHTTPSession{
		driver:     d,
		url:        mcpURL,
		execToken:  strings.TrimSpace(execToken),
		authToken:  strings.TrimSpace(d.cfg.AuthToken),
		hmacKey:    optionStr(d.cfg.Options, "hmac_key"),
		swarmID:    swarmID,
		memberName: memberName,
	}

	initRes, err := sess.rpcCall(ctx, "initialize", map[string]any{
		"protocolVersion": mcpProtocolVersion,
		"capabilities":    map[string]any{},
		"clientInfo": map[string]any{
			"name":    "nectere-vertexmaas",
			"version": "1.0.0",
		},
	})
	if err != nil {
		return nil, nil, err
	}
	_ = initRes
	_ = sess.rpcNotify(ctx, "notifications/initialized")

	listRaw, err := sess.rpcCall(ctx, "tools/list", map[string]any{})
	if err != nil {
		sess.close()
		return nil, nil, err
	}
	var listRes struct {
		Tools []struct {
			Name        string         `json:"name"`
			Description string         `json:"description"`
			InputSchema map[string]any `json:"inputSchema"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(listRaw, &listRes); err != nil {
		sess.close()
		return nil, nil, fmt.Errorf("decode MCP tools/list: %w", err)
	}

	tools := make([]chatTool, 0, len(listRes.Tools))
	for _, t := range listRes.Tools {
		if strings.TrimSpace(t.Name) == "" {
			continue
		}
		schema := t.InputSchema
		if len(schema) == 0 {
			schema = map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			}
		}
		tools = append(tools, chatTool{
			Type: "function",
			Function: chatToolFunction{
				Name:        t.Name,
				Description: t.Description,
				Parameters:  schema,
			},
		})
	}
	return sess, tools, nil
}

func (s *mcpHTTPSession) applyAuthHeaders(req *http.Request) {
	if s.execToken != "" {
		req.Header.Set("Authorization", "Bearer "+s.execToken)
		req.Header.Set("X-Nectere-Exec-Token", s.execToken)
		return
	}
	if s.authToken != "" {
		req.Header.Set("X-Sidecar-Token", s.authToken)
		if s.swarmID != "" && s.memberName != "" {
			// SECURITY: sign with the daemon HMAC key only. The sidecar token
			// is a bearer credential held by every worker, so accepting it as
			// a member-header signing key would let any worker mint a valid
			// signature for any member of the swarm. The server rejects the
			// sidecar token as a member-header key, so omit the header when no
			// HMAC key is configured.
			signKey := strings.TrimSpace(s.hmacKey)
			if signKey != "" {
				req.Header.Set("X-Nectere-Swarm-ID", s.swarmID)
				req.Header.Set("X-Nectere-Member", s.memberName)
				req.Header.Set("X-Nectere-Member-Sig", activeconv.SignCaller(signKey, s.swarmID+":"+s.memberName, 0, "mcp_member_header"))
			}
		}
	}
}

func (s *mcpHTTPSession) rpcNotify(ctx context.Context, method string) error {
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if s.sessionID != "" {
		req.Header.Set(mcpSessionHeader, s.sessionID)
	}
	s.applyAuthHeaders(req)
	resp, err := s.driver.mcpClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}

func (s *mcpHTTPSession) rpcCall(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := s.nextID.Add(1)
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if s.sessionID != "" {
		req.Header.Set(mcpSessionHeader, s.sessionID)
	}
	s.applyAuthHeaders(req)

	resp, err := s.driver.mcpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if sid := strings.TrimSpace(resp.Header.Get(mcpSessionHeader)); sid != "" && s.sessionID == "" {
		s.sessionID = sid
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxHTTPResponseBytes))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("MCP %s HTTP %d: %s", method, resp.StatusCode, strings.TrimSpace(string(raw)))
	}

	jsonPayload := extractMCPRPCJSON(resp.Header.Get("Content-Type"), raw)
	var rpcResp struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(jsonPayload, &rpcResp); err != nil {
		return nil, fmt.Errorf("decode MCP %s response: %w", method, err)
	}
	if rpcResp.Error != nil {
		return nil, fmt.Errorf("MCP %s RPC error %d: %s", method, rpcResp.Error.Code, rpcResp.Error.Message)
	}
	return rpcResp.Result, nil
}

func (s *mcpHTTPSession) close() {
	if s == nil || s.sessionID == "" || s.driver == nil || s.driver.mcpClient == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, s.url, nil)
	if err != nil {
		return
	}
	req.Header.Set(mcpSessionHeader, s.sessionID)
	s.applyAuthHeaders(req)
	resp, err := s.driver.mcpClient.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
}

func extractMCPRPCJSON(contentType string, raw []byte) []byte {
	if !strings.Contains(strings.ToLower(contentType), "text/event-stream") {
		return bytes.TrimSpace(raw)
	}
	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 4096), maxHTTPResponseBytes)
	var dataLines []string
	for sc.Scan() {
		line := sc.Text()
		if after, ok := strings.CutPrefix(line, "data:"); ok {
			dataLines = append(dataLines, strings.TrimSpace(after))
		}
	}
	if len(dataLines) > 0 {
		return []byte(strings.Join(dataLines, "\n"))
	}
	return bytes.TrimSpace(raw)
}

func (d *Driver) invokeMCPTool(ctx context.Context, sess *mcpHTTPSession, tc chatToolCall) (string, bool) {
	args := map[string]any{}
	if trimmed := strings.TrimSpace(tc.Function.Arguments); trimmed != "" {
		if err := json.Unmarshal([]byte(trimmed), &args); err != nil {
			return fmt.Sprintf(`{"isError":true,"error":"invalid tool arguments JSON: %s"}`, err.Error()), true
		}
	}
	resRaw, err := sess.rpcCall(ctx, "tools/call", map[string]any{
		"name":      tc.Function.Name,
		"arguments": args,
	})
	if err != nil {
		errPayload, _ := json.Marshal(map[string]any{
			"isError": true,
			"error":   err.Error(),
		})
		return string(errPayload), true
	}
	var callRes struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		IsError bool `json:"isError"`
	}
	if json.Unmarshal(resRaw, &callRes) == nil && len(callRes.Content) > 0 {
		var texts []string
		for _, blk := range callRes.Content {
			if blk.Text != "" {
				texts = append(texts, blk.Text)
			}
		}
		if len(texts) > 0 {
			return strings.Join(texts, "\n"), callRes.IsError
		}
	}
	return strings.TrimSpace(string(resRaw)), callRes.IsError
}
