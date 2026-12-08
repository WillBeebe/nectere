// Command nectere-mcp is a zero-dependency MCP 2025-03-26 JSON-RPC 2.0 stdio
// bridge that advertises Nectere's 22 Nexum Swarm tools and forwards tools/call
// requests concurrently over a pooled authenticated loopback HTTP client to the
// running dag-runner sidecar.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/mcp"
)

const maxConcurrentRequests = 256

func effectiveMaxConcurrentRequests() int {
	limit := maxConcurrentRequests
	if raw := strings.TrimSpace(os.Getenv("NECTERE_MAX_LOCAL_ACTIVE")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 128 {
			if n > 1000 {
				n = 1000
			}
			if scaled := n * 2; scaled > limit {
				limit = scaled
			}
		}
	}
	return limit
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type mcpBridge struct {
	httpClient *http.Client
	discover   func() (*mcp.RuntimeInfo, string, error)
	retryBase  time.Duration

	rtMu     sync.RWMutex
	cachedRT *mcp.RuntimeInfo
}

func newMCPBridge() *mcpBridge {
	var tr *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok && base != nil {
		tr = base.Clone()
	} else {
		tr = &http.Transport{}
	}
	maxPerHost := effectiveMaxConcurrentRequests()
	maxIdle := 512
	if maxPerHost*2 > maxIdle {
		maxIdle = maxPerHost * 2
	}
	tr.Proxy = nil // Strictly loopback 127.0.0.1 daemon calls must never traverse HTTP_PROXY.
	tr.MaxIdleConns = maxIdle
	tr.MaxIdleConnsPerHost = maxPerHost
	tr.IdleConnTimeout = 90 * time.Second
	return &mcpBridge{
		httpClient: &http.Client{
			Transport: tr,
			Timeout:   300 * time.Second,
		},
		discover:  mcp.DiscoverRuntime,
		retryBase: 400 * time.Millisecond,
	}
}

func (b *mcpBridge) getRuntime(forceRefresh bool) (*mcp.RuntimeInfo, error) {
	if !forceRefresh {
		b.rtMu.RLock()
		rt := b.cachedRT
		b.rtMu.RUnlock()
		if rt != nil {
			return rt, nil
		}
	}
	rt, _, err := b.discover()
	if err != nil {
		return nil, err
	}
	b.rtMu.Lock()
	b.cachedRT = rt
	b.rtMu.Unlock()
	return rt, nil
}

func (b *mcpBridge) invalidateRuntime(stale *mcp.RuntimeInfo) {
	b.rtMu.Lock()
	if b.cachedRT == stale {
		b.cachedRT = nil
	}
	b.rtMu.Unlock()
}

func main() {
	if len(os.Args) == 2 && (os.Args[1] == "--version" || os.Args[1] == "-version") {
		fmt.Printf("nectere-mcp %s\n", activeconv.BinaryVersion)
		return
	}
	serveStdio(os.Stdin, os.Stdout, newMCPBridge())
}

func serveStdio(r io.Reader, w io.Writer, bridge *mcpBridge) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	enc := json.NewEncoder(w)

	var writeMu sync.Mutex
	writeResp := func(resp rpcResponse) {
		writeMu.Lock()
		_ = enc.Encode(resp)
		writeMu.Unlock()
	}

	sem := make(chan struct{}, effectiveMaxConcurrentRequests())
	var wg sync.WaitGroup

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var req rpcRequest
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			writeResp(rpcResponse{
				JSONRPC: "2.0",
				Error:   &rpcError{Code: -32700, Message: "parse error: " + err.Error()},
			})
			continue
		}
		// Notifications have no id and expect no reply.
		if len(req.ID) == 0 || string(bytes.TrimSpace(req.ID)) == "null" {
			continue
		}

		// Local non-I/O protocol control methods execute inline to preserve handshake ordering.
		if req.Method != "tools/call" {
			writeResp(bridge.handleRequest(req))
			continue
		}

		// nex_wait acts as an ordering barrier: drain all previously pipelined
		// tool calls (e.g., nex_board_post, nex_work_report, nex_witness_review)
		// before parking the caller so state transitions cannot invert.
		if isWaitToolCall(req.Params) {
			wg.Wait()
			writeResp(bridge.handleRequest(req))
			continue
		}

		sem <- struct{}{}
		wg.Add(1)
		go func(r rpcRequest) {
			defer wg.Done()
			defer func() { <-sem }()
			writeResp(bridge.handleRequest(r))
		}(req)
	}
	wg.Wait()
}

func isWaitToolCall(rawParams json.RawMessage) bool {
	if len(rawParams) == 0 {
		return false
	}
	var p struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(rawParams, &p); err != nil {
		return false
	}
	return mcp.NormalizeToolName(p.Name) == "nex_wait"
}

func (b *mcpBridge) handleRequest(req rpcRequest) rpcResponse {
	switch req.Method {
	case "initialize":
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": "2025-03-26",
				"capabilities": map[string]any{
					"tools": map[string]any{"listChanged": false},
				},
				"serverInfo": map[string]any{
					"name":    "nectere",
					"version": "2.0.0",
				},
			},
		}

	case "ping":
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}}

	case "tools/list":
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{"tools": mcp.ToolDefinitions()},
		}

	case "tools/call":
		var params struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil {
			return rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: -32602, Message: "invalid tools/call params: " + err.Error()},
			}
		}
		callRes := b.forwardToolCall(params.Name, params.Arguments)
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  callRes,
		}

	default:
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: -32601, Message: "method not found: " + req.Method},
		}
	}
}

func (b *mcpBridge) forwardToolCall(toolName string, args map[string]any) mcp.CallResult {
	payload, err := json.Marshal(map[string]any{
		"name":      toolName,
		"arguments": args,
	})
	if err != nil {
		return mcp.CallResult{IsError: true, Content: []mcp.ContentBlock{{Type: "text", Text: "Error marshaling request: " + err.Error()}}}
	}

	retryBase := b.retryBase
	if retryBase <= 0 {
		retryBase = 400 * time.Millisecond
	}

	var lastErr error
	forceRefresh := false
	// Brief retry loop handles transient sidecar hot-restarts cleanly.
	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(attempt) * retryBase)
		}
		rt, err := b.getRuntime(forceRefresh)
		forceRefresh = false
		if err != nil {
			lastErr = err
			forceRefresh = true
			continue
		}
		url := fmt.Sprintf("http://127.0.0.1:%d/api/mcp/call", rt.Port)
		httpReq, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(payload))
		if err != nil {
			lastErr = err
			continue
		}
		httpReq.Header.Set("Content-Type", "application/json")
		httpReq.Header.Set("X-Sidecar-Token", rt.Token)

		resp, err := b.httpClient.Do(httpReq)
		if err != nil {
			lastErr = err
			b.invalidateRuntime(rt)
			forceRefresh = true
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
		resp.Body.Close()
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			lastErr = fmt.Errorf("sidecar HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
			b.invalidateRuntime(rt)
			forceRefresh = true
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			lastErr = fmt.Errorf("sidecar HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
			if resp.StatusCode >= 500 {
				b.invalidateRuntime(rt)
				forceRefresh = true
			}
			continue
		}
		var out mcp.CallResult
		if err := json.Unmarshal(body, &out); err != nil {
			return mcp.CallResult{IsError: true, Content: []mcp.ContentBlock{{Type: "text", Text: "Error decoding sidecar response: " + err.Error()}}}
		}
		return out
	}
	return mcp.CallResult{
		IsError: true,
		Content: []mcp.ContentBlock{{Type: "text", Text: fmt.Sprintf("Nectere sidecar unavailable (%v). Ensure the Nectere plugin is enabled in Antigravity.", lastErr)}},
	}
}
