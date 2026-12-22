package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

const fixtureToolReply = `{"content":[{"type":"text","text":"ok"}]}`

func truncatedToolReply(w http.ResponseWriter) {
	// A valid JSON prefix can still be an incomplete HTTP response.
	w.Header().Set("Content-Length", strconv.Itoa(len(fixtureToolReply)+5))
	_, _ = io.WriteString(w, fixtureToolReply)
}

func TestMCPReplayAmbiguousCalls(t *testing.T) {
	for _, tc := range []struct {
		name, tool string
		args       map[string]any
		reply      func(http.ResponseWriter)
	}{
		{"patch status", "nex_swarm_status", map[string]any{"set_ui_prefs": map[string]any{"theme": "light"}}, func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusInternalServerError)
		}},
		{"aliased prefs", "mcp_nectere_nectere_nex_proof_export", map[string]any{" SetUiPrefs ": `{"theme":"light"}`}, func(w http.ResponseWriter) {
			_, _ = io.WriteString(w, `{"content":[`)
		}},
		{"board cursor", "nex_board_read", map[string]any{"since_seq": 10, "unread_only": false}, truncatedToolReply},
		{"empty board filter", "nex_board_read", map[string]any{"channel": " # ", "kinds": []string{" "}}, truncatedToolReply},
		{"workspace cursor", "nex_workspace", map[string]any{"action": "read"}, func(w http.ResponseWriter) {
			_, _ = io.WriteString(w, `{}`)
		}},
		{"invalid content", "nex_wait", nil, func(w http.ResponseWriter) {
			_, _ = io.WriteString(w, `{"content":[{"type":"text"}]}`)
		}},
		{"unknown tool", "nex_future_tool", nil, func(w http.ResponseWriter) { _, _ = io.WriteString(w, `null`) }},
		{"oversize reply", "nex_task_claim", nil, func(w http.ResponseWriter) {
			_, _ = io.WriteString(w, fixtureToolReply)
			padding := strings.Repeat(" ", 64<<10)
			for range maxToolReplyBytes / len(padding) {
				if _, err := io.WriteString(w, padding); err != nil {
					break
				}
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var dispatches, discoveries atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				dispatches.Add(1)
				tc.reply(w)
			}))
			defer srv.Close()
			port := serverPort(t, srv)
			b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
				discoveries.Add(1)
				return &mcp.RuntimeInfo{Port: port, Token: "fixture"}, "", nil
			}, nil)

			responses, _ := serveStdioRequests(t, b, mcpToolCall(1, tc.tool, tc.args))
			result := rpcResultMap(t, responses["1"])
			structured, _ := result["structuredContent"].(map[string]any)
			mcpReq(t, result["isError"] == true && structured["code"] == "outcome_unknown", "result=%+v", result)
			message := fmt.Sprint(result["content"])
			mcpReq(t, strings.Contains(message, "Outcome unknown") && strings.Contains(message, "before retrying"), "content=%s", message)
			mcpReq(t, dispatches.Load() == 1 && discoveries.Load() == 1, "dispatches=%d discoveries=%d", dispatches.Load(), discoveries.Load())
		})
	}
}

func TestMCPReplayLostReplyOnPooledConnection(t *testing.T) {
	var calls atomic.Int32
	var firstAddr atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if calls.Add(1) == 1 {
			firstAddr.Store(r.RemoteAddr)
			_, _ = io.WriteString(w, fixtureToolReply)
			return
		}
		if r.RemoteAddr != firstAddr.Load() {
			t.Error("mutation did not use the pooled connection")
		}
		panic(http.ErrAbortHandler)
	}))
	defer srv.Close()
	port := serverPort(t, srv)
	b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
		return &mcp.RuntimeInfo{Port: port, Token: "fixture"}, "", nil
	}, nil)
	mcpReq(t, !b.forwardToolCall("nex_swarm_status", nil).IsError, "could not prime pooled connection")

	result := b.forwardToolCall("nex_board_post", map[string]any{"text": "fixture"})
	mcpReq(t, result.IsError && len(result.Content) == 1 && strings.Contains(result.Content[0].Text, "Outcome unknown"), "result=%+v", result)
	mcpReq(t, calls.Load() == 2, "total calls=%d, want one read and one post", calls.Load())
}

func TestMCPReplayReadRecovery(t *testing.T) {
	for _, tc := range []struct {
		tool  string
		args  map[string]any
		reply func(http.ResponseWriter)
	}{
		{"mcp_nectere_nex_swarm_status", nil, func(w http.ResponseWriter) { w.WriteHeader(http.StatusServiceUnavailable) }},
		{"nex_board_read", map[string]any{"channel": "contracts"}, truncatedToolReply},
		{"nex_board_read", map[string]any{"Channel": "contracts"}, truncatedToolReply},
		{"nex_board_read", map[string]any{"kinds.0": "chat"}, truncatedToolReply},
		{"nex_workspace", map[string]any{"Action": "status"}, truncatedToolReply},
		{"nex_workspace", map[string]any{"action": "read", "from": "coordinator"}, func(w http.ResponseWriter) {
			_, _ = io.WriteString(w, `{"content":[null]}`)
		}},
		{"nex_artifact_read", nil, func(http.ResponseWriter) { panic(http.ErrAbortHandler) }},
	} {
		t.Run(tc.tool, func(t *testing.T) {
			var failed, recovered atomic.Int32
			stale := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				failed.Add(1)
				tc.reply(w)
			}))
			defer stale.Close()
			fresh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				recovered.Add(1)
				_, _ = io.WriteString(w, fixtureToolReply)
			}))
			defer fresh.Close()
			stalePort, freshPort := serverPort(t, stale), serverPort(t, fresh)
			var discoveries int
			b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
				discoveries++
				if discoveries == 1 {
					return &mcp.RuntimeInfo{Port: stalePort, Token: "stale"}, "", nil
				}
				return &mcp.RuntimeInfo{Port: freshPort, Token: "fresh"}, "", nil
			}, nil)

			result := b.forwardToolCall(tc.tool, tc.args)
			mcpReq(t, !result.IsError && len(result.Content) == 1 && result.Content[0].Text == "ok", "result=%+v", result)
			mcpReq(t, failed.Load() == 1 && recovered.Load() == 1 && discoveries == 2, "failed=%d recovered=%d discoveries=%d", failed.Load(), recovered.Load(), discoveries)
		})
	}
}

func TestMCPReplayBeforeDispatch(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			var rejected, dispatches atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("X-Sidecar-Token") != "fresh" {
					rejected.Add(1)
					w.WriteHeader(status)
					return
				}
				dispatches.Add(1)
				_, _ = io.WriteString(w, fixtureToolReply)
			}))
			defer srv.Close()
			port := serverPort(t, srv)
			dead := httptest.NewServer(http.NotFoundHandler())
			deadPort := serverPort(t, dead)
			dead.Close()
			var discoveries int
			b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
				discoveries++
				switch discoveries {
				case 1:
					return nil, "", errors.New("runtime discovery not ready")
				case 2:
					return &mcp.RuntimeInfo{Port: deadPort, Token: "stale"}, "", nil
				case 3:
					return &mcp.RuntimeInfo{Port: port, Token: "stale"}, "", nil
				default:
					return &mcp.RuntimeInfo{Port: port, Token: "fresh"}, "", nil
				}
			}, nil)

			result := b.forwardToolCall("nex_task_claim", nil)
			mcpReq(t, !result.IsError && len(result.Content) == 1 && result.Content[0].Text == "ok", "result=%+v", result)
			mcpReq(t, rejected.Load() == 1 && dispatches.Load() == 1 && discoveries == 4, "rejected=%d dispatches=%d discoveries=%d", rejected.Load(), dispatches.Load(), discoveries)
		})
	}
}

func TestMCPReplayBlocksRedirects(t *testing.T) {
	var redirects atomic.Int32
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirects.Add(1)
		_, _ = io.WriteString(w, fixtureToolReply)
	}))
	defer destination.Close()

	for _, status := range []int{301, 302, 303, 307, 308} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			var dispatches atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				dispatches.Add(1)
				http.Redirect(w, r, destination.URL, status)
			}))
			defer srv.Close()
			port := serverPort(t, srv)
			b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
				return &mcp.RuntimeInfo{Port: port, Token: "fixture"}, "", nil
			}, nil)
			result := b.forwardToolCall("nex_board_post", map[string]any{"text": "fixture"})
			mcpReq(t, result.IsError && len(result.Content) == 1 && strings.Contains(result.Content[0].Text, "Outcome unknown"), "result=%+v", result)
			mcpReq(t, dispatches.Load() == 1 && redirects.Load() == 0, "dispatches=%d redirects=%d", dispatches.Load(), redirects.Load())
		})
	}
}

func TestMCPReplayReturnsCompleteToolResults(t *testing.T) {
	for _, reply := range []string{`{"content":[],"_meta":{"dashboard_url":"fixture"}}`, `{"content":[{"type":"text","text":"rejected by tool"}],"isError":true}`} {
		var dispatches atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			dispatches.Add(1)
			_, _ = io.WriteString(w, reply)
		}))
		defer srv.Close()
		port := serverPort(t, srv)
		b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
			return &mcp.RuntimeInfo{Port: port, Token: "fixture"}, "", nil
		}, nil)
		result := b.forwardToolCall("nex_dashboard_link", nil)
		mcpReq(t, result.Content != nil && result.StructuredContent == nil && dispatches.Load() == 1, "result=%+v dispatches=%d", result, dispatches.Load())
		if strings.Contains(reply, "isError") {
			mcpReq(t, result.IsError && len(result.Content) == 1 && result.Content[0].Text == "rejected by tool", "result=%+v", result)
		} else {
			mcpReq(t, !result.IsError && len(result.Content) == 0 && result.Meta["dashboard_url"] == "fixture", "result=%+v", result)
		}
	}
}

func TestMCPReplayBadRequest(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":"arguments must be an object"}`)
	}))
	defer srv.Close()
	port := serverPort(t, srv)
	b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
		return &mcp.RuntimeInfo{Port: port, Token: "fixture"}, "", nil
	}, nil)
	res := b.forwardToolPayload([]byte(`{"name":"nex_board_post","arguments":[]}`))
	if !res.IsError || calls.Load() != 1 || len(res.Content) != 1 ||
		!strings.Contains(res.Content[0].Text, "arguments must be an object") || res.StructuredContent != nil {
		t.Fatalf("expected one definite rejection, got %d attempts and %+v", calls.Load(), res)
	}
}
