package server

import (
	"crypto/rand"
	"crypto/subtle"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

type dashboardLaunch struct {
	swarmID string
	subtab  string
	expires time.Time
}

func dashboardAddress(r *http.Request) string {
	addr, ok := r.Context().Value(http.LocalAddrContextKey).(*net.TCPAddr)
	if !ok || !addr.IP.IsLoopback() {
		return ""
	}
	return addr.String()
}

// The local UI gets a single-use launch URL. The daemon bearer travels only
// in the browser redirect, never in the MCP result or host's open-link request.
func (s *Server) dashboardLink(r *http.Request, args map[string]any) mcp.CallResult {
	fail := func(message string) mcp.CallResult {
		return mcp.CallResult{IsError: true, Content: []mcp.ContentBlock{{Type: "text", Text: message}}}
	}
	token := r.Header.Get("X-Sidecar-Token")
	if token == "" {
		token, _ = strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	}
	_, exec := execContextFromRequest(r)
	_, member := mcpMemberFromRequest(r)
	addr := dashboardAddress(r)
	if addr == "" || exec || member || args[activeconv.CallerExecTokenField] != nil || r.Header.Get("X-Nectere-Member") != "" || token == "" || subtle.ConstantTimeCompare([]byte(token), []byte(s.cfg.Token)) != 1 {
		return fail("Opening the dashboard requires the local desktop connection.")
	}
	sid, _ := args["swarm_id"].(string)
	tab, _ := args["subtab"].(string)
	if len(sid) > 256 || (tab != "" && tab != "proofs") {
		return fail("Invalid board destination.")
	}
	s.dashboardMu.Lock()
	defer s.dashboardMu.Unlock()
	now := time.Now()
	for key, launch := range s.dashboardLinks {
		if !now.Before(launch.expires) {
			delete(s.dashboardLinks, key)
		}
	}
	if len(s.dashboardLinks) >= 64 {
		return fail("Too many pending dashboard links. Try again in a minute.")
	}
	if s.dashboardLinks == nil {
		s.dashboardLinks = make(map[string]dashboardLaunch)
	}
	key := rand.Text()
	s.dashboardLinks[key] = dashboardLaunch{sid, tab, now.Add(time.Minute)}
	return mcp.CallResult{Content: []mcp.ContentBlock{}, Meta: map[string]any{"dashboard_url": "http://" + addr + "/dashboard/open/" + key}}
}

func (s *Server) openDashboard(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != http.MethodGet || r.Host != dashboardAddress(r) {
		http.NotFound(w, r)
		return
	}
	key := r.PathValue("ticket")
	s.dashboardMu.Lock()
	launch, ok := s.dashboardLinks[key]
	delete(s.dashboardLinks, key)
	s.dashboardMu.Unlock()
	if !ok || !time.Now().Before(launch.expires) {
		http.Error(w, "This link has expired. Click Open on the Nectere card again.", http.StatusGone)
		return
	}
	query := url.Values{"token": {s.cfg.Token}}
	if launch.swarmID != "" {
		query.Set("swarm", launch.swarmID)
	}
	if launch.subtab != "" {
		query.Set("subtab", launch.subtab)
	}
	http.Redirect(w, r, "/?"+query.Encode(), http.StatusSeeOther)
}
