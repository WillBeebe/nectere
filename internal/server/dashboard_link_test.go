package server

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func TestDashboardLink(t *testing.T) {
	const token = "test-secret"
	s := New(Config{Token: token})
	defer s.Close()
	addr := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 42001}
	ctx := context.WithValue(context.Background(), http.LocalAddrContextKey, addr)
	request := httptest.NewRequestWithContext(ctx, "POST", "http://"+addr.String()+"/mcp", nil)
	args := map[string]any{"swarm_id": "swarm & tab", "subtab": "proofs"}
	if res := s.dashboardLink(request, args); !res.IsError {
		t.Fatal("missing desktop authentication")
	}
	request.Header.Set("X-Sidecar-Token", token)
	if res := s.dashboardLink(request, map[string]any{activeconv.CallerExecTokenField: "scoped"}); !res.IsError {
		t.Fatal("scoped request obtained a dashboard link")
	}
	request.Header.Set("X-Nectere-Member", "worker")
	if res := s.dashboardLink(request, args); !res.IsError {
		t.Fatal("member obtained a dashboard link")
	}
	request.Header.Del("X-Nectere-Member")
	mint := func() string {
		t.Helper()
		res := s.dashboardLink(request, args)
		dest, _ := res.Meta["dashboard_url"].(string)
		if res.IsError || len(res.Content) != 0 || !strings.HasPrefix(dest, "http://"+addr.String()+"/dashboard/open/") || strings.Contains(dest, token) {
			t.Fatal("invalid dashboard launch metadata")
		}
		return dest
	}
	get := func(dest, host string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, "GET", dest, nil)
		req.Host = host
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, req)
		return w
	}
	dest := mint()
	if w := get(dest, "example.com"); w.Code != http.StatusNotFound {
		t.Fatal("accepted foreign host")
	}
	w := get(dest, addr.String())
	target, err := url.Parse(w.Header().Get("Location"))
	if err != nil || w.Code != http.StatusSeeOther || target.IsAbs() || target.Path != "/" || target.Query().Get("token") != token || target.Query().Get("swarm") != args["swarm_id"] || target.Query().Get("subtab") != "proofs" || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("unexpected dashboard destination")
	}
	if w := get(dest, addr.String()); w.Code != http.StatusGone {
		t.Fatal("accepted replay")
	}
	dest = mint()
	for key, v := range s.dashboardLinks {
		v.expires = time.Now().Add(-time.Minute)
		s.dashboardLinks[key] = v
	}
	if w := get(dest, addr.String()); w.Code != http.StatusGone {
		t.Fatal("accepted expired link")
	}
}
