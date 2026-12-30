package extcheck

import (
	"bytes"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestLoopbackUsesSidecarAPIWithoutServerMutations(t *testing.T) {
	t.Setenv("NECTERE_OPERATION_JOURNAL", "0")
	err := withFixture(t.Context(), nil, func(f *fixture) error {
		if f.mcp.ContextResolver != nil {
			t.Fatal("expected nil ContextResolver before loopback")
		}
		closeServer, err := f.loopback()
		if err != nil {
			return err
		}
		if f.mcp.ContextResolver != nil {
			t.Fatal("f.loopback() must not mutate f.mcp.ContextResolver")
		}
		base := f.manager.SidecarURL()
		client := &http.Client{Timeout: 5 * time.Second}

		do := func(method, path string, hdrs map[string]string, body []byte) *http.Response {
			t.Helper()
			req, err := http.NewRequestWithContext(t.Context(), method, base+path, bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			for k, v := range hdrs {
				req.Header.Set(k, v)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			return resp
		}

		// Exact swarm ID allowed; other swarm ID rejected; wrong methods 405.
		opHdr := map[string]string{"X-Sidecar-Token": f.mcp.Token}
		resp := do(http.MethodGet, "/api/swarms/"+f.initial.SwarmID, opHdr, nil)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("GET exact swarm: status=%d headers=%v", resp.StatusCode, resp.Header)
		}
		resp = do(http.MethodGet, "/api/swarms/other-swarm", opHdr, nil)
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("GET other swarm: status=%d want 404", resp.StatusCode)
		}
		resp = do(http.MethodPost, "/api/swarms/"+f.initial.SwarmID, opHdr, nil)
		resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("POST swarm: status=%d want 405", resp.StatusCode)
		}

		// Bound exec token checks on HEAD and POST /api/mcp/call.
		member, err := f.manager.SpawnMember(t.Context(), swarm.SpawnMemberRequest{
			SwarmID:      f.initial.SwarmID,
			CallerConvID: coordinator,
			Name:         "probe-w",
			Role:         swarm.RoleWorker,
			Transport:    swarm.TransportExec,
			Brief:        "Check loopback contracts",
			StartParked:  true,
		})
		if err != nil {
			return err
		}
		env, ok := f.manager.ExecAuthEnvelope(f.initial.SwarmID, member.Name)
		if !ok {
			t.Fatal("missing exec envelope")
		}
		execHdr := map[string]string{execauth.HeaderExecToken: env.ExecToken, "Authorization": "Bearer " + env.ExecToken}
		resp = do(http.MethodHead, "/api/swarms/"+f.initial.SwarmID, execHdr, nil)
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("HEAD exec swarm: status=%d want 403", resp.StatusCode)
		}
		resp = do(http.MethodHead, "/api/swarms/"+f.initial.SwarmID, opHdr, nil)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("HEAD operator swarm: status=%d want 200", resp.StatusCode)
		}
		for _, tc := range []struct {
			body string
			want int
		}{
			{`{"name":"nex_swarm_status","arguments":null}`, http.StatusOK},
			{`{"name":"nex_swarm_status","arguments":[]}`, http.StatusBadRequest},
			{`{"name":"nex_swarm_status","arguments":{"` + activeconv.CallerExecTokenField + `":null}}`, http.StatusForbidden},
			{`{"name":"nex_swarm_status","arguments":{"_Caller_Exec_Token":"bad"}}`, http.StatusForbidden},
		} {
			resp = do(http.MethodPost, "/api/mcp/call", execHdr, []byte(tc.body))
			resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("POST %s: status=%d want %d", tc.body, resp.StatusCode, tc.want)
			}
		}

		closeServer()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/api/swarms/"+f.initial.SwarmID, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.Do(req); err == nil || !strings.Contains(err.Error(), "refused") && !strings.Contains(err.Error(), "EOF") {
			t.Fatalf("expected closed loopback connection error, got %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
