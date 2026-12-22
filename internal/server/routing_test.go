package server

import (
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type routingHTTPView struct {
	Routing *struct {
		Mode      string `json:"mode"`
		Version   string `json:"version"`
		Decisions []struct {
			Task      string `json:"task"`
			ID        string `json:"id"`
			Suggested string `json:"suggested_id"`
			Reason    string `json:"reason_code"`
			Blocker   string `json:"blocker"`
			Declined  bool   `json:"declined"`
		} `json:"decisions"`
		Observations []json.RawMessage `json:"observations"`
	} `json:"routing"`
}

func routingHTTPFixture(t *testing.T, mode, required string) (*serverTestHarness, *swarm.SwarmSnapshot, *execauth.Issuer) {
	t.Helper()
	t.Setenv("NECTERE_SPECIALIST_ROUTING", mode)
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	key := "routing-tests-local-http-signing-key"
	iss, err := execauth.NewIssuer(key)
	if err != nil {
		t.Fatal(err)
	}
	h := newServerTestHarness(t, true, func(c *Config) { c.PluginRoot = root; c.HMACKey = key; c.LS = &tkStubLS{idle: true} })
	h.Swarms.SetExecAuthIssuer(iss)
	auto := false
	s := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Routing", GoalPurpose: "Review a decision", CoordinatorConvID: "conv-routing", AutoDispatch: &auto})
	mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: s.SwarmID, CallerConvID: s.CoordinatorConvID, Name: "reader", Role: swarm.RoleWorker, Brief: "Independent work", StartParked: true})
	tryV(h.Swarms.CreateTask(swarm.CreateTaskRequest{SwarmID: s.SwarmID, CallerConvID: s.CoordinatorConvID, Name: "draft_vote", Purpose: "Prepare a formal vote blueprint for example-private-description", ReadOnly: true, RequiredAgent: required}))(t, "create task")
	cur, ok := h.Swarms.GetSwarm(s.SwarmID)
	if !ok {
		t.Fatal("missing swarm")
	}
	return h, cur, iss
}

func routingHTTP(t *testing.T, h *serverTestHarness, method, path string, body any, code int) routingHTTPView {
	t.Helper()
	rec := h.doRec(method, path, body)
	var out routingHTTPView
	if rec.Code != code || json.Unmarshal(rec.Body.Bytes(), &out) != nil {
		t.Fatalf("%s %s returned %d, want %d: %.320s", method, path, rec.Code, code, rec.Body.String())
	}
	return out
}

func TestRoutingHTTPInventoryAndOperatorScope(t *testing.T) {
	h, s, iss := routingHTTPFixture(t, "suggest", "")
	route := "/api/swarms/" + s.SwarmID
	const inventory = "/api/agents/inventory"
	rec := h.doRec(http.MethodGet, inventory, nil)
	var catalog struct {
		Version  string               `json:"version"`
		Profiles []swarm.AgentProfile `json:"profiles"`
	}
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &catalog) != nil || catalog.Version != swarm.AgentInventoryVersion() || len(catalog.Profiles) != len(h.Swarms.AgentRegistry().Inventory()) {
		t.Fatalf("bad inventory %d: %.200s", rec.Code, rec.Body.String())
	}
	defaults := map[string]bool{}
	for _, p := range catalog.Profiles {
		if p.Default {
			defaults[p.ID] = true
		}
	}
	if len(defaults) != 2 || !defaults["nexum-worker"] || !defaults["nexum-verifier"] {
		t.Fatalf("unexpected defaults %v", defaults)
	}
	for _, forbidden := range []string{h.PluginRoot, `"command_spec"`, `"prompt"`, `"permissions"`} {
		if strings.Contains(rec.Body.String(), forbidden) {
			t.Fatalf("inventory includes %q", forbidden)
		}
	}

	token := mintExecTokenForTestMember(t, iss, s, "reader")
	headers := map[string]string{execauth.HeaderExecToken: token}
	for _, r := range []struct{ method, path string }{{"GET", inventory}, {"GET", route + "/routing"}, {"POST", route + "/routing/decline"}} {
		if code, _ := doReqWithHeaders(t, h.Handler, r.method, r.path, nil, nil); code != http.StatusUnauthorized {
			t.Fatalf("anonymous %s %s: %d", r.method, r.path, code)
		}
		if code, _ := doReqWithHeaders(t, h.Handler, r.method, r.path, nil, headers); code != http.StatusForbidden {
			t.Fatalf("exec %s %s: %d", r.method, r.path, code)
		}
	}
	if code, raw := doReqWithHeaders(t, h.Handler, "GET", route, nil, headers); code != http.StatusOK || strings.Contains(string(raw), `"routing":`) {
		t.Fatalf("member view leaked operator routing, code=%d", code)
	}
	reader := routingHTTP(t, h, "GET", "/api/conversations/"+s.Members["reader"].ConversationID+"/swarm", nil, 200)
	if reader.Routing != nil {
		t.Fatal("worker conversation received an operator suggestion")
	}
	coord := routingHTTP(t, h, "GET", "/api/conversations/"+s.CoordinatorConvID+"/swarm", nil, 200)
	if coord.Routing == nil || len(coord.Routing.Decisions) != 1 {
		t.Fatal("coordinator missing suggestion")
	}
	routingHTTP(t, h, "GET", "/api/swarms/not-a-swarm/routing", nil, http.StatusNotFound)
}

func TestRoutingHTTPPolicyAndDecline(t *testing.T) {
	for _, tc := range []struct{ mode, required, expectedMode, suggestion, reason string }{
		{"", "", "suggest", "accord-stage-architect", "formal_vote"},
		{"observe", "", "observe", "accord-stage-architect", "formal_vote"},
		{"suggest", "", "suggest", "accord-stage-architect", "formal_vote"},
		{"suggest", "external-ci-incident-responder", "suggest", "external-ci-incident-responder", "required"},
		{"suggest", "not-installed", "suggest", "", "missing"},
		{"off", "", "off", "", ""},
	} {
		t.Run("mode_"+tc.mode+"_"+tc.required, func(t *testing.T) {
			h, s, _ := routingHTTPFixture(t, tc.mode, tc.required)
			base := "/api/swarms/" + s.SwarmID
			path := base + "/routing"
			var summary = routingHTTP(t, h, "GET", base, nil, 200).Routing
			if (summary != nil) != (tc.expectedMode == "suggest") {
				t.Fatalf("%s exposed unexpected status routing: %+v", tc.mode, summary)
			}
			detail := routingHTTP(t, h, "GET", path, nil, 200).Routing
			if tc.expectedMode == "off" {
				if detail != nil {
					t.Fatal("off mode exposed observations")
				}
				return
			}
			if detail == nil || detail.Mode != tc.expectedMode || detail.Version != swarm.AgentInventoryVersion() || len(detail.Decisions) != 1 || len(detail.Observations) == 0 {
				t.Fatalf("missing decision %+v", detail)
			}
			for _, r := range detail.Observations {
				if strings.Contains(string(r), "draft_vote") || strings.Contains(string(r), "example-private-description") || strings.Contains(string(r), s.SwarmID) {
					t.Fatal("observation leaked raw run, task or purpose")
				}
			}
			d := detail.Decisions[0]
			if d.ID == "" || d.Task != "draft_vote" || d.Suggested != tc.suggestion || d.Reason != tc.reason || (d.Blocker != "") != (tc.reason == "missing") {
				t.Fatalf("unexpected decision: %+v", d)
			}
			decline := path + "/decline"
			routingHTTP(t, h, "POST", decline, `{`, 400)
			routingHTTP(t, h, "POST", decline, map[string]string{"id": "stale"}, 409)
			body := map[string]string{"id": d.ID}
			if tc.expectedMode == "suggest" && tc.required == "" {
				result := routingHTTP(t, h, "POST", decline, body, 200).Routing
				if result == nil || len(result.Decisions) != 1 || !result.Decisions[0].Declined {
					t.Fatal("decline was not retained in routing detail")
				}
				after := routingHTTP(t, h, "GET", base, nil, 200).Routing
				if after != nil && len(after.Decisions) != 0 {
					t.Fatal("declined opportunity still surfaced in summary")
				}
			} else {
				routingHTTP(t, h, "POST", decline, body, 409)
			}
			cur, ok := h.Swarms.GetSwarm(s.SwarmID)
			if !ok || len(cur.Members) != len(s.Members) || cur.BoardSeq != s.BoardSeq || cur.Tasks[d.Task].Assignee != "" || cur.Tasks[d.Task].RequiredAgent != tc.required {
				t.Fatal("reading or declining changed scheduling state")
			}
		})
	}
}
