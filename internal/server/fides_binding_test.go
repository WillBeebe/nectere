package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/fides"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestFidesBindingRoute(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) { c.LS = &tkStubLS{idle: true} })
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Fides", GoalPurpose: "Verify local binding requests", CoordinatorConvID: "coord-fides",
	})
	_, err := h.Swarms.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "coord-fides", Name: "worker1", Role: swarm.RoleWorker, Model: "flash-next", Brief: "Worker", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, pubs, _ := loadAuthorityIdentitiesFromVault(t, h.DataDir, snap.SwarmID, []string{"worker1"})
	principal, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	b, err := fides.ProposeBinding(principal, pubs["worker1"], snap.NexumGoalID)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(fidesBindingRequest{Member: "worker1", PrincipalID: b.Principal.ID(), Proposal: b})
	if err != nil {
		t.Fatal(err)
	}
	body := string(raw)
	path := "/api/swarms/" + snap.SwarmID + "/fides/bind"
	for _, tc := range []struct {
		name, token, query, auth, exec, data string
		want                                 int
	}{
		{"missing", "", "", "", "", body, 401},
		{"wrong", "wrong", "", "", "", body, 401},
		{"query", "", "?token=" + h.Token, "", "", body, 401},
		{"bearer", "", "", "Bearer " + h.Token, "", body, 401},
		{"mixed", h.Token, "", "", "exec_bad", body, 401},
		{"remote", h.Token, "", "", "", body, 403},
		{"trailing", h.Token, "", "", "", body + "{}", 400},
		{"oversized", h.Token, "", "", "", body + strings.Repeat(" ", 16384), 400},
		{"unknown field", h.Token, "", "", "", `{"extra":true,` + body[1:], 400},
		{"duplicate member", h.Token, "", "", "", `{"member":"other",` + body[1:], 400},
		{"case variant principal", h.Token, "", "", "", `{"PRINCIPAL_ID":"other",` + body[1:], 400},
		{"nested duplicate goal", h.Token, "", "", "", strings.Replace(body, `"proposal":{`, `"proposal":{"GOAL_ID":"other",`, 1), 400},
		{"uppercase member key", h.Token, "", "", "", strings.Replace(body, `"member"`, `"MEMBER"`, 1), 400},
		{"invalid UTF-8", h.Token, "", "", "", strings.Replace(body, "worker1", "worker\xff", 1), 400},
		{"valid", h.Token, "", "", "", body, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, path+tc.query, strings.NewReader(tc.data))
			if tc.name != "remote" {
				r.RemoteAddr = "127.0.0.1:12345"
			}
			if tc.token != "" {
				r.Header.Set("X-Sidecar-Token", tc.token)
			}
			if tc.auth != "" {
				r.Header.Set("Authorization", tc.auth)
			}
			if tc.exec != "" {
				r.Header.Set("X-Nectere-Exec-Token", tc.exec)
			}
			w := httptest.NewRecorder()
			h.Handler.ServeHTTP(w, r)
			if w.Code != tc.want {
				t.Fatalf("status %d, want %d: %s", w.Code, tc.want, w.Body)
			}
			if tc.want == 200 {
				var got fides.IdentityBinding
				if json.Unmarshal(w.Body.Bytes(), &got) != nil || fides.VerifyBinding(got) != nil || got.Worker.ID() != b.Worker.ID() || got.Principal.ID() != b.Principal.ID() || got.GoalID != b.GoalID {
					t.Fatal("expected signed proposal")
				}
			}
		})
	}
}
