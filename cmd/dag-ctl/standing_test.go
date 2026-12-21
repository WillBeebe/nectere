package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/fides"
	"github.com/WillBeebe/nectere/v2/internal/fidestest"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestStandingLocalWorkerSigning(t *testing.T) {
	principal, worker := fidestest.New(t).WorkerKey(), fidestest.New(t).WorkerKey()
	pub, err := worker.Public()
	if err != nil {
		t.Fatal(err)
	}
	proposal, err := fides.ProposeBinding(principal, pub, nex.Hash("goal"))
	if err != nil {
		t.Fatal(err)
	}
	const token = "test-sidecar"
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/api/swarms/sw1/fides/bind" || r.Header.Get("X-Sidecar-Token") != token {
			t.Error("unexpected signing request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var req struct {
			Member      string                `json:"member"`
			PrincipalID string                `json:"principal_id"`
			Proposal    fides.IdentityBinding `json:"proposal"`
		}
		d := json.NewDecoder(r.Body)
		d.DisallowUnknownFields()
		if d.Decode(&req) != nil || req.Member != "builder" || req.PrincipalID != proposal.Principal.ID() || nex.Hash(req.Proposal) != nex.Hash(proposal) {
			t.Error("malformed binding request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		b, err := fides.AcceptBinding(req.Proposal, worker)
		if err != nil || json.NewEncoder(w).Encode(b) != nil {
			t.Error("cannot countersign proposal", err)
		}
	}))
	defer ts.Close()
	rt := runtimeForTestServer(t, ts, token)
	rt.Host = "test"
	data, err := json.Marshal(rt)
	if err != nil {
		t.Fatal(err)
	}
	runtimeFile := filepath.Join(t.TempDir(), "runtime.json")
	if err := os.WriteFile(runtimeFile, data, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NECTERE_RUNTIME_FILE", runtimeFile)
	got, err := acceptSwarmBinding("sw1", "builder", proposal.Principal.ID(), proposal)
	if err != nil || fides.VerifyBinding(got) != nil {
		t.Fatal("expected valid countersignature", err)
	}
	for _, swarm := range []string{"", ".", "..", "sw1/sibling", "sw1?query"} {
		if _, err := acceptSwarmBinding(swarm, "builder", proposal.Principal.ID(), proposal); err == nil {
			t.Fatal("accepted invalid swarm identifier")
		}
	}
}
