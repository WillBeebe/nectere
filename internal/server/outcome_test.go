package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestOutcomeDetailConversationAndMutation(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) { c.Token = "outcome"; c.LS = &tkStubLS{idle: true} })
	s := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Calendar", GoalPurpose: "Preserve dates", CoordinatorConvID: "coord"})
	worker := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: s.SwarmID, CallerConvID: "coord", Name: "w1", Role: swarm.RoleWorker, Brief: "worker"})
	witness := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: s.SwarmID, CallerConvID: "coord", Name: "v1", Role: swarm.RoleVerifier, Brief: "verifier", StartParked: true})
	tryV(h.Swarms.CreateTasksBatch(s.SwarmID, "coord", []swarm.CreateTaskRequest{{Name: "format", Purpose: "Keep dates stable", Witnesses: []string{"v1"}, Outputs: []string{"output", "execution_receipt", "patch"}}}))(t, "create")
	tryV(h.Swarms.ClaimTask(swarm.ClaimTaskRequest{SwarmID: s.SwarmID, CallerConvID: "coord", TaskName: "format", Assignee: "w1"}))(t, "claim")
	iss, err := execauth.NewIssuer("test-hmac-key-verify-run-32bytes!!!")
	if err != nil {
		t.Fatal(err)
	}
	h.Swarms.SetExecAuthIssuer(iss)
	broker, err := buildbroker.NewBroker(buildbroker.Config{
		RunnerID: "local", HomeDir: t.TempDir(),
		TreeHashProvider:   func(context.Context, string) (string, string, error) { return "commit", strings.Repeat("a", 64), nil },
		PkgClosureProvider: func(context.Context, string, []string) (string, error) { return strings.Repeat("b", 64), nil },
		Runner: func(context.Context, buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
			return buildbroker.ExecOutput{StdoutSHA256: strings.Repeat("c", 64)}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = broker.Close() })
	h.Srv.SetBuildBroker(broker)
	active, _ := h.Swarms.GetSwarm(s.SwarmID)
	code, raw := doReqWithHeaders(t, h.Handler, "POST", "/api/verify/run", map[string]any{"workspace_dir": t.TempDir(), "task_name": "format", "argv": []string{"go", "test", "./..."}}, map[string]string{execauth.HeaderExecToken: mintExecTokenForTestMember(t, iss, active, "w1")})
	if code != 200 {
		t.Fatalf("verify %d %s", code, raw)
	}
	var result buildbroker.RunResult
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatal(err)
	}
	receipt, err := json.Marshal(result.Receipt)
	if err != nil {
		t.Fatal(err)
	}
	patch := "--- a/dates.go\n+++ b/dates.go\n@@ -1 +1 @@\n-x\n+y"
	patch += strings.Repeat("a", (16<<10)-1-len(patch)) + "続き\n"
	tryV(h.Swarms.ReportWork(swarm.ReportWorkRequest{SwarmID: s.SwarmID, CallerConvID: worker.ConversationID, TaskName: "format", Content: "source", Summary: "Invoices now share a formatter.", Slot: "output", AdditionalSlots: map[string]string{"execution_receipt": string(receipt), "patch": patch}}))(t, "report")
	tryV(h.Swarms.WitnessReview(swarm.WitnessReviewRequest{SwarmID: s.SwarmID, CallerConvID: witness.ConversationID, TaskName: "format", Assessment: "ok"}))(t, "review")
	tryV(h.Swarms.ResolveTask(swarm.ResolveTaskRequest{SwarmID: s.SwarmID, CallerConvID: "coord", TaskName: "format", Outcome: "accept"}))(t, "resolve")
	detail := "/api/swarms/" + s.SwarmID
	check := func(method, path string, body any) swarm.Outcome {
		t.Helper()
		var response struct {
			Swarm   *swarm.SwarmSnapshot     `json:"swarm"`
			Outcome swarm.Outcome            `json:"outcome"`
			Stats   swarm.EffectiveTaskStats `json:"effective_stats"`
		}
		if code := h.recJSON(t, method, path, body, &response); code != http.StatusOK {
			t.Fatalf("%s: status %d", path, code)
		}
		o := response.Outcome
		if o.Acceptance != "accepted" || o.Verification != "reviewed" || !reflect.DeepEqual(o, h.Swarms.OutcomeForCaller(response.Swarm, response.Stats, "coord")) {
			t.Fatalf("inconsistent outcome for %s: %+v; task %+v", path, o, response.Swarm.Tasks["format"])
		}
		return o
	}
	a := check("GET", detail, nil)
	b := check("GET", "/api/conversations/coord/swarm", nil)
	if a.ViewToken != b.ViewToken {
		t.Fatalf("different projection at same revision: %+v / %+v", a, b)
	}
	if !strings.Contains(a.Text, "Signed handoff verified") {
		t.Fatalf("missing settlement proof %+v", a)
	}
	if !strings.Contains(a.Text, "exited 0 on input aaaaaaaaaaaa") || !strings.Contains(a.Text, "freshness unknown") {
		t.Fatalf("missing execution association %+v", a)
	}
	altered, _ := h.Swarms.GetSwarm(s.SwarmID)
	task := altered.Tasks["format"]
	memberView := h.Swarms.OutcomeForCaller(altered, swarm.ComputeEffectiveTaskStats(altered), worker.ConversationID)
	if slices.Contains(memberView.Actions, "inspect_changes") || !slices.Contains(a.Actions, "inspect_changes") {
		t.Fatalf("wrong patch privileges: operator=%v member=%v", a.Actions, memberView.Actions)
	}
	base := fmt.Sprintf("%s/outcome/patch?task=format&generation=%d&report_ref=%s&ref=", detail, task.Generation, task.ReportHash)
	url := base + task.Artifacts["patch"].Digest
	var first, second swarm.OutcomePatchPage
	if status := h.recJSON(t, "GET", url, nil, &first); status != 200 || first.NextOffset == nil || *first.NextOffset != (16<<10)-1 {
		t.Fatalf("first patch page %d next %v", status, first.NextOffset)
	}
	if status := h.recJSON(t, "GET", fmt.Sprintf("%s&offset=%d", url, *first.NextOffset), nil, &second); status != 200 || second.NextOffset != nil || first.Content+second.Content != patch {
		t.Fatalf("second patch page %d", status)
	}
	for path, want := range map[string]int{
		base + task.Artifacts["output"].Digest:                            409,
		strings.Replace(url, task.ReportHash, strings.Repeat("0", 64), 1): 409,
		url + "&offset=16384":                                             416,
		url + "&offset=18446744073709551615":                              416,
	} {
		if status := h.recJSON(t, "GET", path, nil, nil); status != want {
			t.Fatalf("invalid patch request got %d, want %d", status, want)
		}
	}
	if status, _ := doReqWithHeaders(t, h.Handler, "GET", url, nil, map[string]string{execauth.HeaderExecToken: mintExecTokenForTestMember(t, iss, active, "w1")}); status != 403 {
		t.Fatalf("member accessed operator patch, got %d", status)
	}
	altered.Tasks["format"].ReportSummary = "Not in the signed report"
	tampered := h.Swarms.OutcomeForCaller(altered, swarm.ComputeEffectiveTaskStats(altered), "coord")
	if tampered.Verification != "stale" || strings.Contains(tampered.Text, "exited 0") {
		t.Fatalf("tampered report reused evidence: %+v", tampered)
	}
	if code := h.recJSON(t, "POST", detail+"/verify", map[string]any{}, &swarm.SwarmProofReport{}); code != http.StatusOK {
		t.Fatalf("verify failed %d", code)
	}
	checked := check("GET", detail, nil)
	if !strings.Contains(checked.Text, "output artifact digest verified") || !strings.Contains(checked.Text, "patch artifact digest verified") || checked.ViewToken == a.ViewToken {
		t.Fatalf("verification did not refresh %+v", checked)
	}
	c := check("POST", detail+"/finish", map[string]any{"status": "completed"})
	if c.Work != "completed" || c.ViewToken == a.ViewToken {
		t.Fatalf("stale finish %+v", c)
	}
}
