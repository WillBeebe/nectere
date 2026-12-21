package server

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/tasksteps"
)

// Compare two independent lowerings of the same Fari decision. Use the
// events from the actual rendered buttons, including the attempt payload.
func TestTaskStepsTransitionParity(t *testing.T) {
	raw, err := os.ReadFile("../../docs/plans/fari-ui/contract.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct{ Input json.RawMessage }
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	model, err := tasksteps.DecodeModel(fixture.Input)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := tasksteps.Render(model)
	if err != nil {
		t.Fatal(err)
	}
	states := []tasksteps.Selection{tasksteps.InitialState()}
	clear, err := tasksteps.NewIntentClearSelection()
	if err != nil {
		t.Fatal(err)
	}
	events := []tasksteps.Intent{clear}
	for _, binding := range frame.Bindings {
		events = append(events, binding.Intent)
	}
	boundary, err := tasksteps.NewIntentToggleTask(strings.Repeat("x", 96), "18446744073709551615")
	if err != nil {
		t.Fatal(err)
	}
	events = append(events, boundary)
	for _, event := range events[1:] {
		s, err := tasksteps.Update(states[0], event)
		if err != nil {
			t.Fatal(err)
		}
		states = append(states, s)
	}
	type transition struct {
		Before tasksteps.Selection
		Event  tasksteps.Intent
		After  tasksteps.Selection
	}
	var cases []transition
	for i, before := range states {
		for j, event := range events {
			after, err := tasksteps.Update(before, event)
			want := states[j]
			if i == j {
				want = states[0]
			}
			if err != nil || after != want {
				t.Fatalf("selection %d, event %d: got %v (%v), want %v", i, j, after, err, want)
			}
			cases = append(cases, transition{before, event, after})
		}
	}
	data, err := json.Marshal(cases)
	if err != nil {
		t.Fatal(err)
	}
	runFariSurfaceTest(t, `
const transitions = `+string(data)+`;
const machine = ui.machine(generated, 'task_steps');
assert(machine.initial().tag === 'Empty', 'initial selection');
for (const {Before,Event,After} of transitions) {
  const got = machine.update(Before, Event);
  assert(got.tag === After.tag && got.id === After.id, 'Go/browser parity for ' + JSON.stringify({Before,Event}));
}
// Changing a decision must change behavior with the very same host.
const sticky = clone(generated);
sticky.machine.cases.Selected.ToggleTask[3] = ['state'];
const alternative = ui.machine(sticky, 'task_steps');
const tap = ui.project(generated, input).bindings[0].intent;
const selected = machine.update(machine.initial(), tap);
assert(machine.update(selected, tap).tag === 'Empty' &&
  alternative.update(selected, tap).id === tap.id, 'repeated activation follows the compiled rule');
`)
}

func TestTaskStepsPlan(t *testing.T) {
	h := newServerTestHarness(t, false)
	const path = "/assets/fari/task-steps.v2.json"
	res := h.doRec("GET", path, nil, "")
	if res.Code != 200 || res.Body.String() != tasksteps.PlanJSON() || !strings.HasPrefix(res.Header().Get("Content-Type"), "application/json") {
		t.Fatal("dashboard plan differs from generated plan")
	}
	hash := fmt.Sprintf("%x", sha256.Sum256(res.Body.Bytes()))
	if hash != tasksteps.FariContractSHA256 {
		t.Fatal("plan digest mismatch")
	}
	etag := res.Header().Get("ETag")
	req := httptest.NewRequest("GET", path, nil)
	req.Header.Set("If-None-Match", etag)
	rec := httptest.NewRecorder()
	h.Handler.ServeHTTP(rec, req)
	if etag == "" || rec.Code != 304 {
		t.Fatalf("plan conditional GET: %q, %d", etag, rec.Code)
	}
	for _, mode := range []string{"", "off", "steps", "compare", "unsupported"} {
		t.Setenv("NECTERE_FARI_UI", mode)
		var health struct {
			UI map[string]string `json:"fari_ui"`
		}
		if h.recJSON(t, "GET", "/api/health", nil, &health) != 200 {
			t.Fatal("health")
		}
		if mode == "" {
			mode = "steps"
		}
		if mode == "steps" || mode == "compare" {
			if health.UI["mode"] != mode || health.UI["steps_sha256"] != hash {
				t.Fatalf("wrong config: %v", health.UI)
			}
		} else if health.UI != nil {
			t.Fatal("off and unsupported modes must disable the Fari task strip")
		}
	}
}
