package fidescli

import (
	"bytes"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/fides"
	"github.com/WillBeebe/nectere/v2/internal/fidestest"
	"github.com/WillBeebe/nexum/v3/nex"
)

func jsonFile(t *testing.T, v any) string {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "input.json")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestComputeVerify(t *testing.T) {
	f := fidestest.New(t)
	prior := f.Handoff(t, 1, nex.TaskRejected, false)
	h := f.Handoff(t, 2, nex.TaskAccepted, true)
	plan := f.Plan(t)
	c, proof, head := fidestest.Appeal(t, h, nex.AppealRemand)
	pins := fides.Pins{
		SubjectID: h.Claim.WorkerID,
		Handoffs: []fides.HandoffPin{
			{TaskID: h.Task.ID(), ResultHash: nex.Hash(h.Result)},
			{TaskID: prior.Task.ID(), ResultHash: nex.Hash(prior.Result)},
		},
		Goal:    &fides.GoalPin{GoalID: plan.Spec.ID(), PlanHead: plan.Head},
		Appeals: []fides.AppealPin{{Case: c, Head: head}},
	}
	// Deliberately misleading unsigned wrapper fields have no effect.
	bundle := jsonFile(t, map[string]any{"task_handoffs": []any{
		map[string]any{"verified": false, "outcome": "incomplete", "handoff": prior},
		map[string]any{"verified": false, "result_hash": "wrong", "handoff": h},
	}})
	common := []string{"--pins", jsonFile(t, pins), "--plan", jsonFile(t, plan), "--appeal", jsonFile(t, proof)}
	var out bytes.Buffer
	if err := Run(append([]string{"compute", "--proofs", bundle}, common...), &out); err != nil {
		t.Fatal(err)
	}
	var s fides.Standing
	if err := json.Unmarshal(out.Bytes(), &s); err != nil || s.Accepted != 1 || s.Rejected != 1 || s.AppealsRemanded != 1 || s.Coverage != fides.GoalScoped {
		t.Fatalf("compute returned %s (%v)", out.String(), err)
	}
	if strings.Contains(out.String(), h.Task.Purpose) || strings.Contains(out.String(), c.Dispute) {
		t.Fatal("standing contains task or dispute text")
	}
	// Verify the same results via a raw swarm report and a bare handoff.
	raw, err := json.Marshal(h)
	if err != nil {
		t.Fatal(err)
	}
	report := jsonFile(t, map[string]any{"items": []any{
		map[string]any{"kind": "task_handoff", "export_json": string(raw)},
		map[string]any{"kind": "goal_plan", "verified": false},
	}})
	args := append([]string{"verify", "--proofs", report, "--proofs", jsonFile(t, prior)}, common...)
	var fields map[string]any
	if err := json.Unmarshal(out.Bytes(), &fields); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := Run(append(args, "--standing", jsonFile(t, fields)), &out); err != nil || out.String() != "verified\n" {
		t.Fatalf("verify returned %q (%v)", out.String(), err)
	}
	pub, err := fides.SignStanding(s, f.WorkerKey(), time.Unix(1700000000, 0))
	if err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := Run(append(args, "--publication", jsonFile(t, pub)), &out); err != nil || out.String() != "verified\n" {
		t.Fatalf("signed verification returned %q (%v)", out.String(), err)
	}
	pub.Signature[0] ^= 1
	out.Reset()
	if err := Run(append(args, "--publication", jsonFile(t, pub)), &out); err == nil || out.Len() != 0 {
		t.Fatal("accepted an altered publication")
	}
	for _, field := range []string{"accepted", "incomplete", "extra"} {
		t.Run(field, func(t *testing.T) {
			m := maps.Clone(fields)
			if field == "incomplete" {
				delete(m, field) // Missing zero count.
			} else {
				m[field] = 42
			}
			out.Reset()
			if err := Run(append(args, "--standing", jsonFile(t, m)), &out); err == nil || out.Len() != 0 {
				t.Fatal("accepted or published a tampered standing")
			}
		})
	}
}

func TestRejectUntrustedProofs(t *testing.T) {
	h := fidestest.New(t).Handoff(t, 1, nex.TaskAccepted, false)
	pins := jsonFile(t, fides.Pins{
		SubjectID: h.Claim.WorkerID,
		Handoffs:  []fides.HandoffPin{{TaskID: h.Task.ID(), ResultHash: nex.Hash(h.Result)}},
	})
	good := jsonFile(t, h)
	h.Claim.Signature[0] ^= 1
	bad := jsonFile(t, map[string]any{"all_verified": true, "task_handoffs": []any{
		map[string]any{"verified": true, "handoff": h},
	}})
	for _, args := range [][]string{
		{"compute", "--proofs", bad},
		{"compute", "--pins", "missing", "--pins", pins, "--proofs", good},
		{"compute", "--pins", pins, "--proofs", bad},
		{"verify", "--pins", pins, "--proofs", good},
	} {
		var out bytes.Buffer
		if err := Run(args, &out); err == nil || out.Len() != 0 {
			t.Fatal("invalid invocation produced a standing")
		}
	}
}

func TestRejectAmbiguousInputs(t *testing.T) {
	for _, data := range []string{
		`{"subject_id":"a","Subject_ID":"b"}`,
		`{"handoffs":[{"task_id":"x","task_\u0069d":"y"}]}`,
		`{"other":true}`, `{}{}`, "null", "{",
	} {
		if decode([]byte(data), new(fides.Pins)) == nil {
			t.Errorf("accepted pins %s", data)
		}
	}
	for _, data := range []string{
		`{"items":[{"kind":"task_handoff"}]}`,
		`{"items":[{"kind":"task_handoff","export_json":"{\"Task\":{},\"task\":{}}"}]}`,
		`{"task_handoffs":[],"items":[]}`,
		`{"task_handoffs":[{"verified":true}]}`,
	} {
		if decode([]byte(data), new(handoffs)) == nil {
			t.Errorf("accepted malformed export %s", data)
		}
	}
	remaining := budget(3)
	path := jsonFile(t, struct{}{})
	if remaining.read(path, new(fides.Pins)) != nil || remaining.read(path, new(fides.Pins)) == nil {
		t.Fatal("input size limit was not shared across files")
	}
}

func TestPublishedExample(t *testing.T) {
	example := filepath.Join("..", "..", "fides", "testdata")
	args := []string{"verify", "--pins", filepath.Join(example, "pins.json"), "--proofs", filepath.Join(example, "handoff.json"), "--standing", filepath.Join(example, "standing.json")}
	if err := Run(args, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	portable := filepath.Join(example, "portable")
	args = []string{"verify", "--pins", filepath.Join(portable, "pins.json"),
		"--proofs", filepath.Join(portable, "proofs.json"),
		"--binding", filepath.Join(portable, "binding-b.json"),
		"--binding", filepath.Join(portable, "binding-a.json"),
		"--attestation", filepath.Join(portable, "attestation.json"),
		"--standing", filepath.Join(portable, "standing.json")}
	if err := Run(args, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
}
