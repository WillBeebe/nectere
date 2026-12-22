package decisions

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
)

const (
	refinementItem = `{"name":"compare","purpose":"Compare the contracts.","acceptance":"List mismatches.","depends_on":["inspect"]}`
	refinementJSON = `{"base_head":"head","add":[` + refinementItem + `]}`
)

func TestParsePlanRefinement(t *testing.T) {
	base := []cogitamus.PlanTask{{Name: "inspect"}}
	if out, err := ParsePlanRefinement("head", base, []byte(`{"add":[],"base_head":"head"}`)); err != nil || len(out) != 0 {
		t.Fatalf("no change: %v %v", out, err)
	}
	follow := `{"name":"check","purpose":"Résumé","acceptance":"Cite sources.","depends_on":["compare","inspect"]}`
	out, err := ParsePlanRefinement("head", base, []byte(`{"base_head":"head","add":[`+refinementItem+`,`+follow+`]}`))
	if err != nil || len(out) != 2 || out[0].Name != "compare" || out[1].DependsOn[0] != "compare" {
		t.Fatalf("additive proposal: %v %v", out, err)
	}

	replace := func(old, new string) string { return strings.Replace(refinementJSON, old, new, 1) }
	for reason, s := range map[string]string{
		"stale head":     replace(`"head"`, `"stale"`),
		"missing add":    `{"base_head":"head"}`,
		"null add":       `{"base_head":"head","add":null}`,
		"extra action":   replace(`"add"`, `"delete":[],"add"`),
		"extra scope":    replace(`"name"`, `"read_only":false,"name"`),
		"duplicate key":  replace(`"name"`, `"name":"a","name"`),
		"duplicate head": replace(`"head"`, `"other","base_head":"head"`),
		"mixed case":     replace("name", "Name"),
		"invalid ID":     replace("compare", "fix me"),
		"overwrites":     replace("compare", "inspect"),
		"self":           replace("inspect", "compare"),
		"unknown":        replace("inspect", "other"),
		"duplicate dep":  replace(`"inspect"`, `"inspect","inspect"`),
		"no dependency":  replace(`["inspect"]`, `[]`),
		"forward":        `{"base_head":"head","add":[` + follow + `,` + refinementItem + `]}`,
		"same name":      `{"base_head":"head","add":[` + refinementItem + `,` + refinementItem + `]}`,
		"trailing JSON":  refinementJSON + "{}",
		"empty purpose":  replace("Compare the contracts.", " "),
		"control":        replace("Compare", `\nCompare`),
		"long UTF8":      replace("Compare", strings.Repeat("夢", 80)),
		"over limit":     refinementJSON + strings.Repeat(" ", 16<<10),
	} {
		t.Run(reason, func(t *testing.T) {
			got, err := ParsePlanRefinement("head", base, []byte(s))
			if err == nil || got != nil {
				t.Fatalf("leaked partial proposal: %v %v", got, err)
			}
		})
	}
}

func TestPlanRefinementLimits(t *testing.T) {
	var base, add []cogitamus.PlanTask
	var names []string
	for _, id := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"} {
		base = append(base, cogitamus.PlanTask{Name: id})
		names = append(names, id)
	}
	for _, id := range []string{"j", "k", "l", "m", "n"} {
		add = append(add, cogitamus.PlanTask{
			Name: id, Purpose: "Compare contracts.", Acceptance: "List mismatches.", DependsOn: names[:8],
		})
	}
	check := func(wantValid bool, tasks []cogitamus.PlanTask) {
		t.Helper()
		raw, err := json.Marshal(map[string]any{"base_head": "head", "add": tasks})
		if err != nil {
			t.Fatal(err)
		}
		out, err := ParsePlanRefinement("head", base, raw)
		if wantValid != (err == nil) || (!wantValid && out != nil) {
			t.Fatalf("unexpected result %v %v", out, err)
		}
	}
	check(true, add[:4])
	check(false, add)
	add[3].DependsOn = names
	check(false, add[:4])
}

func TestRefinePlanLoopback(t *testing.T) {
	base := []cogitamus.PlanTask{{Name: "inspect", Purpose: "Compare versions."}}
	refine := func(ctx context.Context) ([]cogitamus.PlanTask, error) {
		return RefinePlan(ctx, "Audit the API", "No writes", "head", base)
	}
	t.Setenv(refinerModelEnv, "")
	if PlanRefinerEnabled() {
		t.Fatal("missing opt-in")
	}
	if _, err := refine(t.Context()); err == nil {
		t.Fatal("model is required")
	}
	t.Setenv(refinerModelEnv, "local:large")
	t.Setenv(refinerPortEnv, "11434/other")
	if _, err := refine(t.Context()); err == nil {
		t.Fatal("unexpected port accepted")
	}

	for _, mode := range []string{"ok", "redirect", "truncated", "wrong-model", "tool", "oversize", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/api/chat" {
					t.Errorf("unexpected request to %s %s", r.Method, r.URL.Path)
					http.Error(w, "invalid endpoint", 400)
					return
				}
				var req struct {
					Model    string
					Stream   bool
					Messages []struct{ Role, Content string }
					Format   json.RawMessage
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Model != "local:large" ||
					req.Stream || !strings.Contains(string(req.Format), `"enum":["head"]`) ||
					len(req.Messages) != 2 || req.Messages[0].Role != "system" || req.Messages[1].Role != "user" {
					t.Errorf("malformed model request: %v %v", req, err)
					return
				}
				for _, fragment := range []string{`"goal":"Audit the API"`, `"constraints":"No writes"`, `"base_head":"head"`, `"name":"inspect"`} {
					if !strings.Contains(req.Messages[1].Content, fragment) {
						t.Errorf("missing %s", fragment)
					}
				}
				msg := map[string]any{"role": "assistant", "content": refinementJSON}
				reply := map[string]any{"model": req.Model, "done": true, "done_reason": "stop", "message": msg}
				switch mode {
				case "redirect":
					http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
					return
				case "truncated":
					reply["done_reason"] = "length"
				case "wrong-model":
					reply["model"] = "other"
				case "tool":
					msg["tool_calls"] = []string{"write"}
				case "oversize":
					reply["padding"] = strings.Repeat("x", 64<<10)
				case "canceled":
					t.Error("request made after cancellation")
				}
				_ = json.NewEncoder(w).Encode(reply)
			}))
			defer s.Close()
			t.Setenv(refinerPortEnv, strings.TrimPrefix(s.URL, "http://127.0.0.1:"))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if mode == "canceled" {
				cancel()
			}
			tasks, err := refine(ctx)
			if mode == "ok" {
				if err != nil || len(tasks) != 1 || tasks[0].Name != "compare" {
					t.Fatalf("valid proposal: %v %v", tasks, err)
				}
			} else if tasks != nil || err == nil || (mode == "canceled" && !errors.Is(err, context.Canceled)) {
				t.Fatalf("unexpected failure behavior: %v %v", tasks, err)
			}
		})
	}
}

func TestDistinctPlanAdditions(t *testing.T) {
	base := []cogitamus.PlanTask{{Name: "design"}}
	check := "Read only. Test resilience to battery loss and interrupted writes."
	proposal := []cogitamus.PlanTask{
		{Name: "battery", Purpose: check, DependsOn: []string{"design"}},
		{Name: "copy", Purpose: strings.ToLower(check), DependsOn: []string{"design"}},
		{Name: "subset", Purpose: "Read only. Test resilience to interrupted writes.", DependsOn: []string{"design"}},
		{Name: "orphan", Purpose: "Compare evidence", DependsOn: []string{"copy"}},
		{Name: "new", Purpose: "Check file integrity after recovery.", DependsOn: []string{"battery"}},
	}
	got := distinctPlanAdditions(base, proposal)
	if len(got) != 2 || got[0].Name != "battery" || got[1].Name != "new" {
		t.Fatalf("unexpected additions %+v", got)
	}
}

func TestRefinePlanPassBudget(t *testing.T) {
	base := []cogitamus.PlanTask{{Name: "inspect", Purpose: "Compare the contracts."}}
	t.Setenv(refinerModelEnv, "test")
	for _, pass := range []int{0, 6} {
		if _, _, err := RefinePlanPass(t.Context(), "Audit", "", "head", base, pass); err == nil {
			t.Fatalf("accepted pass %d", pass)
		}
	}
	for i, focus := range reviewFocus {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				Messages []struct{ Content string }
				Format   json.RawMessage
			}
			if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Messages) != 2 || !strings.Contains(req.Messages[0].Content, focus.question) || !strings.Contains(string(req.Format), `"maxItems":1`) {
				t.Error("missing pass focus or size bound")
			}
			content := refinementJSON
			if i == 4 {
				content = `{"base_head":"head","add":[` + refinementItem + "," + strings.Replace(refinementItem, "compare", "verify", 1) + `]}`
			}
			resp := map[string]any{"model": "test", "done": true, "done_reason": "stop", "message": map[string]string{"role": "assistant", "content": content}}
			if i > 0 {
				resp["prompt_eval_count"] = 45
				resp["eval_count"] = 0
			}
			_ = json.NewEncoder(w).Encode(resp)
		}))
		t.Setenv(refinerPortEnv, strings.TrimPrefix(s.URL, "http://127.0.0.1:"))
		add, u, err := RefinePlanPass(t.Context(), "Audit", "", "head", base, i+1)
		s.Close()
		if (err != nil) != (i == 4) || len(add) != 0 || u.Filtered != u.Proposed || u.Proposed < 1 || u.Known != (i > 0) || u.Known && (u.InputTokens != 45 || u.OutputTokens != 0) {
			t.Fatalf("pass %d: %v %+v %v", i+1, add, u, err)
		}
	}
}

func TestPlanReviewGrounding(t *testing.T) {
	prev := []cogitamus.PlanTask{{Name: "extra_1_recovery", Purpose: "Test recovery."}}
	if len(distinctPlanAdditions(prev, []cogitamus.PlanTask{{Name: "extra_5_recovery", Purpose: "Test the same condition once again."}})) != 0 {
		t.Fatal("pass number disguised a duplicate")
	}
	tasks := []cogitamus.PlanTask{{Name: "a"}, {Name: "b"}, {Name: "check", Purpose: "Check for a sudden loss of power during persistent writes.", DependsOn: []string{"a", "b"}}}
	for _, purpose := range []string{"Check for sudden loss of power during persistent writes.", "Check for a sudden loss of power during persistent writes on disk."} {
		if len(distinctPlanAdditions(tasks, []cogitamus.PlanTask{{Name: "new", Purpose: purpose, DependsOn: []string{"b", "a"}}})) != 0 {
			t.Errorf("accepted near-repeat %q", purpose)
		}
	}
	for _, tc := range []struct {
		claim  string
		reject bool
	}{{"Recover in 5s", false}, {"Recover in 5ms", true}, {"Trip at 3.0V", true}, {"Derive a recovery bound", false}} {
		if ungroundedQuantity(cogitamus.PlanTask{Acceptance: tc.claim}, "Must recover in 5s") != tc.reject {
			t.Error(tc.claim)
		}
	}
}

func TestRefinePlanPassWithOptions_GreedyParallel(t *testing.T) {
	base := []cogitamus.PlanTask{
		{Name: "cg_01_scope", Purpose: "Scope the work."},
		{Name: "cg_02_synthesize", Purpose: "Synthesize results.", DependsOn: []string{"cg_01_scope"}},
	}
	if w := PlanMaxWidth(base); w != 1 {
		t.Fatalf("expected PlanMaxWidth=1, got %d", w)
	}
	t.Setenv(refinerModelEnv, "test")
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct{ Content string }
			Format   json.RawMessage
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Messages) != 2 {
			t.Errorf("bad request: %v", err)
			return
		}
		if !strings.Contains(req.Messages[0].Content, "GREEDY target is 64 parallel tasks (half of available compute)") {
			t.Errorf("missing greedy prompt directive: %s", req.Messages[0].Content)
		}
		if !strings.Contains(string(req.Format), `"maxItems":64`) || !strings.Contains(string(req.Format), `"minItems":0`) {
			t.Errorf("expected maxItems=64 and minItems=0 in greedy schema: %s", string(req.Format))
		}
		if !strings.Contains(req.Messages[1].Content, `"available_compute":128`) || !strings.Contains(req.Messages[1].Content, `"target_parallelism":64`) {
			t.Errorf("missing compute budget in user payload: %s", req.Messages[1].Content)
		}
		content := `{"base_head":"head","add":[` +
			`{"name":"extra_1_latency","purpose":"Measure tail latency across workers.","acceptance":"Report tail latency distribution.","depends_on":[]},` +
			`{"name":"extra_1_ungrounded","purpose":"Verify recovery under 5ms.","acceptance":"Must stay under 5ms.","depends_on":[]},` +
			`{"name":"extra_1_faults","purpose":"Check partial failure recovery.","acceptance":"List fault recovery steps.","depends_on":["cg_01_scope"]},` +
			`{"name":"extra_1_memory","purpose":"Inspect peak heap usage under load.","acceptance":"Report peak memory footprint.","depends_on":[]},` +
			`{"name":"extra_1_queue","purpose":"Audit queue backpressure saturation behavior.","acceptance":"Describe saturation thresholds.","depends_on":[]},` +
			`{"name":"extra_1_storage","purpose":"Verify local disk write durability on restart.","acceptance":"Confirm zero lost entries.","depends_on":[]}` +
			`]}`
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model": "test", "done": true, "done_reason": "stop",
			"prompt_eval_count": 100, "eval_count": 50,
			"message": map[string]string{"role": "assistant", "content": content},
		})
	}))
	defer s.Close()
	t.Setenv(refinerPortEnv, strings.TrimPrefix(s.URL, "http://127.0.0.1:"))

	add, usage, err := RefinePlanPassWithOptions(t.Context(), "Audit the service", "No writes", "head", base, 1, PlanRefinementOptions{
		AvailableCompute:  128,
		TargetParallelism: 64,
		MaxAdditions:      MaxGreedyRefinementAdditions,
		AllowRootTasks:    true,
	})
	if err != nil {
		t.Fatalf("RefinePlanPassWithOptions: %v", err)
	}
	if usage.Proposed != 6 || usage.Filtered != 1 || len(add) != 5 {
		t.Fatalf("expected 6 proposed, 1 filtered (ungrounded), 5 accepted; got usage=%+v add=%+v", usage, add)
	}
	if len(add[0].DependsOn) != 0 || add[0].Name != "extra_1_latency" {
		t.Fatalf("expected root parallel task first, got %+v", add[0])
	}
}
