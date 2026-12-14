package decisions

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMarshalAndParseTextproto_NoulChoiceScoreFeedbackUsage(t *testing.T) {
	req := CreateDecisionRequest{
		Model:       DefaultModel,
		Temperature: 1.0,
		Input:       []Content{NewTextContent("Ticket #42: timeout on \"worker\" node\nline2")},
		QuestionOrder: []string{
			"is_recoverable",
			"reflex_action",
			"blast_radius",
		},
		Questions: map[string]Question{
			"is_recoverable": {
				Instructions: []Content{NewTextContent("Is the failure recoverable?")},
				Noul: &NoulQuestion{
					Criteria: &NoulCriteria{
						TrueDescription:  "Transient failure safe to retry",
						FalseDescription: "Fatal invariant breach",
					},
				},
			},
			"reflex_action": {
				Instructions: []Content{NewTextContent("Pick recovery action.")},
				Choice: &ChoiceQuestion{
					Criteria: map[string]string{
						"retry":          "Retry same model",
						"escalate_model": "Upgrade model tier",
						"fail_fast":      "Abort pipeline",
					},
					OrderedIDs:         []string{"retry", "escalate_model", "fail_fast"},
					IncludeNoneOfAbove: true,
				},
			},
			"blast_radius": {
				Instructions: []Content{NewTextContent("Score downstream blast radius.")},
				Score: &ScoreQuestion{
					Criteria: []string{"Negligible", "Moderate", "Critical"},
				},
			},
		},
	}

	txt, err := MarshalCreateDecisionTextproto(req)
	if err != nil {
		t.Fatalf("MarshalCreateDecisionTextproto: %v", err)
	}
	for _, want := range []string{
		`model: "models/gemini-v5xs-decision"`,
		`true_description: "Transient failure safe to retry"`,
		`false_description: "Fatal invariant breach"`,
		`key: "escalate_model"`,
		`include_none_of_above: true`,
		`criteria: "Negligible"`,
		`criteria: "Critical"`,
		`\"worker\"`,
		`\nline2`,
	} {
		if !strings.Contains(txt, want) {
			t.Fatalf("serialized textproto missing %q:\n%s", want, txt)
		}
	}

	rawResp := `
# Beyond CreateDecisionResponse fixture
answers {
  key: "is_recoverable"
  value {
    confidence: 0.93
    applicability: 1.0
    noul {
      value: true
      noul: 0.93
      true_probability: 0.93
      false_probability: 0.07
      true_log_likelihood: -0.0725
      false_log_likelihood: -2.659
    }
  }
}
answers: {
  key: "reflex_action"
  value: {
    confidence: 0.88
    applicability: 0.97
    abstention_log_likelihood: -3.50
    choice {
      choice: "escalate_model"
      probabilities { key: "retry" value: 0.10 }
      probabilities { key: "escalate_model" value: 0.88 }
      probabilities { key: "fail_fast" value: 0.02 }
      log_likelihoods { key: "escalate_model" value: -0.12 }
    }
  }
}
answers {
  key: "blast_radius"
  value {
    confidence: 0.79
    applicability: 1.0
    score {
      score: 1.65
      variance: 0.31
      probabilities { key: 0 value: 0.05 }
      probabilities { key: 1 value: 0.25 }
      probabilities { key: 2 value: 0.70 }
      legend { key: 0 value: "Negligible" }
      legend { key: 1 value: "Moderate" }
      legend { key: 2 value: "Critical" }
    }
  }
}
prompt_feedback {
  block_reason: SAFETY
  block_reason_message: "Input blocked by " "safety filter"
}
usage {
  total_input_tokens: 412
  total_output_tokens: 0
  total_tokens: 412
  input_tokens_by_modality { key: "TEXT" value: 412 }
}
unknown_block { nested: "ignored" count: 7 }
`
	resp, err := ParseCreateDecisionTextproto(rawResp)
	if err != nil {
		t.Fatalf("ParseCreateDecisionTextproto: %v", err)
	}
	if resp.PromptFeedback == nil || !resp.PromptFeedback.IsBlocked() || resp.PromptFeedback.BlockReason != "SAFETY" {
		t.Fatalf("unexpected prompt_feedback: %+v", resp.PromptFeedback)
	}
	if resp.PromptFeedback.BlockReasonMessage != "Input blocked by safety filter" {
		t.Fatalf("expected concatenated string literal, got %q", resp.PromptFeedback.BlockReasonMessage)
	}
	if resp.Usage == nil || resp.Usage.TotalInputTokens != 412 || resp.Usage.InputTokensByModality["TEXT"] != 412 {
		t.Fatalf("unexpected usage: %+v", resp.Usage)
	}

	nAns := resp.Answers["is_recoverable"]
	if nAns.Noul == nil || !nAns.Noul.Value || nAns.Noul.Noul != 0.93 || nAns.Confidence != 0.93 {
		t.Fatalf("unexpected noul answer: %+v", nAns)
	}
	cAns := resp.Answers["reflex_action"]
	if cAns.Choice == nil || cAns.Choice.Choice != "escalate_model" || cAns.Applicability != 0.97 || cAns.Choice.Probabilities["escalate_model"] != 0.88 {
		t.Fatalf("unexpected choice answer: %+v", cAns)
	}
	sAns := resp.Answers["blast_radius"]
	if sAns.Score == nil || sAns.Score.Score != 1.65 || sAns.Score.MostLikelyLevel != 2 || sAns.Score.Legend[2] != "Critical" {
		t.Fatalf("unexpected score answer: %+v", sAns)
	}
}

func TestTextprotoSanitizesOptionIDs_ASCII128AndUnder64Options(t *testing.T) {
	crit := make(map[string]string, 80)
	order := make([]string, 0, 80)
	// First entry has non-ASCII, spaces, quotes, and >128 chars.
	longWeirdID := "opt 🚀 \"quoted\" " + strings.Repeat("x", 150)
	crit[longWeirdID] = "First weird option"
	order = append(order, longWeirdID)

	// Add collision candidate + 75 more options (>64 total).
	crit["   "] = "Blank option ID"
	order = append(order, "   ")
	for i := 0; i < 75; i++ {
		id := fmt.Sprintf("choice_%02d", i)
		crit[id] = fmt.Sprintf("Description %d", i)
		order = append(order, id)
	}

	req := CreateDecisionRequest{
		Model: DefaultModel,
		Input: []Content{NewTextContent("context")},
		Questions: map[string]Question{
			"q/weird.key!": {
				Instructions: []Content{NewTextContent("Choose one")},
				Choice: &ChoiceQuestion{
					Criteria:   crit,
					OrderedIDs: order,
				},
			},
		},
	}

	txt, mapping, err := MarshalCreateDecisionTextprotoWithMapping(req)
	if err != nil {
		t.Fatalf("MarshalCreateDecisionTextprotoWithMapping: %v", err)
	}

	sanOpts := mapping.ChoiceOptionToOrig["q_weird_key_"]
	if len(sanOpts) >= 64 || len(sanOpts) != MaxChoiceOptions {
		t.Fatalf("expected <64 sanitized options (%d), got %d", MaxChoiceOptions, len(sanOpts))
	}
	for sOpt := range sanOpts {
		if len(sOpt) < 1 || len(sOpt) > MaxOptionIDLen {
			t.Fatalf("sanitized option ID %q length %d outside 1..128", sOpt, len(sOpt))
		}
		for i := 0; i < len(sOpt); i++ {
			if sOpt[i] > 0x7f || sOpt[i] < 0x20 {
				t.Fatalf("sanitized option ID %q contains non-ASCII or control byte 0x%x", sOpt, sOpt[i])
			}
		}
	}

	// Verify round-trip unmapping restores the original caller option ID.
	var firstSanitized string
	for sOpt, orig := range sanOpts {
		if orig == longWeirdID {
			firstSanitized = sOpt
			break
		}
	}
	if firstSanitized == "" {
		t.Fatalf("expected mapping entry for weird option ID")
	}
	rawResp := fmt.Sprintf(`answers { key: "q_weird_key_" value { confidence: 0.91 choice { choice: %q probabilities { key: %q value: 0.91 } } } }`, firstSanitized, firstSanitized)
	parsed, err := ParseCreateDecisionTextproto(rawResp)
	if err != nil {
		t.Fatalf("ParseCreateDecisionTextproto: %v", err)
	}
	unmapped := UnmapResponse(parsed, mapping)
	gotAns, ok := unmapped.Answers["q/weird.key!"]
	if !ok || gotAns.Choice == nil || gotAns.Choice.Choice != longWeirdID {
		t.Fatalf("expected unmapped original option ID, got %+v", unmapped.Answers)
	}
	if !strings.Contains(txt, firstSanitized) {
		t.Fatalf("expected sanitized option ID in textproto output")
	}
}

func TestStubbyTransport_QuotaBucketExtensionAndCall(t *testing.T) {
	var gotBin string
	var gotArgs []string
	var gotStdin string
	var gotExtContent string

	const (
		testStubbyTarget = "rpc://test-decisions-target"
		testQuotaBucket  = "test-team/test-quota-bucket"
	)
	tr := NewStubbyTransport(StubbyConfig{
		Target:      testStubbyTarget,
		QuotaBucket: testQuotaBucket,
		Deadline:    12 * time.Second,
		Runner: func(ctx context.Context, bin string, args []string, stdin string) (string, string, error) {
			gotBin = bin
			gotArgs = append([]string(nil), args...)
			gotStdin = stdin
			for _, a := range args {
				if strings.HasPrefix(a, "--request_extensions_file=") {
					p := strings.TrimPrefix(a, "--request_extensions_file=")
					b, err := os.ReadFile(p)
					if err != nil {
						return "", "", err
					}
					gotExtContent = string(b)
				}
			}
			return `
answers {
  key: "triage_action"
  value {
    confidence: 0.95
    applicability: 1.0
    choice {
      choice: "rework"
      probabilities { key: "rework" value: 0.95 }
      probabilities { key: "override_accept" value: 0.04 }
      probabilities { key: "reject_or_abort" value: 0.01 }
    }
  }
}
usage { total_input_tokens: 210 total_output_tokens: 0 total_tokens: 210 }
`, "", nil
		},
	})
	defer func() { _ = tr.Close() }()

	spec := BuildDissentTriagePrompt(DissentTriageInput{
		SwarmID:       "swm-1",
		TaskName:      "t1_feature",
		DissentPolicy: "block_fast",
		Witness:       "v1",
		Worker:        "w1",
		Assessment:    "Missing unit test for edge case",
		ReportSummary: "Implemented feature",
		Generation:    1,
	})
	resp, err := tr.CreateDecision(context.Background(), spec.Request)
	if err != nil {
		t.Fatalf("StubbyTransport.CreateDecision: %v", err)
	}
	if gotBin != "stubby" {
		t.Fatalf("expected bin=stubby, got %q", gotBin)
	}
	joinedArgs := strings.Join(gotArgs, " ")
	if !strings.Contains(joinedArgs, testStubbyTarget) || !strings.Contains(joinedArgs, DefaultStubbyMethod) {
		t.Fatalf("missing target/method in args: %v", gotArgs)
	}
	if !strings.Contains(gotExtContent, `team: "test-team"`) || !strings.Contains(gotExtContent, `name: "test-quota-bucket"`) {
		t.Fatalf("unexpected QuotaBucketExtension content:\n%s", gotExtContent)
	}
	if !strings.Contains(gotStdin, `model: "models/gemini-v5xs-decision"`) {
		t.Fatalf("expected default model in textproto request:\n%s", gotStdin)
	}
	if resp.Usage == nil || resp.Usage.TotalInputTokens != 210 {
		t.Fatalf("unexpected usage: %+v", resp.Usage)
	}
	if resp.Answers["triage_action"].Choice == nil || resp.Answers["triage_action"].Choice.Choice != "rework" {
		t.Fatalf("unexpected answer: %+v", resp.Answers["triage_action"])
	}
}

func TestHTTPTransport_KeepAliveReuseAndFlattenedJSON(t *testing.T) {
	var mu sync.Mutex
	conns := make(map[string]int)
	var gotQuotaHeader string
	var gotReqBodies [][]byte

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bodyBytes, readErr := io.ReadAll(r.Body)
		if readErr != nil {
			http.Error(w, readErr.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		gotQuotaHeader = r.Header.Get("X-Goog-Quota-Bucket")
		gotReqBodies = append(gotReqBodies, bodyBytes)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{
			"answers": {
				"should_prune": {
					"type": "noul",
					"confidence": 0.92,
					"applicability": 1.0,
					"value": true,
					"noul": 0.92
				},
				"disposition": {
					"type": "choice",
					"confidence": 0.87,
					"choice": "keep",
					"probabilities": {"keep": 0.87, "prune_lost": 0.13}
				},
				"viability": {
					"type": "score",
					"confidence": 0.85,
					"applicability": 1.0,
					"score": 0.85,
					"most_likely_level": 1,
					"probabilities": {"0": 0.15, "1": 0.85}
				}
			},
			"usage": {"total_input_tokens": 99, "total_output_tokens": 0, "total_tokens": 99}
		}`)
	}))
	srv.Config.ConnState = func(c net.Conn, st http.ConnState) {
		if st == http.StateNew {
			mu.Lock()
			conns[c.RemoteAddr().String()]++
			mu.Unlock()
		}
	}
	srv.Start()
	defer srv.Close()

	const testQuotaBucket = "test-team/test-quota-bucket"
	ht := NewHTTPTransport(HTTPConfig{
		BaseURL:     srv.URL,
		QuotaBucket: testQuotaBucket,
		Timeout:     5 * time.Second,
	})
	defer func() { _ = ht.Close() }()

	spec := BuildBranchPrunePrompt(BranchPruneInput{
		ParentSwarmID: "swm-parent",
		ChildSwarmID:  "swm-child",
		Hypothesis:    "verify go test ./internal/decisions branch",
		LatestSummary: "Making steady progress",
		TasksDone:     2,
		TasksTotal:    3,
	})
	for i := 0; i < 3; i++ {
		resp, err := ht.CreateDecision(context.Background(), spec.Request)
		if err != nil {
			t.Fatalf("HTTPTransport call %d: %v", i, err)
		}
		if resp.Answers["disposition"].Choice == nil || resp.Answers["disposition"].Choice.Choice != "keep" {
			t.Fatalf("unexpected choice response: %+v", resp.Answers["disposition"])
		}
		if resp.Answers["should_prune"].Noul == nil || !resp.Answers["should_prune"].Noul.Value {
			t.Fatalf("unexpected noul response: %+v", resp.Answers["should_prune"])
		}
		if resp.Answers["viability"].Score == nil || resp.Answers["viability"].Score.MostLikelyLevel != 1 {
			t.Fatalf("unexpected score response: %+v", resp.Answers["viability"])
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if gotQuotaHeader != testQuotaBucket {
		t.Fatalf("expected X-Goog-Quota-Bucket=%q, got %q", testQuotaBucket, gotQuotaHeader)
	}
	if len(conns) != 1 {
		t.Fatalf("expected HTTP keep-alive to reuse 1 connection across 3 calls, opened %d", len(conns))
	}
	if len(gotReqBodies) != 3 {
		t.Fatalf("expected 3 captured request bodies, got %d", len(gotReqBodies))
	}

	// Assert GAOS flattened REST JSON request payload.
	var payload map[string]any
	if err := json.Unmarshal(gotReqBodies[0], &payload); err != nil {
		t.Fatalf("unmarshal HTTP request body: %v\nbody=%s", err, string(gotReqBodies[0]))
	}
	if payload["model"] != DefaultModel {
		t.Fatalf("expected model=%q, got %v", DefaultModel, payload["model"])
	}
	inputSlice, ok := payload["input"].([]any)
	if !ok || len(inputSlice) != 1 {
		t.Fatalf("expected 1 input block, got %T (%v)", payload["input"], payload["input"])
	}
	inputBlock, ok := inputSlice[0].(map[string]any)
	if !ok || inputBlock["type"] != "text" {
		t.Fatalf("expected flattened input block {type:text, text:...}, got %v", inputSlice[0])
	}
	if txt, ok := inputBlock["text"].(string); !ok || !strings.Contains(txt, "go test ./internal/decisions") {
		t.Fatalf("unexpected input text block: %v", inputBlock)
	}

	qMap, ok := payload["questions"].(map[string]any)
	if !ok || len(qMap) != 3 {
		t.Fatalf("expected 3 questions in flattened payload, got %T (%v)", payload["questions"], payload["questions"])
	}

	assertFlattenedQ := func(qid, wantType string) map[string]any {
		t.Helper()
		qObj, exists := qMap[qid].(map[string]any)
		if !exists {
			t.Fatalf("missing question %q in %v", qid, qMap)
		}
		if qObj["type"] != wantType {
			t.Fatalf("question %q type=%v want %q", qid, qObj["type"], wantType)
		}
		for _, forbidden := range []string{"noul", "choice", "score"} {
			if _, hasNested := qObj[forbidden]; hasNested {
				t.Fatalf("question %q must NOT use nested key %q: %v", qid, forbidden, qObj)
			}
		}
		instrs, ok := qObj["instructions"].([]any)
		if !ok || len(instrs) == 0 {
			t.Fatalf("question %q missing instructions array: %v", qid, qObj["instructions"])
		}
		inst0, ok := instrs[0].(map[string]any)
		if !ok || inst0["type"] != "text" || strings.TrimSpace(fmt.Sprint(inst0["text"])) == "" {
			t.Fatalf("question %q expected flattened instruction block, got %v", qid, instrs[0])
		}
		return qObj
	}

	noulQ := assertFlattenedQ("should_prune", "noul")
	noulCrit, ok := noulQ["criteria"].(map[string]any)
	if !ok || noulCrit["true_description"] == "" || noulCrit["false_description"] == "" {
		t.Fatalf("unexpected noul criteria: %v", noulQ["criteria"])
	}

	choiceQ := assertFlattenedQ("disposition", "choice")
	choiceCrit, ok := choiceQ["criteria"].(map[string]any)
	if !ok || len(choiceCrit) != 4 {
		t.Fatalf("unexpected choice criteria: %v", choiceQ["criteria"])
	}
	if _, hasNone := choiceQ["include_none_of_above"]; hasNone {
		t.Fatalf("expected include_none_of_above omitted when false, got %v", choiceQ["include_none_of_above"])
	}

	scoreQ := assertFlattenedQ("viability", "score")
	scoreCrit, ok := scoreQ["criteria"].([]any)
	if !ok || len(scoreCrit) != 4 {
		t.Fatalf("unexpected score criteria: %v", scoreQ["criteria"])
	}
}

func TestMarshalHTTPDecisionRequest_IncludeNoneOfAboveExecutionModeAndUnmap(t *testing.T) {
	req := CreateDecisionRequest{
		Model:         DefaultModel,
		ExecutionMode: "SCORING_EXECUTION_MODE_TREE_PREFILL",
		Temperature:   0.7,
		Input:         []Content{NewTextContent("Ticket context")},
		Questions: map[string]Question{
			"q/weird!": {
				Instructions: []Content{NewTextContent("Pick department")},
				Choice: &ChoiceQuestion{
					Criteria: map[string]string{
						"opt 🚀": "Rocket option",
						"other": "Fallback option",
					},
					OrderedIDs:         []string{"opt 🚀", "other"},
					IncludeNoneOfAbove: true,
				},
			},
			"q_bare_noul": {
				Instructions: []Content{NewTextContent("Is valid?")},
				Noul:         &NoulQuestion{},
			},
		},
	}

	var gotReq map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := json.Unmarshal(body, &gotReq); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{
			"answers": {
				"q_weird_": {
					"type": "choice",
					"confidence": 0.91,
					"applicability": 0.98,
					"choice": "opt_",
					"probabilities": {"opt_": 0.91, "other": 0.09}
				},
				"q_bare_noul": {
					"type": "noul",
					"confidence": 0.80,
					"noul": 0.80
				}
			}
		}`)
	}))
	defer srv.Close()

	ht := NewHTTPTransport(HTTPConfig{BaseURL: srv.URL})
	defer func() { _ = ht.Close() }()

	resp, err := ht.CreateDecision(context.Background(), req)
	if err != nil {
		t.Fatalf("CreateDecision: %v", err)
	}
	if gotReq["execution_mode"] != "tree_prefill" {
		t.Fatalf("expected execution_mode=tree_prefill, got %v", gotReq["execution_mode"])
	}
	if gotReq["temperature"] != 0.7 {
		t.Fatalf("expected temperature=0.7, got %v", gotReq["temperature"])
	}
	qs := gotReq["questions"].(map[string]any)
	weirdQ := qs["q_weird_"].(map[string]any)
	if weirdQ["type"] != "choice" || weirdQ["include_none_of_above"] != true {
		t.Fatalf("expected choice with include_none_of_above=true, got %v", weirdQ)
	}
	bareNoul := qs["q_bare_noul"].(map[string]any)
	if bareNoul["type"] != "noul" {
		t.Fatalf("expected noul type, got %v", bareNoul)
	}
	if _, hasCrit := bareNoul["criteria"]; hasCrit {
		t.Fatalf("expected nil noul criteria omitted, got %v", bareNoul["criteria"])
	}
	if ans := resp.Answers["q/weird!"]; ans.Choice == nil || ans.Choice.Choice != "opt 🚀" {
		t.Fatalf("expected unmapped original option ID, got %+v", resp.Answers)
	}
}

func TestTextprotoAndStubby_EdgeCasesAndFakeBinary(t *testing.T) {
	// Proto3 omitted zero values: noul value=false when noul<0.5, score level=0 from probabilities.
	raw := `
answers {
  key: "q_noul_low"
  value {
    confidence: 0.75
    noul { noul: 0.25 }
  }
}
answers {
  key: "q_score_zero"
  value {
    confidence: 0.80
    score {
      score: 0.20
      probabilities { key: 0 value: 0.80 }
      probabilities { key: 1 value: 0.20 }
    }
  }
}
prompt_feedback { block_reason: BLOCK_REASON_UNSPECIFIED }
`
	parsed, err := ParseCreateDecisionTextproto(raw)
	if err != nil {
		t.Fatalf("ParseCreateDecisionTextproto edge: %v", err)
	}
	if parsed.PromptFeedback.IsBlocked() {
		t.Fatalf("BLOCK_REASON_UNSPECIFIED should not count as blocked")
	}
	na := parsed.Answers["q_noul_low"].Noul
	if na == nil || na.Value || na.FalseProbability != 0.75 {
		t.Fatalf("unexpected proto3 zero noul answer: %+v", na)
	}
	sa := parsed.Answers["q_score_zero"].Score
	if sa == nil || sa.MostLikelyLevel != 0 {
		t.Fatalf("unexpected proto3 zero score level: %+v", sa)
	}

	// Malformed textproto returns error cleanly.
	if _, err := ParseCreateDecisionTextproto(`answers { key: "broken" value { noul {`); err == nil {
		t.Fatalf("expected error on truncated textproto")
	}

	// Invalid quota bucket format returns error.
	if _, err := MarshalQuotaBucketExtensionTextproto("invalid-no-slash"); err == nil {
		t.Fatalf("expected error on invalid quota bucket")
	}

	// Validation errors for Choice (<2 options) and Score (empty level).
	if _, err := MarshalCreateDecisionTextproto(CreateDecisionRequest{
		Input: []Content{NewTextContent("ctx")},
		Questions: map[string]Question{
			"c1": {
				Instructions: []Content{NewTextContent("pick")},
				Choice:       &ChoiceQuestion{Criteria: map[string]string{"only": "one"}},
			},
		},
	}); err == nil {
		t.Fatalf("expected error on choice with <2 options")
	}
	if _, err := MarshalCreateDecisionTextproto(CreateDecisionRequest{
		Input: []Content{NewTextContent("ctx")},
		Questions: map[string]Question{
			"s1": {
				Instructions: []Content{NewTextContent("grade")},
				Score:        &ScoreQuestion{Criteria: []string{"good", "   "}},
			},
		},
	}); err == nil {
		t.Fatalf("expected error on empty score level")
	}

	// Execute StubbyTransport against an actual fake stubby executable script.
	tmpBinDir := t.TempDir()
	fakeStubby := tmpBinDir + "/stubby"
	script := `#!/bin/sh
cat >/dev/null
cat <<'EOF'
answers {
  key: "plan_sound"
  value {
    confidence: 0.90
    applicability: 1.0
    noul { value: true noul: 0.90 }
  }
}
usage { total_input_tokens: 77 total_output_tokens: 0 total_tokens: 77 }
EOF
`
	if err := os.WriteFile(fakeStubby, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake stubby: %v", err)
	}
	st := NewStubbyTransport(StubbyConfig{
		StubbyBin:   fakeStubby,
		Target:      "rpc://test-decisions-target",
		QuotaBucket: "test-team/test-quota-bucket",
	})
	defer func() { _ = st.Close() }()

	spec := BuildPlanLintPrompt(PlanLintInput{PipelineName: "p1", NodeCount: 2})
	resp, err := st.CreateDecision(context.Background(), spec.Request)
	if err != nil {
		t.Fatalf("fake stubby binary call failed: %v", err)
	}
	if resp.Usage == nil || resp.Usage.TotalInputTokens != 77 || !resp.Answers["plan_sound"].Noul.Value {
		t.Fatalf("unexpected fake stubby response: %+v", resp)
	}
}
