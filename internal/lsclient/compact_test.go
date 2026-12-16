package lsclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSendUserCascadeMessage_CompactModesAndPrefixGuard(t *testing.T) {
	var sentBodies []map[string]any
	slashHits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "GetSlashCommands"):
			slashHits++
			_ = json.NewEncoder(w).Encode(map[string]any{
				"commands": []map[string]any{
					{"name": "compact", "type": "SLASH_COMMAND_TYPE_SYSTEM", "icon": "collapse_all"},
				},
			})
		case strings.HasSuffix(r.URL.Path, "SendUserCascadeMessage"):
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode body: %v", err)
			}
			sentBodies = append(sentBodies, body)
			_, _ = w.Write([]byte(`{}`))
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "tok")
	ctx := context.Background()

	// 1. CompactOnly via explicit flag + empty prompt -> single slashCommand item, no trailing text.
	if err := c.SendUserCascadeMessage(ctx, SendMessageParams{
		CascadeID: "cid-1",
		Compact:   true,
	}); err != nil {
		t.Fatalf("CompactOnly failed: %v", err)
	}
	// 2. CompactThenContinue via flag + prompt -> slashCommand first, text second.
	if err := c.SendUserCascadeMessage(ctx, SendMessageParams{
		CascadeID: "cid-1",
		Compact:   true,
		Prompt:    "Resume task t1",
	}); err != nil {
		t.Fatalf("CompactThenContinue failed: %v", err)
	}
	// 3. Leading "/compact " prefix -> stripped and encoded as slashCommand + text.
	if err := c.SendUserCascadeMessage(ctx, SendMessageParams{
		CascadeID: "cid-1",
		Prompt:    "/compact   keep only failing test",
	}); err != nil {
		t.Fatalf("leading /compact failed: %v", err)
	}
	// 4. Similar prefix "/compact-foo" -> NOT treated as compaction directive.
	if err := c.SendUserCascadeMessage(ctx, SendMessageParams{
		CascadeID: "cid-1",
		Prompt:    "/compact-foo bar",
	}); err != nil {
		t.Fatalf("/compact-foo failed: %v", err)
	}
	// 5. Non-leading "/compact" -> NOT treated as compaction directive.
	if err := c.SendUserCascadeMessage(ctx, SendMessageParams{
		CascadeID: "cid-1",
		Prompt:    "please mention /compact later",
	}); err != nil {
		t.Fatalf("mid-text /compact failed: %v", err)
	}

	if slashHits != 1 {
		t.Fatalf("expected GetSlashCommands cached to 1 call, got %d", slashHits)
	}
	if len(sentBodies) != 5 {
		t.Fatalf("expected 5 sends, got %d", len(sentBodies))
	}

	itemsAt := func(i int) []map[string]any {
		raw, _ := sentBodies[i]["items"].([]any)
		out := make([]map[string]any, 0, len(raw))
		for _, el := range raw {
			m, _ := el.(map[string]any)
			out = append(out, m)
		}
		return out
	}
	assertFirstCompact := func(i int) {
		t.Helper()
		its := itemsAt(i)
		if len(its) == 0 {
			t.Fatalf("send %d: empty items", i)
		}
		item, _ := its[0]["item"].(map[string]any)
		sc, _ := item["slashCommand"].(map[string]any)
		info, _ := sc["info"].(map[string]any)
		if info["name"] != "compact" {
			t.Fatalf("send %d: expected first item slashCommand compact, got %#v", i, its[0])
		}
	}

	assertFirstCompact(0)
	if len(itemsAt(0)) != 1 {
		t.Fatalf("CompactOnly must emit exactly 1 item, got %#v", itemsAt(0))
	}
	assertFirstCompact(1)
	if its := itemsAt(1); len(its) != 2 || strings.TrimSpace(its[1]["text"].(string)) != "Resume task t1" {
		t.Fatalf("CompactThenContinue mismatch: %#v", its)
	}
	assertFirstCompact(2)
	if its := itemsAt(2); len(its) != 2 || strings.TrimSpace(its[1]["text"].(string)) != "keep only failing test" {
		t.Fatalf("leading /compact mismatch: %#v", its)
	}
	for _, idx := range []int{3, 4} {
		its := itemsAt(idx)
		if len(its) != 1 || its[0]["item"] != nil {
			t.Fatalf("send %d must remain plain text, got %#v", idx, its)
		}
	}
}

func TestGetCascadeTokenUsage_LastCallContextAndCheckpointState(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "GetCascadeTrajectoryGeneratorMetadata"):
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			if int(req["generator_metadata_offset"].(float64)) > 0 {
				_, _ = w.Write([]byte(`{"generatorMetadata":[]}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"generatorMetadata": []map[string]any{
					{"chatModel": map[string]any{"usage": map[string]any{
						"inputTokens": 10000, "cacheReadTokens": 200000, "cacheWriteTokens": 5000, "outputTokens": 1200,
					}}},
					// Simulated post-compaction smaller context call.
					{"chatModel": map[string]any{"usage": map[string]any{
						"inputTokens": 2000, "cacheReadTokens": 18000, "cacheWriteTokens": 4000, "outputTokens": 600,
					}}},
				},
			})
		case strings.HasSuffix(r.URL.Path, "GetCascadeTrajectory"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":        "CASCADE_RUN_STATUS_RUNNING",
				"numTotalSteps": 6,
				"trajectory": map[string]any{
					"trajectoryId": "traj-1",
					"steps": []map[string]any{
						{"type": "CORTEX_STEP_TYPE_USER_INPUT", "status": "CORTEX_STEP_STATUS_DONE"},
						{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_DONE"},
						{"type": "CORTEX_STEP_TYPE_CHECKPOINT", "status": "CORTEX_STEP_STATUS_DONE"},
						{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_DONE"},
						{"type": "CORTEX_STEP_TYPE_CHECKPOINT", "status": "CORTEX_STEP_STATUS_DONE"},
						{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_DONE"},
					},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "tok")
	ss, err := c.GetCascadeSessionState(context.Background(), "cid-1")
	if err != nil {
		t.Fatalf("GetCascadeSessionState: %v", err)
	}
	if ss.CheckpointCount != 2 || ss.LastCheckpointStep != 4 || ss.StepsSinceCheckpoint != 1 {
		t.Fatalf("checkpoint tracking mismatch: count=%d last=%d since=%d", ss.CheckpointCount, ss.LastCheckpointStep, ss.StepsSinceCheckpoint)
	}
	if ss.Usage == nil {
		t.Fatal("expected non-nil Usage")
	}
	if ss.Usage.ModelCalls != 2 || ss.Usage.CacheReadTokens != 218000 {
		t.Fatalf("cumulative usage mismatch: %+v", ss.Usage)
	}
	if ss.Usage.LastCallContextTokens != 24000 || ss.Usage.LastCallCacheReadTokens != 18000 || ss.Usage.LastCallCacheWriteTokens != 4000 {
		t.Fatalf("last-call usage mismatch: %+v", ss.Usage)
	}
}

func TestSendUserCascadeMessage_CheckpointConfig(t *testing.T) {
	var sentBodies []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "GetSlashCommands"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"commands": []map[string]any{
					{"name": "compact", "type": "SLASH_COMMAND_TYPE_SYSTEM", "icon": "collapse_all"},
				},
			})
		case strings.HasSuffix(r.URL.Path, "SendUserCascadeMessage"):
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode body: %v", err)
			}
			sentBodies = append(sentBodies, body)
			_, _ = w.Write([]byte(`{}`))
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "tok")
	ctx := context.Background()
	boolPtr := func(b bool) *bool { return &b }

	cases := []struct {
		name   string
		params SendMessageParams
		check  func(t *testing.T, body map[string]any)
	}{
		{
			name:   "none_omits_cascadeConfig",
			params: SendMessageParams{CascadeID: "cid-1", Prompt: "hello"},
			check: func(t *testing.T, body map[string]any) {
				if _, ok := body["cascadeConfig"]; ok {
					t.Fatalf("expected cascadeConfig omitted, got %#v", body["cascadeConfig"])
				}
			},
		},
		{
			name:   "whitespace_checkpoint_model_omits_cascadeConfig",
			params: SendMessageParams{CascadeID: "cid-1", Prompt: "hello", CheckpointModel: "   "},
			check: func(t *testing.T, body map[string]any) {
				if _, ok := body["cascadeConfig"]; ok {
					t.Fatalf("expected cascadeConfig omitted for whitespace CheckpointModel, got %#v", body["cascadeConfig"])
				}
			},
		},
		{
			name:   "checkpoint_model_alone",
			params: SendMessageParams{CascadeID: "cid-1", Prompt: "run step", CheckpointModel: "MODEL_FLASH_LITE"},
			check: func(t *testing.T, body map[string]any) {
				cc, _ := body["cascadeConfig"].(map[string]any)
				if cc == nil {
					t.Fatalf("missing cascadeConfig: %#v", body)
				}
				if _, hasPlanner := cc["plannerConfig"]; hasPlanner {
					t.Fatalf("unexpected plannerConfig when PlanModel empty: %#v", cc)
				}
				ck, _ := cc["checkpointConfig"].(map[string]any)
				if ck["checkpointModel"] != "MODEL_FLASH_LITE" {
					t.Fatalf("checkpointModel mismatch: %#v", ck)
				}
				if useLast, ok := ck["useLastPlannerModel"].(bool); !ok || useLast {
					t.Fatalf("expected useLastPlannerModel=false, got %#v", ck)
				}
			},
		},
		{
			name: "checkpoint_model_and_plan_model",
			params: SendMessageParams{
				CascadeID:       "cid-1",
				Prompt:          "resume",
				PlanModel:       "MODEL_PRO",
				CheckpointModel: "MODEL_FLASH_NEXT",
			},
			check: func(t *testing.T, body map[string]any) {
				cc, _ := body["cascadeConfig"].(map[string]any)
				pc, _ := cc["plannerConfig"].(map[string]any)
				ck, _ := cc["checkpointConfig"].(map[string]any)
				if pc["planModel"] != "MODEL_PRO" {
					t.Fatalf("planModel mismatch: %#v", cc)
				}
				if ck["checkpointModel"] != "MODEL_FLASH_NEXT" {
					t.Fatalf("checkpointModel mismatch: %#v", ck)
				}
				if useLast, ok := ck["useLastPlannerModel"].(bool); !ok || useLast {
					t.Fatalf("expected useLastPlannerModel=false, got %#v", ck)
				}
			},
		},
		{
			name: "compact_and_checkpoint_model",
			params: SendMessageParams{
				CascadeID:       "cid-1",
				Compact:         true,
				Prompt:          "continue work",
				PlanModel:       "MODEL_PRO",
				CheckpointModel: "MODEL_FLASH_LITE",
			},
			check: func(t *testing.T, body map[string]any) {
				items, _ := body["items"].([]any)
				if len(items) != 2 {
					t.Fatalf("expected compact + text items, got %#v", items)
				}
				first, _ := items[0].(map[string]any)
				item, _ := first["item"].(map[string]any)
				sc, _ := item["slashCommand"].(map[string]any)
				info, _ := sc["info"].(map[string]any)
				if info["name"] != "compact" {
					t.Fatalf("expected leading /compact item, got %#v", items[0])
				}
				cc, _ := body["cascadeConfig"].(map[string]any)
				pc, _ := cc["plannerConfig"].(map[string]any)
				ck, _ := cc["checkpointConfig"].(map[string]any)
				if pc["planModel"] != "MODEL_PRO" || ck["checkpointModel"] != "MODEL_FLASH_LITE" {
					t.Fatalf("unexpected cascadeConfig: %#v", cc)
				}
				if useLast, ok := ck["useLastPlannerModel"].(bool); !ok || useLast {
					t.Fatalf("expected useLastPlannerModel=false, got %#v", ck)
				}
			},
		},
		{
			name: "explicit_use_last_planner_true_without_model",
			params: SendMessageParams{
				CascadeID:                "cid-1",
				Prompt:                   "hi",
				CheckpointUseLastPlanner: boolPtr(true),
			},
			check: func(t *testing.T, body map[string]any) {
				cc, _ := body["cascadeConfig"].(map[string]any)
				ck, _ := cc["checkpointConfig"].(map[string]any)
				if _, hasModel := ck["checkpointModel"]; hasModel {
					t.Fatalf("unexpected checkpointModel key: %#v", ck)
				}
				if useLast, ok := ck["useLastPlannerModel"].(bool); !ok || !useLast {
					t.Fatalf("expected useLastPlannerModel=true, got %#v", ck)
				}
			},
		},
		{
			name: "explicit_use_last_planner_false_without_model",
			params: SendMessageParams{
				CascadeID:                "cid-1",
				Prompt:                   "hi",
				CheckpointUseLastPlanner: boolPtr(false),
			},
			check: func(t *testing.T, body map[string]any) {
				cc, _ := body["cascadeConfig"].(map[string]any)
				ck, _ := cc["checkpointConfig"].(map[string]any)
				if _, hasModel := ck["checkpointModel"]; hasModel {
					t.Fatalf("unexpected checkpointModel key: %#v", ck)
				}
				if useLast, ok := ck["useLastPlannerModel"].(bool); !ok || useLast {
					t.Fatalf("expected useLastPlannerModel=false, got %#v", ck)
				}
			},
		},
		{
			name: "explicit_use_last_planner_overrides_default_when_model_set",
			params: SendMessageParams{
				CascadeID:                "cid-1",
				Prompt:                   "hi",
				CheckpointModel:          "MODEL_FLASH_LITE",
				CheckpointUseLastPlanner: boolPtr(true),
			},
			check: func(t *testing.T, body map[string]any) {
				cc, _ := body["cascadeConfig"].(map[string]any)
				ck, _ := cc["checkpointConfig"].(map[string]any)
				if ck["checkpointModel"] != "MODEL_FLASH_LITE" {
					t.Fatalf("checkpointModel mismatch: %#v", ck)
				}
				if useLast, ok := ck["useLastPlannerModel"].(bool); !ok || !useLast {
					t.Fatalf("expected explicit useLastPlannerModel=true, got %#v", ck)
				}
			},
		},
	}

	for i, tc := range cases {
		if err := c.SendUserCascadeMessage(ctx, tc.params); err != nil {
			t.Fatalf("%s: SendUserCascadeMessage: %v", tc.name, err)
		}
		if len(sentBodies) != i+1 {
			t.Fatalf("%s: expected %d sends, got %d", tc.name, i+1, len(sentBodies))
		}
		t.Run(tc.name, func(t *testing.T) {
			tc.check(t, sentBodies[i])
		})
	}
}
