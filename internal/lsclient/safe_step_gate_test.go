package lsclient

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func TestClient_SafeStepGateParallelMutatingAndPlannerReset(t *testing.T) {
	cases := []struct {
		name               string
		steps              []map[string]any
		wantActiveMutating bool
		wantActivePlanner  bool
		wantReporting      bool
		wantContract       bool
	}{
		{
			name: "parallel_edit_running_read_running",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_WRITE_TO_FILE", "status": "CORTEX_STEP_STATUS_RUNNING", "writeToFile": map[string]any{"targetFile": "a.go"}},
				{"type": "CORTEX_STEP_TYPE_VIEW_FILE", "status": "CORTEX_STEP_STATUS_RUNNING", "viewFile": map[string]any{"absolutePath": "/repo/b.go"}},
			},
			wantActiveMutating: true,
		},
		{
			name: "parallel_edit_running_read_done",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_REPLACE_FILE_CONTENT", "status": "CORTEX_STEP_STATUS_RUNNING", "replaceFileContent": map[string]any{"targetFile": "a.go"}},
				{"type": "CORTEX_STEP_TYPE_GREP_SEARCH", "status": "CORTEX_STEP_STATUS_DONE", "grepSearch": map[string]any{"query": "ActiveMutatingTool"}},
			},
			wantActiveMutating: true,
		},
		{
			name: "parallel_mcp_mutating_running_read_running",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_MCP_TOOL", "status": "CORTEX_STEP_STATUS_RUNNING", "mcpTool": map[string]any{"toolName": "nex_blackboard_put"}},
				{"type": "CORTEX_STEP_TYPE_VIEW_FILE", "status": "CORTEX_STEP_STATUS_RUNNING"},
			},
			wantActiveMutating: true,
			wantContract:       true,
		},
		{
			name: "edit_running_superseded_by_done_planner",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_WRITE_TO_FILE", "status": "CORTEX_STEP_STATUS_RUNNING"},
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_DONE", "plannerResponse": map[string]any{"response": "done"}},
			},
			wantActiveMutating: false,
		},
		{
			name: "edit_running_not_superseded_by_running_planner",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_WRITE_TO_FILE", "status": "CORTEX_STEP_STATUS_RUNNING"},
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_RUNNING", "plannerResponse": map[string]any{"response": "streaming"}},
			},
			wantActiveMutating: true,
			wantActivePlanner:  true,
		},
		{
			name: "edit_running_done_planner_then_command_running",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_WRITE_TO_FILE", "status": "CORTEX_STEP_STATUS_RUNNING"},
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_DONE", "plannerResponse": map[string]any{"response": "running tests"}},
				{"type": "CORTEX_STEP_TYPE_RUN_COMMAND", "status": "CORTEX_STEP_STATUS_RUNNING", "runCommand": map[string]any{"commandLine": "go test ./..."}},
			},
			wantActiveMutating: true,
		},
		{
			name: "edit_done_read_running",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_WRITE_TO_FILE", "status": "CORTEX_STEP_STATUS_DONE"},
				{"type": "CORTEX_STEP_TYPE_VIEW_FILE", "status": "CORTEX_STEP_STATUS_RUNNING"},
			},
			wantActiveMutating: false,
		},
		{
			name: "reporting_work_false_on_plaintext_planner_response",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_DONE", "plannerResponse": map[string]any{"response": "Next I will submit via nex_work_report."}},
			},
			wantActiveMutating: false,
			wantReporting:      false,
		},
		{
			name: "reporting_work_true_on_planner_tool_call_nex_work_report",
			steps: []map[string]any{
				{
					"type":   "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
					"status": "CORTEX_STEP_STATUS_DONE",
					"plannerResponse": map[string]any{
						"response": "",
						"toolCalls": []any{
							map[string]any{"name": "nex_work_report", "argumentsJson": "{}"},
						},
					},
				},
			},
			wantActiveMutating: false,
			wantReporting:      true,
		},
		{
			name: "reporting_work_true_on_planner_wrapped_call_mcp_tool_nex_work_report",
			steps: []map[string]any{
				{
					"type":   "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
					"status": "CORTEX_STEP_STATUS_DONE",
					"plannerResponse": map[string]any{
						"toolCalls": []any{
							map[string]any{
								"name":          "call_mcp_tool",
								"argumentsJson": `{"ToolName":"nex_work_report","Arguments":{"task_name":"t1"}}`,
							},
						},
					},
				},
			},
			wantActiveMutating: false,
			wantReporting:      true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newMockLS(t, map[string]http.HandlerFunc{
				"GetCascadeTrajectory": rpcJSON(map[string]any{
					"status":        "CASCADE_RUN_STATUS_RUNNING",
					"numTotalSteps": len(tc.steps),
					"trajectory":    map[string]any{"trajectoryId": "traj-safe-gate", "steps": tc.steps},
				}),
				"GetCascadeTrajectoryGeneratorMetadata": rpcJSON(map[string]any{"generatorMetadata": []any{}}),
			})
			st, err := New(srv.URL, "csrf").GetCascadeSessionState(context.Background(), "conv-safe-gate")
			reqOK(t, err)
			reqTrue(t,
				st.ActiveMutatingTool == tc.wantActiveMutating &&
					st.ActivePlannerResponse == tc.wantActivePlanner &&
					st.ReportingWork == tc.wantReporting &&
					st.ContractToolCalled == tc.wantContract,
				"got active=%v planner=%v reporting=%v contract=%v; want active=%v planner=%v reporting=%v contract=%v",
				st.ActiveMutatingTool, st.ActivePlannerResponse, st.ReportingWork, st.ContractToolCalled,
				tc.wantActiveMutating, tc.wantActivePlanner, tc.wantReporting, tc.wantContract,
			)
		})
	}
}

func TestClient_ActivePlannerResponse(t *testing.T) {
	cases := []struct {
		name               string
		cascadeStatus      string
		steps              []map[string]any
		wantActivePlanner  bool
		wantActiveMutating bool
	}{
		{
			name:          "active_generating_planner_response",
			cascadeStatus: "CASCADE_RUN_STATUS_RUNNING",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_USER_INPUT", "status": "CORTEX_STEP_STATUS_DONE"},
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_GENERATING"},
			},
			wantActivePlanner: true,
		},
		{
			name:          "active_running_planner_response",
			cascadeStatus: "CASCADE_RUN_STATUS_RUNNING",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_RUNNING"},
			},
			wantActivePlanner: true,
		},
		{
			name:          "active_pending_planner_response",
			cascadeStatus: "CASCADE_RUN_STATUS_RUNNING",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_PENDING"},
			},
			wantActivePlanner: true,
		},
		{
			name:          "active_in_progress_planner_response",
			cascadeStatus: "CASCADE_RUN_STATUS_RUNNING",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_IN_PROGRESS"},
			},
			wantActivePlanner: true,
		},
		{
			name:          "active_hyphenated_in_progress_planner_response",
			cascadeStatus: "CASCADE_RUN_STATUS_RUNNING",
			steps: []map[string]any{
				{"type": "PLANNER_RESPONSE", "status": "in-progress"},
			},
			wantActivePlanner: true,
		},
		{
			name:          "active_status_and_type_containing_planner_response",
			cascadeStatus: "CASCADE_RUN_STATUS_RUNNING",
			steps: []map[string]any{
				{"type": "CUSTOM_PLANNER_RESPONSE_STREAM", "status": "CORTEX_STEP_STATUS_ACTIVE"},
			},
			wantActivePlanner: true,
		},
		{
			name:          "inactive_status_not_treated_as_active",
			cascadeStatus: "CASCADE_RUN_STATUS_IDLE",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_INACTIVE"},
			},
			wantActivePlanner: false,
		},
		{
			name:          "done_planner_with_running_readonly_tool",
			cascadeStatus: "CASCADE_RUN_STATUS_RUNNING",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_USER_INPUT", "status": "CORTEX_STEP_STATUS_DONE"},
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_DONE"},
				{"type": "CORTEX_STEP_TYPE_VIEW_FILE", "status": "CORTEX_STEP_STATUS_RUNNING", "viewFile": map[string]any{"absolutePath": "/repo/a.go"}},
			},
			wantActivePlanner:  false,
			wantActiveMutating: false,
		},
		{
			name:          "done_planner_with_running_mutating_tool",
			cascadeStatus: "CASCADE_RUN_STATUS_RUNNING",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_USER_INPUT", "status": "CORTEX_STEP_STATUS_DONE"},
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_DONE"},
				{"type": "CORTEX_STEP_TYPE_WRITE_TO_FILE", "status": "CORTEX_STEP_STATUS_RUNNING", "writeToFile": map[string]any{"targetFile": "a.go"}},
			},
			wantActivePlanner:  false,
			wantActiveMutating: true,
		},
		{
			name:          "idle_with_done_planner_response",
			cascadeStatus: "CASCADE_RUN_STATUS_IDLE",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_USER_INPUT", "status": "CORTEX_STEP_STATUS_DONE"},
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_DONE", "plannerResponse": map[string]any{"response": "done"}},
			},
			wantActivePlanner:  false,
			wantActiveMutating: false,
		},
		{
			name:          "idle_empty_trajectory",
			cascadeStatus: "CASCADE_RUN_STATUS_IDLE",
			steps:         nil,
		},
		{
			name:          "canceled_and_error_planner_responses",
			cascadeStatus: "CASCADE_RUN_STATUS_IDLE",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_CANCELED"},
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_ERROR"},
			},
			wantActivePlanner: false,
		},
		{
			name:          "earlier_done_later_generating_planner",
			cascadeStatus: "CASCADE_RUN_STATUS_RUNNING",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_DONE"},
				{"type": "CORTEX_STEP_TYPE_VIEW_FILE", "status": "CORTEX_STEP_STATUS_DONE"},
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_GENERATING"},
			},
			wantActivePlanner: true,
		},
		{
			name:          "earlier_active_planner_with_later_done_planner",
			cascadeStatus: "CASCADE_RUN_STATUS_RUNNING",
			steps: []map[string]any{
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_RUNNING"},
				{"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_DONE"},
			},
			wantActivePlanner: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newMockLS(t, map[string]http.HandlerFunc{
				"GetCascadeTrajectory": rpcJSON(map[string]any{
					"status":        tc.cascadeStatus,
					"numTotalSteps": len(tc.steps),
					"trajectory":    map[string]any{"trajectoryId": "traj-planner", "steps": tc.steps},
				}),
				"GetCascadeTrajectoryGeneratorMetadata": rpcJSON(map[string]any{"generatorMetadata": []any{}}),
			})
			st, err := New(srv.URL, "csrf").GetCascadeSessionState(context.Background(), "conv-planner")
			reqOK(t, err)
			reqTrue(t,
				st.ActivePlannerResponse == tc.wantActivePlanner && st.ActiveMutatingTool == tc.wantActiveMutating,
				"got ActivePlannerResponse=%v ActiveMutatingTool=%v; want ActivePlannerResponse=%v ActiveMutatingTool=%v",
				st.ActivePlannerResponse, st.ActiveMutatingTool, tc.wantActivePlanner, tc.wantActiveMutating,
			)
		})
	}

	// Nil trajectory response and JSON omitempty round-trip.
	nilState := buildSessionState("conv-nil", nil)
	reqTrue(t, !nilState.ActivePlannerResponse, "nil response must leave ActivePlannerResponse=false")

	rawFalse, err := json.Marshal(SessionState{CascadeID: "conv-json"})
	reqOK(t, err)
	reqTrue(t, !strings.Contains(string(rawFalse), "active_planner_response"), "expected active_planner_response omitted when false: %s", rawFalse)

	rawTrue, err := json.Marshal(SessionState{CascadeID: "conv-json", ActivePlannerResponse: true})
	reqOK(t, err)
	reqTrue(t, strings.Contains(string(rawTrue), `"active_planner_response":true`), "expected active_planner_response serialized when true: %s", rawTrue)
}
