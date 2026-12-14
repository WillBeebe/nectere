package lsclient

import (
	"context"
	"net/http"
	"testing"
)

func TestClient_SafeStepGateParallelMutatingAndPlannerReset(t *testing.T) {
	cases := []struct {
		name               string
		steps              []map[string]any
		wantActiveMutating bool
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
					st.ReportingWork == tc.wantReporting &&
					st.ContractToolCalled == tc.wantContract,
				"got active=%v reporting=%v contract=%v; want active=%v reporting=%v contract=%v",
				st.ActiveMutatingTool, st.ReportingWork, st.ContractToolCalled,
				tc.wantActiveMutating, tc.wantReporting, tc.wantContract,
			)
		})
	}
}
