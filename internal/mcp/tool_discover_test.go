package mcp

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCrossPluginToolDiscoverAndDynamicProfile(t *testing.T) {
	schemaRoot := t.TempDir()
	writeSchema := func(server, name, body string) {
		t.Helper()
		dir := filepath.Join(schemaRoot, server)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name+".json"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	writeSchema("google_gmail_google_gmail", "search_threads", `{
		"name": "search_threads",
		"description": "Search unread Gmail email threads with a query string.",
		"parameters": {
			"type": "object",
			"properties": {
				"query": {"type": "string", "description": "Gmail search query"},
				"pageSize": {"type": "integer", "description": "Max threads"}
			},
			"required": ["query"]
		}
	}`)
	writeSchema("google_gmail_google_gmail", "send_message", `{
		"name": "send_message",
		"description": "Send an outbound Gmail email message directly.",
		"parameters": {
			"type": "object",
			"properties": {
				"to": {"type": "string", "description": "Recipient email"},
				"body": {"type": "string", "description": "Email body"}
			},
			"required": ["to", "body"]
		}
	}`)
	writeSchema("google_chat_google_chat", "send_message_markdown", `{
		"name": "send_message_markdown",
		"description": "Post a markdown message to a Google Chat space or DM.",
		"parameters": {
			"type": "object",
			"properties": {
				"space": {"type": "string", "description": "Target chat space"},
				"markdown": {"type": "string", "description": "Markdown text"}
			},
			"required": ["space", "markdown"]
		}
	}`)
	writeSchema("google_sheets_google_sheets", "update_values", `{
		"name": "update_values",
		"description": "Update cell values in a Google Sheets spreadsheet range.",
		"parameters": {
			"type": "object",
			"properties": {
				"spreadsheetId": {"type": "string", "description": "Spreadsheet ID"},
				"range": {"type": "string", "description": "A1 notation range"}
			},
			"required": ["spreadsheetId", "range"]
		}
	}`)
	if err := os.WriteFile(filepath.Join(schemaRoot, "google_sheets_google_sheets", "instructions.md"), []byte("# Sheets\nEditors write cell precision ranges; Drive reads.\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Cross-plugin email search intent discovers Gmail search_threads first and omits full schema by default.
	res, err := DiscoverTools([]string{schemaRoot}, "search unread email inbox threads", "all", nil, 5, false, false)
	if err != nil {
		t.Fatalf("DiscoverTools(email): %v", err)
	}
	if len(res.Matches) == 0 || res.Matches[0].ToolName != "search_threads" || res.Matches[0].ServerName != "google_gmail_google_gmail" {
		t.Fatalf("expected google_gmail/search_threads first, got %+v", res.Matches)
	}
	if res.Matches[0].InputSchema != nil {
		t.Fatalf("expected nil InputSchema when include_schema=false")
	}

	// 2. Verifier role must filter out mutating tools (send_message / nex_work_report) via Fari 2 policy!
	verRes, err := DiscoverTools([]string{schemaRoot}, "send email message and search inbox", "verifier", nil, 8, false, false)
	if err != nil {
		t.Fatalf("DiscoverTools(verifier): %v", err)
	}
	for _, m := range verRes.Matches {
		if m.ToolName == "send_message" || m.ToolName == "nex_work_report" {
			t.Fatalf("verifier discovery returned forbidden mutating tool %s", m.ToolName)
		}
	}

	// 3. include_schema=true attaches full JSON schema and server instructions hint.
	sheetRes, err := DiscoverTools([]string{schemaRoot}, "update spreadsheet cell values", "all", []string{"sheets"}, 3, true, false)
	if err != nil {
		t.Fatalf("DiscoverTools(sheets): %v", err)
	}
	if len(sheetRes.Matches) != 1 || sheetRes.Matches[0].ToolName != "update_values" {
		t.Fatalf("expected update_values match, got %+v", sheetRes.Matches)
	}
	if sheetRes.Matches[0].InputSchema == nil || !strings.Contains(sheetRes.Matches[0].ServerHint, "Editors write") {
		t.Fatalf("expected full schema and server hint, got %+v", sheetRes.Matches[0])
	}

	// 4. NECTERE_MCP_PROFILE=dynamic shrinks tools/list to 5 core tools and >75% smaller JSON payload.
	allJSON := ToolDefinitionsListJSONForProfile(MCPProfileAll)
	dynDefs := ToolDefinitionsForProfile(MCPProfileDynamic)
	dynJSON := ToolDefinitionsListJSONForProfile(MCPProfileDynamic)
	if len(dynDefs) != 5 {
		t.Fatalf("dynamic profile exposes %d tools, want 5", len(dynDefs))
	}
	if len(dynJSON)*4 >= len(allJSON) {
		t.Fatalf("expected dynamic profile JSON (%d B) to be <25%% of full catalog (%d B)", len(dynJSON), len(allJSON))
	}

	// 5. Executor dispatches nex_tool_discover cleanly even when e.Swarms == nil.
	t.Setenv(EnvMCPSchemaRoots, schemaRoot)
	tok := "discover-nil-swarms-token-32bytes"
	exec := &Executor{Token: tok}
	callRes := exec.Execute(context.Background(), "nex_tool_discover", map[string]any{
		"query":         "post markdown message to chat space",
		CallerConvField: "conv-standalone",
		CallerStepField: 1,
		CallerSigField:  SignCaller(tok, "conv-standalone", 1, "nex_tool_discover"),
	})
	if callRes.IsError || !strings.Contains(firstTextBlock(callRes.Content), "send_message_markdown") {
		t.Fatalf("standalone nex_tool_discover failed: IsError=%t text=%q", callRes.IsError, firstTextBlock(callRes.Content))
	}
}
