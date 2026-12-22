package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	_ "modernc.org/sqlite"
)

type recordedHookInvocation struct {
	Event   string         `json:"event"`
	Payload map[string]any `json:"payload"`
}

type jsPluginRunResult struct {
	MCPRegistered       bool                     `json:"mcp_registered"`
	WorkerMCPRegistered bool                     `json:"worker_mcp_registered"`
	PreToolUpdated      map[string]any           `json:"pre_tool_updated"`
	PreToolDenyErr      string                   `json:"pre_tool_deny_err"`
	PostToolEditResult  string                   `json:"post_tool_edit_result"`
	SystemContextCount  int                      `json:"system_context_count"`
	Prompts             []map[string]any         `json:"prompts"`
	HookCalls           []recordedHookInvocation `json:"hook_calls"`
	WorkerHookCalls     []recordedHookInvocation `json:"worker_hook_calls"`
	CleanupError        string                   `json:"cleanup_error"`
}

// stripOpenCodePluginTypes removes TypeScript-only syntax from the generated
// buildOpenCodePluginTS() module so a standard ES2023+ JS engine (gjs/node/bun)
// can execute the exact generated runtime logic directly in tests.
func stripOpenCodePluginTypes(ts string) string {
	lines := strings.Split(ts, "\n")
	var out []string
	skipInterface := false
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "import ") {
			continue
		}
		if strings.HasPrefix(trimmed, "type UnknownRecord =") {
			continue
		}
		if strings.HasPrefix(trimmed, "interface ") {
			skipInterface = true
			continue
		}
		if skipInterface {
			if trimmed == "}" {
				skipInterface = false
			}
			continue
		}
		if trimmed == "export default NecterePlugin;" {
			continue
		}
		out = append(out, line)
	}
	js := strings.Join(out, "\n")

	// Strip TypeScript generic instantiations, type assertions, and parameter/return types.
	replacements := []struct {
		old string
		new string
	}{
		{"import.meta.url", "PLUGIN_META_URL"},
		{"export default Plugin.define({", "const NecterePlugin = Plugin.define({"},
		{"const NecterePlugin: Plugin =", "const NecterePlugin ="},
		{"function isRecord(val: unknown): val is UnknownRecord {", "function isRecord(val) {"},
		{"new Map<string, SessionState>()", "new Map()"},
		{"new Map<string, UnknownRecord>()", "new Map()"},
		{"new Set<string>()", "new Set()"},
		{"const parts: string[] = [];", "const parts = [];"},
		{"const paths: string[] = [];", "const paths = [];"},
		{"const next: UnknownRecord = { ...result };", "const next = { ...result };"},
		{"const payload: UnknownRecord = {", "const payload = {"},
		{"return parsed as HookResponse;", "return parsed;"},
		{"const client = ctx as unknown as PluginClient;", "const client = ctx;"},
		{"const input = event.input as UnknownRecord;", "const input = event.input;"},
		{"(event.system as unknown[]).push", "(event.system).push"},
		{`hookEvent: "session-error" | "message-aborted",`, "hookEvent,"},
		{"rawErr?: unknown,", "rawErr,"},
		{"fallback?: unknown", "fallback"},
	}
	for _, r := range replacements {
		js = strings.ReplaceAll(js, r.old, r.new)
	}

	// Remove remaining parameter and return type annotations on function signatures.
	typeAnnotRe := regexp.MustCompile(`\b([A-Za-z_][A-Za-z0-9_]*)\s*:\s*(?:string\[\]|string|boolean|unknown|UnknownRecord|PluginClient|SessionState|HookResponse)\b`)
	js = typeAnnotRe.ReplaceAllString(js, "$1")
	retAnnotRe := regexp.MustCompile(`\)\s*:\s*(?:Promise<void>|void|string\[\]|string|boolean|unknown|UnknownRecord|SessionState|HookResponse)\s*\{`)
	js = retAnnotRe.ReplaceAllString(js, ") {")
	return js
}

func findJSRuntime() (bin string, args []string, ok bool) {
	if p, err := exec.LookPath("node"); err == nil {
		return p, nil, true
	}
	if p, err := exec.LookPath("bun"); err == nil {
		return p, nil, true
	}
	if p, err := exec.LookPath("gjs"); err == nil {
		return p, nil, true
	}
	return "", nil, false
}

func executeGeneratedOpenCodePluginJS(t *testing.T, ts string) (jsPluginRunResult, bool) {
	t.Helper()
	jsBin, jsArgs, ok := findJSRuntime()
	if !ok {
		return jsPluginRunResult{}, false
	}
	bodyJS := stripOpenCodePluginTypes(ts)

	harness := `
const PLUGIN_META_URL = "file:///workspace/opencode/plugins/nectere.ts";
const Plugin = { define: (p) => p };
const __env = { OPENCODE_NECTERE_ROOT: "/workspace/opencode", NECTERE_WORKER_BEARER: "" };
const process = { env: __env };
function fileURLToPath(u) { return u.replace(/^file:\/\//, ""); }
function realpathSync(p) { return p; }
function dirname(p) { return p.replace(/\/[^/]+$/, ""); }
function resolve(...parts) {
  let acc = "";
  for (const part of parts) {
    if (!part) continue;
    if (part.startsWith("/")) { acc = part; continue; }
    acc = acc.replace(/\/+$/, "") + "/" + part;
  }
  const segs = [];
  for (const s of acc.split("/")) {
    if (!s || s === ".") continue;
    if (s === "..") segs.pop();
    else segs.push(s);
  }
  return "/" + segs.join("/");
}
function existsSync(p) { return Boolean(p); }

if (typeof AbortController === "undefined") {
  globalThis.AbortController = class {
    constructor() { this.signal = { aborted: false }; }
    abort() { this.signal.aborted = true; }
  };
}

let __activeCalls = [];
let __stopCallCount = 0;
function spawnSync(bin, args, opts) {
  const event = args[args.length - 1];
  const payload = JSON.parse(opts.input || "{}");
  __activeCalls.push({ event, payload });
  if (event === "pre-tool-use") {
    if (payload.tool_input && payload.tool_input.deny_me) {
      return { status: 0, stdout: JSON.stringify({ decision: "deny", reason: "policy denied" }), stderr: "" };
    }
    return {
      status: 0,
      stdout: JSON.stringify({
        decision: "allow",
        updatedInput: { _caller_conv_id: payload.session_id, _caller_sig: "sig-unchanged" },
      }),
      stderr: "",
    };
  }
  if (event === "post-tool-use") {
    return { status: 0, stdout: JSON.stringify({ additionalContext: "advisory-note" }), stderr: "" };
  }
  if (event === "session-start") {
    return { status: 0, stdout: JSON.stringify({ additionalContext: "session-ctx" }), stderr: "" };
  }
  if (event === "pre-invocation") {
    return { status: 0, stdout: JSON.stringify({ additionalContext: "turn-ctx" }), stderr: "" };
  }
  if (event === "stop") {
    __stopCallCount += 1;
    if (__stopCallCount === 1) {
      return { status: 0, stdout: JSON.stringify({ decision: "block", reason: "Finish active task" }), stderr: "" };
    }
    return { status: 0, stdout: "{}", stderr: "" };
  }
  return { status: 0, stdout: "{}", stderr: "" };
}

` + bodyJS + `

function createFakeClient() {
  const toolHooks = new Map();
  const sessionHooks = new Map();
  const mcpServers = new Map();
  const prompts = [];
  const queue = [];
  let waiter = null;
  let done = false;

  const client = {
    location: { directory: "/workspace/demo", project: { directory: "/workspace/demo" } },
    mcp: {
      async transform(cb) {
        cb({
          get: (k) => mcpServers.get(k),
          set: (k, v) => mcpServers.set(k, v),
        });
      },
    },
    tool: {
      async hook(name, cb) { toolHooks.set(name, cb); },
    },
    session: {
      async hook(name, cb) { sessionHooks.set(name, cb); },
      async prompt(input) { prompts.push(input); },
    },
    event: {
      subscribe(opts) {
        return {
          [Symbol.asyncIterator]() {
            return {
              next() {
                if (opts && opts.signal && opts.signal.aborted) {
                  return Promise.resolve({ done: true, value: undefined });
                }
                if (queue.length > 0) {
                  return Promise.resolve({ done: false, value: queue.shift() });
                }
                if (done) {
                  return Promise.resolve({ done: true, value: undefined });
                }
                return new Promise((res) => { waiter = res; });
              },
            };
          },
        };
      },
    },
  };

  function pushEvent(ev) {
    if (waiter) {
      const w = waiter;
      waiter = null;
      w({ done: false, value: ev });
    } else {
      queue.push(ev);
    }
  }
  function finishEvents() {
    done = true;
    if (waiter) {
      const w = waiter;
      waiter = null;
      w({ done: true, value: undefined });
    }
  }
  async function flushMicrotasks() {
    for (let i = 0; i < 12; i++) {
      await Promise.resolve();
    }
  }
  return { client, toolHooks, sessionHooks, mcpServers, prompts, pushEvent, finishEvents, flushMicrotasks };
}

async function runAll() {
  const out = {
    mcp_registered: false,
    worker_mcp_registered: false,
    pre_tool_updated: null,
    pre_tool_deny_err: "",
    post_tool_edit_result: "",
    system_context_count: 0,
    prompts: [],
    hook_calls: [],
    worker_hook_calls: [],
    cleanup_error: "",
  };

  // --- Interactive session (NECTERE_WORKER_BEARER unset) ---
  __env.NECTERE_WORKER_BEARER = "";
  __activeCalls = out.hook_calls;
  __stopCallCount = 0;
  const f1 = createFakeClient();
  const cleanup1 = await NecterePlugin.setup(f1.client);
  out.mcp_registered = f1.mcpServers.has("nectere");

  const sid = "oc-sess-live-1";
  f1.pushEvent({ type: "session.created", properties: { info: { id: sid, parentID: "oc-parent-1" } } });
  await f1.flushMicrotasks();

  // Turn 1: context -> pre-tool-use (allow + deny) -> post-tool-use (edit + read skip) -> tool errors -> session.error + duplicates -> idle suppressed.
  const ctxEv1 = { sessionID: sid, system: [] };
  await f1.sessionHooks.get("context")(ctxEv1);
  out.system_context_count = ctxEv1.system.length;

  // Unchanged auth: Code Mode dotted Nectere tool stamped + stale _caller_root_conv_id deleted.
  const preAllowEv = { tool: "nectere.nex_work_report", sessionID: sid, id: "call-pre-1", input: { task_name: "t1", _caller_root_conv_id: "stale-root" } };
  await f1.toolHooks.get("execute.before")(preAllowEv);
  out.pre_tool_updated = preAllowEv.input;

  // Unchanged auth: non-Nectere tool never triggers pre-tool-use.
  await f1.toolHooks.get("execute.before")({ tool: "read", sessionID: sid, id: "call-read-0", input: { path: "a.go" } });

  // Unchanged auth: deny throws error.
  try {
    await f1.toolHooks.get("execute.before")({ tool: "nex_board_post", sessionID: sid, id: "call-deny-1", input: { deny_me: true } });
  } catch (e) {
    out.pre_tool_deny_err = String(e && e.message ? e.message : e);
  }

  // Successful builtin edit triggers post-tool-use and appends additionalContext.
  const editAfterEv = { tool: "edit", sessionID: sid, id: "call-edit-1", status: "ok", input: { path: "x.go" }, result: "edited" };
  await f1.toolHooks.get("execute.after")(editAfterEv);
  out.post_tool_edit_result = String(editAfterEv.result);

  // Successful read triggers 0 hooks.
  await f1.toolHooks.get("execute.after")({ tool: "read", sessionID: sid, id: "call-read-ok", status: "ok", result: "file contents" });

  // Failed bash tool emits post-tool-use-failure (NEVER post-tool-use) with opaque error token & zero PII.
  await f1.toolHooks.get("execute.after")({
    tool: "bash",
    sessionID: sid,
    id: "call-bash-err-1",
    status: "error",
    input: { command: "secret-cmd-payload" },
    error: "HTTP 429 rate limit exceeded for alice@example.com /home/user/secret.key",
    result: { output: "/home/user/private.env" },
  });

  // Failed non-mutating tool without callID emits unique fallback tool_use_id + timeout token.
  await f1.toolHooks.get("execute.after")({
    tool: "read",
    sessionID: sid,
    id: "",
    status: "error",
    error: { name: "TimeoutError", message: "request timed out /home/user/id_rsa" },
  });

  // session.error emits session-error ONCE; duplicate session.error, message.aborted, session.status(error), and session.idle emit ZERO extra hooks.
  f1.pushEvent({ type: "session.error", properties: { sessionID: sid, error: { code: "ECONNRESET", message: "connection reset bob@example.com" } } });
  f1.pushEvent({ type: "session.error", properties: { sessionID: sid, error: "duplicate error" } });
  f1.pushEvent({ type: "message.aborted", properties: { sessionID: sid } });
  f1.pushEvent({ type: "session.status", properties: { sessionID: sid, status: { type: "error", error: "status dup" } } });
  f1.pushEvent({ type: "session.idle", properties: { sessionID: sid, error: "idle dup" } });
  await f1.flushMicrotasks();

  // Turn 2: context resets per-turn terminal state -> message.aborted emits ONCE -> status(aborted) + idle suppressed.
  await f1.sessionHooks.get("context")({ sessionID: sid, system: [] });
  f1.pushEvent({ type: "message.aborted", properties: { sessionID: sid } });
  f1.pushEvent({ type: "session.status", properties: { sessionID: sid, status: { type: "aborted" } } });
  f1.pushEvent({ type: "session.idle", properties: { sessionID: sid, aborted: true } });
  await f1.flushMicrotasks();

  // Turn 3: busy status recovery -> session.status(error) ONLY emits session-error ONCE -> idle suppressed.
  f1.pushEvent({ type: "session.status", properties: { sessionID: sid, status: { type: "busy" } } });
  f1.pushEvent({ type: "session.status", properties: { sessionID: sid, status: { type: "error", error: "EACCES permission denied /etc/secret" } } });
  f1.pushEvent({ type: "session.idle", properties: { sessionID: sid } });
  await f1.flushMicrotasks();

  // Turn 4: running status recovery -> session.idle{aborted:true} ONLY emits message-aborted ONCE (no stop).
  f1.pushEvent({ type: "session.status", properties: { sessionID: sid, status: { type: "running" } } });
  f1.pushEvent({ type: "session.idle", properties: { sessionID: sid, aborted: true } });
  await f1.flushMicrotasks();

  // Turn 5: clean recovery -> first idle blocked (prompts continuation), second idle allowed (terminal), third duplicate idle suppressed.
  await f1.sessionHooks.get("context")({ sessionID: sid, system: [] });
  f1.pushEvent({ type: "session.idle", properties: { sessionID: sid } });
  await f1.flushMicrotasks();
  f1.pushEvent({ type: "session.idle", properties: { sessionID: sid } });
  await f1.flushMicrotasks();
  f1.pushEvent({ type: "session.idle", properties: { sessionID: sid } });
  await f1.flushMicrotasks();

  out.prompts = f1.prompts;
  f1.pushEvent({ type: "session.deleted", properties: { sessionID: sid } });
  f1.finishEvents();
  await f1.flushMicrotasks();
  try {
    if (typeof cleanup1 === "function") cleanup1();
  } catch (e) {
    out.cleanup_error = String(e);
  }

  // --- Spawned worker bearer isolation (NECTERE_WORKER_BEARER=1): ZERO hooks, ZERO MCP transform ---
  __env.NECTERE_WORKER_BEARER = "1";
  __activeCalls = out.worker_hook_calls;
  const f2 = createFakeClient();
  const cleanup2 = await NecterePlugin.setup(f2.client);
  out.worker_mcp_registered = f2.mcpServers.has("nectere");
  await f2.toolHooks.get("execute.before")({ tool: "nex_work_report", sessionID: "w-1", id: "wc-1", input: {} });
  await f2.toolHooks.get("execute.after")({ tool: "bash", sessionID: "w-1", id: "wc-2", status: "error", error: "boom" });
  await f2.sessionHooks.get("context")({ sessionID: "w-1", system: [] });
  f2.pushEvent({ type: "session.error", properties: { sessionID: "w-1", error: "boom" } });
  f2.pushEvent({ type: "message.aborted", properties: { sessionID: "w-1" } });
  f2.pushEvent({ type: "session.idle", properties: { sessionID: "w-1" } });
  f2.finishEvents();
  await f2.flushMicrotasks();
  if (typeof cleanup2 === "function") cleanup2();

  const encoded = JSON.stringify(out);
  if (typeof print === "function") {
    print(encoded);
  } else {
    console.log(encoded);
  }
}

runAll().catch((err) => {
  const msg = String(err && err.stack ? err.stack : err);
  if (typeof printerr === "function") printerr(msg);
  else console.error(msg);
});
`

	scriptPath := filepath.Join(t.TempDir(), "plugin_behavior_harness.js")
	if err := os.WriteFile(scriptPath, []byte(harness), 0o600); err != nil {
		t.Fatalf("write JS harness: %v", err)
	}
	cmdArgs := append(append([]string(nil), jsArgs...), scriptPath)
	cmd := exec.Command(jsBin, cmdArgs...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("execute generated plugin via %s failed: %v\nstderr:\n%s\nstdout:\n%s", jsBin, err, stderr.String(), stdout.String())
	}

	rawOut := strings.TrimSpace(stdout.String())
	if rawOut == "" {
		t.Fatalf("empty output from %s (stderr=%s)", jsBin, stderr.String())
	}
	var res jsPluginRunResult
	if err := json.Unmarshal([]byte(rawOut), &res); err != nil {
		t.Fatalf("parse JS harness JSON from %s: %v\nraw:\n%s\nstderr:\n%s", jsBin, err, rawOut, stderr.String())
	}
	return res, true
}

func TestOpenCodePluginGenerator_ErrorAbortPrivacyAndAuthPreservation(t *testing.T) {
	root := testRepoRoot(t)
	files, err := Generate(root, "")
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	tsBytes, ok := files["plugins/nectere.ts"]
	if !ok || len(tsBytes) == 0 {
		t.Fatalf("Generate missing plugins/nectere.ts")
	}
	ts := string(tsBytes)
	assertNoOpenCodeLeaks(t, "generated plugins/nectere.ts", ts)
	assertValidOpenCodePluginTS(t, ts)

	// Required new supported lifecycle emissions + privacy classifier + terminal guard.
	for _, want := range []string{
		"function classifyErrorToken(",
		"function emitTerminalTurnOutcome(",
		"terminalEmittedForTurn",
		`"post-tool-use-failure"`,
		`"session-error"`,
		`"message-aborted"`,
		`event.status === "error"`,
		`case "session.error":`,
		`case "message.aborted":`,
		`generation_id: turnID`,
		`turn_id: turnID`,
	} {
		if !strings.Contains(ts, want) {
			t.Fatalf("generated plugins/nectere.ts missing required snippet %q", want)
		}
	}

	// Must NEVER invent unsupported OpenCode hook events or fabricate verified checkpoints.
	for _, forbidden := range []string{
		"pre-model-request",
		"PreModelRequest",
		"verified_checkpoint",
		"VerifiedCheckpoint",
		"PostToolUseFailure",
	} {
		if strings.Contains(ts, forbidden) {
			t.Fatalf("generated plugins/nectere.ts must not emit unsupported/synthetic marker %q", forbidden)
		}
	}

	// Verify unchanged auth and Code Mode tool matching.
	for _, authSnippet := range []string{
		`if (!isWorkerBearer())`,
		`if (isWorkerBearer())`,
		`runNectereHook("pre-tool-use"`,
		`delete input._caller_root_conv_id;`,
		`n.startsWith("nectere.nex_")`,
		`n.includes(".nectere.nex_")`,
	} {
		if !strings.Contains(ts, authSnippet) {
			t.Fatalf("generated plugins/nectere.ts altered required auth snippet %q", authSnippet)
		}
	}
}

func TestOpenCodePluginRuntimeExecution_LifecycleErrorsAbortAuthAndRecovery(t *testing.T) {
	ts := buildOpenCodePluginTS()
	res, ran := executeGeneratedOpenCodePluginJS(t, ts)
	if !ran {
		t.Skip("no local JS engine (node/bun/gjs) available to execute generated plugin directly")
	}

	if res.CleanupError != "" {
		t.Fatalf("plugin cleanup failed: %s", res.CleanupError)
	}
	if !res.MCPRegistered {
		t.Fatalf("interactive session must register nectere MCP server")
	}
	if res.WorkerMCPRegistered {
		t.Fatalf("NECTERE_WORKER_BEARER=1 must NOT register interactive MCP server")
	}
	if len(res.WorkerHookCalls) != 0 {
		t.Fatalf("NECTERE_WORKER_BEARER=1 must emit 0 hook calls, got %+v", res.WorkerHookCalls)
	}

	// Unchanged auth assertions on execute.before / execute.after.
	if res.PreToolUpdated["_caller_conv_id"] != "oc-sess-live-1" || res.PreToolUpdated["_caller_sig"] != "sig-unchanged" {
		t.Fatalf("pre-tool-use updatedInput stamping altered: %+v", res.PreToolUpdated)
	}
	if _, hasStaleRoot := res.PreToolUpdated["_caller_root_conv_id"]; hasStaleRoot {
		t.Fatalf("stale _caller_root_conv_id must be stripped when absent from updatedInput: %+v", res.PreToolUpdated)
	}
	if res.PreToolDenyErr != "policy denied" {
		t.Fatalf("pre-tool-use deny error = %q, want %q", res.PreToolDenyErr, "policy denied")
	}
	if res.PostToolEditResult != "edited\n\nadvisory-note" {
		t.Fatalf("post-tool-use edit additionalContext = %q, want %q", res.PostToolEditResult, "edited\n\nadvisory-note")
	}
	if res.SystemContextCount != 2 {
		t.Fatalf("expected 2 system context injections (session-start + pre-invocation), got %d", res.SystemContextCount)
	}
	if len(res.Prompts) != 1 || res.Prompts[0]["text"] != "Finish active task" {
		t.Fatalf("expected exactly 1 stop-guard continuation prompt, got %+v", res.Prompts)
	}

	// Verify exact emitted hook sequence across all 5 turns (no duplicate terminals, no bogus stops on error/abort).
	wantSeq := []struct {
		event    string
		turnID   string
		genID    string
		errToken string
		toolID   string
	}{
		{event: "session-start", turnID: "oc-turn-1", genID: "oc-turn-1"},
		{event: "pre-invocation", turnID: "oc-turn-1", genID: "oc-turn-1"},
		{event: "pre-tool-use"},
		{event: "pre-tool-use"},
		{event: "post-tool-use"},
		{event: "post-tool-use-failure", turnID: "oc-turn-1", genID: "oc-turn-1", errToken: "rate_limit", toolID: "call-bash-err-1"},
		{event: "post-tool-use-failure", turnID: "oc-turn-1", genID: "oc-turn-1", errToken: "timeout", toolID: "oc-tool-fail-1-2"},
		{event: "session-error", turnID: "oc-turn-1", genID: "oc-turn-1", errToken: "network_error"},
		{event: "pre-invocation", turnID: "oc-turn-2", genID: "oc-turn-2"},
		{event: "message-aborted", turnID: "oc-turn-2", genID: "oc-turn-2", errToken: "canceled"},
		{event: "session-error", turnID: "oc-turn-3", genID: "oc-turn-3", errToken: "permission_denied"},
		{event: "message-aborted", turnID: "oc-turn-4", genID: "oc-turn-4", errToken: "canceled"},
		{event: "pre-invocation", turnID: "oc-turn-5", genID: "oc-turn-5"},
		{event: "stop", turnID: "oc-turn-5", genID: "oc-turn-5"},
		{event: "stop", turnID: "oc-turn-5", genID: "oc-turn-5-nudge-1"},
	}
	if len(res.HookCalls) != len(wantSeq) {
		t.Fatalf("emitted hook count = %d, want %d\ngot: %+v", len(res.HookCalls), len(wantSeq), res.HookCalls)
	}
	for i, w := range wantSeq {
		got := res.HookCalls[i]
		if got.Event != w.event {
			t.Fatalf("call[%d].Event = %q, want %q (payload=%+v)", i, got.Event, w.event, got.Payload)
		}
		if w.turnID != "" && got.Payload["turn_id"] != w.turnID {
			t.Fatalf("call[%d] (%s) turn_id = %v, want %q", i, w.event, got.Payload["turn_id"], w.turnID)
		}
		if w.genID != "" && got.Payload["generation_id"] != w.genID {
			t.Fatalf("call[%d] (%s) generation_id = %v, want %q", i, w.event, got.Payload["generation_id"], w.genID)
		}
		if w.errToken != "" && got.Payload["error"] != w.errToken {
			t.Fatalf("call[%d] (%s) error = %v, want %q", i, w.event, got.Payload["error"], w.errToken)
		}
		if w.toolID != "" && got.Payload["tool_use_id"] != w.toolID {
			t.Fatalf("call[%d] (%s) tool_use_id = %v, want %q", i, w.event, got.Payload["tool_use_id"], w.toolID)
		}
		// Error/abort hook payloads must NEVER include tool_input, tool_output, or raw canary PII.
		if w.event == "post-tool-use-failure" || w.event == "session-error" || w.event == "message-aborted" {
			if _, hasIn := got.Payload["tool_input"]; hasIn {
				t.Fatalf("call[%d] (%s) must not include tool_input", i, w.event)
			}
			if _, hasOut := got.Payload["tool_output"]; hasOut {
				t.Fatalf("call[%d] (%s) must not include tool_output", i, w.event)
			}
		}
	}

	// Verify zero canary PII / paths / secret payloads leaked into any error or abort hook stdin.
	for i, call := range res.HookCalls {
		if call.Event != "post-tool-use-failure" && call.Event != "session-error" && call.Event != "message-aborted" {
			continue
		}
		raw, _ := json.Marshal(call.Payload)
		s := string(raw)
		for _, canary := range []string{
			"alice@example.com",
			"bob@example.com",
			"secret.key",
			"private.env",
			"id_rsa",
			"/etc/secret",
			"secret-cmd-payload",
		} {
			if strings.Contains(s, canary) {
				t.Fatalf("call[%d] (%s) leaked canary %q into hook stdin: %s", i, call.Event, canary, s)
			}
		}
	}
}

func TestOpenCodePluginToHookBinaryToTurnLoopEndToEnd(t *testing.T) {
	ctx := context.Background()
	root := testRepoRoot(t)

	// Build the real cmd/nectere-hook binary into a temp dir (never touching repo/installed bins).
	hookBin := filepath.Join(t.TempDir(), "nectere-hook")
	buildCmd := exec.Command("go", "build", "-o", hookBin, "./cmd/nectere-hook")
	buildCmd.Dir = root
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build cmd/nectere-hook: %v\n%s", err, string(out))
	}

	// Collect actual emitted hook invocations from the live generated plugin when JS runtime is available,
	// falling back to the exact generated payload shapes if running without JS runtime.
	var emitted []recordedHookInvocation
	if jsRes, ran := executeGeneratedOpenCodePluginJS(t, buildOpenCodePluginTS()); ran {
		for _, c := range jsRes.HookCalls {
			if c.Event == "pre-tool-use" || c.Event == "post-tool-use" {
				continue
			}
			emitted = append(emitted, c)
		}
	} else {
		sid := "oc-sess-live-1"
		emitted = []recordedHookInvocation{
			{Event: "session-start", Payload: map[string]any{"session_id": sid, "conversation_id": sid, "hook_event_name": "session-start", "turn_id": "oc-turn-1", "generation_id": "oc-turn-1"}},
			{Event: "pre-invocation", Payload: map[string]any{"session_id": sid, "conversation_id": sid, "hook_event_name": "pre-invocation", "turn_id": "oc-turn-1", "generation_id": "oc-turn-1", "invocation_num": 1}},
			{Event: "post-tool-use-failure", Payload: map[string]any{"session_id": sid, "conversation_id": sid, "hook_event_name": "post-tool-use-failure", "tool_name": "bash", "tool_use_id": "call-bash-err-1", "turn_id": "oc-turn-1", "generation_id": "oc-turn-1", "status": "error", "error": "rate_limit"}},
			{Event: "session-error", Payload: map[string]any{"session_id": sid, "conversation_id": sid, "hook_event_name": "session-error", "turn_id": "oc-turn-1", "generation_id": "oc-turn-1", "status": "error", "error": "network_error"}},
			{Event: "pre-invocation", Payload: map[string]any{"session_id": sid, "conversation_id": sid, "hook_event_name": "pre-invocation", "turn_id": "oc-turn-2", "generation_id": "oc-turn-2", "invocation_num": 2}},
			{Event: "message-aborted", Payload: map[string]any{"session_id": sid, "conversation_id": sid, "hook_event_name": "message-aborted", "turn_id": "oc-turn-2", "generation_id": "oc-turn-2", "status": "aborted", "error": "canceled"}},
			{Event: "pre-invocation", Payload: map[string]any{"session_id": sid, "conversation_id": sid, "hook_event_name": "pre-invocation", "turn_id": "oc-turn-5", "generation_id": "oc-turn-5", "invocation_num": 5}},
			{Event: "stop", Payload: map[string]any{"session_id": sid, "conversation_id": sid, "hook_event_name": "stop", "turn_id": "oc-turn-5", "generation_id": "oc-turn-5", "loop_count": 0, "stop_hook_active": false, "termination_reason": "stop"}},
		}
	}

	// Boot real loopback internal/server + swarm.Manager + TurnLoopController.
	dataDir := t.TempDir()
	wsDir := t.TempDir()
	token := "oc-manifest-e2e-token"
	convID := "oc-sess-live-1"

	sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer sm.Close()

	ctrl, err := sm.EnableTurnLoop(ctx, swarm.TurnLoopConfig{
		DBPath:           filepath.Join(dataDir, "turnloop.sqlite"),
		HostRuntime:      contract.RuntimeOpenCode,
		DriverHooksWired: false, // Interactive OpenCode coordinator stays ModeHookInteractive (CoverageGap=true).
		DisableAutoHooks: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}
	defer func() { _ = sm.DisableTurnLoop() }()

	swSnap, err := sm.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "OpenCode Plugin Manifest E2E",
		GoalPurpose:       "Verify emitted plugin lifecycle events through real nectere-hook into TurnLoop",
		CoordinatorConvID: convID,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	srv := server.New(server.Config{
		DataDir:   dataDir,
		Token:     token,
		Swarms:    sm,
		HostLabel: "opencode-e2e-host",
		HostKind:  "opencode",
	})
	defer srv.Close()
	// The real client may exit before a slow handler finishes. Wait for each
	// lifecycle request to complete before replaying another event or reading cards.
	completed := make(chan string, len(emitted)+2)
	handler := srv.Handler()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r)
		completed <- r.URL.Path
	}))
	defer ts.Close()

	parsedURL, err := url.Parse(ts.URL)
	if err != nil {
		t.Fatalf("parse test server URL: %v", err)
	}
	port, err := strconv.Atoi(parsedURL.Port())
	if err != nil {
		t.Fatalf("parse test server port: %v", err)
	}

	// Write runtime.json and active_convs shard for nectere-hook discovery.
	rtBytes, err := json.Marshal(activeconv.RuntimeInfo{
		Port:      port,
		Token:     token,
		PID:       os.Getpid(),
		Host:      "opencode",
		StartedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("marshal runtime.json: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "runtime.json"), rtBytes, 0o600); err != nil {
		t.Fatalf("write runtime.json: %v", err)
	}
	if err := activeconv.WriteConvMeta(dataDir, convID, activeconv.Meta{
		SwarmID:        swSnap.SwarmID,
		MemberName:     "@coordinator",
		Role:           "coordinator",
		Status:         "active",
		BoardSeq:       1,
		LastSeenSeq:    1,
		TurnLoopActive: true,
	}); err != nil {
		t.Fatalf("WriteConvMeta: %v", err)
	}

	runRealHook := func(event string, payload map[string]any, workerBearer bool) {
		t.Helper()
		clone := make(map[string]any, len(payload)+2)
		for k, v := range payload {
			clone[k] = v
		}
		clone["cwd"] = wsDir
		clone["workspace_paths"] = []string{wsDir}
		rawIn, err := json.Marshal(clone)
		if err != nil {
			t.Fatalf("marshal hook payload: %v", err)
		}
		cmd := exec.Command(hookBin, "--format=opencode", event)
		cmd.Stdin = bytes.NewReader(rawIn)
		env := []string{
			"PATH=" + os.Getenv("PATH"),
			"HOME=" + t.TempDir(),
			"NECTERE_DATA_DIR=" + dataDir,
			"NECTERE_HOST=opencode",
		}
		if workerBearer {
			env = append(env, "NECTERE_WORKER_BEARER=1")
		}
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("nectere-hook --format=opencode %s failed: %v\nout=%s", event, err, string(out))
		}
		if workerBearer {
			return
		}
		wantPath := "/api/hooks/turn-event"
		switch event {
		case "session-start", "pre-invocation", "stop":
			wantPath = "/api/hooks/" + event
		}
		select {
		case path := <-completed:
			if path != wantPath {
				t.Fatalf("nectere-hook %s completed %q, want %q", event, path, wantPath)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("nectere-hook %s did not complete %q", event, wantPath)
		}
	}

	// Execute every emitted lifecycle event through the real nectere-hook binary.
	for _, call := range emitted {
		runRealHook(call.Event, call.Payload, false)
	}
	// Replay a duplicate session-error and post-tool-use-failure -> must deduplicate cleanly.
	for _, call := range emitted {
		if call.Event == "session-error" || call.Event == "post-tool-use-failure" {
			runRealHook(call.Event, call.Payload, false)
			break
		}
	}

	// Verify real committed DecisionCards over HTTP (including failed & interrupted phases) + privacy + honest coverage.
	req := httptest.NewRequest(http.MethodGet, "/api/swarms/"+swSnap.SwarmID+"/decision-cards", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET decision-cards status=%d body=%s", rec.Code, rec.Body.String())
	}
	var cardsResp server.DecisionCardsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &cardsResp); err != nil {
		t.Fatalf("decode decision-cards: %v", err)
	}
	if !cardsResp.Available || !cardsResp.ReadOnly {
		t.Fatalf("expected available read-only decision cards, got %+v", cardsResp)
	}
	seenPhases := make(map[contract.TurnPhase]bool)
	for _, card := range cardsResp.Cards {
		seenPhases[card.Phase] = true
	}
	for _, wantPhase := range []contract.TurnPhase{
		contract.PhaseStartup,
		contract.PhasePreTurn,
		contract.PhaseFailed,
		contract.PhaseInterrupted,
		contract.PhasePostTurn,
	} {
		if !seenPhases[wantPhase] {
			t.Fatalf("expected committed decision card for phase %q; got phases=%v", wantPhase, seenPhases)
		}
	}

	st := ctrl.Service().Stats()
	if st.ExtraInferenceCalls != 0 {
		t.Fatalf("ExtraInferenceCalls=%d, want 0", st.ExtraInferenceCalls)
	}
	if st.DuplicatesSuppressed == 0 {
		t.Fatalf("expected replayed hook event to increment DuplicatesSuppressed, got %+v", st)
	}
	if err := sm.TurnLoopEvidence().AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews failed: %v", err)
	}

	// Verify honest coverage matrix: interactive OpenCode coordinator MUST stay CoverageGap=true (no synthetic coverage).
	var foundCoord bool
	for _, e := range sm.TurnLoopRoleCoverageMatrix() {
		if e.Runtime == contract.RuntimeOpenCode && e.Role == contract.RoleCoordinator {
			foundCoord = true
			if e.AdapterMode != cogito.ModeHookInteractive || !e.Status.CoverageGap {
				t.Fatalf("interactive OpenCode coordinator must stay ModeHookInteractive CoverageGap=true, got %+v", e)
			}
		}
	}
	if !foundCoord {
		t.Fatalf("TurnLoopRoleCoverageMatrix missing (opencode, coordinator)")
	}

	// Unchanged auth / worker-bearer isolation: under NECTERE_WORKER_BEARER=1, real hook emits 0 new decisions.
	revBefore := sm.TurnLoopRevision()
	runRealHook("session-error", map[string]any{
		"session_id":      convID,
		"conversation_id": convID,
		"hook_event_name": "session-error",
		"turn_id":         "oc-turn-wb-99",
		"generation_id":   "oc-turn-wb-99",
		"status":          "error",
		"error":           "network_error",
	}, true)
	if revAfter := sm.TurnLoopRevision(); revAfter != revBefore {
		t.Fatalf("NECTERE_WORKER_BEARER=1 hook must not mutate TurnLoop (rev %d -> %d)", revBefore, revAfter)
	}
}

func TestExistingHostManifests_NoUnsupportedEventsAndTruthfulGaps(t *testing.T) {
	root := testRepoRoot(t)

	// 1. Codex hooks.json & agent-plugins/hooks.json must NOT invent unsupported PostToolUseFailure or cancel hooks.
	for _, rel := range []string{filepath.Join("codex", "hooks.json"), filepath.Join("agent-plugins", "hooks.json")} {
		raw := mustReadFile(t, filepath.Join(root, rel))
		var doc struct {
			Hooks map[string]any `json:"hooks"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("parse %s: %v", rel, err)
		}
		for _, unsupported := range []string{"PostToolUseFailure", "PreModelRequest", "Cancel", "SessionError"} {
			if _, exists := doc.Hooks[unsupported]; exists {
				t.Fatalf("%s must not fabricate unsupported hook %q", rel, unsupported)
			}
		}
		for _, required := range []string{"SessionStart", "UserPromptSubmit", "PreToolUse", "PostToolUse", "Stop"} {
			if _, exists := doc.Hooks[required]; !exists {
				t.Fatalf("%s missing required supported hook %q", rel, required)
			}
		}
	}

	// 2. Antigravity root hooks.json must NOT invent unsupported failure or cancel hooks.
	agRaw := mustReadFile(t, filepath.Join(root, "hooks.json"))
	var agDoc map[string]map[string]any
	if err := json.Unmarshal(agRaw, &agDoc); err != nil {
		t.Fatalf("parse hooks.json: %v", err)
	}
	agHooks := agDoc["nectere-swarm"]
	for _, unsupported := range []string{"PostToolUseFailure", "PreModelRequest", "Cancel", "SessionError"} {
		if _, exists := agHooks[unsupported]; exists {
			t.Fatalf("hooks.json must not fabricate unsupported hook %q", unsupported)
		}
	}
	for _, required := range []string{"SessionStart", "PreToolUse", "PreInvocation", "PostToolUse", "Stop"} {
		if _, exists := agHooks[required]; !exists {
			t.Fatalf("hooks.json missing required supported hook %q", required)
		}
	}

	// 3. Claude & Cursor PreToolUse auth matchers must stay narrow MCP-only (unchanged auth).
	claudeRaw := mustReadFile(t, filepath.Join(root, "claude", "hooks", "hooks.json"))
	var claudeDoc struct {
		Hooks map[string][]struct {
			Matcher string `json:"matcher"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal(claudeRaw, &claudeDoc); err != nil {
		t.Fatalf("parse claude/hooks/hooks.json: %v", err)
	}
	if pre := claudeDoc.Hooks["PreToolUse"]; len(pre) != 1 || pre[0].Matcher != `^mcp__.*nectere.*__nex_[a-z_]+$|^nex_[a-z_]+$` {
		t.Fatalf("claude PreToolUse auth matcher unexpectedly changed: %+v", pre)
	}

	cursorRaw := mustReadFile(t, filepath.Join(root, "cursor", "hooks", "hooks.json"))
	var cursorDoc struct {
		Hooks map[string][]struct {
			Matcher string `json:"matcher"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal(cursorRaw, &cursorDoc); err != nil {
		t.Fatalf("parse cursor/hooks/hooks.json: %v", err)
	}
	if pre := cursorDoc.Hooks["preToolUse"]; len(pre) != 1 || pre[0].Matcher != `MCP:.*|.*nectere.*|.*nex_.*` {
		t.Fatalf("cursor preToolUse auth matcher unexpectedly changed: %+v", pre)
	}
}
