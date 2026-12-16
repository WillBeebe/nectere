# Fari Decisions Inventory — `internal/harness/**`

Scope: all non-test Go files under `internal/harness` (31 files; 21,006 lines total).

Files inspected with no standalone decision sites (driver adapters, lifecycle/RPC transport, filesystem scoping, JSON/YAML/transcript parsing, or HTTP plumbing):
- `internal/harness/antigravity/driver.go` (`*lsclient.Client` adapter, lifecycle forwarding, brain transcript reader, and snapshot normalization)
- `internal/harness/claude/mcp_scope.go` (per-worker `0700`/`0600` config directory slugging and atomic `mcp.json`/`settings.json` staging I/O)
- `internal/harness/codex/driver.go` (app-server Driver lifecycle, TOML/YAML prompt file reading, and subprocess env forwarding/sanitization plumbing)
- `internal/harness/codex/threads.go` (thread/turn RPC orchestration, local state tracking, and rollout JSONL file discovery/reading)
- `internal/harness/cursor/mcp_scope.go` (per-worker `CURSOR_CONFIG_DIR` auth symlink copying and atomic `mcp.json` staging I/O)
- `internal/harness/cursor/transport_acp.go` (ACP JSON-RPC 2.0 stdio transport, stream pump, and ACP model/event decoding)
- `internal/harness/opencode/mcp_scope.go` (per-worker `0700`/`0600` `opencode.json` staging I/O delegating policy checks to `opencode/driver.go`)
- `internal/harness/opencode/transport_acp.go` (ACP JSON-RPC 2.0 stdio transport, stream pump, and ACP model/event decoding)
- `internal/harness/opencode/transport_parse.go` (OpenCode stream-json and export JSON/JSONL deserialization and timestamp formatting)
- `internal/harness/vertexmaas/driver.go` (Vertex MaaS HTTP/MCP client options, `Open` wiring, and Driver lifecycle management)
- `internal/harness/vertexmaas/transport.go` (OpenAI-compatible HTTP requests, 401 token refresh retry, and Streamable HTTP `/mcp` JSON-RPC client plumbing)

## Decision Sites

| file:line | function | inputs (facts) | outputs | shape | purity | lines | existing test file | fari-ready |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| internal/harness/driver.go:573 | inferRoleFromKind | kind string | canonical role ("user", "assistant", "tool", "system", "") | keywords | pure | 17 | driver_test.go | no: substring |
| internal/harness/registry.go:25 | normalizeBuiltinHost | lowercased host/alias string | canonical built-in host ID, matched bool | keywords | pure | 20 | driver_test.go | yes |
| internal/harness/registry.go:46 | normalizeHostLocked | raw host string, global aliases map | canonical host ID string | table | reads state | 18 | driver_test.go | no: reads state |
| internal/harness/registry.go:147 | resolveHostWithLookup | explicit host string, lookup callback (NECTERE_HOST and host env markers) | resolved canonical host ID | table | reads state | 74 | driver_test.go, vertexmaas/itest_offline_test.go | no: reads state |
| internal/harness/claude/driver.go:414 | isAgentReadOnly | agentName string, tags []string, ApprovalPolicy, disk agent manifests | bool (run Claude session read-only) | table | reads state | 54 | claude/driver_test.go | no: reads state |
| internal/harness/claude/driver.go:469 | isStrictPolicy | policy string | bool (strict/plan/read-only policy) | keywords | pure | 8 | claude/driver_test.go | yes |
| internal/harness/claude/driver.go:504 | readMarkdownReadOnlyFlag | markdown file path (YAML frontmatter readonly/read_only/tools) | readOnly bool, decided bool | table | reads state | 28 | none | no: reads state |
| internal/harness/claude/driver.go:533 | readAgentDirReadOnly | agent directory path (agent.json/config.yaml policy and tools) | readOnly bool, decided bool | table | reads state | 41 | none | no: reads state |
| internal/harness/claude/driver.go:575 | hasMutatingTool | tools []string | bool (contains mutating tool name) | keywords | pure | 11 | none | yes |
| internal/harness/claude/models.go:69 | staticClaudeCatalog | NECTERE_CLAUDE_MODELS, ANTHROPIC_DEFAULT_*, ANTHROPIC_MODEL env vars | []lsclient.ModelInfo catalog with IsDefault flag | table | reads state | 63 | claude/driver_test.go | no: reads state |
| internal/harness/claude/models.go:133 | applyTierEnvOverride | *[]lsclient.ModelInfo, tierKey, override string, template | updated catalog slice with overridden/appended tier | keywords | side effects | 27 | claude/driver_test.go | no: mutates catalog slice |
| internal/harness/claude/models.go:161 | buildCustomClaudeModelInfo | raw model string, templates map | lsclient.ModelInfo with matched family AliasHints | keywords | pure | 23 | claude/driver_test.go | no: substring |
| internal/harness/claude/models.go:285 | ParseModelAndEffort | raw model spec string | model string, effort string | keywords | pure | 33 | claude/driver_test.go | no: parses string delimiters |
| internal/harness/claude/models.go:319 | normalizeEffort | raw effort string | canonical effort enum, matched bool | keywords | pure | 4 | claude/driver_test.go | yes |
| internal/harness/claude/models.go:476 | resolveClaudeModelFromCatalog | query string, models []lsclient.ModelInfo | lsclient.ResolvedModel, error | table | pure | 116 | claude/driver_test.go | no: iterates dynamic catalog slice |
| internal/harness/claude/models.go:596 | isPassThroughClaudeAlias | lowercased single-token alias string | bool (eligible CLI passthrough alias) | keywords | pure | 22 | claude/driver_test.go | no: rune range and length validation |
| internal/harness/claude/models.go:685 | resolveClaudeAutoTier | lowercased auto tier string, models []lsclient.ModelInfo | lsclient.ResolvedModel, matched bool | table | pure | 24 | claude/driver_test.go | no: iterates dynamic catalog slice |
| internal/harness/claude/models.go:710 | findClaudeCatalogModel | models []lsclient.ModelInfo, exactID, fallbackSubstr | lsclient.ModelInfo, found bool | score | pure | 38 | claude/driver_test.go | no: iterates dynamic catalog slice |
| internal/harness/claude/sessions.go:177 | hasRemoteOnlyTag | tags []string | bool (contains nectere-remote-only tag) | keywords | pure | 5 | claude/driver_test.go | yes |
| internal/harness/claude/sessions.go:514 | rateLimitErrorFromEvent | TurnEvent (IsRateLimit, Type, IsError, ErrorMessage, Text) | *RateLimitError or nil | table | pure | 20 | claude/driver_test.go | no: substring |
| internal/harness/claude/transport.go:94 | isRateLimitText | error/message string | bool (matches 429/rate-limit phrases) | keywords | pure | 22 | claude/driver_test.go | no: substring |
| internal/harness/claude/transport.go:322 | resolveEffectivePermissionMode | TurnRequest (ApprovalPolicy, ReadOnly, MCPURL, ExecToken, MCPConfigPath, ConfigDir) | permission mode, disallowedTools, allowedTools | table | pure | 30 | claude/driver_test.go | no: multi-output tool lists and raw policy passthrough |
| internal/harness/claude/transport.go:353 | validatePermissionForUID | mode string, euid int | error (nil or root bypassPermissions denial) | table | pure | 6 | claude/driver_test.go | yes |
| internal/harness/claude/transport.go:1047 | parseRateLimitEvent | raw rate_limit_event JSON map, base TurnEvent | []TurnEvent (nil if allowed warning, else rate_limit error) | state | pure | 27 | claude/driver_test.go | no: dynamic JSON map lookup |
| internal/harness/claude/transport.go:1075 | findFailedMCPServer | raw mcp_servers JSON slice | server name, failed status string | state | pure | 24 | claude/driver_test.go | no: iterates dynamic JSON slice |
| internal/harness/claude/transport.go:1139 | isRateLimitErrorPayload | raw JSON error value, errMsg string | bool (HTTP 429 or rate_limit type/text) | keywords | pure | 15 | claude/driver_test.go | no: substring |
| internal/harness/codex/models.go:20 | ParseModelAndEffort | raw model spec string | model string, effort string | keywords | pure | 15 | codex/driver_test.go | no: parses and splits model string |
| internal/harness/codex/models.go:232 | ResolveModel | query string, d.rpc state, d.GetModels() catalog | lsclient.ResolvedModel, error | table | reads state | 29 | codex/driver_test.go | no: reads state |
| internal/harness/codex/models.go:262 | resolveCodexModelFromCatalog | query string, models []lsclient.ModelInfo | lsclient.ResolvedModel, error | table | pure | 88 | codex/driver_test.go | no: iterates dynamic catalog slice |
| internal/harness/codex/models.go:351 | resolveCodexAutoTier | tier query string, models []lsclient.ModelInfo | lsclient.ResolvedModel, error | table | pure | 20 | codex/driver_test.go | no: iterates dynamic catalog slice |
| internal/harness/codex/models.go:372 | selectCodexModel | tier string, models []lsclient.ModelInfo | lsclient.ModelInfo, found bool | score | pure | 17 | codex/driver_test.go | no: iterates dynamic catalog slice |
| internal/harness/codex/rpc.go:668 | isRateLimitRPCError | *rpcWireError (Code, Message) | bool (HTTP 429, -32029, or rate-limit message) | keywords | pure | 11 | codex/driver_test.go | no: substring |
| internal/harness/codex/rpc.go:680 | isMethodNotFoundErr | err error | bool (JSON-RPC -32601 or "method not found") | keywords | pure | 4 | codex/driver_test.go | no: substring |
| internal/harness/codex/threads_events.go:491 | inferCodexRole | item kind string | canonical role ("user", "assistant", "tool", "system", "") | keywords | pure | 15 | none | no: substring |
| internal/harness/codex/threads_events.go:592 | approvalDecisionForMethod | method string, allow bool, scope string | Codex approval decision enum string | table | pure | 20 | codex/driver_test.go | no: substring |
| internal/harness/codex/threads_events.go:723 | hasRemoteOnlyTag | tags []string | bool (contains nectere-remote-only tag) | keywords | pure | 8 | codex/driver_test.go | yes |
| internal/harness/cursor/driver.go:421 | isAgentReadOnly | agentName string, tags []string, ApprovalPolicy, disk agent manifests | bool (run Cursor session read-only) | table | reads state | 58 | cursor/driver_test.go | no: reads state |
| internal/harness/cursor/driver.go:480 | isStrictPolicy | policy string | bool (strict/plan/read-only policy) | keywords | pure | 8 | cursor/driver_test.go | yes |
| internal/harness/cursor/driver.go:515 | readMarkdownReadOnlyFlag | markdown file path (YAML frontmatter readonly/read_only/tools) | readOnly bool, decided bool | table | reads state | 28 | cursor/driver_test.go | no: reads state |
| internal/harness/cursor/driver.go:544 | readAgentDirReadOnly | agent directory path (agent.json/config.yaml policy and tools) | readOnly bool, decided bool | table | reads state | 41 | none | no: reads state |
| internal/harness/cursor/driver.go:586 | hasMutatingTool | tools []string | bool (contains mutating tool name) | keywords | pure | 10 | cursor/driver_test.go | yes |
| internal/harness/cursor/models.go:196 | resolveCursorModelFromCatalog | query string, models []lsclient.ModelInfo | lsclient.ResolvedModel, error | table | pure | 110 | cursor/driver_test.go, cursor/grok_effort_test.go | no: iterates dynamic catalog slice |
| internal/harness/cursor/models.go:307 | resolveCursorAutoTier | lowercased auto tier string, models []lsclient.ModelInfo | lsclient.ResolvedModel, matched bool | table | pure | 29 | cursor/driver_test.go | no: iterates dynamic catalog slice |
| internal/harness/cursor/models.go:337 | findCatalogModel | models []lsclient.ModelInfo, exactID, fallbackSubstr | lsclient.ModelInfo, found bool | score | pure | 30 | cursor/driver_test.go | no: iterates dynamic catalog slice |
| internal/harness/cursor/models.go:368 | splitColonOrAtEffort | raw model spec string | base model string, effort string | keywords | pure | 16 | cursor/grok_effort_test.go | no: splits dynamic delimiter substring |
| internal/harness/cursor/models.go:385 | supportsCursorReasoningEffort | modelID string, effort string | bool (grok-4.7 with medium or max effort) | table | pure | 11 | cursor/grok_effort_test.go | yes |
| internal/harness/cursor/sessions.go:1037 | hasRemoteOnlyTag | tags []string | bool (contains nectere-remote-only tag) | keywords | pure | 8 | cursor/driver_test.go | yes |
| internal/harness/cursor/transport.go:89 | isRateLimitText | error/message string | bool (matches 429/rate-limit phrases) | keywords | pure | 15 | cursor/driver_test.go | no: substring |
| internal/harness/cursor/transport.go:379 | splitCursorCLIModelAndEffort | raw model spec string | model string, reasoningEffort string | table | pure | 11 | cursor/grok_effort_test.go | no: splits dynamic delimiter substring |
| internal/harness/opencode/driver.go:452 | isAgentReadOnly | agentName string, tags []string, ApprovalPolicy, disk agent manifests | bool (run OpenCode session read-only) | table | reads state | 61 | opencode/driver_test.go | no: reads state |
| internal/harness/opencode/driver.go:514 | isStrictPolicy | policy string | bool (strict/plan/read-only policy) | keywords | pure | 8 | opencode/driver_test.go | yes |
| internal/harness/opencode/driver.go:523 | isAskPolicy | policy string | bool (ask/on-request/untrusted/manual policy) | keywords | pure | 8 | opencode/driver_test.go | yes |
| internal/harness/opencode/driver.go:558 | readMarkdownReadOnlyFlag | markdown file path (YAML frontmatter readonly/permission/tools) | readOnly bool, decided bool | table | reads state | 73 | opencode/driver_test.go | no: reads state |
| internal/harness/opencode/driver.go:632 | readAgentDirReadOnly | agent directory path (agent.json/config.yaml policy and tools) | readOnly bool, decided bool | table | reads state | 41 | opencode/driver_test.go | no: reads state |
| internal/harness/opencode/driver.go:674 | hasMutatingTool | tools []string | bool (contains mutating tool name) | keywords | pure | 10 | opencode/driver_test.go | yes |
| internal/harness/opencode/models.go:190 | resolveOpenCodeModelFromCatalog | query string, models []lsclient.ModelInfo | lsclient.ResolvedModel, error | table | pure | 102 | opencode/driver_test.go | no: iterates dynamic catalog slice |
| internal/harness/opencode/models.go:293 | resolveOpenCodeAutoTier | lowercased auto tier string, models []lsclient.ModelInfo | lsclient.ResolvedModel, matched bool | table | pure | 22 | opencode/driver_test.go | no: iterates dynamic catalog slice |
| internal/harness/opencode/models.go:316 | findOpenCodeCatalogModel | models []lsclient.ModelInfo, exactID, sub1, sub2 | lsclient.ModelInfo, found bool | score | pure | 33 | opencode/driver_test.go | no: iterates dynamic catalog slice |
| internal/harness/opencode/models.go:350 | splitColonOrAtEffort | raw model spec string | base model string, effort string | keywords | pure | 16 | opencode/driver_test.go | no: splits dynamic delimiter substring |
| internal/harness/opencode/sessions.go:67 | isDeferredCLISessionID | session ID string | bool (prefix oc-local- or oc-fork-) | keywords | pure | 3 | opencode/driver_test.go | yes |
| internal/harness/opencode/sessions.go:982 | buildACPPermissionOutcome | PermissionSpec options map, allow bool, scope string | ACP permission outcome map | table | pure | 57 | opencode/driver_test.go | no: iterates dynamic options slice |
| internal/harness/opencode/transport.go:92 | isRateLimitText | error/message string | bool (matches 429/rate-limit phrases) | keywords | pure | 20 | opencode/driver_test.go | no: substring |
| internal/harness/vertexmaas/models.go:218 | ResolveModel | query string, d.cfg ZDR config, cached/fetched models | lsclient.ResolvedModel, error | table | reads state | 86 | vertexmaas/itest_offline_test.go, vertexmaas/itest_live_test.go | no: reads state |
| internal/harness/vertexmaas/models.go:305 | resolveAutoModel | lowercased auto tier, models []lsclient.ModelInfo, d.cfg | lsclient.ResolvedModel, error | table | reads state | 38 | vertexmaas/itest_offline_test.go | no: reads state |
| internal/harness/vertexmaas/policy.go:82 | IsPolicyZDRAttested | ZDRPolicy (OpenAIZDRAttested, LookupEnv callback) | bool (exact "1" or attested flag) | table | reads state | 11 | vertexmaas/itest_offline_test.go, vertexmaas/itest_live_test.go | no: reads state |
| internal/harness/vertexmaas/policy.go:98 | IsConfigZDRAttested | harness.Config (ExtraEnv, Options, os.LookupEnv) | bool (fail-closed OpenAI ZDR attested) | table | reads state | 49 | vertexmaas/itest_offline_test.go | no: reads state |
| internal/harness/vertexmaas/policy.go:155 | ValidateZDRPolicy | ZDRPolicy (Model, Models, OpenAIZDRAttested, LookupEnv) | error (nil or ErrZDRPolicyDenied) | table | reads state | 20 | vertexmaas/itest_offline_test.go, vertexmaas/itest_live_test.go | no: reads state |
| internal/harness/vertexmaas/policy.go:180 | ValidateModelForConfig | model string, harness.Config | error (nil or ErrZDRPolicyDenied) | table | reads state | 7 | vertexmaas/itest_offline_test.go | no: reads state |
| internal/harness/vertexmaas/policy.go:188 | splitVertexModel | raw model string | providerPrefix, cleanSlug string, ok bool | keywords | pure | 30 | vertexmaas/itest_offline_test.go | no: parses and splits model string |
| internal/harness/vertexmaas/policy.go:219 | normalizeVertexModelSlug | slug string | normalized model slug string | keywords | pure | 16 | vertexmaas/itest_offline_test.go | no: parses and splits model string |
| internal/harness/vertexmaas/policy.go:236 | isVertexProviderCompatible | provider prefix string, allowedVendors ...string | bool (prefix matches allowed vendor) | keywords | pure | 25 | vertexmaas/itest_offline_test.go | no: splits path segments and variadic slice |
| internal/harness/vertexmaas/policy.go:262 | isGPTOSSSlug | normalized model slug string | bool (gpt-oss or gpt-oss-* non-empty suffix) | keywords | pure | 3 | vertexmaas/itest_offline_test.go | yes |
| internal/harness/vertexmaas/policy.go:277 | isCommercialOpenAISlug | normalized model slug string | bool (requires OpenAI ZDR attestation) | keywords | pure | 14 | vertexmaas/itest_offline_test.go | no: tokenizes slug with rune predicate |
| internal/harness/vertexmaas/policy.go:292 | validateSingleZDRModel | raw model string, openAIZDRAttested bool | error (nil or ErrZDRPolicyDenied) | table | pure | 40 | vertexmaas/itest_offline_test.go | no: splits provider prefix and tokenizes slug |
| internal/harness/vertexmaas/policy.go:415 | ResolveEndpoint | harness.Config (Endpoint, Options, env, adcQuotaProject) | endpoint URL, quotaProject string, error | table | reads state | 71 | vertexmaas/itest_offline_test.go, vertexmaas/itest_live_test.go | no: reads state |
| internal/harness/vertexmaas/policy.go:487 | isSafePathSegment | segment string | bool (no traversal or URL metacharacters) | keywords | pure | 6 | vertexmaas/itest_offline_test.go | no: substring |
| internal/harness/vertexmaas/policy.go:494 | validateEndpointURL | raw URL string | sanitized URL string, error (HTTPS or HTTP loopback) | table | pure | 14 | vertexmaas/itest_offline_test.go | no: parses URL structure |
| internal/harness/vertexmaas/policy.go:536 | ResolveTokenSource | harness.Config (Options, AuthToken, env, ADC files, gcloud, GCE metadata) | TokenSource, quotaProject string, error | state | reads state | 72 | vertexmaas/itest_offline_test.go, vertexmaas/itest_live_test.go | no: reads state |
| internal/harness/vertexmaas/policy.go:628 | tokenSourceFromADCFile | ADC JSON file path (type, quota_project_id, oauth fields), baseClient | TokenSource, quotaProject string, error | table | reads state | 64 | vertexmaas/itest_offline_test.go | no: reads state |
| internal/harness/vertexmaas/policy.go:693 | validateTokenURI | raw token_uri string | error (nil or non-HTTPS/loopback refusal) | table | pure | 11 | vertexmaas/itest_offline_test.go | no: parses URL structure |
| internal/harness/vertexmaas/policy.go:852 | gcloudTokenSource | harness.Config (Options gcloud_auth_mode, env, lazy_auth) | TokenSource, error | state | reads state | 42 | vertexmaas/itest_offline_test.go | no: reads state |
| internal/harness/vertexmaas/policy.go:991 | boolOption | opts map[string]any, key string | bool (parsed boolean or "1"/"true"/"yes") | keywords | pure | 14 | vertexmaas/itest_offline_test.go | no: dynamic map any type switch |
| internal/harness/vertexmaas/sessions.go:401 | maxToolRounds | d.cfg.Options["max_tool_rounds"], NECTERE_VERTEX_MAAS_MAX_TOOL_ROUNDS env | positive max rounds int (default 32) | threshold | reads state | 20 | vertexmaas/itest_offline_test.go | no: reads state |
| internal/harness/vertexmaas/sessions.go:743 | isAgentReadOnly | agentName string, tags []string, d.cfg.ApprovalPolicy | bool (run Vertex MaaS agent read-only) | table | reads state | 19 | vertexmaas/itest_offline_test.go | no: reads state |

## Counts

Total decision sites: 84

### By `shape`
- `table`: 40
- `keywords`: 35
- `score`: 4
- `state`: 4
- `threshold`: 1
- `other`: 0
- **Total**: 84

### By `fari-ready`
- `yes`: 16
- `needs arithmetic`: 0
- `no`: 68 (`no: reads state`: 25, `no: substring`: 12, `no: <other>`: 31)
- **Total**: 84
