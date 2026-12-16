# Decision Site Inventory — Execution Agents, Worktree, Relay, Supervisor, BuildBroker, Remaining `internal/*`, `cmd/*`, and Top-Level Packages (`inv_exec_misc`)

Scope (`#108` / `#116` / `#120`): all **84** non-test Go packages on branch `fari-decisions` outside the 5 sibling `inv_*` shard boundaries (**296** non-test `.go` files, **113,739** lines total): **106** files contain **273** decision sites and **190** files contain only serialization/parsing, transport/HTTP/CLI plumbing, crypto/hashing, generated templates, or structural accessors.

Zero Go files were modified.


Strict `fari-ready` classification obeys Board `#22`, `#50`, `#66`, and `#82`: `yes` is assigned only when `purity == pure`, every input is a passed-in scalar/word fact, and the function **as written** uses only planned Fari forms (named inputs, numeric `< <= > >= == !=`, fixed word/phrase sets with `in` / `any` / `starts` / `contains`, and wildcard-default `match` rows) without `TrimSpace`/`ToLower`/`EqualFold`/`HasSuffix`, pointer dereferencing, helper delegation, loops over variable slices/maps, live state reads, or side effects.


## Explicitly Covered Packages

Every package covered by `inv_exec_misc` (**84 packages**, **296 non-test `.go` files**, **113,739 lines**):

| package | files | lines | active files | sites | zero-site files |
| --- | ---: | ---: | ---: | ---: | --- |
| `.` | 1 | 45 | 0 | 0 | `version.go` |
| `benchmarks/scriptum_ring` | 2 | 712 | 0 | 0 | `main.go`, `node.go` |
| `claude/tui/cmd/nectere-tui` | 1 | 328 | 0 | 0 | `main.go` |
| `claude/tui/internal/claudebidi` | 4 | 2,063 | 2 | 4 | `scope.go`, `types.go` |
| `claude/tui/internal/tui` | 8 | 5,103 | 3 | 3 | `crypto.go`, `model.go`, `model_input.go`, `styles.go`, `types.go` |
| `cmd/claude-gen` | 1 | 968 | 1 | 2 | — |
| `cmd/codex-gen` | 1 | 1,160 | 1 | 4 | — |
| `cmd/cursor-gen` | 1 | 1,348 | 1 | 3 | — |
| `cmd/dag-ctl` | 13 | 7,479 | 4 | 5 | `cooperation.go`, `daemon.go`, `hygiene.go`, `main.go`, `quota.go`, `recheck.go`, `standing.go`, `swarm.go`, `workspace.go` |
| `cmd/dag-runner` | 10 | 3,342 | 3 | 6 | `bridge_handlers.go`, `hygiene.go`, `inspect_operations.go`, `offline_decisions.go`, `runtime_files.go`, `sqlite_driver.go`, `worktree_hygiene.go` |
| `cmd/fides` | 1 | 24 | 0 | 0 | `main.go` |
| `cmd/internal/plugingen` | 2 | 1,014 | 1 | 2 | `codex.go` |
| `cmd/internal/repocheck` | 1 | 132 | 0 | 0 | `main.go` |
| `cmd/nectere-actuator` | 1 | 26 | 0 | 0 | `main.go` |
| `cmd/nectere-budget-treasurer` | 1 | 20 | 0 | 0 | `main.go` |
| `cmd/nectere-compute` | 3 | 2,113 | 1 | 1 | `main.go`, `onboarding.go` |
| `cmd/nectere-crossover` | 1 | 50 | 0 | 0 | `main.go` |
| `cmd/nectere-decisions` | 4 | 317 | 0 | 0 | `main.go`, `store_other.go`, `store_unix.go`, `wire.go` |
| `cmd/nectere-event-sentinel` | 1 | 21 | 0 | 0 | `main.go` |
| `cmd/nectere-exec` | 2 | 237 | 1 | 1 | `sqlite_driver.go` |
| `cmd/nectere-ext` | 1 | 236 | 0 | 0 | `main.go` |
| `cmd/nectere-hook` | 10 | 3,128 | 7 | 20 | `hook_state.go`, `opencode.go`, `patch_paths.go` |
| `cmd/nectere-liveness-detector` | 1 | 20 | 0 | 0 | `main.go` |
| `cmd/nectere-local-turn` | 1 | 199 | 0 | 0 | `main.go` |
| `cmd/nectere-mcp` | 2 | 1,033 | 2 | 5 | — |
| `cmd/nectere-mesh-broker` | 1 | 21 | 0 | 0 | `main.go` |
| `cmd/nectere-obligations` | 1 | 139 | 0 | 0 | `main.go` |
| `cmd/nectere-proof-verifier` | 1 | 20 | 0 | 0 | `main.go` |
| `cmd/nectere-rel` | 1 | 1,070 | 0 | 0 | `main.go` |
| `cmd/nectere-relay` | 2 | 421 | 1 | 2 | `sqlite_driver.go` |
| `cmd/nectere-sup` | 2 | 1,595 | 1 | 1 | `main.go` |
| `cmd/opencode-gen` | 2 | 1,237 | 0 | 0 | `main.go`, `plugin.go` |
| `cmd/plugin-gen` | 3 | 1,896 | 3 | 8 | — |
| `codex` | 7 | 1,281 | 0 | 0 | `comlink.go`, `doc.go`, `memory.go`, `node.go`, `replicate.go`, `ring.go`, `store.go` |
| `exthelper` | 2 | 653 | 0 | 0 | `client.go`, `protocol.go` |
| `fari` | 3 | 446 | 1 | 1 | `comlink.go`, `stream.go` |
| `fides` | 6 | 758 | 1 | 1 | `appeals.go`, `attestation.go`, `binding.go`, `coverage.go`, `publication.go` |
| `internal/accordaction` | 1 | 39 | 0 | 0 | `action.go` |
| `internal/activeconv` | 7 | 2,468 | 4 | 14 | `env.go`, `file_length.go`, `workspace.go` |
| `internal/aggregation` | 1 | 301 | 0 | 0 | `aggregation.go` |
| `internal/buildbroker` | 6 | 4,580 | 3 | 11 | `fingerprint.go`, `receipt.go`, `scratch.go` |
| `internal/codexmodel` | 2 | 181 | 2 | 6 | — |
| `internal/crossover` | 8 | 1,449 | 0 | 0 | `dissent.go`, `observe.go`, `panel.go`, `plan.go`, `pressure.go`, `priority.go`, `recognition.go`, `report.go` |
| `internal/daemon` | 1 | 1,394 | 1 | 5 | — |
| `internal/discovery` | 1 | 205 | 1 | 2 | — |
| `internal/execagents` | 24 | 11,993 | 9 | 29 | `bft_authority_bootstrap.go`, `bft_authority_handlers.go`, `bft_authority_persistence.go`, `client.go`, `custody_gate.go`, `custody_gate_helpers.go`, `custody_gate_signing.go`, `custody_gate_store.go`, `gate_payload.go`, `proof_verifier.go`, `proof_verifier_checks.go`, `proof_verifier_v3.go`, `protocol.go`, `threshold_custodian_crypto.go`, `threshold_custodian_shares.go` |
| `internal/execauth` | 1 | 469 | 1 | 2 | — |
| `internal/execruntime` | 1 | 345 | 1 | 1 | — |
| `internal/extcheck` | 3 | 573 | 0 | 0 | `cli.go`, `helper.go`, `host.go` |
| `internal/extdata` | 1 | 132 | 0 | 0 | `validate.go` |
| `internal/extension` | 4 | 865 | 0 | 0 | `key.go`, `manifest.go`, `registry.go`, `stage.go` |
| `internal/exttest` | 1 | 109 | 0 | 0 | `plugin.go` |
| `internal/fabricaadmit` | 3 | 1,261 | 1 | 3 | `lock_other.go`, `lock_unix.go` |
| `internal/faribuild` | 1 | 85 | 0 | 0 | `build.go` |
| `internal/fidescli` | 3 | 448 | 0 | 0 | `input.go`, `issue.go`, `run.go` |
| `internal/fidesjson` | 1 | 91 | 0 | 0 | `decode.go` |
| `internal/fidestest` | 1 | 212 | 0 | 0 | `fixture.go` |
| `internal/hygiene` | 7 | 1,228 | 2 | 5 | `api.go`, `census.go`, `gocache.go`, `gotmp.go`, `rules_wave1.go` |
| `internal/leaseworker` | 8 | 1,675 | 3 | 7 | `launcher_lifetime_linux.go`, `launcher_unsupported.go`, `probe_linux.go`, `spec.go`, `stop_linux.go` |
| `internal/mcp` | 21 | 11,199 | 10 | 37 | `auth.go`, `bridge_session.go`, `dispatch_accords.go`, `dispatch_board.go`, `dispatch_codex.go`, `dispatch_compute.go`, `dispatch_fari.go`, `dispatch_normalize.go`, `fari_embed.go`, `mcp_apps.go`, `tools.go` |
| `internal/mcp/internal/schedtext` | 1 | 73 | 0 | 0 | `text.go` |
| `internal/mcp/schedgen` | 1 | 61 | 0 | 0 | `main.go` |
| `internal/nexumledger` | 3 | 1,063 | 3 | 5 | — |
| `internal/notify` | 1 | 108 | 0 | 0 | `comlink.go` |
| `internal/portusfetch` | 1 | 430 | 0 | 0 | `portusfetch.go` |
| `internal/provenance` | 2 | 222 | 0 | 0 | `finalize.go`, `record.go` |
| `internal/recheck` | 4 | 661 | 2 | 3 | `contracts.go`, `verify.go` |
| `internal/relay` | 15 | 9,209 | 6 | 24 | `audit.go`, `idp.go`, `idp_github.go`, `idp_oidc.go`, `server.go`, `store.go`, `store_oauth.go`, `templates.go`, `upstream.go` |
| `internal/release` | 5 | 4,589 | 4 | 14 | `verify.go` |
| `internal/reproduction` | 2 | 383 | 0 | 0 | `reproduction.go`, `stage.go` |
| `internal/schema` | 1 | 796 | 1 | 1 | — |
| `internal/scriptum` | 11 | 2,075 | 0 | 0 | `cluster.go`, `codex.go`, `diff.go`, `fari.go`, `file.go`, `merge.go`, `registry.go`, `replay.go`, `ring_draft.go`, `ring_node.go`, `ring_publication.go` |
| `internal/scriptum/link` | 3 | 338 | 0 | 0 | `call.go`, `mesh.go`, `mesh_google3.go` |
| `internal/scriptum/ringtest` | 1 | 173 | 0 | 0 | `handoff.go` |
| `internal/supervisor` | 8 | 4,231 | 5 | 12 | `pgid_darwin.go`, `pgid_procfs.go`, `proc_child.go` |
| `internal/swarm/projectiongen` | 1 | 73 | 0 | 0 | `main.go` |
| `internal/telemetry` | 5 | 781 | 3 | 5 | `sink.go`, `telemetry.go` |
| `internal/worktree` | 11 | 5,675 | 6 | 12 | `git_exec.go`, `metadata.go`, `overlay_linux.go`, `overlay_other.go`, `sqlite_registry.go` |
| `internal/worktree/model` | 1 | 17 | 0 | 0 | `types.go` |
| `runtime/activity` | 1 | 66 | 0 | 0 | `loop.go` |
| `runtime/decision` | 1 | 119 | 1 | 1 | — |
| `runtime/dispatchtrack` | 3 | 373 | 2 | 2 | `review.go` |
| `runtime/taskpoll` | 1 | 68 | 1 | 3 | — |
| `tools/decisionfs` | 1 | 198 | 0 | 0 | `main.go` |

## Decision Sites

| file:line | function | inputs (facts) | outputs | shape (table, keywords, threshold, score, state, other) | purity (pure, reads state, side effects) | lines | existing test file | fari-ready (yes / needs arithmetic / no: reason) |
| --- | --- | --- | --- | --- | --- | ---: | --- | --- |
| claude/tui/internal/claudebidi/parser.go:608 | isRateLimitText | `msg string` | `bool` (HTTP 429 / quota / rate-limit match) | keywords | pure | 22 | none | no: uses HasSuffix and normalizes whitespace/case |
| claude/tui/internal/claudebidi/parser.go:631 | isRateLimitErrorPayload | `errVal any`, `errMsg string` | `bool` | keywords | pure | 15 | none | no: inspects dynamic JSON map and delegates |
| claude/tui/internal/claudebidi/session.go:118 | NormalizePermissionMode | `raw string` | canonical permission mode `string` | table | pure | 22 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| claude/tui/internal/claudebidi/session.go:142 | ValidatePermissionForUID | `mode string`, `euid int` | `error` (rejects `bypassPermissions` as root UID 0) | threshold | pure | 6 | claude/tui/internal/tui/tui_test.go (cross-pkg) | no: delegates to NormalizePermissionMode and returns error |
| claude/tui/internal/tui/client.go:893 | (*DaemonClient).sseReconnectDelay | `kind string`, `retryDelay time.Duration`, `c` backoff config, `rand` | `(delay, nextRetry time.Duration)` | threshold | reads state | 13 | none | no: reads state |
| claude/tui/internal/tui/model_events.go:473 | isPostToolUseForwardable | `toolName string` | `bool` (`Write`/`Edit`/`MultiEdit`/`NotebookEdit`/`Bash`) | table | pure | 8 | none | no: normalizes whitespace via TrimSpace |
| claude/tui/internal/tui/views.go:692 | (*Model).statusBadge | `status string`, `m.styles` | styled status badge `string` | table | reads state | 12 | none | no: reads state |
| cmd/claude-gen/main.go:418 | claudeAgentModel | `spec plugingen.AgentSpec` (`ConfiguredModel`, `QuotaClass`, `Name`) | `haiku` or `inherit` | table | pure | 8 | none | no: normalizes case/whitespace via TrimSpace/EqualFold |
| cmd/claude-gen/main.go:427 | claudeAgentEffort | `spec plugingen.AgentSpec` | `low`, `medium`, or `high` | table | pure | 32 | none | no: delegates to claudeAgentModel and normalizes whitespace/case |
| cmd/codex-gen/main.go:601 | isMutatingBuiltinTool | `name string` | `bool` | table | pure | 8 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| cmd/codex-gen/main.go:610 | inferDefaultRole | `spec agentSpec` (`Name`) | `coordinator`/`verifier`/`healer`/`broker`/`actuator`/`operator`/`planner`/`worker` | keywords | pure | 29 | main_test.go | yes |
| cmd/codex-gen/main.go:651 | codexSandboxMode | `spec agentSpec` (`HasMutatingTool`) | `workspace-write` or `read-only` | table | pure | 6 | none | yes |
| cmd/codex-gen/main.go:658 | codexReasoningEffort | `spec agentSpec` | `low`/`medium`/`high`/`xhigh` | table | pure | 33 | main_test.go | no: normalizes whitespace/case via TrimSpace and ToLower |
| cmd/cursor-gen/main.go:558 | isMutatingBuiltinTool | `name string` | `bool` | table | pure | 8 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| cmd/cursor-gen/main.go:567 | inferDefaultRole | `a agentSpec` (`Name`) | `coordinator`/`verifier`/`healer`/`broker`/`actuator`/`operator`/`planner`/`worker` | keywords | pure | 29 | main_test.go | yes |
| cmd/cursor-gen/main.go:597 | cursorAgentModel | `spec agentSpec` | `fast` or `inherit` | table | pure | 8 | none | no: normalizes case/whitespace via TrimSpace/EqualFold |
| cmd/dag-ctl/agents.go:484 | isExplicitRequirementReason | `code string` | `bool` (`required`/`explicit`/`locked_rules`) | keywords | pure | 8 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| cmd/dag-ctl/context_serve.go:562 | shouldRetryStaleEndpoint | `ctx context.Context`, `status int`, `err error` | `bool` | table | reads state | 6 | none | no: reads state |
| cmd/dag-ctl/jev_cmd.go:791 | shouldFallbackToRunner | `err error` | `bool` (true unless non-404 `*httpStatusError`) | table | pure | 10 | none | no: inspects error interface via errors.As |
| cmd/dag-ctl/jev_policy.go:81 | normalizePolicyModeFlag | `raw, flagName string` | `(string, error)` (`off`/`shadow`/`ab`/`active`) | table | pure | 9 | none | no: normalizes whitespace/case and returns error tuple |
| cmd/dag-ctl/jev_policy.go:91 | validateConfFlag | `v float64`, `flagName string` | `error` (`0 < v <= 1.0`, finite) | threshold | pure | 6 | none | no: float64 comparison and math.IsNaN/IsInf |
| cmd/dag-runner/bridge_lifecycle.go:49 | isLiveHandsetConflict | `err error` | `bool` | keywords | pure | 10 | comlink_lifecycle_test.go | no: inspects error interface via errors.As and ToLower |
| cmd/dag-runner/bridge_lifecycle.go:60 | isPermanentComlinkStartError | `err error` | `bool` | keywords | pure | 30 | comlink_lifecycle_test.go | no: errors.Is/As chains and loops markers |
| cmd/dag-runner/bridge_lifecycle.go:91 | isTransientComlinkStartError | `err error` | `bool` | keywords | pure | 48 | comlink_lifecycle_test.go | no: errors.Is/As chains and uses HasSuffix |
| cmd/dag-runner/bridge_lifecycle.go:140 | nextComlinkBackoff | `current, maxDelay time.Duration` | `time.Duration` doubled and capped at `maxDelay` | threshold | pure | 10 | comlink_lifecycle_test.go | needs arithmetic |
| cmd/dag-runner/main.go:310 | resolveApprovalPolicy | `host string`, host approval env vars | policy string | table | reads state | 14 | main_test.go | no: reads state |
| cmd/dag-runner/memlimit.go:76 | resolveMemoryLimit | `goMemLimitEnv, nectereMemLimitEnv, cgroupMaxPath string`, cgroup file | `(int64, source string, shouldSet bool)` | threshold | reads state | 34 | memlimit_test.go | no: reads state |
| cmd/internal/plugingen/plugingen.go:411 | isMutatingBuiltinTool | `name string` | `bool` | table | pure | 8 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| cmd/internal/plugingen/plugingen.go:420 | inferDefaultRole | `a AgentSpec` (`Name`) | `coordinator`/`verifier`/`healer`/`broker`/`actuator`/`operator`/`planner`/`worker` | keywords | pure | 29 | cmd/codex-gen/main_test.go, cmd/cursor-gen/main_test.go, cmd/plugin-gen/main_test.go (cross-pkg) | yes |
| cmd/nectere-compute/run.go:543 | verifyDecisionForPeer | `c exchange.Config`, `pc exchange.PeerConfig`, `job`, `jobDigest`, `d *compute.Decision`, `wantFence` | `error` (signature, zero-cost, fence, state transitions) | state | pure | 42 | none | no: verifies crypto signature, checks time.Time, returns error |
| cmd/nectere-exec/main.go:139 | matchArgv0Role | `argv0 string` | `(execRoleSpec, bool)` | table | pure | 8 | main_test.go | no: delegates to normalizeBinaryBase and static map lookup |
| cmd/nectere-hook/claude.go:26 | isWorkerBearerBypass | `NECTERE_WORKER_BEARER` env var | `bool` | keywords | reads state | 3 | none | no: reads state |
| cmd/nectere-hook/claude.go:56 | isNectereServerName | `serverName string` | `bool` | keywords | pure | 4 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| cmd/nectere-hook/claude.go:61 | resolveHookNectereTool | `in hookInput`, `serverName string` | `(targetTool string, isLazy bool, isNectere bool)` | table | pure | 46 | none | no: inspects dynamic Args map and returns 3-tuple |
| cmd/nectere-hook/codex.go:99 | normalizeHookFormat | `raw string`, `hookAliases` map | canonical hook format `string` | table | reads state | 10 | cursor_test.go | no: reads state |
| cmd/nectere-hook/codex.go:110 | normalizeHookEvent | `raw string` | canonical hook event name `string` | table | pure | 26 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| cmd/nectere-hook/codex.go:137 | isPreModelRequestEvent | `cliEvent, jsonEventName string` | `bool` | keywords | pure | 9 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| cmd/nectere-hook/codex.go:433 | isShellToolName | `name string` | `bool` | table | pure | 8 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| cmd/nectere-hook/codex.go:442 | pickBestEditedPath | `cands []string`, `cwd string`, `wsPaths []string` | preferred edited path `string` | score | pure | 17 | none | no: iterates dynamic cands slice and resolves paths |
| cmd/nectere-hook/codex.go:551 | isNormalStopReason | `reason string` | `bool` | table | pure | 8 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| cmd/nectere-hook/cursor.go:112 | isPostToolUseFailureEvent | `raw string` | `bool` | keywords | pure | 8 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| cmd/nectere-hook/cursor.go:121 | isCursorUniqueEvent | `raw string`, Claude hook env vars | `bool` | table | reads state | 6 | none | no: reads state |
| cmd/nectere-hook/cursor.go:418 | isCursorMCPTool | `toolName, serverName string` | `bool` | keywords | pure | 13 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| cmd/nectere-hook/cursor.go:432 | resolveCursorNectereTool | `in hookInput`, `cin cursorHookInput` | `(targetTool string, isLazy bool, isNectere bool)` | table | pure | 46 | none | no: inspects dynamic Args map and returns 3-tuple |
| cmd/nectere-hook/file_length.go:19 | isSourceEdit | `tool string` | `bool` | table | pure | 8 | none | no: normalizes whitespace/case and delegates to isShellToolName |
| cmd/nectere-hook/main.go:34 | normalizeBuiltinHookFormat | `s string` | `(string, bool)` | table | pure | 18 | none | no: returns tuple (string, bool) |
| cmd/nectere-hook/main.go:336 | allowWithoutSignature | `isLazy bool`, `args map[string]any` | allow/strip-root-conv response `map[string]any` | table | pure | 27 | none | no: inspects and copies dynamic map[string]any |
| cmd/nectere-hook/main.go:430 | isNectereServer | `serverName string` | `bool` | keywords | pure | 9 | none | no: uses HasSuffix and normalizes whitespace/case |
| cmd/nectere-hook/main.go:440 | isNectereDirectTool | `name string` | `bool` | keywords | pure | 10 | claude_opencode_test.go | no: normalizes whitespace/case via TrimSpace and ToLower |
| cmd/nectere-hook/session_advisories.go:29 | hygieneSessionAdvisory | `in hookInput`, `host string`, shard & seen state | advisory text `string` or `""` | threshold | side effects | 40 | none | no: side effects |
| cmd/nectere-hook/worktree_cleanup.go:95 | worktreeCleanupSessionAdvisory | `in hookInput`, `host string`, advisory mode & seen state | advisory text `string` or `""` | threshold | side effects | 86 | worktree_cleanup_test.go | no: side effects |
| cmd/nectere-mcp/main.go:215 | isCallerIdentityRejection | `out mcp.CallResult` | `bool` | keywords | pure | 11 | none | no: iterates dynamic Content slice |
| cmd/nectere-mcp/main.go:227 | shouldAutoStartDaemon | `NECTERE_MCP_AUTO_DAEMON`, `NECTERE_HOST` env | `bool` | table | reads state | 13 | auto_daemon_test.go, main_test.go | no: reads state |
| cmd/nectere-mcp/main.go:296 | comlinkProbeEnvEnabled | `NECTERE_MCP_COMLINK_PROBE` env var | `bool` | keywords | reads state | 8 | none | no: reads state |
| cmd/nectere-mcp/main.go:305 | comlinkDualLaneEnvEnabled | `NECTERE_COMLINK_DUAL_LANE` env var | `bool` | keywords | reads state | 8 | none | no: reads state |
| cmd/nectere-mcp/session.go:31 | resolveBridgeSessionID | `NECTERE_MCP_SESSION_ID` / host session env vars | session ID `string` or `""` | table | reads state | 15 | session_test.go | no: reads state |
| cmd/nectere-relay/main.go:350 | validateTransportSecurity | `listenAddr string`, `opts cliOptions`, `cfg *relay.Config` | `error` (requires TLS, trusted proxy, or loopback listen addr) | table | pure | 16 | none | no: parses host/port and calls activeconv.IsLoopbackURL |
| cmd/nectere-relay/main.go:401 | upstreamModeLabel | `isDirectHTTP bool` | `direct_http` or `comlink_v3` | table | pure | 6 | none | yes |
| cmd/nectere-sup/supervisor.go:539 | (*FleetSupervisor).driveRolloutForTarget | `ctx`, `targetVer string`, `baselineRollbacks int`, `s.rollbackMgr`, `s.rolloutCtrl` | `error` (evals rollout decision -> sleep/drain/freeze/activate) | state | side effects | 97 | none | no: side effects |
| cmd/plugin-gen/main.go:461 | isMutatingBuiltinTool | `name string` | `bool` | table | pure | 8 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| cmd/plugin-gen/main.go:470 | inferDefaultRole | `a canonicalAgent` (`Name`) | `coordinator`/`verifier`/`healer`/`broker`/`actuator`/`operator`/`planner`/`worker` | keywords | pure | 29 | main_test.go | yes |
| cmd/plugin-gen/main.go:500 | inferAgentTier | `a canonicalAgent` (`IsExecutable`, `QuotaClass`, `Name`) | `trivial`/`standard`/`complex`/`critical` | table | pure | 21 | none | no: normalizes whitespace/case via TrimSpace/ToLower/EqualFold |
| cmd/plugin-gen/overlay.go:211 | resolveOverlayModel | `a canonicalAgent`, `profile modelprofile.Profile` | resolved model code `string` | table | pure | 19 | none | no: iterates AgentModelOverrides map and calls profile lookup |
| cmd/plugin-gen/overlay.go:316 | mapCommandExecutionPolicy | `policy string` | IDE auto-execution enum `string` or `""` | table | pure | 14 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| cmd/plugin-gen/targets.go:310 | cursorModelForAgent | `a canonicalAgent`, `profile modelprofile.Profile` | `fast` or `inherit` | table | pure | 14 | none | no: iterates AgentModelOverrides map and calls inferAgentTier |
| cmd/plugin-gen/targets.go:710 | codexEffortForAgent | `a canonicalAgent`, `profile modelprofile.Profile` | `low`/`medium`/`high`/`xhigh` | table | pure | 29 | none | no: iterates AgentModelOverrides map and calls inferAgentTier |
| cmd/plugin-gen/targets.go:740 | codexSandboxForAgent | `a canonicalAgent` (`HasMutatingTool`) | `workspace-write` or `read-only` | table | pure | 6 | none | yes |
| fari/grammar.go:6 | (*Stream).check | `t turn`, `s.frames`, `s.pending`, `s.authors`, `s.answered` | `error` (protocol state-transition and frame validity rules) | state | reads state | 47 | none | no: reads state |
| fides/standing.go:244 | providerFamily | `name string` | canonical provider family (`google`/`anthropic`/`openai`/`composer`/`""`/`other`) | table | pure | 16 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/activeconv/advisory_experiment.go:41 | ParseAdvisoryMode | `envKey string`, `defaultMode AdvisoryMode`, `os.Getenv` | `AdvisoryMode` (`off`/`shadow`/`advisory`/`auto`) | table | reads state | 14 | advisory_experiment_test.go | no: reads state |
| internal/activeconv/advisory_experiment.go:57 | (AdvisoryMode).EmitsAdvisory | `m AdvisoryMode` | `bool` (`AdvisoryWarn` or `AdvisoryAuto`) | table | pure | 3 | advisory_experiment_test.go | yes |
| internal/activeconv/advisory_experiment.go:62 | (AdvisoryMode).AllowsAuto | `m AdvisoryMode` | `bool` (`AdvisoryAuto`) | table | pure | 3 | advisory_experiment_test.go | yes |
| internal/activeconv/advisory_experiment.go:75 | IsActiveMemberStatus | `status string` | `bool` (delegates to `isActiveMemberStatus`) | table | pure | 3 | none | no: delegates to isActiveMemberStatus |
| internal/activeconv/hygiene.go:293 | HygieneAdvice | `shard HostHygieneShard`, `goWorkspace bool`, `NECTERE_HYGIENE_ADVISORIES` env | advisory text `string` or `""` | threshold | reads state | 32 | none | no: reads state |
| internal/activeconv/meta.go:208 | IsSyntheticConvID | `convID string` | `bool` (empty, `comlink:`, `exec:`, or `relay:` prefix) | keywords | pure | 4 | meta_test.go | no: normalizes whitespace via TrimSpace |
| internal/activeconv/meta.go:213 | IsExecConvID | `convID string` | `bool` (`exec:` prefix) | keywords | pure | 3 | meta_test.go | no: normalizes whitespace via TrimSpace |
| internal/activeconv/meta.go:247 | NormalizeMeta | `convID string`, `meta Meta` (`Swarms`, `Depth`, `Status`) | `Meta` picking deepest active swarm entry | score | pure | 22 | none | no: iterates dynamic Swarms slice |
| internal/activeconv/meta.go:270 | isActiveMemberStatus | `status string` | `bool` (false for `killed`/`completed`/`cancelled`/`pruned`/`failed`) | table | pure | 8 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/activeconv/meta.go:630 | AllowCrossHostRuntime | `NECTERE_ALLOW_CROSS_HOST_RUNTIME` env var | `bool` (`1`/`true`/`yes`/`on`) | table | reads state | 8 | meta_test.go | no: reads state |
| internal/activeconv/meta.go:725 | isAntigravityRuntimeHost | `host string` | `bool` (empty, `antigravity`, `agy`, or canonical host ID) | table | pure | 8 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/activeconv/meta.go:1002 | NormalizeToolName | `name string` | canonical `nex_*` tool name `string` | keywords | pure | 18 | meta_test.go | no: slices at dynamic prefix separator index |
| internal/activeconv/source_lines.go:54 | hasGeneratedHeader | `data []byte` | `bool` (generated-file comment marker match) | keywords | pure | 16 | none | no: slices bytes and iterates header lines |
| internal/activeconv/source_lines.go:71 | isSourcePath | `rel string` | `bool` (source file eligibility excluding vendor/generated/test dirs & suffixes) | keywords | pure | 31 | none | no: splits path segments and checks HasSuffix/extension table |
| internal/buildbroker/broker.go:470 | (*Broker).effectiveCapFor | `workDir string`, `b.cap`, `runtime.NumCPU()`, load avg (`/proc/loadavg`) | concurrency cap `int` (scaled down under high load) | threshold | reads state | 14 | none | no: reads state |
| internal/buildbroker/sandbox_runner.go:484 | isSandboxForbiddenEnvKey | `upper string` | `bool` (banned env key or sandbox cargo/npm overrides) | keywords | pure | 20 | none | no: delegates to isForbiddenEnvKey using HasSuffix |
| internal/buildbroker/sandbox_runner.go:677 | isProcMountFailure | `stderr string` | `bool` (distinguishes `/proc` mount failure from userns failure) | keywords | pure | 10 | none | no: lowercases stderr via ToLower |
| internal/buildbroker/sandbox_runner.go:688 | isUnshareNamespaceFailure | `stderr string` | `bool` (`unshare:` / `uid_map` / `gid_map` / `setgroups` match) | keywords | pure | 8 | none | no: lowercases stderr via ToLower |
| internal/buildbroker/sandbox_runner.go:1130 | validateTarHeaderModeType | `hdr *tar.Header` (`Typeflag`, `Mode`), `path string` | `error` (regular/dir vs device/FIFO/symlink rejection) | table | pure | 21 | none | no: bitwise mask check on Mode |
| internal/buildbroker/validation.go:118 | isForbiddenEnvKey | `upper string` | `bool` (banned env keys, `GIT_`, `CGO_`, `CARGO_TARGET_*`, `NPM_CONFIG_*`) | keywords | pure | 18 | none | no: uses HasSuffix check and static map lookup |
| internal/buildbroker/validation.go:153 | IsAllowedCommand | `exe string` | `bool` (allowlisted bare build command) | keywords | pure | 7 | none | no: checks ContainsAny and static map lookup |
| internal/buildbroker/validation.go:359 | isForbiddenFlagToken | `tok string` | `bool` (`-exec`/`--exec`/`-toolexec`/`-vettool`) | keywords | pure | 13 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/buildbroker/validation.go:373 | hasForbiddenLinkerFlag | `val string` | `bool` (`-extld` or `-plugin`) | keywords | pure | 4 | none | no: lowercases value via ToLower |
| internal/buildbroker/validation.go:378 | validateAndNormalizeArgv | `wsDir string`, `homeDir string`, `argv []string` | `([]string, error)` (command allowlist & path traversal policy) | table | reads state | 119 | none | no: reads state |
| internal/buildbroker/validation.go:498 | validateCommandSpecificArg | `wsDir string`, `exe string`, `args []string`, `idx int` | `error` (per-tool flag & workspace containment policy) | table | reads state | 104 | none | no: reads state |
| internal/codexmodel/effort.go:36 | SupportsEffort | `model lsclient.ModelInfo`, `effort string` | `bool` | table | pure | 3 | codexmodel_test.go | no: checks dynamic SupportedReasoningEfforts slice |
| internal/codexmodel/effort.go:42 | TierEffort | `tier string`, `model lsclient.ModelInfo` | closest supported reasoning effort `string` | score | pure | 24 | codexmodel_test.go | no: loops distance search over dynamic effort slice |
| internal/codexmodel/tier.go:16 | Rank | `id string`, `label string` | cost/capability rank `int` (`1..4`) | keywords | pure | 31 | codexmodel_test.go | no: tokenizes concatenated string and parses generation |
| internal/codexmodel/tier.go:50 | LatestFamily | `models []lsclient.ModelInfo`, `family string` | `(lsclient.ModelInfo, bool)` winning available family model | score | pure | 23 | codexmodel_test.go | no: iterates dynamic models slice |
| internal/codexmodel/tier.go:75 | RankOrder | `tier string` | `[]int` fallback rank preference order | table | pure | 12 | codexmodel_test.go | no: returns int slice |
| internal/codexmodel/tier.go:90 | Compare | `a, b lsclient.ModelInfo` | `int` (`-1`, `0`, `1`) preferring newer generation then default | score | pure | 14 | codexmodel_test.go | no: parses generation numbers from model IDs |
| internal/daemon/daemon.go:115 | normalizeBuiltinHost | `s string` | `(canonical string, ok bool)` | table | pure | 18 | none | no: returns tuple (string, bool) |
| internal/daemon/daemon.go:134 | lookupHostLocked | `raw string`, `hostAliases` map | `(canonical string, defaultDataDir string, known bool)` | table | reads state | 36 | none | no: reads state |
| internal/daemon/daemon.go:232 | normalizeExplicitHost | `raw string`, `hostAliases` map | `(canonical string, dataDir string, error)` | table | reads state | 14 | none | no: reads state |
| internal/daemon/daemon.go:254 | resolveHostWithAliasDataDir | `explicit string`, `hostAliases`, host marker env vars | `(host string, aliasDataDir string)` | table | reads state | 76 | none | no: reads state |
| internal/daemon/daemon.go:441 | defaultHostDataDir | `host string`, `aliasDataDir string`, env vars, `os.UserHomeDir()` | data directory path `string` | table | reads state | 65 | none | no: reads state |
| internal/discovery/discovery.go:76 | rank | `in *Input`, `now time.Time` | `(*result, error)` sorted/filtered Forum candidates | score | pure | 81 | none | no: sorts/filters dynamic listings and uses errors.Is |
| internal/discovery/discovery.go:161 | LiveCandidates | `input []byte`, `live map[string]bool`, `now time.Time` | `([]string, error)` eligible live Comlink numbers | score | side effects | 45 | discovery_test.go | no: side effects |
| internal/execagents/actuator.go:186 | VerifyAccordForActuation | `in ActuatorPayload` | `(nex.AccordView, commitment string, error)` | table | pure | 36 | none | no: verifies crypto bundle and iterates pin comparisons |
| internal/execagents/actuator.go:223 | normalizeActuationAction | `kind string`, `dryRun bool` | canonical actuation action `string` or `""` | table | pure | 13 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/execagents/bft_authority.go:483 | normalizeBFTAction | `in BFTAuthorityInput` | `(action string, error)` | table | pure | 33 | none | no: inspects struct pointers, slices, and normalizes whitespace/case |
| internal/execagents/bft_authority.go:517 | normalizeBFTQuorumMode | `raw string` | `(nex.QuorumMode, error)` (`bft` or `majority`) | table | pure | 10 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/execagents/bft_authority.go:619 | classifyRefusalAction | `err error` | action status (`refuse_self_heal`/`refuse_safety`/`refuse_stall`/`error`) | table | pure | 14 | none | no: errors.Is sentinel chain |
| internal/execagents/budget_treasurer.go:132 | CostTierWeight | `tier string` | `uint64` WTU multiplier (`1`/`2`/`4`/`8`) | table | pure | 12 | execagents_test.go | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/execagents/budget_treasurer.go:166 | ModelWTUWeight | `model string`, global `modelWTUWeightResolver` | `float64` WTU multiplier (default `1.0`) | table | reads state | 11 | execagents_test.go | no: reads state |
| internal/execagents/budget_treasurer.go:205 | (*BudgetTreasurerEngine).evaluate | `swarmID string`, `in BudgetTreasurerInput`, `now time.Time`, `e.history` | `BudgetTreasurerReport` (`ok`/`warn_80`/`critical_95`/`exceeded`/`idle_expired`/`deadline_exceeded`) | threshold | side effects | 83 | none | no: side effects |
| internal/execagents/budget_treasurer.go:309 | checkBudgetExpiry | `b TreeBudgetSnapshot`, `now time.Time` | `(deadlineExceeded bool, idleExpired bool)` | threshold | pure | 9 | none | no: time.Time parsing and comparison |
| internal/execagents/budget_treasurer.go:319 | computeMinTTESecs | `maxTok, usedTok uint64`, `tpm float64`, `maxWTU, usedWTU uint64`, `wpm float64` | min estimated time to exhaustion `int64` seconds | threshold | pure | 15 | none | needs arithmetic |
| internal/execagents/custody_gate_apply.go:616 | (*CustodyGateEngine).actuate | `ctx`, `req`, `env`, `digest`, `reassembled`, `bundle` | `(receiptJSON string, actID string, err error)` | table | side effects | 13 | custody_gate_test.go | no: side effects |
| internal/execagents/custody_gate_apply.go:834 | selectBundleCommitOID | `refs []string`, `branch string` | `(oid string, err error)` | table | pure | 52 | none | no: iterates ref slice and parses lines |
| internal/execagents/event_sentinel.go:231 | (*EventSentinelEngine).evaluate | `swarmID string`, `in EventSentinelInput`, `now time.Time`, `e.state` | `EventSentinelReport` (`ok`/`warn`/`critical` anomalies + actions) | threshold | side effects | 71 | none | no: side effects |
| internal/execagents/event_sentinel.go:313 | normalizeSentinelThresholds | `t SentinelThresholds` | `SentinelThresholds` with default floor/gap invariants | threshold | pure | 13 | none | needs arithmetic |
| internal/execagents/liveness_detector.go:152 | AnalyzeWaitForGraph | `swarmID string`, `in LivenessInput`, `now time.Time` | `LivenessReport` (cycles, orphan/stall findings, healing actions) | state | pure | 159 | execagents_test.go | no: iterates dynamic slices/maps and runs Tarjan SCC |
| internal/execagents/liveness_detector.go:407 | isKilledOrAbsent | `members map[string]LivenessMemberNode`, `name string` | `bool` | table | pure | 4 | none | no: inspects dynamic map and uses EqualFold |
| internal/execagents/mesh_broker.go:45 | NormalizeMeshPlacementPolicy | `raw string` | canonical policy (`auto_resource`/`prefer_mesh`/`local_only`/`mesh_only`) | table | pure | 6 | mesh_broker_scorehost_test.go | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/execagents/mesh_broker.go:53 | IsMeshPeerDegraded | `p MeshPeerSnapshot`, `localUnderPressure bool` | `bool` (overload / PSI / swap / local pressure) | threshold | pure | 6 | mesh_broker_scorehost_test.go | needs arithmetic |
| internal/execagents/mesh_broker.go:272 | ScoreComlinkPeers | `swarmID string`, `in MeshBrokerInput`, `now time.Time` | `MeshBrokerReport` (winning peer + ranked candidates) | score | pure | 58 | mesh_broker_scorehost_test.go, wave2_execagents_test.go | no: iterates dynamic Candidates slice |
| internal/execagents/mesh_broker.go:331 | evaluateMeshCandidate | `cand`, `localHost`, `filters`, `reqQuota`, `prefFamily`, `sticky`, `now` | `ScoredMeshCandidate` (eligibility + soft score) | score | pure | 72 | none | no: iterates dynamic slices/maps and scores candidates |
| internal/execagents/mesh_broker.go:404 | selectStickyMeshWinner | `eligible []ScoredMeshCandidate`, `stickyPeer string`, `stickyBonus float64` | `(winner ScoredMeshCandidate, stickyKept bool)` | score | pure | 14 | none | no: iterates dynamic eligible slice with sticky bonus |
| internal/execagents/mesh_broker.go:419 | filterRemoteMeshPeer | `cand`, `localHost`, `filters`, `now` | ineligibility reason `string` or `""` | table | pure | 52 | none | no: inspects maps, slices, and clock time |
| internal/execagents/mesh_broker.go:479 | extractMeshQuotaPct | `p MeshPeerSnapshot`, `fam string` | `(float64, bool)` remaining family quota % | threshold | pure | 21 | none | no: iterates dynamic quota map |
| internal/execagents/threshold_custodian.go:367 | selectThresholdAccords | `in ThresholdCustodianInput` | `([]thresholdAccordJSON, error)` sorted matching Accords | table | pure | 47 | none | no: iterates dynamic Accords slice/map |
| internal/execagents/threshold_custodian.go:415 | isThresholdAccord | `acc thresholdAccordJSON` | `bool` (`threshold_paillier` privacy/mode or `ThresholdT >= 2`) | table | pure | 10 | none | no: dereferences ProposalPolicy pointer and normalizes whitespace/case |
| internal/execagents/threshold_custodian.go:426 | evaluateThresholdAccordGates | `acc`, `snap thresholdSwarmSnapshotJSON`, `requireVotes bool`, `pkModulusHex string` | blockers `[]string` + readiness verdict | state | pure | 94 | none | no: iterates ballots/voters slices and parses big.Int modulus |
| internal/execagents/threshold_custodian.go:541 | requiredBallotQuorum | `acc thresholdAccordJSON` | quorum count `int` | threshold | pure | 9 | none | no: inspects len(acc.Voters) slice |
| internal/execagents/threshold_custodian.go:551 | accordHasPendingDeferredEvidence | `acc thresholdAccordJSON`, `tasks map[string]thresholdTaskJSON` | `(bool, reason string)` | state | pure | 66 | none | no: iterates dynamic Evidence/Tasks maps and slices |
| internal/execagents/verify_worker.go:772 | isVerifyHTTP400Error | `err error` | `bool` (`"returned HTTP 400:"` match) | keywords | pure | 6 | none | no: reads error interface via err.Error() |
| internal/execauth/execauth.go:300 | (*Issuer).Verify | `token string`, issuer key/clock/revocation maps | `(Claims, error)` (sig, expiry, swarm/token/member/gen revocation) | state | reads state | 33 | execauth_test.go | no: reads state |
| internal/execauth/execauth.go:415 | IsExecToken | `raw string` | `bool` (`NC-2.` prefix) | keywords | pure | 1 | execauth_test.go | no: normalizes whitespace via TrimSpace |
| internal/execruntime/process.go:49 | (BuiltinRole).Valid | `r BuiltinRole` | `bool` (10 allowed multicall roles) | table | pure | 17 | none | yes |
| internal/fabricaadmit/admitter.go:274 | ReserveRequestFromSpec | `owner, requestID string`, `spec`, `ttl`, `priority`, `preemptible`, `maxBudget`, `allowedMachines`, `requiredLabels` | `(fabrica.ReserveRequest, error)` | threshold | pure | 44 | none | no: converts units with arithmetic and iterates devices slice |
| internal/fabricaadmit/admitter.go:321 | (*Admitter).Reserve | `in ReserveInput`, persisted scheduler/budget ledgers | `(Grant, error)` | state | side effects | 154 | admitter_test.go | no: side effects |
| internal/fabricaadmit/admitter.go:782 | (*Admitter).Reconcile | `liveUnits map[string]bool`, persisted ledgers | `(ReconcileReport, error)` | state | side effects | 70 | admitter_test.go | no: side effects |
| internal/hygiene/policy.go:92 | policyFromEnv | `NECTERE_HYGIENE_*` / `NECTERE_GOCACHE_*` env vars | `Policy` with advisory modes & byte/age thresholds | table | reads state | 16 | none | no: reads state |
| internal/hygiene/policy.go:134 | capMode | `m Mode`, `ceiling Mode` | clamped `Mode` (`off < shadow < advisory < auto`) | threshold | pure | 9 | none | no: delegates rank lookup to modeRank |
| internal/hygiene/policy.go:144 | modeRank | `m Mode` | integer rank `0..3` | table | pure | 12 | none | yes |
| internal/hygiene/safety.go:49 | checkPathShape | `path string`, `env SafetyEnv`, filesystem Lstat | `error` (allowlist root, symlink, protected path, UID check) | table | reads state | 44 | none | no: reads state |
| internal/hygiene/safety.go:96 | allowsDescendant | `parent string`, `path string` | `bool` (`.cache` or `.gemini/.../plugin_data`) | table | pure | 13 | none | no: inspects filepath.Base and splits path |
| internal/leaseworker/launcher_linux.go:282 | UnitActive | `ctx context.Context`, `unit string` | `(active bool, known bool)` via `systemctl --user is-active` | state | side effects | 26 | none | no: side effects |
| internal/leaseworker/launcher_sandbox_linux.go:131 | workerSocketFilter | `runtime.GOARCH` | `(*os.File, error)` seccomp BPF memfd blocking sockets/io_uring | table | side effects | 43 | none | no: side effects |
| internal/leaseworker/verify.go:159 | (mountEntry).isReadOnly | `m.mountOptions` map | `bool` | table | pure | 3 | none | no: inspects mountOptions map |
| internal/leaseworker/verify.go:163 | (mountEntry).isReadWrite | `m.mountOptions`, `m.superOptions` maps | `bool` | table | pure | 4 | none | no: inspects mountOptions and superOptions maps |
| internal/leaseworker/verify.go:281 | systemdUnitInactive | `st systemdUnitStatus` (`MainPID`, `LoadState`, `ActiveState`, `SubState`) | `bool` | table | pure | 20 | unit_test.go | yes |
| internal/leaseworker/verify.go:304 | cgroupEmpty | `eventsData string`, `procsData string` | `bool` (`procsData` empty and `populated 0` line) | keywords | pure | 11 | unit_test.go | no: splits eventsData lines |
| internal/leaseworker/verify.go:318 | sandboxCommandAllowed | `exe string` | `bool` (inside mounted sandbox bin/lib/workspace prefixes) | keywords | pure | 11 | none | no: checks path.IsAbs and path.Clean |
| internal/mcp/arg_coerce.go:1121 | shouldOmitEmptyArrayForObjectProp | `key string`, `val any`, `propSchema map[string]any` | `bool` | table | pure | 33 | none | no: inspects dynamic schema map and reflect.ValueOf |
| internal/mcp/arg_coerce.go:1157 | aliasBoardIntentValue | `toolName, key, raw string` | `(canonical string, changed bool)` | table | pure | 26 | none | no: returns tuple and normalizes whitespace/case |
| internal/mcp/cursor_tickets.go:37 | isSidecarTokenAuth | `ctx context.Context` | `bool` | table | reads state | 7 | cursor_ticket_store_test.go | no: reads state |
| internal/mcp/dispatch_ops.go:113 | normalizeVerifyWorkspaceDir | `raw string` | normalized path `string` (strips `file://` URL) | table | pure | 13 | none | no: parses URL and trims whitespace |
| internal/mcp/dispatch_remote.go:15 | LocalMemberOnly | `tool string`, `args map[string]any` | `bool` (`nex_fari`/`nex_codex`/`scriptum_*` stay local) | table | pure | 21 | dispatch_codex_test.go | no: iterates dynamic args map |
| internal/mcp/dispatch_swarm.go:242 | hasPendingAttention | `snap *swarm.SwarmSnapshot` | `bool` | table | pure | 8 | none | no: iterates dynamic Attention slice |
| internal/mcp/dispatch_swarm.go:1001 | validatePlacementPolicyArg | `raw string` | `(string, error)` normalized placement policy | table | pure | 11 | none | no: normalizes via TrimSpace and returns error |
| internal/mcp/dispatch_tasks.go:148 | autoAssignTaskCostTier | `req *swarm.CreateTaskRequest` | auto-assigned tier `string` (`trivial`/`standard`/`""`) | table | side effects | 10 | none | no: side effects |
| internal/mcp/dispatch_tasks.go:873 | isBlockingDissentPolicy | `p string` | `bool` (empty, `block`, or `block_fast`) | table | pure | 4 | none | no: normalizes whitespace via TrimSpace |
| internal/mcp/dispatch_workers.go:553 | peerHasHostKind | `p swarm.FederationPeerInfo`, `hk string` | `bool` | keywords | pure | 11 | internal/swarm/cross_host_routing_test.go (cross-pkg) | no: iterates dynamic HostKinds slice |
| internal/mcp/dispatch_workers.go:565 | peerIsOnlineForHostKind | `p swarm.FederationPeerInfo` (`Online`, `State`, `Eligible`) | `bool` | table | pure | 10 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/mcp/dispatch_workers.go:576 | peerMatchesExplicitTarget | `p swarm.FederationPeerInfo`, `target string` | `bool` | keywords | pure | 15 | none | no: checks dynamic prefix length and EqualFold/ToLower |
| internal/mcp/dispatch_workers.go:592 | (*Executor).resolveWorkerHostKind | `ctx`, `transport`, `comlinkPeer`, `reqHKRaw`, `prefHKRaw` | `(transport string, peer string, error)` | table | reads state | 82 | host_kind_spread_test.go | no: reads state |
| internal/mcp/dispatch_workers.go:776 | isConcreteNonAutoModel | `model string` | `bool` | keywords | pure | 10 | none | no: normalizes whitespace/case via TrimSpace, EqualFold, and ToLower |
| internal/mcp/dispatch_workers.go:787 | resolveMemberSpawnPin | `top, item workerSpawnPinFlags`, `model, label string` | `(allowSpillover, strictModelPin bool, err error)` | table | pure | 22 | none | no: delegates to isConcreteNonAutoModel and returns error tuple |
| internal/mcp/executor.go:194 | (*Executor).isAntigravityHost | `e.Host` | `bool` | table | reads state | 4 | none | no: reads state |
| internal/mcp/executor.go:218 | (*Executor).dashboardURLForTool | `ctx`, `hasExecTokField bool`, `toolName, swarmID string`, `e.DashboardBaseURL` | dashboard URL `string` or `""` | table | reads state | 25 | dispatch_routes_test.go | no: reads state |
| internal/mcp/prefs.go:150 | IsValidModelIconPack | `raw string` | `bool` | table | pure | 8 | prefs_test.go | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/mcp/prefs.go:161 | NormalizeModelIconPack | `raw string` | icon pack (`elements`/`physics`/`text`) | table | pure | 10 | prefs_test.go | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/mcp/prefs.go:174 | DefaultUIPrefs | `NECTERE_*` env vars | `UIPrefs` | table | reads state | 12 | prefs_test.go | no: reads state |
| internal/mcp/prefs.go:189 | IsValidUIScale | `raw string` | `bool` (`auto`/`100%`/`125%`/`150%`) | table | pure | 11 | prefs_test.go | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/mcp/prefs.go:203 | NormalizeUIScale | `raw string` | scale (`auto`/`100`/`125`/`150`) | table | pure | 12 | prefs_test.go | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/mcp/prefs.go:217 | IsValidPlasmaBrightness | `v int` | `bool` (`20 <= v <= 200`) | threshold | pure | 3 | prefs_test.go | yes |
| internal/mcp/prefs.go:223 | NormalizePlasmaBrightness | `v int` | clamped brightness `int` (`20..200`, `100` if `<=0`) | threshold | pure | 12 | prefs_test.go | yes |
| internal/mcp/prefs.go:252 | IsValidGraphBgTheme | `raw string` | `bool` | table | pure | 14 | prefs_test.go | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/mcp/prefs.go:269 | NormalizeGraphBgTheme | `raw string` | canonical theme `string` | table | pure | 18 | prefs_test.go | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/mcp/prefs.go:290 | IsValidGraphBgTexture | `raw string` | `bool` | table | pure | 17 | prefs_test.go | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/mcp/prefs.go:310 | NormalizeGraphBgTexture | `raw string` | canonical texture `string` | table | pure | 24 | prefs_test.go | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/mcp/prefs.go:337 | ResolveGraphBgTexture | `dataDir string` | texture `string` from `ui_prefs.json` or env | table | reads state | 3 | prefs_test.go | no: reads state |
| internal/mcp/prefs.go:342 | IsValidProgressStyle | `raw string` | `bool` | table | pure | 8 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/mcp/prefs.go:352 | NormalizeProgressStyle | `raw string` | canonical progress style `string` | table | pure | 16 | none | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/mcp/prefs.go:370 | IsValidGraphOrientation | `raw string` | `bool` (`TD` or `LR`) | table | pure | 8 | none | no: normalizes whitespace/case via TrimSpace and ToUpper |
| internal/mcp/prefs.go:380 | NormalizeGraphOrientation | `raw string` | `TD` or `LR` | table | pure | 6 | none | no: normalizes whitespace/case via TrimSpace and EqualFold |
| internal/mcp/prefs.go:389 | IsValidMeshPlacementPolicy | `raw string` | `bool` | table | pure | 8 | prefs_mesh_test.go | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/mcp/prefs.go:400 | NormalizeMeshPlacementPolicy | `raw string` | canonical placement policy or `""` | table | pure | 14 | prefs_mesh_test.go | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/mcp/prefs.go:416 | (UIPrefs).EffectiveMeshPlacementPolicy | `p UIPrefs` | effective placement policy (`auto_resource` fallback) | table | pure | 6 | federation_peers_modea_test.go, prefs_mesh_test.go | no: delegates to NormalizeMeshPlacementPolicy |
| internal/mcp/replay.go:12 | ToolReplayPolicy | `payload []byte` | `(toolName string, safeToReplay bool)` | table | pure | 41 | none | no: unmarshals JSON and inspects dynamic Arguments map |
| internal/nexumledger/ledger.go:526 | checkWorkerDeadline | `ctx context.Context`, `deadline time.Time` | `error` (`nil`, `ctx.Err()`, or `context.DeadlineExceeded`) | threshold | reads state | 9 | none | no: reads state |
| internal/nexumledger/ledger.go:738 | mapOptionToDisposition | `opt string` | `remediate`/`retry`/`hold`/`refuse`/`renegotiate`/`continue` | keywords | pure | 14 | none | no: lowercases opt via ToLower |
| internal/nexumledger/sharded_ledger.go:49 | normalizeGoalStoreMode | `raw string` | `(mode string, error)` (`default` or `sharded`) | table | pure | 10 | none | no: normalizes whitespace/case and returns error tuple |
| internal/nexumledger/worker_lease.go:56 | (*RunLedger).CheckWorkerLease | `attempt *ActiveAttempt`, `grantDigest string`, `l` store/clock | `error` | state | reads state | 11 | worker_lease_test.go | no: reads state |
| internal/nexumledger/worker_lease.go:68 | (*RunLedger).checkWorkerAuthorityLocked | `a *ActiveAttempt`, `grantDigest string`, `l.tasks` store | `error` | state | reads state | 42 | none | no: reads state |
| internal/recheck/pipeline.go:111 | (Binding).ValidateTarget | `binding Binding` (`PipelineID`, `PipelinePath`, `Node`) | `error` (`nil` or `errInvalidBinding`) | table | pure | 18 | none | no: delegates to isValidTokenField and returns error |
| internal/recheck/pipeline.go:147 | sanitizeRequestError | `ctx context.Context`, `err, fallback error` | sanitized `error` | table | reads state | 13 | none | no: reads state |
| internal/recheck/plan.go:374 | executionErrorReason | `ctx context.Context`, `err error` | `canceled`/`timed_out`/`failed` reason `string` | table | reads state | 10 | none | no: reads state |
| internal/relay/config.go:395 | (*Config).IsInsecureLoopbackMode | `c *Config` (`PublicURL`, `InsecureDevLoopback`) | `bool` | table | pure | 10 | config_test.go | no: delegates to activeconv.IsLoopbackURL |
| internal/relay/config.go:409 | (*Config).MatchUser | `identity, token string` | `(MatchedUser, bool)` | table | pure | 40 | config_test.go | no: iterates dynamic UserRules slice and compares SHA-256 hashes |
| internal/relay/config.go:668 | normalizeOIDCAllowedAlgs | `raw []string` | `([]string, error)` | table | pure | 21 | none | no: iterates dynamic slice |
| internal/relay/config.go:704 | isValidPeerSlug | `slug string` | `bool` | keywords | pure | 6 | none | no: regex |
| internal/relay/mcp_handler.go:591 | (*MCPHandler).preflightAuthz | `auth AuthContext`, `body []byte`, `requests []jsonRPCRequest` | `error` (`nil`, `Forbidden`, `BadRequest`) | table | pure | 32 | none | no: iterates batch JSON requests |
| internal/relay/mcp_handler.go:977 | (*MCPHandler).isOriginAllowed | `r *http.Request`, `cfg *Config` | `bool` | table | pure | 33 | none | no: iterates dynamic AllowedOrigins slice and parses URLs |
| internal/relay/mcp_handler.go:1055 | negotiateHeaderProtocolVersion | `raw string` | `(version string, ok bool)` | table | pure | 12 | none | no: normalizes whitespace via TrimSpace and returns tuple |
| internal/relay/mcp_handler.go:1068 | negotiateInitProtocolVersion | `raw string` | MCP protocol version `string` | table | pure | 10 | none | no: normalizes whitespace via TrimSpace |
| internal/relay/oauth.go:48 | (AuthContext).HasScope | `a AuthContext`, `required string` | `bool` | table | pure | 11 | oauth_test.go | no: iterates dynamic Scopes slice |
| internal/relay/oauth.go:61 | (AuthContext).AllowsPeer | `a AuthContext`, `peer string` | `bool` | keywords | pure | 6 | none | no: iterates dynamic Peers slice |
| internal/relay/oauth.go:316 | (*OAuthHandler).AuthenticateBearer | `r *http.Request`, `h.policy` | `(AuthContext, error)` | table | reads state | 41 | oauth_test.go | no: reads state |
| internal/relay/oauth.go:360 | (*OAuthHandler).AuthenticateBearerForResource | `r *http.Request`, `expectedResource, peer string`, `h.store` | `(AuthContext, error)` | state | reads state | 88 | none | no: reads state |
| internal/relay/oauth.go:671 | validateDCRRedirectURI | `cfg *Config`, `rawURI string` | `error` (allowed redirect URI / loopback URL policy) | table | pure | 30 | none | no: parses URL and iterates EffectiveAllowedRedirectURIs slice |
| internal/relay/oauth.go:1154 | (*OAuthHandler).writeTokenGrantError | `w http.ResponseWriter`, `err error` | HTTP OAuth error response | table | side effects | 10 | none | no: side effects |
| internal/relay/oauth.go:1463 | isTrustedProxy | `ipStr string`, `trusted []string` | `bool` | table | pure | 18 | none | no: parses IPs/CIDRs and iterates trusted slice |
| internal/relay/scopes.go:120 | parseScopeCapabilities | `scopes []string` | `(scopeCapabilities, error)` | table | pure | 12 | none | no: iterates dynamic scopes slice |
| internal/relay/scopes.go:134 | NormalizeScopes | `raw []string` | `([]string, error)` | table | pure | 23 | none | no: iterates dynamic scopes slice |
| internal/relay/scopes.go:161 | FilterToolsForScopes | `tools []mcp.ToolDefinition`, `scopes []string` | `[]mcp.ToolDefinition` | table | pure | 24 | scopes_test.go | no: iterates tools and scopes slices |
| internal/relay/scopes.go:188 | AuthorizeToolCall | `scopes []string`, `toolName string`, `args map[string]any` | `error` | table | pure | 38 | scopes_test.go | no: iterates scopes slice and inspects dynamic args map |
| internal/relay/scopes.go:256 | scopesContainAll | `granted, required []string` | `bool` | table | pure | 18 | none | no: iterates dynamic granted/required slices |
| internal/relay/upstream_comlink.go:661 | (*ComlinkUpstream).resolvePeer | `call CallContext`, `toolName string`, `args map[string]any`, `u` pool/peers | `(string, error)` | state | reads state | 27 | none | no: reads state |
| internal/relay/upstream_comlink.go:689 | (*ComlinkUpstream).isPeerAllowed | `peer string`, `callerAllowed []string`, `enforceCaller bool`, `u.allowedPeers` | `bool` | table | reads state | 22 | none | no: reads state |
| internal/relay/upstream_http.go:139 | normalizeDirectUpstreamURL | `raw string` | `(endpoint string, isLoopback bool, err error)` | table | pure | 39 | none | no: parses URL and calls activeconv.IsLoopbackURL |
| internal/relay/upstream_http.go:300 | (*DirectHTTPUpstream).canRefreshCredentials | `u *DirectHTTPUpstream`, `NECTERE_RUNTIME_FILE` env | `bool` | keywords | reads state | 3 | none | no: reads state |
| internal/release/manifest.go:118 | (*RolloutPolicy).ApplyDefaults | `p *RolloutPolicy` | mutates `p` with default mode/drain timeout | threshold | side effects | 15 | manifest_test.go, source_test.go | no: side effects |
| internal/release/manifest.go:135 | (RolloutPolicy).Validate | `p RolloutPolicy` | `error` (mode, non-negative timeouts, monotonic waves) | threshold | pure | 26 | none | no: loops dynamic Waves slice |
| internal/release/manifest.go:736 | CompareVersions | `a, b string` | `(int, error)` (`-1`/`0`/`1`) | score | pure | 50 | manifest_test.go | no: parses version segments and loops |
| internal/release/manifest.go:787 | comparePrereleaseIdent | `a, b string` | `int` (`-1`/`0`/`1`) | score | pure | 29 | none | no: parses uint64 identifiers and compares lexicographically |
| internal/release/manifest.go:820 | CheckMonotonicUpgrade | `floorVersion, candidateVersion string`, `allowEqual bool` | `error` (blocks downgrade unless `allowEqual`) | threshold | pure | 17 | manifest_test.go | no: delegates to CompareVersions and returns error |
| internal/release/puller.go:687 | (*Puller).nextPollDelay | `p.cfg` (`PollInterval`, `JitterRatio`, `RandFloat64`) | `time.Duration` backoff delay | threshold | reads state | 21 | puller_test.go | no: reads state |
| internal/release/puller.go:716 | (*Puller).isVersionBad | `st ReleaseState`, `version string`, `p.cfg.IsBadVersion` | `bool` | table | reads state | 9 | none | no: reads state |
| internal/release/rollout.go:86 | (SoakWindow).Satisfied | `w SoakWindow`, `now time.Time` | `bool` | threshold | pure | 9 | none | no: time.Time subtraction and time.Duration comparison |
| internal/release/rollout.go:195 | ComputeCohortBucket | `hostLabel, role string`, `tags []string` | `(bucket int, isCanary bool)` | table | pure | 8 | rollout_test.go | no: FNV-hashes hostLabel and iterates tags slice |
| internal/release/rollout.go:206 | EvaluateFleetQuorum | `fleet []PeerStatus`, `allowStandalone bool` | `(onlineNonDraining, total int, met bool)` | threshold | pure | 12 | none | no: iterates dynamic fleet slice |
| internal/release/rollout.go:278 | (*RolloutController).Evaluate | `local LocalWorkState`, `fleet []PeerStatus`, `c.state`, `c.nowFn` | `RolloutDecision` (`noop`/`freeze`/`wait_quorum`/`wait_cohort`/`defer_busy`/`drain`/`wait_drain`/`requeue_and_swap`/`swap_now`) | state | side effects | 166 | rollout_test.go | no: side effects |
| internal/release/rollout.go:455 | eligibleForWave | `bucket int`, `isCanary bool`, `wavePct int` | `bool` | threshold | pure | 12 | none | yes |
| internal/release/source.go:88 | proxyFromEnv | `req *http.Request`, `NO_PROXY`/`HTTP_PROXY`/`HTTPS_PROXY` env | `(*url.URL, error)` | table | reads state | 25 | none | no: reads state |
| internal/release/source.go:123 | noProxyMatches | `host string`, `noProxy string` | `bool` (wildcard/CIDR/port-host/suffix match) | keywords | pure | 29 | none | no: parses IP/CIDR and loops comma-separated patterns |
| internal/schema/schema.go:733 | EvaluateCondition | `cond string`, `ctx NodeTemplateContext` | `(bool, error)` | table | pure | 28 | schema_test.go | no: parses condition strings and renders templates |
| internal/supervisor/child.go:107 | (BackoffPolicy).delayForFailure | `b BackoffPolicy`, `attempt int` | `time.Duration` exponential backoff delay | threshold | pure | 21 | none | needs arithmetic |
| internal/supervisor/child.go:145 | (ChildSpec).normalized | `s ChildSpec` | `ChildSpec` with defaults applied | table | pure | 39 | cmd/nectere-hook/main_test.go, internal/activeconv/meta_test.go, internal/comlinkbridge/modea_adapters_test.go (cross-pkg) | no: compares time.Duration and populates callback closures |
| internal/supervisor/healthgate.go:311 | (*HealthGate).Evaluate | `ctx`, `inst`, `onStableReady` | `error` (startup/stability probation gate) | state | side effects | 15 | healthgate_test.go | no: side effects |
| internal/supervisor/pgid.go:408 | (*PGIDStore).ReapOrphanPGIDs | `ctx`, `opts ReapOptions`, `s` store | `(ReapReport, error)` (safety guards + SIGTERM/SIGKILL orphan PGIDs) | threshold | side effects | 131 | pgid_test.go | no: side effects |
| internal/supervisor/rollback.go:264 | (*RollbackManager).Activate | `ver string`, `minStable time.Duration`, `m.state` | `error` (records LKG, swaps `current` symlink, opens probation) | state | side effects | 51 | rollback_test.go | no: side effects |
| internal/supervisor/rollback.go:318 | (*RollbackManager).PromoteCurrent | `ver string`, `m.state` | `error` (promotes verified probation candidate to LKG) | state | side effects | 30 | cmd/nectere-sup/main_test.go (cross-pkg) | no: side effects |
| internal/supervisor/rollback.go:353 | (*RollbackManager).Rollback | `reason string`, `m.state` | `(lkgVer string, err error)` (quarantines bad version, reverts symlink) | state | side effects | 49 | rollback_test.go | no: side effects |
| internal/supervisor/rollback.go:420 | (*RollbackManager).EvaluateAndCommitProbation | `gate *HealthGate`, `ctx`, `inst` | `(promoted bool, err error)` (auto-promotes or auto-rolls back) | state | side effects | 23 | rollback_test.go | no: side effects |
| internal/supervisor/rollback.go:457 | (*RollbackManager).ResolveBinary | `binaryRel string`, `fallbackBinary string`, `m.state` | `(binPath, version string, isManaged bool, err error)` | state | reads state | 37 | rollback_test.go | no: reads state |
| internal/supervisor/tree.go:658 | (*Tree).handleChildExit | `slot *childSlot`, `inst *ChildInstance`, `waitErr error` | handles crash vs permanent vs transient restart strategy | state | side effects | 53 | none | no: side effects |
| internal/supervisor/tree.go:732 | (*Tree).checkAndReserveRestart | `slot *childSlot`, `t.now` | `error` (`ErrRestartIntensity` on rolling `MaxR`/`MaxT` budget) | threshold | side effects | 9 | none | no: side effects |
| internal/supervisor/tree.go:794 | (*Tree).restartRestForOne | `idx int`, `triggerSlot *childSlot` | `error` (restarts failed slot and non-temporary downstream slots) | state | side effects | 93 | none | no: side effects |
| internal/telemetry/hist.go:88 | DBSizeBucket | `bytes int64` | size bucket (`<1MB`/`1-10MB`/`10-100MB`/`100MB-1GB`/`>=1GB`) | threshold | pure | 11 | telemetry_test.go | no: iterates inline threshold slice with bit-shifts |
| internal/telemetry/sanitize.go:54 | IsDisabledEnv | `val string` | `bool` (`1`/`true`/`yes`/`on`) | keywords | pure | 3 | telemetry_test.go | no: allocates slice and uses TrimSpace/ToLower |
| internal/telemetry/sanitize.go:58 | IsDisabled | `NECTERE_TELEMETRY_DISABLED` / `ANTIGRAVITY_TELEMETRY_DISABLED` env | `bool` | table | reads state | 3 | none | no: reads state |
| internal/telemetry/sanitize.go:62 | ClassifyMCPError | `err error` | sanitized error class (`none`/`timeout`/`canceled`/entry/`internal`) | keywords | pure | 17 | telemetry_test.go | no: inspects error interface and ToLower |
| internal/telemetry/usage.go:15 | usageKey | `event string` | `bool` (19 allowlisted telemetry keys) | keywords | pure | 10 | none | yes |
| internal/worktree/hygiene.go:167 | isPartialCloneRepo | `ctx`, `gitDir string`, cached git config | `bool` | keywords | side effects | 30 | none | no: side effects |
| internal/worktree/hygiene.go:226 | isUnbornOrInvalidHEAD | `h string` | `bool` | keywords | pure | 4 | none | no: trims zeros via strings.Trim |
| internal/worktree/hygiene.go:235 | AuditHygiene | `ctx`, `m *Manager`, `opts HygieneOptions`, git/fs/clock | `(*HygieneReport, error)` (stale/dirty/unmerged/clean age classification) | threshold | side effects | 576 | hygiene_test.go | no: side effects |
| internal/worktree/manager.go:500 | isWorktreeMerged | `ctx`, `gitDir, wtHead, baseCommit string`, `metaInfo Info`, `hasMeta bool` | `bool` | state | side effects | 23 | manager_test.go | no: side effects |
| internal/worktree/manager.go:524 | isCommitMergedIntoRef | `ctx`, `gitDir, wtHead, baseCommit, targetRef string`, `metaInfo Info` | `bool` (ancestor, mergedCommit, `git cherry`, squash patch-ID) | state | side effects | 72 | none | no: side effects |
| internal/worktree/merge.go:74 | (*Manager).MergeChildWithOptions | `ctx`, `gitDir, wtPath, baseCommit string`, `opts MergeOptions` | `(*MergeResult, error)` (clean merge vs disjoint dirty fallback) | state | side effects | 84 | manager_test.go | no: side effects |
| internal/worktree/merge.go:499 | filterSnapshotExemptOverlap | `ctx`, `gitDir, snapshotSHA string`, `overlapping []string`, `staged []string` | `([]string, []string, error)` | table | side effects | 73 | none | no: side effects |
| internal/worktree/overlay.go:61 | NormalizeBackendMode | `mode string` | canonical backend mode (`auto`/`overlay`/`copy`) | table | pure | 10 | overlay_test.go | no: normalizes whitespace/case via TrimSpace and ToLower |
| internal/worktree/overlay.go:73 | ResolveBackendMode | `NECTERE_WORKTREE_BACKEND` env var | effective backend mode (`auto`/`overlay`/`copy`) | table | reads state | 3 | none | no: reads state |
| internal/worktree/overlay.go:111 | ProbeOverlaySupport | `ctx`, `baseDir string`, OS overlay probe cache | `OverlayProbeResult` | state | side effects | 44 | overlay_test.go | no: side effects |
| internal/worktree/prune.go:236 | (*Manager).PruneOrphanWorktreesWithOptions | `ctx`, `activeSwarmIDs map[string]bool`, `maxAge time.Duration`, `opts PruneOptions` | `(*PruneResult, error)` | threshold | side effects | 171 | manager_test.go | no: side effects |
| internal/worktree/snapshot.go:128 | pathsOverlap | `a, b string` | `bool` | keywords | pure | 6 | none | no: concatenates slash suffix before HasPrefix |
| runtime/decision/cache.go:58 | Cached | `ctx`, `store Store[D]`, `req Request[D]` | `(D, error)` (cache lookup / attempt retry / save policy) | state | side effects | 62 | cache_test.go | no: side effects |
| runtime/dispatchtrack/advance.go:53 | Advance | `w Work`, `r *Receipt`, `obs []Observation`, `now time.Time` | `(Work, []Effect, *Failure)` (state transition, recovery spacing, timeout/escalation) | state | pure | 71 | dispatchtrack_test.go | no: checks time.Time deadlines, JSON marshaling, and loops obs slice |
| runtime/dispatchtrack/types.go:98 | (Work).Terminal | `w Work` (`Status`) | `bool` (`done`, `recovered`, or `escalated`) | state | pure | 3 | dispatchtrack_test.go | yes |
| runtime/taskpoll/poll.go:15 | (Progress).Live | `p Progress` (`Streaming`, `FirstTokenAt`) | `bool` | table | pure | 1 | none | yes |
| runtime/taskpoll/poll.go:22 | (Limits).Cap | `l Limits` (`SilentMax`, `LiveMax`), `p Progress` | `time.Duration` active timeout ceiling | table | pure | 6 | poll_test.go | no: delegates to Live() and returns time.Duration |
| runtime/taskpoll/poll.go:53 | (Clock).TimedOut | `c Clock`, `now time.Time`, `p Progress`, `l Limits` | `bool` (hard live cap vs silent idle cap) | threshold | pure | 16 | poll_test.go | no: compares time.Time clocks and time.Durations |

## Scope Exclusions (Covered by Sibling `inv_*` Shards)

Per Board `#108`, `#116`, and `#120`, the following packages are excluded from `inv_exec_misc` because they belong to other inventory shards:

- `inv_swarm_ac`, `inv_swarm_dl`, `inv_swarm_m`, `inv_swarm_ns`, `inv_swarm_tz`, `inv_swarm_sub1`, `inv_swarm_sub2`: `internal/swarm/**` (all subpackages except `internal/swarm/projectiongen`, which is covered here per `#120`).
- `inv_bridge_ao`, `inv_bridge_pz`: `internal/comlinkbridge/**`.
- `inv_harness`: `internal/harness/**`.
- `inv_compute_engine`: `internal/compute`, `internal/engine`, `internal/lsclient/**`, `internal/nodesched`, `internal/exchange`.
- `inv_server_decisions`: `internal/coordinator`, `internal/decisions`, `internal/server/**`.

## Summary Counts

- **Total packages covered:** 84
- **Total non-test Go files:** 296 (106 with decision sites, 190 with zero decision sites)
- **Total decision sites:** 273

### By `shape`
- `table`: 144
- `keywords`: 51
- `threshold`: 36
- `score`: 12
- `state`: 30
- `other`: 0
- **Total**: 273

### By `purity`
- `pure`: 191
- `reads state`: 49
- `side effects`: 33
- **Total**: 273

### By `fari-ready`
- `yes`: 18
- `needs arithmetic`: 5
- `no`: 250 (`no: reads state`: 49, `no: side effects`: 33, `no: regex`: 1, other `no: <reason>`: 167)
- **Total**: 273
