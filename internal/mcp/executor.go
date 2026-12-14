package mcp

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/buildbroker"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/discovery"
	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nectere/internal/worktree"
	"github.com/WillBeebe/nexum/v3/nex"
)

// CallResult mirrors the MCP tools/call response payload.
type CallResult struct {
	Content           []ContentBlock `json:"content"`
	StructuredContent any            `json:"structuredContent,omitempty"`
	Meta              map[string]any `json:"_meta,omitempty"`
	IsError           bool           `json:"isError,omitempty"`

	structuredExtra map[string]any
}

// MarshalJSON serializes CallResult while merging wire-only structuredExtra fields
// (such as mesh_placement_policy on nex_federation_peers) into JSON object
// structuredContent payloads without altering Go concrete struct types.
func (r CallResult) MarshalJSON() ([]byte, error) {
	type wireCallResult struct {
		Content           []ContentBlock `json:"content"`
		StructuredContent any            `json:"structuredContent,omitempty"`
		Meta              map[string]any `json:"_meta,omitempty"`
		IsError           bool           `json:"isError,omitempty"`
	}
	sc := r.StructuredContent
	if len(r.structuredExtra) > 0 && sc != nil {
		if merged, ok := mergeStructuredContentExtra(sc, r.structuredExtra); ok {
			sc = merged
		}
	}
	return json.Marshal(wireCallResult{
		Content:           r.Content,
		StructuredContent: sc,
		Meta:              r.Meta,
		IsError:           r.IsError,
	})
}

func mergeStructuredContentExtra(sc any, extra map[string]any) (map[string]json.RawMessage, bool) {
	raw, err := json.Marshal(sc)
	if err != nil {
		return nil, false
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, false
	}
	for k, v := range extra {
		vRaw, mErr := json.Marshal(v)
		if mErr != nil {
			continue
		}
		obj[k] = json.RawMessage(vRaw)
	}
	return obj, true
}

// ContentBlock is one MCP text content item.
type ContentBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// CompactBoardEntry is a lean representation of a board entry used in
// StructuredContent when format="compact" to avoid duplicating entry text blobs
// already rendered in Content[0].Text.
type CompactBoardEntry struct {
	Seq          uint64    `json:"seq"`
	Kind         string    `json:"kind"`
	Action       string    `json:"action,omitempty"`
	Author       string    `json:"author"`
	Mentions     []string  `json:"mentions,omitempty"`
	TaskName     string    `json:"task_name,omitempty"`
	AccordGateID string    `json:"accord_gate_id,omitempty"`
	Channel      string    `json:"channel,omitempty"`
	ThreadID     string    `json:"thread_id,omitempty"`
	Intent       string    `json:"intent,omitempty"`
	TTLHops      int       `json:"ttl_hops,omitempty"`
	Digest       string    `json:"digest,omitempty"`
	ReceiptHash  string    `json:"receipt_hash,omitempty"`
	Head         string    `json:"head,omitempty"`
	Timestamp    time.Time `json:"timestamp"`
}

// DefaultArtifactReadMaxBytes is the authoritative per-artifact read cap (64 KiB)
// applied by nex_artifact_read when max_bytes is omitted or 0 (pass -1 for unbounded).
const DefaultArtifactReadMaxBytes = 65536

// ArtifactReadItem is one verified artifact payload returned by nex_artifact_read.
type ArtifactReadItem struct {
	SwarmID   string `json:"swarm_id,omitempty"`
	TaskName  string `json:"task_name,omitempty"`
	Slot      string `json:"slot,omitempty"`
	Digest    string `json:"digest,omitempty"`
	TotalSize int    `json:"total_size"`
	Size      int    `json:"size"`
	Offset    int    `json:"offset,omitempty"`
	Truncated bool   `json:"truncated,omitempty"`
	Content   string `json:"content,omitempty"`
	Error     string `json:"error,omitempty"`
}

// Executor runs inside dag-runner to authenticate and dispatch MCP tool calls
// into swarm.Manager and lsclient.API.
type Executor struct {
	Swarms                 *swarm.Manager
	BuildBroker            *buildbroker.Broker
	LS                     lsclient.API
	DataDir                string
	Host                   string // optional active host driver ID (falls back to LS DriverMeta().Name when empty)
	DashboardBaseURL       string // optional tokenless local dashboard base URL (e.g. "http://127.0.0.1:18080")
	Token                  string
	HMACKey                string
	PreviousToken          string
	PreviousTokenExpiresAt time.Time
	ExecAuth               *execauth.Issuer   // optional NC-2 Style #3 token issuer (falls back to Swarms.ExecAuthIssuer() or HMACKey/Token)
	CursorTickets          *CursorTicketStore // optional bounded-LRU 30s single-use hook ticket store (lazily created when nil)
	AllowUnverified        bool               // test-only override when hooks aren't attached

	execIssuerMu    sync.Mutex
	fallbackIssuer  *execauth.Issuer
	fallbackKey     string
	fallbackPrev    string
	fallbackPrevExp time.Time

	cursorTicketMu sync.Mutex

	cardGenMu sync.Mutex
	cardGens  map[string]uint64
}

func (e *Executor) cursorTicketStore() *CursorTicketStore {
	if e == nil {
		return nil
	}
	e.cursorTicketMu.Lock()
	defer e.cursorTicketMu.Unlock()
	if e.CursorTickets == nil {
		e.CursorTickets = NewCursorTicketStore(CursorTicketDefaultTTL, CursorTicketMaxEntries, nil)
	}
	return e.CursorTickets
}

func (e *Executor) cursorTicketStoreIfInit() *CursorTicketStore {
	if e == nil {
		return nil
	}
	e.cursorTicketMu.Lock()
	st := e.CursorTickets
	e.cursorTicketMu.Unlock()
	return st
}

// RegisterCursorTicket validates and stores a single-use pre-tool ticket
// for subsequent consumption by an X-Sidecar-Token-authenticated MCP tool call.
func (e *Executor) RegisterCursorTicket(t CursorPreToolTicket) error {
	if e == nil {
		return errors.New("mcp executor unavailable")
	}
	return e.cursorTicketStore().Store(t)
}

func (e *Executor) consumeCursorTicket(toolName string, args map[string]any) (CursorTicketIdentity, bool) {
	st := e.cursorTicketStoreIfInit()
	if st == nil {
		return CursorTicketIdentity{}, false
	}
	digest := CanonicalArgsSHA256(args)
	if digest == "" {
		return CursorTicketIdentity{}, false
	}
	return st.Consume(toolName, digest)
}

func maybeAttachTicketWorkspaceURIs(toolName string, args map[string]any, wsPaths []string) {
	if (toolName != "nex_swarm_init" && toolName != "nex_workspace") || len(wsPaths) == 0 || args == nil {
		return
	}
	if _, exists := args["workspace_uris"]; exists {
		return
	}
	uris := make([]string, 0, len(wsPaths))
	for _, p := range wsPaths {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if !strings.HasPrefix(p, "file://") {
			p = "file://" + p
		}
		uris = append(uris, p)
	}
	if len(uris) > 0 {
		args["workspace_uris"] = uris
	}
}

func (e *Executor) effectiveHost() string {
	if e == nil {
		return ""
	}
	if h := strings.ToLower(strings.TrimSpace(e.Host)); h != "" {
		return h
	}
	if driver, ok := e.LS.(interface{ DriverMeta() harness.Meta }); ok {
		return strings.ToLower(strings.TrimSpace(driver.DriverMeta().Name))
	}
	return ""
}

func (e *Executor) isAntigravityHost() bool {
	host := e.effectiveHost()
	return host == "antigravity" || host == harness.HostAntigravity
}

func sanitizeDashboardBaseURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ""
	}
	if !strings.EqualFold(u.Scheme, "http") && !strings.EqualFold(u.Scheme, "https") {
		return ""
	}
	u.User = nil
	u.RawQuery = ""
	u.Fragment = ""
	u.Path = strings.TrimRight(u.Path, "/")
	return strings.TrimRight(u.String(), "/")
}

func (e *Executor) dashboardURLForTool(ctx context.Context, hasExecTokField bool, toolName, swarmID string) string {
	if e == nil || hasExecTokField || !isSidecarTokenAuth(ctx) || e.isAntigravityHost() {
		return ""
	}
	base := sanitizeDashboardBaseURL(e.DashboardBaseURL)
	if base == "" {
		return ""
	}
	switch toolName {
	case "nex_swarm_init":
		if id := strings.TrimSpace(swarmID); id != "" {
			return base + "/?swarm=" + url.QueryEscape(id)
		}
		return base + "/"
	case "nex_proof_export":
		if id := strings.TrimSpace(swarmID); id != "" {
			return base + "/?swarm=" + url.QueryEscape(id) + "&subtab=proofs"
		}
		return base + "/?subtab=proofs"
	case "nex_federation_peers":
		return base + "/"
	default:
		return ""
	}
}

func cardGenKey(convID, swarmID string) string {
	c := strings.TrimSpace(convID)
	s := strings.TrimSpace(swarmID)
	if c == "" {
		return s
	}
	if s == "" {
		return c + "\x00"
	}
	return c + "\x00" + s
}

func (e *Executor) nextCardGen(convID, swarmID string) uint64 {
	if e == nil {
		return 0
	}
	key := cardGenKey(convID, swarmID)
	if key == "" {
		return 0
	}
	e.cardGenMu.Lock()
	defer e.cardGenMu.Unlock()
	if e.cardGens == nil {
		e.cardGens = make(map[string]uint64)
	}
	e.cardGens[key]++
	return e.cardGens[key]
}

func (e *Executor) latestCardGen(convID, swarmID string) uint64 {
	if e == nil {
		return 0
	}
	key := cardGenKey(convID, swarmID)
	if key == "" {
		return 0
	}
	e.cardGenMu.Lock()
	defer e.cardGenMu.Unlock()
	return e.cardGens[key]
}

// execIssuer returns the fail-closed NC-2 execauth.Issuer for verifying Style #3
// member-scoped bearer tokens.
func (e *Executor) execIssuer() *execauth.Issuer {
	if e == nil {
		return nil
	}
	if e.ExecAuth != nil {
		return e.ExecAuth
	}
	if e.Swarms != nil {
		if iss := e.Swarms.ExecAuthIssuer(); iss != nil {
			return iss
		}
	}
	effectiveKey := strings.TrimSpace(e.HMACKey)
	if effectiveKey == "" {
		effectiveKey = strings.TrimSpace(e.Token)
	}
	if len(effectiveKey) < execauth.MinKeyBytes {
		return nil
	}
	e.execIssuerMu.Lock()
	defer e.execIssuerMu.Unlock()
	if e.fallbackIssuer != nil && e.fallbackKey == effectiveKey && e.fallbackPrev == e.PreviousToken && e.fallbackPrevExp.Equal(e.PreviousTokenExpiresAt) {
		return e.fallbackIssuer
	}
	iss, err := execauth.NewIssuer(effectiveKey)
	if err != nil {
		return nil
	}
	if strings.TrimSpace(e.PreviousToken) != "" && !e.PreviousTokenExpiresAt.IsZero() {
		iss.SetPreviousKey(e.PreviousToken, e.PreviousTokenExpiresAt)
	}
	e.fallbackIssuer = iss
	e.fallbackKey = effectiveKey
	e.fallbackPrev = e.PreviousToken
	e.fallbackPrevExp = e.PreviousTokenExpiresAt
	return iss
}

// Execute authenticates any HMAC caller stamp (supporting persisted HMACKey,
// rotating PreviousToken grace window, and transition Token fallback), strips
// internal _caller_* fields, normalizes tolerant arg aliases, and runs toolName
// against swarm.Manager.
func (e *Executor) Execute(ctx context.Context, toolName string, rawArgs map[string]any) (res CallResult) {
	name := NormalizeToolName(toolName)
	start := time.Now()
	metricTool := telemetryToolName(name)
	defer func() {
		if r := recover(); r != nil {
			telemetry.Default().MCP.ObserveCallClass(metricTool, time.Since(start), "internal")
			panic(r)
		}
		errClass := "none"
		if res.IsError {
			errClass = telemetry.ClassifyMCPError(errors.New(firstTextBlock(res.Content)))
		}
		telemetry.Default().MCP.ObserveCallClass(metricTool, time.Since(start), errClass)
	}()
	args := make(map[string]any, len(rawArgs))
	for k, v := range rawArgs {
		args[k] = v
	}

	// Detect and unconditionally strip NC-2 Style #3 exec token before PreToolUse HMAC checks.
	_, hasExecTokField := args[activeconv.CallerExecTokenField]
	execTok, hasExecTokValue := activeconv.ExtractAndStripExecToken(args)

	_, hasHookConv := args[CallerConvField]
	_, hasHookSig := args[CallerSigField]
	if hasExecTokField && (hasHookConv || hasHookSig) {
		delete(args, CallerConvField)
		delete(args, CallerStepField)
		delete(args, CallerSigField)
		delete(args, activeconv.CallerRootConvField)
		return errResult(errors.New("caller identity verification failed: ambiguous authentication (cannot combine PreToolUse HMAC stamp and exec bearer token)"))
	}

	effectiveKey := strings.TrimSpace(e.HMACKey)
	if effectiveKey == "" {
		effectiveKey = strings.TrimSpace(e.Token)
	}
	var callerSnap map[string]any
	if strings.TrimSpace(e.HMACKey) != "" && strings.TrimSpace(e.Token) != "" && strings.TrimSpace(e.Token) != effectiveKey {
		callerSnap = make(map[string]any, 3)
		for _, k := range []string{CallerConvField, CallerStepField, CallerSigField} {
			if v, ok := args[k]; ok {
				callerSnap[k] = v
			}
		}
	}

	callerConvID, verified, err := VerifyCallerWithFallback(effectiveKey, e.PreviousToken, e.PreviousTokenExpiresAt, name, args)
	if err != nil && len(callerSnap) > 0 {
		// During transition from bearer-token HMAC to persisted HMACKey, accept
		// callers signed with the current bearer e.Token.
		if fbConv, fbVerified, fbErr := VerifyAndStripCaller(e.Token, name, callerSnap); fbErr == nil && fbVerified {
			callerConvID, verified, err = fbConv, fbVerified, nil
		}
	}
	if err != nil {
		return errResult(fmt.Errorf("caller identity verification failed: %w", err))
	}
	rawRootConv := strArg(args, activeconv.CallerRootConvField)
	delete(args, activeconv.CallerRootConvField)

	callerRootConvID := ""
	if hasExecTokField {
		// NC-2 Style #3 member-scoped executable authentication (fail closed on any defect).
		if !hasExecTokValue {
			return errResult(errors.New("exec token verification failed: empty or malformed exec bearer token"))
		}
		issuer := e.execIssuer()
		if issuer == nil {
			return errResult(errors.New("exec token verification failed: execauth issuer unavailable"))
		}
		claims, vErr := issuer.Verify(execTok)
		if vErr != nil {
			return errResult(fmt.Errorf("exec token verification failed: %w", vErr))
		}
		if e.Swarms == nil {
			return errResult(errors.New("exec token verification failed: swarm manager unavailable"))
		}
		mem, bErr := e.Swarms.VerifyExecMemberBinding(claims)
		if bErr != nil {
			return errResult(fmt.Errorf("exec token binding failed: %w", bErr))
		}
		if explicitSwarm := strings.TrimSpace(strArg(args, "swarm_id")); explicitSwarm != "" && explicitSwarm != claims.SwarmID {
			return errResult(fmt.Errorf("exec token scope mismatch: token is bound to swarm %q, cannot target %q", claims.SwarmID, explicitSwarm))
		}
		if childSwarm := strings.TrimSpace(strArg(args, "child_swarm_id")); childSwarm != "" && childSwarm != claims.SwarmID {
			return errResult(fmt.Errorf("exec token scope mismatch: token is bound to swarm %q, cannot target child_swarm_id %q", claims.SwarmID, childSwarm))
		}
		if err := enforceExecBatchSwarmScope(args, claims.SwarmID); err != nil {
			return errResult(err)
		}
		if name == "nex_swarm_init" {
			parentSwarm := strings.TrimSpace(strArg(args, "parent_swarm_id"))
			if parentSwarm == "" || parentSwarm != claims.SwarmID {
				return errResult(fmt.Errorf("exec token scope mismatch: nex_swarm_init requires parent_swarm_id=%q", claims.SwarmID))
			}
		} else if strings.TrimSpace(strArg(args, "swarm_id")) == "" && name != "nex_workspace" && name != "nex_federation_peers" && name != "nex_swarm_join" {
			args["swarm_id"] = claims.SwarmID
		}
		callerConvID = mem.ConversationID
		if callerConvID == "" {
			callerConvID = claims.ConversationID
		}
		verified = true
		callerRootConvID = ""
	} else if verified {
		callerRootConvID = rawRootConv
	} else if isSidecarTokenAuth(ctx) {
		// Interactive hook fallback: consume a single-use 30s
		// (normalizedTool, canonicalArgsSHA256) ticket ONLY on X-Sidecar-Token
		// calls lacking _caller_exec_token and _caller_sig.
		if id, ok := e.consumeCursorTicket(name, args); ok {
			callerConvID = id.ConversationID
			callerRootConvID = id.RootConversationID
			verified = true
			maybeAttachTicketWorkspaceURIs(name, args, id.WorkspacePaths)
		} else if sess := bridgeSessionFromContext(ctx); sess != "" && !hasExecTokField {
			// Hook-less host fallback (e.g. Grok Build loads plugin MCP servers but
			// never runs PreToolUse hooks): the stdio bridge — which already holds
			// the sidecar token — supplies a stable session identity via
			// X-Nectere-Bridge-Session. Lowest precedence: stamps, exec tokens, and
			// tickets always win. Spawned workers keep exec tokens, so worker vs.
			// verifier separation of duties is unaffected.
			callerConvID = sess
			callerRootConvID = ""
			verified = true
		}
	}
	if !verified && !hasExecTokField {
		if e.AllowUnverified {
			if fallback := strArg(args, "caller_conv_id"); fallback != "" {
				callerConvID = fallback
			}
			callerRootConvID = nonEmpty(rawRootConv, strArg(args, "root_conv_id"))
		} else {
			// Without a signed PreToolUse hook stamp, valid single-use pre-tool hook ticket,
			// or valid member-scoped exec token, block privileged role mutations so a caller
			// can never spoof another member's identity.
			switch name {
			case "nex_swarm_status", "nex_board_read", "nex_artifact_read", "nex_proof_export", "nex_federation_peers":
				// Read-only lookups allowed with explicit swarm_id (or globally for nex_federation_peers).
			case "nex_blackboard_query":
				if strArg(args, "swarm_id") == "" {
					return errResult(errors.New("unverified caller identity: explicit swarm_id is required for nex_blackboard_query without hook stamp"))
				}
			case "nex_workspace":
				if unverifiedActionArg(args) == "status" {
					break
				}
				return errResult(errors.New("unverified caller identity: ensure Nectere hooks.json is enabled so PreToolUse stamps your conversation identity"))
			case "nex_worker_manage":
				if unverifiedActionArg(args) == "models" {
					break
				}
				return errResult(errors.New("unverified caller identity: ensure Nectere hooks.json is enabled so PreToolUse stamps your conversation identity"))
			default:
				return errResult(errors.New("unverified caller identity: ensure Nectere hooks.json is enabled so PreToolUse stamps your conversation identity"))
			}
		}
	}

	aliases, aliasErr := normalizeToolArgs(name, args)
	if aliasErr != nil {
		res = errResult(aliasErr)
		var coerceErr *ArgCoercionError
		if errors.As(aliasErr, &coerceErr) {
			res.StructuredContent = map[string]any{
				"error":        coerceErr.Error(),
				"tool":         coerceErr.Tool,
				"schema_hints": coerceErr.Issues,
			}
		}
		return res
	}

	if proxiedRes, handled := e.tryProxyRemoteSwarmCall(ctx, name, callerConvID, args); handled {
		return proxiedRes
	}

	data, text, callErr := e.dispatch(ctx, name, callerConvID, callerRootConvID, args)
	if callErr != nil {
		res = errResult(callErr)
		if data != nil {
			res.StructuredContent = data
		}
		if strings.TrimSpace(text) != "" {
			res.Content = []ContentBlock{{Type: "text", Text: text + "\nError: " + callErr.Error()}}
		}
		applyValidationErrorMetadata(&res, callErr)
		return res
	}
	if len(aliases) > 0 {
		text += fmt.Sprintf("\n[normalized aliases: %s]", strings.Join(aliases, ", "))
	}
	var meta map[string]any
	var structuredExtra map[string]any
	switch name {
	case "nex_swarm_init":
		var initConvID, initSwarmID string
		switch v := data.(type) {
		case *swarm.SwarmSnapshot:
			if v != nil {
				initSwarmID = v.SwarmID
				initConvID = nonEmpty(callerConvID, v.CoordinatorConvID)
			}
		case map[string]any:
			if sid, _ := v["swarm_id"].(string); sid != "" {
				initSwarmID = sid
			}
			initConvID = callerConvID
		}
		gen := e.nextCardGen(initConvID, initSwarmID)
		meta = map[string]any{
			"ui_prefs":        LoadUIPrefs(e.DataDir),
			"card_gen":        gen,
			"latest_card_gen": gen,
		}
		if dashURL := e.dashboardURLForTool(ctx, hasExecTokField, name, initSwarmID); dashURL != "" {
			meta["dashboard_url"] = dashURL
		}
	case "nex_swarm_status", "nex_federation_peers", "nex_proof_export":
		prefs := LoadUIPrefs(e.DataDir)
		meta = map[string]any{"ui_prefs": prefs}
		if m, ok := data.(map[string]any); ok {
			if p, ok := m["ui_prefs"].(UIPrefs); ok {
				prefs = p
				meta["ui_prefs"] = prefs
			}
			if lg, ok := m["latest_card_gen"]; ok {
				meta["latest_card_gen"] = lg
			}
		}
		if name == "nex_federation_peers" && e.Swarms != nil {
			if effPolicy := strings.TrimSpace(e.Swarms.DefaultPlacementPolicy()); effPolicy != "" {
				structuredExtra = map[string]any{"mesh_placement_policy": effPolicy}
			}
		}
		if name == "nex_proof_export" || name == "nex_federation_peers" {
			targetSwarmID := strArg(args, "swarm_id")
			switch b := data.(type) {
			case *swarm.ProofExportBundle:
				if b != nil && strings.TrimSpace(b.SwarmID) != "" {
					targetSwarmID = b.SwarmID
				}
			case *swarm.V3ProofExportBundle:
				if b != nil && strings.TrimSpace(b.SwarmID) != "" {
					targetSwarmID = b.SwarmID
				}
			}
			if dashURL := e.dashboardURLForTool(ctx, hasExecTokField, name, targetSwarmID); dashURL != "" {
				meta["dashboard_url"] = dashURL
			}
		}
	}
	return CallResult{
		Content:           []ContentBlock{{Type: "text", Text: text}},
		StructuredContent: data,
		Meta:              meta,
		structuredExtra:   structuredExtra,
	}
}

func (e *Executor) dispatch(ctx context.Context, name, callerConvID, callerRootConvID string, args map[string]any) (any, string, error) {
	if name == "nex_verify_run" {
		return e.dispatchVerifyRun(ctx, strArg(args, "swarm_id"), callerConvID, args)
	}
	if e.Swarms == nil {
		return nil, "", errors.New("swarm manager unavailable")
	}
	explicitSwarmID := strArg(args, "swarm_id")
	swarmID := explicitSwarmID
	action := strArg(args, "action")

	needsTopLevelResolve := true
	switch name {
	case "nex_swarm_init", "nex_swarm_join", "nex_decision_eval", "nex_workspace", "nex_federation_peers":
		needsTopLevelResolve = false
	case "nex_worker_manage":
		if strings.EqualFold(action, "models") {
			needsTopLevelResolve = false
		}
	case "nex_wait":
		if explicitSwarmID == "" || strings.EqualFold(explicitSwarmID, "all") {
			needsTopLevelResolve = false
		}
	case "nex_task_claim":
		if hasNonEmptySliceArg(args, "claims") {
			needsTopLevelResolve = false
		}
	case "nex_witness_review":
		if hasNonEmptySliceArg(args, "reviews") {
			needsTopLevelResolve = false
		}
	case "nex_artifact_read":
		if hasNonEmptySliceArg(args, "task_names") || hasNonEmptySliceArg(args, "digests") {
			needsTopLevelResolve = false
		}
	}

	if needsTopLevelResolve {
		resolveAction := action
		if name == "nex_accord_propose" && (boolArg(args, "close_proposals") || boolArg(args, "freeze_proposals")) {
			resolveAction = "close_proposals"
		}
		taskName := strArg(args, "task_name")
		if taskName == "" && name == "nex_task_resolve" {
			taskName = singleBatchTaskName(args, "tasks")
		}
		gateID := strArg(args, "gate_id")
		if gateID == "" && name == "nex_accord_promote" {
			gateID = strArg(args, "source_gate_id")
		}
		if gateID == "" && name == "nex_external_effect" {
			gateID = strArg(args, "accord_gate_id")
		}
		targetExplicit := explicitSwarmID
		if targetExplicit == "" && name == "nex_worker_manage" && (strings.EqualFold(action, "prune") || strings.EqualFold(action, "merge_child")) {
			targetExplicit = strArg(args, "child_swarm_id")
		}
		resolved, err := e.Swarms.ResolveTargetSwarm(callerConvID, targetExplicit, name, resolveAction, taskName, gateID)
		if err != nil {
			return nil, "", err
		}
		swarmID = resolved
	}

	switch name {
	case "nex_swarm_init":
		req, err := BuildInitSwarmRequest(args, callerConvID, callerRootConvID)
		if err != nil {
			return nil, "", err
		}
		placementPolicy := req.PlacementPolicy
		if hostPeer := strArg(args, "host_peer"); hostPeer != "" {
			return e.dispatchRemoteSwarmInit(ctx, hostPeer, callerConvID, req)
		}
		snap, err := e.Swarms.InitSwarm(ctx, req)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Initialized Nexum Swarm `%s` (%s)\n- **Nexum GoalID:** `%s`\n- **Permission Policy:** `%s`\n- **Auto-Settle:** `%t` (auto_dispatch=`%t`, auto_escalate=`%t`, max_auto_rework=`%d`, infra_retry_budget=`%d`)",
			snap.SwarmID, snap.Title, snap.NexumGoalID, snap.PermissionPolicy, snap.AutoSettle, snap.AutoDispatch, snap.AutoEscalate, snap.MaxAutoRework, snap.InfraRetryBudget)
		if driver, ok := e.LS.(interface{ DriverMeta() harness.Meta }); ok && driver.DriverMeta().Capabilities.SupportsAuxPane {
			txt += "\n- **Live UI:** [Open Nectere Board](sidecar://nectere/dag_runner/?view=aux&swarm=" + url.QueryEscape(snap.SwarmID) + ")"
		} else {
			txt += "\n- **Live UI:** Select Open on the Nectere swarm card for the full board."
		}
		effPlacementPolicy := placementPolicy
		if strings.TrimSpace(snap.PlacementPolicy) != "" {
			effPlacementPolicy = swarm.NormalizePlacementPolicy(snap.PlacementPolicy)
		}
		if effPlacementPolicy != "" {
			txt += fmt.Sprintf("\n- **Placement Policy:** `%s`", effPlacementPolicy)
		}
		if snap.AnnealingMode != "" || snap.AutoDepthDecay || snap.WTUOffloadCtxTokens > 0 {
			txt += fmt.Sprintf("\n- **Annealing:** mode=`%s`, auto_depth_decay=`%t`, wtu_offload_ctx_tokens=`%d`",
				nonEmpty(snap.AnnealingMode, "off"), snap.AutoDepthDecay, snap.WTUOffloadCtxTokens)
		}
		if snap.Lineage != nil && snap.Lineage.Depth > 0 {
			txt += fmt.Sprintf("\n- **Lineage:** depth=%d, parent=`%s` (task=`%s`), path_lease_mode=`%s`",
				snap.Lineage.Depth, snap.Lineage.ParentSwarmID, snap.Lineage.ParentTaskName, snap.PathLeaseMode)
			if snap.Recursion != nil && snap.Recursion.MaxCostTierRank > 0 {
				txt += fmt.Sprintf(", max_cost_tier_rank=%d", snap.Recursion.MaxCostTierRank)
			}
			if req.ReadOnly {
				txt += ", read_only=`true`"
			}
		} else if req.ReadOnly {
			txt += "\n- **Read-Only:** `true`"
		}
		if snap.RequireStrictCrossFamily {
			txt += "\n- **Strict Cross-Family:** `true`"
		}
		if ap := snap.AutoPausePolicy; ap != nil && (ap.MaxFailedTasks > 0 || ap.MaxIssueRatio > 0 || ap.PauseOnTamperedRationale) {
			txt += fmt.Sprintf("\n- **Auto-Pause Policy:** max_failed_tasks=%d, max_issue_ratio=%.2f, pause_on_tampered_rationale=%t",
				ap.MaxFailedTasks, ap.MaxIssueRatio, ap.PauseOnTamperedRationale)
		}
		if dmp := snap.DynamicModelPolicy; dmp != nil {
			txt += fmt.Sprintf("\n- **Dynamic Model Policy:** mode=`%s`, treatment_pct=%d, safe_step_gate=`%t`, start_routing=`%t`, graph_propagation=`%t`, allow_lite_tail=`%t`, parent_mid_task_comlink=`%t`",
				dmp.Mode, dmp.TreatmentPct, dmp.SafeStepGate, dmp.StartRoutingEnabled, dmp.GraphPropagationEnabled, dmp.AllowLiteTail, dmp.ParentMidTaskComlinkEnabled)
		}
		if snap.ProtocolVersion >= swarm.ProtocolVersionV3 || snap.GoalStoreMode == swarm.GoalStoreSharded ||
			(snap.ConsensusMode != "" && snap.ConsensusMode != swarm.ConsensusModeSingle) || snap.ThresholdT > 0 {
			txt += fmt.Sprintf("\n- **Nexum v3.1.0:** protocol=`v%d`, goal_store=`%s`, consensus=`%s`",
				max(snap.ProtocolVersion, 2), nonEmpty(snap.GoalStoreMode, swarm.GoalStoreDefault), nonEmpty(snap.ConsensusMode, swarm.ConsensusModeSingle))
			if snap.ThresholdT > 0 {
				txt += fmt.Sprintf(", threshold=(%d,%d)", snap.ThresholdT, snap.ThresholdN)
			}
			if snap.EpochHeight > 0 {
				txt += fmt.Sprintf(", epoch=#%d", snap.EpochHeight)
			}
		}
		if footer, _ := e.activeWorkspacePeersSummary(ctx, snap, callerConvID, callerRootConvID); footer != "" {
			txt += footer
		}
		return snap, txt, nil

	case "nex_swarm_status":
		waitSeconds, afterSeq := intArg(args, "wait_seconds"), intArg(args, "after_seq")
		if waitSeconds < 0 || waitSeconds > 20 || afterSeq < 0 {
			return nil, "", errors.New("wait_seconds must be between 0 and 20 and after_seq must be nonnegative")
		}
		if waitSeconds > 0 {
			if args["after_seq"] == nil {
				return nil, "", errors.New("pass the previous swarm.board_seq as after_seq when using wait_seconds")
			}
			if err := e.Swarms.WaitForBoardChange(ctx, swarmID, uint64(afterSeq), time.Duration(waitSeconds)*time.Second); err != nil {
				return nil, "", err
			}
		}
		snap, ok := e.Swarms.GetSwarm(swarmID)
		if !ok {
			return nil, "", fmt.Errorf("swarm %q not found", swarmID)
		}
		uiPrefs, prefsErr := e.applyInlineUIPrefsPatch(args)
		if prefsErr != nil {
			return nil, "", prefsErr
		}
		ready, _ := e.Swarms.ReadyTasks(snap.SwarmID)
		effStats := swarm.ComputeEffectiveTaskStats(snap)
		orphanHints := swarm.DetectOrphanTaskHints(snap)
		if orphanHints == nil {
			orphanHints = []swarm.OrphanTaskHint{}
		}
		var disc *swarm.SwarmGoalDiscovery
		if snap.Status == swarm.SwarmStatusActive && len(snap.Tasks) > 0 {
			if d, err := e.Swarms.DiscoverSwarmGoal(snap.SwarmID); err == nil {
				disc = d
			}
		}
		latestCardGen := e.latestCardGen(callerConvID, snap.SwarmID)
		if latestCardGen == 0 && strings.TrimSpace(callerConvID) == "" && strings.TrimSpace(snap.CoordinatorConvID) != "" {
			latestCardGen = e.latestCardGen(snap.CoordinatorConvID, snap.SwarmID)
		}
		out := map[string]any{
			"swarm":           snap,
			"ready_tasks":     ready,
			"effective_stats": effStats,
			"orphan_hints":    orphanHints,
			"ui_prefs":        uiPrefs,
			"latest_card_gen": latestCardGen,
		}
		totalTokens := e.swarmTotalTokens(snap)
		if totalTokens > 0 {
			out["total_tokens"] = totalTokens
		}
		if disc != nil {
			out["discovery"] = disc
			if len(disc.Reclaimable) > 0 {
				out["reclaimable_tasks"] = disc.Reclaimable
			}
			if len(disc.DependenciesMismatch) > 0 {
				out["dependencies_mismatch"] = disc.DependenciesMismatch
			}
			if len(disc.GatesMismatch) > 0 {
				out["gates_mismatch"] = disc.GatesMismatch
			}
		}
		txt := formatSwarmStatus(snap, ready, disc, effStats, orphanHints)
		if boolArg(args, "include_quota") {
			var catalog []lsclient.ModelInfo
			if e.LS != nil {
				if models, err := e.LS.GetModels(ctx); err == nil {
					catalog = models
				}
			}
			report := swarm.BuildQuotaReport(snap, e.effectiveHost(), catalog, totalTokens, time.Now())
			seeds := make(map[string]string)
			swarm.CollectSwarmUsageSeeds(seeds, snap, "", false)
			report.IncludeUsage(e.Swarms.UsageTracker().AggregateCached(ctx, e.LS, "swarm:"+snap.SwarmID+":"+snap.Status, snap.Status != swarm.SwarmStatusActive, seeds))
			out["quota"] = report
			txt += "\n\n" + report.Summary()
		}
		if footer, peers := e.activeWorkspacePeersSummary(ctx, snap, callerConvID, callerRootConvID); footer != "" {
			txt += footer
			out["workspace_peers"] = peers
		}
		return out, txt, nil

	case "nex_worker_spawn":
		return e.dispatchWorkerSpawn(ctx, swarmID, callerConvID, args)

	case "nex_worker_manage":
		return e.dispatchWorkerManage(ctx, swarmID, callerConvID, args)

	case "nex_task_create":
		if rawBatch, ok := args["tasks"]; ok && rawBatch != nil {
			explicitHeavyPtrs := extractHeavyComputeItemPtrs(rawBatch)
			var batchWrap struct {
				Tasks []swarm.CreateTaskRequest `json:"tasks"`
			}
			if err := remarshal(args, &batchWrap); err != nil {
				return nil, "", err
			}
			if len(batchWrap.Tasks) > 0 {
				autoAssigned := make([]string, len(batchWrap.Tasks))
				for i := range batchWrap.Tasks {
					if i < len(explicitHeavyPtrs) && explicitHeavyPtrs[i] != nil {
						batchWrap.Tasks[i].HeavyCompute = explicitHeavyPtrs[i]
					}
					autoAssigned[i] = autoAssignTaskCostTier(&batchWrap.Tasks[i])
				}
				recs, err := e.Swarms.CreateTasksBatch(swarmID, callerConvID, batchWrap.Tasks)
				if err != nil {
					return nil, "", err
				}
				readyCount := 0
				var suggestedLite []string
				var autoStandard []string
				var heavyTasks []string
				for i, r := range recs {
					if r.Status == swarm.TaskStatusUnclaimed {
						readyCount++
					}
					var assigned string
					if i < len(autoAssigned) {
						assigned = autoAssigned[i]
					}
					switch {
					case assigned == swarm.CostTierTrivial || (strings.TrimSpace(r.CostTier) == "" && swarm.SuggestLiteCostTier(r.Name, r.Purpose)):
						suggestedLite = append(suggestedLite, r.Name)
					case assigned == swarm.CostTierStandard:
						autoStandard = append(autoStandard, r.Name)
					}
					if r.HeavyCompute {
						heavyTasks = append(heavyTasks, r.Name)
					}
				}
				txt := fmt.Sprintf("Batch created **%d** Nexum tasks (%d ready, %d waiting_deps/gate): `%s` .. `%s`",
					len(recs), readyCount, len(recs)-readyCount, recs[0].Name, recs[len(recs)-1].Name)
				out := map[string]any{"count": len(recs), "tasks": recs}
				if len(suggestedLite) > 0 {
					txt += fmt.Sprintf("\nAdvisory: suggested and auto-assigned `cost_tier=\"trivial\"` (`flash-lite`) for %d untagged task(s): %s",
						len(suggestedLite), strings.Join(suggestedLite, ", "))
					out["suggested_lite_tasks"] = suggestedLite
				}
				if len(autoStandard) > 0 {
					txt += fmt.Sprintf("\nAuto-assigned `cost_tier=\"standard\"` (`flash-next`) for %d untagged task(s): %s",
						len(autoStandard), strings.Join(autoStandard, ", "))
					out["auto_standard_tasks"] = autoStandard
				}
				if len(heavyTasks) > 0 {
					txt += fmt.Sprintf("\nMode A `heavy_compute=true` flagged for %d task(s): %s",
						len(heavyTasks), strings.Join(heavyTasks, ", "))
					out["heavy_compute_tasks"] = heavyTasks
				}
				return out, txt, nil
			}
		}
		explicitHeavyPtr := boolPtrArg(args, "heavy_compute")
		var req swarm.CreateTaskRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		if explicitHeavyPtr != nil {
			req.HeavyCompute = explicitHeavyPtr
		}
		req.SwarmID = swarmID
		req.CallerConvID = callerConvID
		autoTier := autoAssignTaskCostTier(&req)
		rec, err := e.Swarms.CreateTask(req)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Created task `%s` (status=%s, dissent_policy=%s, task_id=`%.12s`)", rec.Name, rec.Status, rec.DissentPolicy, rec.TaskID)
		if rec.RequiredAgent != "" {
			txt += fmt.Sprintf(" [required_agent=%s]", rec.RequiredAgent)
		}
		if rec.CostTier != "" {
			txt += fmt.Sprintf(" [cost_tier=%s]", rec.CostTier)
		}
		if rec.HeavyCompute {
			txt += " [heavy_compute=true]"
		} else if req.HeavyCompute != nil && !*req.HeavyCompute {
			txt += " [heavy_compute=false]"
		}
		switch {
		case autoTier == swarm.CostTierTrivial || (strings.TrimSpace(rec.CostTier) == "" && swarm.SuggestLiteCostTier(rec.Name, rec.Purpose)):
			txt += "\nAdvisory: suggested and auto-assigned `cost_tier=\"trivial\"` (`flash-lite`)."
		case autoTier == swarm.CostTierStandard:
			txt += "\nAuto-assigned `cost_tier=\"standard\"` (`flash-next`)."
		}
		return rec, txt, nil

	case "nex_task_claim":
		return e.dispatchTaskClaim(swarmID, callerConvID, args)

	case "nex_work_report":
		return e.dispatchWorkReport(swarmID, callerConvID, args)

	case "nex_witness_review":
		return e.dispatchWitnessReview(swarmID, callerConvID, args)

	case "nex_task_resolve":
		return e.dispatchTaskResolve(swarmID, callerConvID, args)

	case "nex_task_mutate":
		return e.dispatchTaskMutate(swarmID, callerConvID, args)

	case "nex_accord_open":
		normalizeAccordOpenRoles(args)
		if sub, ok := args["threshold_public_bundle"].(map[string]any); ok {
			cp := make(map[string]any, len(sub))
			for k, v := range sub {
				cp[k] = v
			}
			normalizeMapKeysCase(cp, func(string) {})
			args["threshold_public_bundle"] = cp
		}
		var req swarm.OpenAccordRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		req.SwarmID = swarmID
		req.CallerConvID = callerConvID
		rec, err := e.Swarms.OpenAccord(req)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Opened %s Accord `%s` (accord_id=`%.12s`, voters=@%s). Registered AccordGate on GoalPlan and woke voters.",
			rec.Privacy, rec.GateID, rec.AccordID, strings.Join(rec.Voters, ",@"))
		if rec.ThresholdT > 0 {
			txt += fmt.Sprintf(" [threshold=(%d,%d)]", rec.ThresholdT, rec.ThresholdN)
		}
		if rec.FreezePhase != "" {
			txt += fmt.Sprintf(" [freeze=%s]", rec.FreezePhase)
		}
		if rec.AutoActuateBinding {
			txt += " [auto_actuate_binding=true]"
		}
		if gs := formatGuardStatusesBrief(rec.GuardStatuses); gs != "" {
			txt += " " + gs
		}
		return rec, txt, nil

	case "nex_accord_propose":
		return e.dispatchAccordPropose(swarmID, callerConvID, args)

	case "nex_accord_vote":
		return e.dispatchAccordVote(swarmID, callerConvID, args)

	case "nex_accord_resolve":
		gateID := strArg(args, "gate_id")
		if boolArg(args, "prepare_threshold_snapshot") {
			snap, err := e.Swarms.PrepareAccordThresholdSnapshot(swarm.PrepareThresholdSnapshotRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				GateID:       gateID,
			})
			if err != nil {
				return nil, "", err
			}
			return snap, fmt.Sprintf("Prepared pure-public TwoPhaseThresholdSnapshot for Accord `%s` (votes=%d, head=`%.12s`).",
				gateID, snap.ParticipatingCount, snap.AggregateDigest), nil
		}
		if rawPartial, ok := args["threshold_partial"]; ok && rawPartial != nil {
			var partial nex.TwoPhaseThresholdPartialDecryption
			rawBytes, mErr := json.Marshal(rawPartial)
			if mErr != nil {
				return nil, "", fmt.Errorf("invalid threshold_partial: %w", mErr)
			}
			if uErr := json.Unmarshal(rawBytes, &partial); uErr != nil {
				return nil, "", fmt.Errorf("invalid threshold_partial: %w", uErr)
			}
			rec, err := e.Swarms.SubmitAccordThresholdPartial(swarm.SubmitThresholdPartialRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				GateID:       gateID,
				Partial:      partial,
			})
			if err != nil {
				return nil, "", err
			}
			partialCnt := 0
			if v3Rec, vErr := e.Swarms.V3Accords().Record(swarmID, rec.GateID); vErr == nil && v3Rec != nil {
				partialCnt = v3Rec.PartialCount
			}
			txt := fmt.Sprintf("Recorded threshold partial #%d on Accord `%s` (partials=%d/%d, phase=%s).",
				partial.AuthorityIndex, rec.GateID, partialCnt, rec.ThresholdT, rec.Phase)
			if rec.Outcome != nil && rec.Outcome.WinningOptionID != "" {
				txt += fmt.Sprintf(" Winner: `%s`.", rec.Outcome.WinningOptionID)
			}
			return rec, txt, nil
		}
		if boolArg(args, "contribute_partial") {
			rec, partial, err := e.Swarms.ContributeAccordThresholdPartial(swarm.ContributeThresholdPartialRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				GateID:       gateID,
			})
			if err != nil {
				return nil, "", err
			}
			partialCnt := 0
			if v3Rec, vErr := e.Swarms.V3Accords().Record(swarmID, rec.GateID); vErr == nil && v3Rec != nil {
				partialCnt = v3Rec.PartialCount
			}
			txt := fmt.Sprintf("Contributed authority partial #%d on Accord `%s` (partials=%d/%d, phase=%s).",
				partial.AuthorityIndex, rec.GateID, partialCnt, rec.ThresholdT, rec.Phase)
			if rec.Outcome != nil && rec.Outcome.WinningOptionID != "" {
				txt += fmt.Sprintf(" Auto-resolved winner: `%s`.", rec.Outcome.WinningOptionID)
			}
			return map[string]any{"accord": rec, "partial": partial}, txt, nil
		}
		rec, err := e.Swarms.ResolveAccord(swarm.ResolveAccordRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			GateID:       gateID,
			Reason:       strArg(args, "reason"),
		})
		if err != nil {
			return nil, "", err
		}
		winner := ""
		if rec.Outcome != nil {
			winner = rec.Outcome.WinningOptionID
		}
		txt := fmt.Sprintf("Resolved Accord `%s` -> **%s** (winner=`%s`, sealed_proof_ok=%t, AccordBundle verified offline).",
			rec.GateID, rec.Phase, winner, rec.SealedProofOK)
		if rec.ThresholdT > 0 {
			partialCnt := 0
			if v3Rec, vErr := e.Swarms.V3Accords().Record(swarmID, rec.GateID); vErr == nil && v3Rec != nil {
				partialCnt = v3Rec.PartialCount
			}
			txt += fmt.Sprintf(" [threshold=(%d,%d) partials=%d]", rec.ThresholdT, rec.ThresholdN, partialCnt)
		}
		if gs := formatGuardStatusesBrief(rec.GuardStatuses); gs != "" {
			txt += " " + gs
		}
		if len(rec.ActuatedResults) > 0 {
			last := rec.ActuatedResults[len(rec.ActuatedResults)-1]
			txt += fmt.Sprintf(" [actuated=%t kind=%s", last.Actuated, last.BindingKind)
			if last.CreatedTaskName != "" {
				txt += fmt.Sprintf(" task=%s", last.CreatedTaskName)
			}
			if len(last.ProtocolIDs) > 0 {
				txt += fmt.Sprintf(" protocols=%d", len(last.ProtocolIDs))
			}
			if last.AppliedDisposition != "" {
				txt += fmt.Sprintf(" disposition=%s", last.AppliedDisposition)
			}
			txt += "]"
		}
		return rec, txt, nil

	case "nex_accord_attest":
		gateID := strArg(args, "gate_id")
		slotKey := nonEmpty(strArg(args, "task_name"), nonEmpty(strArg(args, "evidence_id"), strArg(args, "protocol_id")))
		rec, err := e.Swarms.AttestAccordEvidence(swarmID, callerConvID, gateID, slotKey)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Attested verified evidence `%s` onto Accord `%s` (phase=%s, head=`%.12s`",
			slotKey, rec.GateID, rec.Phase, rec.Head)
		if rec.Phase != nex.AccordPhaseOpen && rec.Outcome != nil && rec.Outcome.WinningOptionID != "" {
			txt += fmt.Sprintf(", winner=`%s`", rec.Outcome.WinningOptionID)
		}
		txt += ")."
		if gs := formatGuardStatusesBrief(rec.GuardStatuses); gs != "" {
			txt += " " + gs
		}
		return rec, txt, nil

	case "nex_board_post":
		silent := boolArg(args, "silent")
		notify := strSliceArg(args, "notify")
		var ttlHops *int
		if rawTTL, hasTTL := args["ttl_hops"]; hasTTL && rawTTL != nil {
			v := intFromAny(rawTTL)
			ttlHops = &v
		}
		entry, err := e.Swarms.PostBoard(swarm.PostBoardRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			Text:         strArg(args, "text"),
			TaskName:     strArg(args, "task_name"),
			AccordGateID: strArg(args, "accord_gate_id"),
			Channel:      strArg(args, "channel"),
			ThreadID:     strArg(args, "thread_id"),
			Intent:       strArg(args, "intent"),
			TTLHops:      ttlHops,
			Silent:       silent,
			Notify:       notify,
		})
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Posted #%d to Two-Plane board", entry.Seq)
		if entry.Channel != "" {
			txt += fmt.Sprintf(" [#%s]", entry.Channel)
		}
		if entry.Meta != nil && entry.Meta["silent"] == "true" {
			txt += " (silent=true, zero wakes)"
		} else if len(notify) > 0 {
			txt += fmt.Sprintf(" (notify=@%s)", strings.Join(notify, ",@"))
		}
		txt += "."
		return entry, txt, nil

	case "nex_board_read":
		return e.dispatchBoardRead(swarmID, callerConvID, args)

	case "nex_artifact_read":
		return e.dispatchArtifactRead(swarmID, callerConvID, args)

	case "nex_wait":
		if strArg(args, "tool_name") != "" || strArg(args, "task_name") != "" || strArg(args, "content") != "" {
			return nil, "", errors.New("wrong tool: nex_wait does not accept task_name, content, or nested tool_name; call ToolName=\"nex_work_report\" directly with task_name, content, summary, and park=true")
		}
		waitScope := explicitSwarmID
		if waitScope == "" {
			waitScope = swarmID
		}
		wakeMode := strArg(args, "wake_mode")
		if sid := e.foregroundCoordinatorSwarm(callerConvID, waitScope); sid != "" {
			res, seq, err := e.Swarms.CoordinatorWaitStatus(sid, callerConvID, wakeMode)
			if err != nil {
				return nil, "", err
			}
			e.Swarms.RecordMCPActivity(callerConvID)
			out := formatWaitStructured(res)
			out["swarm_id"], out["board_seq"] = sid, seq
			txt := fmt.Sprintf("Stay in this chat to deliver the swarm results. Read nex_swarm_status(swarm_id=%q) now. Review the reported artifacts and resolve authorized tasks. While waiting for workers or reviewers, call nex_swarm_status with this swarm_id, after_seq set to the latest status swarm.board_seq (currently %d), and wait_seconds=20. Finish the swarm once its tasks are settled, then reply here with the findings, files changed, and checks run.", sid, seq)
			return out, txt, nil
		}
		res, err := e.Swarms.MarkWaitMulti(callerConvID, waitScope, wakeMode)
		if err != nil {
			return nil, "", err
		}
		return formatWaitStructured(res), formatWaitText(res), nil

	case "nex_blackboard_put":
		var req swarm.PutBlackboardRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		req.SwarmID = swarmID
		req.CallerConvID = callerConvID
		entry, warnings, err := e.Swarms.PutBlackboardEntryWithWarnings(ctx, req)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Recorded Blackboard entry `%s` (#%d, kind=%s, domain=%s, status=%s, sha256=`%.12s`): %s",
			entry.ID, entry.Seq, entry.Kind, nonEmpty(entry.Domain, "-"), entry.Status, entry.EntrySHA256, entry.Title)
		if req.PromoteToParent && len(warnings) == 0 {
			txt += " [promoted to parent]"
		}
		if ch := strArg(args, "notify_channel"); ch != "" {
			txt += fmt.Sprintf(" [notified #%s]", ch)
		}
		if len(warnings) > 0 {
			for _, w := range warnings {
				txt += "\nWarning: " + w
			}
			return map[string]any{"entry": entry, "warnings": warnings}, txt, nil
		}
		return entry, txt, nil

	case "nex_blackboard_query":
		var req swarm.QueryBlackboardRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		if req.FilePrefix == "" {
			req.FilePrefix = nonEmpty(strArg(args, "file"), strArg(args, "file_prefix"))
		}
		req.SwarmID = swarmID
		req.CallerConvID = callerConvID
		entries, err := e.Swarms.QueryBlackboard(req)
		if err != nil {
			return nil, "", err
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Blackboard query returned **%d** entry(s):\n", len(entries))
		for _, en := range entries {
			fmt.Fprintf(&b, "- **#%d** `%s` [%s/%s · %s] @%s: %s",
				en.Seq, en.ID, en.Kind, nonEmpty(en.Domain, "-"), en.Status, en.Author, en.Title)
			if len(en.Files) > 0 {
				fmt.Fprintf(&b, " (files=%s)", strings.Join(en.Files, ","))
			}
			if en.SupersedesID != "" {
				fmt.Fprintf(&b, " (supersedes=%s)", en.SupersedesID)
			}
			b.WriteString("\n")
			if strings.TrimSpace(en.Body) != "" {
				fmt.Fprintf(&b, "  > %s\n", en.Body)
			}
		}
		return map[string]any{"count": len(entries), "entries": entries}, b.String(), nil

	case "nex_accord_promote":
		normalizeRoleReqField(args, "mandatory_roles")
		var req swarm.PromoteAccordRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		if strings.TrimSpace(req.Purpose) == "" && strings.TrimSpace(req.Title) != "" {
			req.Purpose = req.Title
		}
		rec, err := e.Swarms.PromoteAccord(ctx, swarmID, callerConvID, req)
		if err != nil {
			return nil, "", err
		}
		optIDs := make([]string, 0, len(rec.Options))
		for _, o := range rec.Options {
			optIDs = append(optIDs, o.ID)
		}
		txt := fmt.Sprintf("Promoted Accord `%s` -> `%s` (accord_id=`%.12s`, privacy=%s, options=[%s], policy_hash=`%.12s`, voters=@%s).",
			req.SourceGateID, rec.GateID, rec.AccordID, rec.Privacy, strings.Join(optIDs, ", "), rec.PolicyHash, strings.Join(rec.Voters, ",@"))
		return rec, txt, nil

	case "nex_workspace":
		return e.dispatchWorkspace(ctx, callerConvID, callerRootConvID, args)

	case "nex_proof_export":
		return e.dispatchProofExport(swarmID, args)

	case "nex_external_effect":
		return e.dispatchExternalEffect(ctx, swarmID, callerConvID, args)

	case "nex_federation_peers":
		return e.dispatchFederationPeers(ctx, args)

	case "nex_swarm_join":
		return e.dispatchSwarmJoin(ctx, callerConvID, args)

	case "nex_decision_eval":
		return e.dispatchDecisionEval(ctx, strArg(args, "swarm_id"), callerConvID, args)

	case "nex_budget_transfer":
		var req swarm.BudgetTransferRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		req.SwarmID = swarmID
		req.CallerConvID = callerConvID
		res, err := e.Swarms.BudgetTransfer(req)
		if err != nil {
			return nil, "", err
		}
		var txt string
		if res.Receipt != nil {
			txt = fmt.Sprintf("ChargeLedger `%s`: %d tokens `%s` -> `%s` (seq=%d, child_grants=%d/%d, conservation=%t, signed=%t, hash=`%.12s`, state_root=`%.12s`).",
				res.Action, res.Receipt.Amount, res.Receipt.FromScope, res.Receipt.ToScope,
				res.Seq, res.ChildGrantsTotal, res.RootMaxTokens, res.ConservationOK, res.Receipt.Signed,
				res.Receipt.Hash, res.StateRoot)
		} else {
			txt = fmt.Sprintf("ChargeLedger `status` (root=`%s`, max=%d, child_grants=%d, seq=%d, conservation=%t, receipt_chain=%t, state_root=`%.12s`).",
				res.RootSwarmID, res.RootMaxTokens, res.ChildGrantsTotal, res.Seq,
				res.ConservationOK, res.ReceiptChainOK, res.StateRoot)
		}
		return res, txt, nil

	case "nex_steer":
		var req swarm.SteerRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		req.SwarmID = swarmID
		req.CallerConvID = callerConvID
		res, err := e.Swarms.Steer(req)
		if err != nil {
			return nil, "", err
		}
		var txt string
		switch res.Action {
		case "set":
			d := res.Directive.Signed.Directive
			txt = fmt.Sprintf("Signed steering directive `%s` (L%d op=%s epoch=%d pri=%d, payload=`%.12s`, L0=`%.12s`).",
				d.DirectiveID, d.Layer, d.Op, d.Epoch, d.Priority, d.PayloadSHA256, res.ConstitutionalL0Hash)
		case "revoke":
			d := res.Directive.Signed.Directive
			txt = fmt.Sprintf("Revoked steering directive `%s` (L%d epoch=%d, L0=`%.12s`).",
				d.DirectiveID, d.Layer, d.Epoch, res.ConstitutionalL0Hash)
		case "compose":
			txt = fmt.Sprintf("Composed steering context stack: **%d** active layer(s), eff=`%.12s`, L0=`%.12s`.",
				len(res.Layers), res.EffectiveContextHash, res.ConstitutionalL0Hash)
			if res.RenderedContext != "" {
				txt += "\n" + res.RenderedContext
			}
		default:
			txt = fmt.Sprintf("Steering directives for `%s`: **%d** persisted (epoch=%d, L0=`%.12s`).",
				res.SwarmID, len(res.Directives), res.SteeringEpoch, res.ConstitutionalL0Hash)
		}
		return res, txt, nil

	default:
		return nil, "", fmt.Errorf("unknown nectere MCP tool %q", name)
	}
}

// autoAssignTaskCostTier auto-classifies an unset ("" or "auto") CostTier on req
// via swarm.SuggestAutoTaskCostTier before task creation, returning the auto-assigned
// canonical tier ("trivial" or "standard") or "" when CostTier was explicit or unclassified.
func autoAssignTaskCostTier(req *swarm.CreateTaskRequest) string {
	if req == nil || swarm.NormalizeCostTier(req.CostTier) != "" {
		return ""
	}
	tier := swarm.NormalizeCostTier(swarm.SuggestAutoTaskCostTier(req.Name, req.Purpose, req.ReadOnly))
	if tier != "" {
		req.CostTier = tier
	}
	return tier
}

func (e *Executor) dispatchWorkerSpawn(ctx context.Context, swarmID, callerConvID string, args map[string]any) (any, string, error) {
	topPlacementPolicy, err := validatePlacementPolicyArg(strArg(args, "placement_policy"))
	if err != nil {
		return nil, "", err
	}
	if topPlacementPolicy != "" {
		args["placement_policy"] = topPlacementPolicy
	}
	if err := validateNestedPlacementPolicies(args, "pools"); err != nil {
		return nil, "", err
	}
	if err := validateNestedPlacementPolicies(args, "members"); err != nil {
		return nil, "", err
	}
	topStrategy := strings.ToLower(strArg(args, "witness_strategy"))
	topCount := intArg(args, "witness_count")
	topPin := readWorkerSpawnPinFlags(args)
	topAnnealingMode := strArg(args, "annealing_mode")
	topTransport := strArg(args, "transport")
	topComlinkPeer := strArg(args, "comlink_peer")
	topPreferredHostKind := normalizeHostKindArg(strArg(args, "preferred_host_kind"))
	topExplicitHostKind := normalizeHostKindArg(strArg(args, "host_kind"))
	topExplicitRequiredHK := normalizeHostKindArg(strArg(args, "required_host_kind"))
	if topExplicitHostKind != "" && topExplicitRequiredHK != "" && topExplicitHostKind != topExplicitRequiredHK {
		return nil, "", fmt.Errorf("conflicting host_kind %q and required_host_kind %q", topExplicitHostKind, topExplicitRequiredHK)
	}
	topRequiredHostKind := nonEmpty(topExplicitRequiredHK, topExplicitHostKind)
	topProviderFamily := swarm.NormalizeProviderFamily(strArg(args, "provider_family"))
	topScopedPaths := strSliceArg(args, "scoped_paths")
	topIncludeDirty := boolArg(args, "include_dirty_paths")
	topAllowDisjoint := boolArg(args, "allow_disjoint_dirty")
	// Expand compact pools[] shorthand into heterogeneous members[] so coordinators can spawn
	// multiple verifier + cost-tiered worker pools concurrently in ONE MCP RPC.
	if rawPools, ok := args["pools"]; ok && rawPools != nil {
		type poolSpawnItem struct {
			swarm.SpawnMemberBatchRequest
			RequiredHostKind   string   `json:"required_host_kind,omitempty"`
			ScopedPaths        []string `json:"scoped_paths,omitempty"`
			IncludeDirtyPaths  bool     `json:"include_dirty_paths,omitempty"`
			AllowDisjointDirty bool     `json:"allow_disjoint_dirty,omitempty"`
		}
		var poolWrap struct {
			Pools       []poolSpawnItem `json:"pools"`
			WitnessPool []string        `json:"witness_pool,omitempty"`
		}
		if err := remarshal(args, &poolWrap); err != nil {
			return nil, "", err
		}
		if len(poolWrap.Pools) > 0 {
			poolPinFlags := extractMemberPinFlags(rawPools)
			var expanded []swarm.SpawnMemberRequest
			for poolIdx, p := range poolWrap.Pools {
				var itemPin workerSpawnPinFlags
				if poolIdx < len(poolPinFlags) {
					itemPin = poolPinFlags[poolIdx]
				}
				pAllowSpillover, pStrictModelPin, pinErr := resolveMemberSpawnPin(topPin, itemPin, p.Model, fmt.Sprintf("pool %q", p.Name))
				if pinErr != nil {
					return nil, "", pinErr
				}
				count := p.N
				if len(p.Tasks) > count {
					count = len(p.Tasks)
				}
				if count <= 0 {
					count = 1
				}
				scoped := p.ScopedPaths
				if len(scoped) == 0 {
					scoped = topScopedPaths
				}
				incDirty := p.IncludeDirtyPaths || topIncludeDirty
				allowDisjoint := p.AllowDisjointDirty || topAllowDisjoint
				pExplicitHK := normalizeHostKindArg(p.HostKind)
				pExplicitReqHK := normalizeHostKindArg(p.RequiredHostKind)
				if pExplicitHK != "" && pExplicitReqHK != "" && pExplicitHK != pExplicitReqHK {
					return nil, "", fmt.Errorf("pool %q specifies conflicting host_kind %q and required_host_kind %q", p.Name, pExplicitHK, pExplicitReqHK)
				}
				pReqHK := nonEmpty(pExplicitReqHK, nonEmpty(pExplicitHK, topRequiredHostKind))
				pPrefHK := nonEmpty(normalizeHostKindArg(p.PreferredHostKind), topPreferredHostKind)
				pProvFam := nonEmpty(swarm.NormalizeProviderFamily(p.ProviderFamily), topProviderFamily)
				poolTransport, poolPeer, hkErr := e.resolveWorkerHostKind(
					ctx,
					nonEmpty(p.Transport, topTransport),
					nonEmpty(p.ComlinkPeer, topComlinkPeer),
					pReqHK,
					pPrefHK,
				)
				if hkErr != nil {
					return nil, "", hkErr
				}
				for i := 0; i < count; i++ {
					mName := p.Name
					if count > 1 || len(p.Tasks) > 1 {
						mName = fmt.Sprintf("%s-%d", p.Name, i+1)
					}
					tName := ""
					brief := p.Brief
					if i < len(p.Tasks) {
						tName = strings.TrimSpace(p.Tasks[i])
						if tName != "" && count > 1 {
							brief = fmt.Sprintf("[Shard %d/%d · Task %q]\n%s", i+1, count, tName, p.Brief)
						}
					}
					strat := p.WitnessStrategy
					if strat == "" {
						strat = topStrategy
					}
					wCnt := p.WitnessCount
					if wCnt <= 0 {
						wCnt = topCount
					}
					expanded = append(expanded, swarm.SpawnMemberRequest{
						Name:               mName,
						Role:               p.Role,
						Agent:              p.Agent,
						QuotaClass:         p.QuotaClass,
						Permissions:        append([]string(nil), p.Permissions...),
						CapabilityTags:     append([]string(nil), p.CapabilityTags...),
						Model:              p.Model,
						ProviderFamily:     pProvFam,
						Workspace:          p.Workspace,
						Transport:          poolTransport,
						HostKind:           pReqHK,
						PreferredHostKind:  pPrefHK,
						ComlinkPeer:        poolPeer,
						PlacementPolicy:    nonEmpty(p.PlacementPolicy, topPlacementPolicy),
						ForkFrom:           p.ForkFrom,
						PermissionPolicy:   p.PermissionPolicy,
						Brief:              brief,
						TaskPrefix:         p.TaskPrefix,
						TaskName:           tName,
						Witness:            p.Witness,
						WitnessStrategy:    strat,
						WitnessCount:       wCnt,
						StartParked:        p.StartParked,
						StartImmediate:     p.StartImmediate,
						AllowSpillover:     pAllowSpillover,
						AnnealingMode:      nonEmpty(p.AnnealingMode, topAnnealingMode),
						ExplicitModelPin:   p.ExplicitModelPin,
						StrictModelPin:     pStrictModelPin,
						Subscriptions:      p.Subscriptions,
						ScopedPaths:        scoped,
						IncludeDirtyPaths:  incDirty,
						AllowDisjointDirty: allowDisjoint,
					})
				}
			}
			mixedReq := swarm.SpawnMembersMixedRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				Members:      expanded,
				WitnessPool:  poolWrap.WitnessPool,
			}
			mems, err := e.Swarms.SpawnMembersMixed(ctx, mixedReq)
			var names []string
			for _, m := range mems {
				tag := "@" + m.Name + "(" + m.Role
				if m.ModelRequested != "" {
					tag += "," + m.ModelRequested
				}
				if m.StartParked {
					tag += ",parked"
				}
				tag += ")"
				names = append(names, tag)
			}
			if err != nil {
				if len(mems) > 0 {
					partial := map[string]any{
						"count":     len(mems),
						"requested": len(expanded),
						"members":   mems,
						"partial":   true,
						"error":     err.Error(),
					}
					txt := fmt.Sprintf("Partially pool-spawned **%d/%d** members (%s) before error.", len(mems), len(expanded), strings.Join(names, ", "))
					return partial, txt, err
				}
				return nil, "", err
			}
			txt := fmt.Sprintf("Pool-spawned **%d** members across %d pools (%s)", len(mems), len(poolWrap.Pools), strings.Join(names, ", "))
			return map[string]any{"count": len(mems), "pools": len(poolWrap.Pools), "members": mems}, txt, nil
		}
	}
	if rawMembers, ok := args["members"]; ok && rawMembers != nil {
		var mixedReq swarm.SpawnMembersMixedRequest
		if err := remarshal(args, &mixedReq); err != nil {
			return nil, "", err
		}
		if len(mixedReq.Members) > 0 {
			mixedReq.SwarmID = swarmID
			mixedReq.CallerConvID = callerConvID
			memberStrategies := extractMemberStrategies(rawMembers)
			memberPrefHK, memberReqHK, memberHostHK, memberProvFam := extractMemberSpawnRoutingHints(rawMembers)
			memberPinFlags := extractMemberPinFlags(rawMembers)
			for i := range mixedReq.Members {
				var itemPin workerSpawnPinFlags
				if i < len(memberPinFlags) {
					itemPin = memberPinFlags[i]
				}
				mAllowSpillover, mStrictModelPin, pinErr := resolveMemberSpawnPin(topPin, itemPin, mixedReq.Members[i].Model, fmt.Sprintf("member %q", mixedReq.Members[i].Name))
				if pinErr != nil {
					return nil, "", pinErr
				}
				strat := topStrategy
				if i < len(memberStrategies) && memberStrategies[i] != "" {
					strat = memberStrategies[i]
				}
				if mixedReq.Members[i].WitnessStrategy == "" && strat != "" {
					mixedReq.Members[i].WitnessStrategy = strat
				}
				if mixedReq.Members[i].WitnessCount <= 0 && topCount > 0 {
					mixedReq.Members[i].WitnessCount = topCount
				}
				mixedReq.Members[i].AllowSpillover = mAllowSpillover
				mixedReq.Members[i].StrictModelPin = mStrictModelPin
				if mixedReq.Members[i].AnnealingMode == "" && topAnnealingMode != "" {
					mixedReq.Members[i].AnnealingMode = topAnnealingMode
				}
				if mixedReq.Members[i].Transport == "" && topTransport != "" {
					mixedReq.Members[i].Transport = topTransport
				}
				if mixedReq.Members[i].ComlinkPeer == "" && topComlinkPeer != "" {
					mixedReq.Members[i].ComlinkPeer = topComlinkPeer
				}
				mPrefHK := topPreferredHostKind
				if i < len(memberPrefHK) && memberPrefHK[i] != "" {
					mPrefHK = memberPrefHK[i]
				}
				mExplicitReq := ""
				if i < len(memberReqHK) {
					mExplicitReq = memberReqHK[i]
				}
				mExplicitHK := normalizeHostKindArg(mixedReq.Members[i].HostKind)
				if i < len(memberHostHK) && memberHostHK[i] != "" {
					mExplicitHK = memberHostHK[i]
				}
				if mExplicitHK != "" && mExplicitReq != "" && mExplicitHK != mExplicitReq {
					return nil, "", fmt.Errorf("member %q specifies conflicting host_kind %q and required_host_kind %q", mixedReq.Members[i].Name, mExplicitHK, mExplicitReq)
				}
				mReqHK := nonEmpty(mExplicitReq, nonEmpty(mExplicitHK, topRequiredHostKind))
				mProvFam := swarm.NormalizeProviderFamily(mixedReq.Members[i].ProviderFamily)
				if i < len(memberProvFam) && memberProvFam[i] != "" {
					mProvFam = memberProvFam[i]
				}
				if mProvFam == "" {
					mProvFam = topProviderFamily
				}
				resolvedTr, resolvedPeer, hkErr := e.resolveWorkerHostKind(ctx, mixedReq.Members[i].Transport, mixedReq.Members[i].ComlinkPeer, mReqHK, mPrefHK)
				if hkErr != nil {
					return nil, "", hkErr
				}
				mixedReq.Members[i].Transport = resolvedTr
				mixedReq.Members[i].ComlinkPeer = resolvedPeer
				mixedReq.Members[i].HostKind = mReqHK
				mixedReq.Members[i].PreferredHostKind = mPrefHK
				mixedReq.Members[i].ProviderFamily = mProvFam
				if mixedReq.Members[i].PlacementPolicy == "" && topPlacementPolicy != "" {
					mixedReq.Members[i].PlacementPolicy = topPlacementPolicy
				}
				if len(mixedReq.Members[i].ScopedPaths) == 0 && len(topScopedPaths) > 0 {
					mixedReq.Members[i].ScopedPaths = topScopedPaths
				}
				if topIncludeDirty && !mixedReq.Members[i].IncludeDirtyPaths {
					mixedReq.Members[i].IncludeDirtyPaths = true
				}
				if topAllowDisjoint && !mixedReq.Members[i].AllowDisjointDirty {
					mixedReq.Members[i].AllowDisjointDirty = true
				}
				if strat == "all_verifiers" && mixedReq.Members[i].TaskName != "" && mixedReq.Members[i].Witness == "" && len(mixedReq.Members[i].Witnesses) == 0 {
					if vers := e.collectSpawnVerifiers(swarmID, mixedReq.Members, mixedReq.Members[i].Name); len(vers) > 0 {
						mixedReq.Members[i].Witnesses = vers
					}
				}
			}
			mems, err := e.Swarms.SpawnMembersMixed(ctx, mixedReq)
			var names []string
			for _, m := range mems {
				tag := "@" + m.Name + "(" + m.Role
				if m.ModelRequested != "" {
					tag += "," + m.ModelRequested
				}
				if m.StartParked {
					tag += ",parked"
				}
				tag += ")"
				names = append(names, tag)
			}
			if err != nil {
				if len(mems) > 0 {
					partial := map[string]any{
						"count":     len(mems),
						"requested": len(mixedReq.Members),
						"members":   mems,
						"partial":   true,
						"error":     err.Error(),
					}
					txt := fmt.Sprintf("Partially spawned **%d/%d** mixed members (%s) before error.", len(mems), len(mixedReq.Members), strings.Join(names, ", "))
					return partial, txt, err
				}
				return nil, "", err
			}
			txt := fmt.Sprintf("Mixed-spawned **%d** members (%s)", len(mems), strings.Join(names, ", "))
			return map[string]any{"count": len(mems), "members": mems}, txt, nil
		}
	}

	var batchReq swarm.SpawnMemberBatchRequest
	if err := remarshal(args, &batchReq); err != nil {
		return nil, "", err
	}
	batchAllowSpillover, batchStrictModelPin, pinErr := resolveMemberSpawnPin(topPin, workerSpawnPinFlags{}, batchReq.Model, "")
	if pinErr != nil {
		return nil, "", pinErr
	}
	batchReq.AllowSpillover = batchAllowSpillover
	batchReq.StrictModelPin = batchStrictModelPin
	if rawSP, hasSP := args["start_parked"]; hasSP {
		if sp, ok := rawSP.(bool); ok && !sp {
			batchReq.StartImmediate = true
		}
	}
	topWitnesses := strSliceArg(args, "witnesses")
	hasScopedOpts := len(topScopedPaths) > 0 || topIncludeDirty || topAllowDisjoint
	if batchReq.N > 1 || len(batchReq.Tasks) > 1 || (len(batchReq.Tasks) == 1 && len(topWitnesses) == 0 && !hasScopedOpts) {
		resolvedBatchTransport, resolvedBatchPeer, hkErr := e.resolveWorkerHostKind(
			ctx,
			nonEmpty(batchReq.Transport, topTransport),
			nonEmpty(batchReq.ComlinkPeer, topComlinkPeer),
			nonEmpty(normalizeHostKindArg(batchReq.HostKind), topRequiredHostKind),
			nonEmpty(normalizeHostKindArg(batchReq.PreferredHostKind), topPreferredHostKind),
		)
		if hkErr != nil {
			return nil, "", hkErr
		}
		batchReq.Transport = resolvedBatchTransport
		batchReq.ComlinkPeer = resolvedBatchPeer
		batchReq.HostKind = nonEmpty(normalizeHostKindArg(batchReq.HostKind), topRequiredHostKind)
		batchReq.PreferredHostKind = nonEmpty(normalizeHostKindArg(batchReq.PreferredHostKind), topPreferredHostKind)
		batchReq.ProviderFamily = nonEmpty(swarm.NormalizeProviderFamily(batchReq.ProviderFamily), topProviderFamily)
		if len(batchReq.WitnessPool) == 0 && len(topWitnesses) > 0 && (batchReq.N > 1 || len(batchReq.Tasks) > 1) {
			batchReq.WitnessPool = topWitnesses
		}
		var (
			mems []*swarm.MemberRecord
			err  error
		)
		if hasScopedOpts {
			count := len(batchReq.Tasks)
			if count == 0 {
				count = batchReq.N
			}
			if count > 512 {
				return nil, "", fmt.Errorf("batch spawn count %d exceeds max 512", count)
			}
			base := strings.TrimSpace(batchReq.Name)
			if len(base) > 22 {
				base = strings.TrimRight(base[:22], "-_")
			}
			if base == "" || strings.EqualFold(base, swarm.RoleCoordinator) || strings.EqualFold(base, "all") {
				return nil, "", fmt.Errorf("invalid base member name %q", batchReq.Name)
			}
			strat := nonEmpty(batchReq.WitnessStrategy, topStrategy)
			wCnt := batchReq.WitnessCount
			if wCnt <= 0 {
				wCnt = topCount
			}
			var allVers []string
			if strings.EqualFold(strat, "all_verifiers") {
				allVers = e.collectSpawnVerifiers(swarmID, nil, "")
			}
			transport := resolvedBatchTransport
			comlinkPeer := resolvedBatchPeer
			expanded := make([]swarm.SpawnMemberRequest, 0, count)
			for i := 0; i < count; i++ {
				tName := ""
				brief := batchReq.Brief
				if i < len(batchReq.Tasks) {
					tName = strings.TrimSpace(batchReq.Tasks[i])
					if tName != "" {
						brief = fmt.Sprintf("[Shard %d/%d · Task %q]\n%s", i+1, count, tName, batchReq.Brief)
					}
				}
				var wList []string
				if strings.EqualFold(strat, "all_verifiers") && tName != "" && batchReq.Witness == "" && len(allVers) > 0 {
					wList = append([]string(nil), allVers...)
				}
				expanded = append(expanded, swarm.SpawnMemberRequest{
					Name:               fmt.Sprintf("%s-%d", base, i+1),
					Role:               batchReq.Role,
					Agent:              batchReq.Agent,
					QuotaClass:         batchReq.QuotaClass,
					Permissions:        append([]string(nil), batchReq.Permissions...),
					CapabilityTags:     append([]string(nil), batchReq.CapabilityTags...),
					Model:              batchReq.Model,
					ProviderFamily:     batchReq.ProviderFamily,
					Workspace:          batchReq.Workspace,
					Transport:          transport,
					HostKind:           batchReq.HostKind,
					PreferredHostKind:  batchReq.PreferredHostKind,
					ComlinkPeer:        comlinkPeer,
					PlacementPolicy:    nonEmpty(batchReq.PlacementPolicy, topPlacementPolicy),
					ForkFrom:           batchReq.ForkFrom,
					PermissionPolicy:   batchReq.PermissionPolicy,
					Brief:              brief,
					TaskPrefix:         batchReq.TaskPrefix,
					TaskName:           tName,
					Witness:            batchReq.Witness,
					Witnesses:          wList,
					WitnessStrategy:    strat,
					WitnessCount:       wCnt,
					StartParked:        batchReq.StartParked,
					StartImmediate:     batchReq.StartImmediate,
					AllowSpillover:     batchReq.AllowSpillover,
					AnnealingMode:      nonEmpty(batchReq.AnnealingMode, topAnnealingMode),
					ExplicitModelPin:   batchReq.ExplicitModelPin,
					StrictModelPin:     batchReq.StrictModelPin,
					Subscriptions:      append([]string(nil), batchReq.Subscriptions...),
					ScopedPaths:        append([]string(nil), topScopedPaths...),
					IncludeDirtyPaths:  topIncludeDirty,
					AllowDisjointDirty: topAllowDisjoint,
				})
			}
			mems, err = e.Swarms.SpawnMembersMixed(ctx, swarm.SpawnMembersMixedRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				Members:      expanded,
				WitnessPool:  batchReq.WitnessPool,
			})
		} else {
			batchReq.SwarmID = swarmID
			batchReq.CallerConvID = callerConvID
			if batchReq.PlacementPolicy == "" {
				batchReq.PlacementPolicy = topPlacementPolicy
			}
			mems, err = e.Swarms.SpawnMemberBatch(ctx, batchReq)
		}
		var names []string
		for _, m := range mems {
			names = append(names, "@"+m.Name)
		}
		if err != nil {
			if len(mems) > 0 {
				partial := map[string]any{
					"count":   len(mems),
					"members": mems,
					"partial": true,
					"error":   err.Error(),
				}
				txt := fmt.Sprintf("Partially spawned **%d** members (%s) before error.", len(mems), strings.Join(names, ", "))
				return partial, txt, err
			}
			return nil, "", err
		}
		txt := fmt.Sprintf("Batch spawned **%d** members (%s) — role=%s, model=%s, workspace=%s",
			len(mems), strings.Join(names, ", "), nonEmpty(batchReq.Role, "worker"), nonEmpty(batchReq.Model, "agent default"), nonEmpty(batchReq.Workspace, "inherit"))
		return map[string]any{"count": len(mems), "members": mems}, txt, nil
	}

	var req swarm.SpawnMemberRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	singleAllowSpillover, singleStrictModelPin, pinErr := resolveMemberSpawnPin(topPin, workerSpawnPinFlags{}, req.Model, "")
	if pinErr != nil {
		return nil, "", pinErr
	}
	req.AllowSpillover = singleAllowSpillover
	req.StrictModelPin = singleStrictModelPin
	if req.TaskName == "" && len(batchReq.Tasks) == 1 {
		req.TaskName = batchReq.Tasks[0]
	}
	if req.Witness == "" && len(req.Witnesses) == 0 && len(batchReq.WitnessPool) > 0 {
		req.Witness = batchReq.WitnessPool[0]
	}
	if topStrategy == "all_verifiers" && req.TaskName != "" && req.Witness == "" && len(req.Witnesses) == 0 {
		if vers := e.collectSpawnVerifiers(swarmID, nil, req.Name); len(vers) > 0 {
			req.Witnesses = vers
		}
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	req.PlacementPolicy = nonEmpty(strings.TrimSpace(req.PlacementPolicy), topPlacementPolicy)
	singleReqHK := nonEmpty(topExplicitRequiredHK, nonEmpty(normalizeHostKindArg(req.HostKind), topExplicitHostKind))
	singlePrefHK := nonEmpty(normalizeHostKindArg(req.PreferredHostKind), topPreferredHostKind)
	singleProvFam := nonEmpty(swarm.NormalizeProviderFamily(req.ProviderFamily), topProviderFamily)
	resolvedTransport, resolvedPeer, hkErr := e.resolveWorkerHostKind(ctx, req.Transport, req.ComlinkPeer, singleReqHK, singlePrefHK)
	if hkErr != nil {
		return nil, "", hkErr
	}
	req.Transport = resolvedTransport
	req.ComlinkPeer = resolvedPeer
	req.HostKind = singleReqHK
	req.PreferredHostKind = singlePrefHK
	req.ProviderFamily = singleProvFam
	mem, err := e.Swarms.SpawnMember(ctx, req)
	if err != nil {
		return nil, "", err
	}
	stateNote := mem.State
	if mem.StartParked {
		stateNote = "waiting (start_parked)"
	}
	txt := fmt.Sprintf("Spawned **@%s** (role=%s, agent=%s, model=%s, workspace=%s, state=%s, conv=`%s`, public_id=`%.12s`)",
		mem.Name, mem.Role, mem.Agent, nonEmpty(mem.ModelLabel, "agent default"), mem.WorkspaceMode, stateNote, mem.ConversationID, mem.PublicID)
	if len(mem.Permissions) > 0 {
		txt += fmt.Sprintf("\n- Permissions: `%s`", strings.Join(mem.Permissions, ", "))
	}
	if topPlacementPolicy != "" {
		txt += fmt.Sprintf("\n- Placement policy: `%s`", topPlacementPolicy)
	}
	if mem.Worktree != nil {
		txt += fmt.Sprintf("\n- Git worktree: `%s` (branch `%s`)", mem.Worktree.Path, mem.Worktree.Branch)
	}
	return mem, txt, nil
}

func normalizeHostKindArg(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

func peerHasHostKind(p swarm.FederationPeerInfo, hk string) bool {
	if hk == "" {
		return true
	}
	for _, k := range p.HostKinds {
		if strings.EqualFold(strings.TrimSpace(k), hk) {
			return true
		}
	}
	return false
}

func peerIsOnlineForHostKind(p swarm.FederationPeerInfo) bool {
	if p.Online {
		return true
	}
	st := strings.ToLower(strings.TrimSpace(p.State))
	if st == "offline" || st == "closed" {
		return false
	}
	return p.Eligible
}

func peerMatchesExplicitTarget(p swarm.FederationPeerInfo, target string) bool {
	t := strings.TrimSpace(target)
	if t == "" {
		return false
	}
	for _, cand := range []string{p.PeerNumber, p.PeerShortID, p.HostLabel, p.ProfileName} {
		if c := strings.TrimSpace(cand); c != "" && strings.EqualFold(c, t) {
			return true
		}
	}
	if len(t) >= 8 && strings.HasPrefix(strings.ToLower(strings.TrimSpace(p.PeerNumber)), strings.ToLower(t)) {
		return true
	}
	return false
}

func (e *Executor) resolveWorkerHostKind(ctx context.Context, transport, comlinkPeer, reqHKRaw, prefHKRaw string) (string, string, error) {
	reqHK := normalizeHostKindArg(reqHKRaw)
	prefHK := normalizeHostKindArg(prefHKRaw)
	if reqHK == "" && prefHK == "" {
		return transport, comlinkPeer, nil
	}
	tr := strings.ToLower(strings.TrimSpace(transport))
	peer := strings.TrimSpace(comlinkPeer)
	if reqHK != "" {
		if tr == swarm.TransportLocal || tr == swarm.TransportExec {
			return "", "", fmt.Errorf("required_host_kind %q is incompatible with transport=%q", reqHK, tr)
		}
		if e == nil || e.Swarms == nil {
			return "", "", fmt.Errorf("required_host_kind %q failed: swarm manager unavailable", reqHK)
		}
		deferAuto := e.Swarms.HasProfileHostSelector() && (peer == "" || strings.EqualFold(peer, "auto"))
		minFree := 1
		if deferAuto {
			minFree = 0
		}
		snap, err := e.Swarms.ListFederationPeers(ctx, swarm.FederationPeerQuery{
			RequiredHostKind:  reqHK,
			PreferredHostKind: prefHK,
			RequireOnline:     true,
			MinFreeSlots:      minFree,
		})
		if err != nil {
			return "", "", fmt.Errorf("required_host_kind %q peer lookup failed: %w", reqHK, err)
		}
		if peer == "" || strings.EqualFold(peer, "auto") {
			for _, p := range snap.Peers {
				canDeferFull := deferAuto && p.IneligibleReason == "insufficient_free_slots"
				if (p.Eligible || canDeferFull) && peerIsOnlineForHostKind(p) && peerHasHostKind(p, reqHK) {
					if chosen := nonEmpty(strings.TrimSpace(p.PeerNumber), strings.TrimSpace(p.PeerShortID)); chosen != "" {
						// Defer concrete peer choice to per-member profile scoring when available so
						// batch/pool spawns spread across all matching peers (including oversubscribed
						// queueing when all matching peers are full) instead of hard-pinning snap.Peers[0].
						if e.Swarms.HasProfileHostSelector() {
							return nonEmpty(transport, swarm.TransportComlink), "auto", nil
						}
						return transport, chosen, nil
					}
				}
			}
			return "", "", fmt.Errorf("no eligible online Comlink peer with required_host_kind=%q and >=1 free slot", reqHK)
		}
		for _, p := range snap.Peers {
			if peerMatchesExplicitTarget(p, peer) && peerIsOnlineForHostKind(p) && peerHasHostKind(p, reqHK) {
				return transport, peer, nil
			}
		}
		return "", "", fmt.Errorf("comlink_peer %q is not an online peer advertising required_host_kind=%q", peer, reqHK)
	}
	if tr == swarm.TransportLocal || tr == swarm.TransportExec {
		return transport, comlinkPeer, nil
	}
	if peer != "" && !strings.EqualFold(peer, "auto") {
		return transport, comlinkPeer, nil
	}
	if e == nil || e.Swarms == nil {
		return transport, comlinkPeer, nil
	}
	if e.Swarms.HasProfileHostSelector() {
		return transport, comlinkPeer, nil
	}
	snap, err := e.Swarms.ListFederationPeers(ctx, swarm.FederationPeerQuery{
		PreferredHostKind: prefHK,
		RequireOnline:     true,
		MinFreeSlots:      1,
	})
	if err != nil {
		return transport, comlinkPeer, nil
	}
	for _, p := range snap.Peers {
		if p.Eligible && peerIsOnlineForHostKind(p) && peerHasHostKind(p, prefHK) {
			if chosen := nonEmpty(strings.TrimSpace(p.PeerNumber), strings.TrimSpace(p.PeerShortID)); chosen != "" {
				return transport, chosen, nil
			}
		}
	}
	return transport, comlinkPeer, nil
}

func extractMemberSpawnRoutingHints(raw any) (pref, req, host, provFam []string) {
	extract := func(m map[string]any, i int) {
		pref[i] = normalizeHostKindArg(strArg(m, "preferred_host_kind"))
		req[i] = normalizeHostKindArg(strArg(m, "required_host_kind"))
		host[i] = normalizeHostKindArg(strArg(m, "host_kind"))
		provFam[i] = swarm.NormalizeProviderFamily(strArg(m, "provider_family"))
	}
	switch list := raw.(type) {
	case []any:
		pref = make([]string, len(list))
		req = make([]string, len(list))
		host = make([]string, len(list))
		provFam = make([]string, len(list))
		for i, el := range list {
			if m, ok := el.(map[string]any); ok {
				extract(m, i)
			}
		}
	case []map[string]any:
		pref = make([]string, len(list))
		req = make([]string, len(list))
		host = make([]string, len(list))
		provFam = make([]string, len(list))
		for i, m := range list {
			extract(m, i)
		}
	}
	return pref, req, host, provFam
}

func extractMemberStrategies(raw any) []string {
	var out []string
	switch list := raw.(type) {
	case []any:
		out = make([]string, len(list))
		for i, el := range list {
			if m, ok := el.(map[string]any); ok {
				out[i] = strings.ToLower(strArg(m, "witness_strategy"))
			}
		}
	case []map[string]any:
		out = make([]string, len(list))
		for i, m := range list {
			out[i] = strings.ToLower(strArg(m, "witness_strategy"))
		}
	}
	return out
}

type workerSpawnPinFlags struct {
	allowSpillover    bool
	hasAllowSpillover bool
	strictModelPin    bool
	hasStrictModelPin bool
}

func boolArgPresence(m map[string]any, key string) (val bool, present bool) {
	if m == nil {
		return false, false
	}
	raw, ok := m[key]
	if !ok || raw == nil {
		return false, false
	}
	b, ok := raw.(bool)
	if !ok {
		return false, false
	}
	return b, true
}

func readWorkerSpawnPinFlags(m map[string]any) workerSpawnPinFlags {
	allow, hasAllow := boolArgPresence(m, "allow_spillover")
	strict, hasStrict := boolArgPresence(m, "strict_model_pin")
	return workerSpawnPinFlags{
		allowSpillover:    allow,
		hasAllowSpillover: hasAllow,
		strictModelPin:    strict,
		hasStrictModelPin: hasStrict,
	}
}

func extractMemberPinFlags(raw any) []workerSpawnPinFlags {
	var out []workerSpawnPinFlags
	switch list := raw.(type) {
	case []any:
		out = make([]workerSpawnPinFlags, len(list))
		for i, el := range list {
			if m, ok := el.(map[string]any); ok {
				out[i] = readWorkerSpawnPinFlags(m)
			}
		}
	case []map[string]any:
		out = make([]workerSpawnPinFlags, len(list))
		for i, m := range list {
			out[i] = readWorkerSpawnPinFlags(m)
		}
	}
	return out
}

func isConcreteNonAutoModel(model string) bool {
	raw := strings.TrimSpace(model)
	if raw == "" {
		return false
	}
	if strings.EqualFold(raw, "auto") || strings.HasPrefix(strings.ToLower(raw), "auto:") {
		return false
	}
	return true
}

func resolveMemberSpawnPin(top, item workerSpawnPinFlags, model, label string) (allowSpillover, strictModelPin bool, err error) {
	effAllow := top.allowSpillover
	hasEffAllow := top.hasAllowSpillover
	if item.hasAllowSpillover {
		effAllow = item.allowSpillover
		hasEffAllow = true
	}
	effStrict := top.strictModelPin
	if item.hasStrictModelPin {
		effStrict = item.strictModelPin
	}
	if effStrict && effAllow {
		if label != "" {
			return false, false, fmt.Errorf("%s: strict_model_pin and allow_spillover are mutually exclusive", label)
		}
		return false, false, fmt.Errorf("strict_model_pin and allow_spillover are mutually exclusive")
	}
	if hasEffAllow && !effAllow && isConcreteNonAutoModel(model) {
		effStrict = true
	}
	return effAllow, effStrict, nil
}

func (e *Executor) collectSpawnVerifiers(swarmID string, pending []swarm.SpawnMemberRequest, exclude string) []string {
	seen := make(map[string]bool)
	excl := strings.ToLower(strings.TrimSpace(exclude))
	var out []string
	add := func(name string) {
		n := strings.ToLower(strings.TrimSpace(name))
		if n == "" || n == excl || seen[n] {
			return
		}
		seen[n] = true
		out = append(out, n)
	}
	if snap, ok := e.Swarms.GetSwarm(swarmID); ok {
		for _, mem := range snap.Members {
			if mem != nil && mem.Role == swarm.RoleVerifier && mem.State != swarm.MemberStateKilled {
				add(mem.Name)
			}
		}
	}
	for _, mr := range pending {
		if strings.EqualFold(strings.TrimSpace(mr.Role), swarm.RoleVerifier) {
			add(mr.Name)
		}
	}
	sort.Strings(out)
	return out
}

func (e *Executor) dispatchWorkerManage(ctx context.Context, swarmID, callerConvID string, args map[string]any) (any, string, error) {
	action := strings.ToLower(strArg(args, "action"))
	switch action {
	case "models":
		if e.LS == nil {
			return nil, "", errors.New("language server unavailable")
		}
		models, err := e.LS.GetModels(ctx)
		if err != nil {
			return nil, "", err
		}
		var b strings.Builder
		b.WriteString("Available models:\n")
		for _, m := range models {
			if m.Disabled {
				continue
			}
			fmt.Fprintf(&b, "- **%s** (`%s`)", m.Label, m.ModelEnum)
			if m.QuotaKnown {
				fmt.Fprintf(&b, " — quota %.0f%%", m.QuotaPct)
			} else {
				b.WriteString(" — quota unavailable")
			}
			if len(m.AliasHints) > 0 {
				fmt.Fprintf(&b, " (aliases: %s)", strings.Join(m.AliasHints, ", "))
			}
			if len(m.SupportedReasoningEfforts) > 0 {
				fmt.Fprintf(&b, " (reasoning efforts: %s)", strings.Join(m.SupportedReasoningEfforts, ", "))
			}
			if tag := swarm.ModelRoleTag(m); tag != "" {
				fmt.Fprintf(&b, " [%s]", tag)
			}
			b.WriteString("\n")
		}
		return map[string]any{"models": models}, b.String(), nil

	case "switch_model", "model":
		mem, err := e.Swarms.SwitchModel(ctx, swarmID, callerConvID, strArg(args, "name"), strArg(args, "model"))
		if err != nil {
			return nil, "", err
		}
		return mem, fmt.Sprintf("Switched @%s to %s (`%s`)", mem.Name, mem.ModelLabel, mem.ModelEnum), nil

	case "kill":
		names := strSliceArg(args, "names")
		killAll := boolArg(args, "kill_all")
		killRole := strArg(args, "kill_role")
		force := boolArg(args, "force")
		cascade := true
		if rawCascade, hasCascade := args["cascade"]; hasCascade && rawCascade != nil {
			cascade = boolArg(args, "cascade")
		}
		if len(names) > 0 || killAll || killRole != "" {
			if single := strArg(args, "name"); single != "" {
				names = append(names, single)
			}
			res, err := e.Swarms.KillMembersBatch(ctx, swarm.KillMembersBatchRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				Names:        names,
				KillAll:      killAll,
				KillRole:     killRole,
				Force:        force,
			})
			if err != nil {
				return res, "", err
			}
			var prunedChildren []string
			if cascade && len(res.Killed) > 0 {
				var kMembers []string
				for _, kr := range res.Killed {
					if kr != nil && kr.Member != nil {
						kMembers = append(kMembers, kr.Member.Name)
					}
				}
				prunedChildren = e.pruneChildrenForMembers(ctx, swarmID, callerConvID, kMembers)
			}
			var b strings.Builder
			if len(res.Killed) == 0 {
				b.WriteString("Batch kill: 0 members terminated.")
			} else {
				var kNames []string
				for _, kr := range res.Killed {
					if kr != nil && kr.Member != nil {
						kNames = append(kNames, "@"+kr.Member.Name)
					}
				}
				fmt.Fprintf(&b, "Batch killed **%d** member(s): %s.", len(res.Killed), strings.Join(kNames, ", "))
				for _, kr := range res.Killed {
					if kr != nil && kr.Member != nil && kr.ArchivedTranscript != "" {
						fmt.Fprintf(&b, "\n- @%s archived_transcript: `%s`", kr.Member.Name, kr.ArchivedTranscript)
					}
				}
			}
			if len(prunedChildren) > 0 {
				fmt.Fprintf(&b, "\nCascaded prune to %d child swarm(s): %s", len(prunedChildren), strings.Join(prunedChildren, ", "))
			}
			if len(res.Errors) > 0 {
				fmt.Fprintf(&b, "\nErrors (%d): %s", len(res.Errors), strings.Join(res.Errors, "; "))
			}
			return res, b.String(), nil
		}
		res, err := e.Swarms.KillMember(ctx, swarmID, callerConvID, strArg(args, "name"), force)
		if err != nil {
			return res, "", err
		}
		var prunedChildren []string
		if cascade && res.Member != nil {
			prunedChildren = e.pruneChildrenForMembers(ctx, swarmID, callerConvID, []string{res.Member.Name})
		}
		txt := fmt.Sprintf("Killed @%s cleanly.", res.Member.Name)
		if res.ArchivedTranscript != "" {
			txt += fmt.Sprintf(" Archived transcript: `%s`", res.ArchivedTranscript)
		}
		if len(prunedChildren) > 0 {
			txt += fmt.Sprintf(" Cascaded prune to child swarm(s): %s.", strings.Join(prunedChildren, ", "))
		}
		return res, txt, nil

	case "finish":
		if strings.TrimSpace(callerConvID) == "" {
			return nil, "", errors.New("only @coordinator (or an ancestor @coordinator) may finish or cancel a swarm")
		}
		killMembers := boolArg(args, "kill_members")
		cascade := true
		if rawCascade, hasCascade := args["cascade"]; hasCascade && rawCascade != nil {
			cascade = boolArg(args, "cascade")
		}
		force := boolArg(args, "force")
		snap, err := e.Swarms.FinishSwarmWithForce(ctx, swarmID, callerConvID, strArg(args, "status"), killMembers, cascade, force)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Swarm `%s` marked **%s**", snap.SwarmID, snap.Status)
		if killMembers {
			txt += " (all non-coordinator members killed cleanly)"
		}
		if cascade {
			txt += " (cascade=true)"
		}
		if force {
			txt += " (force=true)"
		}
		txt += "."
		return snap, txt, nil

	case "prune":
		if strings.TrimSpace(callerConvID) == "" {
			return nil, "", errors.New("only child @coordinator or an ancestor @coordinator may prune a child swarm")
		}
		targetChildID := nonEmpty(strArg(args, "child_swarm_id"), swarmID)
		keepPartial := true
		if rawKP, hasKP := args["keep_partial"]; hasKP && rawKP != nil {
			keepPartial = boolArg(args, "keep_partial")
		}
		snap, err := e.Swarms.PruneChildSwarm(ctx, callerConvID, targetChildID, strArg(args, "reason"), keepPartial)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Pruned child swarm `%s` (status=%s, keep_partial=%t, reason=%q).",
			snap.SwarmID, snap.Status, keepPartial, snap.PruneReason)
		return snap, txt, nil

	case "merge_child":
		if strings.TrimSpace(callerConvID) == "" {
			return nil, "", errors.New("only @coordinator (or an ancestor @coordinator) may merge child worktrees")
		}
		allowDisjoint := true
		if rawADD, hasADD := args["allow_disjoint_dirty"]; hasADD && rawADD != nil {
			allowDisjoint = boolArg(args, "allow_disjoint_dirty")
		}
		wtInfo, err := e.Swarms.MergeChildWorktreeWithOptions(ctx, swarmID, callerConvID, strArg(args, "name"), strArg(args, "child_swarm_id"), worktree.MergeOptions{
			AllowDisjointDirty: allowDisjoint,
		})
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Merged child worktree `%s` (branch `%s`) into parent worktree.", wtInfo.Path, wtInfo.Branch)
		return wtInfo, txt, nil

	case "dismiss_attention":
		if strings.TrimSpace(callerConvID) == "" {
			return nil, "", errors.New("only @coordinator (or an ancestor @coordinator) may dismiss attention events")
		}
		ev, err := e.Swarms.DismissSwarmAttention(swarmID, callerConvID, strArg(args, "event_id"), strArg(args, "reason"))
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Dismissed attention event `%s` (%s): %s", ev.ID, ev.Kind, ev.Summary)
		return ev, txt, nil

	case "swap_stalled_witness":
		if strings.TrimSpace(callerConvID) == "" {
			return nil, "", errors.New("only healer or @coordinator may invoke swap_stalled_witness")
		}
		res, err := e.Swarms.SwapStalledWitness(ctx, swarm.SwapStalledWitnessRequest{
			SwarmID:            swarmID,
			CallerConvID:       callerConvID,
			TaskName:           strArg(args, "task_name"),
			StalledWitness:     strArg(args, "stalled_witness"),
			ReplacementWitness: strArg(args, "replacement_witness"),
			Reason:             strArg(args, "reason"),
		})
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Swapped stalled witness @%s (%ds > 90s) -> @%s on task %q (gen %d -> %d; receipt=%s).",
			res.StalledWitness, res.StalledSeconds, res.ReplacementWitness, res.Task.Name, res.PriorGeneration, res.NewGeneration, shortReceiptHash(res.Receipt.ReceiptHash))
		return res, txt, nil

	case "break_review_pin_livelock":
		if strings.TrimSpace(callerConvID) == "" {
			return nil, "", errors.New("only healer or @coordinator may invoke break_review_pin_livelock")
		}
		res, err := e.Swarms.BreakReviewPinLivelock(ctx, swarm.BreakReviewPinLivelockRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			TaskName:     strArg(args, "task_name"),
			Reason:       strArg(args, "reason"),
		})
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Dropped contested review_pin on task %q (paths=%s, unblocked=%s; receipt=%s).",
			res.Task.Name, strings.Join(res.DroppedPaths, ","), nonEmpty(strings.Join(res.UnblockedWriters, ","), "none"), shortReceiptHash(res.Receipt.ReceiptHash))
		return res, txt, nil

	default:
		return nil, "", fmt.Errorf("unknown nex_worker_manage action %q (want models, switch_model, kill, finish, prune, merge_child, dismiss_attention, swap_stalled_witness, or break_review_pin_livelock)", action)
	}
}

func (e *Executor) dispatchTaskClaim(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	if hasNonEmptySliceArg(args, "claims") {
		var wrap struct {
			Claims []swarm.ClaimTaskRequest `json:"claims"`
		}
		if err := remarshal(args, &wrap); err != nil {
			return nil, "", err
		}
		if len(wrap.Claims) > 0 {
			defAssignee := strArg(args, "assignee")
			defWitness := strArg(args, "witness")
			defWitnesses := strSliceArg(args, "witnesses")
			defStrategy := strArg(args, "witness_strategy")
			defCount := intArg(args, "witness_count")
			groups := make(map[string][]swarm.ClaimTaskRequest)
			var swarmOrder []string
			var preErrs []string
			var firstPreErr error
			for i := range wrap.Claims {
				if wrap.Claims[i].Assignee == "" && defAssignee != "" {
					wrap.Claims[i].Assignee = defAssignee
				}
				if wrap.Claims[i].Witness == "" && len(wrap.Claims[i].Witnesses) == 0 {
					wrap.Claims[i].Witness = defWitness
					wrap.Claims[i].Witnesses = defWitnesses
				}
				if wrap.Claims[i].WitnessStrategy == "" && defStrategy != "" {
					wrap.Claims[i].WitnessStrategy = defStrategy
				}
				if wrap.Claims[i].WitnessCount <= 0 && defCount > 0 {
					wrap.Claims[i].WitnessCount = defCount
				}
				itemExplicit := nonEmpty(strings.TrimSpace(wrap.Claims[i].SwarmID), swarmID)
				targetSID, rErr := e.Swarms.ResolveTargetSwarm(callerConvID, itemExplicit, "nex_task_claim", "", wrap.Claims[i].TaskName, "")
				if rErr != nil {
					if firstPreErr == nil {
						firstPreErr = rErr
					}
					preErrs = append(preErrs, fmt.Sprintf("%s: %v", nonEmpty(wrap.Claims[i].TaskName, "next_ready"), rErr))
					continue
				}
				if _, exists := groups[targetSID]; !exists {
					swarmOrder = append(swarmOrder, targetSID)
				}
				groups[targetSID] = append(groups[targetSID], wrap.Claims[i])
			}
			if len(swarmOrder) == 0 {
				return nil, "", firstPreErr
			}
			combined := &swarm.ClaimBatchResult{Errors: preErrs}
			for _, sid := range swarmOrder {
				res, err := e.Swarms.ClaimTasksBatch(sid, callerConvID, groups[sid])
				if err != nil {
					if len(swarmOrder) == 1 && len(preErrs) == 0 {
						return res, "", err
					}
					combined.Errors = append(combined.Errors, fmt.Sprintf("%s: %v", sid, err))
					if res != nil {
						combined.Claimed = append(combined.Claimed, res.Claimed...)
						combined.Errors = append(combined.Errors, res.Errors...)
					}
					continue
				}
				combined.Claimed = append(combined.Claimed, res.Claimed...)
				combined.Errors = append(combined.Errors, res.Errors...)
			}
			var parts []string
			for _, rec := range combined.Claimed {
				parts = append(parts, fmt.Sprintf("`%s`(gen=%d,@%s,witness=@%s)", rec.Name, rec.Generation, rec.Assignee, strings.Join(rec.RequiredWitnesses, ",@"))+rec.VerificationInstructions())
			}
			txt := fmt.Sprintf("Batch claimed **%d** task(s): %s", len(combined.Claimed), strings.Join(parts, ", "))
			if len(combined.Errors) > 0 {
				txt += fmt.Sprintf("\nErrors (%d): %s", len(combined.Errors), strings.Join(combined.Errors, "; "))
			}
			return combined, txt, nil
		}
	}

	var req swarm.ClaimTaskRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID

	if req.NextReady {
		res, err := e.Swarms.ClaimNextReady(req)
		if err != nil {
			return nil, "", err
		}
		if !res.Claimed || res.QueueEmpty || res.Task == nil {
			return res, "No ready unclaimed tasks available (queue_empty=true). Call `nex_wait` to park until new tasks unlock.", nil
		}
		rec := res.Task
		txt := fmt.Sprintf("Claimed next ready task `%s` (gen=%d, worker=@%s, witness=@%s, protocol=`%.12s`, remaining_ready=%d)\n- **Purpose:** %s",
			rec.Name, rec.Generation, rec.Assignee, strings.Join(rec.RequiredWitnesses, ",@"), rec.ProtocolID, res.RemainingReady, rec.Purpose)
		if strings.TrimSpace(rec.AcceptanceCriteria) != "" {
			txt += fmt.Sprintf("\n- **Acceptance Criteria:** %s", rec.AcceptanceCriteria)
		}
		return res, txt + rec.VerificationInstructions(), nil
	}

	rec, err := e.Swarms.ClaimTask(req)
	if err != nil {
		return nil, "", err
	}
	txt := fmt.Sprintf("Claimed Nexum TaskLease for `%s` (gen=%d, worker=@%s, witness=@%s, protocol=`%.12s`)",
		rec.Name, rec.Generation, rec.Assignee, strings.Join(rec.RequiredWitnesses, ",@"), rec.ProtocolID)
	return rec, txt + rec.VerificationInstructions(), nil
}

func (e *Executor) dispatchWorkReport(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	var req swarm.ReportWorkRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	if strings.TrimSpace(req.TaskName) == "" && swarmID != "" && callerConvID != "" {
		active := e.Swarms.ActiveTasksForMember(swarmID, callerConvID)
		if len(active) == 1 {
			req.TaskName = active[0]
		} else if len(active) > 1 {
			return nil, "", fmt.Errorf("task_name is required (you hold %d active leases: %s)", len(active), strings.Join(active, ", "))
		}
	}
	rec, err := e.Swarms.ReportWork(req)
	if err != nil {
		return nil, "", err
	}

	dig, _, ok := e.Swarms.TaskArtifactDigest(swarmID, rec.Name, req.Slot)
	if !ok {
		for _, ref := range rec.Artifacts {
			dig = ref.Digest
			break
		}
	}
	txt := fmt.Sprintf("Committed WorkReport on `%s` (outcome=%s, digest=`%.16s`, head=`%.12s`). Witnesses (@%s) woken for independent review.",
		rec.Name, rec.ReportOutcome, dig, rec.ProtocolHead, strings.Join(rec.RequiredWitnesses, ",@"))
	if rec.StreamingRootDigest != "" {
		txt += fmt.Sprintf(" [streaming chunks=%d root=`%.12s`]", rec.StreamingChunks, rec.StreamingRootDigest)
	}
	if rec.ProtocolVersion >= swarm.ProtocolVersionV3 {
		txt += fmt.Sprintf(" [protocol=v%d stage=`%s`]", rec.ProtocolVersion, rec.CausalStageID)
	}

	out := map[string]any{
		"task": rec,
	}

	claimNext := boolArg(args, "claim_next_ready")
	park := boolArg(args, "park")
	claimedNextTask := false

	if claimNext {
		claimRes, cErr := e.Swarms.ClaimNextReady(swarm.ClaimTaskRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			TaskPrefix:   strArg(args, "task_prefix"),
		})
		if cErr != nil {
			out["next_claim_error"] = cErr.Error()
			txt += fmt.Sprintf("\nCompound claim_next_ready error: %v", cErr)
		} else {
			out["next_claim"] = claimRes
			if claimRes.Claimed && claimRes.Task != nil {
				claimedNextTask = true
				nt := claimRes.Task
				txt += fmt.Sprintf("\nClaimed next ready task `%s` (gen=%d, witness=@%s, remaining_ready=%d): %s",
					nt.Name, nt.Generation, strings.Join(nt.RequiredWitnesses, ",@"), claimRes.RemainingReady, nt.Purpose) + nt.VerificationInstructions()
			} else {
				txt += "\nCompound claim_next_ready: queue_empty=true (no unclaimed ready tasks)."
			}
		}
	}

	ready, _ := e.Swarms.ReadyTasks(swarmID)
	out["ready_tasks"] = ready
	if len(ready) > 0 {
		shown := ready
		suffix := ""
		if len(shown) > 8 {
			shown = shown[:8]
			suffix = fmt.Sprintf(" (+%d more)", len(ready)-8)
		}
		txt += fmt.Sprintf("\nRemaining ready_tasks (%d): %s%s", len(ready), strings.Join(shown, ", "), suffix)
	}

	if park && !claimedNextTask {
		waitRes, wErr := e.Swarms.MarkWaitMulti(callerConvID, strArg(args, "swarm_id"), strArg(args, "wake_mode"))
		if wErr != nil {
			out["wait_error"] = wErr.Error()
			txt += fmt.Sprintf("\nCompound park error: %v", wErr)
		} else {
			out["wait"] = formatWaitStructured(waitRes)
			out["parked"] = waitRes.Parked
			out["has_blocking"] = waitRes.PendingWork.HasBlocking()
			txt += "\n" + formatWaitText(waitRes)
		}
	}

	return out, txt, nil
}

func (e *Executor) dispatchWitnessReview(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	park := boolArg(args, "park")
	wakeMode := strArg(args, "wake_mode")
	explicitSwarmID := strArg(args, "swarm_id")

	if hasNonEmptySliceArg(args, "reviews") {
		var batchReq swarm.WitnessReviewBatchRequest
		if err := remarshal(args, &batchReq); err != nil {
			return nil, "", err
		}
		if len(batchReq.Reviews) > 0 {
			groups := make(map[string][]swarm.WitnessReviewRequest)
			var swarmOrder []string
			var preErrs []string
			var firstPreErr error
			for _, r := range batchReq.Reviews {
				itemExplicit := nonEmpty(strings.TrimSpace(r.SwarmID), explicitSwarmID)
				targetSID, rErr := e.Swarms.ResolveTargetSwarm(callerConvID, itemExplicit, "nex_witness_review", "", r.TaskName, "")
				if rErr != nil {
					if firstPreErr == nil {
						firstPreErr = rErr
					}
					preErrs = append(preErrs, fmt.Sprintf("%s: %v", r.TaskName, rErr))
					continue
				}
				if _, exists := groups[targetSID]; !exists {
					swarmOrder = append(swarmOrder, targetSID)
				}
				groups[targetSID] = append(groups[targetSID], r)
			}
			if len(swarmOrder) == 0 {
				return nil, "", firstPreErr
			}
			combined := &swarm.WitnessReviewBatchResult{Errors: preErrs}
			for _, sid := range swarmOrder {
				res, err := e.Swarms.WitnessReviewBatch(swarm.WitnessReviewBatchRequest{
					SwarmID:      sid,
					CallerConvID: callerConvID,
					Reviews:      groups[sid],
				})
				if err != nil {
					if len(swarmOrder) == 1 && len(preErrs) == 0 {
						return res, "", err
					}
					combined.Errors = append(combined.Errors, fmt.Sprintf("%s: %v", sid, err))
					if res != nil {
						combined.Reviewed = append(combined.Reviewed, res.Reviewed...)
						combined.Errors = append(combined.Errors, res.Errors...)
					}
					continue
				}
				combined.Reviewed = append(combined.Reviewed, res.Reviewed...)
				combined.Errors = append(combined.Errors, res.Errors...)
			}
			var parts []string
			for _, rec := range combined.Reviewed {
				verdict := "APPROVED"
				if rec.Status == swarm.TaskStatusAccepted {
					verdict = "APPROVED->auto_accepted"
				} else if rec.Status == swarm.TaskStatusActive && rec.Generation > 1 {
					verdict = fmt.Sprintf("DISSENTED->auto_reclaimed(gen=%d)", rec.Generation)
				} else if len(rec.Reviews) > 0 && rec.Reviews[len(rec.Reviews)-1].Dissent {
					verdict = "DISSENTED"
				}
				parts = append(parts, fmt.Sprintf("`%s`=%s", rec.Name, verdict))
			}
			txt := fmt.Sprintf("Batch recorded **%d** signed WitnessReview(s): %s.", len(combined.Reviewed), strings.Join(parts, ", "))
			if len(combined.Errors) > 0 {
				txt += fmt.Sprintf("\nErrors (%d): %s", len(combined.Errors), strings.Join(combined.Errors, "; "))
			}
			remPending := e.pendingReviewsAcrossScope(explicitSwarmID, callerConvID, swarmOrder)
			if len(remPending) > 0 {
				txt += fmt.Sprintf("\nRemaining pending reviews assigned to you (%d): %s -> audit & batch-review immediately before parking.", len(remPending), strings.Join(remPending, ", "))
			}
			if !park {
				if len(remPending) > 0 {
					return map[string]any{"reviewed": combined.Reviewed, "errors": combined.Errors, "remaining_pending_reviews": remPending}, txt, nil
				}
				return combined, txt, nil
			}
			out := map[string]any{
				"reviewed":                  combined.Reviewed,
				"errors":                    combined.Errors,
				"remaining_pending_reviews": remPending,
			}
			waitRes, wErr := e.Swarms.MarkWaitMulti(callerConvID, explicitSwarmID, wakeMode)
			if wErr != nil {
				out["wait_error"] = wErr.Error()
				txt += fmt.Sprintf("\nCompound park error: %v", wErr)
			} else {
				out["wait"] = formatWaitStructured(waitRes)
				out["parked"] = waitRes.Parked
				out["has_blocking"] = waitRes.PendingWork.HasBlocking()
				txt += "\n" + formatWaitText(waitRes)
			}
			return out, txt, nil
		}
	}

	var req swarm.WitnessReviewRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	rec, err := e.Swarms.WitnessReview(req)
	if err != nil {
		return nil, "", err
	}
	verdict := "APPROVED"
	if req.Dissent {
		policy := strings.TrimSpace(rec.DissentPolicy)
		if isBlockingDissentPolicy(policy) {
			verdict = "DISSENTED (blocking)"
		} else {
			verdict = fmt.Sprintf("DISSENTED (%s)", policy)
		}
	}
	txt := fmt.Sprintf("Recorded signed WitnessReview (%s) on `%s` (head=`%.12s`).", verdict, rec.Name, rec.ProtocolHead)
	if len(rec.Reviews) > 0 {
		lastRev := rec.Reviews[len(rec.Reviews)-1]
		if lastRev.ReviewSeverity != "" {
			txt += fmt.Sprintf(" [severity=%s score=%.2f]", lastRev.ReviewSeverity, lastRev.ReviewScore)
		}
	}
	if rec.Status == swarm.TaskStatusAccepted {
		txt += " Auto-settled -> **accepted** (handoff verified offline)."
	} else if rec.Status == swarm.TaskStatusActive && rec.Generation > 1 {
		txt += fmt.Sprintf(" Auto-reclaimed -> **gen=%d** for `@%s`.", rec.Generation, rec.Assignee)
	}
	remPending := e.pendingReviewsAcrossScope(explicitSwarmID, callerConvID, []string{swarmID})
	if len(remPending) > 0 {
		txt += fmt.Sprintf("\nRemaining pending reviews assigned to you (%d): %s -> audit & batch-review immediately before parking.", len(remPending), strings.Join(remPending, ", "))
	}
	if !park {
		return rec, txt, nil
	}
	out := map[string]any{"task": rec, "remaining_pending_reviews": remPending}
	waitRes, wErr := e.Swarms.MarkWaitMulti(callerConvID, explicitSwarmID, wakeMode)
	if wErr != nil {
		out["wait_error"] = wErr.Error()
		txt += fmt.Sprintf("\nCompound park error: %v", wErr)
	} else {
		out["wait"] = formatWaitStructured(waitRes)
		out["parked"] = waitRes.Parked
		out["has_blocking"] = waitRes.PendingWork.HasBlocking()
		txt += "\n" + formatWaitText(waitRes)
	}
	return out, txt, nil
}

func formatDagSurgeryPreviewText(prev *swarm.DagSurgeryPreview) string {
	if prev == nil {
		return "[DRY RUN] no changes"
	}
	target := nonEmpty(prev.TaskName, "swarm")
	txt := fmt.Sprintf("[DRY RUN] %s `%s`: effective_total %d->%d (pending=%d->%d, blocked=%d->%d, held=%d->%d, skipped=%d->%d)",
		prev.Action, target,
		prev.EffectiveStatsBefore.EffectiveTotal, prev.EffectiveStatsAfter.EffectiveTotal,
		prev.EffectiveStatsBefore.Pending, prev.EffectiveStatsAfter.Pending,
		prev.EffectiveStatsBefore.Blocked, prev.EffectiveStatsAfter.Blocked,
		prev.EffectiveStatsBefore.Held, prev.EffectiveStatsAfter.Held,
		prev.EffectiveStatsBefore.Skipped, prev.EffectiveStatsAfter.Skipped,
	)
	if len(prev.WouldAffect) > 0 {
		txt += fmt.Sprintf("; would_affect=[%s]", strings.Join(prev.WouldAffect, ", "))
	}
	if len(prev.WouldBypass) > 0 {
		txt += fmt.Sprintf("; would_bypass=[%s]", strings.Join(prev.WouldBypass, ", "))
	}
	if len(prev.WouldUnlock) > 0 {
		txt += fmt.Sprintf("; would_unlock=[%s]", strings.Join(prev.WouldUnlock, ", "))
	}
	if prev.SwarmPausedAfter != nil {
		txt += fmt.Sprintf("; paused=%t", *prev.SwarmPausedAfter)
	}
	return txt + "."
}

func (e *Executor) dispatchTaskResolve(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	acceptAll := boolArg(args, "accept_all_reviewed")
	rawTasks, hasTasks := args["tasks"]
	dryRun := boolArg(args, "dry_run")
	if dryRun {
		if acceptAll || (hasTasks && rawTasks != nil) {
			return nil, "", errors.New("dry_run=true on nex_task_resolve supports single-task DAG surgery outcomes skip | supersede | cancel")
		}
		var req swarm.ResolveTaskRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		var (
			prev *swarm.DagSurgeryPreview
			err  error
		)
		switch strings.ToLower(strings.TrimSpace(req.Outcome)) {
		case "skip":
			prev, err = e.Swarms.PreviewSkipTask(swarm.SkipTaskRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				TaskName:     req.TaskName,
				Reason:       req.Reason,
				SupersededBy: req.SupersededBy,
				Cascade:      req.Cascade,
				DryRun:       true,
			})
		case "supersede":
			prev, err = e.Swarms.PreviewSupersedeTask(swarm.SkipTaskRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				TaskName:     req.TaskName,
				Reason:       req.Reason,
				SupersededBy: req.SupersededBy,
				Cascade:      req.Cascade,
				DryRun:       true,
			})
		case "cancel":
			prev, err = e.Swarms.PreviewCancelTask(swarm.CancelTaskRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				TaskName:     req.TaskName,
				Reason:       req.Reason,
				Cascade:      req.Cascade,
				DryRun:       true,
			})
		default:
			return nil, "", fmt.Errorf("dry_run=true on nex_task_resolve supports outcomes skip | supersede | cancel (got %q)", req.Outcome)
		}
		if err != nil {
			return nil, "", err
		}
		return prev, formatDagSurgeryPreviewText(prev), nil
	}
	if acceptAll || (hasTasks && rawTasks != nil) {
		var batchReq swarm.ResolveTasksBatchRequest
		if err := remarshal(args, &batchReq); err != nil {
			return nil, "", err
		}
		if batchReq.AcceptAllReviewed || len(batchReq.Tasks) > 0 {
			batchReq.SwarmID = swarmID
			batchReq.CallerConvID = callerConvID
			if boolArg(args, "cascade") {
				for i := range batchReq.Tasks {
					batchReq.Tasks[i].Cascade = true
				}
			}
			res, err := e.Swarms.ResolveTasksBatch(batchReq)
			if err != nil {
				return res, "", err
			}
			var parts []string
			for _, r := range res.Resolved {
				lbl := string(r.Outcome)
				if lbl == "" {
					lbl = r.Status
				}
				if r.Status == swarm.TaskStatusActive && r.Generation > 1 {
					lbl = fmt.Sprintf("rejected->reclaimed(gen=%d,@%s)", r.Generation, r.Assignee)
				} else if r.Status == swarm.TaskStatusSuperseded && len(r.SupersededBy) > 0 {
					lbl = fmt.Sprintf("superseded->[%s]", strings.Join(r.SupersededBy, ","))
				}
				parts = append(parts, fmt.Sprintf("`%s`=%s", r.Name, lbl))
			}
			txt := fmt.Sprintf("Batch resolved **%d** task(s)", len(res.Resolved))
			if len(parts) > 0 {
				txt += ": " + strings.Join(parts, ", ")
			}
			txt += "."
			if len(res.UnlockedTasks) > 0 {
				txt += fmt.Sprintf("\nUnlocked downstream tasks: %s", strings.Join(res.UnlockedTasks, ", "))
			}
			if len(res.Errors) > 0 {
				txt += fmt.Sprintf("\nErrors (%d): %s", len(res.Errors), strings.Join(res.Errors, "; "))
			}
			return res, txt, nil
		}
	}

	var req swarm.ResolveTaskRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	rec, err := e.Swarms.ResolveTask(req)
	if err != nil {
		return nil, "", err
	}
	if req.AutoReclaim && rec.Status == swarm.TaskStatusActive && rec.Generation > 1 {
		txt := fmt.Sprintf("Rejected task `%s` and auto-reclaimed **gen=%d** for **@%s** (protocol=`%.12s`, witness=@%s).",
			rec.Name, rec.Generation, rec.Assignee, rec.ProtocolID, strings.Join(rec.RequiredWitnesses, ",@"))
		return rec, txt, nil
	}
	switch rec.Status {
	case swarm.TaskStatusSkipped, swarm.TaskStatusCancelled, swarm.TaskStatusSuperseded:
		txt := fmt.Sprintf("Resolved task `%s` -> **%s**", rec.Name, rec.Status)
		if len(rec.SupersededBy) > 0 {
			txt += fmt.Sprintf(" (superseded_by=[%s])", strings.Join(rec.SupersededBy, ", "))
		}
		if rec.LifecycleReceipt != nil && rec.LifecycleReceipt.Signature != "" {
			txt += fmt.Sprintf(" [signed lifecycle receipt sig=`%.12s`]", rec.LifecycleReceipt.Signature)
		}
		txt += "."
		return rec, txt, nil
	}
	txt := fmt.Sprintf("Finalized task `%s` -> **%s** (result_hash=`%.16s`, verified offline).", rec.Name, rec.Outcome, rec.ResultHash)
	if rec.ResolutionDisposition != "" && rec.ResolutionDisposition != "continue" && rec.ResolutionDisposition != "retry" {
		txt += fmt.Sprintf(" [disposition=%s]", rec.ResolutionDisposition)
	}
	if len(rec.SuccessorSpecs) > 0 {
		txt += fmt.Sprintf(" [successor_specs=%d]", len(rec.SuccessorSpecs))
	}
	return rec, txt, nil
}

func (e *Executor) dispatchTaskMutate(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	action := strings.ToLower(strings.TrimSpace(strArg(args, "action")))
	dryRun := boolArg(args, "dry_run")
	switch action {
	case "split":
		explicitHeavyPtrs := extractHeavyComputeItemPtrs(args["subtasks"])
		rewireDownstreamPtr := boolPtrArg(args, "rewire_downstream")
		var req swarm.SplitTaskRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		req.SwarmID = swarmID
		req.CallerConvID = callerConvID
		req.DryRun = dryRun
		if rewireDownstreamPtr != nil {
			req.RewireDownstream = rewireDownstreamPtr
		}
		for i := range req.Subtasks {
			if i < len(explicitHeavyPtrs) && explicitHeavyPtrs[i] != nil {
				req.Subtasks[i].HeavyCompute = explicitHeavyPtrs[i]
			}
			_ = autoAssignTaskCostTier(&req.Subtasks[i])
		}
		if dryRun {
			prev, err := e.Swarms.PreviewSplitTask(req)
			if err != nil {
				return nil, "", err
			}
			return prev, formatDagSurgeryPreviewText(prev), nil
		}
		res, err := e.Swarms.SplitTask(req)
		if err != nil {
			return nil, "", err
		}
		subNames := make([]string, 0, len(res.Subtasks))
		for _, sub := range res.Subtasks {
			if sub != nil {
				subNames = append(subNames, sub.Name)
			}
		}
		txt := fmt.Sprintf("Split task `%s` -> superseded by **%d** subtask(s): %s", req.TaskName, len(subNames), strings.Join(subNames, ", "))
		if len(res.RewiredDownstream) > 0 {
			txt += fmt.Sprintf(" (rewired downstream: %s)", strings.Join(res.RewiredDownstream, ", "))
		}
		txt += "."
		return res, txt, nil

	case "rewire":
		var req swarm.RewireTaskRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		req.SwarmID = swarmID
		req.CallerConvID = callerConvID
		req.DryRun = dryRun
		if _, hasDeps := args["depends_on"]; hasDeps {
			req.ReplaceDependsOn = true
		}
		if _, hasGates := args["gate_dependencies"]; hasGates {
			req.ReplaceGateDeps = true
		}
		if dryRun {
			prev, err := e.Swarms.PreviewRewireTask(req)
			if err != nil {
				return nil, "", err
			}
			return prev, formatDagSurgeryPreviewText(prev), nil
		}
		rec, err := e.Swarms.RewireTask(req)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Rewired task `%s` (status=%s, spec_rev=%d, deps=%d, gates=%d).",
			rec.Name, rec.Status, rec.SpecRevision, len(rec.PendingDeps), len(rec.GateDeps))
		return rec, txt, nil

	case "update":
		var req swarm.UpdateTaskRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		req.SwarmID = swarmID
		req.CallerConvID = callerConvID
		req.DryRun = dryRun
		if _, hasOwned := args["owned_paths"]; hasOwned && req.OwnedPaths == nil {
			req.OwnedPaths = []string{}
		}
		if _, hasRead := args["read_paths"]; hasRead && req.ReadPaths == nil {
			req.ReadPaths = []string{}
		}
		if _, hasWit := args["required_witnesses"]; hasWit && req.Witnesses == nil {
			req.Witnesses = []string{}
		}
		if dryRun {
			prev, err := e.Swarms.PreviewUpdateTask(req)
			if err != nil {
				return nil, "", err
			}
			return prev, formatDagSurgeryPreviewText(prev), nil
		}
		rec, err := e.Swarms.UpdateTask(req)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Updated task `%s` (status=%s, spec_rev=%d, owned_paths=%d, read_paths=%d).",
			rec.Name, rec.Status, rec.SpecRevision, len(rec.OwnedPaths), len(rec.ReadPaths))
		return rec, txt, nil

	case "hold":
		if boolArg(args, "swarm_wide") {
			if dryRun {
				prev, err := e.Swarms.PreviewSetSwarmPaused(swarmID, callerConvID, true, strArg(args, "reason"))
				if err != nil {
					return nil, "", err
				}
				return prev, formatDagSurgeryPreviewText(prev), nil
			}
			sum, err := e.Swarms.SetSwarmPaused(swarmID, callerConvID, true, strArg(args, "reason"))
			if err != nil {
				return nil, "", err
			}
			return sum, fmt.Sprintf("Paused swarm `%s` (paused=%t): auto-claiming and auto-dispatch suspended.", sum.SwarmID, sum.Paused), nil
		}
		taskName := strArg(args, "task_name")
		if taskName == "" {
			return nil, "", errors.New("task_name is required for nex_task_mutate(action=\"hold\") unless swarm_wide=true")
		}
		holdReq := swarm.HoldTaskRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			TaskName:     taskName,
			Reason:       strArg(args, "reason"),
			DryRun:       dryRun,
		}
		if dryRun {
			prev, err := e.Swarms.PreviewHoldTask(holdReq)
			if err != nil {
				return nil, "", err
			}
			return prev, formatDagSurgeryPreviewText(prev), nil
		}
		rec, err := e.Swarms.HoldTask(holdReq)
		if err != nil {
			return nil, "", err
		}
		return rec, fmt.Sprintf("Placed task `%s` on hold (status=%s, was=%s).", rec.Name, rec.Status, nonEmpty(rec.PreHoldStatus, "-")), nil

	case "resume":
		if boolArg(args, "swarm_wide") {
			if dryRun {
				prev, err := e.Swarms.PreviewSetSwarmPaused(swarmID, callerConvID, false, strArg(args, "reason"))
				if err != nil {
					return nil, "", err
				}
				return prev, formatDagSurgeryPreviewText(prev), nil
			}
			sum, err := e.Swarms.SetSwarmPaused(swarmID, callerConvID, false, strArg(args, "reason"))
			if err != nil {
				return nil, "", err
			}
			return sum, fmt.Sprintf("Resumed swarm `%s` (paused=%t): auto-claiming and auto-dispatch active.", sum.SwarmID, sum.Paused), nil
		}
		taskName := strArg(args, "task_name")
		if taskName == "" {
			return nil, "", errors.New("task_name is required for nex_task_mutate(action=\"resume\") unless swarm_wide=true")
		}
		resReq := swarm.HoldTaskRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			TaskName:     taskName,
			Reason:       strArg(args, "reason"),
			DryRun:       dryRun,
		}
		if dryRun {
			prev, err := e.Swarms.PreviewResumeTask(resReq)
			if err != nil {
				return nil, "", err
			}
			return prev, formatDagSurgeryPreviewText(prev), nil
		}
		rec, err := e.Swarms.ResumeTask(resReq)
		if err != nil {
			return nil, "", err
		}
		return rec, fmt.Sprintf("Resumed task `%s` -> status=%s.", rec.Name, rec.Status), nil

	default:
		return nil, "", fmt.Errorf("unsupported nex_task_mutate action %q (want split | rewire | update | hold | resume)", action)
	}
}

func (e *Executor) dispatchVerifyRun(ctx context.Context, explicitSwarmID, callerConvID string, args map[string]any) (any, string, error) {
	if e.BuildBroker == nil {
		return nil, "", errors.New("build broker unavailable on this daemon")
	}
	if e.Swarms != nil && strings.TrimSpace(callerConvID) != "" {
		e.Swarms.RecordMCPActivity(callerConvID)
	}

	argv := strSliceArg(args, "argv")
	if len(argv) == 0 {
		return nil, "", errors.New("argv is required (non-empty array of command tokens)")
	}

	wsDir := normalizeVerifyWorkspaceDir(strArg(args, "workspace_dir"))
	if wsDir == "" && e.Swarms != nil {
		wsDir = e.inferVerifyWorkspaceDir(explicitSwarmID, callerConvID)
	}
	if wsDir == "" {
		return nil, "", errors.New("workspace_dir is required (or pass swarm_id with an active workspace)")
	}

	var envMap map[string]string
	if rawEnv, ok := args["env"].(map[string]any); ok && len(rawEnv) > 0 {
		envMap = make(map[string]string, len(rawEnv))
		for k, v := range rawEnv {
			if s, ok := v.(string); ok {
				envMap[k] = s
			} else if v != nil {
				envMap[k] = fmt.Sprint(v)
			}
		}
	} else if rawEnvStr, ok := args["env"].(map[string]string); ok && len(rawEnvStr) > 0 {
		envMap = make(map[string]string, len(rawEnvStr))
		for k, v := range rawEnvStr {
			envMap[k] = v
		}
	}

	var timeout time.Duration
	if sec := intArg(args, "timeout_seconds"); sec > 0 {
		timeout = time.Duration(sec) * time.Second
	}

	req := buildbroker.RunRequest{
		WorkspaceDir:   wsDir,
		WorkspaceKey:   strArg(args, "workspace_key"),
		BaseCommitSHA:  strArg(args, "base_commit_sha"),
		TreeSHA256:     strArg(args, "tree_sha256"),
		PkgClosureHash: strArg(args, "pkg_closure_hash"),
		Argv:           argv,
		Env:            envMap,
		Timeout:        timeout,
		BypassCache:    boolArg(args, "bypass_cache"),
	}
	res, err := e.BuildBroker.Run(ctx, req)
	if err != nil {
		return nil, "", err
	}

	pubHex := hex.EncodeToString(e.BuildBroker.PublicKey())
	out := map[string]any{
		"receipt":           res.Receipt,
		"cache_key":         res.CacheKey,
		"cache_hit":         res.CacheHit,
		"coalesced":         res.Coalesced,
		"shared":            res.Shared,
		"shared_count":      res.SharedCount,
		"capacity":          res.Capacity,
		"effective_cap":     res.EffectiveCap,
		"broker_public_key": pubHex,
	}
	sigHex := hex.EncodeToString(res.Receipt.Signature)
	statusTag := "PASS"
	if res.Receipt.ExitCode != 0 {
		statusTag = fmt.Sprintf("EXIT_%d", res.Receipt.ExitCode)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "BuildBroker [%s]: `%s` (exit=%d, duration=%dms, cache_hit=%t, coalesced=%t, cap=%d)\n",
		statusTag, strings.Join(res.Receipt.CommandArgv, " "), res.Receipt.ExitCode, res.Receipt.DurationMs,
		res.CacheHit, res.Coalesced, res.EffectiveCap)
	fmt.Fprintf(&b, "- **Receipt:** runner=`%s` tree=`%.12s` stdout=`%.12s` sig=`%.16s` pub=`%.16s`",
		res.Receipt.RunnerID, res.Receipt.TreeSHA256, res.Receipt.StdoutSHA256, sigHex, pubHex)
	if tail := strings.TrimSpace(res.Receipt.StdoutTail); tail != "" {
		b.WriteString("\n\n```\n")
		b.WriteString(tail)
		b.WriteString("\n```")
	}
	return out, b.String(), nil
}

func normalizeVerifyWorkspaceDir(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(s, "file://") {
		if u, err := url.Parse(s); err == nil && u.Path != "" {
			return u.Path
		}
		return strings.TrimPrefix(s, "file://")
	}
	return s
}

func (e *Executor) inferVerifyWorkspaceDir(explicitSwarmID, callerConvID string) string {
	inspectSwarm := func(sid string) string {
		snap, ok := e.Swarms.GetSwarm(sid)
		if !ok || snap == nil {
			return ""
		}
		if callerConvID != "" {
			for _, mem := range snap.Members {
				if mem != nil && mem.ConversationID == callerConvID && mem.Worktree != nil && strings.TrimSpace(mem.Worktree.Path) != "" {
					return normalizeVerifyWorkspaceDir(mem.Worktree.Path)
				}
			}
		}
		for _, uri := range snap.WorkspaceURIs {
			if p := normalizeVerifyWorkspaceDir(uri); p != "" {
				return p
			}
		}
		return ""
	}
	if explicitSwarmID != "" {
		return inspectSwarm(explicitSwarmID)
	}
	if callerConvID != "" {
		mems := e.Swarms.MembershipsForConversation(callerConvID)
		for _, cm := range mems {
			if p := inspectSwarm(cm.SwarmID); p != "" {
				return p
			}
		}
	}
	return ""
}

func (e *Executor) dispatchProofExport(swarmID string, args map[string]any) (any, string, error) {
	var req swarm.V3ExportProofsRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	wantV3 := req.IncludeV3Proofs || req.VerifyCausalSoD || req.VerifyEpochChain ||
		req.IncludeStreamingReports || req.IncludeProtocolV3 || req.IncludeThresholdAccords ||
		e.Swarms.HasV3Artifacts(swarmID)
	if !wantV3 {
		bundle, err := e.Swarms.ExportSwarmProofs(req.ExportProofsRequest)
		if err != nil {
			return nil, "", err
		}
		if _, prefsErr := e.applyInlineUIPrefsPatch(args); prefsErr != nil {
			return nil, "", prefsErr
		}
		txt := fmt.Sprintf("Exported offline-verifiable proofs for `%s` (all_verified=%t, task_handoffs=%d, accord_bundles=%d, evidence_protocol_bundles=%d, child_rollups=%d).",
			bundle.SwarmID, bundle.AllVerified, len(bundle.TaskHandoffs), len(bundle.AccordBundles), len(bundle.EvidenceProtocolBundles), len(bundle.ChildRollups))
		return bundle, txt, nil
	}
	v3Bundle, err := e.Swarms.ExportSwarmProofsWithV3(req)
	if err != nil {
		return nil, "", err
	}
	if _, prefsErr := e.applyInlineUIPrefsPatch(args); prefsErr != nil {
		return nil, "", prefsErr
	}
	txt := fmt.Sprintf("Exported Nexum v3.1.0 offline-verifiable proofs for `%s` (all_verified=%t, task_handoffs=%d, accord_bundles=%d, streaming=%d, causal_sod_verified=%t, epoch_chain_verified=%t, epoch_height=%d).",
		v3Bundle.SwarmID, v3Bundle.AllVerified, len(v3Bundle.TaskHandoffs), len(v3Bundle.AccordBundles),
		len(v3Bundle.StreamingWorkReports), v3Bundle.CausalSoDVerified, v3Bundle.EpochChainVerified, v3Bundle.EpochHeight)
	return v3Bundle, txt, nil
}

var inlineUIPrefsMu sync.Mutex

func (e *Executor) applyInlineUIPrefsPatch(args map[string]any) (UIPrefs, error) {
	if e == nil {
		return DefaultUIPrefs(), nil
	}
	raw, hasPatch := args["set_ui_prefs"]
	if !hasPatch || raw == nil {
		return LoadUIPrefs(e.DataDir), nil
	}
	var patch map[string]any
	switch v := raw.(type) {
	case map[string]any:
		patch = v
	case map[string]string:
		patch = make(map[string]any, len(v))
		for k, s := range v {
			patch[k] = s
		}
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return LoadUIPrefs(e.DataDir), nil
		}
		if err := json.Unmarshal([]byte(trimmed), &patch); err != nil || patch == nil {
			return UIPrefs{}, errors.New("invalid set_ui_prefs: expected JSON object")
		}
	default:
		return UIPrefs{}, fmt.Errorf("invalid set_ui_prefs: expected object, got %T", raw)
	}

	inlineUIPrefsMu.Lock()
	defer inlineUIPrefsMu.Unlock()

	merged := LoadUIPrefs(e.DataDir)
	applied := false
	specs := []struct {
		key, errHint string
		allowEmpty   bool
		valid        func(string) bool
		norm         func(string) string
		dst          *string
	}{
		{"model_icon_pack", "must be elements, physics, or text", false, IsValidModelIconPack, NormalizeModelIconPack, &merged.ModelIconPack},
		{"graph_orientation", "must be TD or LR", false, IsValidGraphOrientation, NormalizeGraphOrientation, &merged.GraphOrientation},
		{"progress_style", "must be studio, breakout, pulse, equalizer, hatch, or charge", false, IsValidProgressStyle, NormalizeProgressStyle, &merged.ProgressStyle},
		{"graph_bg_theme", "must be krypton, hydrogen, helium, neon, titanium, argon, or off", false, IsValidGraphBgTheme, NormalizeGraphBgTheme, &merged.GraphBgTheme},
		{"graph_bg_texture", "must be strokes, ascii, braille, hex, katakana, circuit, halftone, blocks, runes, or topo", false, IsValidGraphBgTexture, NormalizeGraphBgTexture, &merged.GraphBgTexture},
		{"mesh_placement_policy", "must be auto_resource, prefer_mesh, local_only, mesh_only, or empty", true, IsValidMeshPlacementPolicy, NormalizeMeshPlacementPolicy, &merged.MeshPlacementPolicy},
		{"ui_scale", "must be auto, 100, 125, or 150", false, IsValidUIScale, NormalizeUIScale, &merged.UIScale},
	}
	for _, sp := range specs {
		rawVal, exists := patch[sp.key]
		if !exists || rawVal == nil {
			continue
		}
		s, ok := rawVal.(string)
		if !ok {
			return UIPrefs{}, fmt.Errorf("invalid set_ui_prefs.%s: expected string, got %T", sp.key, rawVal)
		}
		trimmed := strings.TrimSpace(s)
		if trimmed == "" && !sp.allowEmpty {
			continue
		}
		if !sp.valid(trimmed) {
			return UIPrefs{}, fmt.Errorf("invalid set_ui_prefs.%s %q: %s", sp.key, trimmed, sp.errHint)
		}
		*sp.dst = sp.norm(trimmed)
		applied = true
	}
	if rawBr, exists := patch["plasma_brightness"]; exists && rawBr != nil {
		brVal, ok := parseInlineBrightness(rawBr)
		if !ok || !IsValidPlasmaBrightness(brVal) {
			return UIPrefs{}, fmt.Errorf("invalid set_ui_prefs.plasma_brightness %v: must be integer between %d and %d", rawBr, MinPlasmaBrightness, MaxPlasmaBrightness)
		}
		merged.PlasmaBrightness = NormalizePlasmaBrightness(brVal)
		applied = true
	}

	if !applied {
		return merged, nil
	}
	if err := SaveUIPrefs(e.DataDir, merged); err != nil {
		return UIPrefs{}, err
	}
	return LoadUIPrefs(e.DataDir), nil
}

func parseInlineBrightness(raw any) (int, bool) {
	switch v := raw.(type) {
	case int:
		return v, true
	case int64:
		return int(v), true
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v {
			return 0, false
		}
		return int(v), true
	case json.Number:
		n, err := v.Int64()
		if err != nil {
			return 0, false
		}
		return int(n), true
	case string:
		s := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(v), "%"))
		if s == "" {
			return 0, false
		}
		n, err := strconv.Atoi(s)
		if err != nil {
			return 0, false
		}
		return n, true
	default:
		return 0, false
	}
}

func formatGuardStatusesBrief(guards []nex.OptionGuardStatus) string {
	if len(guards) == 0 {
		return ""
	}
	passed := 0
	for _, g := range guards {
		if g.Passed {
			passed++
		}
	}
	return fmt.Sprintf("[guards=%d/%d passed]", passed, len(guards))
}

func (e *Executor) dispatchAccordPropose(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	gateID := strArg(args, "gate_id")
	if boolArg(args, "close_proposals") || boolArg(args, "freeze_proposals") {
		rec, err := e.Swarms.FreezeSwarmAccordProposals(swarm.CloseProposalsRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			GateID:       gateID,
			Reason:       strArg(args, "reason"),
		})
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Closed/frozen proposal window on Accord `%s` (%d candidate options now open for voting).", rec.GateID, len(rec.Options))
		if rec.FreezeCommitmentDigest != "" {
			txt += fmt.Sprintf(" [freeze_commitment=`%.12s`]", rec.FreezeCommitmentDigest)
		}
		return rec, txt, nil
	}

	normalizeRoleReqField(args, "extra_mandatory_roles")
	var wrap struct {
		Guard               *nex.OptionGuard      `json:"guard,omitempty"`
		Binding             *nex.OptionBinding    `json:"binding,omitempty"`
		ExtraMandatoryRoles []nex.RoleRequirement `json:"extra_mandatory_roles,omitempty"`
	}
	if err := remarshal(args, &wrap); err != nil {
		return nil, "", err
	}
	opt := swarm.AccordOptionSpec{
		ID:                      strArg(args, "id"),
		Title:                   strArg(args, "title"),
		Disposition:             strArg(args, "disposition"),
		RequireEvidenceTasks:    strSliceArg(args, "require_evidence_tasks"),
		RequireAccepted:         boolArg(args, "require_accepted"),
		RequireNoWitnessDissent: boolArg(args, "require_no_witness_dissent"),
	}
	rec, err := e.Swarms.ProposeAccordOption(swarm.ProposeOptionRequest{
		SwarmID:             swarmID,
		CallerConvID:        callerConvID,
		GateID:              gateID,
		Option:              opt,
		Guard:               wrap.Guard,
		Binding:             wrap.Binding,
		ExtraMandatoryRoles: wrap.ExtraMandatoryRoles,
	})
	if err != nil {
		return nil, "", err
	}
	return rec, fmt.Sprintf("Proposed option `%s` on Accord `%s` (head=`%.12s`).", opt.ID, rec.GateID, rec.Head), nil
}

func (e *Executor) dispatchAccordVote(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	inferredNote := ""
	if strArg(args, "gate_id") == "" && swarmID != "" {
		if snap, ok := e.Swarms.GetSwarm(swarmID); ok {
			var openGates []string
			for _, gid := range snap.AccordOrder {
				if ac := snap.Accords[gid]; ac != nil && ac.Phase == nex.AccordPhaseOpen {
					openGates = append(openGates, ac.GateID)
				}
			}
			switch len(openGates) {
			case 1:
				args["gate_id"] = openGates[0]
				inferredNote = fmt.Sprintf(" (inferred sole open Accord `%s`)", openGates[0])
			case 0:
				return nil, "", errors.New("gate_id is required (no open Accords found in swarm)")
			default:
				return nil, "", fmt.Errorf("gate_id is required when multiple Accords are open: %s", strings.Join(openGates, ", "))
			}
		}
	}

	var req swarm.CastBallotRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	rec, err := e.Swarms.CastAccordBallot(req)
	if err != nil {
		return nil, "", err
	}
	txt := fmt.Sprintf("Ballot committed on Accord `%s`%s (privacy=%s, phase=%s", rec.GateID, inferredNote, rec.Privacy, rec.Phase)
	if rec.Phase != nex.AccordPhaseOpen && rec.Outcome != nil && rec.Outcome.WinningOptionID != "" {
		txt += fmt.Sprintf(", winner=`%s`", rec.Outcome.WinningOptionID)
	}
	txt += ")."

	if !boolArg(args, "park") {
		return rec, txt, nil
	}
	out := map[string]any{"accord": rec}
	waitRes, wErr := e.Swarms.MarkWaitMulti(callerConvID, strArg(args, "swarm_id"), strArg(args, "wake_mode"))
	if wErr != nil {
		out["wait_error"] = wErr.Error()
		txt += fmt.Sprintf("\nCompound park error: %v", wErr)
	} else {
		out["wait"] = formatWaitStructured(waitRes)
		out["parked"] = waitRes.Parked
		out["has_blocking"] = waitRes.PendingWork.HasBlocking()
		txt += "\n" + formatWaitText(waitRes)
	}
	return out, txt, nil
}

func (e *Executor) dispatchBoardRead(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	_, hasSince := args["since_seq"]
	rawSince := intFromAny(args["since_seq"])
	if rawSince < 0 {
		rawSince = 0
	}
	opts := swarm.ReadBoardOptions{
		SwarmID:          swarmID,
		CallerConvID:     callerConvID,
		SinceSeq:         uint64(rawSince),
		SinceSeqExplicit: hasSince,
		Author:           strArg(args, "author"),
		TaskName:         strArg(args, "task_name"),
		AccordGateID:     strArg(args, "accord_gate_id"),
		Channel:          strArg(args, "channel"),
		ThreadID:         strArg(args, "thread_id"),
		Intent:           strArg(args, "intent"),
		Kinds:            strSliceArg(args, "kinds"),
		Actions:          strSliceArg(args, "actions"),
		Mention:          strArg(args, "mention"),
		Format:           strArg(args, "format"),
		IncludePreview:   intFromAny(args["include_preview"]),
		Limit:            intFromAny(args["limit"]),
	}
	if _, hasUnread := args["unread_only"]; hasUnread {
		u := boolArg(args, "unread_only")
		opts.UnreadOnly = &u
	}
	if _, hasTail := args["tail"]; hasTail {
		tl := boolArg(args, "tail")
		opts.Tail = &tl
	}

	res, err := e.Swarms.ReadBoardWithOptions(opts)
	if err != nil {
		return nil, "", err
	}

	var b strings.Builder
	fmt.Fprintf(&b, "Board feed (mode=%s, format=%s, unread_only=%t, applied_since_seq=%d, head=#%d, returned=%d, total_matching=%d, truncated=%t, has_more=%t, omitted_count=%d, omitted_before_seq=%d, next_since_seq=%d, cursor_advanced=%t",
		res.Mode, res.Format, res.UnreadOnly, res.AppliedSinceSeq, res.HeadSeq, len(res.Entries), res.TotalMatching, res.Truncated, res.HasMore, res.OmittedCount, res.OmittedBeforeSeq, res.NextSinceSeq, res.CursorAdvanced)
	if res.TailRequested && res.Mode == "forward" {
		b.WriteString("; note: tail=true ignored because since_seq>0, using mode=forward")
	}
	b.WriteString("):\n")

	if res.Format == "digest" && res.Digest != nil {
		if len(res.Digest.KindCounts) > 0 {
			kinds := make([]string, 0, len(res.Digest.KindCounts))
			for k := range res.Digest.KindCounts {
				kinds = append(kinds, k)
			}
			sort.Strings(kinds)
			var kParts []string
			for _, k := range kinds {
				kParts = append(kParts, fmt.Sprintf("%s=%d", k, res.Digest.KindCounts[k]))
			}
			fmt.Fprintf(&b, "- **Kind counts:** %s\n", strings.Join(kParts, ", "))
		}
		if len(res.Digest.ActionCounts) > 0 {
			acts := make([]string, 0, len(res.Digest.ActionCounts))
			for a := range res.Digest.ActionCounts {
				acts = append(acts, a)
			}
			sort.Strings(acts)
			var aParts []string
			for _, a := range acts {
				aParts = append(aParts, fmt.Sprintf("%s=%d", a, res.Digest.ActionCounts[a]))
			}
			fmt.Fprintf(&b, "- **Action counts:** %s\n", strings.Join(aParts, ", "))
		}
		if len(res.Digest.PendingActions) > 0 {
			fmt.Fprintf(&b, "- **Pending actions:** %s\n", strings.Join(res.Digest.PendingActions, ", "))
		}
		if len(res.Digest.MentionsForMe) > 0 {
			b.WriteString("- **Mentions for you:**\n")
			for _, en := range res.Digest.MentionsForMe {
				fmt.Fprintf(&b, "  - **#%d** [@%s]: %s\n", en.Seq, en.Author, en.Text)
			}
		}
	} else {
		for _, en := range res.Entries {
			tag := en.Kind
			if en.Action != "" {
				tag += "/" + en.Action
			}
			fmt.Fprintf(&b, "- **#%d** [%s] **@%s**", en.Seq, tag, en.Author)
			if en.TaskName != "" {
				fmt.Fprintf(&b, " (task=%s)", en.TaskName)
			}
			if en.AccordGateID != "" {
				fmt.Fprintf(&b, " (accord=%s)", en.AccordGateID)
			}
			fmt.Fprintf(&b, ": %s", en.Text)
			if en.Digest != "" {
				fmt.Fprintf(&b, " [sha256:%.12s]", en.Digest)
			}
			b.WriteString("\n")
			if en.Meta != nil && en.Meta["artifact_preview"] != "" {
				fmt.Fprintf(&b, "  > preview: %s\n", en.Meta["artifact_preview"])
			}
		}
	}

	structured := map[string]any{
		"head_seq":           res.HeadSeq,
		"mode":               res.Mode,
		"format":             res.Format,
		"unread_only":        res.UnreadOnly,
		"applied_since_seq":  res.AppliedSinceSeq,
		"tail_requested":     res.TailRequested,
		"total_matching":     res.TotalMatching,
		"truncated":          res.Truncated,
		"has_more":           res.HasMore,
		"omitted_count":      res.OmittedCount,
		"omitted_before_seq": res.OmittedBeforeSeq,
		"next_since_seq":     res.NextSinceSeq,
		"cursor_advanced":    res.CursorAdvanced,
	}
	switch res.Format {
	case "digest":
		structured["digest"] = res.Digest
	case "compact":
		// Keep StructuredContent lean by omitting duplicated Text/Meta blobs already rendered in Content[0].Text.
		compact := make([]CompactBoardEntry, len(res.Entries))
		for i, en := range res.Entries {
			compact[i] = CompactBoardEntry{
				Seq:          en.Seq,
				Kind:         en.Kind,
				Action:       en.Action,
				Author:       en.Author,
				Mentions:     en.Mentions,
				TaskName:     en.TaskName,
				AccordGateID: en.AccordGateID,
				Channel:      en.Channel,
				ThreadID:     en.ThreadID,
				Intent:       en.Intent,
				TTLHops:      en.TTLHops,
				Digest:       en.Digest,
				ReceiptHash:  en.ReceiptHash,
				Head:         en.Head,
				Timestamp:    en.Timestamp,
			}
		}
		structured["entries"] = compact
	default:
		structured["entries"] = res.Entries
	}
	if res.TailRequested && res.Mode == "forward" {
		structured["mode_note"] = "tail=true applies only when since_seq=0; using forward mode"
	}
	return structured, b.String(), nil
}

type artifactTaskReq struct {
	TaskName string
	SwarmID  string
	Slot     string
}

type artifactDigestReq struct {
	Digest  string
	SwarmID string
}

func parseArtifactTaskItems(raw any, defaultSwarmID, defaultSlot string) []artifactTaskReq {
	if raw == nil {
		return nil
	}
	var out []artifactTaskReq
	switch xs := raw.(type) {
	case []string:
		for _, s := range xs {
			if tn := strings.TrimSpace(s); tn != "" {
				out = append(out, artifactTaskReq{TaskName: tn, SwarmID: defaultSwarmID, Slot: defaultSlot})
			}
		}
	case []any:
		for _, el := range xs {
			switch v := el.(type) {
			case string:
				if tn := strings.TrimSpace(v); tn != "" {
					out = append(out, artifactTaskReq{TaskName: tn, SwarmID: defaultSwarmID, Slot: defaultSlot})
				}
			case map[string]any:
				tn := nonEmpty(strArg(v, "task_name"), strArg(v, "name"))
				if tn != "" {
					out = append(out, artifactTaskReq{
						TaskName: tn,
						SwarmID:  nonEmpty(strArg(v, "swarm_id"), defaultSwarmID),
						Slot:     nonEmpty(strArg(v, "slot"), defaultSlot),
					})
				}
			}
		}
	case []map[string]any:
		for _, v := range xs {
			tn := nonEmpty(strArg(v, "task_name"), strArg(v, "name"))
			if tn != "" {
				out = append(out, artifactTaskReq{
					TaskName: tn,
					SwarmID:  nonEmpty(strArg(v, "swarm_id"), defaultSwarmID),
					Slot:     nonEmpty(strArg(v, "slot"), defaultSlot),
				})
			}
		}
	}
	return out
}

func parseArtifactDigestItems(raw any, defaultSwarmID string) []artifactDigestReq {
	if raw == nil {
		return nil
	}
	var out []artifactDigestReq
	switch xs := raw.(type) {
	case []string:
		for _, s := range xs {
			if d := strings.TrimSpace(s); d != "" {
				out = append(out, artifactDigestReq{Digest: d, SwarmID: defaultSwarmID})
			}
		}
	case []any:
		for _, el := range xs {
			switch v := el.(type) {
			case string:
				if d := strings.TrimSpace(v); d != "" {
					out = append(out, artifactDigestReq{Digest: d, SwarmID: defaultSwarmID})
				}
			case map[string]any:
				if d := strArg(v, "digest"); d != "" {
					out = append(out, artifactDigestReq{
						Digest:  d,
						SwarmID: nonEmpty(strArg(v, "swarm_id"), defaultSwarmID),
					})
				}
			}
		}
	case []map[string]any:
		for _, v := range xs {
			if d := strArg(v, "digest"); d != "" {
				out = append(out, artifactDigestReq{
					Digest:  d,
					SwarmID: nonEmpty(strArg(v, "swarm_id"), defaultSwarmID),
				})
			}
		}
	}
	return out
}

func (e *Executor) dispatchArtifactRead(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	slot := strArg(args, "slot")
	maxBytes := DefaultArtifactReadMaxBytes
	if rawMax, hasMax := args["max_bytes"]; hasMax && rawMax != nil {
		parsed := intFromAny(rawMax)
		switch {
		case parsed < 0:
			// Explicit negative (e.g. max_bytes=-1) requests unbounded full-artifact read.
			maxBytes = 0
		case parsed > 0:
			maxBytes = parsed
		default:
			// max_bytes=0 uses the authoritative 64 KiB default.
			maxBytes = DefaultArtifactReadMaxBytes
		}
	}
	offset := intFromAny(args["offset"])
	if offset < 0 {
		offset = 0
	}

	explicitTop := strArg(args, "swarm_id")
	taskItems := parseArtifactTaskItems(args["task_names"], explicitTop, slot)
	digestItems := parseArtifactDigestItems(args["digests"], explicitTop)
	singleTask := strArg(args, "task_name")
	singleDigest := strArg(args, "digest")

	if len(taskItems) > 0 || len(digestItems) > 0 {
		if singleTask != "" {
			taskItems = append([]artifactTaskReq{{TaskName: singleTask, SwarmID: explicitTop, Slot: slot}}, taskItems...)
		}
		if singleDigest != "" {
			digestItems = append([]artifactDigestReq{{Digest: singleDigest, SwarmID: explicitTop}}, digestItems...)
		}
		items := make([]ArtifactReadItem, 0, len(taskItems)+len(digestItems))
		var errs []string
		var b strings.Builder
		fmt.Fprintf(&b, "Batch verified artifacts (%d requested):\n", len(taskItems)+len(digestItems))

		for _, it := range taskItems {
			targetSID, rErr := e.Swarms.ResolveTargetSwarm(callerConvID, it.SwarmID, "nex_artifact_read", "", it.TaskName, "")
			if rErr != nil {
				msg := fmt.Sprintf("task %q: %v", it.TaskName, rErr)
				errs = append(errs, msg)
				items = append(items, ArtifactReadItem{SwarmID: it.SwarmID, TaskName: it.TaskName, Slot: it.Slot, Error: rErr.Error()})
				fmt.Fprintf(&b, "\n### Task `%s` — Error: %v\n", it.TaskName, rErr)
				continue
			}
			dig, resolvedSlot, diagErr := e.Swarms.TaskArtifactDigestWithDiagnostic(targetSID, it.TaskName, it.Slot)
			if diagErr != nil {
				msg := diagErr.Error()
				errs = append(errs, msg)
				items = append(items, ArtifactReadItem{SwarmID: targetSID, TaskName: it.TaskName, Slot: it.Slot, Error: msg})
				fmt.Fprintf(&b, "\n### Task `%s` — Error: %s\n", it.TaskName, msg)
				continue
			}
			fullDig, raw, err := e.Swarms.GetArtifactResolved(targetSID, dig)
			if err != nil {
				msg := fmt.Sprintf("task %q: %v", it.TaskName, err)
				errs = append(errs, msg)
				items = append(items, ArtifactReadItem{SwarmID: targetSID, TaskName: it.TaskName, Slot: resolvedSlot, Digest: dig, Error: err.Error()})
				fmt.Fprintf(&b, "\n### Task `%s` — Error: %v\n", it.TaskName, err)
				continue
			}
			sliced, trunc := sliceArtifactBytes(raw, offset, maxBytes)
			item := ArtifactReadItem{
				SwarmID:   targetSID,
				TaskName:  it.TaskName,
				Slot:      resolvedSlot,
				Digest:    fullDig,
				TotalSize: len(raw),
				Size:      len(sliced),
				Offset:    offset,
				Truncated: trunc,
				Content:   string(sliced),
			}
			items = append(items, item)
			fmt.Fprintf(&b, "\n### Task `%s` (slot=`%s`, `sha256:%s`, %d/%d bytes, offset=%d, truncated=%t)\n\n%s\n",
				it.TaskName, resolvedSlot, fullDig, len(sliced), len(raw), offset, trunc, string(sliced))
		}
		for _, it := range digestItems {
			targetSID, rErr := e.Swarms.ResolveTargetSwarm(callerConvID, it.SwarmID, "nex_artifact_read", "", "", "")
			if rErr != nil {
				msg := fmt.Sprintf("digest %q: %v", it.Digest, rErr)
				errs = append(errs, msg)
				items = append(items, ArtifactReadItem{SwarmID: it.SwarmID, Digest: it.Digest, Error: rErr.Error()})
				fmt.Fprintf(&b, "\n### Digest `%s` — Error: %v\n", it.Digest, rErr)
				continue
			}
			fullDig, raw, err := e.Swarms.GetArtifactResolved(targetSID, it.Digest)
			if err != nil {
				msg := fmt.Sprintf("digest %q: %v", it.Digest, err)
				errs = append(errs, msg)
				items = append(items, ArtifactReadItem{SwarmID: targetSID, Digest: it.Digest, Error: err.Error()})
				fmt.Fprintf(&b, "\n### Digest `%s` — Error: %v\n", it.Digest, err)
				continue
			}
			sliced, trunc := sliceArtifactBytes(raw, offset, maxBytes)
			item := ArtifactReadItem{
				SwarmID:   targetSID,
				Digest:    fullDig,
				TotalSize: len(raw),
				Size:      len(sliced),
				Offset:    offset,
				Truncated: trunc,
				Content:   string(sliced),
			}
			items = append(items, item)
			fmt.Fprintf(&b, "\n### Artifact `sha256:%s` (%d/%d bytes, offset=%d, truncated=%t)\n\n%s\n",
				fullDig, len(sliced), len(raw), offset, trunc, string(sliced))
		}
		out := map[string]any{
			"count":     len(items),
			"artifacts": items,
		}
		if len(errs) > 0 {
			out["errors"] = errs
		}
		return out, b.String(), nil
	}

	digest := singleDigest
	resolvedSlot := slot
	if digest == "" && singleTask != "" {
		dig, sl, diagErr := e.Swarms.TaskArtifactDigestWithDiagnostic(swarmID, singleTask, slot)
		if diagErr != nil {
			return nil, "", diagErr
		}
		digest = dig
		resolvedSlot = sl
	}
	if digest == "" {
		return nil, "", errors.New("provide digest, task_name, digests[], or task_names[] with a reported artifact")
	}
	fullDigest, raw, err := e.Swarms.GetArtifactResolved(swarmID, digest)
	if err != nil {
		return nil, "", err
	}
	sliced, trunc := sliceArtifactBytes(raw, offset, maxBytes)
	out := map[string]any{
		"digest":     fullDigest,
		"total_size": len(raw),
		"size":       len(sliced),
		"offset":     offset,
		"truncated":  trunc,
		"content":    string(sliced),
	}
	if singleTask != "" {
		out["task_name"] = singleTask
	}
	if resolvedSlot != "" {
		out["slot"] = resolvedSlot
	}
	header := fmt.Sprintf("Verified artifact `sha256:%s`", fullDigest)
	if singleTask != "" {
		header += fmt.Sprintf(" (task=`%s`, slot=`%s`)", singleTask, resolvedSlot)
	}
	if offset > 0 || trunc {
		header += fmt.Sprintf(" (%d/%d bytes, offset=%d, truncated=%t)", len(sliced), len(raw), offset, trunc)
	} else {
		header += fmt.Sprintf(" (%d bytes)", len(raw))
	}
	return out, fmt.Sprintf("%s:\n\n%s", header, string(sliced)), nil
}

func sliceArtifactBytes(raw []byte, offset, maxBytes int) ([]byte, bool) {
	if offset < 0 {
		offset = 0
	}
	if offset >= len(raw) {
		return []byte{}, false
	}
	sub := raw[offset:]
	if maxBytes > 0 && len(sub) > maxBytes {
		return sub[:maxBytes], true
	}
	return sub, false
}

// A Codex root coordinator can report to the user in its own turn. Workers and
// coordinators with multiple enrollments continue to use the normal park/wake path.
func (e *Executor) foregroundCoordinatorSwarm(callerConvID, scope string) string {
	driver, ok := e.LS.(interface{ DriverMeta() harness.Meta })
	if !ok || driver.DriverMeta().Name != harness.HostCodex {
		return ""
	}
	members := e.Swarms.MembershipsForConversation(callerConvID)
	if len(members) != 1 || members[0].Depth != 0 || members[0].Role != swarm.RoleCoordinator {
		return ""
	}
	sid := members[0].SwarmID
	if scope != "" && !strings.EqualFold(scope, "all") && scope != sid {
		return ""
	}
	return sid
}

func formatWaitStructured(res *swarm.WaitResult) map[string]any {
	hasBlocking := res.PendingWork.HasBlocking()
	out := map[string]any{
		"member":       res.MemberRecord,
		"parked":       res.Parked,
		"has_blocking": hasBlocking,
	}
	if res.Reason != "" {
		out["reason"] = res.Reason
	}
	if res.PendingWork != nil {
		out["pending_work"] = res.PendingWork
	}
	return out
}

func formatWaitText(res *swarm.WaitResult) string {
	if res == nil || res.MemberRecord == nil {
		return "Wait status unavailable."
	}
	hasBlocking := res.PendingWork.HasBlocking()
	if !res.Parked {
		var b strings.Builder
		fmt.Fprintf(&b, "Refused to park @%s (parked=false, has_blocking=%t): %s\nHandle the blocking pending work below before calling `nex_wait` again:",
			res.Name, hasBlocking, nonEmpty(res.Reason, "blocking pending work exists"))
		if pw := res.PendingWork; pw != nil {
			for _, pr := range pw.PendingReviews {
				fmt.Fprintf(&b, "\n- **Pending witness review:** `%s` (assignee=@%s, digest=`%.12s`): %s",
					pr.TaskName, pr.Assignee, pr.Digest, nonEmpty(pr.Summary, pr.AcceptanceCriteria))
			}
			for _, tn := range pw.PendingResolves {
				fmt.Fprintf(&b, "\n- **Ready to resolve:** `%s`", tn)
			}
			for _, oa := range pw.OpenAccords {
				fmt.Fprintf(&b, "\n- **Open Accord ballot:** `%s` (%s, options=[%s]): %s",
					oa.GateID, oa.Privacy, strings.Join(oa.Options, ", "), oa.Purpose)
			}
			for _, um := range pw.UnreadMentions {
				fmt.Fprintf(&b, "\n- **Unread mention #%d** from @%s: %s", um.Seq, um.Author, um.Text)
			}
		}
		return b.String()
	}
	if res.PendingWork != nil && len(res.PendingWork.ActiveTasks) > 0 {
		return fmt.Sprintf("Parked @%s in zero-token waiting state with advisory active lease(s) (parked=true, has_blocking=false, wake_mode=%s, cursor=#%d): %s. End your turn now.",
			res.Name, res.WakeMode, res.LastReadSeq, res.Reason)
	}
	return fmt.Sprintf("Parked @%s in zero-token waiting state (parked=true, has_blocking=false, wake_mode=%s, cursor=#%d). End your turn now.",
		res.Name, res.WakeMode, res.LastReadSeq)
}

func formatSwarmStatus(snap *swarm.SwarmSnapshot, ready []string, disc *swarm.SwarmGoalDiscovery, effStats swarm.EffectiveTaskStats, orphanHints []swarm.OrphanTaskHint) string {
	var b strings.Builder
	fmt.Fprintf(&b, "## Nexum Swarm: %s (`%s`)\n", snap.Title, snap.SwarmID)
	statusSuffix := ""
	if snap.Paused {
		statusSuffix += " [PAUSED]"
	}
	if snap.Archived {
		statusSuffix += " [ARCHIVED]"
	}
	fmt.Fprintf(&b, "- **Status:** %s%s | **GoalID:** `%.16s` | **PlanHead:** `%.16s` | **Board Head:** #%d\n",
		snap.Status, statusSuffix, snap.NexumGoalID, snap.NexumPlanHead, snap.BoardSeq)
	if effStats.TotalTasks > 0 {
		fmt.Fprintf(&b, "- **Effective Progress:** %d/%d accepted (active=%d, pending=%d, held=%d, blocked=%d, failed=%d, skipped=%d, issues=%d)\n",
			effStats.Accepted, effStats.EffectiveTotal, effStats.Active, effStats.Pending, effStats.Held, effStats.Blocked, effStats.Failed, effStats.Skipped, effStats.IssueCount)
	}
	if snap.ProtocolVersion >= swarm.ProtocolVersionV3 || snap.GoalStoreMode == swarm.GoalStoreSharded ||
		(snap.ConsensusMode != "" && snap.ConsensusMode != swarm.ConsensusModeSingle) || snap.EpochHeight > 0 {
		fmt.Fprintf(&b, "- **Nexum v3:** protocol=`v%d` | goal_store=`%s` | consensus=`%s`",
			max(snap.ProtocolVersion, 2), nonEmpty(snap.GoalStoreMode, swarm.GoalStoreDefault), nonEmpty(snap.ConsensusMode, swarm.ConsensusModeSingle))
		if snap.EpochHeight > 0 {
			fmt.Fprintf(&b, " | epoch=#%d root=`%.12s`", snap.EpochHeight, snap.StateRoot)
		}
		b.WriteString("\n")
	}
	b.WriteString("\n### Members\n")
	memberNames := make([]string, 0, len(snap.Members))
	for name := range snap.Members {
		memberNames = append(memberNames, name)
	}
	sort.Strings(memberNames)
	for _, name := range memberNames {
		mem := snap.Members[name]
		fmt.Fprintf(&b, "- **@%s** (%s, %s, ws=%s) — **%s**", mem.Name, mem.Role, nonEmpty(mem.ModelLabel, "default"), mem.WorkspaceMode, mem.State)
		if mem.Worktree != nil {
			fmt.Fprintf(&b, " branch=`%s`", mem.Worktree.Branch)
		}
		b.WriteString("\n")
	}
	if len(snap.TaskOrder) > 0 {
		b.WriteString("\n### Tasks\n")
		for _, tn := range snap.TaskOrder {
			t := snap.Tasks[tn]
			fmt.Fprintf(&b, "- `%s`: **%s** (gen=%d, assignee=@%s, witnesses=@%s)\n",
				t.Name, t.Status, t.Generation, nonEmpty(t.Assignee, "-"), strings.Join(t.RequiredWitnesses, ",@"))
		}
	}
	if len(ready) > 0 {
		fmt.Fprintf(&b, "\n**Ready (CoordinationStore.ReadyTasks):** %s\n", strings.Join(ready, ", "))
	}
	if len(orphanHints) > 0 {
		b.WriteString("\n### Orphan Task Hints\n")
		for _, oh := range orphanHints {
			fmt.Fprintf(&b, "- `%s` (%s): owned paths already covered by accepted task(s) [%s] (%s)\n",
				oh.TaskName, oh.Status, strings.Join(oh.CoveredByTasks, ", "), strings.Join(oh.CoveredPaths, ", "))
		}
	}
	if disc != nil && (len(disc.Reclaimable) > 0 || len(disc.DependenciesMismatch) > 0 || len(disc.GatesMismatch) > 0) {
		b.WriteString("\n### Goal Discovery Alerts (DiscoverGoal)\n")
		if len(disc.Reclaimable) > 0 {
			fmt.Fprintf(&b, "- **Reclaimable tasks:** %s\n", strings.Join(disc.Reclaimable, ", "))
		}
		if len(disc.DependenciesMismatch) > 0 {
			fmt.Fprintf(&b, "- **Dependency outcome mismatches:** %s\n", strings.Join(disc.DependenciesMismatch, ", "))
		}
		if len(disc.GatesMismatch) > 0 {
			fmt.Fprintf(&b, "- **AccordGate outcome mismatches:** %s\n", strings.Join(disc.GatesMismatch, ", "))
		}
	}
	if len(snap.AccordOrder) > 0 {
		b.WriteString("\n### Accords\n")
		for _, gid := range snap.AccordOrder {
			ac := snap.Accords[gid]
			winner := "-"
			if ac.Outcome != nil && ac.Outcome.WinningOptionID != "" {
				winner = ac.Outcome.WinningOptionID
			}
			votersCast := make(map[string]struct{}, len(ac.Ballots))
			for _, bl := range ac.Ballots {
				votersCast[bl.Voter] = struct{}{}
			}
			fmt.Fprintf(&b, "- `%s` (%s): **%s** (voters=%d/%d, winner=%s)",
				ac.GateID, ac.Privacy, ac.Phase, len(votersCast), len(ac.Voters), winner)
			if gs := formatGuardStatusesBrief(ac.GuardStatuses); gs != "" {
				fmt.Fprintf(&b, " %s", gs)
			}
			if len(ac.ActuatedResults) > 0 {
				fmt.Fprintf(&b, " [actuated=%d]", len(ac.ActuatedResults))
			}
			b.WriteString("\n")
		}
	}
	var pendingAttns []swarm.AttentionEvent
	for _, ev := range snap.Attention {
		if ev.Pending {
			pendingAttns = append(pendingAttns, ev)
		}
	}
	if len(pendingAttns) > 0 {
		b.WriteString("\n### Pending Attention\n")
		for _, ev := range pendingAttns {
			fmt.Fprintf(&b, "- `%s` (%s): %s\n", ev.ID, ev.Kind, ev.Summary)
		}
	}
	return b.String()
}

// camelOrPascalToSnake converts PascalCase or camelCase JSON keys emitted by
// lightweight models (e.g. "TaskName", "SwarmID", "StartParked") into canonical
// snake_case ("task_name", "swarm_id", "start_parked").
func camelOrPascalToSnake(k string) string {
	if k == "" || strings.HasPrefix(k, "_") {
		return k
	}
	// Fast path: already lowercase/snake_case.
	hasUpper := false
	for i := 0; i < len(k); i++ {
		if k[i] >= 'A' && k[i] <= 'Z' {
			hasUpper = true
			break
		}
	}
	if !hasUpper {
		return k
	}
	var b strings.Builder
	b.Grow(len(k) + 4)
	for i := 0; i < len(k); i++ {
		c := k[i]
		if c >= 'A' && c <= 'Z' {
			if i > 0 && k[i-1] != '_' {
				prevLower := k[i-1] >= 'a' && k[i-1] <= 'z'
				prevDigit := k[i-1] >= '0' && k[i-1] <= '9'
				nextLower := i+1 < len(k) && k[i+1] >= 'a' && k[i+1] <= 'z'
				if prevLower || prevDigit || (k[i-1] >= 'A' && k[i-1] <= 'Z' && nextLower) {
					b.WriteByte('_')
				}
			}
			b.WriteByte(c + ('a' - 'A'))
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}

func normalizeMapKeysCase(m map[string]any, note func(string)) {
	var keys []string
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		trimmed := strings.TrimSpace(k)
		sk := camelOrPascalToSnake(trimmed)
		if sk == k {
			continue
		}
		if _, exists := m[sk]; !exists {
			m[sk] = m[k]
			note(k + "->" + sk)
		}
		delete(m, k)
	}
}

// normalizeToolArgs rewrites common lightweight-model argument aliases,
// PascalCase/camelCase keys, dotted paths, numeric slot indices, and stringified
// scalar/array coercions to canonical schema types while returning structured
// actionable hints on invalid schema inputs.
func normalizeToolArgs(name string, args map[string]any) ([]string, error) {
	if args == nil {
		return nil, nil
	}
	var notes []string
	var normErr error
	note := func(s string) {
		for _, ex := range notes {
			if ex == s {
				return
			}
		}
		notes = append(notes, s)
	}
	normalizeMapKeysCase(args, note)
	expandDottedArgPaths(args, note)
	arrayContainerKeys := []string{"tasks", "subtasks", "members", "pools", "reviews", "claims", "depends_on", "gate_dependencies", "gate_deps", "options", "task_names", "digests", "context_refs", "streaming_checkpoints", "threshold_authorities", "authority_members"}
	preCoerceArrayContainers(name, args, arrayContainerKeys, note)
	for _, arrayKey := range arrayContainerKeys {
		rewriteNestedMaps(args, arrayKey, func(item map[string]any) {
			normalizeMapKeysCase(item, note)
		})
	}
	aliasStr := func(m map[string]any, canonical string, aliases ...string) {
		if strArg(m, canonical) != "" {
			return
		}
		for _, a := range aliases {
			if v := strArg(m, a); v != "" {
				m[canonical] = v
				delete(m, a)
				note(a + "->" + canonical)
				return
			}
		}
	}
	aliasAny := func(m map[string]any, canonical string, aliases ...string) {
		if existing, ok := m[canonical]; ok && existing != nil {
			return
		}
		for _, a := range aliases {
			if v, ok := m[a]; ok && v != nil {
				m[canonical] = v
				delete(m, a)
				note(a + "->" + canonical)
				return
			}
		}
	}
	normalizeVerdict := func(m map[string]any) {
		if _, hasDissent := m["dissent"]; hasDissent {
			return
		}
		v := strings.ToLower(strings.TrimSpace(strArg(m, "verdict")))
		if v == "" {
			return
		}
		switch v {
		case "dissent", "dissented", "reject", "rejected", "block", "blocking", "fail", "failed", "needs_changes", "needs_revision", "changes_requested", "request_changes", "veto", "deny":
			m["dissent"] = true
			delete(m, "verdict")
			note("verdict:" + v + "->dissent=true")
		case "approve", "approved", "accept", "accepted", "pass", "passed":
			m["dissent"] = false
			delete(m, "verdict")
			note("verdict:" + v + "->dissent=false")
		default:
			if normErr == nil {
				normErr = fmt.Errorf("unrecognized witness review verdict %q: pass boolean dissent=true|false", v)
			}
		}
	}

	switch name {
	case "nex_swarm_init":
		aliasAny(args, "infra_retry_budget", "max_infra_retries")
		aliasAny(args, "recursion", "recursion_policy")
		aliasAny(args, "budget", "tree_budget")
		aliasAny(args, "auto_pause_policy", "auto_pause")
		for _, subKey := range []string{"recursion", "budget", "auto_pause_policy"} {
			if sub, ok := args[subKey].(map[string]any); ok {
				cp := make(map[string]any, len(sub))
				for k, v := range sub {
					cp[k] = v
				}
				normalizeMapKeysCase(cp, note)
				args[subKey] = cp
			}
		}
	case "nex_blackboard_query":
		aliasStr(args, "file_prefix", "file")
	case "nex_accord_vote":
		aliasStr(args, "gate_id", "accord_id", "accord_name", "accord_gate_id")
		aliasStr(args, "option_id", "choice", "option")
		aliasStr(args, "veto_option_id", "veto_option")
	case "nex_accord_open":
		aliasAny(args, "evidence_protocols", "protocol_evidence")
	case "nex_accord_propose", "nex_accord_resolve", "nex_accord_attest":
		aliasStr(args, "gate_id", "accord_id", "accord_name", "accord_gate_id")
	case "nex_proof_export":
		aliasAny(args, "task_names", "tasks")
		aliasAny(args, "accord_gate_ids", "gate_ids", "accords")
		aliasAny(args, "include_children", "recursive")
	case "nex_board_post":
		aliasStr(args, "text", "message", "content")
	case "nex_worker_spawn":
		aliasAny(args, "n", "count")
		rewriteNestedMaps(args, "pools", func(item map[string]any) {
			aliasAny(item, "n", "count")
		})
	case "nex_worker_manage":
		if strings.EqualFold(strArg(args, "action"), "model") {
			args["action"] = "switch_model"
			note("action:model->switch_model")
		}
	case "nex_task_create":
		aliasAny(args, "witnesses", "required_witnesses")
		rewriteNestedMaps(args, "tasks", func(item map[string]any) {
			aliasAny(item, "witnesses", "required_witnesses")
		})
	case "nex_work_report":
		aliasStr(args, "content", "output", "artifact")
		aliasStr(args, "task_name", "task")
	case "nex_task_resolve":
		aliasStr(args, "reason", "rationale")
		rewriteNestedMaps(args, "tasks", func(item map[string]any) {
			aliasStr(item, "reason", "rationale")
		})
	case "nex_task_mutate":
		aliasStr(args, "task_name", "task")
		aliasStr(args, "reason", "rationale")
		aliasAny(args, "gate_dependencies", "gate_deps")
		aliasAny(args, "required_witnesses", "witnesses")
		rewriteNestedMaps(args, "subtasks", func(item map[string]any) {
			aliasAny(item, "witnesses", "required_witnesses")
		})
	case "nex_verify_run":
		aliasStr(args, "workspace_dir", "workspace", "dir", "cwd")
		aliasAny(args, "argv", "cmd", "command")
		aliasAny(args, "timeout_seconds", "timeout_sec", "timeout")
		aliasAny(args, "bypass_cache", "force_refresh")
	case "nex_witness_review":
		aliasStr(args, "assessment", "rationale")
		normalizeVerdict(args)
		rewriteNestedMaps(args, "reviews", func(item map[string]any) {
			aliasStr(item, "assessment", "rationale")
			normalizeVerdict(item)
		})
	case "nex_workspace":
		aliasAny(args, "paths", "files")
		if strings.EqualFold(strArg(args, "action"), "message") {
			aliasStr(args, "text", "message", "body")
		}
		if rawRef, ok := args["artifact_ref"].(map[string]any); ok {
			cp := make(map[string]any, len(rawRef))
			for k, v := range rawRef {
				cp[k] = v
			}
			normalizeMapKeysCase(cp, note)
			args["artifact_ref"] = cp
		}
	case "nex_external_effect":
		aliasStr(args, "accord_gate_id", "gate_id")
		aliasStr(args, "effect_id", "id")
		aliasStr(args, "namespace", "destination", "dest")
		aliasAny(args, "payload", "params", "parameters")
	case "nex_federation_peers":
		aliasStr(args, "target_family", "family", "model_family")
		aliasStr(args, "target_bucket", "bucket")
		aliasStr(args, "preferred_role", "role", "role_hint")
		aliasAny(args, "require_verified_profile", "require_verified")
	case "nex_budget_transfer":
		aliasStr(args, "from_swarm_id", "from")
		aliasStr(args, "to_swarm_id", "to")
		aliasStr(args, "reason", "rationale")
	case "nex_decision_eval":
		aliasStr(args, "prompt", "input")
	case "nex_steer":
		aliasStr(args, "content", "payload", "text")
		aliasStr(args, "directive_id", "id")
		aliasStr(args, "reason", "rationale")
		for _, subKey := range []string{"selector", "profile"} {
			if sub, ok := args[subKey].(map[string]any); ok {
				cp := make(map[string]any, len(sub))
				for k, v := range sub {
					cp[k] = v
				}
				normalizeMapKeysCase(cp, note)
				args[subKey] = cp
			}
		}
	}
	if normErr != nil {
		return notes, normErr
	}
	if coerceErr := coerceToolArgs(name, args, note); coerceErr != nil {
		return notes, coerceErr
	}
	return notes, nil
}

func rewriteNestedMaps(args map[string]any, key string, fn func(map[string]any)) {
	raw, ok := args[key]
	if !ok || raw == nil {
		return
	}
	switch list := raw.(type) {
	case []any:
		out := make([]any, len(list))
		for i, el := range list {
			if m, ok := el.(map[string]any); ok {
				cp := make(map[string]any, len(m))
				for k, v := range m {
					cp[k] = v
				}
				fn(cp)
				out[i] = cp
			} else {
				out[i] = el
			}
		}
		args[key] = out
	case []map[string]any:
		out := make([]map[string]any, len(list))
		for i, m := range list {
			cp := make(map[string]any, len(m))
			for k, v := range m {
				cp[k] = v
			}
			fn(cp)
			out[i] = cp
		}
		args[key] = out
	}
}

func normalizeAccordOpenRoles(args map[string]any) {
	normalizeRoleReqField(args, "mandatory_roles")
	rawMap, ok := args["option_extra_mandatory_roles"]
	if !ok || rawMap == nil {
		return
	}
	m, ok := rawMap.(map[string]any)
	if !ok {
		return
	}
	cp := make(map[string]any, len(m))
	for k, v := range m {
		cp[k] = normalizeRoleReqSlice(v)
	}
	args["option_extra_mandatory_roles"] = cp
}

func normalizeRoleReqField(args map[string]any, key string) {
	raw, ok := args[key]
	if !ok || raw == nil {
		return
	}
	args[key] = normalizeRoleReqSlice(raw)
}

func normalizeRoleReqSlice(raw any) any {
	switch list := raw.(type) {
	case []string:
		out := make([]map[string]any, 0, len(list))
		for _, s := range list {
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				out = append(out, map[string]any{"role": trimmed, "min_approvals": 1})
			}
		}
		return out
	case []any:
		out := make([]any, 0, len(list))
		for _, el := range list {
			if s, ok := el.(string); ok {
				if trimmed := strings.TrimSpace(s); trimmed != "" {
					out = append(out, map[string]any{"role": trimmed, "min_approvals": 1})
				}
			} else {
				out = append(out, el)
			}
		}
		return out
	default:
		return raw
	}
}

func remarshal(src map[string]any, dst any) error {
	b, err := json.Marshal(src)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, dst)
}

func strArg(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return strings.TrimSpace(s)
}

func unverifiedActionArg(args map[string]any) string {
	action, found := "", false
	for k, v := range args {
		if !strings.EqualFold(strings.TrimSpace(k), "action") {
			continue
		}
		s, ok := v.(string)
		if !ok {
			return ""
		}
		norm := strings.ToLower(strings.TrimSpace(s))
		if found && norm != action {
			return ""
		}
		action, found = norm, true
	}
	return action
}

func boolArg(m map[string]any, key string) bool {
	b, _ := m[key].(bool)
	return b
}

func intArg(m map[string]any, key string) int {
	switch v := m[key].(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	default:
		return 0
	}
}

func strSliceArg(m map[string]any, key string) []string {
	raw, ok := m[key]
	if !ok || raw == nil {
		return nil
	}
	switch xs := raw.(type) {
	case []string:
		var out []string
		for _, s := range xs {
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				out = append(out, trimmed)
			}
		}
		return out
	case []any:
		var out []string
		for _, x := range xs {
			if s, ok := x.(string); ok {
				if trimmed := strings.TrimSpace(s); trimmed != "" {
					out = append(out, trimmed)
				}
			}
		}
		return out
	default:
		return nil
	}
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}

func errResult(err error) CallResult {
	return CallResult{
		IsError: true,
		Content: []ContentBlock{{Type: "text", Text: "Error: " + err.Error()}},
	}
}

var (
	knownToolsOnce sync.Once
	knownTools     map[string]struct{}
)

// telemetryToolName constrains MCP metric labels strictly to the closed set of
// ToolDefinitions names, collapsing any unrecognized caller input to "other".
func telemetryToolName(name string) string {
	knownToolsOnce.Do(func() {
		defs := ToolDefinitions()
		knownTools = make(map[string]struct{}, len(defs))
		for _, d := range defs {
			knownTools[d.Name] = struct{}{}
		}
	})
	if _, ok := knownTools[name]; ok {
		return name
	}
	return "other"
}

// firstTextBlock returns the first non-blank text block from MCP CallResult content.
func firstTextBlock(blocks []ContentBlock) string {
	for _, b := range blocks {
		if (b.Type == "" || b.Type == "text") && strings.TrimSpace(b.Text) != "" {
			return b.Text
		}
	}
	return ""
}

func isBlockingDissentPolicy(p string) bool {
	s := strings.TrimSpace(p)
	return s == "" || s == "block" || s == "block_fast"
}

func hasNonEmptySliceArg(args map[string]any, key string) bool {
	raw, ok := args[key]
	if !ok || raw == nil {
		return false
	}
	switch xs := raw.(type) {
	case []string:
		return len(xs) > 0
	case []any:
		return len(xs) > 0
	case []map[string]any:
		return len(xs) > 0
	default:
		return false
	}
}

func singleBatchTaskName(args map[string]any, key string) string {
	raw, ok := args[key]
	if !ok || raw == nil {
		return ""
	}
	switch xs := raw.(type) {
	case []any:
		if len(xs) == 1 {
			if m, ok := xs[0].(map[string]any); ok {
				return strArg(m, "task_name")
			}
		}
	case []map[string]any:
		if len(xs) == 1 {
			return strArg(xs[0], "task_name")
		}
	}
	return ""
}

func (e *Executor) pendingReviewsAcrossScope(explicitSwarmID, callerConvID string, fallbackSwarms []string) []string {
	if explicitSwarmID != "" {
		return e.Swarms.PendingReviewsForMember(explicitSwarmID, callerConvID)
	}
	mems := e.Swarms.MembershipsForConversation(callerConvID)
	if len(mems) <= 1 {
		sid := ""
		if len(mems) == 1 {
			sid = mems[0].SwarmID
		} else if len(fallbackSwarms) == 1 {
			sid = fallbackSwarms[0]
		}
		if sid == "" {
			return nil
		}
		return e.Swarms.PendingReviewsForMember(sid, callerConvID)
	}
	var all []string
	for _, cm := range mems {
		for _, tn := range e.Swarms.PendingReviewsForMember(cm.SwarmID, callerConvID) {
			all = append(all, cm.SwarmID+":"+tn)
		}
	}
	return all
}

func (e *Executor) pruneChildrenForMembers(ctx context.Context, parentSwarmID, callerConvID string, members []string) []string {
	if len(members) == 0 {
		return nil
	}
	snap, ok := e.Swarms.GetSwarm(parentSwarmID)
	if !ok || snap == nil {
		return nil
	}
	killedSet := make(map[string]bool, len(members))
	for _, m := range members {
		killedSet[strings.ToLower(strings.TrimSpace(m))] = true
	}
	seenChild := make(map[string]bool)
	var childIDs []string
	for _, t := range snap.Tasks {
		if t == nil || !killedSet[t.Assignee] {
			continue
		}
		if t.DelegatedChildSwarmID != "" && !seenChild[t.DelegatedChildSwarmID] {
			seenChild[t.DelegatedChildSwarmID] = true
			childIDs = append(childIDs, t.DelegatedChildSwarmID)
		}
		for _, cid := range t.ChildSwarmIDs {
			if cid != "" && !seenChild[cid] {
				seenChild[cid] = true
				childIDs = append(childIDs, cid)
			}
		}
	}
	var pruned []string
	for _, cid := range childIDs {
		cs, ok := e.Swarms.GetSwarm(cid)
		if !ok || cs == nil || cs.Status != swarm.SwarmStatusActive {
			continue
		}
		if _, err := e.Swarms.PruneChildSwarm(ctx, callerConvID, cid, "parent_member_killed", true); err == nil {
			pruned = append(pruned, cid)
		}
	}
	return pruned
}

func (e *Executor) dispatchWorkspace(ctx context.Context, callerConvID, callerRootConvID string, args map[string]any) (any, string, error) {
	action := strings.ToLower(strArg(args, "action"))
	if action == "" {
		return nil, "", errors.New("action is required (status, join, claim, release, note, message, read, or leave)")
	}
	explicitSwarmID := strArg(args, "swarm_id")
	verifiedSwarmID := ""
	if explicitSwarmID != "" && action != "status" {
		resolved, err := e.Swarms.ResolveTargetSwarm(callerConvID, explicitSwarmID, "nex_workspace", action, "", "")
		if err != nil {
			return nil, "", err
		}
		verifiedSwarmID = resolved
	}
	wsKey := strArg(args, "ws_key")
	wsURIs := strSliceArg(args, "workspace_uris")

	switch action {
	case "status":
		req := swarm.WorkspaceStatusRequest{
			WSKey:         wsKey,
			WorkspaceURIs: wsURIs,
			CallerConvID:  callerConvID,
			RootConvID:    callerRootConvID,
		}
		if rawDirty, hasDirty := args["include_dirty"]; hasDirty && rawDirty != nil {
			v := boolArg(args, "include_dirty")
			req.IncludeDirty = &v
		}
		rep, err := e.Swarms.WorkspaceStatus(ctx, req)
		if err != nil {
			return nil, "", err
		}
		return rep, formatWorkspaceStatus(rep), nil

	case "join":
		sess, err := e.Swarms.WorkspaceJoin(swarm.WorkspaceJoinRequest{
			WSKey:         wsKey,
			WorkspaceURIs: wsURIs,
			CallerConvID:  callerConvID,
			RootConvID:    callerRootConvID,
			Label:         strArg(args, "label"),
			Goal:          strArg(args, "goal"),
			Paths:         workspacePathsArg(args),
			TTLSeconds:    intArg(args, "ttl_seconds"),
		})
		if err != nil {
			return nil, "", err
		}
		claimed := sortedSoftClaimPaths(sess.SoftClaims)
		txt := fmt.Sprintf("Joined workspace `%s` as `%s` (expires=%s)", sess.WSKey, sess.SessionID, sess.ExpiresAt.Format(time.RFC3339))
		if len(claimed) > 0 {
			txt += fmt.Sprintf(" with soft claims: %s", strings.Join(claimed, ", "))
		}
		return sess, txt, nil

	case "claim":
		sess, err := e.Swarms.WorkspaceClaim(swarm.WorkspaceClaimRequest{
			WSKey:         wsKey,
			WorkspaceURIs: wsURIs,
			CallerConvID:  callerConvID,
			RootConvID:    callerRootConvID,
			Label:         strArg(args, "label"),
			Goal:          strArg(args, "goal"),
			Paths:         workspacePathsArg(args),
			TTLSeconds:    intArg(args, "ttl_seconds"),
		})
		if err != nil {
			return nil, "", err
		}
		claimed := sortedSoftClaimPaths(sess.SoftClaims)
		txt := fmt.Sprintf("Registered advisory soft path claims for `%s` on `%s`: %s (expires=%s)",
			sess.SessionID, sess.WSKey, strings.Join(claimed, ", "), sess.ExpiresAt.Format(time.RFC3339))
		return sess, txt, nil

	case "release":
		sess, err := e.Swarms.WorkspaceRelease(swarm.WorkspaceReleaseRequest{
			WSKey:         wsKey,
			WorkspaceURIs: wsURIs,
			CallerConvID:  callerConvID,
			Paths:         workspacePathsArg(args),
		})
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Released soft path claims for `%s` on `%s` (remaining=%d).",
			nonEmpty(sess.SessionID, sess.ConvID), sess.WSKey, len(sess.SoftClaims))
		return sess, txt, nil

	case "note":
		var req swarm.WorkspaceNoteRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		req.WSKey = nonEmpty(req.WSKey, wsKey)
		if len(req.WorkspaceURIs) == 0 {
			req.WorkspaceURIs = wsURIs
		}
		// Never trust unverified swarm_id from tool input; use membership-verified ID only.
		req.CallerConvID = callerConvID
		req.SwarmID = verifiedSwarmID
		if len(req.Paths) == 0 {
			req.Paths = workspacePathsArg(args)
		}
		ev, err := e.Swarms.WorkspaceNote(req)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Recorded workspace note #%d `%s` [%s/%s] from `%s`: %s",
			ev.Seq, ev.ID, ev.Intent, nonEmpty(ev.Status, "open"), ev.FromSession, nonEmpty(ev.Title, truncateWorkspaceText(ev.Body, 80)))
		return ev, txt, nil

	case "message":
		var req swarm.WorkspaceMessageRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		req.WSKey = nonEmpty(req.WSKey, wsKey)
		if len(req.WorkspaceURIs) == 0 {
			req.WorkspaceURIs = wsURIs
		}
		// Never trust unverified swarm_id from tool input; use membership-verified ID only.
		req.CallerConvID = callerConvID
		req.RootConvID = callerRootConvID
		req.SwarmID = verifiedSwarmID
		if len(req.Paths) == 0 {
			req.Paths = workspacePathsArg(args)
		}
		if strings.TrimSpace(req.Text) == "" {
			req.Text = nonEmpty(strArg(args, "body"), strArg(args, "message"))
		}
		ev, err := e.Swarms.WorkspaceMessage(req)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Sent workspace message #%d from `%s` -> `%s` (intent=%s, ttl_hops=%d, silent=%t).",
			ev.Seq, ev.FromSession, nonEmpty(ev.ToSession, "all"), nonEmpty(ev.Intent, "fyi"), ev.TTLHops, ev.Silent)
		return ev, txt, nil

	case "read":
		rawSince := intFromAny(args["since_seq"])
		if rawSince < 0 {
			rawSince = 0
		}
		res, err := e.Swarms.WorkspaceRead(swarm.WorkspaceReadRequest{
			WSKey:         wsKey,
			WorkspaceURIs: wsURIs,
			CallerConvID:  callerConvID,
			SwarmID:       verifiedSwarmID,
			SinceSeq:      uint64(rawSince),
			UnreadOnly:    boolArg(args, "unread_only"),
			Kind:          strArg(args, "kind"),
			Path:          strArg(args, "path"),
			From:          strArg(args, "from"),
			Limit:         intFromAny(args["limit"]),
		})
		if err != nil {
			return nil, "", err
		}
		return res, formatWorkspaceRead(res), nil

	case "leave":
		if err := e.Swarms.WorkspaceLeave(swarm.WorkspaceLeaveRequest{
			WSKey:         wsKey,
			WorkspaceURIs: wsURIs,
			CallerConvID:  callerConvID,
		}); err != nil {
			return nil, "", err
		}
		return map[string]any{"left": true, "conv_id": callerConvID}, "Left workspace room and cleared soft path claims.", nil

	default:
		return nil, "", fmt.Errorf("unknown nex_workspace action %q (want status, join, claim, release, note, message, read, or leave)", action)
	}
}

func (e *Executor) activeWorkspacePeersSummary(ctx context.Context, snap *swarm.SwarmSnapshot, callerConvID, callerRootConvID string) (string, map[string]any) {
	if e == nil || e.Swarms == nil || snap == nil || len(snap.WorkspaceURIs) == 0 {
		return "", nil
	}
	includeDirty := false
	rep, err := e.Swarms.WorkspaceStatus(ctx, swarm.WorkspaceStatusRequest{
		WorkspaceURIs: snap.WorkspaceURIs,
		CallerConvID:  callerConvID,
		RootConvID:    callerRootConvID,
		IncludeDirty:  &includeDirty,
	})
	if err != nil || rep == nil {
		return "", nil
	}
	var sibSwarms []swarm.WorkspaceSwarmPeer
	for _, sw := range rep.Swarms {
		if sw.SwarmID == snap.SwarmID {
			continue
		}
		sibSwarms = append(sibSwarms, sw)
	}
	if len(sibSwarms) == 0 && len(rep.Solos) == 0 && len(rep.Remotes) == 0 {
		return "", nil
	}

	var b strings.Builder
	b.WriteString("\n\n### Active Workspace Peers\n")
	shown := 0
	const maxPeers = 8
	for _, sw := range sibSwarms {
		if shown >= maxPeers {
			break
		}
		shown++
		tag := ""
		if sw.IsolatedWorktree {
			tag = ", worktree"
		}
		if sw.Branch != "" {
			tag += ", branch=" + sw.Branch
		}
		var paths []string
		for _, l := range sw.Leases {
			if l.Mode == "write" || l.ReviewPin {
				paths = append(paths, l.Path)
			}
		}
		pathSummary := ""
		if len(paths) > 0 {
			if len(paths) > 5 {
				pathSummary = fmt.Sprintf(": %s (+%d more)", strings.Join(paths[:5], ", "), len(paths)-5)
			} else {
				pathSummary = ": " + strings.Join(paths, ", ")
			}
		}
		fmt.Fprintf(&b, "- **Swarm** `%s` (%q, tasks=%d%s)%s\n", sw.SwarmID, truncateWorkspaceText(sw.Title, 48), sw.ActiveTasks, tag, pathSummary)
	}
	for _, s := range rep.Solos {
		if shown >= maxPeers {
			break
		}
		shown++
		lbl := s.SessionID
		if s.Label != "" {
			lbl += " (" + s.Label + ")"
		}
		claimed := sortedSoftClaimPaths(s.SoftClaims)
		if len(claimed) > 5 {
			claimed = append(claimed[:5], fmt.Sprintf("(+%d more)", len(claimed)-5))
		}
		if len(claimed) > 0 {
			fmt.Fprintf(&b, "- **Solo** `%s`: %s\n", lbl, strings.Join(claimed, ", "))
		} else {
			fmt.Fprintf(&b, "- **Solo** `%s` (active)\n", lbl)
		}
	}
	for _, rs := range rep.Remotes {
		if shown >= maxPeers {
			break
		}
		shown++
		host := nonEmpty(rs.HostLabel, rs.PeerPrefix)
		br := ""
		if rs.Branch != "" {
			br = ", branch=" + rs.Branch
		}
		paths := append(append([]string{}, rs.WritePaths...), rs.SoftPaths...)
		if len(paths) > 5 {
			paths = append(paths[:5], fmt.Sprintf("(+%d more)", len(paths)-5))
		}
		if len(paths) > 0 {
			fmt.Fprintf(&b, "- **Remote** `%s` (host=%s%s): %s\n", rs.FullSessionID, host, br, strings.Join(paths, ", "))
		} else {
			fmt.Fprintf(&b, "- **Remote** `%s` (host=%s%s)\n", rs.FullSessionID, host, br)
		}
	}
	totalPeers := len(sibSwarms) + len(rep.Solos) + len(rep.Remotes)
	if totalPeers > shown {
		fmt.Fprintf(&b, "- (+%d more peers; run `nex_workspace(action=\"status\")`)\n", totalPeers-shown)
	}
	b.WriteString("- Coordinate via `nex_workspace(action=\"status\"|\"message\"|\"note\"|\"read\")` — never revert or `git add -A` peer dirty files.")

	structured := map[string]any{
		"ws_key":       rep.WSKey,
		"unread_count": rep.UnreadCount,
		"swarms":       sibSwarms,
		"solos":        rep.Solos,
		"remotes":      rep.Remotes,
	}
	return b.String(), structured
}

func formatWorkspaceStatus(rep *swarm.WorkspaceStatusReport) string {
	if rep == nil {
		return "Workspace status unavailable."
	}
	var b strings.Builder
	fmt.Fprintf(&b, "## Workspace Status (`%s`)\n", rep.WSKey)
	fmt.Fprintf(&b, "- **Branch:** `%s` | **Head:** `%.12s` | **Version:** %d | **BusSeq:** #%d | **Unread:** %d\n",
		nonEmpty(rep.Branch, "-"), nonEmpty(rep.HeadSHA, "-"), rep.Version, rep.BusSeq, rep.UnreadCount)
	if rep.RepoFingerprint != "" {
		fmt.Fprintf(&b, "- **RepoFingerprint:** `%.24s`\n", rep.RepoFingerprint)
	}
	if len(rep.Swarms) > 0 {
		b.WriteString("\n### Local Swarms\n")
		for _, sw := range rep.Swarms {
			iso := ""
			if sw.IsolatedWorktree {
				iso = ", isolated_worktree"
			}
			fmt.Fprintf(&b, "- `%s` %q (branch=`%s`, active_tasks=%d, active_members=%d%s)\n",
				sw.SwarmID, sw.Title, nonEmpty(sw.Branch, "-"), sw.ActiveTasks, sw.ActiveMembers, iso)
			for _, l := range sw.Leases {
				pin := ""
				if l.ReviewPin {
					pin = ",review_pin"
				}
				fmt.Fprintf(&b, "  - [%s%s] `%s` (task=`%s`, @%s)\n", l.Mode, pin, l.Path, l.TaskName, l.Assignee)
			}
		}
	}
	if len(rep.Solos) > 0 {
		b.WriteString("\n### Solo Sessions\n")
		for _, s := range rep.Solos {
			lbl := s.SessionID
			if s.Label != "" {
				lbl += " (" + s.Label + ")"
			}
			claimed := sortedSoftClaimPaths(s.SoftClaims)
			fmt.Fprintf(&b, "- `%s`", lbl)
			if s.Goal != "" {
				fmt.Fprintf(&b, " — %s", s.Goal)
			}
			if len(claimed) > 0 {
				fmt.Fprintf(&b, " [soft: %s]", strings.Join(claimed, ", "))
			}
			b.WriteString("\n")
		}
	}
	if len(rep.Remotes) > 0 {
		b.WriteString("\n### Remote Comlink Peers\n")
		for _, rs := range rep.Remotes {
			fmt.Fprintf(&b, "- `%s` (host=%s, branch=`%s`)", rs.FullSessionID, nonEmpty(rs.HostLabel, rs.PeerPrefix), nonEmpty(rs.Branch, "-"))
			if len(rs.WritePaths) > 0 {
				fmt.Fprintf(&b, " [write: %s]", strings.Join(rs.WritePaths, ", "))
			}
			if len(rs.SoftPaths) > 0 {
				fmt.Fprintf(&b, " [soft: %s]", strings.Join(rs.SoftPaths, ", "))
			}
			b.WriteString("\n")
		}
	}
	if len(rep.DirtyFiles) > 0 {
		fmt.Fprintf(&b, "\n### Dirty Files (%d)\n", len(rep.DirtyFiles))
		limit := len(rep.DirtyFiles)
		if limit > 25 {
			limit = 25
		}
		for _, df := range rep.DirtyFiles[:limit] {
			scope := nonEmpty(df.Scope, "unattributed")
			if scope == "unattributed" && (len(df.Owners) == 0 || (len(df.Owners) == 1 && df.Owners[0] == "unattributed")) {
				fmt.Fprintf(&b, "- `%s` -> unattributed\n", df.Path)
			} else {
				fmt.Fprintf(&b, "- `%s` -> %s (%s)\n", df.Path, strings.Join(df.Owners, ", "), scope)
			}
		}
		if len(rep.DirtyFiles) > limit {
			fmt.Fprintf(&b, "- (+%d more dirty files)\n", len(rep.DirtyFiles)-limit)
		}
	}
	if len(rep.Notes) > 0 {
		fmt.Fprintf(&b, "\n### Workspace Notes (%d)\n", len(rep.Notes))
		for _, n := range rep.Notes {
			fmt.Fprintf(&b, "- **#%d** `%s` [%s/%s] %s: %s\n", n.Seq, n.ID, n.Intent, nonEmpty(n.Status, "open"), n.FromSession, nonEmpty(n.Title, truncateWorkspaceText(n.Body, 100)))
		}
	}
	if len(rep.PeerBlackboard) > 0 {
		fmt.Fprintf(&b, "\n### Peer Blackboard Entries (%d)\n", len(rep.PeerBlackboard))
		for _, en := range rep.PeerBlackboard {
			fmt.Fprintf(&b, "- `%s` [%s/%s · %s] @%s: %s\n", en.ID, en.Kind, nonEmpty(en.Domain, "-"), en.Status, en.Author, en.Title)
		}
	}
	return b.String()
}

func formatWorkspaceRead(res *swarm.WorkspaceReadResult) string {
	if res == nil {
		return "Workspace read unavailable."
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Workspace bus (`%s`, head=#%d, applied_since=#%d, next_since_seq=#%d, cursor_advanced=%t, returned=%d):\n",
		res.WSKey, res.HeadSeq, res.AppliedSince, res.NextSinceSeq, res.CursorAdvanced, len(res.Events))
	for _, ev := range res.Events {
		host := nonEmpty(ev.FromHost, "local")
		fmt.Fprintf(&b, "- **#%d** [%s/%s] `%s` (%s)", ev.Seq, ev.Kind, nonEmpty(ev.Intent, "fyi"), ev.FromSession, host)
		if ev.ToSession != "" {
			fmt.Fprintf(&b, " -> `%s`", ev.ToSession)
		}
		if len(ev.Paths) > 0 {
			fmt.Fprintf(&b, " [paths: %s]", strings.Join(ev.Paths, ", "))
		}
		if ev.Title != "" {
			fmt.Fprintf(&b, " **%s**:", ev.Title)
		} else {
			b.WriteString(":")
		}
		fmt.Fprintf(&b, " %s\n", ev.Body)
	}
	return b.String()
}

func workspacePathsArg(args map[string]any) []string {
	if ps := strSliceArg(args, "paths"); len(ps) > 0 {
		return ps
	}
	if p := strArg(args, "path"); p != "" {
		return []string{p}
	}
	return nil
}

func sortedSoftClaimPaths(claims map[string]swarm.SoftPathClaim) []string {
	if len(claims) == 0 {
		return nil
	}
	out := make([]string, 0, len(claims))
	for p := range claims {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

func truncateWorkspaceText(s string, max int) string {
	s = strings.TrimSpace(s)
	if max <= 0 || len(s) <= max {
		return s
	}
	if max <= 3 {
		return s[:max]
	}
	return s[:max-3] + "..."
}

func shortReceiptHash(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 12 {
		return s[:12]
	}
	return s
}

// BuildInitSwarmRequest validates and normalizes nex_swarm_init arguments into
// a swarm.InitSwarmRequest bound to callerConvID.
func BuildInitSwarmRequest(args map[string]any, callerConvID, callerRootConvID string) (swarm.InitSwarmRequest, error) {
	_ = callerRootConvID
	work := make(map[string]any, len(args))
	for k, v := range args {
		work[k] = v
	}
	if _, err := normalizeToolArgs("nex_swarm_init", work); err != nil {
		return swarm.InitSwarmRequest{}, err
	}
	placementPolicy, err := validatePlacementPolicyArg(strArg(work, "placement_policy"))
	if err != nil {
		return swarm.InitSwarmRequest{}, err
	}
	if placementPolicy != "" {
		work["placement_policy"] = placementPolicy
	}
	var (
		dynamicModelPolicy   *swarm.DynamicModelPolicy
		hasExplicitNestedPMT bool
		parentMidTaskComlink *bool
	)
	if rawDMP, hasDMP := work["dynamic_model_policy"]; hasDMP {
		if m, ok := rawDMP.(map[string]any); ok {
			_, hasExplicitNestedPMT = m["parent_mid_task_comlink_enabled"]
		}
		dynamicModelPolicy, err = parseDynamicModelPolicyArg(rawDMP)
		if err != nil {
			return swarm.InitSwarmRequest{}, err
		}
		delete(work, "dynamic_model_policy")
	}
	if rawPMT, hasPMT := work["parent_mid_task_comlink_enabled"]; hasPMT {
		delete(work, "parent_mid_task_comlink_enabled")
		if rawPMT != nil {
			b, ok := rawPMT.(bool)
			if !ok {
				return swarm.InitSwarmRequest{}, fmt.Errorf("parent_mid_task_comlink_enabled must be a boolean (got %T)", rawPMT)
			}
			if hasExplicitNestedPMT && dynamicModelPolicy != nil && dynamicModelPolicy.ParentMidTaskComlinkEnabled != b {
				return swarm.InitSwarmRequest{}, fmt.Errorf("conflicting parent_mid_task_comlink_enabled (%t) and dynamic_model_policy.parent_mid_task_comlink_enabled (%t)",
					b, dynamicModelPolicy.ParentMidTaskComlinkEnabled)
			}
			if dynamicModelPolicy != nil {
				dynamicModelPolicy.ParentMidTaskComlinkEnabled = b
			} else {
				parentMidTaskComlink = &b
			}
		}
	}
	var req swarm.InitSwarmRequest
	if err := remarshal(work, &req); err != nil {
		return swarm.InitSwarmRequest{}, err
	}
	req.DynamicModelPolicy = dynamicModelPolicy
	req.ParentMidTaskComlinkEnabled = parentMidTaskComlink
	if req.AutoPausePolicy != nil {
		if req.AutoPausePolicy.MaxFailedTasks < 0 {
			return swarm.InitSwarmRequest{}, fmt.Errorf("auto_pause_policy.max_failed_tasks must be >= 0 (got %d)", req.AutoPausePolicy.MaxFailedTasks)
		}
		r := req.AutoPausePolicy.MaxIssueRatio
		if math.IsNaN(r) || math.IsInf(r, 0) || r < 0 || r > 1.0 {
			return swarm.InitSwarmRequest{}, fmt.Errorf("auto_pause_policy.max_issue_ratio must be in [0.0, 1.0] (got %v)", r)
		}
	}
	req.PlacementPolicy = placementPolicy
	if strings.TrimSpace(req.GoalPurpose) == "" {
		req.GoalPurpose = strArg(work, "goal")
	}
	req.CoordinatorConvID = callerConvID
	return req, nil
}

func validatePlacementPolicyArg(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	if !IsValidMeshPlacementPolicy(trimmed) {
		return "", fmt.Errorf("invalid placement_policy %q (want %s, %s, %s, or %s)",
			trimmed, MeshPlacementAutoResource, MeshPlacementPreferMesh, MeshPlacementLocalOnly, MeshPlacementMeshOnly)
	}
	return swarm.NormalizePlacementPolicy(NormalizeMeshPlacementPolicy(trimmed)), nil
}

func parseDynamicModelPolicyArg(raw any) (*swarm.DynamicModelPolicy, error) {
	if raw == nil {
		return nil, nil
	}
	m, ok := raw.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("dynamic_model_policy must be an object (got %T)", raw)
	}
	pol := swarm.DefaultDynamicModelPolicy()
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v := m[k]
		switch k {
		case "mode":
			s, ok := v.(string)
			if !ok {
				return nil, fmt.Errorf("dynamic_model_policy.mode must be a string (got %T)", v)
			}
			mode := strings.ToLower(strings.TrimSpace(s))
			switch mode {
			case "":
				pol.Mode = swarm.DefaultTaperMode
			case swarm.TaperModeOff, swarm.TaperModeShadow, swarm.TaperModeAB, swarm.TaperModeActive:
				pol.Mode = mode
			default:
				return nil, fmt.Errorf("dynamic_model_policy.mode must be one of %s, %s, %s, or %s (got %q)",
					swarm.TaperModeOff, swarm.TaperModeShadow, swarm.TaperModeAB, swarm.TaperModeActive, s)
			}
		case "min_conf_thinking", "min_conf_model", "min_conf_escalate":
			f, err := parseStrictFiniteFloat(v)
			if err != nil {
				return nil, fmt.Errorf("dynamic_model_policy.%s: %w", k, err)
			}
			if f <= 0 || f > 1.0 {
				return nil, fmt.Errorf("dynamic_model_policy.%s must be in (0, 1] (got %v)", k, f)
			}
			switch k {
			case "min_conf_thinking":
				pol.MinConfThinking = f
			case "min_conf_model":
				pol.MinConfModel = f
			case "min_conf_escalate":
				pol.MinConfEscalate = f
			}
		case "min_model_calls_before_taper", "min_steps_before_taper",
			"check_interval_calls", "check_interval_steps",
			"switch_cooldown_sec", "max_switches_per_gen", "sync_decision_timeout_ms":
			n, err := parseStrictInt(v)
			if err != nil {
				return nil, fmt.Errorf("dynamic_model_policy.%s: %w", k, err)
			}
			if n < 1 {
				return nil, fmt.Errorf("dynamic_model_policy.%s must be >= 1 (got %d)", k, n)
			}
			switch k {
			case "min_model_calls_before_taper":
				pol.MinModelCallsBeforeTaper = n
			case "min_steps_before_taper":
				pol.MinStepsBeforeTaper = n
			case "check_interval_calls":
				pol.CheckIntervalCalls = n
			case "check_interval_steps":
				pol.CheckIntervalSteps = n
			case "switch_cooldown_sec":
				pol.SwitchCooldownSec = n
			case "max_switches_per_gen":
				pol.MaxSwitchesPerGen = n
			case "sync_decision_timeout_ms":
				pol.SyncDecisionTimeoutMs = n
			}
		case "treatment_pct":
			n, err := parseStrictInt(v)
			if err != nil {
				return nil, fmt.Errorf("dynamic_model_policy.treatment_pct: %w", err)
			}
			if n < 0 || n > 100 {
				return nil, fmt.Errorf("dynamic_model_policy.treatment_pct must be in [0, 100] (got %d)", n)
			}
			pol.TreatmentPct = n
		case "safe_step_gate", "start_routing_enabled", "graph_propagation_enabled", "allow_lite_tail", "parent_mid_task_comlink_enabled":
			b, ok := v.(bool)
			if !ok {
				return nil, fmt.Errorf("dynamic_model_policy.%s must be a boolean (got %T)", k, v)
			}
			switch k {
			case "safe_step_gate":
				pol.SafeStepGate = b
			case "start_routing_enabled":
				pol.StartRoutingEnabled = b
			case "graph_propagation_enabled":
				pol.GraphPropagationEnabled = b
			case "allow_lite_tail":
				pol.AllowLiteTail = b
			case "parent_mid_task_comlink_enabled":
				pol.ParentMidTaskComlinkEnabled = b
			}
		default:
			return nil, fmt.Errorf("dynamic_model_policy contains unknown field %q", k)
		}
	}
	return &pol, nil
}

func parseStrictFiniteFloat(raw any) (float64, error) {
	var f float64
	switch x := raw.(type) {
	case float64:
		f = x
	case float32:
		f = float64(x)
	case int:
		f = float64(x)
	case int8:
		f = float64(x)
	case int16:
		f = float64(x)
	case int32:
		f = float64(x)
	case int64:
		f = float64(x)
	case uint:
		f = float64(x)
	case uint8:
		f = float64(x)
	case uint16:
		f = float64(x)
	case uint32:
		f = float64(x)
	case uint64:
		f = float64(x)
	case json.Number:
		parsed, err := x.Float64()
		if err != nil {
			return 0, fmt.Errorf("must be a number (got %q)", x.String())
		}
		f = parsed
	default:
		return 0, fmt.Errorf("must be a number (got %T)", raw)
	}
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, fmt.Errorf("must be a finite number (got %v)", f)
	}
	return f, nil
}

func parseStrictInt(raw any) (int, error) {
	const maxInt = int64(^uint(0) >> 1)
	const minInt = -maxInt - 1
	switch x := raw.(type) {
	case int:
		return x, nil
	case int8:
		return int(x), nil
	case int16:
		return int(x), nil
	case int32:
		return int(x), nil
	case int64:
		if x < minInt || x > maxInt {
			return 0, fmt.Errorf("integer out of range (got %d)", x)
		}
		return int(x), nil
	case uint:
		if uint64(x) > uint64(maxInt) {
			return 0, fmt.Errorf("integer out of range (got %d)", x)
		}
		return int(x), nil
	case uint8:
		return int(x), nil
	case uint16:
		return int(x), nil
	case uint32:
		return int(x), nil
	case uint64:
		if x > uint64(maxInt) {
			return 0, fmt.Errorf("integer out of range (got %d)", x)
		}
		return int(x), nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) || x != math.Trunc(x) {
			return 0, fmt.Errorf("must be an integer (got %v)", x)
		}
		if x < float64(minInt) || x > float64(maxInt) {
			return 0, fmt.Errorf("integer out of range (got %v)", x)
		}
		return int(x), nil
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) {
			return 0, fmt.Errorf("must be an integer (got %v)", x)
		}
		if f < float64(minInt) || f > float64(maxInt) {
			return 0, fmt.Errorf("integer out of range (got %v)", x)
		}
		return int(f), nil
	case json.Number:
		if n, err := x.Int64(); err == nil {
			if n < minInt || n > maxInt {
				return 0, fmt.Errorf("integer out of range (got %d)", n)
			}
			return int(n), nil
		}
		if f, err := x.Float64(); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) && f == math.Trunc(f) && f >= float64(minInt) && f <= float64(maxInt) {
			return int(f), nil
		}
		return 0, fmt.Errorf("must be an integer (got %q)", x.String())
	default:
		return 0, fmt.Errorf("must be an integer (got %T)", raw)
	}
}

func validateNestedPlacementPolicies(args map[string]any, key string) error {
	raw, ok := args[key]
	if !ok || raw == nil {
		return nil
	}
	validateItem := func(idx int, m map[string]any) error {
		if m == nil {
			return nil
		}
		norm, err := validatePlacementPolicyArg(strArg(m, "placement_policy"))
		if err != nil {
			return fmt.Errorf("%s[%d]: %w", key, idx, err)
		}
		if norm != "" {
			m["placement_policy"] = norm
		}
		return nil
	}
	switch list := raw.(type) {
	case []any:
		for i, el := range list {
			if m, ok := el.(map[string]any); ok {
				if err := validateItem(i, m); err != nil {
					return err
				}
			}
		}
	case []map[string]any:
		for i, m := range list {
			if err := validateItem(i, m); err != nil {
				return err
			}
		}
	}
	return nil
}

func boolPtrArg(m map[string]any, key string) *bool {
	raw, ok := m[key]
	if !ok || raw == nil {
		return nil
	}
	if b, ok := raw.(bool); ok {
		return &b
	}
	return nil
}

func extractHeavyComputeItemPtrs(raw any) []*bool {
	switch list := raw.(type) {
	case []any:
		out := make([]*bool, len(list))
		for i, el := range list {
			if m, ok := el.(map[string]any); ok {
				out[i] = boolPtrArg(m, "heavy_compute")
			}
		}
		return out
	case []map[string]any:
		out := make([]*bool, len(list))
		for i, m := range list {
			out[i] = boolPtrArg(m, "heavy_compute")
		}
		return out
	default:
		return nil
	}
}

func formatBytesCompact(n uint64) string {
	if n == 0 {
		return "0B"
	}
	const gib = 1 << 30
	const mib = 1 << 20
	if n >= 10*gib {
		return fmt.Sprintf("%dG", (n+gib/2)/gib)
	}
	if n >= gib {
		return fmt.Sprintf("%.1fG", float64(n)/float64(gib))
	}
	if n >= mib {
		return fmt.Sprintf("%dM", (n+mib/2)/mib)
	}
	return fmt.Sprintf("%dK", (n+512)/1024)
}

func applyValidationErrorMetadata(res *CallResult, err error) {
	if res == nil || err == nil {
		return
	}
	var valErr *nex.ValidationError
	if !errors.As(err, &valErr) || valErr == nil {
		return
	}
	sentinelStr := ""
	if valErr.Sentinel != nil {
		sentinelStr = valErr.Sentinel.Error()
	}
	valMap := map[string]any{
		"sentinel": sentinelStr,
		"field":    valErr.Field,
		"actual":   valErr.Actual,
		"limit":    valErr.Limit,
		"reason":   valErr.Reason,
		"hint":     valErr.Hint,
	}
	switch existing := res.StructuredContent.(type) {
	case nil:
		res.StructuredContent = map[string]any{
			"error":            err.Error(),
			"validation_error": valMap,
		}
	case map[string]any:
		existing["validation_error"] = valMap
	default:
		if raw, mErr := json.Marshal(existing); mErr == nil {
			var merged map[string]any
			if json.Unmarshal(raw, &merged) == nil && merged != nil {
				merged["validation_error"] = valMap
				res.StructuredContent = merged
				break
			}
		}
		res.structuredExtra = map[string]any{"validation_error": valMap}
	}
	if hint := strings.TrimSpace(valErr.Hint); hint != "" && len(res.Content) > 0 {
		suffix := "\nRemediation hint: " + hint
		if !strings.Contains(res.Content[0].Text, suffix) {
			res.Content[0].Text += suffix
		}
	}
}

func localSlotTelemetryFromSnapshot(snap swarm.FederationPeersSnapshot) (localActive, localMax, localFree int) {
	v := reflect.ValueOf(snap)
	if f := v.FieldByName("LocalMaxWorkers"); f.IsValid() && f.Kind() == reflect.Int {
		localMax = int(f.Int())
	}
	if f := v.FieldByName("LocalActiveWorkers"); f.IsValid() && f.Kind() == reflect.Int {
		localActive = int(f.Int())
	}
	if f := v.FieldByName("LocalFreeSlots"); f.IsValid() && f.Kind() == reflect.Int {
		localFree = int(f.Int())
	}
	return localActive, localMax, localFree
}

func (e *Executor) dispatchFederationPeers(ctx context.Context, args map[string]any) (any, string, error) {
	q := swarm.FederationPeerQuery{
		TargetFamily:           strArg(args, "target_family"),
		TargetBucket:           strArg(args, "target_bucket"),
		PreferredRole:          strArg(args, "preferred_role"),
		PreferredHostKind:      normalizeHostKindArg(strArg(args, "preferred_host_kind")),
		RequiredHostKind:       normalizeHostKindArg(strArg(args, "required_host_kind")),
		RequireGitRef:          boolArg(args, "require_git_ref"),
		RequireOnline:          boolArg(args, "require_online"),
		RequireVerifiedProfile: boolArg(args, "require_verified_profile"),
		MinFreeSlots:           intArg(args, "min_free_slots"),
		IncludeOffline:         boolArg(args, "include_offline"),
		RefreshProfiles:        boolArg(args, "refresh_profiles"),
		Limit:                  intArg(args, "limit"),
	}
	forumEnabled := boolArg(args, "forum")
	var forumInput []byte
	requestedLimit := q.Limit
	if forumEnabled {
		if q.RefreshProfiles {
			return nil, "", errors.New("forum filtering cannot refresh profiles")
		}
		configPath := strings.TrimSpace(os.Getenv("NECTERE_FORUM_INPUT"))
		if configPath == "" {
			return nil, "", errors.New("forum filtering requires NECTERE_FORUM_INPUT")
		}
		var readErr error
		forumInput, readErr = os.ReadFile(configPath)
		if readErr != nil {
			return nil, "", fmt.Errorf("read NECTERE_FORUM_INPUT: %w", readErr)
		}
		q.RequireOnline = true
		q.IncludeOffline = false
		if q.MinFreeSlots < 1 {
			q.MinFreeSlots = 1
		}
		q.RefreshProfiles = false
		q.Limit = 256 // directory's maximum snapshot size; filter before caller limit
	}
	if staleSec := intArg(args, "max_staleness_sec"); staleSec > 0 {
		q.MaxStaleness = time.Duration(staleSec) * time.Second
	}
	snap, err := e.Swarms.ListFederationPeers(ctx, q)
	if err != nil {
		return nil, "", err
	}
	if forumEnabled {
		if len(snap.Peers) >= 256 {
			return nil, "", errors.New("forum filtering: peer snapshot reached the 256-peer directory limit; complete ranking is unavailable")
		}
		live := make(map[string]bool, len(snap.Peers))
		byNumber := make(map[string]swarm.FederationPeerInfo, len(snap.Peers))
		for _, peer := range snap.Peers {
			if peer.Eligible && peer.Online && peer.FreeSlots > 0 {
				live[peer.PeerNumber] = true
				byNumber[peer.PeerNumber] = peer
			}
		}
		numbers, filterErr := discovery.LiveCandidates(forumInput, live, time.Now())
		if filterErr != nil {
			return nil, "", fmt.Errorf("forum filtering: %w", filterErr)
		}
		if requestedLimit <= 0 {
			requestedLimit = 50
		}
		if requestedLimit > 256 {
			requestedLimit = 256
		}
		filtered := make([]swarm.FederationPeerInfo, 0, len(numbers))
		for _, number := range numbers {
			if peer, ok := byNumber[number]; ok {
				filtered = append(filtered, peer)
				if len(filtered) == requestedLimit {
					break
				}
			}
		}
		snap.Peers = filtered
		snap.Count = len(filtered)
		snap.EligibleCount = len(filtered)
	}
	if _, prefsErr := e.applyInlineUIPrefsPatch(args); prefsErr != nil {
		return nil, "", prefsErr
	}
	effPolicy := strings.TrimSpace(e.Swarms.DefaultPlacementPolicy())
	var b strings.Builder
	if !snap.Configured {
		b.WriteString("Comlink federation bridge is not configured on this daemon (0 peers).")
		if effPolicy != "" {
			fmt.Fprintf(&b, " mesh_placement_policy=%s", effPolicy)
		}
		return snap, b.String(), nil
	}
	remoteFree, remoteMax := 0, 0
	for _, p := range snap.Peers {
		remoteFree += p.FreeSlots
		remoteMax += p.MaxLocalWorkers
	}
	fmt.Fprintf(&b, "Comlink Federation Peers: %d/%d eligible (%d total) | remote_free=%d/%d",
		snap.EligibleCount, snap.Count, snap.Count, remoteFree, remoteMax)
	if localActive, localMax, localFree := localSlotTelemetryFromSnapshot(snap); localMax > 0 {
		fmt.Fprintf(&b, " local_free=%d/%d (%d busy)", localFree, localMax, localActive)
	}
	fmt.Fprintf(&b, " max_calls=%d dual_lane=%v outcomes_v1=%v",
		snap.MaxCalls, snap.DualLaneEnabled, snap.OutcomesNegotiated)
	if snap.HostLabel != "" {
		fmt.Fprintf(&b, " host_label=%q", snap.HostLabel)
	}
	if snap.SelfNumber != "" {
		shortSelf := snap.SelfNumber
		if len(shortSelf) > 16 {
			shortSelf = shortSelf[:16]
		}
		fmt.Fprintf(&b, " self=%s", shortSelf)
	}
	if effPolicy != "" {
		fmt.Fprintf(&b, " mesh_placement_policy=%s", effPolicy)
	}
	b.WriteString("\n")
	for _, p := range snap.Peers {
		shortID := strings.TrimSpace(p.PeerShortID)
		if shortID == "" {
			shortID = strings.TrimSpace(p.PeerNumber)
			if len(shortID) > 16 {
				shortID = shortID[:16]
			}
		}
		hostLabel := strings.TrimSpace(p.HostLabel)
		if hostLabel != "" {
			fmt.Fprintf(&b, "- %s (`%s`)", hostLabel, shortID)
		} else {
			fmt.Fprintf(&b, "- `%s`", shortID)
		}

		status := "ineligible"
		if p.Eligible {
			status = "eligible"
		} else if p.IneligibleReason != "" {
			status = "ineligible:" + p.IneligibleReason
		}
		fmt.Fprintf(&b, " state=%s (%s)", p.State, status)
		if !p.Eligible && p.IneligibleReason != "" {
			fmt.Fprintf(&b, " ineligible_reason=%s", p.IneligibleReason)
		}
		fmt.Fprintf(&b, " score=%d free_slots=%d/%d role=%s",
			p.Score, p.FreeSlots, p.MaxLocalWorkers, nonEmpty(p.RoleHint, "general"))

		if p.CPUCores > 0 || p.CPUIdlePct > 0 {
			if p.CPUCores > 0 {
				fmt.Fprintf(&b, " cpu=%dc", p.CPUCores)
			}
			fmt.Fprintf(&b, " idle=%d%%", p.CPUIdlePct)
		}
		if p.Load1mMilli > 0 {
			fmt.Fprintf(&b, " load=%.2f", float64(p.Load1mMilli)/1000.0)
		}
		if p.CPUPressureSomeAvg10Milli > 0 {
			fmt.Fprintf(&b, " psi=%.1f%%", float64(p.CPUPressureSomeAvg10Milli)/1000.0)
		}
		if p.MemAvailBytes > 0 || p.MemTotalBytes > 0 || p.SwapUsedBytes > 0 {
			if p.MemTotalBytes > 0 {
				fmt.Fprintf(&b, " ram=%s/%s", formatBytesCompact(p.MemAvailBytes), formatBytesCompact(p.MemTotalBytes))
			} else {
				fmt.Fprintf(&b, " ram=%s", formatBytesCompact(p.MemAvailBytes))
			}
			fmt.Fprintf(&b, " swap=%s", formatBytesCompact(p.SwapUsedBytes))
		}
		if p.DiskFreeBytes > 0 {
			fmt.Fprintf(&b, " disk=%s", formatBytesCompact(p.DiskFreeBytes))
		}
		if p.InboundMax > 0 || p.InboundActive > 0 {
			fmt.Fprintf(&b, " exec=%d/%d", p.InboundActive, p.InboundMax)
		}

		fmt.Fprintf(&b, " dual_lane_ready=%t dual_lane_active=%t accepts_self=%t",
			p.DualLaneReady, p.DualLaneActive, p.AcceptsSelf)
		if p.AllowedParent {
			b.WriteString(" allowed_parent=true")
		}
		if p.GoCacheWarm {
			b.WriteString(" gocache=warm")
		}
		if len(p.WarmRepoFingerprints) > 0 {
			fmt.Fprintf(&b, " warm_repos=%d", len(p.WarmRepoFingerprints))
		}
		if len(p.AvailableTools) > 0 {
			fmt.Fprintf(&b, " tools=[%s]", strings.Join(p.AvailableTools, ","))
		}
		if p.ProfileName != "" {
			fmt.Fprintf(&b, " profile=%q(verified=%v)", p.ProfileName, p.ProfileVerified)
		}
		if p.SupportsGitRefRemote {
			b.WriteString(" git_ref=true")
		}
		if p.RTTMs > 0 {
			fmt.Fprintf(&b, " rtt=%dms", p.RTTMs)
		}
		b.WriteString("\n")
	}
	return snap, b.String(), nil
}

// enforceExecBatchSwarmScope rejects any per-item swarm_id inside batch MCP
// argument arrays (reviews[], claims[], task_names[], digests[]) that attempts
// to escape the exec token's boundSwarmID.
func enforceExecBatchSwarmScope(args map[string]any, boundSwarmID string) error {
	for _, field := range []string{"reviews", "claims", "task_names", "digests"} {
		raw, ok := args[field]
		if !ok || raw == nil {
			continue
		}
		items, ok := raw.([]any)
		if !ok {
			continue
		}
		for i, item := range items {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if itemSwarm := strings.TrimSpace(strArg(m, "swarm_id")); itemSwarm != "" && itemSwarm != boundSwarmID {
				return fmt.Errorf("exec token scope mismatch: %s[%d].swarm_id=%q escapes bound swarm %q", field, i, itemSwarm, boundSwarmID)
			}
		}
	}
	return nil
}

func (e *Executor) dispatchExternalEffect(ctx context.Context, swarmID, callerConvID string, args map[string]any) (any, string, error) {
	if strings.TrimSpace(callerConvID) == "" {
		return nil, "", errors.New("caller_conv_id is required for nex_external_effect")
	}
	dryRun := boolArg(args, "dry_run")
	namespace := strArg(args, "namespace")
	effectType := strArg(args, "effect_type")
	effectiveNS := nonEmpty(namespace, effectType)
	effectID := strArg(args, "effect_id")
	accordGateID := strArg(args, "accord_gate_id")
	accordID := strArg(args, "accord_id")
	accordHead := strArg(args, "accord_head")
	winningOpt := strArg(args, "winning_option_id")
	winningCommit := strArg(args, "winning_commitment")
	idempotencyKey := strArg(args, "idempotency_key")
	target := strArg(args, "target")
	taskName := strArg(args, "task_name")
	evidence := strArg(args, "evidence")
	phaseFilter := strArg(args, "phase")

	action := strings.ToLower(strings.TrimSpace(strArg(args, "action")))
	if action == "" {
		if dryRun {
			action = swarm.EffectActionIntend
		} else if effectiveNS != "" || accordID != "" || winningCommit != "" || effectID != "" {
			action = swarm.EffectActionApply
		} else {
			return nil, "", errors.New("nex_external_effect requires action (intend | apply | status | list | reconcile)")
		}
	}

	var payloadRaw json.RawMessage
	if rawPayload, ok := args["payload"]; ok && rawPayload != nil {
		if s, isStr := rawPayload.(string); isStr {
			trimmed := strings.TrimSpace(s)
			if trimmed != "" {
				if json.Valid([]byte(trimmed)) {
					payloadRaw = json.RawMessage(trimmed)
				} else {
					b, err := json.Marshal(trimmed)
					if err != nil {
						return nil, "", err
					}
					payloadRaw = json.RawMessage(b)
				}
			}
		} else {
			b, err := json.Marshal(rawPayload)
			if err != nil {
				return nil, "", err
			}
			payloadRaw = json.RawMessage(b)
		}
	}

	enqueueReq := swarm.EnqueueExternalEffectRequest{
		SwarmID:           swarmID,
		CallerConvID:      callerConvID,
		EffectID:          effectID,
		Namespace:         effectiveNS,
		Action:            nonEmpty(effectType, action),
		AccordGateID:      accordGateID,
		AccordID:          accordID,
		AccordHead:        accordHead,
		WinningOptionID:   winningOpt,
		WinningCommitment: winningCommit,
		TaskName:          taskName,
		IdempotencyKey:    idempotencyKey,
		EffectType:        effectType,
		Target:            target,
		Payload:           payloadRaw,
		Evidence:          evidence,
		DryRun:            dryRun,
	}

	switch action {
	case swarm.EffectActionIntend:
		rec, err := e.Swarms.EnqueueExternalEffect(ctx, enqueueReq)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Intended external effect `%s` (namespace=`%s`, phase=`%s`, digest=`%s`, dry_run=`%t`).",
			rec.EffectID, rec.Namespace, rec.Phase, shortReceiptHash(rec.Digest), rec.DryRun)
		return rec, txt, nil

	case swarm.EffectActionApply:
		hasSpecExtras := len(payloadRaw) > 0 || accordGateID != "" || accordID != "" || idempotencyKey != "" || target != "" || evidence != ""
		if effectID != "" && !hasSpecExtras {
			existing, gErr := e.Swarms.GetExternalEffect(swarmID, callerConvID, effectID)
			if gErr == nil && existing != nil {
				if dryRun {
					txt := fmt.Sprintf("Dry-run external effect `%s` (namespace=`%s`, phase=`%s`, digest=`%s`).",
						existing.EffectID, existing.Namespace, existing.Phase, shortReceiptHash(existing.Digest))
					return existing, txt, nil
				}
				rec, err := e.Swarms.ApplyExternalEffect(ctx, swarm.ApplyExternalEffectRequest{
					SwarmID:      swarmID,
					CallerConvID: callerConvID,
					EffectID:     effectID,
					Namespace:    effectiveNS,
				})
				if err != nil {
					return rec, "", err
				}
				txt := fmt.Sprintf("Applied external effect `%s` (namespace=`%s`, phase=`%s`, attempts=%d, fence_gen=%d, receipt=`%s`).",
					rec.EffectID, rec.Namespace, rec.Phase, rec.Attempts, rec.FenceGeneration, shortReceiptHash(rec.ReceiptHash))
				return rec, txt, nil
			}
			if errors.Is(gErr, swarm.ErrExternalEffectUnauthorized) || effectiveNS == "" {
				return nil, "", gErr
			}
		}
		intended, err := e.Swarms.EnqueueExternalEffect(ctx, enqueueReq)
		if err != nil {
			return nil, "", err
		}
		if dryRun {
			txt := fmt.Sprintf("Dry-run external effect `%s` (namespace=`%s`, phase=`%s`, digest=`%s`).",
				intended.EffectID, intended.Namespace, intended.Phase, shortReceiptHash(intended.Digest))
			return intended, txt, nil
		}
		rec, err := e.Swarms.ApplyExternalEffect(ctx, swarm.ApplyExternalEffectRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			EffectID:     intended.EffectID,
			Namespace:    intended.Namespace,
		})
		if err != nil {
			return rec, "", err
		}
		txt := fmt.Sprintf("Applied external effect `%s` (namespace=`%s`, phase=`%s`, attempts=%d, fence_gen=%d, receipt=`%s`).",
			rec.EffectID, rec.Namespace, rec.Phase, rec.Attempts, rec.FenceGeneration, shortReceiptHash(rec.ReceiptHash))
		return rec, txt, nil

	case swarm.EffectActionStatus:
		if effectID == "" && idempotencyKey != "" && effectiveNS != "" {
			effectID = swarm.DeriveExternalEffectID(effectiveNS, "", idempotencyKey, "", target, "")
		}
		if effectID == "" {
			return nil, "", errors.New("effect_id is required for nex_external_effect action=\"status\"")
		}
		rec, err := e.Swarms.GetExternalEffect(swarmID, callerConvID, effectID)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("External effect `%s`: phase=`%s` (adapter=`%s`, namespace=`%s`, attempts=%d, confirmed=`%t`, fence_gen=%d, digest=`%s`)",
			rec.EffectID, rec.Phase, rec.AdapterPhase, rec.Namespace, rec.Attempts, rec.Confirmed, rec.FenceGeneration, shortReceiptHash(rec.Digest))
		if rec.QuarantineReason != "" {
			txt += fmt.Sprintf(" [quarantined: %s]", rec.QuarantineReason)
		}
		return rec, txt, nil

	case swarm.EffectActionList:
		recs, err := e.Swarms.ListExternalEffects(swarmID, callerConvID, effectiveNS, phaseFilter)
		if err != nil {
			return nil, "", err
		}
		var b strings.Builder
		fmt.Fprintf(&b, "External effects for `%s` (**%d** record(s)):\n", swarmID, len(recs))
		for _, r := range recs {
			fmt.Fprintf(&b, "- `%s` [%s] phase=`%s` attempts=%d confirmed=%t fence_gen=%d digest=`%s`",
				r.EffectID, r.Namespace, r.Phase, r.Attempts, r.Confirmed, r.FenceGeneration, shortReceiptHash(r.Digest))
			if r.QuarantineReason != "" {
				fmt.Fprintf(&b, " (quarantined: %s)", r.QuarantineReason)
			}
			b.WriteString("\n")
		}
		return map[string]any{"count": len(recs), "effects": recs}, b.String(), nil

	case swarm.EffectActionReconcile:
		reconcileNS := nonEmpty(effectiveNS, "*")
		if _, err := e.Swarms.AuthorizeExternalEffectCaller(swarmID, callerConvID, swarm.EffectActionReconcile, reconcileNS); err != nil {
			return nil, "", err
		}
		var (
			rep *swarm.ReconcileEffectsReport
			err error
		)
		if effectiveNS != "" {
			rep, err = e.Swarms.ReconcilePendingEffectsForNamespace(ctx, swarmID, effectiveNS)
		} else {
			rep, err = e.Swarms.ReconcilePendingEffects(ctx, swarmID)
		}
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Reconciled pending effects for `%s` (fence_gen=%d, checked=%d, confirmed=%d, replayed=%d, quarantined=%d).",
			rep.SwarmID, rep.FenceGeneration, rep.Checked, rep.Confirmed, rep.Replayed, rep.Quarantined)
		return rep, txt, nil

	default:
		return nil, "", fmt.Errorf("unsupported nex_external_effect action %q (want intend, apply, status, list, or reconcile)", action)
	}
}

func (e *Executor) swarmTotalTokens(snap *swarm.SwarmSnapshot) uint64 {
	if e == nil || e.Swarms == nil || snap == nil {
		return 0
	}
	tracker := e.Swarms.UsageTracker()
	if tracker == nil {
		return 0
	}
	var best uint64
	cacheKey := "swarm:" + snap.SwarmID + ":" + snap.Status
	if rep, hit := tracker.GetCachedReport(cacheKey + ":tree"); hit {
		best = uint64(max(rep.Total.InputTokens, int64(0))) + uint64(max(rep.Total.OutputTokens, int64(0)))
	} else if rep, hit := tracker.GetCachedReport(cacheKey); hit {
		best = uint64(max(rep.Total.InputTokens, int64(0))) + uint64(max(rep.Total.OutputTokens, int64(0)))
	}
	seenSwarms := map[string]bool{snap.SwarmID: true}
	var convIDs []string
	collect := func(s *swarm.SwarmSnapshot) {
		if s == nil {
			return
		}
		if s.CoordinatorConvID != "" {
			convIDs = append(convIDs, s.CoordinatorConvID)
		}
		if s.SupervisorConvID != "" {
			convIDs = append(convIDs, s.SupervisorConvID)
		}
		for _, m := range s.Members {
			if m != nil && m.ConversationID != "" {
				convIDs = append(convIDs, m.ConversationID)
			}
		}
	}
	collect(snap)
	if snap.Lineage != nil {
		queue := append([]string(nil), snap.Lineage.ChildSwarmIDs...)
		for len(queue) > 0 {
			cid := queue[0]
			queue = queue[1:]
			if cid == "" || seenSwarms[cid] {
				continue
			}
			seenSwarms[cid] = true
			if child, ok := e.Swarms.GetSwarm(cid); ok && child != nil {
				collect(child)
				if child.Lineage != nil {
					queue = append(queue, child.Lineage.ChildSwarmIDs...)
				}
			}
		}
	}
	if live := tracker.TotalTokensForConvs(convIDs); live > best {
		best = live
	}
	return best
}

func (e *Executor) remoteControlBridge() swarm.RemoteControlBridge {
	if e == nil || e.Swarms == nil {
		return nil
	}
	return e.Swarms.RemoteControlBridge()
}

func (e *Executor) resolveRemoteAttachment(callerConvID, explicitSwarmID, toolName, action, taskName, gateID string) (swarm.RemoteAttachment, bool) {
	if e == nil || e.Swarms == nil {
		return swarm.RemoteAttachment{}, false
	}
	switch toolName {
	case "nex_swarm_init", "nex_swarm_join", "nex_decision_eval", "nex_federation_peers", "nex_workspace", "nex_verify_run", DashboardLinkTool:
		return swarm.RemoteAttachment{}, false
	}
	store, err := e.Swarms.RemoteAttachmentStore()
	if err != nil || store == nil {
		return swarm.RemoteAttachment{}, false
	}
	if explicitSwarmID != "" {
		if _, localExists := e.Swarms.GetSwarm(explicitSwarmID); localExists {
			return swarm.RemoteAttachment{}, false
		}
		if callerConvID != "" {
			if att, ok := store.Get(callerConvID, explicitSwarmID); ok {
				return att, true
			}
			for _, att := range store.ListByConv(callerConvID) {
				if att.RemoteSwarmID == explicitSwarmID || att.SwarmID == explicitSwarmID {
					return att, true
				}
			}
		}
		if e.AllowUnverified && callerConvID == "" {
			var match swarm.RemoteAttachment
			hits := 0
			for _, att := range store.List() {
				if att.SwarmID == explicitSwarmID || att.RemoteSwarmID == explicitSwarmID {
					match = att
					hits++
				}
			}
			if hits == 1 {
				return match, true
			}
		}
		return swarm.RemoteAttachment{}, false
	}
	if callerConvID == "" {
		return swarm.RemoteAttachment{}, false
	}
	if _, localErr := e.Swarms.ResolveTargetSwarm(callerConvID, "", toolName, action, taskName, gateID); localErr == nil {
		return swarm.RemoteAttachment{}, false
	}
	atts := store.ListByConv(callerConvID)
	if len(atts) == 1 {
		if _, localExists := e.Swarms.GetSwarm(atts[0].SwarmID); !localExists {
			return atts[0], true
		}
	}
	return swarm.RemoteAttachment{}, false
}

func (e *Executor) tryProxyRemoteSwarmCall(ctx context.Context, name, callerConvID string, args map[string]any) (CallResult, bool) {
	att, attached := e.resolveRemoteAttachment(
		callerConvID,
		strArg(args, "swarm_id"),
		name,
		strArg(args, "action"),
		strArg(args, "task_name"),
		strArg(args, "gate_id"),
	)
	if !attached {
		return CallResult{}, false
	}
	bridge := e.remoteControlBridge()
	if bridge == nil {
		return errResult(swarm.ErrRemoteControlUnavailable), true
	}
	remoteSwarmID := nonEmpty(strings.TrimSpace(att.RemoteSwarmID), strings.TrimSpace(att.SwarmID))
	paramsMap := make(map[string]any, len(args)+1)
	for k, v := range args {
		if !strings.HasPrefix(k, "_caller_") {
			paramsMap[k] = v
		}
	}
	paramsMap["swarm_id"] = remoteSwarmID
	rawParams, err := json.Marshal(paramsMap)
	if err != nil {
		return errResult(fmt.Errorf("marshal remote swarm RPC params: %w", err)), true
	}
	rpcRes, err := bridge.CallRemoteSwarmRPC(ctx, att.Peer, swarm.RemoteSwarmRPCRequest{
		SwarmID:      remoteSwarmID,
		Method:       name,
		MemberName:   att.MemberName,
		ConvID:       callerConvID,
		SessionToken: att.SessionToken,
		Params:       rawParams,
	})
	if err != nil {
		return errResult(err), true
	}
	if !rpcRes.OK {
		return errResult(errors.New(nonEmpty(rpcRes.Error, "remote swarm RPC failed"))), true
	}
	if len(rpcRes.Result) == 0 {
		return CallResult{
			Content: []ContentBlock{{Type: "text", Text: fmt.Sprintf("Proxied `%s` to remote swarm `%s` via peer `%s` (ok).", name, remoteSwarmID, att.Peer)}},
		}, true
	}
	var decoded any
	if uErr := json.Unmarshal(rpcRes.Result, &decoded); uErr != nil {
		return CallResult{
			Content:           []ContentBlock{{Type: "text", Text: string(rpcRes.Result)}},
			StructuredContent: string(rpcRes.Result),
		}, true
	}
	if m, ok := decoded.(map[string]any); ok {
		if _, hasContent := m["content"]; hasContent {
			var parsed CallResult
			if cErr := json.Unmarshal(rpcRes.Result, &parsed); cErr == nil && len(parsed.Content) > 0 {
				return parsed, true
			}
		}
	}
	return CallResult{
		Content:           []ContentBlock{{Type: "text", Text: string(rpcRes.Result)}},
		StructuredContent: decoded,
	}, true
}

func (e *Executor) dispatchRemoteSwarmInit(ctx context.Context, hostPeer, callerConvID string, req swarm.InitSwarmRequest) (any, string, error) {
	bridge := e.remoteControlBridge()
	if bridge == nil {
		return nil, "", swarm.ErrRemoteControlUnavailable
	}
	initRes, err := bridge.InitRemoteSwarm(ctx, hostPeer, swarm.RemoteSwarmInitRequest{
		InitRequest: req,
		LocalConvID: callerConvID,
		HostKind:    e.effectiveHost(),
	})
	if err != nil {
		return nil, "", err
	}
	store, err := e.Swarms.RemoteAttachmentStore()
	if err != nil {
		return nil, "", fmt.Errorf("open remote attachment store: %w", err)
	}
	localConv := nonEmpty(callerConvID, nonEmpty(initRes.CoordinatorID, "coord-"+initRes.SwarmID))
	att := swarm.RemoteAttachment{
		LocalConvID:   localConv,
		SwarmID:       initRes.SwarmID,
		Peer:          hostPeer,
		RemoteSwarmID: initRes.SwarmID,
		MemberName:    swarm.RoleCoordinator,
		Role:          swarm.RoleCoordinator,
		SessionToken:  initRes.SessionToken,
		HostKind:      nonEmpty(initRes.HostKind, e.effectiveHost()),
	}
	if err := store.Set(att); err != nil {
		return nil, "", fmt.Errorf("persist remote swarm attachment: %w", err)
	}
	out := map[string]any{
		"swarm_id":       initRes.SwarmID,
		"peer":           hostPeer,
		"coordinator_id": initRes.CoordinatorID,
		"host_kind":      att.HostKind,
		"attached":       true,
	}
	if initRes.Summary != nil {
		out["summary"] = initRes.Summary
	}
	txt := fmt.Sprintf("Initialized remote Nexum Swarm `%s` on peer `%s` (host_kind=`%s`, coordinator=`%s`, attached=`%s`).",
		initRes.SwarmID, hostPeer, nonEmpty(att.HostKind, "unknown"), nonEmpty(initRes.CoordinatorID, "remote"), localConv)
	return out, txt, nil
}

func (e *Executor) dispatchSwarmJoin(ctx context.Context, callerConvID string, args map[string]any) (any, string, error) {
	action := strings.ToLower(nonEmpty(strArg(args, "action"), "list"))
	peer := strArg(args, "peer")
	targetSwarmID := strArg(args, "swarm_id")
	switch action {
	case "list":
		if peer == "" {
			return nil, "", errors.New("peer is required for nex_swarm_join action=\"list\"")
		}
		bridge := e.remoteControlBridge()
		if bridge == nil {
			return nil, "", swarm.ErrRemoteControlUnavailable
		}
		res, err := bridge.ListRemoteSwarms(ctx, peer, swarm.RemoteSwarmListRequest{
			StatusFilter:  strArg(args, "status_filter"),
			ParentSwarmID: nonEmpty(strArg(args, "parent_swarm_id"), targetSwarmID),
			ActiveOnly:    boolArg(args, "active_only"),
			Limit:         intArg(args, "limit"),
		})
		if err != nil {
			return nil, "", err
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Remote swarms on peer `%s` (host_kind=`%s`, **%d** found):\n", nonEmpty(res.Peer, peer), nonEmpty(res.HostKind, "unknown"), len(res.Swarms))
		for _, s := range res.Swarms {
			fmt.Fprintf(&b, "- `%s` status=`%s` title=%q tasks=%d members=%d\n", s.SwarmID, s.Status, s.Title, s.TaskCount, s.MemberCount)
		}
		return res, b.String(), nil

	case "join":
		if peer == "" {
			return nil, "", errors.New("peer is required for nex_swarm_join action=\"join\"")
		}
		if targetSwarmID == "" {
			return nil, "", errors.New("swarm_id is required for nex_swarm_join action=\"join\"")
		}
		bridge := e.remoteControlBridge()
		if bridge == nil {
			return nil, "", swarm.ErrRemoteControlUnavailable
		}
		role := strings.ToLower(nonEmpty(strArg(args, "role"), swarm.RoleWorker))
		hostKind := swarm.NormalizeHostKind(nonEmpty(strArg(args, "host_kind"), e.effectiveHost()))
		provFam := swarm.NormalizeProviderFamily(strArg(args, "provider_family"))
		memberName := strings.TrimSpace(strArg(args, "name"))
		if memberName == "" {
			memberName = "ext-" + nonEmpty(hostKind, role)
		}
		capTags := strSliceArg(args, "capability_tags")
		if provFam != "" {
			tag := "provider_family:" + provFam
			found := false
			for _, ct := range capTags {
				if ct == tag {
					found = true
					break
				}
			}
			if !found {
				capTags = append(capTags, tag)
			}
		}
		joinRes, err := bridge.JoinRemoteSwarm(ctx, peer, swarm.JoinExternalMemberRequest{
			SwarmID:        targetSwarmID,
			MemberName:     memberName,
			Role:           role,
			Model:          strArg(args, "model"),
			CapabilityTags: capTags,
			Brief:          strArg(args, "brief"),
			Peer:           peer,
			HostKind:       hostKind,
			RemoteConvID:   callerConvID,
		})
		if err != nil {
			return nil, "", err
		}
		store, sErr := e.Swarms.RemoteAttachmentStore()
		if sErr != nil {
			return nil, "", fmt.Errorf("open remote attachment store: %w", sErr)
		}
		enrolledName := memberName
		enrolledRole := role
		if joinRes.Member != nil {
			enrolledName = nonEmpty(joinRes.Member.Name, enrolledName)
			enrolledRole = nonEmpty(joinRes.Member.Role, enrolledRole)
		}
		localConv := nonEmpty(callerConvID, joinRes.ConvID)
		resolvedSID := nonEmpty(joinRes.SwarmID, targetSwarmID)
		att := swarm.RemoteAttachment{
			LocalConvID:   localConv,
			SwarmID:       resolvedSID,
			Peer:          peer,
			RemoteSwarmID: resolvedSID,
			MemberName:    enrolledName,
			Role:          enrolledRole,
			SessionToken:  joinRes.SessionToken,
			HostKind:      nonEmpty(joinRes.HostKind, hostKind),
		}
		if err := store.Set(att); err != nil {
			return nil, "", fmt.Errorf("persist remote attachment: %w", err)
		}
		out := map[string]any{
			"swarm_id":        resolvedSID,
			"peer":            peer,
			"member_name":     enrolledName,
			"role":            enrolledRole,
			"conv_id":         joinRes.ConvID,
			"public_id":       joinRes.PublicID,
			"host_kind":       att.HostKind,
			"provider_family": provFam,
			"attached":        true,
			"joined_at":       joinRes.JoinedAt,
		}
		if joinRes.Member != nil {
			out["member"] = joinRes.Member
		}
		txt := fmt.Sprintf("Joined remote swarm `%s` on peer `%s` as **@%s** (role=%s, host_kind=`%s`, conv=`%s`).",
			resolvedSID, peer, enrolledName, enrolledRole, nonEmpty(att.HostKind, "unknown"), joinRes.ConvID)
		return out, txt, nil

	case "leave":
		if targetSwarmID == "" {
			return nil, "", errors.New("swarm_id is required for nex_swarm_join action=\"leave\"")
		}
		store, err := e.Swarms.RemoteAttachmentStore()
		if err != nil {
			return nil, "", err
		}
		convKey := callerConvID
		if convKey == "" {
			if e.AllowUnverified {
				for _, att := range store.List() {
					if att.SwarmID == targetSwarmID || att.RemoteSwarmID == targetSwarmID {
						convKey = att.LocalConvID
						break
					}
				}
			}
		}
		if convKey == "" {
			return nil, "", errors.New("caller_conv_id is required to detach remote swarm attachment")
		}
		if err := store.Delete(convKey, targetSwarmID); err != nil {
			return nil, "", err
		}
		out := map[string]any{
			"swarm_id":      targetSwarmID,
			"local_conv_id": convKey,
			"detached":      true,
		}
		return out, fmt.Sprintf("Detached `%s` from remote swarm `%s`.", convKey, targetSwarmID), nil

	default:
		return nil, "", fmt.Errorf("unsupported nex_swarm_join action %q (want list, join, or leave)", action)
	}
}

func (e *Executor) dispatchDecisionEval(ctx context.Context, swarmID, callerConvID string, args map[string]any) (any, string, error) {
	if e == nil || e.Swarms == nil {
		return nil, "", errors.New("swarm manager unavailable")
	}
	var req swarm.DecisionEvalRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	prompt := strings.TrimSpace(strArg(args, "prompt"))
	ctxText := strings.TrimSpace(strArg(args, "context"))
	if swarmID == "" && callerConvID != "" {
		if resolved, err := e.Swarms.ResolveTargetSwarm(callerConvID, "", "nex_decision_eval", "", req.TaskName, ""); err == nil {
			swarmID = resolved
		}
	}
	req.SwarmID = nonEmpty(strings.TrimSpace(req.SwarmID), swarmID)
	combinedInput := nonEmpty(prompt, strings.TrimSpace(req.Input))
	if ctxText != "" {
		if combinedInput == "" {
			combinedInput = ctxText
		} else {
			combinedInput += "\n\ncontext:\n" + ctxText
		}
	}
	req.Input = combinedInput

	if req.Spec == nil && len(req.Questions) == 0 && combinedInput != "" {
		hookLow := strings.ToLower(strings.TrimSpace(req.Hook))
		switch hookLow {
		case decisions.HookCostRouter:
			spec := decisions.BuildCostRouterPrompt(decisions.CostRouterInput{
				TaskName:       req.TaskName,
				Purpose:        nonEmpty(prompt, combinedInput),
				ContextSummary: ctxText,
			})
			if req.Model != "" {
				spec.Request.Model = req.Model
			}
			req.Spec = &spec
		case decisions.HookDAGReflex:
			spec := decisions.BuildDAGReflexPrompt(decisions.DAGReflexInput{
				RunID:        req.SwarmID,
				NodeID:       req.TaskName,
				NodeName:     req.TaskName,
				ErrorMessage: nonEmpty(prompt, combinedInput),
				TaskSummary:  ctxText,
			})
			if req.Model != "" {
				spec.Request.Model = req.Model
			}
			req.Spec = &spec
		case decisions.HookDissentTriage:
			spec := decisions.BuildDissentTriagePrompt(decisions.DissentTriageInput{
				SwarmID:       req.SwarmID,
				TaskName:      req.TaskName,
				Assessment:    nonEmpty(prompt, combinedInput),
				ReportSummary: ctxText,
			})
			if req.Model != "" {
				spec.Request.Model = req.Model
			}
			req.Spec = &spec
		default:
			instr := nonEmpty(prompt, "Evaluate this decision request.")
			req.Questions = map[string]decisions.Question{
				"decision": {
					Instructions: []decisions.Content{decisions.NewTextContent(instr)},
					Noul: &decisions.NoulQuestion{
						Criteria: &decisions.NoulCriteria{
							TrueDescription:  "Yes / approve / actionable given the prompt and context.",
							FalseDescription: "No / reject / non-actionable given the prompt and context.",
						},
					},
				},
			}
			if req.PrimaryQID == "" {
				req.PrimaryQID = "decision"
			}
		}
	}

	res, err := e.Swarms.EvaluateDecision(ctx, req)
	if err != nil {
		return nil, "", err
	}
	txt := fmt.Sprintf("Decision eval `hook=%s` source=`%s` ok=`%t`", nonEmpty(res.Hook, req.Hook), res.Source, res.OK)
	if res.PredictedLabel != "" {
		txt += fmt.Sprintf(" prediction=`%s` (conf=%.2f)", res.PredictedLabel, res.Confidence)
	}
	if res.Peer != "" {
		txt += fmt.Sprintf(" peer=`%s`", res.Peer)
	}
	if res.Error != "" {
		txt += fmt.Sprintf(" note=%q", res.Error)
	}
	return res, txt, nil
}
