package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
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
	ExecAuth               *execauth.Issuer                                                       // optional NC-2 Style #3 token issuer (falls back to Swarms.ExecAuthIssuer() or HMACKey/Token)
	CursorTickets          *CursorTicketStore                                                     // optional bounded-LRU 30s single-use hook ticket store (lazily created when nil)
	AllowUnverified        bool                                                                   // test-only override when hooks aren't attached
	ComputeConfigPath      string                                                                 // optional path to NECTERE_COMPUTE_CONFIG for local nex_compute dispatch
	ComputeClient          ComputeClient                                                          // optional local-only compute.sock adapter injected by dag-runner
	ContextResolver        func(ctx context.Context, rawURI string) (ContextURIResolution, error) // optional read-only context URI resolver injected by dag-runner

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

// HasWorkspaceURIs reports whether args contains a non-empty workspace_uris
// value (at least one non-blank string entry). Missing, nil, empty slices, and
// all-blank entries are treated as absent so schema defaults (e.g. [], null,
// [""]) do not suppress trusted header or hook-ticket workspace injection.
func HasWorkspaceURIs(args map[string]any) bool {
	if len(args) == 0 {
		return false
	}
	raw, exists := args["workspace_uris"]
	if !exists || raw == nil {
		return false
	}
	switch xs := raw.(type) {
	case []string:
		for _, s := range xs {
			if strings.TrimSpace(s) != "" {
				return true
			}
		}
		return false
	case []any:
		for _, x := range xs {
			if s, ok := x.(string); ok && strings.TrimSpace(s) != "" {
				return true
			}
		}
		return false
	case string:
		return strings.TrimSpace(xs) != ""
	default:
		return true
	}
}

func isASCIIAlpha(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z')
}

func isWindowsDrivePath(s string) bool {
	return len(s) >= 2 && isASCIIAlpha(s[0]) && s[1] == ':' && (len(s) == 2 || s[2] == '\\' || s[2] == '/')
}

// escapeFileURIPath percent-encodes characters that break RFC 8089 / net/url
// parsing ('%', '#', '?', and ASCII control bytes) while keeping literal spaces
// and UTF-8 bytes intact for round-trip compatibility with downstream POSIX
// consumers that strip "file://" directly as well as url.Parse consumers.
func escapeFileURIPath(p string) string {
	const hexDigits = "0123456789ABCDEF"
	needsEscape := false
	for i := 0; i < len(p); i++ {
		b := p[i]
		if b == '%' || b == '#' || b == '?' || b < 0x20 || b == 0x7f {
			needsEscape = true
			break
		}
	}
	if !needsEscape {
		return p
	}
	var b strings.Builder
	b.Grow(len(p) + 8)
	for i := 0; i < len(p); i++ {
		c := p[i]
		if c == '%' || c == '#' || c == '?' || c < 0x20 || c == 0x7f {
			b.WriteByte('%')
			b.WriteByte(hexDigits[c>>4])
			b.WriteByte(hexDigits[c&0x0f])
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}

// PathToFileURI converts a local filesystem path (POSIX, Windows drive path,
// or Windows UNC path) into a file:// URI compatible with both net/url.Parse
// and downstream workspace URI normalization. Existing valid file:// URIs are
// preserved without double-escaping; malformed two-slash Windows drive URIs
// (file://C:/...) are repaired to file:///C:/....
func PathToFileURI(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if len(s) >= 7 && strings.EqualFold(s[:7], "file://") {
		rest := s[7:]
		if isWindowsDrivePath(rest) {
			slash := strings.ReplaceAll(rest, "\\", "/")
			if len(slash) == 2 {
				slash += "/"
			}
			return "file:///" + escapeFileURIPath(slash)
		}
		return s
	}
	// Windows UNC path: \\server\share\path -> file://server/share/path.
	if strings.HasPrefix(s, `\\`) && len(s) > 2 && s[2] != '\\' && s[2] != '/' {
		slash := strings.ReplaceAll(s[2:], "\\", "/")
		host, rest, hasPath := strings.Cut(slash, "/")
		if host != "" {
			if hasPath {
				return "file://" + host + "/" + escapeFileURIPath(rest)
			}
			return "file://" + host
		}
	}
	// Windows drive path: C:\repo or C:/repo -> file:///C:/repo.
	if isWindowsDrivePath(s) {
		slash := strings.ReplaceAll(s, "\\", "/")
		if len(slash) == 2 {
			slash += "/"
		}
		return "file:///" + escapeFileURIPath(slash)
	}
	// POSIX absolute path: /repo -> file:///repo.
	if strings.HasPrefix(s, "/") {
		return "file://" + escapeFileURIPath(s)
	}
	return "file:///" + escapeFileURIPath(s)
}

func maybeAttachTicketWorkspaceURIs(toolName string, args map[string]any, wsPaths []string) {
	if (toolName != "nex_swarm_init" && toolName != "nex_workspace") || len(wsPaths) == 0 || args == nil {
		return
	}
	if HasWorkspaceURIs(args) {
		return
	}
	uris := make([]string, 0, len(wsPaths))
	for _, p := range wsPaths {
		if uri := PathToFileURI(p); uri != "" {
			uris = append(uris, uri)
		}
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
	args := make(map[string]any, len(rawArgs))
	for k, v := range rawArgs {
		args[k] = v
	}
	return e.executeArgs(ctx, toolName, args)
}

// ExecuteRaw preserves signed strict V3 wire payloads (threshold_partial,
// threshold_public_bundle, streaming_report, handoff_v3, protocol_v3,
// accord_bundle, evidence_bundle) as untouched json.RawMessage bytes and decodes
// non-signed arguments with json.Decoder.UseNumber before validation.
func (e *Executor) ExecuteRaw(ctx context.Context, toolName string, rawArgs map[string]json.RawMessage) (res CallResult) {
	args, err := decodeRawMCPArgs(rawArgs)
	if err != nil {
		name := NormalizeToolName(toolName)
		start := time.Now()
		metricTool := telemetryToolName(name)
		res = errResult(err)
		txt := firstTextBlock(res.Content)
		errClass := telemetry.ClassifyMCPError(errors.New(txt))
		if !hasRecoveryMetadata(&res) && txt != "" {
			applyRecoveryErrorMetadata(&res, name, args, errors.New(strings.TrimPrefix(txt, "Error: ")))
		}
		telemetry.Default().MCP.ObserveCallClass(metricTool, time.Since(start), errClass)
		return res
	}
	return e.executeArgs(ctx, toolName, args)
}

func decodeRawMCPArgs(rawArgs map[string]json.RawMessage) (map[string]any, error) {
	if len(rawArgs) == 0 {
		return map[string]any{}, nil
	}
	out := make(map[string]any, len(rawArgs))
	for k, rawVal := range rawArgs {
		trimmed := bytes.TrimSpace(rawVal)
		canonical := camelOrPascalToSnake(strings.TrimSpace(k))
		if isSignedStrictWireArgKey(canonical) {
			if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
				continue
			}
			out[k] = json.RawMessage(bytes.Clone(rawVal))
			continue
		}
		if len(trimmed) == 0 {
			continue
		}
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		var v any
		if err := dec.Decode(&v); err != nil {
			return out, fmt.Errorf("invalid JSON for argument %q: %w", k, err)
		}
		var extra any
		if err := dec.Decode(&extra); err != io.EOF {
			return out, fmt.Errorf("unexpected trailing JSON token for argument %q", k)
		}
		out[k] = v
	}
	return out, nil
}

func (e *Executor) executeArgs(ctx context.Context, toolName string, args map[string]any) (res CallResult) {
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
			txt := firstTextBlock(res.Content)
			errClass = telemetry.ClassifyMCPError(errors.New(txt))
			if !hasRecoveryMetadata(&res) && txt != "" {
				applyRecoveryErrorMetadata(&res, name, args, errors.New(strings.TrimPrefix(txt, "Error: ")))
			}
		}
		telemetry.Default().MCP.ObserveCallClass(metricTool, time.Since(start), errClass)
	}()
	origCallerConv, hasOrigConv := args[CallerConvField]
	origCallerStep, hasOrigStep := args[CallerStepField]
	origCallerSig, hasOrigSig := args[CallerSigField]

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
		if claims.Role == swarm.FariTaskRole {
			return e.executeFariTask(ctx, name, claims, args)
		}
		mem, bErr := e.Swarms.VerifyExecMemberBinding(claims)
		if bErr != nil {
			return errResult(fmt.Errorf("exec token binding failed: %w", bErr))
		}
		explicitSwarm := strArg(args, "swarm_id")
		if explicitSwarm == "" && LocalMemberOnly(name, args) {
			// Require the same explicit field checked against the token below,
			// before argument aliases or implicit swarm selection can supply it.
			return errResult(fmt.Errorf("%s requires explicit swarm_id", name))
		}
		if explicitSwarm != "" && explicitSwarm != claims.SwarmID {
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
		} else if explicitSwarm == "" && name != "nex_workspace" && name != "nex_federation_peers" && name != "nex_swarm_join" && name != "nex_compute" {
			args["swarm_id"] = claims.SwarmID
		}
		callerConvID = mem.ConversationID
		if callerConvID == "" {
			callerConvID = claims.ConversationID
		}
		ctx = withExecBoundSwarm(ctx, claims.SwarmID)
		verified = true
		callerRootConvID = ""
	} else if verified {
		if e.isAntigravityHost() {
			// Antigravity uses a native hook instead of per-cascade MCP
			// headers. Only the daemon's current HMAC key can select a
			// remote task, never a bearer or rotating-token fallback.
			claims, scoped, scopeErr := e.Swarms.NativeFariTaskClaims(callerConvID)
			if scopeErr != nil {
				return errResult(scopeErr)
			}
			if scoped {
				stamp := make(map[string]any, 3)
				if hasOrigConv {
					stamp[CallerConvField] = origCallerConv
				}
				if hasOrigStep {
					stamp[CallerStepField] = origCallerStep
				}
				if hasOrigSig {
					stamp[CallerSigField] = origCallerSig
				}
				id, ok, err := VerifyAndStripCaller(e.HMACKey, name, stamp)
				if strings.TrimSpace(e.HMACKey) == "" || err != nil || !ok || id != callerConvID {
					return errResult(errors.New("remote Fari task requires a verified host hook"))
				}
				return e.executeFariTask(ctx, name, claims, args)
			}
		}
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
		if LocalMemberOnly(name, args) {
			return errResult(errors.New("unverified caller identity: this operation requires a verified local swarm member"))
		}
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
			case "nex_inbox":
				switch unverifiedActionArg(args) {
				case "list", "get":
					break
				default:
					return errResult(errors.New("unverified caller identity: ensure Nectere hooks.json is enabled so PreToolUse stamps your conversation identity"))
				}
			case "nex_continuity":
				switch unverifiedActionArg(args) {
				case "handoffs", "handoff_get", "wait_status", "wait_list", "mesh_status":
					break
				default:
					return errResult(errors.New("unverified caller identity: ensure Nectere hooks.json is enabled so PreToolUse stamps your conversation identity"))
				}
			case "nex_worker_manage":
				if unverifiedActionArg(args) == "models" {
					break
				}
				return errResult(errors.New("unverified caller identity: ensure Nectere hooks.json is enabled so PreToolUse stamps your conversation identity"))
			case "nex_compute":
				switch unverifiedActionArg(args) {
				case "paired", "availability", "profiles", "balances", "status", "report":
					break
				default:
					if strings.TrimSpace(e.ComputeConfigPath) == "" {
						return errResult(errors.New(computeUnconfiguredMsg))
					}
					return errResult(errors.New("unverified caller identity: ensure Nectere hooks.json is enabled so PreToolUse stamps your conversation identity"))
				}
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
		applyRecoveryErrorMetadata(&res, name, args, aliasErr)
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
		applyRecoveryErrorMetadata(&res, name, args, callErr)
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
		if name == "nex_compute" {
			return e.dispatchCompute(ctx, args)
		}
		if name == "nex_tool_discover" {
			return e.dispatchToolDiscover(ctx, callerConvID, args)
		}
		if name == "nex_artifact_read" {
			if _, ok := artifactURIArg(args); ok {
				return e.dispatchArtifactRead(ctx, "", callerConvID, args)
			}
		}
		return nil, "", errors.New("swarm manager unavailable")
	}
	explicitSwarmID := strArg(args, "swarm_id")
	swarmID := explicitSwarmID
	action := strArg(args, "action")

	needsTopLevelResolve := true
	switch name {
	case "nex_swarm_init", "nex_swarm_join", "nex_decision_eval", "nex_workspace", "nex_scriptum", "nex_federation_peers", "nex_compute", "nex_fari", "nex_tool_discover", "nex_inbox", "nex_continuity":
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
		if _, ok := artifactURIArg(args); ok || hasNonEmptySliceArg(args, "task_names") || hasNonEmptySliceArg(args, "digests") {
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
		return e.dispatchSwarmInit(ctx, callerConvID, callerRootConvID, args)
	case "nex_swarm_status":
		return e.dispatchSwarmStatus(ctx, swarmID, callerConvID, callerRootConvID, args)
	case "nex_worker_spawn":
		return e.dispatchWorkerSpawn(ctx, swarmID, callerConvID, args)
	case "nex_worker_manage":
		return e.dispatchWorkerManage(ctx, swarmID, callerConvID, args)
	case "nex_task_create":
		return e.dispatchTaskCreate(swarmID, callerConvID, args)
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
		return e.dispatchAccordOpen(swarmID, callerConvID, args)
	case "nex_accord_propose":
		return e.dispatchAccordPropose(swarmID, callerConvID, args)
	case "nex_accord_vote":
		return e.dispatchAccordVote(swarmID, callerConvID, args)
	case "nex_accord_resolve":
		return e.dispatchAccordResolve(swarmID, callerConvID, args)
	case "nex_accord_attest":
		return e.dispatchAccordAttest(swarmID, callerConvID, args)
	case "nex_codex":
		return e.dispatchCodex(ctx, swarmID, callerConvID, args)
	case "nex_fari":
		return e.dispatchFari(ctx, swarmID, callerConvID, args, false)
	case "nex_board_post":
		return e.dispatchBoardPost(swarmID, callerConvID, args)
	case "nex_board_read":
		return e.dispatchBoardRead(swarmID, callerConvID, args)
	case "nex_artifact_read":
		return e.dispatchArtifactRead(ctx, swarmID, callerConvID, args)
	case "nex_wait":
		return e.dispatchWait(explicitSwarmID, swarmID, callerConvID, args)
	case "nex_blackboard_put":
		return e.dispatchBlackboardPut(ctx, swarmID, callerConvID, args)
	case "nex_blackboard_query":
		return e.dispatchBlackboardQuery(swarmID, callerConvID, args)
	case "nex_accord_promote":
		return e.dispatchAccordPromote(ctx, swarmID, callerConvID, args)
	case "nex_workspace":
		return e.dispatchWorkspace(ctx, callerConvID, callerRootConvID, args)
	case "nex_scriptum":
		return e.dispatchScriptum(ctx, callerConvID, args)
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
		return e.dispatchBudgetTransfer(swarmID, callerConvID, args)
	case "nex_steer":
		return e.dispatchSteer(swarmID, callerConvID, args)
	case "nex_compute":
		return e.dispatchCompute(ctx, args)
	case "nex_tool_discover":
		return e.dispatchToolDiscover(ctx, callerConvID, args)
	case "nex_inbox":
		return e.dispatchInbox(ctx, callerConvID, args)
	case "nex_continuity":
		return e.dispatchContinuity(ctx, callerConvID, args)
	default:
		return nil, "", fmt.Errorf("unknown nectere MCP tool %q", name)
	}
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

func shortReceiptHash(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 12 {
		return s[:12]
	}
	return s
}

// MCPRecoveryError carries machine-actionable recovery guidance for failed MCP
// tool invocations so callers can recover without fragile string scraping.
type MCPRecoveryError struct {
	Code            string         `json:"code"`
	Tool            string         `json:"tool,omitempty"`
	Message         string         `json:"message"`
	Retryable       bool           `json:"retryable"`
	SuggestedAction string         `json:"suggested_action,omitempty"`
	NextTool        string         `json:"next_tool,omitempty"`
	NextArgs        map[string]any `json:"next_args,omitempty"`
	Cause           error          `json:"-"`
}

func (e *MCPRecoveryError) Error() string {
	if e == nil {
		return "mcp error"
	}
	if strings.TrimSpace(e.Message) != "" {
		return e.Message
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	if strings.TrimSpace(e.Code) != "" {
		return e.Code
	}
	return "mcp error"
}

func (e *MCPRecoveryError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// ClassifyMCPRecoveryError maps any MCP execution error (including pre-constructed
// *MCPRecoveryError, *ArgCoercionError, and *nex.ValidationError) into structured
// recovery metadata.
func ClassifyMCPRecoveryError(toolName string, args map[string]any, err error) *MCPRecoveryError {
	if err == nil {
		return nil
	}
	var existing *MCPRecoveryError
	if errors.As(err, &existing) && existing != nil {
		cp := *existing
		if cp.Tool == "" {
			cp.Tool = toolName
		}
		if cp.Message == "" {
			cp.Message = err.Error()
		}
		return &cp
	}
	var coerceErr *ArgCoercionError
	if errors.As(err, &coerceErr) && coerceErr != nil {
		return &MCPRecoveryError{
			Code:            "invalid_arguments",
			Tool:            nonEmpty(coerceErr.Tool, toolName),
			Message:         coerceErr.Error(),
			Retryable:       true,
			SuggestedAction: "Fix argument types/enums using schema_hints and retry.",
			NextTool:        nonEmpty(coerceErr.Tool, toolName),
			Cause:           err,
		}
	}
	var valErr *nex.ValidationError
	if errors.As(err, &valErr) && valErr != nil {
		return &MCPRecoveryError{
			Code:            "validation_error",
			Tool:            toolName,
			Message:         err.Error(),
			Retryable:       true,
			SuggestedAction: nonEmpty(strings.TrimSpace(valErr.Hint), "Correct the invalid field constraint and retry."),
			NextTool:        toolName,
			Cause:           err,
		}
	}
	msg := err.Error()
	lower := strings.ToLower(msg)
	rec := &MCPRecoveryError{
		Tool:    toolName,
		Message: msg,
		Cause:   err,
	}
	switch {
	case strings.Contains(lower, "unverified caller identity") ||
		strings.Contains(lower, "caller identity verification failed") ||
		strings.Contains(lower, "exec token"):
		rec.Code = "auth_required"
		rec.Retryable = false
		rec.SuggestedAction = "Ensure Nectere PreToolUse hook or valid member-scoped exec bearer token is configured."
	case strings.Contains(lower, "unknown nectere mcp tool"):
		rec.Code = "unknown_tool"
		rec.Retryable = false
		rec.SuggestedAction = "Inspect available nex_* tool names via tools/list."
	case strings.Contains(lower, "ambiguous") ||
		strings.Contains(lower, "explicit swarm_id") ||
		strings.Contains(lower, "specify swarm_id") ||
		strings.Contains(lower, "requires swarm_id") ||
		strings.Contains(lower, "swarm not found") ||
		strings.Contains(lower, "not enrolled") ||
		strings.Contains(lower, "not an enrolled member"):
		rec.Code = "swarm_resolution_failed"
		rec.Retryable = true
		rec.SuggestedAction = "Pass explicit swarm_id from nex_swarm_status or verify enrollment."
		rec.NextTool = "nex_swarm_status"
	case strings.Contains(lower, "already claimed") ||
		strings.Contains(lower, "has an active claim") ||
		strings.Contains(lower, "already leased") ||
		strings.Contains(lower, "active lease") ||
		strings.Contains(lower, "path lease") ||
		strings.Contains(lower, "waiting_deps") ||
		strings.Contains(lower, "waiting_gate") ||
		strings.Contains(lower, "not ready"):
		rec.Code = "lease_conflict"
		rec.Retryable = true
		rec.SuggestedAction = "Claim another ready task via nex_task_claim(next_ready=true) or park via nex_wait."
		rec.NextTool = "nex_wait"
		if sid := strArg(args, "swarm_id"); sid != "" {
			rec.NextArgs = map[string]any{"swarm_id": sid, "wake_mode": "mentions"}
		}
	case strings.Contains(lower, "not authorized") ||
		strings.Contains(lower, "permission") ||
		strings.Contains(lower, "constitutional") ||
		strings.Contains(lower, "forbidden") ||
		strings.Contains(lower, "denied") ||
		strings.Contains(lower, "separation of duties") ||
		strings.Contains(lower, "cannot review"):
		rec.Code = "permission_denied"
		rec.Retryable = false
		rec.SuggestedAction = "Operation is not permitted for this role; escalate to @coordinator."
	case strings.Contains(lower, "not found"):
		rec.Code = "not_found"
		rec.Retryable = false
		rec.SuggestedAction = "Verify the target task, member, or Accord gate_id via nex_swarm_status."
		rec.NextTool = "nex_swarm_status"
	case strings.Contains(lower, "timeout") ||
		strings.Contains(lower, "deadline") ||
		strings.Contains(lower, "rate limit") ||
		strings.Contains(lower, "429") ||
		strings.Contains(lower, "temporarily") ||
		strings.Contains(lower, "unavailable"):
		rec.Code = "transient_error"
		rec.Retryable = true
		rec.SuggestedAction = "Retry with backoff or inspect daemon/peer health."
	default:
		rec.Code = "tool_error"
		rec.Retryable = false
		rec.SuggestedAction = "Inspect the error details and swarm state before retrying."
	}
	return rec
}

func hasRecoveryMetadata(res *CallResult) bool {
	if res == nil {
		return false
	}
	if m, ok := res.StructuredContent.(map[string]any); ok {
		if _, exists := m["recovery"]; exists {
			return true
		}
	}
	if res.structuredExtra != nil {
		if _, exists := res.structuredExtra["recovery"]; exists {
			return true
		}
	}
	return false
}

func applyRecoveryErrorMetadata(res *CallResult, toolName string, args map[string]any, err error) {
	if res == nil || err == nil {
		return
	}
	rec := ClassifyMCPRecoveryError(toolName, args, err)
	if rec == nil {
		return
	}
	switch existing := res.StructuredContent.(type) {
	case nil:
		res.StructuredContent = map[string]any{
			"error":    err.Error(),
			"recovery": rec,
		}
	case map[string]any:
		existing["recovery"] = rec
	default:
		if raw, mErr := json.Marshal(existing); mErr == nil {
			var merged map[string]any
			if json.Unmarshal(raw, &merged) == nil && merged != nil {
				merged["recovery"] = rec
				res.StructuredContent = merged
				return
			}
		}
		if res.structuredExtra == nil {
			res.structuredExtra = map[string]any{}
		}
		res.structuredExtra["recovery"] = rec
	}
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

type execBoundSwarmCtxKey struct{}

func withExecBoundSwarm(ctx context.Context, swarmID string) context.Context {
	return context.WithValue(ctx, execBoundSwarmCtxKey{}, swarmID)
}

func execBoundSwarmFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	sid, ok := ctx.Value(execBoundSwarmCtxKey{}).(string)
	sid = strings.TrimSpace(sid)
	return sid, ok && sid != ""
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
