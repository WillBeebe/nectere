package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

type verifyRunReq struct {
	TaskName               string               `json:"task_name,omitempty"`
	WorkspaceDir           string               `json:"workspace_dir"`
	WorkspaceKey           string               `json:"workspace_key"`
	BaseCommitSHA          string               `json:"base_commit_sha"`
	Argv                   []string             `json:"argv"`
	Env                    map[string]string    `json:"env"`
	TimeoutSec             int                  `json:"timeout_sec"`
	TimeoutSeconds         int                  `json:"timeout_seconds"`
	TimeoutMS              int64                `json:"timeout_ms"`
	ForceRefresh           bool                 `json:"force_refresh"`
	BypassCache            bool                 `json:"bypass_cache"`
	RunClass               buildbroker.RunClass `json:"run_class,omitempty"`
	RepetitionID           string               `json:"repetition_id,omitempty"`
	Scope                  string               `json:"scope,omitempty"`
	Principal              string               `json:"principal,omitempty"`
	PolicyDigest           string               `json:"policy_digest,omitempty"`
	TrustedRunners         []string             `json:"trusted_runners,omitempty"`
	SiblingModuleRoots     []string             `json:"sibling_module_roots,omitempty"`
	GeneratedInputs        []string             `json:"generated_inputs,omitempty"`
	EmbeddedInputs         []string             `json:"embedded_inputs,omitempty"`
	BoundedValidity        json.RawMessage      `json:"bounded_validity,omitempty"`
	BoundedValiditySec     int                  `json:"bounded_validity_sec,omitempty"`
	BoundedValiditySeconds int                  `json:"bounded_validity_seconds,omitempty"`
	BoundedValidityMS      int64                `json:"bounded_validity_ms,omitempty"`
	AllowBoundedReuse      bool                 `json:"allow_bounded_reuse,omitempty"`
	MutableInputs          bool                 `json:"mutable_inputs,omitempty"`
	OutputRelPath          string               `json:"output_rel_path,omitempty"`
}

func (s *Server) handleVerifyRun(w http.ResponseWriter, r *http.Request) {
	broker := s.buildBroker.Load()
	if broker == nil {
		writeErr(w, http.StatusServiceUnavailable, "build broker unavailable")
		return
	}
	if r.Body == nil {
		writeErr(w, http.StatusBadRequest, "request body is required")
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "failed to read request body")
		return
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		writeErr(w, http.StatusBadRequest, "request body is required")
		return
	}
	var rawFields map[string]any
	if err := json.Unmarshal(raw, &rawFields); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}
	if err := swarm.CheckForgedVerifyAuthorityArgs(rawFields); err != nil {
		writeErr(w, statusForBuildBrokerErr(err), err.Error())
		return
	}
	var req verifyRunReq
	if err := json.Unmarshal(raw, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}
	var direct buildbroker.RunRequest
	_ = json.Unmarshal(raw, &direct)

	if req.TimeoutSec < 0 || req.TimeoutSeconds < 0 || req.TimeoutMS < 0 || direct.Timeout < 0 {
		writeErr(w, http.StatusBadRequest, "timeout must be non-negative")
		return
	}
	var timeout time.Duration
	switch {
	case req.TimeoutSec > 0:
		timeout = time.Duration(req.TimeoutSec) * time.Second
	case req.TimeoutSeconds > 0:
		timeout = time.Duration(req.TimeoutSeconds) * time.Second
	case req.TimeoutMS > 0:
		timeout = time.Duration(req.TimeoutMS) * time.Millisecond
	case direct.Timeout > 0:
		timeout = direct.Timeout
	}

	if req.BoundedValiditySec < 0 || req.BoundedValiditySeconds < 0 || req.BoundedValidityMS < 0 || direct.BoundedValidity < 0 {
		writeErr(w, http.StatusBadRequest, "bounded_validity must be non-negative")
		return
	}
	boundedValidity, bvErr := parseBoundedValidity(req.BoundedValidity, req.BoundedValiditySec, req.BoundedValiditySeconds, req.BoundedValidityMS, direct.BoundedValidity)
	if bvErr != nil {
		writeErr(w, http.StatusBadRequest, bvErr.Error())
		return
	}

	argv := req.Argv
	if len(argv) == 0 {
		argv = direct.Argv
	}
	env := req.Env
	if len(env) == 0 {
		env = direct.Env
	}
	firstNonEmptySlice := func(a, b []string) []string {
		if len(a) > 0 {
			return a
		}
		return b
	}

	reqScope := strings.TrimSpace(firstNonEmpty(req.Scope, direct.Scope))
	reqPrincipal := strings.TrimSpace(firstNonEmpty(req.Principal, direct.Principal))

	explicitSwarmID, _ := rawFields["swarm_id"].(string)
	if strings.TrimSpace(explicitSwarmID) == "" {
		explicitSwarmID, _ = rawFields["SwarmID"].(string)
	}
	wsDir := firstNonEmpty(req.WorkspaceDir, direct.WorkspaceDir)

	var (
		attempt      *swarm.SwarmSnapshot
		member       string
		callerConvID string
		execClaims   *execauth.Claims
	)
	runCtx := r.Context()
	effectiveScope := reqScope
	effectivePrincipal := reqPrincipal

	hConv := strings.TrimSpace(r.Header.Get(HeaderConvID))
	hConvSig := strings.TrimSpace(r.Header.Get(HeaderConvSig))
	hasConvHeaders := hConv != "" || hConvSig != "" || len(r.Header.Values(HeaderConvID)) > 0 || len(r.Header.Values(HeaderConvSig)) > 0
	hasMemberHeaders := len(r.Header.Values("X-Nectere-Swarm-ID")) > 0 ||
		len(r.Header.Values("X-Nectere-Member")) > 0 ||
		len(r.Header.Values("X-Nectere-Member-Sig")) > 0

	if ec, ok := execContextFromRequest(r); ok {
		if hasConvHeaders {
			writeErr(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		verifiedPrincipal := fmt.Sprintf("member:%s/%s", ec.Claims.SwarmID, ec.Claims.MemberName)
		if reqScope != "" && reqScope != ec.Claims.SwarmID && reqScope != "swarm:"+ec.Claims.SwarmID {
			writeErr(w, http.StatusForbidden, buildbroker.ErrUnauthorized.Error()+": scope does not match authenticated swarm")
			return
		}
		if reqPrincipal != "" && reqPrincipal != ec.Claims.MemberName && reqPrincipal != verifiedPrincipal {
			writeErr(w, http.StatusForbidden, buildbroker.ErrUnauthorized.Error()+": principal does not match authenticated member")
			return
		}
		if effectiveScope == "" {
			effectiveScope = ec.Claims.SwarmID
		}
		effectivePrincipal = verifiedPrincipal
		claimsCopy := ec.Claims
		execClaims = &claimsCopy
		callerConvID = ec.Claims.ConversationID
		runCtx = buildbroker.WithVerifiedCaller(runCtx, buildbroker.VerifiedCaller{
			Principal:    verifiedPrincipal,
			SwarmID:      ec.Claims.SwarmID,
			MemberName:   ec.Claims.MemberName,
			Role:         ec.Claims.Role,
			RequireScope: true,
		})
		if s.cfg.Swarms != nil && ec.Claims.ConversationID != "" {
			s.cfg.Swarms.RecordMCPActivity(ec.Claims.ConversationID)
			// Capture the authenticated lease before starting work. A newer
			// generation has a different key, even when it uses the same name.
			if req.TaskName != "" {
				attempt, _ = s.cfg.Swarms.GetSwarm(ec.Claims.SwarmID)
				member = ec.Claims.MemberName
			}
		}
	} else if strings.TrimSpace(r.Header.Get(execauth.HeaderExecToken)) != "" {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	} else if hasConvHeaders {
		if !s.isSidecarHeaderAuth(r) || hasMemberHeaders || hConv == "" || hConvSig == "" ||
			len(r.Header.Values(HeaderConvID)) != 1 || len(r.Header.Values(HeaderConvSig)) != 1 ||
			strings.ContainsAny(hConv, "\r\n\x00") || !s.verifyMCPConvHeaderSig(hConv, hConvSig) {
			writeErr(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		callerConvID = hConv
		if s.cfg.Swarms != nil {
			s.cfg.Swarms.RecordMCPActivity(callerConvID)
		}
		convPrincipal := "conv:" + callerConvID
		if effectivePrincipal == "" {
			effectivePrincipal = convPrincipal
		}
		runCtx = buildbroker.WithVerifiedCaller(runCtx, buildbroker.VerifiedCaller{
			Principal:  effectivePrincipal,
			IsOperator: false,
		})
	} else {
		isOp := reqPrincipal == "" || reqPrincipal == "local-operator"
		if effectivePrincipal == "" {
			effectivePrincipal = "local-operator"
		}
		runCtx = buildbroker.WithVerifiedCaller(runCtx, buildbroker.VerifiedCaller{
			Principal:  effectivePrincipal,
			IsOperator: isOp,
		})
	}

	var callerMeta map[string]string
	if s.cfg.Swarms != nil {
		authRes, authErr := s.cfg.Swarms.ResolveVerifyAuthority(swarm.VerifyAuthorityRequest{
			CallerConvID:    callerConvID,
			ExecClaims:      execClaims,
			ExplicitSwarmID: explicitSwarmID,
			TaskName:        req.TaskName,
			WorkspaceDir:    wsDir,
		})
		if authErr != nil {
			if authRes.HardDeny || s.cfg.Swarms.TurnLoop() != nil {
				writeErr(w, statusForBuildBrokerErr(authErr), authErr.Error())
				return
			}
			callerMeta = swarm.DeniedVerifyCallerMeta()
		} else if authRes.Authorized {
			callerMeta = authRes.CallerMeta
			if hasConvHeaders && authRes.SwarmID != "" {
				if snap, ok := s.cfg.Swarms.GetSwarm(authRes.SwarmID); ok && snap != nil {
					memberName, memberRole := "", ""
					if snap.CoordinatorConvID == callerConvID {
						memberName, memberRole = swarm.RoleCoordinator, swarm.RoleCoordinator
					} else {
						for _, mem := range snap.Members {
							if mem != nil && mem.ConversationID == callerConvID {
								memberName, memberRole = mem.Name, mem.Role
								break
							}
						}
					}
					if memberName != "" {
						verifiedPrincipal := fmt.Sprintf("member:%s/%s", authRes.SwarmID, memberName)
						if reqScope != "" && reqScope != authRes.SwarmID && reqScope != "swarm:"+authRes.SwarmID {
							writeErr(w, http.StatusForbidden, buildbroker.ErrUnauthorized.Error()+": scope does not match authenticated swarm")
							return
						}
						if reqPrincipal != "" && reqPrincipal != memberName && reqPrincipal != verifiedPrincipal {
							writeErr(w, http.StatusForbidden, buildbroker.ErrUnauthorized.Error()+": principal does not match authenticated member")
							return
						}
						if effectiveScope == "" {
							effectiveScope = authRes.SwarmID
						}
						effectivePrincipal = verifiedPrincipal
						runCtx = buildbroker.WithVerifiedCaller(r.Context(), buildbroker.VerifiedCaller{
							Principal:    verifiedPrincipal,
							SwarmID:      authRes.SwarmID,
							MemberName:   memberName,
							Role:         memberRole,
							RequireScope: true,
						})
					}
				}
			}
		}
	} else if execClaims != nil || strings.TrimSpace(explicitSwarmID) != "" || strings.TrimSpace(req.TaskName) != "" {
		writeErr(w, http.StatusForbidden, contract.ErrAuthorityDenied.Error())
		return
	}

	// Security: never forward untrusted caller-supplied TreeSHA256 or PkgClosureHash;
	// BuildBroker always computes workspace tree and package closure digests server-side.
	runReq := buildbroker.RunRequest{
		WorkspaceDir:       wsDir,
		WorkspaceKey:       firstNonEmpty(req.WorkspaceKey, direct.WorkspaceKey),
		BaseCommitSHA:      firstNonEmpty(req.BaseCommitSHA, direct.BaseCommitSHA),
		Argv:               argv,
		Env:                env,
		Timeout:            timeout,
		BypassCache:        req.ForceRefresh || req.BypassCache || direct.BypassCache,
		CallerMeta:         callerMeta,
		RunClass:           buildbroker.RunClass(firstNonEmpty(string(req.RunClass), string(direct.RunClass))),
		RepetitionID:       firstNonEmpty(req.RepetitionID, direct.RepetitionID),
		Scope:              effectiveScope,
		Principal:          effectivePrincipal,
		PolicyDigest:       firstNonEmpty(req.PolicyDigest, direct.PolicyDigest),
		TrustedRunners:     firstNonEmptySlice(req.TrustedRunners, direct.TrustedRunners),
		SiblingModuleRoots: firstNonEmptySlice(req.SiblingModuleRoots, direct.SiblingModuleRoots),
		GeneratedInputs:    firstNonEmptySlice(req.GeneratedInputs, direct.GeneratedInputs),
		EmbeddedInputs:     firstNonEmptySlice(req.EmbeddedInputs, direct.EmbeddedInputs),
		BoundedValidity:    boundedValidity,
		AllowBoundedReuse:  req.AllowBoundedReuse || direct.AllowBoundedReuse,
		MutableInputs:      req.MutableInputs || direct.MutableInputs,
		OutputRelPath:      firstNonEmpty(req.OutputRelPath, direct.OutputRelPath),
	}
	res, err := broker.Run(runCtx, runReq)
	if err != nil {
		writeErr(w, statusForBuildBrokerErr(err), err.Error())
		return
	}
	if attempt != nil {
		swarm.ObserveBrokerExecution(attempt, member, req.TaskName, broker, runReq, res)
	}
	writeJSON(w, http.StatusOK, res)
}

func parseBoundedValidity(raw json.RawMessage, sec, seconds int, ms int64, direct time.Duration) (time.Duration, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
		if trimmed[0] == '"' {
			var s string
			if err := json.Unmarshal(trimmed, &s); err != nil {
				return 0, fmt.Errorf("invalid bounded_validity: %w", err)
			}
			s = strings.TrimSpace(s)
			if s == "" {
				return 0, nil
			}
			d, err := time.ParseDuration(s)
			if err != nil || d < 0 {
				return 0, fmt.Errorf("invalid bounded_validity duration %q", s)
			}
			return d, nil
		}
		var n int64
		if err := json.Unmarshal(trimmed, &n); err != nil || n < 0 {
			return 0, errors.New("invalid bounded_validity value")
		}
		return time.Duration(n), nil
	}
	switch {
	case sec > 0:
		return time.Duration(sec) * time.Second, nil
	case seconds > 0:
		return time.Duration(seconds) * time.Second, nil
	case ms > 0:
		return time.Duration(ms) * time.Millisecond, nil
	case direct > 0:
		return direct, nil
	default:
		return 0, nil
	}
}

func statusForBuildBrokerErr(err error) int {
	switch {
	case err == nil:
		return http.StatusOK
	case errors.Is(err, buildbroker.ErrBrokerClosed),
		errors.Is(err, buildbroker.ErrLegacyGatePaused),
		errors.Is(err, contract.ErrPoolCordoned),
		errors.Is(err, contract.ErrOwnerUnavailable):
		return http.StatusServiceUnavailable
	case errors.Is(err, contract.ErrStaleAuthority):
		return http.StatusUnauthorized
	case errors.Is(err, contract.ErrAuthorityDenied),
		errors.Is(err, buildbroker.ErrUnauthorized),
		errors.Is(err, buildbroker.ErrUntrustedRunner):
		return http.StatusForbidden
	case errors.Is(err, buildbroker.ErrInvalidCommand),
		errors.Is(err, buildbroker.ErrForbiddenFlag),
		errors.Is(err, buildbroker.ErrPathTraversal),
		errors.Is(err, buildbroker.ErrForbiddenEnv),
		errors.Is(err, buildbroker.ErrUnsupportedManagedEnv),
		errors.Is(err, buildbroker.ErrInvalidRunClass),
		errors.Is(err, contract.ErrInvalidProfile),
		errors.Is(err, contract.ErrInvalidExecutionKey):
		return http.StatusBadRequest
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	case errors.Is(err, context.Canceled):
		return http.StatusRequestTimeout
	default:
		return http.StatusInternalServerError
	}
}

func (s *Server) resolveWorktreeManager() (*worktree.Manager, error) {
	if s == nil {
		return nil, errors.New("server unavailable")
	}
	s.wtMu.Lock()
	defer s.wtMu.Unlock()
	if s.worktrees != nil {
		return s.worktrees, nil
	}
	if s.cfg.Swarms != nil {
		if provider, ok := any(s.cfg.Swarms).(interface{ WorktreeManager() *worktree.Manager }); ok {
			if wm := provider.WorktreeManager(); wm != nil {
				return wm, nil
			}
		}
	}
	if s.ownedWorktrees != nil {
		return s.ownedWorktrees, nil
	}
	if s.cfg.Swarms == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	baseRoot := strings.TrimSpace(s.cfg.DataDir)
	if baseRoot == "" {
		return nil, errors.New("worktree manager unavailable")
	}
	wm := worktree.NewManager(filepath.Join(baseRoot, "worktrees"))
	s.ownedWorktrees = wm
	return wm, nil
}

func (s *Server) activeSwarmIDs() map[string]bool {
	active := make(map[string]bool)
	if s == nil || s.cfg.Swarms == nil {
		return active
	}
	for _, sum := range s.cfg.Swarms.ListSwarmSummaries() {
		if sum.Status == swarm.SwarmStatusActive && strings.TrimSpace(sum.SwarmID) != "" {
			active[sum.SwarmID] = true
		}
	}
	return active
}

func (s *Server) handleListWorktrees(w http.ResponseWriter, r *http.Request) {
	wm, err := s.resolveWorktreeManager()
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	entries, err := wm.ListWorktrees(r.Context())
	if err != nil {
		logIfDiskError("list_worktrees", err)
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	activeSet := s.activeSwarmIDs()
	activeIDs := make([]string, 0, len(activeSet))
	for id := range activeSet {
		activeIDs = append(activeIDs, id)
	}
	slices.Sort(activeIDs)
	out := nonNilSlice(entries)
	writeJSON(w, http.StatusOK, map[string]any{
		"worktrees":        out,
		"count":            len(out),
		"active_swarm_ids": activeIDs,
	})
}

func (s *Server) handlePruneWorktrees(w http.ResponseWriter, r *http.Request) {
	wm, err := s.resolveWorktreeManager()
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	var req pruneWorktreesReq
	if !s.decodeBody(w, r, &req, "") {
		return
	}
	if req.MaxAgeSeconds < 0 || req.MaxAgeHours < 0 || req.MaxAgeHours > 876000 {
		writeErr(w, http.StatusBadRequest, "max_age out of valid range")
		return
	}
	var maxAge time.Duration
	if raw := strings.TrimSpace(req.MaxAge); raw != "" {
		d, pErr := time.ParseDuration(raw)
		if pErr != nil || d < 0 {
			writeErr(w, http.StatusBadRequest, "invalid max_age duration")
			return
		}
		maxAge = d
	} else if req.MaxAgeSeconds > 0 {
		maxAge = time.Duration(req.MaxAgeSeconds) * time.Second
	} else if req.MaxAgeHours > 0 {
		maxAge = time.Duration(req.MaxAgeHours * float64(time.Hour))
	}
	res, err := wm.PruneOrphanWorktreesWithOptions(r.Context(), s.activeSwarmIDs(), maxAge, worktree.PruneOptions{
		DryRun: req.DryRun,
		Force:  req.Force,
	})
	if err != nil {
		logIfDiskError("prune_worktrees", err)
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleListWorkspaces(w http.ResponseWriter, r *http.Request) {
	wsKey := queryFirst(r.URL.Query(), "ws", "ws_key")
	if s.cfg.Swarms == nil {
		if wsKey != "" {
			writeErr(w, http.StatusServiceUnavailable, "swarm manager unavailable")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"workspaces": []*swarm.WorkspaceStatusReport{}})
		return
	}
	if wsKey != "" {
		rep, err := s.cfg.Swarms.WorkspaceStatus(r.Context(), swarm.WorkspaceStatusRequest{WSKey: wsKey})
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"workspaces": []*swarm.WorkspaceStatusReport{rep}})
		return
	}
	workspaces, err := s.cfg.Swarms.ListActiveWorkspaces(r.Context())
	if err != nil {
		logIfDiskError("list_workspaces", err)
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workspaces": nonNilSlice(workspaces)})
}

func (s *Server) handleWorkspaceEvents(w http.ResponseWriter, r *http.Request) {
	swarms, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	q := r.URL.Query()
	var sinceSeq uint64
	if raw := queryFirst(q, "since_seq", "since"); raw != "" {
		n, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "invalid since_seq")
			return
		}
		sinceSeq = n
	}
	var limit int
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, ok := parseOptPosInt(raw)
		if !ok {
			writeErr(w, http.StatusBadRequest, "invalid limit")
			return
		}
		limit = n
	}
	res, err := swarms.WorkspaceRead(swarm.WorkspaceReadRequest{
		WSKey: queryFirst(q, "ws", "ws_key"), SinceSeq: sinceSeq,
		Kind: strings.TrimSpace(q.Get("kind")), Path: strings.TrimSpace(q.Get("path")),
		From: strings.TrimSpace(q.Get("from")), Limit: limit,
	})
	if err != nil {
		logIfDiskError("workspace_events", err)
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	res.Events = nonNilSlice(res.Events)
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleHookPostToolUse(w http.ResponseWriter, r *http.Request) {
	var req hookPostToolReq
	decoded := s.cfg.Swarms != nil && decodeJSON(r, &req) == nil
	if decoded && req.ToolCall != nil && strings.TrimSpace(req.ConversationID) != "" {
		s.recordToolStepActivity(req.ConversationID, req.ToolCall.Name, req.ToolCall.Args, req.Error)
	}
	editedPath := ""
	if decoded && req.ToolCall != nil && strings.TrimSpace(req.Error) == "" {
		for _, key := range []string{"Path", "TargetFile", "file_path", "path"} {
			if v, ok := req.ToolCall.Args[key].(string); ok {
				if editedPath = strings.TrimSpace(v); editedPath != "" {
					break
				}
			}
		}
	}
	if editedPath == "" {
		if decoded && strings.TrimSpace(req.ConversationID) != "" {
			s.cfg.Swarms.NotifyPostToolUse(req.ConversationID)
		}
		writeJSON(w, http.StatusOK, map[string]any{})
		return
	}
	adv, err := s.cfg.Swarms.RecordFileEdit(swarm.FileEditHookRequest{
		ConversationID: req.ConversationID, RootConversationID: req.RootConversationID,
		WorkspacePaths: req.WorkspacePaths, ToolName: req.ToolCall.Name, EditedPath: editedPath, StepIdx: req.StepIdx,
	})
	if err != nil || adv == nil || strings.TrimSpace(adv.AdvisoryText) == "" {
		writeJSON(w, http.StatusOK, map[string]any{})
		return
	}
	combined := adv.AdvisoryText
	if strings.TrimSpace(req.Result) != "" {
		combined = strings.TrimRight(req.Result, "\r\n") + "\n\n" + adv.AdvisoryText
	}
	writeJSON(w, http.StatusOK, map[string]any{"overwriteResult": combined})
}

func (s *Server) handleHookCursorPreTool(w http.ResponseWriter, r *http.Request) {
	if !s.isSidecarHeaderAuth(r) {
		writeErr(w, http.StatusUnauthorized, "X-Sidecar-Token header required")
		return
	}
	if s.cfg.MCP == nil {
		writeErr(w, http.StatusServiceUnavailable, "MCP executor unavailable")
		return
	}
	if r.Body == nil {
		writeErr(w, http.StatusBadRequest, "request body is required")
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "failed to read request body")
		return
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		writeErr(w, http.StatusBadRequest, "request body is required")
		return
	}
	var req hookCursorPreToolReq
	if err := json.Unmarshal(raw, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}
	if strings.TrimSpace(req.ConversationID) == "" || activeconv.IsSyntheticConvID(req.ConversationID) {
		writeErr(w, http.StatusBadRequest, "conversation_id must be a non-empty non-synthetic conversation ID")
		return
	}
	ticket := mcp.CursorPreToolTicket{
		ConversationID:     req.ConversationID,
		RootConversationID: req.RootConversationID,
		ToolName:           req.ToolName,
		ArgsSHA256:         req.ArgsSHA256,
		AltArgsSHA256:      req.AltArgsSHA256,
		GenerationID:       req.GenerationID,
		ToolUseID:          req.ToolUseID,
		WorkspacePaths:     req.WorkspacePaths,
	}
	if err := s.cfg.MCP.RegisterCursorTicket(ticket); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                 true,
		"tool_name":          mcp.NormalizeCursorTicketToolName(req.ToolName),
		"expires_in_seconds": int(mcp.CursorTicketDefaultTTL / time.Second),
	})
}
