package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/internal/mcp"
)

const (
	contextProviderServicePrefix = "exa.plugin_context_pb.ContextProviderService/"
	contextContractVersion       = 1

	probeStatusOK                       = "PROBE_STATUS_OK"
	probeStatusError                    = "PROBE_STATUS_ERROR"
	probeStatusPluginVersionTooLow      = "PROBE_STATUS_PLUGIN_VERSION_TOO_LOW"
	probeStatusApplicationVersionTooLow = "PROBE_STATUS_APPLICATION_VERSION_TOO_LOW"

	contextFailureKindUnavailable = "CONTEXT_FAILURE_KIND_UNAVAILABLE"

	persistentStdioRPCEnvVar = "ANTIGRAVITY_STDIORPC_PERSISTENT"

	defaultContextProbeTimeout   = 450 * time.Millisecond
	defaultContextSearchTimeout  = 1150 * time.Millisecond
	defaultContextResolveTimeout = 450 * time.Millisecond
	defaultContextSearchCap      = 25
	defaultContextCacheTTL       = 10
	defaultMaxConcurrentCtxRPCs  = 16

	rpcCodeParseError     = -32700
	rpcCodeInvalidRequest = -32600
	rpcCodeMethodNotFound = -32601
	rpcCodeInvalidParams  = -32602
	rpcCodeInternalError  = -32603

	sidecarNotRunningMsg   = "Nectere sidecar (dag-runner) is not running"
	sidecarNotReachableMsg = "Nectere sidecar (dag-runner) is not reachable"
	sidecarUserHelp        = "Enable the Nectere plugin in Antigravity Hub (Customizations -> Plugins) so dag-runner starts automatically."
)

type rpcRequestFrame struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Cancel  bool            `json:"cancel,omitempty"`
}

type rpcErrorObj struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponseFrame struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcErrorObj    `json:"error,omitempty"`
}

type ProbeRequest struct {
	MinVersion int32 `json:"minVersion"`
	MaxVersion int32 `json:"maxVersion"`
	MinVerAlt  int32 `json:"min_version"`
	MaxVerAlt  int32 `json:"max_version"`
}

func (r ProbeRequest) effectiveMinVersion() int32 {
	if r.MinVersion != 0 {
		return r.MinVersion
	}
	return r.MinVerAlt
}

func (r ProbeRequest) effectiveMaxVersion() int32 {
	if r.MaxVersion != 0 {
		return r.MaxVersion
	}
	return r.MaxVerAlt
}

type ProbeResponse struct {
	ContractVersion int32  `json:"contractVersion"`
	Status          string `json:"status"`
	StatusMessage   string `json:"statusMessage,omitempty"`
	UserHelp        string `json:"userHelp,omitempty"`
}

type CandidateItem struct {
	URI         string `json:"uri"`
	IconURI     string `json:"iconUri,omitempty"`
	Label       string `json:"label"`
	Description string `json:"description,omitempty"`
}

type SearchRequest struct {
	Query        string `json:"query"`
	PageToken    string `json:"pageToken"`
	PageTokenAlt string `json:"page_token"`
}

func (r SearchRequest) effectivePageToken() string {
	if r.PageToken != "" {
		return r.PageToken
	}
	return r.PageTokenAlt
}

type SearchResponse struct {
	Ok              bool            `json:"ok"`
	ErrorMessage    string          `json:"errorMessage,omitempty"`
	Items           []CandidateItem `json:"items,omitempty"`
	CacheTtlSeconds int32           `json:"cacheTtlSeconds,omitempty"`
	NextPageToken   string          `json:"nextPageToken,omitempty"`
	FailureKind     string          `json:"failureKind,omitempty"`
	UserHelp        string          `json:"userHelp,omitempty"`
}

// MarshalJSON ensures "items" is serialized as [] (never null or omitted) when
// ok is true, and omitted when ok is false.
func (r SearchResponse) MarshalJSON() ([]byte, error) {
	type wire struct {
		Ok              bool             `json:"ok"`
		ErrorMessage    string           `json:"errorMessage,omitempty"`
		Items           *[]CandidateItem `json:"items,omitempty"`
		CacheTtlSeconds int32            `json:"cacheTtlSeconds,omitempty"`
		NextPageToken   string           `json:"nextPageToken,omitempty"`
		FailureKind     string           `json:"failureKind,omitempty"`
		UserHelp        string           `json:"userHelp,omitempty"`
	}
	w := wire{
		Ok:              r.Ok,
		ErrorMessage:    r.ErrorMessage,
		CacheTtlSeconds: r.CacheTtlSeconds,
		NextPageToken:   r.NextPageToken,
		FailureKind:     r.FailureKind,
		UserHelp:        r.UserHelp,
	}
	if r.Ok {
		items := r.Items
		if items == nil {
			items = []CandidateItem{}
		}
		w.Items = &items
	}
	return json.Marshal(w)
}

type ResolveUriRequest struct {
	URI string `json:"uri"`
}

type ResolveUriResponse struct {
	Ok           bool           `json:"ok"`
	ErrorMessage string         `json:"errorMessage,omitempty"`
	Item         *CandidateItem `json:"item,omitempty"`
	FailureKind  string         `json:"failureKind,omitempty"`
	UserHelp     string         `json:"userHelp,omitempty"`
}

type contextProviderConfig struct {
	discover       func() (*mcp.RuntimeInfo, string, error)
	httpClient     *http.Client
	baseURL        string
	token          string
	probeTimeout   time.Duration
	searchTimeout  time.Duration
	resolveTimeout time.Duration
	maxConcurrent  int
	persistent     bool
}

func defaultContextProviderConfig() contextProviderConfig {
	tr := &http.Transport{
		Proxy:               nil, // Loopback sidecar traffic must never route via HTTP_PROXY.
		MaxIdleConns:        32,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     90 * time.Second,
	}
	return contextProviderConfig{
		discover: mcp.DiscoverRuntime,
		httpClient: &http.Client{
			Transport: tr,
		},
		probeTimeout:   defaultContextProbeTimeout,
		searchTimeout:  defaultContextSearchTimeout,
		resolveTimeout: defaultContextResolveTimeout,
		maxConcurrent:  defaultMaxConcurrentCtxRPCs,
		persistent:     strings.TrimSpace(os.Getenv(persistentStdioRPCEnvVar)) == "1",
	}
}

func cmdContextServe(args []string) {
	fs := flag.NewFlagSet("context-serve", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := serveContextProvider(ctx, os.Stdin, os.Stdout, defaultContextProviderConfig()); err != nil {
		fmt.Fprintf(os.Stderr, "dag-ctl context-serve: %v\n", err)
		os.Exit(1)
	}
}

type inFlightRPC struct {
	cancel    context.CancelFunc
	cancelled atomic.Bool
}

type contextProviderServer struct {
	cfg contextProviderConfig

	epMu        sync.RWMutex
	cachedEP    sidecarEndpoint
	hasCachedEP bool
}

func (c contextProviderConfig) withDefaults() contextProviderConfig {
	if c.discover == nil {
		c.discover = mcp.DiscoverRuntime
	}
	if c.httpClient == nil {
		c.httpClient = &http.Client{
			Transport: &http.Transport{
				Proxy:               nil,
				MaxIdleConns:        32,
				MaxIdleConnsPerHost: 16,
				IdleConnTimeout:     90 * time.Second,
			},
		}
	}
	if c.probeTimeout <= 0 {
		c.probeTimeout = defaultContextProbeTimeout
	}
	if c.searchTimeout <= 0 {
		c.searchTimeout = defaultContextSearchTimeout
	}
	if c.resolveTimeout <= 0 {
		c.resolveTimeout = defaultContextResolveTimeout
	}
	if c.maxConcurrent <= 0 {
		c.maxConcurrent = defaultMaxConcurrentCtxRPCs
	}
	return c
}

// serveContextProvider reads newline-delimited JSON-RPC 2.0 request frames from r
// and writes matching response frames to w until EOF. Cancellation frames
// ({"id": N, "cancel": true}) abort matching in-flight requests and suppress
// their response frames. On stdin EOF, all remaining non-cancelled in-flight
// requests drain before returning.
func serveContextProvider(ctx context.Context, r io.Reader, w io.Writer, cfg contextProviderConfig) error {
	cfg = cfg.withDefaults()
	srv := &contextProviderServer{cfg: cfg}

	br := bufio.NewReader(r)
	serveCtx, cancelSession := context.WithCancel(ctx)
	defer cancelSession()

	var (
		wg         sync.WaitGroup
		writeMu    sync.Mutex
		writeErr   error
		inFlightMu sync.Mutex
		inFlight   = make(map[string][]*inFlightRPC)
		sem        = make(chan struct{}, cfg.maxConcurrent)
	)

	cancelAllInFlight := func() {
		cancelSession()
		inFlightMu.Lock()
		for _, entries := range inFlight {
			for _, entry := range entries {
				entry.cancelled.Store(true)
				entry.cancel()
			}
		}
		inFlightMu.Unlock()
	}

	var finalReadErr error
	for {
		line, readErr := br.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var peek rpcRequestFrame
			peekErr := json.Unmarshal(trimmed, &peek)
			idKey := string(bytes.TrimSpace(peek.ID))
			if peekErr == nil && peek.Cancel {
				if idKey != "" && idKey != "null" {
					inFlightMu.Lock()
					for _, entry := range inFlight[idKey] {
						entry.cancelled.Store(true)
						entry.cancel()
					}
					inFlightMu.Unlock()
				}
			} else {
				reqCtx, reqCancel := context.WithCancel(serveCtx)
				entry := &inFlightRPC{cancel: reqCancel}
				if peekErr == nil && idKey != "" && idKey != "null" {
					inFlightMu.Lock()
					inFlight[idKey] = append(inFlight[idKey], entry)
					inFlightMu.Unlock()
				}
				lineClone := bytes.Clone(trimmed)
				wg.Add(1)
				go func(idKey string, entry *inFlightRPC, raw []byte) {
					defer wg.Done()
					defer func() {
						entry.cancel()
						if idKey != "" && idKey != "null" {
							inFlightMu.Lock()
							entries := inFlight[idKey]
							for i, candidate := range entries {
								if candidate == entry {
									entries = append(entries[:i], entries[i+1:]...)
									break
								}
							}
							if len(entries) == 0 {
								delete(inFlight, idKey)
							} else {
								inFlight[idKey] = entries
							}
							inFlightMu.Unlock()
						}
					}()

					select {
					case sem <- struct{}{}:
						defer func() { <-sem }()
					case <-reqCtx.Done():
						return
					}

					if entry.cancelled.Load() || reqCtx.Err() != nil {
						return
					}

					resp := srv.handleFrameSafe(reqCtx, raw)
					if entry.cancelled.Load() || reqCtx.Err() != nil {
						return
					}

					out, err := json.Marshal(resp)
					if err != nil {
						writeMu.Lock()
						if writeErr == nil {
							writeErr = fmt.Errorf("marshal response frame: %w", err)
						}
						writeMu.Unlock()
						return
					}
					frameBytes := append(out, '\n')

					writeMu.Lock()
					if writeErr == nil && !entry.cancelled.Load() && reqCtx.Err() == nil {
						if _, wErr := w.Write(frameBytes); wErr != nil {
							writeErr = fmt.Errorf("write response frame: %w", wErr)
							cancelSession()
						}
					}
					writeMu.Unlock()
				}(idKey, entry, lineClone)
			}
		}

		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			finalReadErr = fmt.Errorf("read request frame: %w", readErr)
			cancelAllInFlight()
			break
		}
	}

	wg.Wait()
	if writeErr != nil {
		return writeErr
	}
	return finalReadErr
}

func (s *contextProviderServer) handleFrameSafe(ctx context.Context, line []byte) (resp *rpcResponseFrame) {
	resp = &rpcResponseFrame{
		JSONRPC: "2.0",
		ID:      json.RawMessage("null"),
	}
	defer func() {
		if r := recover(); r != nil {
			resp.Result = nil
			resp.Error = &rpcErrorObj{
				Code:    rpcCodeInternalError,
				Message: fmt.Sprintf("internal error: %v", r),
			}
		}
	}()

	var req rpcRequestFrame
	if err := json.Unmarshal(line, &req); err != nil {
		resp.Error = &rpcErrorObj{
			Code:    rpcCodeParseError,
			Message: err.Error(),
		}
		return resp
	}
	if id := bytes.TrimSpace(req.ID); len(id) > 0 {
		resp.ID = id
	}
	if req.JSONRPC != "" && req.JSONRPC != "2.0" {
		resp.Error = &rpcErrorObj{
			Code:    rpcCodeInvalidRequest,
			Message: fmt.Sprintf("unsupported jsonrpc version %q", req.JSONRPC),
		}
		return resp
	}
	method := strings.TrimSpace(req.Method)
	if method == "" {
		resp.Error = &rpcErrorObj{
			Code:    rpcCodeInvalidRequest,
			Message: "missing method",
		}
		return resp
	}

	var result any
	var rpcErr *rpcErrorObj
	switch method {
	case contextProviderServicePrefix + "Probe", "Probe":
		var in ProbeRequest
		if err := decodeRPCParams(req.Params, &in); err != nil {
			rpcErr = &rpcErrorObj{Code: rpcCodeInvalidParams, Message: err.Error()}
		} else {
			result = s.handleProbe(ctx, in)
		}
	case contextProviderServicePrefix + "Search", "Search":
		var in SearchRequest
		if err := decodeRPCParams(req.Params, &in); err != nil {
			rpcErr = &rpcErrorObj{Code: rpcCodeInvalidParams, Message: err.Error()}
		} else {
			result = s.handleSearch(ctx, in)
		}
	case contextProviderServicePrefix + "ResolveUri", "ResolveUri":
		var in ResolveUriRequest
		if err := decodeRPCParams(req.Params, &in); err != nil {
			rpcErr = &rpcErrorObj{Code: rpcCodeInvalidParams, Message: err.Error()}
		} else {
			result = s.handleResolveURI(ctx, in)
		}
	default:
		rpcErr = &rpcErrorObj{
			Code:    rpcCodeMethodNotFound,
			Message: fmt.Sprintf("method %q not found", method),
		}
	}

	if rpcErr != nil {
		resp.Error = rpcErr
		return resp
	}
	rawResult, err := json.Marshal(result)
	if err != nil {
		resp.Error = &rpcErrorObj{
			Code:    rpcCodeInternalError,
			Message: fmt.Sprintf("marshal result: %v", err),
		}
		return resp
	}
	resp.Result = rawResult
	return resp
}

func decodeRPCParams(raw json.RawMessage, dst any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	return json.Unmarshal(trimmed, dst)
}

type sidecarEndpoint struct {
	baseURL string
	token   string
}

func (s *contextProviderServer) resolveEndpoint() (sidecarEndpoint, error) {
	if base := strings.TrimRight(strings.TrimSpace(s.cfg.baseURL), "/"); base != "" {
		return sidecarEndpoint{
			baseURL: base,
			token:   strings.TrimSpace(s.cfg.token),
		}, nil
	}
	s.epMu.RLock()
	if s.hasCachedEP {
		ep := s.cachedEP
		s.epMu.RUnlock()
		return ep, nil
	}
	s.epMu.RUnlock()

	s.epMu.Lock()
	defer s.epMu.Unlock()
	if s.hasCachedEP {
		return s.cachedEP, nil
	}
	rt, _, err := s.cfg.discover()
	if err != nil {
		return sidecarEndpoint{}, err
	}
	if rt == nil || rt.Port <= 0 {
		return sidecarEndpoint{}, errors.New("dag-runner runtime port unavailable")
	}
	ep := sidecarEndpoint{
		baseURL: fmt.Sprintf("http://127.0.0.1:%d", rt.Port),
		token:   strings.TrimSpace(rt.Token),
	}
	s.cachedEP = ep
	s.hasCachedEP = true
	return ep, nil
}

func (s *contextProviderServer) invalidateEndpoint(stale sidecarEndpoint) {
	if strings.TrimSpace(s.cfg.baseURL) != "" {
		return
	}
	s.epMu.Lock()
	if s.hasCachedEP && s.cachedEP == stale {
		s.hasCachedEP = false
		s.cachedEP = sidecarEndpoint{}
	}
	s.epMu.Unlock()
}

func shouldRetryStaleEndpoint(ctx context.Context, status int, err error) bool {
	if err == nil || ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return false
	}
	return status == 0 || status == http.StatusUnauthorized || status == http.StatusForbidden
}

func (s *contextProviderServer) sidecarRequest(ctx context.Context, method, path string, body any) ([]byte, int, error) {
	ep, err := s.resolveEndpoint()
	if err != nil {
		return nil, 0, err
	}
	out, status, err := s.doSidecarJSON(ctx, ep, method, path, body)
	if err != nil && strings.TrimSpace(s.cfg.baseURL) == "" && shouldRetryStaleEndpoint(ctx, status, err) {
		ep2, discErr := s.resolveEndpoint()
		if discErr == nil && ep2 != ep {
			return s.doSidecarJSON(ctx, ep2, method, path, body)
		}
	}
	return out, status, err
}

func (s *contextProviderServer) doSidecarJSON(ctx context.Context, ep sidecarEndpoint, method, path string, body any) ([]byte, int, error) {
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, 0, err
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, ep.baseURL+path, rdr)
	if err != nil {
		return nil, 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if ep.token != "" {
		req.Header.Set("X-Sidecar-Token", ep.token)
	}
	resp, err := s.cfg.httpClient.Do(req)
	if err != nil {
		if shouldRetryStaleEndpoint(ctx, 0, err) {
			s.invalidateEndpoint(ep)
		}
		return nil, 0, err
	}
	defer resp.Body.Close()
	out, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if readErr != nil {
		return nil, resp.StatusCode, readErr
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		statusErr := fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(out)))
		if shouldRetryStaleEndpoint(ctx, resp.StatusCode, statusErr) {
			s.invalidateEndpoint(ep)
		}
		return out, resp.StatusCode, statusErr
	}
	return out, resp.StatusCode, nil
}

type healthSnapshot struct {
	Status       string `json:"status"`
	ActiveRuns   int    `json:"active_runs"`
	TotalRuns    int    `json:"total_runs"`
	ActiveSwarms int    `json:"active_swarms"`
	TotalSwarms  int    `json:"total_swarms"`
}

func (s *contextProviderServer) handleProbe(ctx context.Context, req ProbeRequest) ProbeResponse {
	if minV := req.effectiveMinVersion(); minV > contextContractVersion {
		return ProbeResponse{
			ContractVersion: contextContractVersion,
			Status:          probeStatusPluginVersionTooLow,
			StatusMessage:   fmt.Sprintf("plugin contract version %d is older than LS minimum required version %d", contextContractVersion, minV),
			UserHelp:        "Outdated plugin — update the plugin",
		}
	}
	if maxV := req.effectiveMaxVersion(); maxV > 0 && maxV < contextContractVersion {
		return ProbeResponse{
			ContractVersion: contextContractVersion,
			Status:          probeStatusApplicationVersionTooLow,
			StatusMessage:   fmt.Sprintf("LS max supported contract version %d is older than plugin contract version %d", maxV, contextContractVersion),
			UserHelp:        "Incompatible with current version — update Antigravity",
		}
	}

	probeCtx, cancel := context.WithTimeout(ctx, s.cfg.probeTimeout)
	defer cancel()

	raw, _, err := s.sidecarRequest(probeCtx, http.MethodGet, "/api/health", nil)
	if err != nil {
		return ProbeResponse{
			ContractVersion: contextContractVersion,
			Status:          probeStatusError,
			StatusMessage:   sidecarNotRunningMsg,
			UserHelp:        sidecarUserHelp,
		}
	}
	var h healthSnapshot
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &h); err != nil {
			return ProbeResponse{
				ContractVersion: contextContractVersion,
				Status:          probeStatusError,
				StatusMessage:   sidecarNotRunningMsg,
				UserHelp:        sidecarUserHelp,
			}
		}
		if st := strings.ToLower(strings.TrimSpace(h.Status)); st != "" && st != "ok" && st != "healthy" {
			return ProbeResponse{
				ContractVersion: contextContractVersion,
				Status:          probeStatusError,
				StatusMessage:   sidecarNotRunningMsg,
				UserHelp:        sidecarUserHelp,
			}
		}
	}
	return ProbeResponse{
		ContractVersion: contextContractVersion,
		Status:          probeStatusOK,
	}
}

type rankedCandidate struct {
	item       CandidateItem
	tier       int // 0=active swarm, 1=online peer, 2=workspace, 3=dag, 4=recent swarm, 5=offline peer
	primaryOrd int64
	updatedAt  time.Time
	extraText  string
}

type swarmAPIItem struct {
	SwarmID       string    `json:"swarm_id"`
	Title         string    `json:"title"`
	GoalPurpose   string    `json:"goal_purpose"`
	Status        string    `json:"status"`
	BoardSeq      uint64    `json:"board_seq"`
	MemberCount   int       `json:"member_count"`
	ActiveMembers int       `json:"active_members"`
	TaskCount     int       `json:"task_count"`
	AcceptedTasks int       `json:"accepted_tasks"`
	OpenAccords   int       `json:"open_accords"`
	UpdatedAt     time.Time `json:"updated_at"`
	Members       map[string]struct {
		State string `json:"state"`
	} `json:"members"`
	Tasks map[string]struct {
		Status string `json:"status"`
	} `json:"tasks"`
	Accords map[string]struct {
		Phase string `json:"phase"`
	} `json:"accords"`
}

func (sw swarmAPIItem) counts() (acceptedTasks, totalTasks, activeMembers, totalMembers, openAccords int) {
	totalTasks = sw.TaskCount
	acceptedTasks = sw.AcceptedTasks
	if len(sw.Tasks) > 0 {
		if totalTasks == 0 {
			totalTasks = len(sw.Tasks)
		}
		if acceptedTasks == 0 {
			for _, t := range sw.Tasks {
				if strings.EqualFold(t.Status, "accepted") {
					acceptedTasks++
				}
			}
		}
	}
	totalMembers = sw.MemberCount
	activeMembers = sw.ActiveMembers
	if len(sw.Members) > 0 {
		if totalMembers == 0 {
			totalMembers = len(sw.Members)
		}
		if activeMembers == 0 {
			for _, m := range sw.Members {
				if !strings.EqualFold(m.State, "killed") {
					activeMembers++
				}
			}
		}
	}
	openAccords = sw.OpenAccords
	if openAccords == 0 && len(sw.Accords) > 0 {
		for _, ac := range sw.Accords {
			if strings.EqualFold(ac.Phase, "open") {
				openAccords++
			}
		}
	}
	return acceptedTasks, totalTasks, activeMembers, totalMembers, openAccords
}

func (sw swarmAPIItem) toCandidate() rankedCandidate {
	status := strings.TrimSpace(sw.Status)
	if status == "" {
		status = "unknown"
	}
	acceptedTasks, totalTasks, activeMembers, totalMembers, openAccords := sw.counts()

	taskSummary := fmt.Sprintf("%d tasks", totalTasks)
	if totalTasks > 0 && (acceptedTasks > 0 || strings.EqualFold(status, "active")) {
		taskSummary = fmt.Sprintf("%d/%d tasks", acceptedTasks, totalTasks)
	}
	memberSummary := fmt.Sprintf("%d members", totalMembers)
	if totalMembers > 0 && activeMembers != totalMembers {
		memberSummary = fmt.Sprintf("%d/%d members", activeMembers, totalMembers)
	}

	desc := fmt.Sprintf("%s · %s · %s", status, taskSummary, memberSummary)
	if openAccords > 0 {
		desc += fmt.Sprintf(" · %d open accord", openAccords)
		if openAccords > 1 {
			desc += "s"
		}
	}
	tier := 4
	if strings.EqualFold(status, "active") {
		tier = 0
	}
	return rankedCandidate{
		item: CandidateItem{
			URI:         "nectere://swarm/" + sw.SwarmID,
			Label:       firstNonEmpty(sw.Title, sw.SwarmID),
			Description: desc,
		},
		tier:      tier,
		updatedAt: sw.UpdatedAt,
		extraText: sw.SwarmID + " " + sw.GoalPurpose,
	}
}

type federationPeerAPI struct {
	PeerNumber           string `json:"peer_number"`
	PeerShortID          string `json:"peer_short_id"`
	HostLabel            string `json:"host_label"`
	Label                string `json:"label"`
	State                string `json:"state"`
	Online               bool   `json:"online"`
	Eligible             bool   `json:"eligible"`
	Score                int64  `json:"score"`
	FreeSlots            int    `json:"free_slots"`
	MaxLocalWorkers      int    `json:"max_local_workers"`
	RoleHint             string `json:"role_hint"`
	SupportsGitRefRemote bool   `json:"supports_git_ref_remote"`
	RTTMs                int64  `json:"rtt_ms"`
	ProfileName          string `json:"profile_name"`
}

func (p federationPeerAPI) isOnline() bool {
	if p.Online {
		return true
	}
	st := strings.ToLower(strings.TrimSpace(p.State))
	return st == "online" || st == "connected" || st == "ready"
}

func (p federationPeerAPI) uriID() string {
	for _, cand := range []string{p.HostLabel, p.Label, p.PeerShortID, p.PeerNumber} {
		if s := sanitizeURISegment(cand); s != "" && strings.EqualFold(s, strings.TrimSpace(cand)) {
			return s
		}
	}
	for _, cand := range []string{p.HostLabel, p.Label, p.PeerShortID, p.PeerNumber, p.ProfileName} {
		if s := sanitizeURISegment(cand); s != "" {
			return s
		}
	}
	return "peer"
}

func (p federationPeerAPI) matchesID(id string) bool {
	id = strings.TrimSpace(id)
	if id == "" {
		return false
	}
	for _, cand := range []string{p.PeerShortID, p.PeerNumber, p.HostLabel, p.Label, p.ProfileName, p.uriID()} {
		c := strings.TrimSpace(cand)
		if c == "" {
			continue
		}
		if strings.EqualFold(c, id) || strings.EqualFold(sanitizeURISegment(c), id) {
			return true
		}
	}
	return false
}

func (p federationPeerAPI) toCandidate() rankedCandidate {
	online := p.isOnline()
	state := strings.TrimSpace(p.State)
	if state == "" {
		if online {
			state = "online"
		} else {
			state = "offline"
		}
	}
	role := firstNonEmpty(p.RoleHint, "general")
	parts := []string{state, role}
	if p.MaxLocalWorkers > 0 {
		parts = append(parts, fmt.Sprintf("%d/%d slots", p.FreeSlots, p.MaxLocalWorkers))
	} else if p.FreeSlots > 0 {
		parts = append(parts, fmt.Sprintf("%d slots", p.FreeSlots))
	}
	if p.RTTMs > 0 {
		parts = append(parts, fmt.Sprintf("%dms", p.RTTMs))
	}
	if p.SupportsGitRefRemote {
		parts = append(parts, "git_ref")
	}

	label := firstNonEmpty(p.Label, p.HostLabel, p.ProfileName, p.PeerShortID, p.PeerNumber)
	if p.ProfileName != "" && p.PeerShortID != "" && !strings.EqualFold(p.ProfileName, p.PeerShortID) && label == p.ProfileName {
		label = fmt.Sprintf("%s (%s)", p.ProfileName, p.PeerShortID)
	}

	tier := 5
	if online {
		tier = 1
	}
	ord := p.Score
	if p.Eligible {
		ord += 1_000_000_000
	}
	return rankedCandidate{
		item: CandidateItem{
			URI:         "nectere://peer/" + p.uriID(),
			Label:       label,
			Description: strings.Join(parts, " · "),
		},
		tier:       tier,
		primaryOrd: ord,
		extraText:  strings.Join([]string{p.PeerShortID, p.PeerNumber, p.ProfileName, p.HostLabel, p.Label}, " "),
	}
}

type pipelineAPIItem struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Source      string `json:"source"`
	ParseError  string `json:"parse_error"`
}

func (p pipelineAPIItem) toCandidate() rankedCandidate {
	desc := strings.TrimSpace(p.Description)
	if p.ParseError != "" {
		if desc != "" {
			desc = "[parse error] " + desc
		} else {
			desc = "[parse error] " + p.ParseError
		}
	} else if desc == "" {
		if p.Source != "" {
			desc = p.Source + " DAG pipeline"
		} else {
			desc = "Nectere DAG pipeline"
		}
	}
	var ord int64
	if strings.EqualFold(p.Source, "user") {
		ord = 1
	}
	id := firstNonEmpty(sanitizeURISegment(p.ID), sanitizeURISegment(p.Name), "pipeline")
	return rankedCandidate{
		item: CandidateItem{
			URI:         "nectere://dag/" + id,
			Label:       firstNonEmpty(p.Name, p.ID),
			Description: desc,
		},
		tier:       3,
		primaryOrd: ord,
		extraText:  p.ID + " " + p.Source,
	}
}

type workspaceAPIItem struct {
	WSKey           string `json:"ws_key"`
	RepoFingerprint string `json:"repo_fingerprint"`
	Branch          string `json:"branch"`
	BusSeq          uint64 `json:"bus_seq"`
	Swarms          []struct {
		SwarmID string `json:"swarm_id"`
		Leases  []any  `json:"leases"`
	} `json:"swarms"`
	Solos []struct {
		SessionID  string         `json:"session_id"`
		SoftClaims map[string]any `json:"soft_claims"`
	} `json:"solos"`
	Remotes []struct {
		FullSessionID string   `json:"full_session_id"`
		WritePaths    []string `json:"write_paths"`
		SoftPaths     []string `json:"soft_paths"`
	} `json:"remotes"`
	Leases     []any `json:"leases"`
	DirtyFiles []any `json:"dirty_files"`
}

func (w workspaceAPIItem) baseName() string {
	base := filepath.Base(strings.TrimRight(strings.TrimSpace(w.WSKey), "/\\"))
	if base == "" || base == "." || base == "/" || base == `\` {
		return firstNonEmpty(w.WSKey, "workspace")
	}
	return base
}

func (w workspaceAPIItem) toCandidate() rankedCandidate {
	base := w.baseName()
	seg := firstNonEmpty(sanitizeURISegment(base), sanitizeURISegment(w.RepoFingerprint), "workspace")

	leaseCount := len(w.Leases)
	if leaseCount == 0 {
		for _, sw := range w.Swarms {
			leaseCount += len(sw.Leases)
		}
	}
	for _, s := range w.Solos {
		leaseCount += len(s.SoftClaims)
	}
	for _, r := range w.Remotes {
		leaseCount += len(r.WritePaths) + len(r.SoftPaths)
	}

	var parts []string
	if w.Branch != "" {
		parts = append(parts, "branch "+w.Branch)
	}
	parts = append(parts, pluralCount(len(w.Swarms), "swarm", "swarms"))
	if len(w.Solos) > 0 {
		parts = append(parts, pluralCount(len(w.Solos), "solo", "solos"))
	}
	if len(w.Remotes) > 0 {
		parts = append(parts, pluralCount(len(w.Remotes), "remote", "remotes"))
	}
	parts = append(parts, pluralCount(leaseCount, "lease", "leases"))
	if len(w.DirtyFiles) > 0 {
		parts = append(parts, fmt.Sprintf("%d dirty", len(w.DirtyFiles)))
	}

	activity := int64(len(w.Swarms)+len(w.Solos)+len(w.Remotes))*1_000_000 + int64(w.BusSeq)
	return rankedCandidate{
		item: CandidateItem{
			URI:         "nectere://workspace/" + seg,
			Label:       base,
			Description: strings.Join(parts, " · "),
		},
		tier:       2,
		primaryOrd: activity,
		extraText:  w.WSKey + " " + w.RepoFingerprint + " " + w.Branch,
	}
}

func (s *contextProviderServer) handleSearch(ctx context.Context, req SearchRequest) SearchResponse {
	searchCtx, cancel := context.WithTimeout(ctx, s.cfg.searchTimeout)
	defer cancel()

	ep, err := s.resolveEndpoint()
	if err != nil {
		return SearchResponse{
			Ok:           false,
			ErrorMessage: sidecarNotRunningMsg,
			FailureKind:  contextFailureKindUnavailable,
			UserHelp:     sidecarUserHelp,
		}
	}

	type fetchResult struct {
		items []rankedCandidate
		err   error
	}

	results := make([]fetchResult, 4)
	var wg sync.WaitGroup
	wg.Add(4)

	go func() {
		defer wg.Done()
		items, err := s.fetchSwarmCandidates(searchCtx, ep)
		results[0] = fetchResult{items: items, err: err}
	}()
	go func() {
		defer wg.Done()
		items, err := s.fetchPeerCandidates(searchCtx, ep)
		results[1] = fetchResult{items: items, err: err}
	}()
	go func() {
		defer wg.Done()
		items, err := s.fetchPipelineCandidates(searchCtx, ep)
		results[2] = fetchResult{items: items, err: err}
	}()
	go func() {
		defer wg.Done()
		items, err := s.fetchWorkspaceCandidates(searchCtx, ep)
		results[3] = fetchResult{items: items, err: err}
	}()

	wg.Wait()

	successes := 0
	var firstErr error
	var all []rankedCandidate
	for _, r := range results {
		if r.err == nil {
			successes++
			all = append(all, r.items...)
		} else if firstErr == nil {
			firstErr = r.err
		}
	}

	if successes == 0 {
		msg := sidecarNotReachableMsg
		if firstErr != nil {
			msg = fmt.Sprintf("%s: %v", sidecarNotReachableMsg, firstErr)
		}
		return SearchResponse{
			Ok:           false,
			ErrorMessage: msg,
			FailureKind:  contextFailureKindUnavailable,
			UserHelp:     sidecarUserHelp,
		}
	}

	tokens := strings.Fields(strings.ToLower(req.Query))
	filtered := make([]rankedCandidate, 0, len(all))
	for _, cand := range all {
		if matchesSearchTokens(cand, tokens) {
			filtered = append(filtered, cand)
		}
	}

	sort.SliceStable(filtered, func(i, j int) bool {
		a, b := filtered[i], filtered[j]
		if a.tier != b.tier {
			return a.tier < b.tier
		}
		if a.tier == 0 || a.tier == 4 {
			if !a.updatedAt.Equal(b.updatedAt) {
				return a.updatedAt.After(b.updatedAt)
			}
		} else if a.primaryOrd != b.primaryOrd {
			return a.primaryOrd > b.primaryOrd
		}
		la := strings.ToLower(a.item.Label)
		lb := strings.ToLower(b.item.Label)
		if la != lb {
			return la < lb
		}
		return a.item.URI < b.item.URI
	})

	offset := 0
	if pt := strings.TrimSpace(req.effectivePageToken()); pt != "" {
		if n, err := strconv.Atoi(pt); err == nil && n > 0 {
			offset = n
		}
	}
	if offset > len(filtered) {
		offset = len(filtered)
	}
	end := offset + defaultContextSearchCap
	nextToken := ""
	if end < len(filtered) {
		nextToken = strconv.Itoa(end)
	} else {
		end = len(filtered)
	}

	items := make([]CandidateItem, 0, end-offset)
	for _, c := range filtered[offset:end] {
		items = append(items, c.item)
	}

	return SearchResponse{
		Ok:              true,
		Items:           items,
		CacheTtlSeconds: defaultContextCacheTTL,
		NextPageToken:   nextToken,
	}
}

func matchesSearchTokens(cand rankedCandidate, tokens []string) bool {
	if len(tokens) == 0 {
		return true
	}
	haystack := strings.ToLower(cand.item.Label + "\n" + cand.item.URI + "\n" + cand.item.Description + "\n" + cand.extraText)
	for _, tok := range tokens {
		if !strings.Contains(haystack, tok) {
			return false
		}
	}
	return true
}

func (s *contextProviderServer) fetchSwarmCandidates(ctx context.Context, ep sidecarEndpoint) ([]rankedCandidate, error) {
	raw, _, err := s.doSidecarJSON(ctx, ep, http.MethodGet, "/api/swarms", nil)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Swarms []swarmAPIItem `json:"swarms"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, err
	}
	out := make([]rankedCandidate, 0, len(resp.Swarms))
	for _, sw := range resp.Swarms {
		if strings.TrimSpace(sw.SwarmID) == "" {
			continue
		}
		out = append(out, sw.toCandidate())
	}
	return out, nil
}

func (s *contextProviderServer) fetchPeerCandidates(ctx context.Context, ep sidecarEndpoint) ([]rankedCandidate, error) {
	raw, _, err := s.doSidecarJSON(ctx, ep, http.MethodPost, "/api/mcp/call", map[string]any{
		"name":      "nex_federation_peers",
		"arguments": map[string]any{"include_offline": true},
	})
	if err != nil {
		return nil, err
	}
	var callRes struct {
		IsError           bool `json:"isError"`
		StructuredContent struct {
			Configured bool                `json:"configured"`
			Peers      []federationPeerAPI `json:"peers"`
		} `json:"structuredContent"`
	}
	if err := json.Unmarshal(raw, &callRes); err != nil {
		return nil, err
	}
	if callRes.IsError {
		return nil, errors.New("nex_federation_peers returned error")
	}
	out := make([]rankedCandidate, 0, len(callRes.StructuredContent.Peers))
	for _, p := range callRes.StructuredContent.Peers {
		out = append(out, p.toCandidate())
	}
	return out, nil
}

func (s *contextProviderServer) fetchPipelineCandidates(ctx context.Context, ep sidecarEndpoint) ([]rankedCandidate, error) {
	raw, _, err := s.doSidecarJSON(ctx, ep, http.MethodGet, "/api/pipelines", nil)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Pipelines []pipelineAPIItem `json:"pipelines"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, err
	}
	out := make([]rankedCandidate, 0, len(resp.Pipelines))
	for _, p := range resp.Pipelines {
		if strings.TrimSpace(p.ID) == "" && strings.TrimSpace(p.Name) == "" {
			continue
		}
		out = append(out, p.toCandidate())
	}
	return out, nil
}

func (s *contextProviderServer) fetchWorkspaceCandidates(ctx context.Context, ep sidecarEndpoint) ([]rankedCandidate, error) {
	raw, _, err := s.doSidecarJSON(ctx, ep, http.MethodGet, "/api/workspaces", nil)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Workspaces []workspaceAPIItem `json:"workspaces"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, err
	}
	out := make([]rankedCandidate, 0, len(resp.Workspaces))
	seenURIs := make(map[string]int, len(resp.Workspaces))
	for _, w := range resp.Workspaces {
		if strings.TrimSpace(w.WSKey) == "" && strings.TrimSpace(w.RepoFingerprint) == "" {
			continue
		}
		cand := w.toCandidate()
		if seenURIs[cand.item.URI] > 0 {
			if fp := sanitizeURISegment(shortStr(w.RepoFingerprint, 8)); fp != "" {
				cand.item.URI += "-" + fp
			} else {
				cand.item.URI += "-" + strconv.Itoa(seenURIs[cand.item.URI]+1)
			}
		}
		seenURIs[cand.item.URI]++
		out = append(out, cand)
	}
	return out, nil
}

func (s *contextProviderServer) handleResolveURI(ctx context.Context, req ResolveUriRequest) ResolveUriResponse {
	rawURI := strings.TrimSpace(req.URI)
	if rawURI == "" {
		return ResolveUriResponse{
			Ok:           false,
			ErrorMessage: "not a Nectere URI",
		}
	}
	u, err := url.Parse(rawURI)
	if err != nil {
		return ResolveUriResponse{
			Ok:           false,
			ErrorMessage: "not a Nectere URI",
		}
	}

	resolveCtx, cancel := context.WithTimeout(ctx, s.cfg.resolveTimeout)
	defer cancel()

	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Host)

	switch scheme {
	case "sidecar":
		if host != "nectere" || (u.Path != "/dag_runner" && !strings.HasPrefix(u.Path, "/dag_runner/")) {
			return ResolveUriResponse{
				Ok:           false,
				ErrorMessage: "not a Nectere URI",
			}
		}
		return ResolveUriResponse{
			Ok:   true,
			Item: s.resolveSidecarURI(resolveCtx, rawURI, u),
		}

	case "nectere":
		id := strings.TrimPrefix(u.Path, "/")
		if id == "" || strings.ContainsAny(id, " \t\r\n") {
			return ResolveUriResponse{
				Ok:           false,
				ErrorMessage: "not a Nectere URI",
			}
		}
		switch host {
		case "swarm":
			return ResolveUriResponse{
				Ok:   true,
				Item: s.resolveSwarmURI(resolveCtx, rawURI, id),
			}
		case "peer":
			return ResolveUriResponse{
				Ok:   true,
				Item: s.resolvePeerURI(resolveCtx, rawURI, id),
			}
		case "dag":
			return ResolveUriResponse{
				Ok:   true,
				Item: s.resolveDAGURI(resolveCtx, rawURI, id),
			}
		case "workspace":
			return ResolveUriResponse{
				Ok:   true,
				Item: s.resolveWorkspaceURI(resolveCtx, rawURI, id),
			}
		default:
			return ResolveUriResponse{
				Ok:           false,
				ErrorMessage: "not a Nectere URI",
			}
		}

	default:
		return ResolveUriResponse{
			Ok:           false,
			ErrorMessage: "not a Nectere URI",
		}
	}
}

func (s *contextProviderServer) resolveSidecarURI(ctx context.Context, rawURI string, u *url.URL) *CandidateItem {
	item := &CandidateItem{
		URI:         rawURI,
		Label:       "Nectere Sidecar UI",
		Description: "Live Nexum Swarm & DAG dashboard",
	}
	if view := strings.TrimSpace(u.Query().Get("view")); view != "" {
		item.Label = fmt.Sprintf("Nectere Sidecar (%s)", view)
	}
	if swarmID := strings.TrimSpace(u.Query().Get("swarm")); swarmID != "" {
		item.Label = "Nectere Swarm " + swarmID
	}

	raw, _, err := s.sidecarRequest(ctx, http.MethodGet, "/api/health", nil)
	if err != nil {
		return item
	}
	var h healthSnapshot
	if json.Unmarshal(raw, &h) == nil {
		item.Description = fmt.Sprintf("Live dashboard · %s · %s",
			pluralCount(h.ActiveSwarms, "active swarm", "active swarms"),
			pluralCount(h.ActiveRuns, "active run", "active runs"))
	}
	return item
}

func (s *contextProviderServer) resolveSwarmURI(ctx context.Context, rawURI, id string) *CandidateItem {
	fallback := &CandidateItem{
		URI:         rawURI,
		Label:       id,
		Description: "Nexum Swarm",
	}
	raw, _, err := s.sidecarRequest(ctx, http.MethodGet, "/api/swarms/"+url.PathEscape(id), nil)
	if err != nil {
		return fallback
	}
	var resp struct {
		Swarm swarmAPIItem `json:"swarm"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil || strings.TrimSpace(resp.Swarm.SwarmID) == "" {
		return fallback
	}
	cand := resp.Swarm.toCandidate()
	cand.item.URI = rawURI
	return &cand.item
}

func (s *contextProviderServer) resolvePeerURI(ctx context.Context, rawURI, id string) *CandidateItem {
	fallback := &CandidateItem{
		URI:         rawURI,
		Label:       id,
		Description: "Comlink v2 peer",
	}
	raw, _, err := s.sidecarRequest(ctx, http.MethodPost, "/api/mcp/call", map[string]any{
		"name":      "nex_federation_peers",
		"arguments": map[string]any{"include_offline": true},
	})
	if err != nil {
		return fallback
	}
	var callRes struct {
		IsError           bool `json:"isError"`
		StructuredContent struct {
			Peers []federationPeerAPI `json:"peers"`
		} `json:"structuredContent"`
	}
	if err := json.Unmarshal(raw, &callRes); err != nil || callRes.IsError {
		return fallback
	}
	for _, p := range callRes.StructuredContent.Peers {
		if p.matchesID(id) {
			cand := p.toCandidate()
			cand.item.URI = rawURI
			return &cand.item
		}
	}
	return fallback
}

func (s *contextProviderServer) resolveDAGURI(ctx context.Context, rawURI, id string) *CandidateItem {
	fallback := &CandidateItem{
		URI:         rawURI,
		Label:       id,
		Description: "Nectere DAG pipeline",
	}
	raw, _, err := s.sidecarRequest(ctx, http.MethodGet, "/api/pipelines", nil)
	if err != nil {
		return fallback
	}
	var resp struct {
		Pipelines []pipelineAPIItem `json:"pipelines"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fallback
	}
	for _, p := range resp.Pipelines {
		if strings.EqualFold(strings.TrimSpace(p.ID), id) || strings.EqualFold(strings.TrimSpace(p.Name), id) || strings.EqualFold(sanitizeURISegment(p.ID), id) {
			cand := p.toCandidate()
			cand.item.URI = rawURI
			return &cand.item
		}
	}
	return fallback
}

func (s *contextProviderServer) resolveWorkspaceURI(ctx context.Context, rawURI, id string) *CandidateItem {
	fallback := &CandidateItem{
		URI:         rawURI,
		Label:       id,
		Description: "Nectere workspace session",
	}
	raw, _, err := s.sidecarRequest(ctx, http.MethodGet, "/api/workspaces", nil)
	if err != nil {
		return fallback
	}
	var resp struct {
		Workspaces []workspaceAPIItem `json:"workspaces"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fallback
	}
	for _, w := range resp.Workspaces {
		base := w.baseName()
		if strings.EqualFold(base, id) ||
			strings.EqualFold(sanitizeURISegment(base), id) ||
			strings.EqualFold(strings.TrimSpace(w.WSKey), id) ||
			strings.EqualFold(strings.TrimSpace(w.RepoFingerprint), id) {
			cand := w.toCandidate()
			cand.item.URI = rawURI
			return &cand.item
		}
	}
	return fallback
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func pluralCount(n int, singular, plural string) string {
	if n == 1 {
		return fmt.Sprintf("1 %s", singular)
	}
	return fmt.Sprintf("%d %s", n, plural)
}

func sanitizeURISegment(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	var b strings.Builder
	lastDash := false
	for _, r := range s {
		allowed := (r >= 'a' && r <= 'z') ||
			(r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') ||
			r == '.' || r == '_' || r == ':' || r == '/' || r == '-'
		if allowed {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash && b.Len() > 0 {
			b.WriteByte('-')
			lastDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}
