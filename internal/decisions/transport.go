package decisions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	// ErrDecisionsUnavailable signals that neither the local persistent proxy nor stubby is available.
	ErrDecisionsUnavailable = errors.New("decisions: backend unavailable")
	// ErrCircuitOpen signals that the transport circuit breaker is open and callers should fail open.
	ErrCircuitOpen = errors.New("decisions: circuit breaker open")
)

// Transport invokes Beyond Decisions CreateDecision over an RPC or HTTP backend.
type Transport interface {
	Name() string
	CreateDecision(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error)
}

// fastTransport reports whether a Transport is low-latency enough for synchronous hot paths.
type fastTransport interface {
	IsFast() bool
}

// FallbackDecider optionally resolves a decision when the primary Decisions API
// transport is unreachable, open-circuited, blocked, or fails (e.g. delegating
// to an LLM classifier in environments without Beyond access).
type FallbackDecider interface {
	Name() string
	DecideFallback(ctx context.Context, spec PromptSpec, cause error) (CreateDecisionResponse, error)
}

// FallbackDeciderFunc adapts a function to FallbackDecider.
type FallbackDeciderFunc struct {
	Label string
	Fn    func(ctx context.Context, spec PromptSpec, cause error) (CreateDecisionResponse, error)
}

func (f FallbackDeciderFunc) Name() string {
	if strings.TrimSpace(f.Label) != "" {
		return strings.TrimSpace(f.Label)
	}
	return "llm"
}

func (f FallbackDeciderFunc) DecideFallback(ctx context.Context, spec PromptSpec, cause error) (CreateDecisionResponse, error) {
	if f.Fn == nil {
		return CreateDecisionResponse{}, ErrDecisionsUnavailable
	}
	return f.Fn(ctx, spec, cause)
}

type httpStatusError struct {
	statusCode int
	snippet    string
}

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("decisions: http status %d: %s", e.statusCode, e.snippet)
}

func isLoopbackURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func healthURLForProxy(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ""
	}
	return u.Scheme + "://" + u.Host + "/health"
}

func transportIsFast(tr Transport) bool {
	if tr == nil {
		return false
	}
	if ft, ok := tr.(fastTransport); ok {
		return ft.IsFast()
	}
	// Custom/injected transports (e.g. tests or in-process bridges) are treated as fast.
	return true
}

// StubbyCommandFunc executes the stubby CLI binary (injectable for deterministic tests).
type StubbyCommandFunc func(ctx context.Context, bin string, args []string, stdin string) (stdout, stderr string, err error)

// StubbyConfig configures Stubby textproto calls to DecisionService.CreateDecision.
type StubbyConfig struct {
	Runner      StubbyCommandFunc
	StubbyBin   string
	Target      string
	Method      string
	QuotaBucket string
	Deadline    time.Duration
}

// StubbyTransport calls Beyond DecisionService.CreateDecision via `stubby call` textproto.
type StubbyTransport struct {
	runner      StubbyCommandFunc
	stubbyBin   string
	target      string
	method      string
	quotaBucket string
	deadline    time.Duration

	extMu   sync.Mutex
	extDir  string
	extFile string
}

// NewStubbyTransport constructs a Stubby textproto transport using cfg.Target.
func NewStubbyTransport(cfg StubbyConfig) *StubbyTransport {
	bin := strings.TrimSpace(cfg.StubbyBin)
	if bin == "" {
		bin = "stubby"
	}
	target := strings.TrimSpace(cfg.Target)
	method := strings.TrimSpace(cfg.Method)
	if method == "" {
		method = DefaultStubbyMethod
	}
	deadline := cfg.Deadline
	if deadline <= 0 {
		deadline = DefaultCallTimeout
	}
	runner := cfg.Runner
	if runner == nil {
		runner = defaultStubbyExec
	}
	return &StubbyTransport{
		runner:      runner,
		stubbyBin:   bin,
		target:      target,
		method:      method,
		quotaBucket: strings.TrimSpace(cfg.QuotaBucket),
		deadline:    deadline,
	}
}

func (t *StubbyTransport) Name() string { return TransportStubby }
func (t *StubbyTransport) IsFast() bool { return false }

// QuotaBucket returns the configured OneQuota/Beyond bucket key.
func (t *StubbyTransport) QuotaBucket() string {
	if t == nil {
		return ""
	}
	return t.quotaBucket
}

func (t *StubbyTransport) ensureExtFile() (string, error) {
	if t.quotaBucket == "" {
		return "", nil
	}
	t.extMu.Lock()
	defer t.extMu.Unlock()
	if t.extFile != "" {
		if _, err := os.Stat(t.extFile); err == nil {
			return t.extFile, nil
		}
	}
	payload, err := MarshalQuotaBucketExtensionTextproto(t.quotaBucket)
	if err != nil {
		return "", err
	}
	if t.extDir == "" {
		dir, err := os.MkdirTemp("", "nectere-decisions-*")
		if err != nil {
			return "", fmt.Errorf("decisions: create stubby extension dir: %w", err)
		}
		t.extDir = dir
	}
	path := filepath.Join(t.extDir, "quota_ext.textproto")
	if err := os.WriteFile(path, []byte(payload), 0o600); err != nil {
		return "", fmt.Errorf("decisions: write quota extension file: %w", err)
	}
	t.extFile = path
	return path, nil
}

// Close removes any temporary request_extensions_file directory created by StubbyTransport.
func (t *StubbyTransport) Close() error {
	if t == nil {
		return nil
	}
	t.extMu.Lock()
	dir := t.extDir
	t.extDir = ""
	t.extFile = ""
	t.extMu.Unlock()
	if dir != "" {
		return os.RemoveAll(dir)
	}
	return nil
}

// CreateDecision serializes req to textproto, executes stubby call, and parses the response.
func (t *StubbyTransport) CreateDecision(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
	if t == nil {
		return CreateDecisionResponse{}, errors.New("decisions: nil StubbyTransport")
	}
	if t.target == "" {
		return CreateDecisionResponse{}, ErrDecisionsUnavailable
	}
	payload, mapping, err := MarshalCreateDecisionTextprotoWithMapping(req)
	if err != nil {
		return CreateDecisionResponse{}, err
	}
	deadlineSec := max(1.0, t.deadline.Seconds())
	if dl, ok := ctx.Deadline(); ok {
		rem := time.Until(dl).Seconds()
		if rem <= 0 {
			return CreateDecisionResponse{}, context.DeadlineExceeded
		}
		if rem < deadlineSec {
			deadlineSec = math.Max(0.5, rem)
		}
	}

	args := []string{
		"call",
		fmt.Sprintf("--deadline=%.2f", deadlineSec),
	}
	if t.quotaBucket != "" {
		extPath, err := t.ensureExtFile()
		if err != nil {
			return CreateDecisionResponse{}, err
		}
		args = append(args, "--request_extensions_file="+extPath)
	}
	args = append(args, t.target, t.method)

	stdout, stderr, err := t.runner(ctx, t.stubbyBin, args, payload)
	if err != nil {
		msg := strings.TrimSpace(stderr)
		if len(msg) > 240 {
			msg = msg[:240]
		}
		if msg != "" {
			return CreateDecisionResponse{}, fmt.Errorf("decisions: stubby %s failed: %w (%s)", t.method, err, msg)
		}
		return CreateDecisionResponse{}, fmt.Errorf("decisions: stubby %s failed: %w", t.method, err)
	}
	resp, err := ParseCreateDecisionTextproto(stdout)
	if err != nil {
		return CreateDecisionResponse{}, fmt.Errorf("decisions: parse stubby response: %w", err)
	}
	return UnmapResponse(resp, mapping), nil
}

func defaultStubbyExec(ctx context.Context, bin string, args []string, stdin string) (string, string, error) {
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Stdin = strings.NewReader(stdin)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	return outBuf.String(), errBuf.String(), err
}

// HTTPConfig configures the optional HTTP keep-alive JSON Decisions transport.
type HTTPConfig struct {
	HTTPClient          *http.Client
	BaseURL             string
	APIKey              string
	BearerToken         string
	QuotaBucket         string
	Timeout             time.Duration
	IdleConnTimeout     time.Duration
	MaxIdleConns        int
	MaxIdleConnsPerHost int
}

// HTTPTransport invokes Decisions REST JSON over a pooled HTTP keep-alive connection.
type HTTPTransport struct {
	client      *http.Client
	ownClient   bool
	baseURL     string
	apiKey      string
	bearerToken string
	quotaBucket string
}

// NewHTTPTransport builds an optional keep-alive HTTP transport for Decisions REST JSON.
func NewHTTPTransport(cfg HTTPConfig) *HTTPTransport {
	baseURL := strings.TrimSpace(cfg.BaseURL)
	if baseURL == "" {
		baseURL = DefaultHTTPBaseURL
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultCallTimeout
	}
	client := cfg.HTTPClient
	ownClient := false
	if client == nil {
		maxIdle := cfg.MaxIdleConns
		if maxIdle <= 0 {
			maxIdle = 16
		}
		maxPerHost := cfg.MaxIdleConnsPerHost
		if maxPerHost <= 0 {
			maxPerHost = 8
		}
		idleTO := cfg.IdleConnTimeout
		if idleTO <= 0 {
			idleTO = 90 * time.Second
		}
		proxyFn := http.ProxyFromEnvironment
		if isLoopbackURL(baseURL) {
			proxyFn = nil
		}
		tr := &http.Transport{
			Proxy: proxyFn,
			DialContext: (&net.Dialer{
				Timeout:   5 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     true,
			DisableKeepAlives:     false,
			MaxIdleConns:          maxIdle,
			MaxIdleConnsPerHost:   maxPerHost,
			IdleConnTimeout:       idleTO,
			TLSHandshakeTimeout:   5 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
		}
		client = &http.Client{
			Timeout:   timeout,
			Transport: tr,
		}
		ownClient = true
	}
	return &HTTPTransport{
		client:      client,
		ownClient:   ownClient,
		baseURL:     strings.TrimRight(baseURL, "/"),
		apiKey:      strings.TrimSpace(cfg.APIKey),
		bearerToken: strings.TrimSpace(cfg.BearerToken),
		quotaBucket: strings.TrimSpace(cfg.QuotaBucket),
	}
}

func (t *HTTPTransport) Name() string { return TransportHTTP }
func (t *HTTPTransport) IsFast() bool { return true }

// Close releases idle keep-alive connections owned by this HTTPTransport.
func (t *HTTPTransport) Close() error {
	if t != nil && t.ownClient && t.client != nil {
		t.client.CloseIdleConnections()
	}
	return nil
}

// CreateDecision posts a sanitized CreateDecisionRequest JSON payload and decodes the response.
func (t *HTTPTransport) CreateDecision(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
	if t == nil || t.client == nil {
		return CreateDecisionResponse{}, errors.New("decisions: nil HTTPTransport")
	}
	sanReq, mapping, err := prepareCreateDecisionRequest(req)
	if err != nil {
		return CreateDecisionResponse{}, err
	}
	bodyBytes, err := marshalHTTPDecisionRequest(sanReq)
	if err != nil {
		return CreateDecisionResponse{}, fmt.Errorf("decisions: marshal http request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, t.baseURL, bytes.NewReader(bodyBytes))
	if err != nil {
		return CreateDecisionResponse{}, fmt.Errorf("decisions: build http request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Connection", "keep-alive")
	if t.apiKey != "" {
		httpReq.Header.Set("X-Goog-Api-Key", t.apiKey)
	}
	if t.bearerToken != "" {
		httpReq.Header.Set("Authorization", "Bearer "+t.bearerToken)
	}
	if t.quotaBucket != "" {
		httpReq.Header.Set("X-Goog-Quota-Bucket", t.quotaBucket)
	}

	httpResp, err := t.client.Do(httpReq)
	if err != nil {
		return CreateDecisionResponse{}, fmt.Errorf("decisions: http request failed: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(httpResp.Body, 4096))
		_ = httpResp.Body.Close()
	}()

	respBytes, err := io.ReadAll(io.LimitReader(httpResp.Body, 2<<20))
	if err != nil {
		return CreateDecisionResponse{}, fmt.Errorf("decisions: read http response: %w", err)
	}
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		snippet := strings.TrimSpace(string(respBytes))
		if len(snippet) > 240 {
			snippet = snippet[:240]
		}
		return CreateDecisionResponse{}, &httpStatusError{
			statusCode: httpResp.StatusCode,
			snippet:    snippet,
		}
	}
	parsed, err := parseDecisionResponseJSON(respBytes)
	if err != nil {
		return CreateDecisionResponse{}, fmt.Errorf("decisions: parse http response: %w", err)
	}
	return UnmapResponse(parsed, mapping), nil
}

type httpDecisionContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type httpDecisionQuestion struct {
	Criteria           any                   `json:"criteria,omitempty"`
	Instructions       []httpDecisionContent `json:"instructions"`
	Type               string                `json:"type"`
	IncludeNoneOfAbove bool                  `json:"include_none_of_above,omitempty"`
}

type httpDecisionRequest struct {
	Questions     map[string]httpDecisionQuestion `json:"questions"`
	Input         []httpDecisionContent           `json:"input"`
	Model         string                          `json:"model"`
	ExecutionMode string                          `json:"execution_mode,omitempty"`
	Temperature   float64                         `json:"temperature,omitempty"`
}

func marshalContentBlocksHTTP(blocks []Content) []httpDecisionContent {
	out := make([]httpDecisionContent, 0, len(blocks))
	for _, c := range blocks {
		if c.Text == nil {
			continue
		}
		out = append(out, httpDecisionContent{
			Type: "text",
			Text: c.Text.Text,
		})
	}
	return out
}

// marshalHTTPDecisionRequest serializes a prepared CreateDecisionRequest into Beyond's
// GAOS REST JSON schema, flattening Question.type ("noul"|"choice"|"score") and
// Content.type ("text") onto their respective objects.
func marshalHTTPDecisionRequest(sanReq CreateDecisionRequest) ([]byte, error) {
	qKeys := orderedQuestionKeys(sanReq)
	questions := make(map[string]httpDecisionQuestion, len(qKeys))
	for _, qid := range qKeys {
		q := sanReq.Questions[qid]
		hq := httpDecisionQuestion{
			Instructions: marshalContentBlocksHTTP(q.Instructions),
		}
		switch {
		case q.Noul != nil:
			hq.Type = string(QuestionTypeNoul)
			if q.Noul.Criteria != nil {
				hq.Criteria = q.Noul.Criteria
			}
		case q.Choice != nil:
			hq.Type = string(QuestionTypeChoice)
			hq.Criteria = q.Choice.Criteria
			hq.IncludeNoneOfAbove = q.Choice.IncludeNoneOfAbove
		case q.Score != nil:
			hq.Type = string(QuestionTypeScore)
			hq.Criteria = q.Score.Criteria
		default:
			return nil, fmt.Errorf("decisions: question %q has no type", qid)
		}
		questions[qid] = hq
	}

	execMode := strings.TrimSpace(sanReq.ExecutionMode)
	if execMode != "" {
		execMode = strings.ToLower(strings.TrimPrefix(strings.ToUpper(execMode), "SCORING_EXECUTION_MODE_"))
		if execMode == "unspecified" {
			execMode = ""
		}
	}

	payload := httpDecisionRequest{
		Questions:     questions,
		Input:         marshalContentBlocksHTTP(sanReq.Input),
		Model:         sanReq.Model,
		ExecutionMode: execMode,
		Temperature:   sanReq.Temperature,
	}
	return json.Marshal(payload)
}

func parseDecisionResponseJSON(data []byte) (CreateDecisionResponse, error) {
	var top struct {
		Answers        map[string]json.RawMessage `json:"answers"`
		PromptFeedback *PromptFeedback            `json:"prompt_feedback"`
		Usage          *Usage                     `json:"usage"`
	}
	if err := json.Unmarshal(data, &top); err != nil {
		return CreateDecisionResponse{}, err
	}
	out := CreateDecisionResponse{
		PromptFeedback: top.PromptFeedback,
		Usage:          top.Usage,
	}
	if len(top.Answers) == 0 {
		return out, nil
	}
	out.Answers = make(map[string]Answer, len(top.Answers))
	for qid, raw := range top.Answers {
		ans, err := decodeAnswerJSON(raw)
		if err != nil {
			return CreateDecisionResponse{}, fmt.Errorf("answer %q: %w", qid, err)
		}
		out.Answers[qid] = ans
	}
	return out, nil
}

func decodeAnswerJSON(raw []byte) (Answer, error) {
	// First check standard nested Answer structure.
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(raw, &probe); err != nil {
		return Answer{}, err
	}
	var base struct {
		Confidence              float64  `json:"confidence"`
		Applicability           *float64 `json:"applicability"`
		AbstentionLogLikelihood float64  `json:"abstention_log_likelihood"`
		Type                    string   `json:"type"`
	}
	if err := json.Unmarshal(raw, &base); err != nil {
		return Answer{}, err
	}
	ans := Answer{
		Confidence:              base.Confidence,
		Applicability:           1.0,
		AbstentionLogLikelihood: base.AbstentionLogLikelihood,
	}
	if base.Applicability != nil {
		ans.Applicability = *base.Applicability
	}

	kind := strings.ToLower(strings.TrimSpace(base.Type))
	if kind == "" {
		// Standard nested JSON ("noul": {...}, "choice": {...}, "score": {...}).
		if nRaw, ok := probe["noul"]; ok && len(nRaw) > 0 && nRaw[0] == '{' {
			var na NoulAnswer
			if err := json.Unmarshal(nRaw, &na); err != nil {
				return Answer{}, err
			}
			if na.TrueProbability == 0 && na.Noul > 0 {
				na.TrueProbability = na.Noul
				na.FalseProbability = math.Max(0, 1.0-na.Noul)
			}
			ans.Noul = &na
			return ans, nil
		}
		if cRaw, ok := probe["choice"]; ok && len(cRaw) > 0 && cRaw[0] == '{' {
			var ca ChoiceAnswer
			if err := json.Unmarshal(cRaw, &ca); err != nil {
				return Answer{}, err
			}
			ans.Choice = &ca
			return ans, nil
		}
		if sRaw, ok := probe["score"]; ok && len(sRaw) > 0 && sRaw[0] == '{' {
			var sa ScoreAnswer
			if err := json.Unmarshal(sRaw, &sa); err != nil {
				return Answer{}, err
			}
			ans.Score = &sa
			return ans, nil
		}
	}

	// Flattened REST JSON ("type": "noul"|"choice"|"score").
	switch kind {
	case "noul":
		var flat struct {
			Value              *bool   `json:"value"`
			Noul               float64 `json:"noul"`
			TrueProbability    float64 `json:"true_probability"`
			FalseProbability   float64 `json:"false_probability"`
			TrueLogLikelihood  float64 `json:"true_log_likelihood"`
			FalseLogLikelihood float64 `json:"false_log_likelihood"`
		}
		if err := json.Unmarshal(raw, &flat); err != nil {
			return Answer{}, err
		}
		if flat.Noul == 0 && flat.TrueProbability > 0 {
			flat.Noul = flat.TrueProbability
		}
		if flat.TrueProbability == 0 && flat.Noul > 0 {
			flat.TrueProbability = flat.Noul
			flat.FalseProbability = math.Max(0, 1.0-flat.Noul)
		}
		val := flat.Noul >= 0.5
		if flat.Value != nil {
			val = *flat.Value
		}
		ans.Noul = &NoulAnswer{
			Value:              val,
			Noul:               flat.Noul,
			TrueProbability:    flat.TrueProbability,
			FalseProbability:   flat.FalseProbability,
			TrueLogLikelihood:  flat.TrueLogLikelihood,
			FalseLogLikelihood: flat.FalseLogLikelihood,
		}
	case "choice":
		var flat struct {
			Choice         string             `json:"choice"`
			Probabilities  map[string]float64 `json:"probabilities"`
			LogLikelihoods map[string]float64 `json:"log_likelihoods"`
		}
		if err := json.Unmarshal(raw, &flat); err != nil {
			return Answer{}, err
		}
		ans.Choice = &ChoiceAnswer{
			Choice:         flat.Choice,
			Probabilities:  flat.Probabilities,
			LogLikelihoods: flat.LogLikelihoods,
		}
	case "score":
		var flat struct {
			Score           float64            `json:"score"`
			MostLikelyLevel int                `json:"most_likely_level"`
			Variance        float64            `json:"variance"`
			Probabilities   map[string]float64 `json:"probabilities"`
			Legend          map[string]string  `json:"legend"`
			LogLikelihoods  map[string]float64 `json:"log_likelihoods"`
		}
		if err := json.Unmarshal(raw, &flat); err != nil {
			return Answer{}, err
		}
		sa := &ScoreAnswer{
			Score:           flat.Score,
			MostLikelyLevel: flat.MostLikelyLevel,
			Variance:        flat.Variance,
		}
		if len(flat.Probabilities) > 0 {
			sa.Probabilities = make(map[int]float64, len(flat.Probabilities))
			for k, v := range flat.Probabilities {
				if idx, err := strconv.Atoi(k); err == nil {
					sa.Probabilities[idx] = v
				}
			}
		}
		if len(flat.Legend) > 0 {
			sa.Legend = make(map[int]string, len(flat.Legend))
			for k, v := range flat.Legend {
				if idx, err := strconv.Atoi(k); err == nil {
					sa.Legend[idx] = v
				}
			}
		}
		if len(flat.LogLikelihoods) > 0 {
			sa.LogLikelihoods = make(map[int]float64, len(flat.LogLikelihoods))
			for k, v := range flat.LogLikelihoods {
				if idx, err := strconv.Atoi(k); err == nil {
					sa.LogLikelihoods[idx] = v
				}
			}
		}
		ans.Score = sa
	}
	return ans, nil
}

// AutoTransportConfig configures AutoTransport local-proxy discovery and stubby fallback.
type AutoTransportConfig struct {
	LocalProxyURL string
	QuotaBucket   string
	StubbyBin     string
	StubbyTarget  string
	Timeout       time.Duration
	ProbeTimeout  time.Duration
	ProbeCooldown time.Duration
	LookPath      func(string) (string, error)
}

// AutoTransport prefers a healthy configured local persistent proxy (e.g.
// http://127.0.0.1:<port>/v1beta/decisions), falls back to StubbyTransport when
// StubbyTarget is configured and the stubby binary is installed, and otherwise
// returns ErrDecisionsUnavailable immediately without probing.
type AutoTransport struct {
	httpTransport   *HTTPTransport
	stubbyTransport *StubbyTransport
	probeClient     *http.Client
	lookPath        func(string) (string, error)
	cfg             AutoTransportConfig
	localProxyURL   string
	healthURL       string
	stubbyBin       string
	probeCooldown   time.Duration

	mu            sync.Mutex
	probedAt      time.Time
	localHealthy  bool
	stubbyChecked bool
	stubbyAvail   bool
}

// NewAutoTransport builds a self-probing Transport that picks the fastest available backend.
func NewAutoTransport(cfg AutoTransportConfig) *AutoTransport {
	proxyURL := strings.TrimSpace(cfg.LocalProxyURL)
	stubbyBin := strings.TrimSpace(cfg.StubbyBin)
	if stubbyBin == "" {
		stubbyBin = "stubby"
	}
	probeTO := cfg.ProbeTimeout
	if probeTO <= 0 {
		probeTO = DefaultLocalProxyProbeTimeout
	}
	probeCD := cfg.ProbeCooldown
	if probeCD <= 0 {
		probeCD = DefaultLocalProxyProbeCooldown
	}
	lookPath := cfg.LookPath
	if lookPath == nil {
		lookPath = exec.LookPath
	}
	var httpTr *HTTPTransport
	var hURL string
	if proxyURL != "" {
		hURL = healthURLForProxy(proxyURL)
		httpTr = NewHTTPTransport(HTTPConfig{
			BaseURL:     proxyURL,
			QuotaBucket: cfg.QuotaBucket,
			Timeout:     cfg.Timeout,
		})
	}
	var stubbyTr *StubbyTransport
	if strings.TrimSpace(cfg.StubbyTarget) != "" {
		stubbyTr = NewStubbyTransport(StubbyConfig{
			StubbyBin:   stubbyBin,
			Target:      cfg.StubbyTarget,
			Method:      DefaultStubbyMethod,
			QuotaBucket: cfg.QuotaBucket,
			Deadline:    cfg.Timeout,
		})
	}
	probeTr := &http.Transport{
		DisableKeepAlives: true,
		DialContext: (&net.Dialer{
			Timeout: probeTO,
		}).DialContext,
	}
	return &AutoTransport{
		httpTransport:   httpTr,
		stubbyTransport: stubbyTr,
		probeClient:     &http.Client{Timeout: probeTO, Transport: probeTr},
		lookPath:        lookPath,
		cfg:             cfg,
		localProxyURL:   proxyURL,
		healthURL:       hURL,
		stubbyBin:       stubbyBin,
		probeCooldown:   probeCD,
	}
}

func (a *AutoTransport) Name() string {
	if a == nil {
		return TransportAuto
	}
	a.mu.Lock()
	healthy := a.localHealthy
	a.mu.Unlock()
	if healthy {
		return TransportHTTP + "(local-proxy)"
	}
	return TransportAuto
}

// IsFast reports true when the local persistent BeyondClient proxy is reachable and exposes raw decisions.
func (a *AutoTransport) IsFast() bool {
	if a == nil || a.httpTransport == nil || a.healthURL == "" {
		return false
	}
	return a.isLocalHealthy(context.Background())
}

func (a *AutoTransport) isLocalHealthy(ctx context.Context) bool {
	if a.httpTransport == nil || a.healthURL == "" {
		return false
	}
	now := time.Now()
	a.mu.Lock()
	if a.localHealthy {
		a.mu.Unlock()
		return true
	}
	if !a.probedAt.IsZero() && now.Sub(a.probedAt) < a.probeCooldown {
		a.mu.Unlock()
		return false
	}
	a.mu.Unlock()

	probeCtx, cancel := context.WithTimeout(ctx, a.probeClient.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, a.healthURL, nil)
	ok := false
	if err == nil {
		resp, doErr := a.probeClient.Do(req)
		if doErr == nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				var health struct {
					OK           bool `json:"ok"`
					RawDecisions bool `json:"raw_decisions"`
				}
				if json.Unmarshal(body, &health) == nil && health.OK && health.RawDecisions {
					ok = true
				}
			}
		}
	}

	a.mu.Lock()
	a.localHealthy = ok
	a.probedAt = time.Now()
	a.mu.Unlock()
	return ok
}

func (a *AutoTransport) markLocalUnhealthy() {
	a.mu.Lock()
	a.localHealthy = false
	a.probedAt = time.Now()
	a.mu.Unlock()
}

func (a *AutoTransport) isStubbyAvailable() bool {
	if a.stubbyTransport == nil || a.stubbyBin == "" {
		return false
	}
	a.mu.Lock()
	if a.stubbyChecked {
		avail := a.stubbyAvail
		a.mu.Unlock()
		return avail
	}
	a.mu.Unlock()

	_, err := a.lookPath(a.stubbyBin)
	avail := err == nil

	a.mu.Lock()
	a.stubbyChecked = true
	a.stubbyAvail = avail
	a.mu.Unlock()
	return avail
}

// CreateDecision uses the local persistent proxy when healthy, otherwise falls back to stubby CLI or ErrDecisionsUnavailable.
func (a *AutoTransport) CreateDecision(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
	if a == nil {
		return CreateDecisionResponse{}, ErrDecisionsUnavailable
	}
	if a.isLocalHealthy(ctx) {
		resp, err := a.httpTransport.CreateDecision(ctx, req)
		if err == nil {
			return resp, nil
		}
		var stErr *httpStatusError
		if errors.As(err, &stErr) {
			// Proxy itself is reachable; do not demote to slow stubby CLI on upstream HTTP errors.
			return CreateDecisionResponse{}, err
		}
		if ctx.Err() == nil {
			a.markLocalUnhealthy()
		}
		return CreateDecisionResponse{}, err
	}
	if a.isStubbyAvailable() {
		return a.stubbyTransport.CreateDecision(ctx, req)
	}
	return CreateDecisionResponse{}, ErrDecisionsUnavailable
}

// Close releases resources held by the underlying HTTP and Stubby transports.
func (a *AutoTransport) Close() error {
	if a == nil {
		return nil
	}
	var errs []error
	if a.httpTransport != nil {
		if err := a.httpTransport.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if a.stubbyTransport != nil {
		if err := a.stubbyTransport.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if a.probeClient != nil {
		a.probeClient.CloseIdleConnections()
	}
	return errors.Join(errs...)
}

// CircuitBreakerTransport wraps a Transport and fails open with ErrCircuitOpen
// after consecutive failures, probing once after cooldown elapses.
type CircuitBreakerTransport struct {
	inner     Transport
	nowFn     func() time.Time
	cooldown  time.Duration
	threshold int

	mu            sync.Mutex
	openUntil     time.Time
	failures      int
	probeInFlight bool
}

// NewCircuitBreakerTransport returns a breaker-protected Transport (returns inner unchanged when threshold <= 0).
func NewCircuitBreakerTransport(inner Transport, threshold int, cooldown time.Duration) Transport {
	if inner == nil || threshold <= 0 {
		return inner
	}
	if cooldown <= 0 {
		cooldown = DefaultCircuitBreakerCooldown
	}
	return &CircuitBreakerTransport{
		inner:     inner,
		nowFn:     time.Now,
		threshold: threshold,
		cooldown:  cooldown,
	}
}

func (cb *CircuitBreakerTransport) Name() string {
	if cb == nil || cb.inner == nil {
		return "circuit-breaker"
	}
	return cb.inner.Name()
}

func (cb *CircuitBreakerTransport) IsFast() bool {
	if cb == nil || cb.inner == nil {
		return false
	}
	return transportIsFast(cb.inner)
}

// CircuitOpen reports whether the breaker is currently rejecting calls.
func (cb *CircuitBreakerTransport) CircuitOpen() bool {
	if cb == nil {
		return false
	}
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.failures >= cb.threshold && cb.nowFn().Before(cb.openUntil)
}

func (cb *CircuitBreakerTransport) CreateDecision(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
	if cb == nil || cb.inner == nil {
		return CreateDecisionResponse{}, ErrDecisionsUnavailable
	}
	now := cb.nowFn()
	isProbe := false
	cb.mu.Lock()
	if cb.failures >= cb.threshold {
		if now.Before(cb.openUntil) || cb.probeInFlight {
			cb.mu.Unlock()
			return CreateDecisionResponse{}, ErrCircuitOpen
		}
		cb.probeInFlight = true
		isProbe = true
	}
	cb.mu.Unlock()

	resp, err := cb.inner.CreateDecision(ctx, req)

	cb.mu.Lock()
	defer cb.mu.Unlock()
	if isProbe {
		cb.probeInFlight = false
	}
	if err == nil {
		cb.failures = 0
		cb.openUntil = time.Time{}
		return resp, nil
	}
	if errors.Is(err, context.Canceled) {
		return CreateDecisionResponse{}, err
	}
	var stErr *httpStatusError
	if errors.As(err, &stErr) && stErr.statusCode >= 400 && stErr.statusCode < 500 &&
		stErr.statusCode != http.StatusUnauthorized && stErr.statusCode != http.StatusForbidden {
		return CreateDecisionResponse{}, err
	}
	cb.failures++
	if cb.failures >= cb.threshold {
		cb.openUntil = cb.nowFn().Add(cb.cooldown)
	}
	return CreateDecisionResponse{}, err
}

func (cb *CircuitBreakerTransport) Close() error {
	if cb == nil || cb.inner == nil {
		return nil
	}
	if c, ok := cb.inner.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// isolateTransport returns a Transport sharing the same underlying evaluator
// as tr while isolating mutable circuit-breaker and auto-probe state.
// The second return value reports whether the returned Transport owns newly
// allocated resources that the caller must Close.
func isolateTransport(tr Transport) (Transport, bool) {
	if tr == nil {
		return nil, false
	}
	switch t := tr.(type) {
	case *CircuitBreakerTransport:
		if t == nil {
			return nil, false
		}
		inner, ownInner := isolateTransport(t.inner)
		nowFn := t.nowFn
		if nowFn == nil {
			nowFn = time.Now
		}
		return &CircuitBreakerTransport{
			inner:     inner,
			nowFn:     nowFn,
			cooldown:  t.cooldown,
			threshold: t.threshold,
		}, ownInner
	case *AutoTransport:
		if t == nil {
			return nil, false
		}
		return NewAutoTransport(t.cfg), true
	default:
		return tr, false
	}
}
