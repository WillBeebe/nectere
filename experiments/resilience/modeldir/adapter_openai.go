package modeldir

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

const (
	defaultOpenAIMaxRequestBytes  int64 = 1 << 20 // 1 MiB
	defaultOpenAIMaxResponseBytes int64 = 2 << 20 // 2 MiB
	defaultOpenAITimeout                = 30 * time.Second
)

// OpenAICompatConfig configures OpenAICompatAdapter for stdlib net/http calls to
// /v1/chat/completions endpoints.
type OpenAICompatConfig struct {
	BaseURL          string
	ModelID          string
	RemoteModelName  string
	Provider         string
	CardDigest       string
	Pricing          Pricing
	APIKey           string
	HTTPClient       *http.Client
	MaxRequestBytes  int64
	MaxResponseBytes int64
	Headers          map[string]string
	Clock            func() time.Time
}

// OpenAICompatAdapter invokes an OpenAI-compatible /v1/chat/completions HTTP
// endpoint using only Go stdlib net/http with bounded JSON and schema checks.
type OpenAICompatAdapter struct {
	endpoint         string
	modelID          string
	remoteModelName  string
	provider         string
	cardDigest       string
	pricing          Pricing
	apiKey           string
	client           *http.Client
	maxRequestBytes  int64
	maxResponseBytes int64
	headers          map[string]string
	clock            func() time.Time
}

// NewOpenAICompatAdapter validates cfg and constructs an OpenAICompatAdapter.
func NewOpenAICompatAdapter(cfg OpenAICompatConfig) (*OpenAICompatAdapter, error) {
	u, err := url.Parse(strings.TrimSpace(cfg.BaseURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("%w: invalid base_url %q", ErrInvalidInvocation, cfg.BaseURL)
	}
	path := strings.TrimRight(u.Path, "/")
	switch {
	case strings.HasSuffix(path, "/v1/chat/completions"):
		// already points to /v1/chat/completions
	case strings.HasSuffix(path, "/v1"):
		path += "/chat/completions"
	default:
		path += "/v1/chat/completions"
	}
	u.Path = path
	u.RawPath = ""
	if err := cfg.Pricing.Validate(); err != nil {
		return nil, err
	}

	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{
			Timeout: defaultOpenAITimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	maxReq := cfg.MaxRequestBytes
	if maxReq <= 0 {
		maxReq = defaultOpenAIMaxRequestBytes
	}
	maxResp := cfg.MaxResponseBytes
	if maxResp <= 0 {
		maxResp = defaultOpenAIMaxResponseBytes
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	headers := make(map[string]string, len(cfg.Headers))
	for k, v := range cfg.Headers {
		headers[k] = v
	}

	return &OpenAICompatAdapter{
		endpoint:         u.String(),
		modelID:          strings.TrimSpace(cfg.ModelID),
		remoteModelName:  firstNonEmpty(strings.TrimSpace(cfg.RemoteModelName), strings.TrimSpace(cfg.ModelID)),
		provider:         strings.TrimSpace(cfg.Provider),
		cardDigest:       cfg.CardDigest,
		pricing:          cfg.Pricing,
		apiKey:           cfg.APIKey,
		client:           client,
		maxRequestBytes:  maxReq,
		maxResponseBytes: maxResp,
		headers:          headers,
		clock:            clock,
	}, nil
}

type openAIChatRequest struct {
	Model          string          `json:"model"`
	Messages       []openAIMessage `json:"messages"`
	MaxTokens      int             `json:"max_tokens,omitempty"`
	Temperature    *float64        `json:"temperature,omitempty"`
	Seed           *int64          `json:"seed,omitempty"`
	Stop           []string        `json:"stop,omitempty"`
	ResponseFormat any             `json:"response_format,omitempty"`
}

type openAIMessage struct {
	Role    string `json:"role"`
	Name    string `json:"name,omitempty"`
	Content any    `json:"content"`
}

type openAIContentPart struct {
	Type     string          `json:"type"`
	Text     string          `json:"text,omitempty"`
	ImageURL *openAIImageURL `json:"image_url,omitempty"`
}

type openAIImageURL struct {
	URL string `json:"url"`
}

type openAIChatResponse struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Choices []struct {
		Index   int `json:"index"`
		Message struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int64 `json:"prompt_tokens"`
		CompletionTokens int64 `json:"completion_tokens"`
		TotalTokens      int64 `json:"total_tokens"`
	} `json:"usage"`
	Error *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
	} `json:"error,omitempty"`
}

// Invoke sends inv as a bounded POST /v1/chat/completions call, enforces JSON/schema
// constraints when requested, and returns a SHA-256 attested reply.
func (a *OpenAICompatAdapter) Invoke(ctx context.Context, inv Invocation) (AttestedReply, error) {
	if ctx == nil {
		return AttestedReply{}, fmt.Errorf("%w: nil context", ErrInvalidInvocation)
	}
	if err := ctx.Err(); err != nil {
		return AttestedReply{}, err
	}
	if err := inv.Validate(); err != nil {
		return AttestedReply{}, err
	}
	if a.modelID != "" && inv.ModelID != "" && inv.ModelID != a.modelID {
		return AttestedReply{}, fmt.Errorf("%w: invocation model_id %q != adapter %q", ErrInvalidInvocation, inv.ModelID, a.modelID)
	}

	reqModel := firstNonEmpty(a.remoteModelName, inv.ModelID, a.modelID)
	if reqModel == "" {
		return AttestedReply{}, fmt.Errorf("%w: model name is required", ErrInvalidInvocation)
	}

	msgs := make([]openAIMessage, 0, len(inv.Messages)+1)
	if inv.SystemPrompt != "" {
		msgs = append(msgs, openAIMessage{Role: "system", Content: inv.SystemPrompt})
	}
	for _, m := range inv.Messages {
		if len(m.Media) == 0 {
			msgs = append(msgs, openAIMessage{Role: m.Role, Name: m.Name, Content: m.Content})
			continue
		}
		parts := make([]openAIContentPart, 0, len(m.Media)+1)
		if m.Content != "" {
			parts = append(parts, openAIContentPart{Type: "text", Text: m.Content})
		}
		for _, med := range m.Media {
			imgURL := med.URI
			if imgURL == "" && len(med.Data) > 0 {
				imgURL = "data:" + med.MIMEType + ";base64," + base64.StdEncoding.EncodeToString(med.Data)
			}
			parts = append(parts, openAIContentPart{
				Type:     "image_url",
				ImageURL: &openAIImageURL{URL: imgURL},
			})
		}
		msgs = append(msgs, openAIMessage{Role: m.Role, Name: m.Name, Content: parts})
	}

	reqPayload := openAIChatRequest{
		Model:       reqModel,
		Messages:    msgs,
		MaxTokens:   inv.MaxOutputTokens,
		Temperature: inv.Temperature,
		Seed:        inv.Seed,
		Stop:        inv.StopSequences,
	}
	if len(inv.ResponseSchema) > 0 {
		var schemaObj any
		if err := json.Unmarshal(inv.ResponseSchema, &schemaObj); err != nil {
			return AttestedReply{}, fmt.Errorf("%w: invalid response_schema: %v", ErrInvalidInvocation, err)
		}
		reqPayload.ResponseFormat = map[string]any{
			"type": "json_schema",
			"json_schema": map[string]any{
				"name":   "modeldir_response",
				"strict": true,
				"schema": schemaObj,
			},
		}
	} else if strings.EqualFold(strings.TrimSpace(inv.ResponseMIMEType), "application/json") ||
		slices.Contains(normalizeCapabilities(inv.RequiredCapabilities), CapJSON) {
		reqPayload.ResponseFormat = map[string]any{"type": "json_object"}
	}

	bodyBytes, err := json.Marshal(reqPayload)
	if err != nil {
		return AttestedReply{}, fmt.Errorf("%w: marshal request: %v", ErrInvalidInvocation, err)
	}
	if int64(len(bodyBytes)) > a.maxRequestBytes {
		return AttestedReply{}, fmt.Errorf("%w: %d bytes > cap %d", ErrRequestTooLarge, len(bodyBytes), a.maxRequestBytes)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, a.endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return AttestedReply{}, fmt.Errorf("%w: build http request: %v", ErrInvalidInvocation, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	for k, v := range a.headers {
		httpReq.Header.Set(k, v)
	}
	if a.apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+a.apiKey)
	}

	start := a.clock().UTC()
	resp, err := a.client.Do(httpReq)
	if err != nil {
		return AttestedReply{}, err
	}
	defer resp.Body.Close()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, a.maxResponseBytes+1))
	if err != nil {
		return AttestedReply{}, fmt.Errorf("%w: read upstream body: %v", ErrUpstreamHTTP, err)
	}
	if int64(len(rawResp)) > a.maxResponseBytes {
		return AttestedReply{}, fmt.Errorf("%w: response exceeds %d byte cap", ErrResponseTooLarge, a.maxResponseBytes)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return AttestedReply{}, fmt.Errorf("%w: status %d", ErrUpstreamHTTP, resp.StatusCode)
	}

	var parsed openAIChatResponse
	if err := json.Unmarshal(rawResp, &parsed); err != nil {
		return AttestedReply{}, fmt.Errorf("%w: invalid response JSON: %v", ErrInvalidReply, err)
	}
	if parsed.Error != nil && parsed.Error.Message != "" {
		return AttestedReply{}, fmt.Errorf("%w: %s", ErrUpstreamHTTP, parsed.Error.Message)
	}
	if len(parsed.Choices) == 0 {
		return AttestedReply{}, fmt.Errorf("%w: zero choices in chat completion response", ErrInvalidReply)
	}

	text, err := decodeOpenAIContent(parsed.Choices[0].Message.Content)
	if err != nil {
		return AttestedReply{}, err
	}

	var structured json.RawMessage
	requiresJSON := len(inv.ResponseSchema) > 0 ||
		strings.EqualFold(strings.TrimSpace(inv.ResponseMIMEType), "application/json") ||
		hasInvocationCapability(inv, CapJSON) ||
		hasInvocationCapability(inv, CapSchema)
	if requiresJSON {
		canon, err := canonicalJSONBytes([]byte(text))
		if err != nil {
			return AttestedReply{}, fmt.Errorf("%w: expected valid JSON content: %v", ErrSchemaValidation, err)
		}
		if len(inv.ResponseSchema) > 0 {
			if err := ValidateJSONAgainstSchema(canon, inv.ResponseSchema); err != nil {
				return AttestedReply{}, err
			}
		}
		structured = canon
	}

	usage := TokenUsage{
		InputTokens:  parsed.Usage.PromptTokens,
		OutputTokens: parsed.Usage.CompletionTokens,
		TotalTokens:  parsed.Usage.TotalTokens,
	}
	if a.pricing.InputPerMillionUSD > 0 || a.pricing.OutputPerMillionUSD > 0 {
		usage.EstimatedCostUSD = a.pricing.EstimateCostUSD(usage)
	}

	now := a.clock().UTC()
	var meta map[string]string
	if parsed.ID != "" || parsed.Model != "" {
		meta = map[string]string{}
		if parsed.ID != "" {
			meta["response_id"] = parsed.ID
		}
		if parsed.Model != "" {
			meta["upstream_model"] = parsed.Model
		}
	}

	reply := AttestedReply{
		ModelID:         firstNonEmpty(inv.ModelID, a.modelID),
		Provider:        a.provider,
		Adapter:         "openai_compat",
		CardDigest:      a.cardDigest,
		Text:            text,
		StructuredJSON:  structured,
		FinishReason:    firstNonEmpty(parsed.Choices[0].FinishReason, "stop"),
		Usage:           usage,
		Latency:         now.Sub(start),
		IssuedAt:        now,
		RawProviderMeta: meta,
	}
	if err := ComputeReplyDigests(inv, &reply); err != nil {
		return AttestedReply{}, err
	}
	return reply, nil
}

func decodeOpenAIContent(raw json.RawMessage) (string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", fmt.Errorf("%w: empty message content", ErrInvalidReply)
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err == nil {
		return s, nil
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(trimmed, &parts); err == nil {
		var sb strings.Builder
		for _, p := range parts {
			if p.Text != "" {
				sb.WriteString(p.Text)
			}
		}
		if sb.Len() == 0 {
			return "", fmt.Errorf("%w: multipart message content contained no text", ErrInvalidReply)
		}
		return sb.String(), nil
	}
	return "", fmt.Errorf("%w: unsupported message content JSON", ErrInvalidReply)
}
